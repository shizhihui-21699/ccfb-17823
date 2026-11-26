defmodule QuotePushWeb.QuoteChannel do
  @moduledoc """
  A client's quote socket.

  ## What a connection holds

  At join, the process binds a `QuotePush.Config.Reader` handle — a
  `{ref, base}` pair pointing at the institution's revision slot. It does **not**
  hold a `:persistent_term` value for the config, and it does not retain the
  snapshot struct from join either: it re-reads through `Reader.get/1` each push
  cycle.

  That is the whole point. A process that keeps a `:persistent_term` value
  across an update pays for a heap copy of it; a process that keeps a handle and
  an ETS-cached snapshot pays nothing when the row changes.

  ## What a push tick does

    1. `Reader.get/1` — one `:atomics.get` in steady state;
    2. build a batch bounded by `batch_size` and `max_symbols`;
    3. hand it to the transport.

  The tick is pure local computation; no `GenServer.call`, no ETS write, and no
  process is scheduled by a config change.
  """

  use QuotePushWeb, :channel

  alias QuotePush.Config.{Reader, Snapshot}

  @impl true
  def join("quotes:" <> institution_id, payload, socket) do
    with {:ok, socket} <- authorize(institution_id, payload, socket),
         {:ok, reader} <- Reader.bind(institution_id) do
      socket = assign(socket, :reader, reader)
      snapshot = Reader.get(reader)

      send(self(), :push)

      {:ok,
       %{
         institution_id: institution_id,
         rev: snapshot.rev,
         push_interval_ms: snapshot.push_interval_ms,
         symbols: Enum.take(snapshot.symbols, snapshot.max_symbols)
       }, socket}
    else
      :error -> {:error, %{reason: "unknown_institution"}}
      {:error, reason} -> {:error, %{reason: to_string(reason)}}
    end
  end

  # The ticket is established at socket connect time (`UserSocket.connect/3`) and
  # a join may also carry one; either is accepted, but joining with neither is
  # refused. This is not an identity provider — it is the minimum needed for the
  # push loop to be realistic without inventing one.
  defp authorize(_institution_id, payload, socket) do
    ticket = socket.assigns[:ticket] || payload["ticket"]

    if is_binary(ticket) and byte_size(ticket) > 0 do
      {:ok, socket}
    else
      {:error, :unauthorized}
    end
  end

  @impl true
  def handle_in("config", _payload, socket) do
    # Config reads are served by the reader, and config *writes* are deliberately
    # not available over a client socket — they go through the admin API so they
    # are rate-limited. Echo the revision so clients can detect staleness.
    {:reply, {:ok, %{rev: Reader.revision(socket.assigns.reader)}}, socket}
  end

  def handle_in("subscribe", %{"symbols" => symbols}, socket) when is_list(symbols) do
    {:reply, {:ok, %{subscribed: length(symbols)}}, socket}
  end

  def handle_in(_event, _payload, socket),
    do: {:reply, {:error, %{reason: "unsupported"}}, socket}

  @impl true
  def handle_info(:push, socket) do
    reader = socket.assigns.reader
    snapshot = Reader.get(reader)
    payload = build_batch(snapshot)

    push(socket, "quote", payload)

    # Interval comes from the snapshot just read, so an admin changing
    # push_interval_ms takes effect on the next tick without a message.
    Process.send_after(self(), :push, max(snapshot.push_interval_ms, 20))
    {:noreply, socket}
  end

  def handle_info(_msg, socket), do: {:noreply, socket}

  defp build_batch(%Snapshot{} = s) do
    if s.enabled do
      %{
        rev: s.rev,
        ts: System.system_time(:millisecond),
        quotes: Enum.take(s.symbols, min(s.batch_size, s.max_symbols))
      }
    else
      %{rev: s.rev, ts: System.system_time(:millisecond), quotes: []}
    end
  end
end
