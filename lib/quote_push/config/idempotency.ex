defmodule QuotePush.Config.Idempotency do
  @moduledoc """
  A bounded, expiring cache of admin write responses keyed by
  `Idempotency-Key`.

  Purpose is narrow: a client that *retries* an edit (timeout, dropped
  connection) must not consume another unit of rate-limit budget or produce a
  second commit. A client that *loops* sends a new key each time and is handled
  by the rate limiter, not here.

  Deliberately not in `:persistent_term`: entries change on the request path,
  which is precisely the pattern that caused the incident.
  """

  use GenServer

  @table __MODULE__
  @default_ttl_ms 60_000
  @default_max_entries 50_000
  @sweep_ms 30_000

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: opts[:name] || __MODULE__)
  end

  @doc "Returns a cached response for `key`, or `:miss`."
  @spec fetch(String.t()) :: {:ok, map()} | :miss
  def fetch(key), do: fetch(@table, key)

  @doc false
  @spec fetch(atom(), String.t()) :: {:ok, map()} | :miss
  def fetch(table, key) when is_binary(key) do
    now = System.monotonic_time(:millisecond)

    case :ets.lookup(table, key) do
      [{^key, expires_at, response}] when expires_at > now -> {:ok, response}
      _ -> :miss
    end
  rescue
    ArgumentError -> :miss
  end

  @doc "Remembers `response` for `key` for the configured TTL."
  @spec store(String.t(), map()) :: :ok
  def store(key, response), do: store(@table, key, response)

  @doc false
  @spec store(atom(), String.t(), map()) :: :ok
  def store(table, key, response) when is_binary(key) and is_map(response) do
    ttl = Application.get_env(:quote_push, :idempotency_ttl_ms, @default_ttl_ms)
    expires_at = System.monotonic_time(:millisecond) + ttl
    :ets.insert(table, {key, expires_at, response})
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc false
  def table, do: @table

  @impl true
  def init(opts) do
    :ets.new(@table, [:named_table, :public, :set, {:read_concurrency, true}])

    sweep_ms = Keyword.get(opts, :sweep_ms, @sweep_ms)
    Process.send_after(self(), :sweep, sweep_ms)

    state = %{
      table: @table,
      sweep_ms: sweep_ms,
      ttl_ms:
        Keyword.get(
          opts,
          :ttl_ms,
          Application.get_env(:quote_push, :idempotency_ttl_ms, @default_ttl_ms)
        ),
      max_entries: Keyword.get(opts, :max_entries, @default_max_entries)
    }

    {:ok, state}
  end

  @impl true
  def handle_info(:sweep, state) do
    now = System.monotonic_time(:millisecond)
    # match_spec on the expiry column: no full-row decode.
    :ets.select_delete(state.table, [{{:_, :"$1", :_}, [{:"=<", :"$1", now}], [true]}])

    if :ets.info(state.table, :size) > state.max_entries do
      trim(state.table, state.max_entries)
    end

    Process.send_after(self(), :sweep, state.sweep_ms)
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Hard cap: drop the oldest entries so a key-spraying client cannot grow the
  # table without bound.
  defp trim(table, max) do
    excess = :ets.info(table, :size) - max

    if excess > 0 do
      table
      |> :ets.tab2list()
      |> Enum.sort_by(&elem(&1, 1))
      |> Enum.take(excess)
      |> Enum.each(fn {key, _, _} -> :ets.delete(table, key) end)
    end
  end
end
