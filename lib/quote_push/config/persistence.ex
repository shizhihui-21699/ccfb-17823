defmodule QuotePush.Config.Persistence do
  @doc """
  Durable copy of the configurable state, written off the request path.

  The store is the runtime source of truth; this module is the *restart* story.
  Two properties matter:

    * **Coalesced.** `mark_dirty/0` only sets a flag. The snapshot is written by
      a periodic `GenServer` tick, so a burst of admin edits produces one fsync,
      never one per edit. (A per-edit `:file.write` would be the same mistake as
      a per-edit `:persistent_term.put`, one layer down.)
    * **Atomic.** Writes go to a temp file and are renamed over the target, so a
      crash mid-write cannot leave a truncated config that fails to load.

  Format is `:erlang.term_to_binary/2` with the version tag inside, so a format
  change is detected rather than silently mis-parsed. Bytes are decoded with
  `:safe`, refusing to construct new atoms from a file that could be tampered
  with.
  """

  use GenServer
  require Logger

  alias QuotePush.Config.{Snapshot, Store}

  @version 1
  @default_interval_ms 5_000
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      type: :worker
    }
  end

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: opts[:name] || __MODULE__)
  end

  @doc "Marks state dirty; the writer flushes on its next tick. Cheap, cast-free."
  @spec mark_dirty() :: :ok
  def mark_dirty do
    :persistent_term.put({__MODULE__, :dirty}, true)
    :ok
  rescue
    # persistent_term is always available; this is belt-and-braces in case the
    # module is used before the app starts.
    _ -> :ok
  end

  @doc "Forces an immediate flush (shutdown path)."
  @spec flush() :: :ok | {:error, term()}
  def flush, do: GenServer.call(__MODULE__, :flush, 30_000)

  @doc """
  Writes `snapshots` to disk synchronously, regardless of the dirty flag.

  Called from `Store.terminate/2` so a clean shutdown never drops the last
  committed state, and available to ops as an explicit checkpoint. Goes straight
  to the file rather than through this GenServer, so it works even when the
  writer is already shutting down.
  """
  @spec save_now([Snapshot.t()]) :: :ok | {:error, term()}
  def save_now(snapshots) do
    # Read the configured path directly rather than calling the writer process:
    # during a supervisor shutdown the writer may already be dead when Store
    # terminates, and this is the call that must not fail.
    save(snapshots, default_path())
  end

  @doc """
  Loads all snapshots. Called by `Store` during its init.

  Returns `{:error, :enoent}` for a first boot so the store can treat a missing
  file as "nothing to restore" rather than an error.
  """
  @spec load() :: {:ok, [Snapshot.t()]} | {:error, term()}
  def load(path \\ default_path()) do
    case File.read(path) do
      {:ok, bin} ->
        case safe_binary_to_term(bin) do
          {:ok, {@version, snapshots}} when is_list(snapshots) -> {:ok, snapshots}
          {:ok, {other, _}} -> {:error, {:unsupported_version, other}}
          {:ok, _} -> {:error, :malformed}
          {:error, reason} -> {:error, reason}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # `:safe` refuses to construct new atoms or funs from a file that could have
  # been tampered with.
  defp safe_binary_to_term(bin) do
    {:ok, :erlang.binary_to_term(bin, [:safe])}
  rescue
    ArgumentError -> {:error, :malformed}
  end

  @doc "Writes the given snapshots atomically."
  @spec save([Snapshot.t()], Path.t()) :: :ok | {:error, term()}
  def save(snapshots, path \\ default_path()) do
    bin = :erlang.term_to_binary({@version, snapshots}, [:compressed])
    tmp = path <> ".tmp"

    with :ok <- File.mkdir_p(Path.dirname(path)),
         :ok <- File.write(tmp, bin, [:sync]),
         :ok <- File.rename(tmp, path) do
      :ok
    end
  end

  @doc false
  def default_path do
    Application.get_env(
      :quote_push,
      :config_persistence_path,
      Path.join(:code.priv_dir(:quote_push), "config_snapshots.bin")
    )
  end

  # ---------------------------------------------------------------------------
  # Server
  # ---------------------------------------------------------------------------

  @impl true
  def init(opts) do
    interval = Keyword.get(opts, :interval_ms, @default_interval_ms)
    path = Keyword.get(opts, :path, default_path())
    schedule(interval)
    {:ok, %{path: path, interval: interval, writes: 0}}
  end

  @impl true
  def handle_call(:flush, _from, state) do
    {reply, state} = maybe_write(state)
    {:reply, reply, state}
  end

  def handle_call(:path, _from, state), do: {:reply, state.path, state}

  @impl true
  def handle_info(:tick, state) do
    state =
      case maybe_write(state) do
        {:ok, state} ->
          state

        {{:error, reason}, state} ->
          Logger.error("config persistence write failed: #{inspect(reason)}")
          state
      end

    schedule(state.interval)
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  defp maybe_write(state) do
    if :persistent_term.get({__MODULE__, :dirty}, false) do
      :persistent_term.put({__MODULE__, :dirty}, false)

      case save(Store.all(), state.path) do
        :ok ->
          {:ok, %{state | writes: state.writes + 1}}

        {:error, reason} ->
          # Re-arm so the next tick retries.
          :persistent_term.put({__MODULE__, :dirty}, true)
          {{:error, reason}, state}
      end
    else
      {:ok, state}
    end
  end

  defp schedule(interval), do: Process.send_after(self(), :tick, interval)
end
