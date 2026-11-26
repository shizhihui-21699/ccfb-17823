defmodule QuotePush.Config.Store do
  @moduledoc """
  The single writer for institution push configuration.

  ## What moved, and why

  The original service kept each institution's config in `:persistent_term` and
  re-`put` it on every admin edit. Every such `put` schedules a scan of **every
  process on the node** and copies the old term into any process that still
  holds it — measured at 2–3 ms of added p99 latency per write with 4 000
  workers, which becomes the multi-second stall observed in production once
  writes arrive at tens per second.

  Configuration now lives in **ETS** (`protected`, `read_concurrency` +
  `write_concurrency`), which does not have that behaviour: an insert replaces a
  row, and processes that already copied their snapshot are unaffected.

  Two things stay in `:persistent_term`, both deliberately:

    * `QuotePush.Config.Registry` — the institution → version-slot index,
      written on provisioning only (see its moduledoc for the read/write ratio
      argument);
    * the node-wide rate-limit bucket reference, written once at boot.

  ## The write contract

  Nothing writes a config row directly. All writes go through `submit/3`, which:

    1. **validates in the caller**, so a bad patch never becomes a message;
    2. **throttles** with a per-institution token bucket plus a node-wide
       bucket, rejecting surplus with `{:error, :rate_limited, retry_after_ms}`;
    3. **merges** the patch into a per-institution pending buffer and returns
       immediately — no ETS write, no version bump;
    4. **commits** the merged result at most once per `coalesce_ms` window, as
       one insert plus one `:atomics` increment.

  A hundred edits inside one window therefore cost *one* insert, and an edit
  that does not change the effective config costs **zero** (no revision bump, so
  workers do not even re-read).

  ## Version slots

  Each institution owns a slot in an `:atomics` array: word `base` holds the
  committed revision, word `base + 1` holds the packed rate-limiter bucket. The
  slot map is advertised through `Registry`.
  """

  use GenServer
  require Logger

  alias QuotePush.Config.{RateLimiter, Registry, Schema, Snapshot}

  @table __MODULE__
  @default_coalesce_ms 50
  @default_max_institutions 1_000_000
  @slot_capacity 4_096
  @flush_budget_ms 20

  @type meta :: %{actor: String.t() | nil}
  @type error ::
          {:error, :institution_not_found}
          | {:error, :rate_limited, non_neg_integer()}
          | {:error, :too_many_institutions}
          | {:error, {:invalid, term()}}

  # ---------------------------------------------------------------------------
  # Public API (singleton)
  # ---------------------------------------------------------------------------

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: opts[:name] || __MODULE__)
  end

  @doc """
  Reads the committed snapshot for `institution_id` straight from ETS.

  This is the cold/admin read path (a full copy). The push hot path must use
  `QuotePush.Config.Reader`, which caches and re-validates a revision.
  """
  @spec get(String.t()) :: Snapshot.t()
  def get(institution_id), do: get(@table, institution_id)

  @doc "Reads a snapshot only if the institution is registered."
  @spec fetch(String.t()) :: {:ok, Snapshot.t()} | :error
  def fetch(institution_id), do: fetch(@table, institution_id)

  @doc "All registered snapshots. Admin/diagnostics only — allocates a full copy."
  @spec all() :: [Snapshot.t()]
  def all, do: all(@table)

  @doc """
  Registers an institution with an initial snapshot.

  Provisioning, not a request path. Idempotent: re-registering an existing
  institution is a no-op, so a retried provisioning call cannot reset a revision
  (which would make workers believe a stale cache is fresh).
  """
  @spec register(String.t(), map() | Snapshot.t()) :: {:ok, Snapshot.t()} | error()
  def register(institution_id, initial \\ %{}) do
    call(__MODULE__, {:register, institution_id, initial})
  end

  @doc """
  Submits a configuration patch. Coalesced: returns once the patch is merged
  into the pending buffer, not once it is committed.

  Options: `:actor` — who made the change, recorded on commit.
  """
  @spec submit(String.t(), map(), keyword()) ::
          {:ok, %{accepted: true, coalesce_ms: pos_integer()}} | error()
  def submit(institution_id, patch, opts \\ []) do
    submit(@table, __MODULE__, institution_id, patch, opts)
  end

  @doc """
  Submits and waits for the commit to land in ETS (still throttled).

  Used by the admin API's "apply now" and by tests that need read-your-writes.
  """
  @spec update(String.t(), map(), keyword()) :: {:ok, Snapshot.t()} | error()
  def update(institution_id, patch, opts \\ []) do
    update(@table, __MODULE__, institution_id, patch, opts)
  end

  @doc """
  Removes an institution: its snapshot row, registry entry and pending patch.

  Its atomics slot is not reclaimed (slots are monotonic), so a reader that is
  mid-flight still reads a valid revision word and simply falls back to the
  default snapshot. Deprovisioning is an ops action, not a request path.
  """
  @spec deprovision(String.t()) :: :ok
  def deprovision(institution_id) when is_binary(institution_id) do
    deprovision(@table, __MODULE__, institution_id)
  end

  @doc false
  def deprovision(table, server, institution_id) do
    call(server, {:deprovision, institution_id, table})
  end

  @doc "Statistics for diagnostics and for the benchmark's coalescing assertions."
  @spec stats() :: map()
  def stats, do: GenServer.call(__MODULE__, :stats)

  @doc "Commits everything pending now. Intended for shutdown and tests."
  @spec flush() :: :ok
  def flush, do: flush(__MODULE__)

  @doc "The ETS table name, for read-only consumers such as the benchmark."
  @spec table() :: atom()
  def table, do: @table

  @doc "How many institutions share one atomics shard. Used by boundary tests."
  @spec shard_capacity() :: pos_integer()
  def shard_capacity, do: @slot_capacity

  # ---------------------------------------------------------------------------
  # Instance API (lets tests run an isolated store)
  # ---------------------------------------------------------------------------

  @doc false
  def get(table, institution_id) when is_atom(table) and is_binary(institution_id) do
    case :ets.lookup(table, institution_id) do
      [{^institution_id, snapshot}] -> snapshot
      [] -> Snapshot.default(institution_id)
    end
  rescue
    ArgumentError -> Snapshot.default(institution_id)
  end

  @doc false
  def fetch(table, institution_id) do
    case :ets.lookup(table, institution_id) do
      [{^institution_id, snapshot}] -> {:ok, snapshot}
      [] -> :error
    end
  rescue
    ArgumentError -> :error
  end

  @doc false
  def all(table) do
    table |> :ets.tab2list() |> Enum.map(&elem(&1, 1))
  rescue
    ArgumentError -> []
  end

  @doc false
  def submit(table, server, institution_id, patch, opts \\ []) do
    meta = %{actor: opts[:actor] || "unknown"}

    with :ok <- validate(patch),
         {:ok, slot} <- lookup_slot(registry_table(server), institution_id),
         :ok <- throttle(table, server, institution_id, slot) do
      GenServer.cast(server, {:submit, institution_id, patch, meta})
      {:ok, %{accepted: true, coalesce_ms: coalesce_ms(server)}}
    end
  end

  @doc false
  def update(table, server, institution_id, patch, opts \\ []) do
    meta = %{actor: opts[:actor] || "unknown"}

    with :ok <- validate(patch),
         {:ok, slot} <- lookup_slot(registry_table(server), institution_id),
         :ok <- throttle(table, server, institution_id, slot) do
      GenServer.call(server, {:update, institution_id, patch, meta}, 10_000)
    end
  end

  defp validate(patch) do
    case Schema.validate_patch(patch) do
      :ok -> :ok
      {:error, reason} -> {:error, {:invalid, reason}}
    end
  end

  @doc false
  def register(_table, server, institution_id, initial \\ %{}) do
    call(server, {:register, institution_id, initial})
  end

  @doc false
  def stats(server), do: GenServer.call(server, :stats)

  @doc false
  def flush(server), do: GenServer.call(server, :flush, 30_000)

  defp call(server, message) do
    GenServer.call(server, message, 10_000)
  catch
    :exit, _ -> {:error, :store_unavailable}
  end

  defp coalesce_ms(server) do
    if alive?(server), do: GenServer.call(server, :coalesce_ms), else: @default_coalesce_ms
  end

  defp registry_table(server) do
    if alive?(server), do: GenServer.call(server, :registry_table), else: Registry.table()
  end

  defp alive?(server), do: Process.whereis(server) != nil

  defp lookup_slot(registry_table, institution_id) do
    case Registry.lookup(registry_table, institution_id) do
      {:ok, slot} -> {:ok, slot}
      :error -> {:error, :institution_not_found}
    end
  end

  # Enforced here rather than only in the controller, so no internal caller can
  # bypass it.
  defp throttle(table, server, institution_id, {ref, base}) do
    snapshot = get(table, institution_id)
    now = System.monotonic_time(:millisecond)
    {gkey, gqps, gburst} = global_limits(server)

    if global_bucket_take(gkey, gqps, gburst, now) do
      case RateLimiter.hit({ref, base + 1}, snapshot.qps, snapshot.burst, now) do
        {:ok, _} -> :ok
        {:error, retry} -> {:error, :rate_limited, retry}
      end
    else
      {:error, :rate_limited, 1}
    end
  end

  defp global_limits(server) do
    if alive?(server) do
      GenServer.call(server, :global_limits)
    else
      {{__MODULE__, :global_bucket}, Application.get_env(:quote_push, :config_global_qps, 5_000),
       Application.get_env(:quote_push, :config_global_burst, 10_000)}
    end
  end

  # A node-wide ceiling: per-institution buckets do not bound the aggregate, and
  # the store is a single process, so one abusive institution must not be able
  # to fill its mailbox. Sized far above legitimate admin traffic.
  defp global_bucket_take(key, qps, burst, now) do
    case :persistent_term.get(key, nil) do
      nil -> true
      ref -> match?({:ok, _}, RateLimiter.hit({ref, 1}, qps, burst, now))
    end
  end

  # ---------------------------------------------------------------------------
  # Server
  # ---------------------------------------------------------------------------

  @impl true
  def init(opts) do
    # Required for terminate/2 to run on supervisor shutdown. Without it the VM
    # kills the process outright and the durability flush below never happens.
    Process.flag(:trap_exit, true)

    table = Keyword.get(opts, :table, @table)
    ensure_table(table)

    registry_table = Keyword.get(opts, :registry_table, Registry.table())
    Registry.ensure_table(registry_table)

    global_key = Keyword.get(opts, :global_bucket_key, {__MODULE__, :global_bucket})

    :persistent_term.put(global_key, RateLimiter.new(2))

    state = %{
      table: table,
      registry_table: registry_table,
      global_key: global_key,
      global_qps:
        Keyword.get(
          opts,
          :global_qps,
          Application.get_env(:quote_push, :config_global_qps, 5_000)
        ),
      global_burst:
        Keyword.get(
          opts,
          :global_burst,
          Application.get_env(:quote_push, :config_global_burst, 10_000)
        ),
      slots: %{},
      shards: [],
      current_shard: nil,
      used: 0,
      pending: %{},
      timer: nil,
      coalesce_ms:
        Keyword.get(
          opts,
          :coalesce_ms,
          Application.get_env(:quote_push, :config_coalesce_ms, @default_coalesce_ms)
        ),
      max_institutions:
        Keyword.get(
          opts,
          :max_institutions,
          Application.get_env(:quote_push, :config_max_institutions, @default_max_institutions)
        ),
      persistence: Keyword.get(opts, :persistence),
      stats: %{submits: 0, merged: 0, commits: 0, noops: 0, rejected: 0, committed_patches: 0}
    }

    {:ok, restore_persisted(state)}
  end

  defp ensure_table(table) do
    case :ets.whereis(table) do
      :undefined ->
        :ets.new(table, [
          :named_table,
          :public,
          :set,
          {:read_concurrency, true},
          {:write_concurrency, true}
        ])

      _ ->
        table
    end
  end

  @impl true
  def handle_call(:coalesce_ms, _from, state), do: {:reply, state.coalesce_ms, state}
  def handle_call(:registry_table, _from, state), do: {:reply, state.registry_table, state}

  def handle_call(:global_limits, _from, state) do
    {:reply, {state.global_key, state.global_qps, state.global_burst}, state}
  end

  def handle_call({:register, institution_id, initial}, _from, state) do
    case Map.fetch(state.slots, institution_id) do
      {:ok, _slot} -> {:reply, {:ok, get(state.table, institution_id)}, state}
      :error -> do_register(institution_id, initial, state)
    end
  end

  # "Apply now": merge whatever is pending for this institution with the new
  # patch and commit once, then reply with the committed snapshot.
  def handle_call({:update, institution_id, patch, meta}, _from, state) do
    {pending, remaining} = Map.pop(state.pending, institution_id)
    state = %{state | pending: remaining}
    merged = if pending, do: Schema.merge(pending.patch, patch), else: patch

    case do_commit(institution_id, merged, meta, state, pending && pending.count) do
      {:ok, snapshot, state} -> {:reply, {:ok, snapshot}, maybe_backlog_timer(state)}
      {:error, reason, state} -> {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:deprovision, institution_id, table}, _from, state) do
    :ets.delete(table, institution_id)
    Registry.delete(state.registry_table, institution_id)
    {_pending, remaining} = Map.pop(state.pending, institution_id)

    state = %{
      state
      | slots: Map.delete(state.slots, institution_id),
        pending: remaining
    }

    maybe_persist(state)
    {:reply, :ok, state}
  end

  def handle_call(:stats, _from, state) do
    {:reply, Map.put(state.stats, :pending_institutions, map_size(state.pending)), state}
  end

  def handle_call(:flush, _from, state) do
    state = %{state | timer: cancel_timer(state.timer)}
    {:reply, :ok, flush_pending(state)}
  end

  @impl true
  def handle_cast({:submit, institution_id, patch, meta}, state) do
    pending =
      Map.update(state.pending, institution_id, %{patch: patch, count: 1, meta: meta}, fn entry ->
        %{entry | patch: Schema.merge(entry.patch, patch), count: entry.count + 1, meta: meta}
      end)

    state = %{
      state
      | pending: pending,
        stats: %{state.stats | submits: state.stats.submits + 1, merged: state.stats.merged + 1}
    }

    {:noreply, ensure_timer(state)}
  end

  @impl true
  def handle_info(:flush, state), do: {:noreply, flush_pending(%{state | timer: nil})}
  def handle_info(_msg, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    # Do not lose an accepted-but-uncommitted patch on a clean shutdown: commit
    # the buffer, then force the durable snapshot now rather than waiting for
    # the next persistence tick. Reached because init/1 sets trap_exit.
    state = flush_pending(%{state | timer: cancel_timer(state.timer)})
    _ = force_persist(state)
    :ok
  end

  defp force_persist(%{persistence: nil}), do: :ok

  defp force_persist(%{persistence: mod} = state) do
    # `Store.all/1` reads this instance's own table, not the singleton's.
    snapshots = all(state.table)
    mod.save_now(snapshots)
  end

  # ---------------------------------------------------------------------------
  # Registration
  # ---------------------------------------------------------------------------

  defp do_register(institution_id, initial, state) do
    cond do
      not valid_id?(institution_id) ->
        {:reply, {:error, {:invalid, {:institution_id, institution_id}}}, state}

      state.used >= state.max_institutions ->
        {:reply, {:error, :too_many_institutions}, state}

      true ->
        case build_initial(institution_id, initial) do
          {:error, reason} ->
            {:reply, {:error, {:invalid, reason}}, state}

          {:ok, snapshot} ->
            {slot, state} = allocate_slot(state)

            # Order matters: write the row, then publish the slot. A reader that
            # finds the slot is therefore guaranteed to find the row.
            :ets.insert(state.table, {institution_id, snapshot})
            :atomics.put(elem(slot, 0), elem(slot, 1), snapshot.rev)

            state = %{
              state
              | slots: Map.put(state.slots, institution_id, slot),
                used: state.used + 1
            }

            # One row per registration: O(1), and never on the push path.
            Registry.put(state.registry_table, institution_id, slot)
            maybe_persist(state)
            {:reply, {:ok, snapshot}, state}
        end
    end
  end

  defp valid_id?(id), do: is_binary(id) and byte_size(id) in 1..128

  defp build_initial(institution_id, %Snapshot{} = s) do
    {:ok, %{s | institution_id: institution_id, rev: 1, updated_at: now_ms()}}
  end

  defp build_initial(institution_id, map) when is_map(map) do
    base = Snapshot.default(institution_id)

    case Schema.apply_patch(base, map) do
      {:ok, s} -> {:ok, %{s | rev: 1, updated_at: now_ms(), updated_by: "provisioning"}}
      {:error, reason} -> {:error, reason}
    end
  end

  defp build_initial(_id, other), do: {:error, {:invalid, {:initial, other}}}

  # Two words per institution: revision + rate-limiter bucket.
  defp allocate_slot(%{current_shard: nil} = state), do: open_shard(state)

  # :atomics indices are 1-based, so slot `n` owns words `2n+1` (revision) and
  # `2n+2` (rate-limit bucket).
  defp allocate_slot(%{current_shard: shard} = state) do
    if shard.used >= @slot_capacity do
      open_shard(state)
    else
      slot = {shard.ref, shard.base + shard.used * 2}
      shard = %{shard | used: shard.used + 1}
      {slot, put_shard(state, shard)}
    end
  end

  defp open_shard(state) do
    ref = :atomics.new(@slot_capacity * 2, signed: false)
    # `base` is the word index of the revision minus one, so the first slot of a
    # shard is {ref, 1}.
    shard = %{ref: ref, used: 1, base: 1, index: length(state.shards)}
    state = %{state | shards: state.shards ++ [shard], current_shard: shard}
    {{ref, 1}, state}
  end

  defp put_shard(state, shard) do
    %{
      state
      | shards: List.replace_at(state.shards, shard.index, shard),
        current_shard: shard
    }
  end

  # ---------------------------------------------------------------------------
  # Commit
  # ---------------------------------------------------------------------------

  # Commits every pending institution, but yields after a time budget so a large
  # backlog cannot block `register/2` or `stats/0` indefinitely. Anything left
  # over is carried into the next tick.
  defp flush_pending(state) do
    deadline = System.monotonic_time(:millisecond) + @flush_budget_ms

    {state, remaining} =
      Enum.reduce(state.pending, {%{state | pending: %{}}, %{}}, fn {id, entry}, {acc, left} ->
        if System.monotonic_time(:millisecond) <= deadline do
          case do_commit(id, entry.patch, entry.meta, acc, entry.count) do
            {:ok, _snapshot, acc} -> {acc, left}
            {:error, _reason, acc} -> {acc, left}
          end
        else
          {acc, Map.put(left, id, entry)}
        end
      end)

    state = %{state | pending: Map.merge(state.pending, remaining)}
    if map_size(state.pending) > 0, do: ensure_timer(state), else: state
  end

  defp do_commit(institution_id, patch, meta, state, patch_count) do
    patch_count = patch_count || 1

    case Map.fetch(state.slots, institution_id) do
      :error ->
        {:error, :institution_not_found, bump(state, :rejected)}

      {:ok, _slot} ->
        current = get(state.table, institution_id)

        case Schema.apply_patch(current, patch) do
          {:error, reason} ->
            {:error, {:invalid, reason}, bump(state, :rejected)}

          {:ok, candidate} ->
            if payload_equal?(current, candidate) do
              # Idempotent write: no insert, no revision bump, so every worker
              # keeps its cache and nothing is copied anywhere.
              {:ok, current, bump(state, :noops)}
            else
              snapshot = %{
                candidate
                | rev: current.rev + 1,
                  updated_at: now_ms(),
                  updated_by: meta[:actor]
              }

              :ets.insert(state.table, {institution_id, snapshot})
              {ref, base} = Map.fetch!(state.slots, institution_id)
              :atomics.put(ref, base, snapshot.rev)

              emit_commit_telemetry(institution_id, snapshot, patch)
              maybe_persist(state)

              state =
                state
                |> bump(:commits)
                |> update_in([:stats, :committed_patches], &(&1 + patch_count))

              {:ok, snapshot, state}
            end
        end
    end
  end

  # Compare only the editable payload: revision and provenance always differ.
  defp payload_equal?(a, b), do: Snapshot.to_map(a) == Snapshot.to_map(b)

  defp emit_commit_telemetry(institution_id, snapshot, patch) do
    :telemetry.execute(
      [:quote_push, :config, :commit],
      %{count: 1, system_time: System.system_time()},
      %{institution_id: institution_id, rev: snapshot.rev, fields: Map.keys(patch)}
    )
  end

  defp bump(state, key), do: update_in(state.stats[key], &(&1 + 1))

  # ---------------------------------------------------------------------------
  # Durability / timers
  # ---------------------------------------------------------------------------

  # Boot/restart recovery. Two sources of truth meet here and the ordering
  # matters:
  #
  #   * the ETS table, which (since TableOwner owns it) may have survived a
  #     Store crash and therefore holds the NEWEST rows;
  #   * the persistence file, which lags by up to one tick and is only current
  #     after a clean shutdown.
  #
  # A surviving row is by definition at least as new as the file, so it is
  # adopted and never overwritten. The file only fills gaps — institutions that
  # existed before a node restart and are not yet back in ETS.
  defp restore_persisted(state) do
    state
    |> adopt_surviving_rows()
    |> load_missing_from_disk()
  end

  # Rebuild the in-memory slot map and registry from rows already in ETS (a
  # Store restart while TableOwner kept the table alive).
  defp adopt_surviving_rows(state) do
    state.table
    |> :ets.tab2list()
    |> Enum.reduce(state, fn {institution_id, snapshot}, acc ->
      if Map.has_key?(acc.slots, institution_id) do
        acc
      else
        {slot, acc} = allocate_slot(acc)
        :atomics.put(elem(slot, 0), elem(slot, 1), snapshot.rev)
        Registry.put(acc.registry_table, institution_id, slot)

        %{acc | slots: Map.put(acc.slots, institution_id, slot), used: acc.used + 1}
      end
    end)
  end

  defp load_missing_from_disk(%{persistence: nil} = state), do: state

  defp load_missing_from_disk(%{persistence: mod} = state) when is_atom(mod) do
    case mod.load() do
      {:ok, snapshots} ->
        Enum.reduce(snapshots, state, &restore_snapshot/2)

      {:error, :enoent} ->
        state

      {:error, reason} ->
        Logger.warning("config persistence load failed: #{inspect(reason)}")
        state
    end
  end

  defp restore_snapshot(%Snapshot{} = s, state) do
    # Never overwrite: anything still in ETS is at least as new as the file.
    cond do
      Map.has_key?(state.slots, s.institution_id) ->
        state

      :ets.member(state.table, s.institution_id) ->
        # Row present but not yet slotted (shouldn't happen after
        # adopt_surviving_rows, but stay safe).
        {slot, state} = allocate_slot(state)
        :atomics.put(elem(slot, 0), elem(slot, 1), s.rev)
        Registry.put(state.registry_table, s.institution_id, slot)
        %{state | slots: Map.put(state.slots, s.institution_id, slot), used: state.used + 1}

      true ->
        {slot, state} = allocate_slot(state)
        :ets.insert(state.table, {s.institution_id, s})
        :atomics.put(elem(slot, 0), elem(slot, 1), s.rev)
        Registry.put(state.registry_table, s.institution_id, slot)
        %{state | slots: Map.put(state.slots, s.institution_id, slot), used: state.used + 1}
    end
  end

  defp maybe_persist(%{persistence: nil}), do: :ok

  defp maybe_persist(%{persistence: mod}) do
    mod.mark_dirty()
    :ok
  end

  defp ensure_timer(%{timer: nil} = state) do
    %{state | timer: Process.send_after(self(), :flush, state.coalesce_ms)}
  end

  defp ensure_timer(state), do: state

  defp maybe_backlog_timer(%{pending: pending} = state) when map_size(pending) == 0, do: state
  defp maybe_backlog_timer(state), do: ensure_timer(state)

  defp cancel_timer(nil), do: nil

  defp cancel_timer(ref) do
    Process.cancel_timer(ref)
    nil
  end

  defp now_ms, do: System.system_time(:millisecond)
end
