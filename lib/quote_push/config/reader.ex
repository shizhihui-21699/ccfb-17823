defmodule QuotePush.Config.Reader do
  @moduledoc """
  The push hot path's configuration reader.

  ## The design constraint

  The naive migration ("just read ETS") *does* regress reads: a bare
  `:ets.lookup/2` costs ~90–150 ns against ~37–39 ns for
  `:persistent_term.get/1`, and a per-tick push loop pays that on every tick.
  That is the regression the brief forbids.

  So the hot path does **not** go to ETS on every read. It keeps the last
  snapshot it saw in its own process dictionary and validates it against the
  institution's revision counter in `:atomics`:

      rev = :atomics.get(ref, base)           # ~22 ns, no lock, no copy
      case Process.get(cache_key) do
        {^id, ^rev, snapshot} -> snapshot      # ~16 ns more
        _ -> reload_from_ets()                # ~90 ns, once per revision
      end

  Steady-state cost is one `:atomics` read plus a process-dictionary hit, which
  is at or below `:persistent_term.get/1`. Reads never regress, and the ETS copy
  is paid once per *revision change per process* rather than once per tick.

  ## Why the cache lives in the process, not in `:persistent_term`

  This is the crux of the migration. A process that holds a `:persistent_term`
  value across an update of that term gets the value **copied into its heap** —
  measured at 2 330 → 8 332 590 heap words across ten holders after a single
  write. With ETS, a cached snapshot is an ordinary heap copy the process
  already owns; replacing the row in ETS touches nothing.

  The trade-off is one snapshot per process instead of one shared term. A
  `Snapshot` is a small struct (a handful of scalars and one symbol list), so the
  memory is bounded and proportional to the number of live connections — which
  is the right thing to scale with.

  ## Staleness

  Bounded by one read cycle: a worker sees a committed change on its next call
  to `get/1`. No subscription, no message to miss, no per-process state to clean
  up on disconnect.
  """

  alias QuotePush.Config.{Registry, Snapshot, Store}

  @cache_key :quote_push_config_cache

  @typedoc """
  A bound handle. Cheap to build (one `:persistent_term` read at bind time) and
  reusable for the life of a connection.
  """
  @type t :: %__MODULE__{
          institution_id: String.t(),
          ref: reference(),
          base: non_neg_integer(),
          table: atom()
        }

  defstruct [:institution_id, :ref, :base, table: Store.table()]

  @doc """
  Binds a handle for `institution_id`. Call once per connection, at join time.

  Returns `:error` for an unknown institution rather than silently serving the
  default config, so a channel cannot subscribe a client to a phantom tenant.
  """
  @spec bind(String.t()) :: {:ok, t()} | :error
  def bind(institution_id) when is_binary(institution_id) do
    bind(Registry.table(), Store.table(), institution_id)
  end

  @doc false
  @spec bind(atom(), atom(), String.t()) :: {:ok, t()} | :error
  def bind(registry_table, table, institution_id) do
    case Registry.lookup(registry_table, institution_id) do
      {:ok, {ref, base}} ->
        {:ok, %__MODULE__{institution_id: institution_id, ref: ref, base: base, table: table}}

      :error ->
        :error
    end
  end

  @doc """
  Returns the institution's current committed snapshot.

  This is the function the push loop calls. It never raises: a handle whose slot
  has vanished (institution deprovisioned) falls back to the default config for
  that institution, which disables its pushes rather than crashing the worker.
  """
  @spec get(t()) :: Snapshot.t()
  def get(%__MODULE__{institution_id: id, ref: ref, base: base, table: table}) do
    rev = :atomics.get(ref, base)

    case Process.get(@cache_key) do
      {^id, ^rev, snapshot} ->
        snapshot

      _ ->
        snapshot = Store.get(table, id)
        # Cache under the revision read *before* the ETS lookup. A commit landing
        # in between makes the cached row newer than its rev, which only costs
        # one extra reload on the next tick — never a stale hit. Caching the
        # opposite way round (older row under newer rev) would be unsafe.
        Process.put(@cache_key, {id, rev, snapshot})
        snapshot
    end
  end

  @doc "Reads the current revision without loading the snapshot. Diagnostics only."
  @spec revision(t()) :: non_neg_integer()
  def revision(%__MODULE__{ref: ref, base: base}), do: :atomics.get(ref, base)

  @doc "Drops this process's cache. Call when a connection's institution changes."
  @spec invalidate() :: :ok
  def invalidate do
    Process.delete(@cache_key)
    :ok
  end
end
