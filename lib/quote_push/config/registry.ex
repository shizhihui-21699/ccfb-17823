defmodule QuotePush.Config.Registry do
  @moduledoc """
  The institution → version-slot index.

  ## Why this is ETS, not `:persistent_term`

  An earlier draft of this module kept the whole `id → slot` map in a single
  `:persistent_term` key, arguing that lookups are copy-free. That reasoning does
  not survive its own cost model:

    * `:persistent_term.put/2` is proportional to the number of terms already
      stored (the key hash table is copied), **and** every new value becomes a new
      literal, so rebuilding an N-entry map on each of N registrations is O(N²)
      literals. Measuring it, registering 5 000 institutions exhausted the
      literal allocator.
    * That is the *same* pathology as the incident — an unindexed, ever-growing
      write behind a hot-looking structure — just reached through provisioning
      instead of the admin API.

  A registry entry is read **once per client connection** (at channel join) and
  written **once per provisioned institution**. Neither is a per-tick path, so
  the ~100 ns of a concurrent ETS read at join is irrelevant, and ETS bounds the
  write to one row.

  ## What remains in `:persistent_term`

  `QuotePush.Config.Store` keeps a single, boot-time **machine-word** reference to
  the node-wide limiter there. It is written once per node lifetime and read by
  every throttled write. Because it is one word, even a hypothetical replacement
  would not trigger a global GC — which is exactly the property that makes a
  value safe to keep there and a growing map unsafe.
  """

  @shard_size 4_096

  @typedoc "A slot is the atomics shard holding this institution's revision."
  @type slot :: {shard :: reference(), index :: pos_integer()}

  @doc "The ETS table holding `{institution_id, slot}` rows."
  @spec table() :: atom()
  def table, do: __MODULE__

  @doc false
  def ensure_table(table \\ __MODULE__) do
    case :ets.whereis(table) do
      :undefined ->
        # Public: the table owner is a different process from the store that
        # writes it (see QuotePush.Config.TableOwner).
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

  @doc """
  Looks up an institution's version slot.

  One ETS read; the result is a tiny `{ref, index}` tuple. Called once per
  connection, not per push tick.
  """
  @spec lookup(String.t()) :: {:ok, slot()} | :error
  def lookup(institution_id), do: lookup(__MODULE__, institution_id)

  @doc false
  @spec lookup(atom(), String.t()) :: {:ok, slot()} | :error
  def lookup(table, institution_id) when is_binary(institution_id) do
    case :ets.lookup(table, institution_id) do
      [{^institution_id, slot}] -> {:ok, slot}
      [] -> :error
    end
  rescue
    ArgumentError -> :error
  end

  @doc "All currently registered institution ids. Admin/boot use only."
  @spec institution_ids() :: [String.t()]
  def institution_ids do
    __MODULE__ |> :ets.select([{{:"$1", :_}, [], [:"$1"]}])
  rescue
    ArgumentError -> []
  end

  @doc "Adds or replaces one institution's slot. Only `Store` calls this."
  @spec put(atom(), String.t(), slot()) :: :ok
  def put(table, institution_id, {ref, base} = _slot)
      when is_reference(ref) and is_integer(base) do
    :ets.insert(table, {institution_id, {ref, base}})
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc "Removes an institution's slot. Only `Store` calls this."
  @spec delete(atom(), String.t()) :: :ok
  def delete(table, institution_id) do
    :ets.delete(table, institution_id)
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc "Number of revision slots in one atomics shard."
  @spec shard_size() :: pos_integer()
  def shard_size, do: @shard_size
end
