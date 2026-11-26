defmodule QuotePush.Config.Schema do
  @moduledoc """
  Validation and patch-merge rules for institution push configuration.

  Validation happens twice on purpose:

    * at **submit** time, so an admin gets an immediate `422` instead of a
      silently dropped update;
    * at **commit** time, on the merged result, so a sequence of individually
      valid patches cannot produce an invalid combination.

  Unknown keys are rejected rather than stored. This bounds the size of a
  stored snapshot (an abusive client cannot grow a row without limit) and turns
  typos into errors instead of dead config.
  """

  alias QuotePush.Config.Snapshot

  @integer_fields [
    {:push_interval_ms, 20, 60_000},
    {:batch_size, 1, 2_000},
    {:max_symbols, 1, 10_000}
  ]
  @limit_fields [{:qps, 1, 1_000_000}, {:burst, 1, 1_000_000}]
  @max_symbols_entries 10_000
  @top_level_keys [:push_interval_ms, :batch_size, :max_symbols, :enabled, :symbols, :limits]

  @doc "Keys an administrator may set."
  @spec editable_keys() :: [atom()]
  def editable_keys, do: @top_level_keys

  @doc "Validates a (possibly partial) patch."
  @spec validate_patch(map()) :: :ok | {:error, term()}
  def validate_patch(patch) when is_map(patch) do
    Enum.reduce_while(patch, :ok, fn {key, value}, :ok ->
      case validate_field(key, value) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  def validate_patch(other), do: {:error, {:invalid_patch, other}}

  defp validate_field(key, value) when key in [:push_interval_ms, :batch_size, :max_symbols] do
    {_, min, max} = List.keyfind(@integer_fields, key, 0)
    validate_integer(key, value, min, max)
  end

  defp validate_field(:enabled, value) when is_boolean(value), do: :ok
  defp validate_field(:enabled, value), do: {:error, {:invalid, :enabled, value}}

  defp validate_field(:symbols, value) when is_list(value) do
    cond do
      length(value) > @max_symbols_entries ->
        {:error, {:invalid, :symbols, :too_many}}

      not Enum.all?(value, &(is_binary(&1) and byte_size(&1) in 1..32)) ->
        {:error, {:invalid, :symbols, :entry}}

      true ->
        :ok
    end
  end

  defp validate_field(:symbols, value), do: {:error, {:invalid, :symbols, value}}

  defp validate_field(:limits, value) when is_map(value) do
    Enum.reduce_while(value, :ok, fn {k, v}, :ok ->
      case List.keyfind(@limit_fields, k, 0) do
        {_, min, max} ->
          case validate_integer(k, v, min, max) do
            :ok -> {:cont, :ok}
            error -> {:halt, error}
          end

        nil ->
          {:halt, {:error, {:unknown_key, "limits." <> to_string(k)}}}
      end
    end)
  end

  defp validate_field(:limits, value), do: {:error, {:invalid, :limits, value}}

  defp validate_field(key, _value), do: {:error, {:unknown_key, to_string(key)}}

  defp validate_integer(key, value, min, max) do
    if is_integer(value) and value >= min and value <= max do
      :ok
    else
      {:error, {:out_of_range, key, min, max, value}}
    end
  end

  @doc """
  Deep-merges `patch` into `base`. A `nil` value removes the key; nested maps
  are merged recursively.
  """
  @spec merge(map(), map()) :: map()
  def merge(base, patch) when is_map(base) and is_map(patch) do
    Enum.reduce(patch, base, fn
      {key, nil}, acc ->
        Map.delete(acc, key)

      {key, value}, acc when is_map(value) ->
        Map.put(acc, key, merge(Map.get(acc, key, %{}), value))

      {key, value}, acc ->
        Map.put(acc, key, value)
    end)
  end

  @doc """
  Applies `patch` to `snapshot` and returns the new snapshot (revision and
  provenance fields untouched — the writer stamps them).
  """
  @spec apply_patch(Snapshot.t(), map()) :: {:ok, Snapshot.t()} | {:error, term()}
  def apply_patch(%Snapshot{} = base, patch) when is_map(patch) do
    merged = base |> Snapshot.to_map() |> merge(patch)

    with :ok <- validate_patch(merged) do
      {:ok, Snapshot.from_map(base, merged)}
    end
  end
end
