defmodule QuotePush.Config.Snapshot do
  @moduledoc """
  An immutable, per-institution view of the push configuration.

  A snapshot is the term stored in ETS and handed to the push hot path. It is
  a plain struct of scalars (plus one `symbols` list), which means:

    * reading it from `:ets` copies it into the caller's heap cheaply;
    * a worker may cache one in its process dictionary without ever retaining a
      `:persistent_term` value (which is what turns a config write into a
      global GC — see `QuotePush.Config.Legacy`).

  The `rev` field is bumped on every committed change, so a worker can tell a
  stale snapshot from a fresh one with a single integer comparison.
  """

  @type t :: %__MODULE__{
          institution_id: String.t(),
          rev: non_neg_integer(),
          push_interval_ms: pos_integer(),
          batch_size: pos_integer(),
          max_symbols: pos_integer(),
          enabled: boolean(),
          symbols: [String.t()],
          qps: pos_integer(),
          burst: pos_integer(),
          updated_at: integer() | nil,
          updated_by: String.t() | nil
        }

  defstruct institution_id: nil,
            rev: 0,
            push_interval_ms: 1_000,
            batch_size: 32,
            max_symbols: 200,
            enabled: true,
            symbols: [],
            qps: 1_000,
            burst: 2_000,
            updated_at: nil,
            updated_by: nil

  @doc "The config used for an institution that has never been configured."
  @spec default(String.t()) :: t()
  def default(institution_id), do: %__MODULE__{institution_id: institution_id}

  @doc """
  Projects the struct into the editable map shape (the shape an admin sends).

  `limits` is nested to mirror the public API, not the struct.
  """
  @spec to_map(t()) :: map()
  def to_map(%__MODULE__{} = s) do
    %{
      push_interval_ms: s.push_interval_ms,
      batch_size: s.batch_size,
      max_symbols: s.max_symbols,
      enabled: s.enabled,
      symbols: s.symbols,
      limits: %{qps: s.qps, burst: s.burst}
    }
  end

  @doc """
  Writes a validated editable map back into a snapshot, keeping identity and
  revision fields from `base`.
  """
  @spec from_map(t(), map()) :: t()
  def from_map(%__MODULE__{} = base, map) when is_map(map) do
    limits = Map.get(map, :limits, %{})

    %{
      base
      | push_interval_ms: Map.get(map, :push_interval_ms, base.push_interval_ms),
        batch_size: Map.get(map, :batch_size, base.batch_size),
        max_symbols: Map.get(map, :max_symbols, base.max_symbols),
        enabled: Map.get(map, :enabled, base.enabled),
        symbols: Map.get(map, :symbols, base.symbols),
        qps: Map.get(limits, :qps, base.qps),
        burst: Map.get(limits, :burst, base.burst)
    }
  end

  @doc "JSON-ready representation for the admin API."
  @spec to_json(t()) :: map()
  def to_json(%__MODULE__{} = s) do
    s
    |> to_map()
    |> Map.merge(%{
      institution_id: s.institution_id,
      rev: s.rev,
      updated_at: s.updated_at,
      updated_by: s.updated_by
    })
  end
end
