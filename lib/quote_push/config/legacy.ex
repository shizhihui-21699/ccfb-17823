defmodule QuotePush.Config.Legacy do
  @moduledoc """
  The pre-migration implementation, kept as an executable record of the failure
  mode and as the baseline for `mix quote_push.bench`.

  ## The defect

  Every institution's config was one `:persistent_term` term, rewritten on each
  admin edit:

      :persistent_term.put({:config, institution_id}, cfg)

  Erlang's own documentation says what that costs: a `put` of a complex term
  *"initiates a global garbage collection"* that schedules **every process on
  the node** to scan its heap, and copies the term into any process still using
  the old value (at most two at a time). With hundreds of thousands of channel
  processes this is not a per-write cost — it is a per-write *stall*, and at
  tens of writes per second the stalls overlap into the multi-second push
  latency the incident reported.

  Two amplifiers made it worse in the original code:

    * `handle_call` writes were not coalesced, so a client looping on the admin
      endpoint produced one `put` per request;
    * each write also `put` a second key (`readers_seen` counter) for
      observability, doubling the scan frequency.

  ## Why it is still here

  Deleting it outright would make the regression untestable. `mix quote_push.bench`
  runs the same workload against this module and `QuotePush.Config.Store` and
  prints both. `QuotePush.Config.Audit` scans this file as the canonical list of
  the write paths that had to be found and classified.

  **Do not call this from application code.** It exists only for the benchmark
  and the audit.
  """

  @config_key_prefix :legacy_config

  @doc """
  The original write path #1: full replace on every admin edit.

  Called from the admin controller's `update` action — i.e. once per HTTP
  request, at whatever rate the client chooses.
  """
  @spec put_config(String.t(), map()) :: :ok
  def put_config(institution_id, config) do
    :persistent_term.put({@config_key_prefix, institution_id}, config)
    bump_readers_seen(institution_id)
    :ok
  end

  @doc """
  The original write path #2: an observability counter, also a persistent term.

  Read on every push tick to decide whether to re-read config; rewritten on
  every admin edit. This one existed only because the counter was
  "conveniently" next to the config.
  """
  @spec bump_readers_seen(String.t()) :: :ok
  def bump_readers_seen(institution_id) do
    key = {@config_key_prefix, :readers_seen, institution_id}
    n = :persistent_term.get(key, 0)
    :persistent_term.put(key, n + 1)
    :ok
  end

  @doc "The original read path: copy-free, and that is the only thing it got right."
  @spec get_config(String.t()) :: map()
  def get_config(institution_id) do
    :persistent_term.get({@config_key_prefix, institution_id})
  end

  @doc """
  The original provisioning path: path #3, a `put` on institution creation.
  """
  @spec provision(String.t(), map()) :: :ok
  def provision(institution_id, config) do
    :persistent_term.put({@config_key_prefix, institution_id}, config)
    :ok
  end

  @doc """
  The original deprovision path: path #4, an `erase`, which triggers the same
  global GC as a `put`.
  """
  @spec deprovision(String.t()) :: :ok
  def deprovision(institution_id) do
    :persistent_term.erase({@config_key_prefix, institution_id})
    :persistent_term.erase({@config_key_prefix, :readers_seen, institution_id})
    :ok
  end

  @doc "Every persistent term this module has created. Audit/benchmark use only."
  @spec keys() :: [tuple()]
  def keys do
    :persistent_term.get()
    |> Enum.map(&elem(&1, 0))
    |> Enum.filter(&match?({@config_key_prefix, _}, &1))
  end

  @doc "Clears all terms this module owns."
  @spec reset() :: :ok
  def reset do
    for key <- keys(), do: :persistent_term.erase(key)
    :ok
  end
end
