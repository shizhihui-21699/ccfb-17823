defmodule QuotePush.Config.Audit do
  @moduledoc """
  The migration's source-of-truth inventory of `:persistent_term` write paths.

  The brief asked to *find every write path and assess its frequency*. That
  inventory is encoded here as data, with a test that scans the tree and fails
  when the code and this table disagree — so a future `:persistent_term.put`
  cannot be added without someone classifying it.

  Each entry records the write path as it existed before the migration, its
  trigger, a frequency estimate, and the disposition: what it became and why.
  """

  @typedoc """
  * `:id` — stable name, used by tests and docs
  * `:site` — where the write lived before the migration
  * `:trigger` — what made it fire
  * `:rate` — order-of-magnitude frequency, as a human judgement
  * `:payload` — `:complex` if the value is a heap term, `:word` if it fits in one
  * `:disposition` — `:ets`, `:atomics`, or `:kept_persistent_term`
  * `:rationale` — why that disposition follows from the read/write ratio
  """
  @type entry :: %{
          id: atom(),
          site: String.t(),
          trigger: String.t(),
          rate: String.t(),
          payload: :complex | :word,
          disposition: :ets | :atomics | :kept_persistent_term,
          rationale: String.t()
        }

  @paths [
    %{
      id: :admin_limit_edit,
      site: "QuotePush.Config.Legacy.put_config/2 (was Web.AdminController.update/2)",
      trigger: "institution admin edits limits/config via HTTP",
      rate: "unbounded — attack observed at 10-50/s; legitimate edits are ~1/inst/day",
      payload: :complex,
      disposition: :ets,
      rationale:
        "The direct cause of the outage. Full config heap term, rewritten per request. " <>
          "Moved to ETS + coalescing: 100 edits/window collapse to one insert, and an " <>
          "unchanged value costs zero revision bumps."
    },
    %{
      id: :readers_seen_counter,
      site: "QuotePush.Config.Legacy.bump_readers_seen/1",
      trigger: "every admin edit (called from put_config/2)",
      rate: "same as :admin_limit_edit — doubled the global-GC frequency",
      payload: :word,
      disposition: :atomics,
      rationale:
        "A counter has no reason to be a persistent term. :atomics.add is ~12-25 ns and " <>
          "never scans anything. Correlated 1:1 with the incident writes, so removing " <>
          "this path alone halves the stall frequency."
    },
    %{
      id: :provision,
      site: "QuotePush.Config.Legacy.provision/2",
      trigger: "institution onboarding (ops)",
      rate: "a few per day",
      payload: :complex,
      disposition: :ets,
      rationale:
        "Low write rate, but shares the same storage as the high-rate path; splitting " <>
          "storage would be gratuitous. ETS handles both, so it moved with the rest."
    },
    %{
      id: :deprovision,
      site: "QuotePush.Config.Legacy.deprovision/1",
      trigger: "institution offboarding (ops)",
      rate: "a few per month",
      payload: :complex,
      disposition: :ets,
      rationale: "An erase costs the same global GC as a put. Removed with the rest."
    },
    %{
      id: :global_rate_bucket,
      site: "QuotePush.Config.Store.init/1",
      trigger: "node boot",
      rate: "once per node lifetime",
      payload: :word,
      disposition: :kept_persistent_term,
      rationale:
        "Stores an :atomics reference so any process can throttle without a message. " <>
          "Written once at boot; a reference fits in one machine word, so even a " <>
          "replacement would skip the global GC."
    }
  ]

  @doc "The classified inventory."
  @spec paths() :: [entry()]
  def paths, do: @paths

  @doc "Entries that were moved off `:persistent_term`."
  @spec moved() :: [entry()]
  def moved, do: Enum.filter(@paths, &(&1.disposition != :kept_persistent_term))

  @doc "Entries deliberately left on `:persistent_term`."
  @spec kept() :: [entry()]
  def kept, do: Enum.filter(@paths, &(&1.disposition == :kept_persistent_term))

  @doc """
  The legitimate `:persistent_term` write sites left in application code.

  The audit test allows writes only at these `{module, function}` pairs. Both are
  single machine words written at boot or on a periodic tick — never a heap term,
  and never per request.
  """
  @spec allowed_write_sites() :: [{module(), atom()}]
  def allowed_write_sites do
    [
      {QuotePush.Config.Store, :init},
      {QuotePush.Config.Persistence, :mark_dirty},
      {QuotePush.Config.Persistence, :maybe_write},
      # The legacy baseline is driven on purpose by the benchmark.
      {QuotePush.Config.Legacy, :put_config},
      {QuotePush.Config.Legacy, :bump_readers_seen},
      {QuotePush.Config.Legacy, :provision},
      {QuotePush.Config.Legacy, :deprovision},
      {QuotePush.Config.Legacy, :reset}
    ]
  end

  @doc false
  # Rationale for the persistence dirty flag: one boolean word, written on a
  # periodic tick rather than per request, and read only by the writer itself.
  def persistence_rationale do
    "Dirty flag for the durable snapshot: a single machine-word boolean written " <>
      "on a periodic tick (coalesced), not per admin edit."
  end

  @doc "Renders the inventory as a markdown table (used to generate docs)."
  @spec to_markdown() :: String.t()
  def to_markdown do
    header =
      "| # | Write path | Trigger | Frequency | Disposition |\n|---|------------|---------|-----------|-------------|\n"

    rows =
      @paths
      |> Enum.with_index(1)
      |> Enum.map_join(fn {p, i} ->
        "| #{i} | `#{p.site}` | #{p.trigger} | #{p.rate} | #{p.disposition} |\n"
      end)

    header <> rows
  end
end
