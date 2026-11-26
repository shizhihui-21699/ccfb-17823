defmodule QuotePush.Config.TableOwner do
  @moduledoc """
  Owns the config and registry ETS tables so they outlive a `Store` restart.

  ## Why this exists

  An ETS table dies with the process that created it. If `Store` created its own
  tables, a crash (or a `:kill`) would take every institution's config with it —
  and since the tables are `protected`, no other process could recreate them.
  The `Store` supervisor would restart with an empty world while the persistence
  file, written on a 5 s tick, lagged behind.

  A tiny dedicated owner fixes the ownership half: the tables survive a `Store`
  crash, and the restarted `Store` adopts them. It runs under the same
  supervisor and is started first, so the tables exist before anything reads
  them.

  It does **not** survive the whole node going down — that is what
  `QuotePush.Config.Persistence` is for.
  """

  use GenServer

  alias QuotePush.Config.Registry

  @config_table QuotePush.Config.Store

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: opts[:name] || __MODULE__)
  end

  @doc "The config table name, created once per node."
  @spec config_table() :: atom()
  def config_table, do: @config_table

  @doc """
  Creates the tables if this process is the owner. Safe to call from `Store`
  too: it is a no-op when they already exist.
  """
  @spec ensure_tables() :: :ok
  def ensure_tables do
    ensure_table(@config_table)
    Registry.ensure_table()
    :ok
  end

  @impl true
  def init(opts) do
    config = Keyword.get(opts, :config_table, @config_table)
    registry = Keyword.get(opts, :registry_table, Registry.table())

    ensure_table(config)
    Registry.ensure_table(registry)

    {:ok, %{config: config, registry: registry}}
  end

  # Tables are `public` because the owner is a separate process from `Store`,
  # which does the writing. Writes are funnelled through `Store` by convention,
  # not enforced by the privilege bit — the alternative (Store owning the table)
  # loses every config row when Store crashes, which is worse.
  defp ensure_table(name) do
    case :ets.whereis(name) do
      :undefined ->
        :ets.new(name, [
          :named_table,
          :public,
          :set,
          {:read_concurrency, true},
          {:write_concurrency, true}
        ])

      _ ->
        name
    end
  end
end
