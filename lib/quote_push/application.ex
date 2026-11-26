defmodule QuotePush.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children =
      [
        QuotePushWeb.Telemetry,
        {DNSCluster, query: Application.get_env(:quote_push, :dns_cluster_query) || :ignore},
        {Phoenix.PubSub, name: QuotePush.PubSub},
        QuotePush.Config.Idempotency,
        # Owns the ETS tables so they survive a Store restart.
        QuotePush.Config.TableOwner,
        # The store restores from persistence during init, so it must start
        # before anything that reads config.
        {QuotePush.Config.Store, persistence: QuotePush.Config.Persistence},
        QuotePush.Config.Persistence,
        QuotePushWeb.Endpoint
      ]

    opts = [strategy: :one_for_one, name: QuotePush.Supervisor]
    Supervisor.start_link(children, opts)
  end

  @impl true
  def config_change(changed, _new, removed) do
    QuotePushWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
