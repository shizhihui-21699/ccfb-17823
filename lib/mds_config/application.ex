defmodule MdsConfig.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      MdsConfig.Throttle,
      MdsConfig.Store,
      MdsConfig.StaticCache
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: MdsConfig.Supervisor)
  end
end
