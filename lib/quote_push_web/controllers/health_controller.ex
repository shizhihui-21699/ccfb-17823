defmodule QuotePushWeb.HealthController do
  @moduledoc false
  use QuotePushWeb, :controller

  def index(conn, _params) do
    json(conn, %{
      status: "ok",
      node: to_string(node()),
      config_stats: QuotePush.Config.Store.stats()
    })
  end
end
