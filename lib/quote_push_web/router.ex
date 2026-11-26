defmodule QuotePushWeb.Router do
  use QuotePushWeb, :router

  pipeline :api do
    plug :accepts, ["json"]
  end

  pipeline :admin do
    plug :accepts, ["json"]
  end

  scope "/api", QuotePushWeb do
    pipe_through :api

    get "/health", HealthController, :index
  end

  scope "/api/admin", QuotePushWeb.Admin do
    pipe_through :admin

    get "/institutions/:id/config", ConfigController, :show
    patch "/institutions/:id/config", ConfigController, :patch
    put "/institutions/:id/config", ConfigController, :replace
    post "/institutions/:id/config/apply", ConfigController, :apply
    get "/institutions/:id/config/audit", ConfigController, :audit
    get "/config/stats", ConfigController, :stats
  end

  scope "/", QuotePushWeb do
    pipe_through :api

    get "/health", HealthController, :index
  end
end
