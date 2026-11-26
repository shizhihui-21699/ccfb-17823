import Config

config :quote_push,
  generators: [timestamp_type: :utc_datetime]

# How long config patches are merged before one commit. 50 ms collapses a burst
# of admin edits into a single ETS insert while staying far below any human's
# perception of "applied".
config :quote_push, :config_coalesce_ms, 50

# Node-wide ceiling on config writes, independent of per-institution buckets.
config :quote_push, :config_global_qps, 5_000
config :quote_push, :config_global_burst, 10_000

# Upper bound on registered institutions; provisioning is refused beyond this.
config :quote_push, :config_max_institutions, 1_000_000

config :quote_push, :idempotency_ttl_ms, 60_000

config :quote_push, QuotePushWeb.Endpoint,
  url: [host: "localhost"],
  adapter: Bandit.PhoenixAdapter,
  render_errors: [
    formats: [json: QuotePushWeb.ErrorJSON],
    layout: false
  ],
  pubsub_server: QuotePush.PubSub,
  live_view: [signing_salt: "CbeLr3t7"]

config :logger, :default_formatter,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

config :phoenix, :json_library, Jason

import_config "#{config_env()}.exs"
