import Config

config :quote_push, QuotePushWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4002],
  secret_key_base: "j/nGqJ0OTJkeG+Z9BwyLCaOtcHDFkByq0KKH4JJ8x3lYU2eLNQgLthLC+oYocEg+",
  server: false

config :logger, level: :warning

config :phoenix, :plug_init_mode, :runtime
config :phoenix, sort_verified_routes_query_params: true

# Short coalescing window so tests do not wait; the rate limits are the defaults
# unless a test overrides them.
config :quote_push, :config_coalesce_ms, 20

# Persistence is exercised explicitly, never implicitly by another test.
config :quote_push, :config_persistence_path, "tmp/test_config_snapshots.bin"
