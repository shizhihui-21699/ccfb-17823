ExUnit.start(exclude: [:performance])

# Keep persistence out of other tests' way; the persistence tests opt in with
# their own path.
Application.put_env(:quote_push, :config_persistence_path, "tmp/test_config_snapshots.bin")
File.mkdir_p!("tmp")
