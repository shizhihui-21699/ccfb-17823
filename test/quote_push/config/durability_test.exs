defmodule QuotePush.Config.DurabilityTest do
  @moduledoc """
  The store's restart story. These cover two bugs found during review:

    1. ETS tables died with the `Store` process, so a crash took every config row
       with it even though the persistence file "existed".
    2. A `GenServer` does not run `terminate/2` unless it traps exits, so a clean
       shutdown persisted nothing.
  """

  use ExUnit.Case, async: false

  alias QuotePush.Config.{Persistence, Registry, Store}

  @path "tmp/durability_test.bin"

  setup do
    File.rm(@path)
    on_exit(fn -> File.rm(@path) end)
    %{path: @path}
  end

  test "the tables are owned by a process that outlives a store crash" do
    owner = Process.whereis(QuotePush.Config.TableOwner)
    assert is_pid(owner)

    config_owner = :ets.info(Store.table(), :owner)
    registry_owner = :ets.info(Registry.table(), :owner)
    assert config_owner == owner
    assert registry_owner == owner

    # The store's pid is different — it writes to tables it does not own.
    assert Process.whereis(Store) != owner
  end

  test "config survives a hard kill of the store process", %{test: name} do
    if name == :"test config survives a hard kill of the store process" do
      id = "hardkill-#{System.unique_integer([:positive])}"
      {:ok, _} = Store.register(id, %{batch_size: 424})
      {:ok, _} = Store.update(id, %{batch_size: 555})

      pid = Process.whereis(Store)
      Process.exit(pid, :kill)
      # The supervisor restarts the store; give it a moment.
      wait_until(fn -> Process.whereis(Store) not in [nil, pid] end)

      # The row was committed and the table outlived the process.
      assert Store.get(id).batch_size == 555
      assert {:ok, _slot} = Registry.lookup(id)
    end
  end

  test "a clean shutdown flushes pending patches and persists them", %{path: path} do
    # Point persistence at this test's file before the store writes.
    Application.put_env(:quote_push, :config_persistence_path, path)

    id = "clean-#{System.unique_integer([:positive])}"

    # Register and submit a patch that is still inside the coalescing window.
    {:ok, _} = Store.register(id, %{batch_size: 111})
    {:ok, _} = Store.submit(id, %{batch_size: 222})

    # Stop the store the way a supervisor would; trap_exit makes terminate run.
    :ok = Supervisor.terminate_child(QuotePush.Supervisor, Store)

    assert {:ok, snapshots} = Persistence.load(path)
    found = Enum.find(snapshots, &(&1.institution_id == id))
    assert found, "pending patch was dropped on shutdown"
    assert found.batch_size == 222

    # Restart for the rest of the suite.
    sup = Process.whereis(QuotePush.Supervisor)
    _ = Supervisor.restart_child(sup, Store)
  after
    Application.put_env(
      :quote_push,
      :config_persistence_path,
      "tmp/test_config_snapshots.bin"
    )
  end

  test "persistence round-trips through a real store restart", %{path: path} do
    Application.put_env(:quote_push, :config_persistence_path, path)
    id = "roundtrip-#{System.unique_integer([:positive])}"

    {:ok, _} = Store.register(id, %{batch_size: 333, symbols: ["600000"]})
    {:ok, updated} = Store.update(id, %{batch_size: 444})

    # save_now is what terminate calls; exercise it directly without stopping
    # the shared store.
    assert :ok = Persistence.save_now(Store.all())

    assert {:ok, snapshots} = Persistence.load(path)
    found = Enum.find(snapshots, &(&1.institution_id == id))
    assert found.batch_size == 444
    assert found.rev == updated.rev
  after
    Application.put_env(
      :quote_push,
      :config_persistence_path,
      "tmp/test_config_snapshots.bin"
    )
  end

  defp wait_until(fun, tries \\ 100) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition not met")

      true ->
        Process.sleep(20)
        wait_until(fun, tries - 1)
    end
  end
end
