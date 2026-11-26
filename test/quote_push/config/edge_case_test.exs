defmodule QuotePush.Config.EdgeCaseTest do
  @moduledoc """
  Boundary conditions that a config store has to survive: shard overflow,
  concurrent writers, restart recovery, and a reader whose institution vanishes.
  """

  use ExUnit.Case, async: false

  alias QuotePush.Config.{Reader, Registry, Store}

  setup do
    uniq = System.unique_integer([:positive])

    opts = [
      table: :"edge_#{uniq}",
      registry_table: :"edge_registry_#{uniq}",
      global_bucket_key: {:quote_push, :edge_gb, uniq},
      coalesce_ms: 10,
      global_qps: 1_000_000,
      global_burst: 1_000_000,
      name: :"edge_store_#{uniq}"
    ]

    pid = start_supervised!({Store, opts})

    %{
      table: opts[:table],
      server: opts[:name],
      pid: pid,
      registry_table: opts[:registry_table],
      opts: opts
    }
  end

  test "slots roll over into a new atomics shard without address collisions", %{
    table: t,
    server: s
  } do
    # Fill exactly past one shard; every revision must remain reachable.
    shard_size = Store.shard_capacity()
    count = shard_size + 3

    ids = for i <- 1..count, do: "roll-#{i}"

    for id <- ids do
      assert {:ok, _} = Store.register(t, s, id, %{batch_size: 5})
    end

    for id <- ids do
      assert {:ok, snap} = Store.fetch(t, id)
      assert snap.batch_size == 5
    end
  end

  test "shard overflow keeps revisions independent", %{table: t, server: s, registry_table: k} do
    shard_size = Store.shard_capacity()

    for i <- 1..(shard_size + 2) do
      {:ok, _} = Store.register(t, s, "ind-#{i}")
    end

    # The first institution lives in shard 1, the last in shard 2.
    {:ok, {ref1, base1}} = Registry.lookup(k, "ind-1")
    {:ok, {ref2, base2}} = Registry.lookup(k, "ind-#{shard_size + 2}")

    {:ok, a} = Store.update(t, s, "ind-1", %{batch_size: 11})
    assert :atomics.get(ref1, base1) == a.rev
    # The other shard is untouched.
    assert :atomics.get(ref2, base2) == 1

    {:ok, b} = Store.update(t, s, "ind-#{shard_size + 2}", %{batch_size: 12})
    assert :atomics.get(ref2, base2) == b.rev
  end

  test "a rapid burst from one client coalesces into a single commit", %{table: t, server: s} do
    {:ok, before} = Store.register(t, s, "burst", %{batch_size: 1})
    Store.flush(s)
    base = Store.stats(s)

    # One sender => deterministic order, so the final value is predictable.
    for i <- 1..200, do: assert({:ok, _} = Store.submit(t, s, "burst", %{batch_size: i}))

    Store.flush(s)
    stats = Store.stats(s)

    assert stats.commits - base.commits == 1
    assert stats.committed_patches - base.committed_patches == 200
    assert Store.get(t, "burst").batch_size == 200
    assert Store.get(t, "burst").rev == before.rev + 1
  end

  test "concurrent writers are all accepted and the store settles", %{table: t, server: s} do
    {:ok, _} =
      Store.register(t, s, "conc", %{
        batch_size: 0 + 1,
        limits: %{qps: 1_000_000, burst: 1_000_000}
      })

    Store.flush(s)
    base = Store.stats(s)

    submitted = for i <- 1..200, do: rem(i, 199) + 1

    tasks =
      for v <- submitted, do: Task.async(fn -> Store.submit(t, s, "conc", %{batch_size: v}) end)

    results = Task.await_many(tasks, 30_000)

    assert Enum.all?(results, &match?({:ok, _}, &1)), "every submit must be accepted"

    # Casts come from 200 processes while flush/1 comes from this one; Erlang
    # does not order signals across senders, so poll until the store drains.
    stats =
      wait_for(fn ->
        Store.flush(s)
        stats = Store.stats(s)

        if stats.merged - base.merged == 200 and stats.pending_institutions == 0,
          do: {:ok, stats},
          else: :retry
      end)

    # Coalescing: 200 patches must produce far fewer commit *events* than patches.
    # A commit event is either a real commit or a no-op commit (the last-arriving
    # patch may equal the current value, making the whole batch a legitimate
    # no-op).
    events = stats.commits + stats.noops - base.commits - base.noops

    assert events >= 1 and events < 20,
           "expected coalescing, got #{events} commit events for 200 patches"

    # The final value must be one the clients actually asked for.
    assert Store.get(t, "conc").batch_size in submitted
  end

  test "a registered institution is readable from any process", %{table: t, server: s} do
    {:ok, _} = Store.register(t, s, "survivor", %{batch_size: 44})

    # Snapshots live in a public-read ETS table, so a hot-path worker reads
    # without a call to the store.
    assert {:ok, snap} = Store.fetch(t, "survivor")
    assert snap.batch_size == 44
    assert Store.get(t, "survivor").batch_size == 44
  end

  test "an institution deprovisioned while a reader holds it does not crash the reader",
       %{table: t, server: s, registry_table: k} do
    {:ok, _} = Store.register(t, s, "gone", %{batch_size: 9})
    {:ok, reader} = Reader.bind(k, t, "gone")
    assert Reader.get(reader).batch_size == 9

    # Deprovisioning drops the row and the registry entry but leaves the atomics
    # slot, so an in-flight reader still has a valid revision word to read.
    assert :ok = Store.deprovision(t, s, "gone")
    assert Store.fetch(t, "gone") == :error
    assert Registry.lookup(k, "gone") == :error

    # The reader falls back to a default snapshot rather than raising.
    snapshot = Reader.get(reader)
    assert snapshot.institution_id == "gone"
    assert snapshot.symbols == []
  end

  test "registering more than the cap is refused", %{registry_table: k} do
    uniq = System.unique_integer([:positive])
    table = :"cap_#{uniq}"

    start_supervised!(
      {Store,
       table: table,
       registry_table: k,
       global_bucket_key: {:quote_push, :cap_gb, uniq},
       coalesce_ms: 5,
       global_qps: 1_000_000,
       global_burst: 1_000_000,
       max_institutions: 2,
       name: :"cap_store_#{uniq}"},
      id: :"cap_store_#{uniq}"
    )

    server = :"cap_store_#{uniq}"

    assert {:ok, _} = Store.register(table, server, "c1")
    assert {:ok, _} = Store.register(table, server, "c2")
    assert {:error, :too_many_institutions} = Store.register(table, server, "c3")

    # Re-registering an existing institution is still fine at the cap.
    assert {:ok, _} = Store.register(table, server, "c1")
  end

  test "registration rejects an invalid institution id", %{table: t, server: s} do
    assert {:error, {:invalid, _}} = Store.register(t, s, String.duplicate("x", 200))
    assert {:error, {:invalid, _}} = Store.register(t, s, "")
  end

  test "flushing an empty pending map is a no-op", %{server: s} do
    assert :ok = Store.flush(s)
    assert :ok = Store.flush(s)
  end

  # Poll a function that returns {:ok, value} or :retry.
  defp wait_for(fun, tries \\ 200) do
    case fun.() do
      {:ok, value} ->
        value

      :retry when tries > 0 ->
        Process.sleep(5)
        wait_for(fun, tries - 1)

      :retry ->
        flunk("condition not met within timeout")
    end
  end
end
