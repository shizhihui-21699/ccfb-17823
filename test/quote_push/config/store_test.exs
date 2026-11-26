defmodule QuotePush.Config.StoreTest do
  @moduledoc """
  Correctness of the write path: coalescing, idempotence, revision monotonicity,
  validation, throttling and provisional limits.
  """

  use ExUnit.Case, async: false

  alias QuotePush.Config.{Reader, Registry, Snapshot, Store}

  setup do
    # An isolated instance: its own ETS table, its own registry key, its own
    # bucket. No global state leaks between tests.
    uniq = System.unique_integer([:positive])
    table = :"store_test_#{uniq}"
    registry_table = :"test_registry_#{uniq}"
    global_key = {:quote_push, :test_global, uniq}

    start_supervised!(
      {Store,
       table: table,
       registry_table: registry_table,
       global_key: global_key,
       coalesce_ms: 30,
       global_qps: 1_000_000,
       global_burst: 1_000_000,
       name: :"store_#{uniq}"}
    )

    server = :"store_#{uniq}"
    %{table: table, server: server, registry_table: registry_table}
  end

  test "register is idempotent and does not reset the revision", %{table: t, server: s} do
    {:ok, first} = Store.register(t, s, "inst-1", %{max_symbols: 50})
    {:ok, edited} = Store.update(t, s, "inst-1", %{max_symbols: 99})
    assert edited.rev > first.rev

    {:ok, again} = Store.register(t, s, "inst-1", %{max_symbols: 10})
    assert again.max_symbols == 99
    assert again.rev == edited.rev
  end

  test "register validates the initial patch", %{table: t, server: s} do
    assert {:error, {:invalid, _}} = Store.register(t, s, "bad", %{batch_size: -5})
    assert {:error, {:invalid, _}} = Store.register(t, s, "bad", %{nonsense: 1})
    # Nothing was registered.
    assert Store.fetch(t, "bad") == :error
  end

  test "unknown institutions cannot be written", %{table: t, server: s} do
    assert {:error, :institution_not_found} = Store.submit(t, s, "ghost", %{max_symbols: 1})
    assert {:error, :institution_not_found} = Store.update(t, s, "ghost", %{max_symbols: 1})
  end

  test "a burst of patches inside one window commits exactly once", %{table: t, server: s} do
    {:ok, initial} = Store.register(t, s, "burst", %{max_symbols: 10, batch_size: 5})
    Store.flush(s)
    before = Store.stats(s)

    for i <- 1..100 do
      assert {:ok, %{accepted: true}} =
               Store.submit(t, s, "burst", %{batch_size: rem(i, 100) + 1})
    end

    Store.flush(s)
    after_ = Store.stats(s)

    # Every patch was merged, but they collapsed into a single commit.
    assert after_.commits - before.commits == 1
    assert after_.committed_patches - before.committed_patches == 100
    assert Store.get(t, "burst").rev == initial.rev + 1

    # And the last write wins.
    assert Store.get(t, "burst").batch_size == rem(100, 100) + 1
  end

  test "a no-op write does not bump the revision", %{table: t, server: s} do
    {:ok, s0} = Store.register(t, s, "same", %{max_symbols: 42})
    Store.flush(s)

    assert {:ok, %{}} = Store.submit(t, s, "same", %{max_symbols: 42})
    assert {:ok, %{}} = Store.submit(t, s, "same", %{max_symbols: 42})
    Store.flush(s)

    snapshot = Store.get(t, "same")
    assert snapshot.rev == s0.rev
    assert Store.stats(s).noops >= 1
  end

  test "deep merge preserves untouched fields and updates limits", %{table: t, server: s} do
    {:ok, _} = Store.register(t, s, "deep", %{max_symbols: 10, limits: %{qps: 5, burst: 10}})
    Store.flush(s)

    {:ok, snap} = Store.update(t, s, "deep", %{limits: %{qps: 500}})
    assert snap.qps == 500
    assert snap.burst == 10
    assert snap.max_symbols == 10
  end

  test "revision is monotonic across many commits", %{table: t, server: s} do
    {:ok, _} = Store.register(t, s, "mono", %{})

    revs =
      for i <- 1..25,
          do: Store.update(t, s, "mono", %{batch_size: i}) |> elem(1) |> Map.fetch!(:rev)

    assert revs == Enum.sort(revs)
    assert length(Enum.uniq(revs)) == length(revs)
  end

  test "the atomics slot tracks the committed revision", %{table: t, server: s, registry_table: k} do
    {:ok, _} = Store.register(t, s, "slot", %{})
    {:ok, {ref, base}} = Registry.lookup(k, "slot")
    assert :atomics.get(ref, base) == Store.get(t, "slot").rev

    {:ok, snap} = Store.update(t, s, "slot", %{batch_size: 77})
    assert :atomics.get(ref, base) == snap.rev
  end

  test "the node-wide bucket bounds an aggregate burst", %{table: t} do
    uniq = System.unique_integer([:positive])
    table2 = :"gb_#{uniq}"
    gkey = {:quote_push, :gb, uniq}

    start_supervised!(
      {Store,
       table: table2,
       registry_table: :"gb_reg_#{uniq}",
       global_key: gkey,
       coalesce_ms: 5,
       global_qps: 10,
       global_burst: 10,
       name: :"gbstore_#{uniq}"},
      id: :"gbstore_#{uniq}"
    )

    server2 = :"gbstore_#{uniq}"

    {:ok, _} =
      Store.register(table2, server2, "a", %{limits: %{qps: 1_000_000, burst: 1_000_000}})

    {:ok, _} =
      Store.register(table2, server2, "b", %{limits: %{qps: 1_000_000, burst: 1_000_000}})

    results =
      for i <- 1..40 do
        target = if rem(i, 2) == 0, do: "a", else: "b"
        Store.submit(table2, server2, target, %{batch_size: rem(i, 50) + 1})
      end

    assert Enum.any?(results, &match?({:error, :rate_limited, _}, &1))
    assert Enum.any?(results, &match?({:ok, _}, &1))
    _ = t
  end

  test "per-institution bucket rejects a single abusive client", %{table: t, server: s} do
    uniq = System.unique_integer([:positive])
    table2 = :"pi_#{uniq}"
    gkey = {:quote_push, :pi, uniq}

    start_supervised!(
      {Store,
       table: table2,
       registry_table: :"pi_reg_#{uniq}",
       global_key: gkey,
       coalesce_ms: 5,
       global_qps: 1_000_000,
       global_burst: 1_000_000,
       name: :"pistore_#{uniq}"},
      id: :"pistore_#{uniq}"
    )

    server2 = :"pistore_#{uniq}"
    # 3 writes/sec capacity, burst 3 — the abusive-client shape.
    {:ok, _} = Store.register(table2, server2, "abuser", %{limits: %{qps: 3, burst: 3}})

    results =
      for i <- 1..50, do: Store.submit(table2, server2, "abuser", %{batch_size: rem(i, 40) + 1})

    ok = Enum.count(results, &match?({:ok, _}, &1))
    limited = Enum.count(results, &match?({:error, :rate_limited, _}, &1))

    assert limited > 0, "an abusive client must be throttled"
    assert ok <= 5, "at most burst+refill worth of writes may pass, got #{ok}"
    assert ok + limited == 50
    _ = {t, s}
  end

  test "rate limit responds with a positive retry hint", %{registry_table: k} do
    uniq = System.unique_integer([:positive])
    table2 = :"rh_#{uniq}"
    gkey = {:quote_push, :rh, uniq}

    start_supervised!(
      {Store,
       table: table2,
       registry_table: :"rh_reg_#{uniq}",
       global_key: gkey,
       coalesce_ms: 5,
       global_qps: 1_000_000,
       global_burst: 1_000_000,
       name: :"rhstore_#{uniq}"},
      id: :"rhstore_#{uniq}"
    )

    server2 = :"rhstore_#{uniq}"
    {:ok, _} = Store.register(table2, server2, "x", %{limits: %{qps: 1, burst: 1}})

    results =
      for i <- 1..20, do: Store.submit(table2, server2, "x", %{batch_size: rem(i, 30) + 1})

    for {:error, :rate_limited, retry} <- results do
      assert retry >= 1
    end
  end

  test "reader sees a committed change on the next read", %{
    table: t,
    server: s,
    registry_table: k
  } do
    {:ok, _} = Store.register(t, s, "r1", %{batch_size: 30})
    {:ok, reader} = Reader.bind(k, t, "r1")
    assert Reader.get(reader).batch_size == 30

    {:ok, _} = Store.update(t, s, "r1", %{batch_size: 31})
    assert Reader.get(reader).batch_size == 31
  end

  test "reader caches until the revision changes", %{table: t, server: s, registry_table: k} do
    {:ok, _} = Store.register(t, s, "r2", %{batch_size: 30})
    {:ok, reader} = Reader.bind(k, t, "r2")

    first = Reader.get(reader)
    assert Reader.get(reader) === first

    # Same-value write: no revision bump, so the cached struct is still served.
    {:ok, _} = Store.update(t, s, "r2", %{batch_size: 30})
    assert Reader.get(reader) === first

    {:ok, _} = Store.update(t, s, "r2", %{batch_size: 31})
    refute Reader.get(reader) === first
  end

  test "reader binds only registered institutions", %{table: t, registry_table: k} do
    assert Reader.bind(k, t, "nobody") == :error
  end

  test "validation rejects unknown keys, bad ranges and oversized symbol lists", %{
    table: t,
    server: s
  } do
    {:ok, _} = Store.register(t, s, "v", %{})

    assert {:error, {:invalid, {:unknown_key, _}}} = Store.submit(t, s, "v", %{backdoor: 1})

    assert {:error, {:invalid, {:out_of_range, :batch_size, _, _, _}}} =
             Store.submit(t, s, "v", %{batch_size: 99_999})

    too_many = %{symbols: Enum.map(1..10_001, &"S#{&1}")}
    assert {:error, {:invalid, _}} = Store.submit(t, s, "v", too_many)
  end
end
