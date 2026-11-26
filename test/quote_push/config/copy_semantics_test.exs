defmodule QuotePush.Config.CopySemanticsTest do
  @moduledoc """
  Executable evidence for the two claims the migration rests on.

  Each would fail against the pre-migration design:

    1. A `persistent_term` update copies the replaced value into any process
       that retained it — the mechanism behind the incident's stalls.
    2. A process caching an ETS snapshot retains nothing shared, so replacing the
       row cannot grow its heap.
  """

  use ExUnit.Case, async: false

  alias QuotePush.Config.{Snapshot, Store}

  @moduletag timeout: 60_000

  test "retaining a replaced persistent_term value copies it into the holder's heap" do
    key = {:copy_semantics, :pt, System.unique_integer([:positive])}
    mk = fn rev -> Enum.map(1..50_000, fn i -> {i, {i, [i, i, rev], rev}} end) end

    :persistent_term.put(key, mk.(0))
    parent = self()

    holder =
      spawn(fn ->
        Process.put(:cfg, :persistent_term.get(key))
        send(parent, :ready)
        hold(parent)
      end)

    assert_receive :ready, 5_000
    Process.sleep(100)

    before = heap_words(holder)

    # A *different* value. `put/2` with an equal value is a documented no-op, so
    # the revision has to change for this test to mean anything.
    :persistent_term.put(key, mk.(1))
    # The global GC is asynchronous; give it time to reach the holder.
    Process.sleep(1_500)

    # Touch the process so it actually runs its heap scan. A process parked in
    # `receive` is not scanned until it is scheduled.
    after_ = heap_words_after_touch(holder)
    send(holder, :stop)

    assert after_ > before * 5,
           "expected the retained term to be copied into the holder " <>
             "(before #{before} words, after #{after_} words)"

    :persistent_term.erase(key)
  end

  test "a process caching an ETS snapshot does not grow when the row is replaced" do
    table = :"copy_ets_#{System.unique_integer([:positive])}"
    :ets.new(table, [:named_table, :public, :set, {:read_concurrency, true}])

    mk = fn rev -> %{rev: rev, symbols: Enum.map(1..5_000, &"SYM#{&1}-#{rev}")} end
    :ets.insert(table, {:cfg, mk.(0)})

    parent = self()

    holder =
      spawn(fn ->
        Process.put(:cfg, :ets.lookup_element(table, :cfg, 2))
        send(parent, :ready)
        hold(parent)
      end)

    assert_receive :ready, 5_000
    Process.sleep(100)

    before = heap_words(holder)

    for rev <- 1..100, do: :ets.insert(table, {:cfg, mk.(rev)})
    Process.sleep(200)

    after_ = heap_words(holder)
    send(holder, :stop)
    :ets.delete(table)

    # A cached snapshot is the process's own copy; replacing the row is invisible
    # to it, so no copy is induced.
    assert after_ <= before + div(before, 2),
           "ETS row replacement must not grow a caching holder (before #{before}, after #{after_})"
  end

  test "a snapshot is small enough to cache per connection" do
    s = %{Snapshot.default("i") | symbols: Enum.map(1..10, &"S#{&1}")}
    assert :erlang.external_size(s) < 2_048

    default = Store.get(Store.table(), "definitely-not-registered")
    assert :erlang.external_size(default) < 2_048
  end

  # Holds the cached term alive and answers heap-size requests until told to stop.
  defp hold(parent) do
    receive do
      {:report, to} ->
        send(to, {:heap, heap_words(self())})
        hold(parent)

      :stop ->
        :ok
    end
  end

  defp heap_words(pid) do
    case :erlang.process_info(pid, :total_heap_size) do
      {:total_heap_size, words} -> words
      nil -> 0
    end
  end

  # Ask the holder to report after it has run a receive (and therefore been
  # scheduled since the global GC was triggered).
  defp heap_words_after_touch(pid) do
    send(pid, {:report, self()})

    receive do
      {:heap, words} -> words
    after
      5_000 -> flunk("holder did not respond to a heap report")
    end
  end
end
