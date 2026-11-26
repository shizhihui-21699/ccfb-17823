defmodule QuotePush.Bench do
  @moduledoc """
  The measurement harness behind `mix quote_push.bench`.

  It answers three questions:

    1. **Did reads regress?** `read_latency/0` times the hot read in isolation.
    2. **Did the write storm stop hurting push latency?** `storm/1` runs push
       workers and measures **round-trip** latency to them while a writer hammers
       config.
    3. **Is copy-on-update real?** `copy_effect/0` measures heap growth of
       processes that retain config, per backend.

  ## Why round-trip and not self-timing

  A process stalled by the global GC cannot time its own stall: it is not
  scheduled, so any `monotonic_time` delta it computes stays small. The stall
  shows up as *someone else waiting longer for it to respond*. `storm/1`
  therefore pings workers and measures how long the reply takes, which is what a
  push client actually experiences.

  ## Starting the store

  These functions are meant to run inside the application (the mix task starts a
  minimal supervision tree). `ensure_store!/0` starts one if none is running, so
  the module also works from `mix run --no-start`.
  """

  alias QuotePush.Config.{Legacy, Reader, Store}

  @doc "Starts the config store if it is not already running. Returns `:ok`."
  @spec ensure_store!() :: :ok
  def ensure_store! do
    case Process.whereis(Store) do
      nil ->
        children = [
          {Store, []},
          %{
            id: :bench_idempotency,
            start:
              {QuotePush.Config.Idempotency, :start_link, [[name: QuotePush.Config.Idempotency]]}
          }
        ]

        {:ok, _} = Supervisor.start_link(children, strategy: :one_for_one)

      _pid ->
        :ok
    end

    :ok
  end

  @doc """
  Times the steady-state hot read for each candidate design, in ns/op.

  Returns `%{persistent_term: ns, ets: ns, cached_atomics: ns}`.
  """
  def read_latency(iterations \\ 2_000_000) do
    pt_key = {:bench, :pt_read}
    :persistent_term.put(pt_key, %{push_interval_ms: 200, batch_size: 32, symbols: ["A"]})

    table =
      :ets.new(:"bench_#{System.unique_integer([:positive])}", [
        :public,
        :set,
        {:read_concurrency, true}
      ])

    :ets.insert(table, {:cfg, %{push_interval_ms: 200, batch_size: 32, symbols: ["A"]}})

    rev = :atomics.new(2, signed: false)
    :atomics.put(rev, 1, 1)
    Process.put(:bench_cache, {1, %{push_interval_ms: 200, batch_size: 32, symbols: ["A"]}})

    pt = time_ns(iterations, fn -> :persistent_term.get(pt_key) end)
    ets = time_ns(iterations, fn -> :ets.lookup_element(table, :cfg, 2) end)

    cached =
      time_ns(iterations, fn ->
        r = :atomics.get(rev, 1)

        case Process.get(:bench_cache) do
          {^r, snapshot} -> snapshot
          _ -> :ets.lookup_element(table, :cfg, 2)
        end
      end)

    :ets.delete(table)
    :persistent_term.erase(pt_key)

    %{persistent_term: pt, ets: ets, cached_atomics: cached}
  end

  @doc """
  Runs a write storm against either backend while measuring **round-trip**
  latency to `workers` push loops.

  Options:
    * `:workers` — number of push loops (default 1 000)
    * `:writes` — number of config writes (default 200)
    * `:gap_ms` — spacing between writes (default 1 → "tens per second")
    * `:mode` — `:legacy` (persistent_term) or `:new` (ETS + atomics + reader)
    * `:probes` — number of round-trip probes (default 300)

  Returns latency stats in microseconds plus write-wall-clock.
  """
  def storm(opts \\ []) do
    mode = Keyword.get(opts, :mode, :new)
    workers = Keyword.get(opts, :workers, 1_000)
    writes = Keyword.get(opts, :writes, 200)
    gap_ms = Keyword.get(opts, :gap_ms, 1)
    probes = Keyword.get(opts, :probes, 300)
    institution = Keyword.get(opts, :institution, "storm-#{System.unique_integer([:positive])}")

    if mode == :new, do: ensure_store!()
    setup_backend(mode, institution)

    parent = self()
    worker_pids = for _ <- 1..workers, do: spawn_worker(mode, institution, parent)
    for _ <- worker_pids, do: await(:ready)

    Process.sleep(200)
    # Warm the probe path before taking a baseline.
    probe(worker_pids, 20)
    baseline = probe(worker_pids, probes)

    writer = spawn(fn -> writer_loop(mode, institution, writes, gap_ms) end)
    storm_samples = probe(worker_pids, probes)
    storm_ms = await_writer(writer)

    Process.sleep(100)
    for pid <- worker_pids, do: send(pid, :stop)

    %{
      mode: mode,
      workers: workers,
      writes: writes,
      storm_ms: storm_ms,
      probes: length(storm_samples),
      baseline_p50: percentile(baseline, 50),
      baseline_p99: percentile(baseline, 99),
      baseline_max: Enum.max(baseline, fn -> 0 end),
      storm_p50: percentile(storm_samples, 50),
      storm_p99: percentile(storm_samples, 99),
      storm_max: Enum.max(storm_samples, fn -> 0 end)
    }
  end

  @doc """
  Heap growth (words) of processes that retain config, per backend.

  Returns `%{persistent_term: {before, after}, ets: {before, after}}`.
  """
  def copy_effect(holders \\ 20) do
    %{
      persistent_term: copy_effect_pt(holders),
      ets: copy_effect_ets(holders)
    }
  end

  defp copy_effect_pt(holders) do
    key = {:bench_copy, :pt, System.unique_integer([:positive])}
    mk = fn rev -> Enum.map(1..10_000, fn i -> {i, {i, [i, i, rev], rev}} end) end
    :persistent_term.put(key, mk.(0))
    parent = self()

    pids =
      for _ <- 1..holders do
        spawn(fn ->
          Process.put(:cfg, :persistent_term.get(key))
          send(parent, :ready)
          park()
        end)
      end

    for _ <- pids, do: await(:ready)
    Process.sleep(100)
    before = sum_heap(pids)

    :persistent_term.put(key, mk.(1))
    Process.sleep(1_500)
    after_ = sum_heap_touched(pids)

    for p <- pids, do: send(p, :stop)
    :persistent_term.erase(key)
    {before, after_}
  end

  defp copy_effect_ets(holders) do
    table = :ets.new(:"bench_copy_ets_#{System.unique_integer([:positive])}", [:public, :set])
    mk = fn rev -> Enum.map(1..10_000, fn i -> {i, {i, [i, i, rev], rev}} end) end
    :ets.insert(table, {:cfg, mk.(0)})
    parent = self()

    pids =
      for _ <- 1..holders do
        spawn(fn ->
          Process.put(:cfg, :ets.lookup_element(table, :cfg, 2))
          send(parent, :ready)
          park()
        end)
      end

    for _ <- pids, do: await(:ready)
    Process.sleep(100)
    before = sum_heap(pids)

    for rev <- 1..50, do: :ets.insert(table, {:cfg, mk.(rev)})
    Process.sleep(200)
    after_ = sum_heap_touched(pids)

    for p <- pids, do: send(p, :stop)
    :ets.delete(table)
    {before, after_}
  end

  # ---------------------------------------------------------------------------
  # Backends
  # ---------------------------------------------------------------------------

  defp setup_backend(:legacy, institution), do: Legacy.put_config(institution, legacy_config(0))

  defp setup_backend(:new, institution) do
    case Store.fetch(institution) do
      {:ok, _} -> :ok
      :error -> {:ok, _} = Store.register(institution, %{symbols: Enum.map(1..20, &"S#{&1}")})
    end

    :ok
  end

  defp writer_loop(_mode, _institution, 0, _gap), do: :ok

  defp writer_loop(mode, institution, n, gap) do
    case mode do
      :legacy -> Legacy.put_config(institution, legacy_config(n))
      :new -> Store.submit(institution, %{batch_size: rem(n, 100) + 1})
    end

    if gap > 0, do: Process.sleep(gap)
    writer_loop(mode, institution, n - 1, gap)
  end

  defp await_writer(pid) do
    t0 = System.monotonic_time(:millisecond)
    ref = Process.monitor(pid)
    receive do: ({:DOWN, ^ref, :process, _, _} -> System.monotonic_time(:millisecond) - t0)
  end

  defp legacy_config(rev) do
    %{
      push_interval_ms: 200,
      batch_size: 32,
      max_symbols: 200,
      enabled: true,
      symbols: Enum.map(1..20, &"S#{&1}"),
      limits: %{qps: 1_000, burst: 2_000},
      rev: rev
    }
  end

  # ---------------------------------------------------------------------------
  # Workers and probe
  # ---------------------------------------------------------------------------

  defp spawn_worker(mode, institution, parent) do
    spawn(fn ->
      # Each worker holds a realistic amount of heap, so a global GC scanning it
      # costs what it would cost in production.
      junk = Enum.map(1..20_000, fn i -> {i, :erlang.term_to_binary(i)} end)

      # Validate up front that the backend is readable, then keep only the handle
      # (the institution id for :legacy, a bound reader for :new). Keeping the
      # handle and not the value is the point under test.
      hold =
        case mode do
          :legacy ->
            _ = Legacy.get_config(institution)
            institution

          :new ->
            {:ok, reader} = Reader.bind(institution)
            reader
        end

      send(parent, :ready)
      worker_loop(mode, hold, parent, junk)
    end)
  end

  # Receive loop that answers probe pings and, like a real push loop, re-reads
  # config once per tick. It *blocks* between ticks rather than busy-spinning —
  # a spinning worker would saturate every scheduler and drown out the effect
  # being measured.
  defp worker_loop(mode, hold, parent, junk) do
    receive do
      {:ping, from, t0} ->
        cfg =
          case mode do
            :legacy -> Legacy.get_config(hold)
            :new -> Reader.get(hold)
          end

        # Touch the config the way a push cycle does, so the read is not
        # optimised away.
        _ = :erlang.phash2(cfg)

        send(from, {:pong, t0})
        worker_loop(mode, hold, parent, junk)

      :stop ->
        :ok
    after
      2 -> worker_loop(mode, hold, parent, junk)
    end
  end

  # Round-trip probe: message one worker and time how long the reply takes. This
  # is the observable a client sees, and it is what the global GC delays.
  defp probe(worker_pids, n) do
    workers = List.to_tuple(worker_pids)

    for _ <- 1..n do
      w = elem(workers, :rand.uniform(tuple_size(workers)) - 1)
      t0 = System.monotonic_time(:microsecond)
      send(w, {:ping, self(), t0})

      receive do
        {:pong, ^t0} -> System.monotonic_time(:microsecond) - t0
      after
        5_000 -> 5_000
      end
    end
  end

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp park do
    receive do
      {:report, to} ->
        send(to, {:heap, total_heap(self())})
        park()

      :stop ->
        :ok
    end
  end

  defp total_heap(pid) do
    case :erlang.process_info(pid, :total_heap_size) do
      {:total_heap_size, w} -> w
      nil -> 0
    end
  end

  defp sum_heap(pids), do: pids |> Enum.map(&total_heap/1) |> Enum.sum()

  defp sum_heap_touched(pids) do
    for pid <- pids, do: send(pid, {:report, self()})

    Enum.reduce(pids, 0, fn _pid, acc ->
      receive do
        {:heap, words} -> acc + words
      after
        5_000 -> acc
      end
    end)
  end

  defp await(:ready) do
    receive do
      :ready -> :ok
    after
      5_000 -> :ok
    end
  end

  @doc "Nearest-rank percentile (0 for an empty list)."
  def percentile([], _p), do: 0

  def percentile(list, p) do
    sorted = Enum.sort(list)
    n = length(sorted)
    Enum.at(sorted, max(0, ceil(n * p / 100) - 1))
  end

  defp time_ns(iterations, fun) do
    for _ <- 1..div(iterations, 20), do: fun.()
    {us, _} = :timer.tc(fn -> for _ <- 1..iterations, do: fun.() end)
    us * 1000 / iterations
  end

  @doc false
  def legacy_config_pub(rev), do: legacy_config(rev)
end
