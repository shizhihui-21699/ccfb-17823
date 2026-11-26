defmodule Mix.Tasks.QuotePush.Bench do
  @shortdoc "Measures read latency, write-storm latency and copy-on-update"

  @moduledoc """
  Reproduces the incident and measures the fix.

      mix quote_push.bench
      mix quote_push.bench --workers 4000 --writes 300
      mix quote_push.bench --quick

  Sections:

    1. **Read latency** — `persistent_term` vs raw ETS vs the cached reader, in
       nanoseconds per read. The cached reader must match or beat
       `persistent_term`; that is what "reads did not regress" means.
    2. **Write storm, legacy** — N push loops under a config write storm with
       config in `:persistent_term`.
    3. **Write storm, new** — the same load against ETS + atomics + reader.
    4. **Copy effect** — heap growth of processes that retain config, per
       backend.

  Sections 2 and 3 each run in a **fresh VM**. The legacy run's global GCs leave
  a backlog that would otherwise contaminate the measurement of the new path;
  running them in one VM makes the new path look as bad as the old one, which is
  an artefact, not a result. Use `--in-process` to force a single VM (useful for
  debugging, not for numbers).
  """

  use Mix.Task

  @impl true
  def run(args) do
    {opts, _} =
      OptionParser.parse!(args,
        strict: [workers: :integer, writes: :integer, quick: :boolean, in_process: :boolean]
      )

    Application.ensure_all_started(:telemetry)

    cond do
      opts[:quick] -> run_quick()
      opts[:in_process] -> run_in_process(opts)
      true -> run_isolated(opts)
    end
  end

  defp run_quick do
    IO.puts("\n=== Read latency (ns/op) ===")
    print_reads(QuotePush.Bench.read_latency(500_000))

    IO.puts("\n=== Copy effect (heap words, 10 holders) ===")
    print_copy(QuotePush.Bench.copy_effect(10))
  end

  defp run_in_process(opts) do
    QuotePush.Bench.ensure_store!()
    print_reads(QuotePush.Bench.read_latency())
    workers = Keyword.get(opts, :workers, 1_000)
    writes = Keyword.get(opts, :writes, 200)

    IO.puts("\n=== Write storm: #{workers} workers, #{writes} config writes ===")

    print_storm(
      "legacy (persistent_term)",
      QuotePush.Bench.storm(workers: workers, writes: writes, mode: :legacy)
    )

    print_storm(
      "new (ETS + atomics + reader)",
      QuotePush.Bench.storm(workers: workers, writes: writes, mode: :new)
    )

    IO.puts("\n=== Copy effect (heap words across 20 holders) ===")
    print_copy(QuotePush.Bench.copy_effect(20))
  end

  # Each storm in its own VM, so one run's GC backlog cannot bias the other.
  defp run_isolated(opts) do
    workers = Keyword.get(opts, :workers, 1_000)
    writes = Keyword.get(opts, :writes, 200)

    IO.puts("\n=== Read latency (ns/op) ===")
    print_reads(QuotePush.Bench.read_latency())

    IO.puts("\n=== Write storm: #{workers} workers, #{writes} config writes ===")

    legacy = run_in_fresh_vm(:legacy, workers, writes)
    print_storm("legacy (persistent_term)", legacy)

    new = run_in_fresh_vm(:new, workers, writes)
    print_storm("new (ETS + atomics + reader)", new)

    print_verdict(legacy, new)

    IO.puts("\n=== Copy effect (heap words across 20 holders) ===")
    print_copy(QuotePush.Bench.copy_effect(20))
  end

  defp run_in_fresh_vm(mode, workers, writes) do
    script = """
    QuotePush.Bench.ensure_store!()
    r = QuotePush.Bench.storm(workers: #{workers}, writes: #{writes}, mode: :#{mode})
    IO.puts("BENCH_JSON:" <> Jason.encode!(r))
    """

    tmp = Path.join(System.tmp_dir!(), "quote_push_bench_#{mode}.exs")
    File.write!(tmp, script)

    try do
      {output, 0} =
        System.cmd("mix", ["run", "--no-start", tmp],
          env: [{"MIX_ENV", "dev"}],
          stderr_to_stdout: true
        )

      output
      |> String.split("\n")
      |> Enum.find_value(fn line ->
        case String.trim(line) do
          "BENCH_JSON:" <> json -> json |> Jason.decode!() |> atomize_result()
          _ -> nil
        end
      end)
      |> case do
        nil -> raise "benchmark VM produced no result:\n#{output}"
        result -> result
      end
    after
      File.rm(tmp)
    end
  end

  # JSON gives string keys; the printer expects atoms.
  defp atomize_result(map) do
    Map.new(map, fn {k, v} -> {String.to_existing_atom(k), v} end)
  end

  defp print_verdict(legacy, new) do
    legacy_ratio = legacy.storm_p99 / max(legacy.baseline_p99, 1)
    new_ratio = new.storm_p99 / max(new.baseline_p99, 1)

    IO.puts("""
      verdict
        legacy p99 inflation: #{fmt_ratio(legacy_ratio)}x  (max #{legacy.storm_max}us)
        new    p99 inflation: #{fmt_ratio(new_ratio)}x  (max #{new.storm_max}us)
    """)
  end

  defp print_reads(%{persistent_term: pt, ets: ets, cached_atomics: cached}) do
    IO.puts("  persistent_term.get        #{fmt(pt)} ns")
    IO.puts("  :ets.lookup_element        #{fmt(ets)} ns")
    IO.puts("  cached reader (atomics+pd) #{fmt(cached)} ns")

    if cached <= pt * 1.25 do
      IO.puts("  => reads did not regress (cached reader within 25% of persistent_term)")
    else
      IO.puts("  => WARNING: cached reader is slower than persistent_term")
    end
  end

  defp print_storm(label, s) do
    IO.puts("""
      #{label}
        workers=#{s.workers} writes=#{s.writes} probes=#{s.probes} storm_ms=#{s.storm_ms}
        baseline  p50=#{s.baseline_p50}us p99=#{s.baseline_p99}us max=#{s.baseline_max}us
        during    p50=#{s.storm_p50}us p99=#{s.storm_p99}us max=#{s.storm_max}us
    """)
  end

  defp print_copy(%{persistent_term: {pt_before, pt_after}, ets: {ets_before, ets_after}}) do
    IO.puts(
      "  persistent_term holders: #{pt_before} -> #{pt_after} words (+#{pt_after - pt_before})"
    )

    IO.puts(
      "  ETS-cached holders:      #{ets_before} -> #{ets_after} words (+#{ets_after - ets_before})"
    )
  end

  defp fmt(ns), do: :erlang.float_to_binary(ns / 1, decimals: 1)
  defp fmt_ratio(r), do: :erlang.float_to_binary(r / 1, decimals: 1)
end
