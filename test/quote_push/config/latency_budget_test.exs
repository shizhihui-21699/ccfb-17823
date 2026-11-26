defmodule QuotePush.Config.LatencyBudgetTest do
  @moduledoc """
  Guards the "reads must not regress" requirement.

  This is a performance test, so it is tagged `:performance` and excluded from
  the default run (`mix test`) — a busy CI box would make it flaky. Run it
  explicitly:

      mix test --include performance

  The assertion is deliberately generous (the cached reader may be up to 2×
  `persistent_term.get`) because microbenchmarks move with machine load. The
  real signal is the *order of magnitude*: the cached reader must be tens of
  nanoseconds, not the ~100–150 ns of a bare ETS read.
  """

  use ExUnit.Case, async: false

  alias QuotePush.Bench

  @moduletag :performance
  @moduletag timeout: 120_000

  test "the hot read does not regress against persistent_term" do
    # Enough iterations to dominate scheduler noise, few enough to stay quick.
    %{persistent_term: pt, ets: ets, cached_atomics: cached} = Bench.read_latency(2_000_000)

    IO.puts("""
      read latency (ns/op): persistent_term=#{Float.round(pt, 1)} \
      ets=#{Float.round(ets, 1)} cached=#{Float.round(cached, 1)}\
    """)

    assert cached < pt * 2,
           "cached reader (#{cached} ns) must not be slower than ~2x persistent_term (#{pt} ns)"

    assert cached < ets,
           "cached reader (#{cached} ns) must beat a bare ETS read (#{ets} ns), " <>
             "which is what a naive migration would have used"
  end

  test "a config write does not stall unrelated processes" do
    Bench.ensure_store!()

    # Fewer workers keeps this fast while still exposing the effect.
    legacy = Bench.storm(workers: 400, writes: 60, probes: 200, mode: :legacy)
    new = Bench.storm(workers: 400, writes: 60, probes: 200, mode: :new)

    IO.puts("""
      storm p99: legacy #{legacy.baseline_p99}->#{legacy.storm_p99}us \
      new #{new.baseline_p99}->#{new.storm_p99}us\
    """)

    # The new path's p99 must not balloon the way the legacy path's does.
    assert new.storm_p99 <= max(new.baseline_p99 * 4, 5_000),
           "new-path p99 under storm (#{new.storm_p99}us) grew far beyond baseline (#{new.baseline_p99}us)"

    # And the contrast must be visible, or the test is not testing anything: the
    # legacy path should show a meaningfully worse tail under the same load.
    assert legacy.storm_p99 > legacy.baseline_p99 * 2,
           "expected the legacy path to degrade under the storm; " <>
             "got baseline #{legacy.baseline_p99}us vs storm #{legacy.storm_p99}us " <>
             "(if this fails, the harness no longer reproduces the incident)"
  end
end
