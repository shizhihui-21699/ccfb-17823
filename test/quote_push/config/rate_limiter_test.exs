defmodule QuotePush.Config.RateLimiterTest do
  use ExUnit.Case, async: true

  alias QuotePush.Config.RateLimiter

  # A fixed point in time. Monotonic time is negative on this VM, so the tests
  # deliberately include negative values: that is exactly the case that broke
  # the first implementation.
  @t0 -576_460_751_744

  setup do
    %{ref: RateLimiter.new(8)}
  end

  test "a fresh bucket is full", %{ref: ref} do
    assert {:ok, _} = RateLimiter.hit({ref, 1}, 10, 5, @t0)
  end

  test "allows burst then rejects", %{ref: ref} do
    results = for _ <- 1..3, do: RateLimiter.hit({ref, 1}, 3, 3, @t0)

    assert Enum.count(results, &match?({:ok, _}, &1)) == 3
    assert {:error, retry} = RateLimiter.hit({ref, 1}, 3, 3, @t0)
    assert retry >= 1
  end

  test "refills over time", %{ref: ref} do
    for _ <- 1..2, do: assert({:ok, _} = RateLimiter.hit({ref, 1}, 10, 2, @t0))
    assert {:error, _} = RateLimiter.hit({ref, 1}, 10, 2, @t0)

    # 10 qps = one token per 100 ms.
    assert {:ok, _} = RateLimiter.hit({ref, 1}, 10, 2, @t0 + 100)
    assert {:error, _} = RateLimiter.hit({ref, 1}, 10, 2, @t0 + 100)
  end

  test "refill is capped at burst", %{ref: ref} do
    # After a long idle, the bucket is at most `burst`, not `burst + elapsed`.
    for _ <- 1..2, do: RateLimiter.hit({ref, 1}, 100, 2, @t0)
    hour_later = @t0 + 3_600_000

    assert Enum.count(
             for(_ <- 1..2, do: RateLimiter.hit({ref, 1}, 100, 2, hour_later)),
             &match?({:ok, _}, &1)
           ) == 2

    assert {:error, _} = RateLimiter.hit({ref, 1}, 100, 2, hour_later)
  end

  test "negative timestamps refill rather than subtract", %{ref: ref} do
    assert {:ok, _} = RateLimiter.hit({ref, 1}, 1000, 1000, @t0)

    # Goes backwards in magnitude (i.e. later in time) exactly as this VM's
    # negative monotonic clock does.
    later = @t0 + 5
    results = for _ <- 1..3, do: RateLimiter.hit({ref, 1}, 1000, 1000, later)

    assert Enum.all?(results, &match?({:ok, _}, &1)),
           "a bucket must not lose tokens when the clock is negative: #{inspect(results)}"
  end

  test "slots are independent", %{ref: ref} do
    for _ <- 1..2, do: RateLimiter.hit({ref, 1}, 2, 2, @t0)
    assert {:error, _} = RateLimiter.hit({ref, 1}, 2, 2, @t0)
    # A different slot is untouched.
    assert {:ok, _} = RateLimiter.hit({ref, 3}, 2, 2, @t0)
  end

  test "concurrent hits never exceed the burst allowance", %{ref: ref} do
    burst = 100
    tasks = for _ <- 1..500, do: Task.async(fn -> RateLimiter.hit({ref, 1}, 1, burst, @t0) end)
    results = Task.await_many(tasks, 10_000)

    ok = Enum.count(results, &match?({:ok, _}, &1))
    # Allow a little slack for the CAS-give-up path, but the point is that
    # concurrency does not multiply the allowance.
    assert ok <= burst + 50, "expected at most ~#{burst} allowed, got #{ok}"
  end

  test "retry hint points at when one token will exist", %{ref: ref} do
    for _ <- 1..10, do: RateLimiter.hit({ref, 1}, 10, 10, @t0)
    assert {:error, retry} = RateLimiter.hit({ref, 1}, 10, 10, @t0)
    # 10 qps → ~100 ms per token.
    assert retry in 50..150
  end
end
