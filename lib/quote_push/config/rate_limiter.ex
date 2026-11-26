defmodule QuotePush.Config.RateLimiter do
  @moduledoc """
  Per-institution token bucket, evaluated at the API edge.

  This is the *throttle* half of "合并 + 节流": the coalescing window lives in
  `QuotePush.Config.Store`, and this module rejects the surplus before it ever
  becomes a message in the store's mailbox. That placement matters — a
  rejecting store is still a store whose mailbox is being filled by the abusive
  client.

  ## Implementation

  The whole bucket is packed into **one** `:atomics` word, so refill-and-debit is
  a single compare-and-swap. Two separate atomics (tokens, timestamp) would need
  a two-word atomic update that `:atomics` does not offer, and the resulting
  read-modify-write races are the usual way a limiter under concurrent load lets
  several times the configured rate through.

  Word layout (fits in 63 bits):

      | tokens_milli (40 bits) | last_ms mod 2^23 (23 bits) |

    * tokens are counted in **milli-tokens** so a bucket refilled every
      millisecond keeps sub-token precision instead of rounding down to zero;
    * `last_ms` is stored modulo 2^23 (~2.3 hours); elapsed time is recovered by
      modular subtraction, exact for any gap shorter than that, and the bucket is
      refilled on every request anyway.

  ## Units

  `hit/4` takes `qps` (tokens per **second**) and `burst` (tokens). Internally
  one token is `@token` milli-units, so a 100 qps bucket refills `100_000 / 1000
  = 100` milli-tokens per millisecond.

  A slot reading `0` is a fresh bucket and is treated as full, so no
  initialisation pass is needed.
  """

  import Bitwise

  @tok_bits 40
  @ts_bits 23
  @ts_mod 1 <<< @ts_bits
  @ts_mask @ts_mod - 1
  @max_tokens_milli (1 <<< @tok_bits) - 1
  @token 1_000
  @max_attempts 64

  @typedoc "Slot address inside an atomics shard: `{ref, index}`."
  @type slot :: {reference(), non_neg_integer()}

  @doc """
  Debits one token from `slot`.

  Returns `{:ok, tokens_remaining_milli}` or `{:error, retry_after_ms}`.

  `qps` and `burst` come from the institution's *current committed snapshot*, so
  an admin tightening a limit takes effect on the very next request — the limiter
  keeps no policy of its own.
  """
  @spec hit(slot(), pos_integer(), pos_integer(), integer()) ::
          {:ok, non_neg_integer()} | {:error, pos_integer()}
  def hit({ref, index}, qps, burst, now_ms)
      when is_reference(ref) and is_integer(qps) and qps > 0 and is_integer(burst) and
             burst > 0 do
    # Milli-tokens added per millisecond of elapsed time.
    refill_per_ms = max(1, div(qps * @token, 1_000))
    capacity = min(burst * @token, @max_tokens_milli)
    do_hit(ref, index, refill_per_ms, capacity, now_ms, 0)
  end

  defp do_hit(ref, index, refill_per_ms, capacity, now, attempts) when attempts < @max_attempts do
    packed = :atomics.get(ref, index)

    # Work entirely in masked-time space. `System.monotonic_time/1` is negative
    # on this VM, and mixing a negative `now` with the masked `last` would make
    # `elapsed` come out hugely negative — which *subtracts* tokens on refill.
    now_ts = now &&& @ts_mask

    {tokens0, last} =
      if packed == 0 do
        {capacity, now_ts}
      else
        {packed >>> @ts_bits &&& @max_tokens_milli, packed &&& @ts_mask}
      end

    elapsed = rem(now_ts - last + @ts_mod, @ts_mod)
    tokens = min(capacity, tokens0 + elapsed * refill_per_ms)

    if tokens < @token do
      deficit = @token - tokens
      {:error, max(1, div(deficit + refill_per_ms - 1, refill_per_ms))}
    else
      desired = pack(tokens - @token, now_ts)

      case :atomics.compare_exchange(ref, index, packed, desired) do
        :ok -> {:ok, tokens - @token}
        _actual -> do_hit(ref, index, refill_per_ms, capacity, now, attempts + 1)
      end
    end
  end

  defp do_hit(_ref, _index, _refill_per_ms, _capacity, _now, _attempts) do
    # Lost every CAS: contention, not exhaustion. Let this one through rather
    # than fail an administrator's write on a scheduling coincidence.
    {:ok, 0}
  end

  defp pack(tokens_milli, now_ts) do
    min(tokens_milli, @max_tokens_milli) <<< @ts_bits ||| (now_ts &&& @ts_mask)
  end

  @doc "Allocates an atomics shard with `count` slots."
  @spec new(pos_integer()) :: reference()
  def new(count) when is_integer(count) and count > 0, do: :atomics.new(count, signed: false)

  @doc false
  def __pack__(tokens_milli, now_ms), do: pack(tokens_milli, now_ms)

  @doc false
  def __unpack__(packed) do
    {packed >>> @ts_bits &&& @max_tokens_milli, packed &&& @ts_mask}
  end
end
