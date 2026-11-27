# 基准:高频配置写入对推送热路径的影响
#   Phase A — 旧方案:配置放 persistent_term,写线程 30 次/秒覆盖
#   Phase B — 新方案:配置放 MdsConfig(ETS + 合并写),同样的写入压力
#
# 推送进程模拟真实通道循环:
#   * 配置缓存在进程 state 里(跨写入持有引用 —— 这是 persistent_term
#     覆盖时触发该进程全量 GC 的前提,也是生产事故的机制)
#   * 维护一个有界发送缓冲(模拟通道进程的堆规模)
#   * 每轮 1ms 节奏(事件驱动,而非自旋)
# 运行:mix run bench/hot_path_bench.exs

Mix.Task.run("app.start")

alias MdsConfig.Store

push_processes = String.to_integer(System.get_env("PUSHERS") || "3000")
buffer_size = String.to_integer(System.get_env("BUFFER") || "500")
write_rate = String.to_integer(System.get_env("WRITE_RATE") || "30")
phase_ms = String.to_integer(System.get_env("PHASE_MS") || "4000")

buckets = [10, 100, 1_000, 10_000, 100_000]
labels = ["<10µs", "<100µs", "<1ms", "<10ms", "<100ms", ">=100ms"]

hist = :ets.new(:hist, [:named_table, :public, write_concurrency: true, decentralized_counters: true])

bucket_of = fn us -> Enum.find_index(buckets, fn b -> us < b end) || length(buckets) end
record = fn us -> :ets.update_counter(hist, bucket_of.(us), {2, 1}, {0, 0}) end

spawn_pushers = fn mode, flag ->
  :persistent_term.put({:bench_flag, flag}, false)

  for _ <- 1..push_processes do
    spawn(fn ->
      # state: {配置缓存, 距下次刷新, 发送缓冲}
      # 配置缓存约 200 轮(~200ms)刷新一次 —— 模拟真实通道"变更通知才刷新"的模式,
      # 这意味着 persistent_term 覆盖时绝大多数进程正持有旧值
      loop = fn loop, state ->
        if :persistent_term.get({:bench_flag, flag}, false) do
          :done
        else
          {us, new_state} =
            :timer.tc(fn ->
              {cached_cfg, ttl, buffer} = state

              config =
                if ttl <= 0 do
                  case mode do
                    :persistent_term -> :persistent_term.get(:bench_config, %{})
                    :ets -> MdsConfig.get_limits(:bench_inst)
                  end
                else
                  cached_cfg
                end

              msg = %{symbol: "600000", price: 12.34, cfg: config, ts: System.monotonic_time()}
              new_buffer = [msg | buffer] |> Enum.take(buffer_size)
              new_ttl = if ttl <= 0, do: 200, else: ttl - 1
              {config, new_ttl, new_buffer}
            end)

          record.(us)
          Process.sleep(1)
          loop.(loop, new_state)
        end
      end

      loop.(loop, {nil, 0, []})
    end)
  end

  flag
end

run_phase = fn name, mode, writer ->
  :ets.delete_all_objects(hist)
  flag = spawn_pushers.(mode, :"flag_#{mode}")
  Process.sleep(500) # 预热,让缓冲填满

  {gc_before, words_before, _} = :erlang.statistics(:garbage_collection)
  mem_before = :erlang.memory(:total)

  writer_pid =
    spawn(fn ->
      write_loop = fn loop, i ->
        receive do
          :stop -> :done
        after
          div(1000, write_rate) ->
            writer.(i)
            loop.(loop, i + 1)
        end
      end

      write_loop.(write_loop, 0)
    end)

  Process.sleep(phase_ms)
  send(writer_pid, :stop)
  :persistent_term.put({:bench_flag, flag}, true)
  Process.sleep(300)

  {gc_after, words_after, _} = :erlang.statistics(:garbage_collection)
  mem_after = :erlang.memory(:total)

  counts = :ets.tab2list(hist) |> Map.new()
  total = counts |> Map.values() |> Enum.sum()
  writes = div(write_rate * phase_ms, 1000)

  IO.puts("\n== #{name} ==")
  IO.puts("推送进程: #{push_processes}(缓冲 #{buffer_size} 条),写入: #{write_rate} 次/秒 × #{phase_ms}ms,采样轮次: #{total}")

  Enum.with_index(labels, fn label, i ->
    count = Map.get(counts, i, 0)
    pct = if total > 0, do: Float.round(count / total * 100, 3), else: 0.0
    IO.puts("  #{String.pad_trailing(label, 9)} #{String.pad_leading(Integer.to_string(count), 10)}  (#{pct}%)")
  end)

  slow = for i <- 2..5, reduce: 0, do: (acc -> acc + Map.get(counts, i, 0))
  IO.puts("  >1ms 轮次: #{slow} (#{if total > 0, do: Float.round(slow / total * 100, 4), else: 0.0}%)")
  IO.puts("  GC 次数增量: #{gc_after - gc_before}(每次写入摊 #{Float.round((gc_after - gc_before) / writes, 1)} 次)")
  IO.puts("  GC 回收字量增量: #{Float.round((words_after - words_before) * 8 / 1_000_000, 1)} MB")
  IO.puts("  内存净变化: #{Float.round((mem_after - mem_before) / 1_000_000, 1)} MB")
end

# ------------------------------------------------------------------
# 纯读延迟对比(验证热路径不回退)
# ------------------------------------------------------------------
# 旧方案的典型反模式:所有机构的配置放在同一个 persistent_term key 下,
# 任何一家改了限额,覆盖的都是这整棵大树
big_config =
  for i <- 1..1000,
      into: %{},
      do: {:"inst_#{i}", %{max_qps: i, max_subscriptions: 500, push_enabled: true, symbols: ["600000", "000001"]}}

IO.puts("配置项大小(1000 家机构): #{Float.round(:erlang.external_size(big_config) / 1024, 1)} KB")

:persistent_term.put(:bench_config, big_config)
Store.merge_update(:bench_inst, %{max_qps: 42})
Process.sleep(300)

reads = 100_000
{pt_us, _} = :timer.tc(fn -> for _ <- 1..reads, do: :persistent_term.get(:bench_config) end)
{ets_us, _} = :timer.tc(fn -> for _ <- 1..reads, do: MdsConfig.get_limits(:bench_inst) end)

IO.puts("== 纯读延迟(#{reads} 次) ==")
IO.puts("  persistent_term 全量配置读: #{Float.round(pt_us / reads, 2)} µs/次")
IO.puts("  ETS 单机构记录读:          #{Float.round(ets_us / reads, 2)} µs/次")

# ------------------------------------------------------------------
# Phase A:旧方案 — persistent_term 高频覆盖
# ------------------------------------------------------------------
run_phase.("Phase A:persistent_term 高频覆盖(旧方案)", :persistent_term, fn i ->
  :persistent_term.put(:bench_config, Map.put(big_config, :tick, i))
end)

# ------------------------------------------------------------------
# Phase B:新方案 — ETS + 合并写
# ------------------------------------------------------------------
run_phase.("Phase B:ETS + 合并写(新方案)", :ets, fn i ->
  Store.merge_update(:bench_inst, %{max_qps: i})
end)

IO.puts("\n完成。")
