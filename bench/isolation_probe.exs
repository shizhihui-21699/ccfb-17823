# 隔离验证:persistent_term 覆盖对"持有旧值的睡眠进程"的影响
# 20000 个睡眠进程各自持有配置引用(不产生自有垃圾),
# 覆盖一次 persistent_term,观察全节点 GC 计数与耗时。
# 运行:mix run bench/isolation_probe.exs

n = String.to_integer(System.get_env("PUSHERS") || "20000")

big_config =
  for i <- 1..1000,
      into: %{},
      do: {:"inst_#{i}", %{max_qps: i, max_subscriptions: 500, push_enabled: true}}

:persistent_term.put(:probe_config, big_config)

# 睡眠进程:state 里持有配置引用,自身几乎不产生垃圾
parent = self()

pids =
  for _ <- 1..n do
    spawn(fn ->
      cfg = :persistent_term.get(:probe_config)
      send(parent, :ready)

      loop = fn loop, cfg ->
        receive do
          :die -> :ok
        after
          60_000 -> loop.(loop, cfg)
        end
      end

      loop.(loop, cfg)
    end)
  end

for _ <- 1..n, do: receive(do: (:ready -> :ok))
Process.sleep(500)

{gc0, words0, _} = :erlang.statistics(:garbage_collection)

# 覆盖一次
{put_us, _} =
  :timer.tc(fn ->
    :persistent_term.put(:probe_config, Map.put(big_config, :tick, 1))
  end)

Process.sleep(2_000) # 等全局扫描/回收完成
{gc1, words1, _} = :erlang.statistics(:garbage_collection)

IO.puts("进程数: #{n}(睡眠,持有旧值引用)")
IO.puts("persistent_term:put 本身耗时: #{put_us} µs")
IO.puts("覆盖后 2s 内 GC 次数增量: #{gc1 - gc0}")
IO.puts("覆盖后 2s 内 GC 回收字量: #{Float.round((words1 - words0) * 8 / 1_000_000, 2)} MB")

# 对照:ETS 覆盖
table = :ets.new(:probe, [:named_table, :public, :set])
:ets.insert(table, {:config, big_config})
{gc2, _, _} = :erlang.statistics(:garbage_collection)

{ets_us, _} =
  :timer.tc(fn ->
    :ets.insert(table, {:config, Map.put(big_config, :tick, 2)})
  end)

Process.sleep(2_000)
{gc3, _, _} = :erlang.statistics(:garbage_collection)

IO.puts("\n对照 — ETS 同尺寸覆盖:")
IO.puts(":ets.insert 本身耗时: #{ets_us} µs")
IO.puts("覆盖后 2s 内 GC 次数增量: #{gc3 - gc2}")

Enum.each(pids, &send(&1, :die))
