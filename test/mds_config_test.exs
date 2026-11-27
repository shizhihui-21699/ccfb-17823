defmodule MdsConfigTest do
  use ExUnit.Case, async: false

  alias MdsConfig.{StaticCache, Store, Throttle}

  # 应用由 mix 启动(mod: {MdsConfig.Application, []}),各测试共享一套
  # Store/Throttle,用随机机构 ID 隔离用例。

  defp fresh_id, do: :"inst_#{System.unique_integer([:positive])}"

  defp wait_for_flush(timeout \\ 2_000) do
    # flush 周期 100ms,轮询直到 pending 清空
    deadline = System.monotonic_time(:millisecond) + timeout
    do_wait(deadline)
  end

  defp do_wait(deadline) do
    if Store.stats().pending == 0 do
      :ok
    else
      if System.monotonic_time(:millisecond) > deadline do
        raise "flush did not happen in time"
      else
        Process.sleep(10)
        do_wait(deadline)
      end
    end
  end

  describe "读写路径" do
    test "未配置的机构返回默认限额" do
      assert %{max_qps: 100, push_enabled: true} = MdsConfig.get_limits(fresh_id())
    end

    test "修改合并落库后可读,版本号递增" do
      id = fresh_id()
      assert :ok = MdsConfig.update_limits(id, %{max_qps: 500})
      wait_for_flush()

      assert %{max_qps: 500} = MdsConfig.get_limits(id)
      assert {_, 1} = MdsConfig.get_limits_with_version(id)

      assert :ok = MdsConfig.update_limits(id, %{push_enabled: false})
      wait_for_flush()

      assert %{max_qps: 500, push_enabled: false} = MdsConfig.get_limits(id)
      assert {_, 2} = MdsConfig.get_limits_with_version(id)
    end

    test "读路径不经过 Store 进程(纯 ETS 查询)" do
      id = fresh_id()
      :ok = MdsConfig.update_limits(id, %{max_qps: 1})
      wait_for_flush()

      {:messages, before_msgs} = Process.info(self(), :messages)
      _ = MdsConfig.get_limits(id)
      {:messages, after_msgs} = Process.info(self(), :messages)
      assert before_msgs == after_msgs
    end
  end

  describe "写合并" do
    # 合并是 Store 层的职责,这里直接调 Store.merge_update/2,
    # 绕过节流(节流行为由下面独立的用例覆盖)
    test "窗口内同一机构的多次修改合并成一次实际写入" do
      id = fresh_id()
      flushes_before = Store.stats().flushes

      for i <- 1..50 do
        :ok = Store.merge_update(id, %{max_qps: i})
      end

      wait_for_flush()

      # 50 次修改全部进了合并缓冲,但最后一次 flush 只写一次;
      # 最终值是窗口内最后一次修改
      assert %{max_qps: 50} = MdsConfig.get_limits(id)
      assert {_, 1} = MdsConfig.get_limits_with_version(id)
      assert Store.stats().flushes - flushes_before <= 2
    end

    test "变更通知按批次合并,订阅者每窗口最多收一条" do
      id = fresh_id()
      :ok = MdsConfig.subscribe_limits()

      for i <- 1..20 do
        :ok = Store.merge_update(id, %{max_qps: i})
      end

      wait_for_flush()

      messages = collect_messages([])
      changed = for {:limits_changed, ids} <- messages, id in ids, do: ids
      assert length(changed) <= 2

      :ok = MdsConfig.unsubscribe_limits()
    end
  end

  describe "节流" do
    test "同一机构每秒超过限额被拒绝" do
      id = fresh_id()
      limit = Throttle.limit()

      results = for _ <- 1..(limit * 4), do: MdsConfig.update_limits(id, %{max_qps: 1})

      ok_count = Enum.count(results, &(&1 == :ok))
      rejected = Enum.count(results, &(&1 == {:error, :rate_limited}))

      assert ok_count <= limit
      assert rejected > 0
    end

    test "不同机构互不影响" do
      id_a = fresh_id()
      id_b = fresh_id()

      for _ <- 1..(Throttle.limit() * 2) do
        MdsConfig.update_limits(id_a, %{max_qps: 1})
      end

      assert :ok = MdsConfig.update_limits(id_b, %{max_qps: 1})
    end
  end

  describe "静态缓存" do
    test "写入后可读" do
      key = :"static_#{System.unique_integer([:positive])}"
      assert :ok = MdsConfig.put_static(key, %{calendar: [2026, 11]})
      assert %{calendar: [2026, 11]} = MdsConfig.get_static(key)
    end

    test "相同值去重,不产生真实 persistent_term 写入" do
      key = :"static_#{System.unique_integer([:positive])}"
      before = StaticCache.stats()

      assert :ok = MdsConfig.put_static(key, [1, 2, 3])
      assert {:error, :unchanged} = MdsConfig.put_static(key, [1, 2, 3])
      assert {:error, :unchanged} = MdsConfig.put_static(key, [1, 2, 3])

      after_stats = StaticCache.stats()
      assert after_stats.static_writes - before.static_writes == 1
      assert after_stats.static_deduped - before.static_deduped == 2
    end
  end

  defp collect_messages(acc) do
    receive do
      msg -> collect_messages([msg | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end
end
