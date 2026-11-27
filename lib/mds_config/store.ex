defmodule MdsConfig.Store do
  @moduledoc """
  机构限额的所有者与唯一写入者。

  - 持有一张 public ETS 表,读路径完全绕过本进程(调用方直接 `:ets.lookup`)。
  - 写路径是合并缓冲:同一机构在 flush 窗口内的多次修改只保留最后一次,
    flush 时每家机构一条 `:ets.insert`。
  - 变更通知按 flush 批次合并发送,订阅者每窗口最多收一条消息。
  """

  use GenServer

  require Logger

  @table :mds_config_limits
  @flush_interval_ms 100

  defstruct pending: %{}, subscribers: MapSet.new(), timer: nil, merged_updates: 0, flushes: 0

  # ------------------------------------------------------------------
  # 客户端 API
  # ------------------------------------------------------------------

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc "ETS 表名(读路径直接用,不需要经过 GenServer)。"
  def table, do: @table

  @doc "合并一次限额修改(异步,下一个 flush 周期生效)。"
  @spec merge_update(term(), map()) :: :ok
  def merge_update(institution_id, attrs) do
    GenServer.cast(__MODULE__, {:merge, institution_id, attrs})
  end

  @doc "订阅变更通知。"
  def subscribe(pid), do: GenServer.call(__MODULE__, {:subscribe, pid})

  @doc "取消订阅。"
  def unsubscribe(pid), do: GenServer.call(__MODULE__, {:unsubscribe, pid})

  @doc "运行统计。"
  def stats do
    GenServer.call(__MODULE__, :stats)
  catch
    :exit, _ -> %{}
  end

  # ------------------------------------------------------------------
  # GenServer 回调
  # ------------------------------------------------------------------

  @impl true
  def init(_opts) do
    table =
      :ets.new(@table, [
        :named_table,
        :set,
        :public,
        read_concurrency: true,
        write_concurrency: true,
        decentralized_counters: true
      ])

    Logger.info("MdsConfig.Store started, ETS table #{inspect(table)} created")

    {:ok, %__MODULE__{timer: schedule_flush()}}
  end

  @impl true
  def handle_cast({:merge, institution_id, attrs}, state) do
    pending =
      Map.update(state.pending, institution_id, attrs, &Map.merge(&1, attrs))

    {:noreply, %{state | pending: pending, merged_updates: state.merged_updates + 1}}
  end

  @impl true
  def handle_call({:subscribe, pid}, _from, state) do
    Process.monitor(pid)
    {:reply, :ok, %{state | subscribers: MapSet.put(state.subscribers, pid)}}
  end

  def handle_call({:unsubscribe, pid}, _from, state) do
    {:reply, :ok, %{state | subscribers: MapSet.delete(state.subscribers, pid)}}
  end

  def handle_call(:stats, _from, state) do
    {:reply,
     %{
       merged_updates: state.merged_updates,
       flushes: state.flushes,
       pending: map_size(state.pending),
       subscribers: MapSet.size(state.subscribers)
     }, state}
  end

  @impl true
  def handle_info(:flush, %{pending: pending} = state) when map_size(pending) == 0 do
    {:noreply, %{state | timer: schedule_flush()}}
  end

  def handle_info(:flush, state) do
    now = System.system_time(:second)

    # 每家机构一条写入:合并 attrs 到现有记录,版本号 +1
    changed_ids =
      for {institution_id, attrs} <- state.pending do
        {limits, version} = read_current(institution_id)
        new_limits = Map.merge(limits, attrs)
        :ets.insert(@table, {institution_id, new_limits, version + 1})
        _ = now
        institution_id
      end

    notify_subscribers(state.subscribers, changed_ids)

    {:noreply, %{state | pending: %{}, flushes: state.flushes + 1, timer: schedule_flush()}}
  end

  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    {:noreply, %{state | subscribers: MapSet.delete(state.subscribers, pid)}}
  end

  # ------------------------------------------------------------------
  # 内部
  # ------------------------------------------------------------------

  defp read_current(institution_id) do
    case :ets.lookup(@table, institution_id) do
      [{^institution_id, limits, version}] -> {limits, version}
      [] -> {MdsConfig.default_limits(), 0}
    end
  end

  defp notify_subscribers(subscribers, changed_ids) do
    Enum.each(subscribers, fn pid ->
      send(pid, {:limits_changed, changed_ids})
    end)
  end

  defp schedule_flush do
    Process.send_after(self(), :flush, @flush_interval_ms)
  end
end
