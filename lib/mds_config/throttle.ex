defmodule MdsConfig.Throttle do
  @moduledoc """
  按机构的修改频率限制(固定窗口计数器)。

  针对"脚本每秒改几十次"的场景:同一机构每秒最多接受
  `@max_writes_per_key_per_sec` 次修改请求,超出的直接拒绝
  (由调用方把 429 风格的错误返回给运营后台)。

  计数放在独立 ETS 表,用 `:ets.update_counter/4` 原子自增,
  不经过 GenServer,不会成为瓶颈。过期窗口由本进程定期清扫。
  """

  use GenServer

  @table :mds_config_throttle
  @max_writes_per_key_per_sec 5
  @sweep_interval_ms 60_000

  defstruct rejected: 0, allowed: 0

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  判断该机构本次修改是否被放行。原子操作,可在任意进程并发调用。
  """
  @spec allow?(term()) :: :ok | {:error, :rate_limited}
  def allow?(key) do
    window = System.system_time(:second)
    counter_key = {key, window}

    count =
      :ets.update_counter(@table, counter_key, {2, 1}, {counter_key, 0})

    if count <= @max_writes_per_key_per_sec do
      GenServer.cast(__MODULE__, :allowed)
      :ok
    else
      GenServer.cast(__MODULE__, :rejected)
      {:error, :rate_limited}
    end
  end

  @doc "每秒每机构允许的修改次数。"
  def limit, do: @max_writes_per_key_per_sec

  @doc "运行统计。"
  def stats do
    GenServer.call(__MODULE__, :stats)
  catch
    :exit, _ -> %{}
  end

  @impl true
  def init(_opts) do
    :ets.new(@table, [
      :named_table,
      :set,
      :public,
      write_concurrency: true,
      decentralized_counters: true
    ])

    Process.send_after(self(), :sweep, @sweep_interval_ms)
    {:ok, %__MODULE__{}}
  end

  @impl true
  def handle_cast(:allowed, state), do: {:noreply, %{state | allowed: state.allowed + 1}}
  def handle_cast(:rejected, state), do: {:noreply, %{state | rejected: state.rejected + 1}}

  @impl true
  def handle_call(:stats, _from, state) do
    {:reply, %{throttle_allowed: state.allowed, throttle_rejected: state.rejected}, state}
  end

  @impl true
  def handle_info(:sweep, state) do
    cutoff = System.system_time(:second) - 2
    # 删除两秒前的窗口计数
    :ets.select_delete(@table, [{{{:"$1", :"$2"}, :_}, [{:<, :"$2", cutoff}], [true]}])
    Process.send_after(self(), :sweep, @sweep_interval_ms)
    {:noreply, state}
  end
end
