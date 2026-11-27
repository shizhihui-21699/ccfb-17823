defmodule MdsConfig.StaticCache do
  @moduledoc """
  静态参考数据的 persistent_term 缓存——**只**放读写比极高的数据
  (合约表、交易日历等,读百万次级、写随发布/日切)。

  防护措施:

  1. **写入串行化**:所有写经过本 GenServer,杜绝并发覆盖。
  2. **内容去重**:新值与旧值相等时不执行 `persistent_term:put`,
     避免无谓的全节点扫描。
  3. **可观测**:每次真实写入都记日志并计数,运维可以审计
     persistent_term 写入频率(这是全节点停顿的直接来源)。

  注意:即使做了这些,每次真实写入仍会触发全节点 GC 扫描,
  所以准入标准是"写入基本只发生在发布/日切时"。任何运营后台
  可随时修改的数据都不应该进这里——去 `MdsConfig.Store`(ETS)。
  """

  use GenServer

  require Logger

  defstruct writes: 0, deduped: 0

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc "读静态数据。直接 `persistent_term:get`,不经过 GenServer。"
  @spec get(atom(), term()) :: term()
  def get(key, default \\ nil) do
    :persistent_term.get({__MODULE__, key}, default)
  end

  @doc "写静态数据(串行、去重)。值未变化时返回 `{:error, :unchanged}` 且不产生写入。"
  @spec put(atom(), term()) :: :ok | {:error, :unchanged}
  def put(key, value) do
    GenServer.call(__MODULE__, {:put, key, value})
  end

  @doc "运行统计(真实写入次数、被去重跳过的次数)。"
  def stats do
    GenServer.call(__MODULE__, :stats)
  catch
    :exit, _ -> %{}
  end

  @impl true
  def init(_opts), do: {:ok, %__MODULE__{}}

  @impl true
  def handle_call({:put, key, value}, _from, state) do
    pt_key = {__MODULE__, key}

    if :persistent_term.get(pt_key, :__mds_missing__) == value do
      {:reply, {:error, :unchanged}, %{state | deduped: state.deduped + 1}}
    else
      :persistent_term.put(pt_key, value)

      Logger.warning(
        "persistent_term write: #{inspect(key)} " <>
          "(total #{state.writes + 1}) — triggers node-wide GC scan"
      )

      {:reply, :ok, %{state | writes: state.writes + 1}}
    end
  end

  def handle_call(:stats, _from, state) do
    {:reply, %{static_writes: state.writes, static_deduped: state.deduped}, state}
  end
end
