defmodule MdsConfig do
  @moduledoc """
  行情推送服务的机构配置存储——替代原来"所有配置都塞 persistent_term"的方案。

  ## 数据分类(按读写比)

  | 数据 | 示例 | 读写比 | 存储 |
  |------|------|--------|------|
  | 高频可变配置 | 机构限额、推送开关 | 写随时发生(运营后台) | ETS(`MdsConfig.Store`) |
  | 静态参考数据 | 合约表、交易日历 | 读百万级,写随发布 | persistent_term(`MdsConfig.StaticCache`,串行去重写入) |
  | 连接级临时状态 | 单连接订阅覆盖 | 只属一个进程 | 通道进程自身 state |

  ## 为什么不再用 persistent_term 存可变配置

  `persistent_term:put/2` 覆盖一个已存在的 key 时,BEAM 必须确保没有任何进程
  还持有旧值的引用才能回收它——这会触发对**全节点所有进程**的扫描/GC。
  几十万个推送进程在线时,每次覆盖都是一次全节点停顿;每秒几十次覆盖
  就是每秒几十次停顿,推送延迟从毫秒级飙到秒级。

  ## 读写路径

  - 读:`get_limits/1` 直接 `:ets.lookup`,在调用进程内完成,零消息传递,
    只复制查到的那一条记录,热路径延迟与原来读 persistent_term 同量级(亚微秒)。
  - 写:`update_limits/2` → `MdsConfig.Throttle`(按机构限流)→
    `MdsConfig.Store` 合并缓冲 → 周期性批量落 ETS。同一机构 100ms 内的
    多次修改合并成一次实际写入。
  """

  alias MdsConfig.{StaticCache, Store, Throttle}

  @default_limits %{max_qps: 100, max_subscriptions: 500, push_enabled: true}

  @doc "默认限额(机构没有任何自定义记录时返回)。"
  def default_limits, do: @default_limits

  # ------------------------------------------------------------------
  # 读热路径:直接 ETS 查询,不经过任何 GenServer
  # ------------------------------------------------------------------

  @doc """
  读取机构限额。推送热路径调用:纯 `:ets.lookup`,亚微秒级,无消息传递。
  """
  @spec get_limits(term()) :: map()
  def get_limits(institution_id) do
    case :ets.lookup(Store.table(), institution_id) do
      [{^institution_id, limits, _version}] -> limits
      [] -> @default_limits
    end
  end

  @doc "读取机构限额及其版本号(用于调用方做本地缓存失效判断)。"
  @spec get_limits_with_version(term()) :: {map(), non_neg_integer()}
  def get_limits_with_version(institution_id) do
    case :ets.lookup(Store.table(), institution_id) do
      [{^institution_id, limits, version}] -> {limits, version}
      [] -> {@default_limits, 0}
    end
  end

  # ------------------------------------------------------------------
  # 写路径:节流 + 合并
  # ------------------------------------------------------------------

  @doc """
  修改机构限额(运营后台入口)。

  先做按机构节流(超出频率拒绝),通过后进入合并缓冲,
  `Store` 会在下一个 flush 周期把同一机构的多次修改合并成一次 ETS 写入。

  返回 `:ok`(已接受,将在合并窗口内生效)或 `{:error, :rate_limited}`。
  """
  @spec update_limits(term(), map()) :: :ok | {:error, :rate_limited}
  def update_limits(institution_id, attrs) when is_map(attrs) do
    case Throttle.allow?(institution_id) do
      :ok -> Store.merge_update(institution_id, attrs)
      {:error, _} = err -> err
    end
  end

  @doc "订阅限额变更通知。每个 flush 周期最多收到一条 `{:limits_changed, ids}`。"
  @spec subscribe_limits() :: :ok
  def subscribe_limits, do: Store.subscribe(self())

  @doc "取消订阅限额变更通知。"
  @spec unsubscribe_limits() :: :ok
  def unsubscribe_limits, do: Store.unsubscribe(self())

  @doc "存储层运行统计(合并次数、flush 次数、被节流拒绝次数等)。"
  @spec stats() :: map()
  def stats do
    Map.merge(Store.stats(), Throttle.stats())
  end

  # ------------------------------------------------------------------
  # 静态数据(读写比极高,保留 persistent_term,但写入串行化且去重)
  # ------------------------------------------------------------------

  @doc "读静态参考数据(合约表、交易日历等)。"
  @spec get_static(atom(), term()) :: term()
  def get_static(key, default \\ nil), do: StaticCache.get(key, default)

  @doc """
  写静态参考数据。串行化、内容去重(值没变不产生 persistent_term 写入)。
  只应放读写比极高的数据——每次真实写入仍会触发全节点扫描。
  """
  @spec put_static(atom(), term()) :: :ok | {:error, :unchanged}
  def put_static(key, value), do: StaticCache.put(key, value)
end
