# MdsConfig — 行情推送服务的机构配置存储(重做版)

替代"所有机构推送配置/限额塞进 `persistent_term`"的旧方案。
解决的事故:运营后台允许机构管理员随时改限额,脚本每秒改几十次,
每次 `persistent_term:put` 覆盖都触发**全节点进程扫描**,几十万个推送
进程被反复强制 GC,推送延迟从几毫秒飙到几秒。

## 事故机制(已在 OTP 29 上实测复现)

`persistent_term:put/2` 覆盖已存在的 key 时,BEAM 必须确认没有任何进程
还持有旧值引用才能回收内存——持有旧值的进程会被逐一强制 GC(把旧值
复制进自己的堆)。成本 = **进程数 × 写入频率**,与改了哪家机构无关。

`bench/isolation_probe.exs` 实测(20000 个持有旧值的睡眠进程):

| 操作 | 单次写耗时 | 写后 2s 内全节点 GC 增量 |
|------|-----------|--------------------------|
| `persistent_term:put` 覆盖 100KB 配置 | 188 µs | **20068 次(≈每进程 1 次)** |
| `:ets.insert` 同尺寸覆盖 | 72 µs | **1 次** |

生产里是几十万个各带真实堆的通道进程 × 每秒几十次覆盖 = 每秒上百万次
强制全量 GC,调度器被打满,推送延迟随之爆炸。

## 第一步:审计现有代码的所有 persistent_term 写入路径

在旧代码库里按以下模式逐一排查,并给每条路径标注**触发者**和**频率**:

```bash
# 直接写入
rg -n 'persistent_term:put|:persistent_term\.put' --type elixir
# 间接写入(封装层,最常见的漏网之鱼)
rg -n 'def .*put|def .*set|def .*update|def .*refresh' --type elixir \
  | xargs grep -l persistent_term 2>/dev/null
# 容易混淆的全局可变状态(审计时一并记录,但成本模型不同)
rg -n 'Application\.put_env|Application\.put_all_env' --type elixir
```

对每条路径回答三个问题:

1. **谁触发?** 运营后台 API / 定时同步 / 启动加载 / 行情驱动?
2. **峰值频率?** 发布时一次、日切一次,还是随请求可达每秒几十次?
3. **写入的是不是整棵大树?** 单 key 存全量配置时,改一家 = 覆盖全部,
   是最坏的组合(本次事故的直接原因)。

## 第二步:按读写比分类,决定每种数据的去向

| 类别 | 判定标准 | 存储 | 本项目实现 |
|------|---------|------|-----------|
| 高频可变 | 写随时可能发生(用户/后台触发),或写频率 > 1 次/分钟 | **ETS**,按机构分键 | `MdsConfig.Store` |
| 静态参考 | 读:写 ≥ 10⁵:1,写基本只在发布/日切 | persistent_term(串行+去重写入) | `MdsConfig.StaticCache` |
| 连接级 | 只属于一个连接的生命周期 | 通道进程自身 state | Phoenix Channel socket assigns |

经验法则:**只要"运营后台能随时改"这一条成立,就不许进 persistent_term**。
persistent_term 的写入成本由全节点进程数放大,只有写入接近零的数据
才付得起。

## 第三步:新架构

```
读热路径(几十万推送进程)          写路径(运营后台)
                               
  MdsConfig.get_limits/1          MdsConfig.update_limits/2
        │                               │
        ▼                               ▼
  :ets.lookup(单机构记录)         MdsConfig.Throttle ──超限──▶ {:error, :rate_limited}
  调用进程内完成,零消息传递             │ (按机构 5 次/秒,ETS 原子计数)
  ~0.2 µs,无全局影响                   ▼
                                  MdsConfig.Store (GenServer)
                                    合并缓冲:同机构 100ms 窗口内
                                    多次修改只留最后一次
                                        │
                                        ▼ 每 100ms 批量 flush
                                  :ets.insert(每机构一条)
                                        │
                                        ▼
                                  订阅者收 {:limits_changed, ids}
                                  (每窗口最多一条,批量)
```

关键设计:

- **读不经过任何 GenServer**:ETS 表 `:public` + `read_concurrency`,
  推送进程直接 `:ets.lookup`,只复制本机构那一条小记录(旧方案读的是
  全量配置大树)。实测读延迟 0.18 µs/次,与 persistent_term 的 0.04 µs
  同量级,热路径无回退。
- **写合并**:`Store` 把同一机构 100ms 窗口内的修改合并成一次 ETS 写入,
  版本号单调递增,变更通知按批次合并发送。
- **写节流**:`Throttle` 按机构固定窗口限流(默认 5 次/秒,ETS
  `update_counter` 原子计数,不经过 GenServer),超限直接拒绝——
  "脚本每秒改几十次"在入口就被挡掉,到不了存储层。
- **静态数据留 persistent_term 但上锁**:`StaticCache` 串行化所有写入、
  内容去重(值没变不触发覆盖)、每次真实写入记 warning 日志并计数,
  让 persistent_term 写入频率可审计。

## 与 Phoenix 通道的集成

```elixir
# 推送循环里:每次推送前直接读,亚微秒
def handle_info({:quote, quote}, socket) do
  limits = MdsConfig.get_limits(socket.assigns.institution_id)
  if limits.push_enabled, do: push(socket, "quote", quote)
  {:noreply, socket}
end

# 或者缓存到 assigns,靠变更通知失效(读得更少)
def join(_, _, socket) do
  :ok = MdsConfig.subscribe_limits()
  {:ok, assign(socket, :limits_version, 0)}
end

def handle_info({:limits_changed, ids}, socket) do
  if socket.assigns.institution_id in ids do
    {limits, v} = MdsConfig.get_limits_with_version(socket.assigns.institution_id)
    {:noreply, assign(socket, limits: limits, limits_version: v)}
  else
    {:noreply, socket}
  end
end

# 运营后台 controller:超限返回 429
def update(conn, %{"limits" => attrs}) do
  case MdsConfig.update_limits(conn.assigns.institution_id, atomize(attrs)) do
    :ok -> json(conn, %{status: "accepted"})          # 合并窗口内生效
    {:error, :rate_limited} -> conn |> put_status(429) |> json(%{error: "too frequent"})
  end
end
```

## 迁移步骤

1. 审计(第一节)列出所有 persistent_term 写入路径,按读写比分类打标。
2. 双写过渡:旧路径继续写 persistent_term,同时调 `MdsConfig.update_limits/2`;
   读路径切到 `MdsConfig.get_limits/1`(ETS 未命中回退旧逻辑)。
3. 观察 `MdsConfig.stats()` 与 `StaticCache.stats()` 一周,确认 ETS 命中率、
   合并比、节流拒绝量符合预期。
4. 拆除旧写入路径,persistent_term 里只保留 `StaticCache` 管理的静态数据。
5. 上线后持续告警:`StaticCache` 的 warning 日志(persistent_term 真实写入)
   频率应接近零;任何增长都说明有数据被错误分类。

## 验证

```bash
mix test                              # 9 个用例:合并/节流/读路径/静态去重
mix run bench/isolation_probe.exs     # 事故机制复现(上文表格)
mix run bench/hot_path_bench.exs      # 2 万推送进程下的读写对比
```

`hot_path_bench` 实测(20000 推送进程、30 次/秒写入):

- 纯读:persistent_term 全量读 0.04 µs/次,ETS 单机构读 0.18 µs/次 ——
  同为亚微秒,**热路径无回退**;
- 写入期推送循环 >1ms 的轮次占比:两方案均 ≈0%(本机 14 核压不出
  生产规模的调度饱和,事故机制见 `isolation_probe` 的 GC 计数证据);
- 新方案下写入只产生 1 次 GC(写入者自身),与进程数彻底解耦。
