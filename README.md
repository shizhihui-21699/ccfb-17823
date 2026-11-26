# QuotePush — 行情推送配置存储重做

一家证券公司的行情推送服务用 Elixir / Phoenix 通道给几十万个客户端推实时报价。为了读得快，
各机构的推送配置和限额放在 `:persistent_term`。运营后台允许机构管理员改自己的限额，有人写脚本
每秒改几十次，推送延迟从几毫秒飙到几秒。

这个仓库是配置存储部分的重做。

```
mix deps.get
mix test                        # 87 个测试
mix quote_push.bench            # 复现事故 + 测迁移后的收益
mix phx.server                  # 起服务（需要 :dev 环境）
```

---

## 1. 根因

`:persistent_term` 的文档写得很清楚：`put/2` 一个复杂项会**触发一次全局 GC**——节点上每个
进程都被调度去扫描自己的堆，并且如果某个进程还持有旧值，旧值会被**复制进那个进程的堆**。

在本仓库里把这件事量化了（`mix quote_push.bench`）：

```
=== 读延迟 (ns/op) ===
  persistent_term.get        34.4 ns
  :ets.lookup_element       133.9 ns
  cached reader (atomics+pd) 14.6 ns

=== 写风暴: 800 个推送进程, 100 次配置写 ===
  legacy (persistent_term)
    baseline  p50=3us p99=26us  max=61us
    during    p50=3us p99=330us max=408us      <- 事故现场
  new (ETS + atomics + reader)
    baseline  p50=3us p99=20us  max=29us
    during    p50=3us p99=20us  max=34us       <- 平

  verdict
    legacy p99 放大: 12.7x
    new    p99 放大: 1.0x

=== 复制效应 (20 个持有者, 堆字数) ===
  persistent_term 持有者: 4660 -> 3937660 (+3933000)
  ETS 缓存持有者:        3933000 -> 3933000 (+0)
```

第三段就是题目里说的"持久项存储覆盖时对持有旧值的进程会触发复制"：一个进程只要**留住了**
`:persistent_term` 的值，下一次写就会把这个值整个复制进它的堆。ETS 完全不会——留住的只是它
自己的一份拷贝，替换行对它无影响。

> 一个容易踩的坑：`persistent_term.put/2` 写入**相等**的值是文档化的 no-op。用相同的值做实验
> 会测出"零复制"，从而得出错误结论。本仓库的复现脚本都改 revision，确保写入的是不同项。

---

## 2. 写路径盘点

题目要求"找出代码里所有对持久项存储的写入路径并评估触发频率"。这份盘点以数据形式固化在
`QuotePush.Config.Audit`，并由 `test/quote_push/config/audit_test.exs` **扫描源码**校验：任何
新增的 `:persistent_term.put/erase` 若不在盘点表里，测试直接失败。

| # | 写路径 | 触发 | 频率 | 迁移后 |
|---|--------|------|------|--------|
| 1 | `Legacy.put_config/2`（原 AdminController.update） | 管理员改限额（HTTP） | **无上限**，事故中 10–50 次/秒 | ETS + 合并 |
| 2 | `Legacy.bump_readers_seen/1` | 每次编辑（被 #1 调用） | 与 #1 同为 1:1，**使全局 GC 频率翻倍** | `:atomics` |
| 3 | `Legacy.provision/2` | 机构开通（运维） | 每天数次 | ETS |
| 4 | `Legacy.deprovision/1` | 机构下线（运维） | 每月数次 | ETS |
| 5 | `Store.init/1` 的全局限流桶 | 节点启动 | 每节点一次 | **保留 persistent_term**（机器字） |
| 6 | `Persistence.mark_dirty/0` | 定期 tick | 每 5 秒一次 | **保留 persistent_term**（机器字） |

两类留在 `:persistent_term` 的都是**一个机器字**，且写入不在请求路径上。这是按读写比精确区分的结论：

- **高频可变 → 绝不进 `persistent_term`**。配置行、计数器、注册表都属此类。
- **只读、低频写、且体积小 → 才适合**。全局限流桶存的是 `:atomics` reference（一个字）；
  即使替换也不会触发全局 GC（文档明确说明单字项例外）。

### 一个反例，值得单独说

`Registry` 的第一版把"机构 → slot"整张 map 放在一个 `:persistent_term` 键里，理由是"读零拷贝"。
这个理由经不起它自己的成本模型：map 每次注册都重建，`put/2` 是 O(已有项数)，**并且**每个新值都是
新的 literal——注册 N 个机构是 O(N²) 个 literal。实测注册 5000 个就把 literal 分配器打爆了。

也就是说：**把高频写入从后台挪到开通流程，只是把同一个事故换了条路到达**。最终 registry 改成 ETS：
一次 join 读一行（~100ns，与每 tick 的推送成本无关），一次注册写一行。

---

## 3. 设计

```
                    ┌─────────────────────────────┐
  管理员 PATCH ───► │ ConfigController            │  校验(请求进程内) / 幂等键 / 体积上限
                    └──────────────┬──────────────┘
                                   │ Schema.validate
                    ┌──────────────▼──────────────┐
                    │ Store.submit/3              │  限流(per-inst + 全节点) → cast
                    └──────────────┬──────────────┘
                                   │ 合并进 pending，返回 202
                    ┌──────────────▼──────────────┐
                    │ Store (单写者 GenServer)     │  每 coalesce_ms(50ms) 落一次
                    └───────┬──────────────┬──────┘
                            │              │
                   ETS 行(快照)      :atomics slot (rev + 限流桶)
                            │              │
  推送进程 ────────────────►│◄─────────────┘
   Reader.get/1: rev = atomics.get; 命中 pdict 缓存则直接返回; 否则读一次 ETS
```

### 3.1 存储

| 数据 | 位置 | 理由 |
|------|------|------|
| 机构配置快照 | ETS (`protected`, read/write_concurrency) | 单行替换，不触发任何全局动作 |
| 版本号 rev + 限流桶 | `:atomics`（每机构 2 个字） | 无锁读，~22ns |
| 机构 → slot 索引 | ETS | 每连接一次读，注册一次写 |
| 全局限流桶 | `:persistent_term`（`{ref, 1}`） | 单字，启动写一次 |
| 持久化脏标记 | `:persistent_term`（布尔） | 单字，tick 写 |

### 3.2 读热路径 —— 为什么不会回退

朴素迁移（"直接读 ETS"）**确实会回退**：裸 `:ets.lookup` 约 90–150 ns，而
`:persistent_term.get` 约 37 ns。所以热路径不每 tick 读 ETS：

```elixir
rev = :atomics.get(ref, base)            # ~22ns
case Process.get(@cache_key) do
  {^id, ^rev, snapshot} -> snapshot      # ~15ns
  _ -> Store.get(id)                     # ~90ns，每 rev 变化每进程一次
end
```

稳态开销是**一次 atomics 读 + 一次 process dictionary 命中**，实测 12–15 ns，比
`:persistent_term.get` 还快，且只有 rev 变化时才付 ETS 的拷贝成本。

缓存放在进程里而不是 `:persistent_term` 里，正是第 1 节的核心：进程持有一份普通堆拷贝，ETS 里
换行对它毫无影响。

### 3.3 写入口的合并与节流

| 层 | 机制 | 作用 |
|----|------|------|
| 1 | 请求体体积上限 | 单次 patch 不能无限长 |
| 2 | 调用进程内校验（`Schema`） | 非法 patch 不会变成 mailbox 消息 |
| 3 | `Idempotency-Key` | **重试**不重复计费；**循环**用新 key，交给第 4 层 |
| 4 | per-institution token bucket + 全节点桶 | 超限返回 `429` + `Retry-After` |
| 5 | 合并窗口（50ms） | 一窗口内 N 次编辑 → **1 次** ETS 写 + 1 次 rev 自增 |

第 4 层的限流在**调用方进程**里做，不是排到 Store 里再做——一个"会拒绝的 Store"仍然是 mailbox
被刷爆的 Store。

限流桶整个塞进**一个** `:atomics` 字（40 位毫令牌 + 23 位时间戳），所以补充和扣减是一次 CAS。
分成两个原子字会需要 `:atomics` 不提供的双字原子更新，这正是并发下限流器常被放水几倍的原因。

Redis 之类的分布式限流没有引入：单节点 GenServer 已经是写入口，多节点时每节点各有桶、再除以节点数
即可，或者把 Store 换成按 institution 分区的进程组——这是规模问题，不是本事故的根因。

### 3.4 幂等与 no-op

- 写入幂等键：重试返回首次结果。
- **值没变就不提交**：`payload_equal?` 比较可编辑字段，相同则**不自增 rev**。所以一个脚本反复写入
  同样的值，代价是 0 次 insert、0 次 rev 变化、0 次缓存失效。

### 3.5 持久化与崩溃语义

- 不在请求路径上：`mark_dirty` 只置一个标志，`Persistence` 每 5 秒写一次，一次 fsync。
- 原子写：临时文件 + rename。
- `:safe` 解码：拒绝从文件里构造新 atom。
- 版本标签：格式变更会报错而不是静默误读。

**两个在自查中发现的真实缺陷（已修，见 `durability_test`）：**

1. ETS 表随创建它的进程死亡。原实现由 `Store` 建表，Store 一崩所有机构的配置就没了，
   而 5 秒一次的持久化文件是落后的。现在由 `TableOwner` 独占持有表，Store 崩溃重启后**接管**
   同一张表，配置不丢。
2. `GenServer` 默认不 trap exit，`terminate/2` 在 supervisor 关闭时**根本不会执行**，于是
   干净停机也不会写盘。`init/1` 里 `Process.flag(:trap_exit, true)` 后，停机会先把合并缓冲区
   落盘，再同步写一次快照。

3. 崩溃恢复时，**以 ETS 里活下来的行为准，磁盘只补空缺**。表由 TableOwner 持有后可能比 5 秒
   一次的持久化文件更新；如果启动时用文件覆盖表，就会把进程崩溃前刚提交的更新回滚成旧值。
   `adopt_surviving_rows/1` 先接管表中存活的行，`load_missing_from_disk/1` 只补表里没有的机构。

`kill -9` 级别的崩溃仍会丢弃当前合并窗口内（≤50 ms）未提交的 patch——这是合并窗口的固有代价，
与"接受即持久"是互斥的。要零丢失就得把窗口设成 0，也就回到了每次编辑一次写。

---

## 4. 测试覆盖

```
mix test                          # 87 passed
mix test --include performance    # + 读延迟预算 + 写风暴对比
```

| 文件 | 断言的是 |
|------|----------|
| `store_test` | 合并（100 次编辑 → 1 次提交）、no-op 不自增、revision 单调、限流（滥用者被挡）、深度合并 |
| `copy_semantics_test` | **持有 persistent_term 旧值的进程堆会增长；ETS 缓存持有者不增长** |
| `latency_budget_test` | 缓存读不慢于 2× persistent_term，且快于裸 ETS；新路径在风暴下 p99 不膨胀，legacy 会膨胀 |
| `audit_test` | 扫描源码，所有 persistent_term 写点都已分类 |
| `rate_limiter_test` | burst/refill/上限/并发不超发/**负单调时钟**（本 VM 上单调时间为负，曾导致补充变扣减） |
| `edge_case_test` | 分片翻页、并发写、注销后读者不崩、注册上限 |
| `config_controller_test` | 429 + Retry-After、幂等重放、未知键 422、PUT 语义 |
| `quote_channel_test` | join 绑定 reader、配置变更下一 tick 生效且**无任何消息** |
| `persistence_test` | 往返、原子写、版本标签、损坏文件 |
| `durability_test` | 表由 TableOwner 持有、Store 硬崩后配置仍在、干净停机刷盘、重启恢复 |

---

## 5. 事故复现

`QuotePush.Config.Legacy` 保留了旧实现（并附注释说明它错在哪），因为删掉它就没法回归测试。
`mix quote_push.bench` 用同一份负载跑两遍，每遍一个**独立 VM**——legacy 的全局 GC 会留下积压，
跑在同一个 VM 里会把新路径也测成慢的，那是伪造的结果而非事实。

```bash
mix quote_push.bench                       # 默认 1000 进程 / 200 次写
mix quote_push.bench --workers 4000 --writes 300
mix quote_push.bench --quick               # 只跑读延迟和复制效应
```

---

## 6. 已知边界

- **单节点写入口**。跨节点需要把 Store 变成按机构分区的进程组，或把合并窗口下沉到每个节点。
- **读到的配置最多滞后一个 tick**（≤ `push_interval_ms`）。这是有意的：变更不发消息，就不会漏消息。
- **slot 不复用**。注销机构不回收 atomics 字，读者在途也不会读到非法值；4096 机构一个分片，够用很久。
- **`Registry` 的 ETS 是 `protected`**，写只经 Store；读（join）直接走表，不经进程。
