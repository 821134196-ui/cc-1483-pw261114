# 对象服务 · 清点器 · 可撤回删除队列

一个只用 Python 标准库和 SQLite 的本地对象服务。它把三件事拆开：

- **索引**（SQLite）：对象的版本、上传会话、块的归属、删除指令。索引是
  唯一的事实来源，磁盘只是它的副本。
- **清点**（`scan`）：老老实实报告每个节点返回了什么、哪些批次没有回来。
- **回收**（`reclaim`）：只根据"能证明的东西"决定每个块去留，并为每个块
  留下一条可重演的理由。

## 快速开始

```bash
python3 -m objstore init --db /tmp/demo.db --partitions 6 --chunk-size 16
python3 -m objstore put --db /tmp/demo.db --key alpha --size 64
python3 -m objstore put --db /tmp/demo.db --key alpha --size 64
python3 -m objstore delete --db /tmp/demo.db --key alpha --grace PT0S
python3 -m objstore scan --db /tmp/demo.db --batch-size 2
python3 -m objstore reclaim --db /tmp/demo.db --mode full --inventory-run 1
python3 -m objstore explain --db /tmp/demo.db --key alpha
```

完整可重演场景：

```bash
python3 -m tests.replay          # 生成一份带解释的输出
python3 -m unittest tests.test_objstore -v   # 15 条回归测试
```

所有命令都打印 JSON；预期内的拒绝（宽限期未到、缺少完整清点、恢复一个
已被回收的版本）也是 JSON，带 `"ok": false` 和机器可读的 `error`。

## 两个策略的取舍

| | `--mode full` | `--mode partition` |
|---|---|---|
| 信任的清点 | 所有分区都 `complete` 的那一次 | 候选块所在分区 `complete` 的那一次 |
| 某个节点失联时 | 整个回收停摆 | 健康分区照常释放，失联节点的垃圾等待 |
| 主要风险 | 慢；清点永远不完整时永远不释放 | 必须证明"扫描发生在块创建之后"（`created_seq <= index_seq`） |
| 适用 | 定期批量 GC、审计 | 稳态在线回收 |

两者都遵守同一条底线：**批次不完整的分区不能证明"不存在"**。块不在
`partial` 分区的批次里，只说明它没被看见，不说明它已经没了。

## 删除指令的生命周期

```
pending ──(worker 在宽限期后 claim)──> claimed ──(逐块判定并提交)──> reclaimed
   │                                     │
   │                                     ├─ 有块未决 ──> partial ──> 下轮再试
   │                                     └─ 全部保留 ──> pending（可稍后重试）
   └─(restore)────────────────────────> revoked
        (pending/claimed/partial 都可撤回)
```

- 指令**落盘**后才开始 claim；claim 本身也是一个已提交的事务。
- worker 在 claim 之后被 SIGKILL，磁盘上留下 `claimed`，块没有被碰过：
  `restore` 依然接受，旧对象恢复。**指令是持久的，执行不是**；只有执行
  才不可逆。
- claim 后先做判定，最后**一个事务**写入 decisions、更新块状态、更新
  版本/指令状态。中途崩溃 = 没有任何决定生效。
- 提交前会在写锁下重读版本状态：如果 `restore` 抢先，所有判定作废。
- 一旦 `partial`（已释放部分块），`restore` 被拒绝——恢复会得到一个
  残缺对象。

## 每个块为什么留下或被回收

`audit` 是汇总，`explain --key` 是逐块账本（含历史）。原因清单：

| reason | 含义 |
|---|---|
| `referenced` | 活跃版本、最新被取代版本（回滚目标）、**仍可撤回**的软删版本、或 `uploading` 会话仍拥有它 |
| `node_unreachable` | 所属节点整轮没有回应；该节点的垃圾等待 |
| `batch_partial` | 节点只答了一部分批次；没看见的块可能在缺失的尾部 |
| `partition_not_scanned` | 选定清点里没有这个分区 |
| `scan_predates_block` | 块在清点开始之后才创建，清点不可能看见它 |
| `orphan_present_on_node` | 完整清点看见了块，但没有活着的拥有者：副本是垃圾，释放 |
| `absent_from_complete_scan` | 完整清点没看见块且无主：物理副本已不存在，索引行过期 |
| `already_reclaimed` | 更早的 worker 已释放 |
| `missing_index_entry` | 清单指向一个没有索引行的块；不猜 |
| `grace_not_elapsed` | 宽限期内删除可撤回，尚未 claim |

归属规则写在 `worker._owners`，是索引而不是磁盘：
活跃版本 / 最新的 superseded 版本 / 仍可撤回的软删版本 / 正在上传的会话。

## 代码结构

| 文件 | 职责 |
|---|---|
| `objstore/db.py` | 表结构、`BEGIN IMMEDIATE` 写事务、变更序列 `mutation_seq` |
| `objstore/core.py` | 版本、上传会话、软删、恢复、读取 |
| `objstore/inventory.py` | 分批清点、每分区/每批次的落盘证据 |
| `objstore/worker.py` | claim、两套策略、逐块判定、孤儿清扫 |
| `objstore/audit.py` | 汇总与逐块账本 |
| `objstore/cli.py` | JSON 命令面 |

重演的确定性来源：`--now`（把 worker 的"当前时间"钉住，用于宽限期）、
`--inventory-run`（指定用哪次清点）、`--unreachable/--partial/--omit-blocks`
（模拟节点失联、批次截断、静默丢盘）、`--crash-after-claim`（在 claim
之后 SIGKILL）。
