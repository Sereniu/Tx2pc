# 简化分布式事务系统（题目九）—— 2PC 最小 MVP

纯 Python 标准库实现（无第三方依赖），1 协调者 + 2 参与者 + 客户端脚本，
XML-RPC 通信，WAL 持久化，故障注入与重启恢复，一键自动化测试。

参考实现为 `2pc/`（MIT 6.824 学生作业，Go + Paxos）。本 MVP **只移植其中 2PC 与
故障注入部分**：Paxos 复制、shardmaster、行锁均未包含（对应加分项，后续再做）。
机制对照见文末"与参考实现的对应关系"。

## 目录结构

```
common.py        公共库: WAL / 故障注入 / 日志 / 幂等重试 RPC / 原子写盘 / 预执行语义 / DSL 解析
lockmgr.py       参与者侧的进程级 per-key 锁表 (S 可多持有者, 等待边带版本, 可被取消)
probe.py         CMH 边缘追逐探针式分布式死锁检测 (suspect/propagation/cycle/双检/成本选受害者)
waitfor.py       集中式等待图 + 环检测 (对照基线, --deadlock-detect central)
coordinator.py   协调者进程 (端口 19000): 2PC 主流程 / 恢复续跑 / 集中式检测装配
participant.py   参与者进程 (端口 19001 / 19002): 加锁->预执行->WAL->投票 / 提交-回滚 / 脏页刷盘
main.py          客户端脚本 (提交事务, 同 tx_id 安全重试)
naive.py         对照组: 无提交协议的本地多次写 (加分项 6 对照实验, 一次性进程)
tests/run_tests.py  一键自动化测试 + 故障注入 (T1–T20, 21 个场景)
docs/test_cases.md  测试用例规格 (分组/注入点/断言/事件时间线)
docs/cmh_design.md  CMH 死锁检测设计、决策记录与实现说明
scripts/         一键启动 / 停止脚本
testrun/         测试运行产物 (每个场景的 WAL、db、日志、等待图)
```

模块划分原则：**协议(2PC 状态机) / 并发控制(锁表) / 死锁检测(探针、图论) / 存储(WAL+刷盘) 四者解耦**，
`lockmgr.py`、`probe.py`、`waitfor.py` 都不 import 协议代码，可单独测试与替换。

## 一键启动 / 提交 / 停止

```powershell
powershell -ExecutionPolicy Bypass -File scripts/start_all.ps1     # 起 3 个进程, 数据在 data/
python main.py --tx 1 --ops "p1:A-50;p2:B+50"
python main.py --tx 1 --ops "p1:A-50;p2:B+50"   # 同 tx_id 再交 => 幂等返回缓存结果
powershell -ExecutionPolicy Bypass -File scripts/stop_all.ps1
```

数据模型：每个参与者持有一组整数键（初始 `p1: A=100`、`p2: B=100`）；
操作类型 `ADD`(delta 可为负) / `PUT` / `GET`；`ops` 里用 `node` 指明子操作归属哪个参与者
（转账 = p1 扣款 + p2 加款）。**ADD 后为负 => 该参与者投 No**。

## 一键测试

```powershell
python tests/run_tests.py          # 全跑; 也可 python tests/run_tests.py T1 T4b
```

| 场景 | 注入点 | 预期 |
|---|---|---|
| T1 全Yes正常提交 | 无 | 全部 COMMITTED，db 更新 |
| T2 至少一方No全回滚 | 无（透支预执行失败） | 全部 ABORTED，db 不变 |
| T3 同tx_id重复提交 | 无 | 返回缓存结果，只扣一次 |
| T4 写PREPARED日志后回投票前崩 | `after_prepare_log` | 重启后返回缓存投票，最终一致 |
| T5 PREPARED后被外部kill（先重启参与者） | OS kill + 协调者冻在 `before_decision_log` | 最终一致 |
| T6 反序重启（先协调者后参与者） | 同 T5 | 终态同正序（顺序无关） |
| T7 写COMMITTED日志后改内存前崩 | `after_commit_log` | 恢复 Redo 补齐 |
| T8 ACK后脏页刷盘前崩 | `--flush-interval 30` + kill | 磁盘滞后、恢复 redo 补齐内存与磁盘 |
| T9 收齐投票后写决定前崩 | `before_decision_log` | 重启按 WAL 续跑 |
| T10 写决定后广播前崩 | `after_decision_log` | 重启按 WAL 重发 |
| T11 广播一半崩（p1已通知p2未） | `after_first_commit_rpc` | 补发 + p1 幂等拦截（加分项 7） |
| T12 阻塞复现（协调者不复活） | 崩后不重启 | 参与者停 PREPARED 无限等待 + `[提示]` 日志 |
| T13 naive 直写中间崩（对照组） | naive.py `--failpoint after_first_apply` | 部分更新（总量 150≠200）且重启后不可恢复 |
| T14 2PC 同类崩溃（实验组） | `before_decision_log` | 总量守恒 200，恢复一致 |
| T15 成本对照 | 无 | 延迟/WAL/刷盘/RPC 轮数对照表（testrun/t15/cost.md） |
| T16 不相交事务并发 | `--lock-delay 0.8` | 两笔真交叠（<1.3s）且都提交 |
| T17 同 key 冲突(nowait) | 默认 nowait | 一笔投 No、换新 tx_id 重试后无丢失更新 A=20 |
| T18 同 key 冲突(blocking) | `--lock-mode blocking` | 后到者等待，串行化后两笔都提交 |
| T19a 交叉等待死锁(检测off) | `--deadlock-detect off` | 双方挂起，等待图成环 192→191→192 |
| T19b 交叉等待死锁(CMH探针) | 参与者 `--probe-detect on` | 发起/转发探针→环路确认→双检→成本选受害者→ABORT，另一笔完成 |
| T20 幽灵双检+成本函数(单元) | 无进程 | 边消失/换代→判幽灵不杀；成本函数选写入少者、并列选最年轻 |

**死锁检测两种模式**：默认 `probe`（CMH 探针，参与者协作）；`--deadlock-detect central`
保留集中式轮询作为对照基线（tag `v1-central-deadlock`）。设计细节见
[docs/cmh_design.md](docs/cmh_design.md)。

每个场景结束都做**原子性不变量检查**：同一 tx 不允许一边 COMMITTED 一边 ABORTED。
过程日志在 `testrun/<场景>/<节点>/<节点>.log`，可直接摘进报告。

## 故障注入用法（手动复现）

任何进程启动时加 `--failpoint NAME`，运行到该点立即 `os._exit(9)` 真崩溃：

| 注入点 | 进程 | 对应参考报告 case |
|---|---|---|
| `before_prepare_log` / `after_prepare_log` | 参与者 | Server Case 1 / Case 2 |
| `before_commit_log` / `after_commit_log` | 参与者 | Server Case 4 / Case 4 之后 |
| `before_decision_log` / `after_decision_log` | 协调者 | Client Case 1 类比 / 写盘后崩 |
| `after_first_commit_rpc` | 协调者 | 广播中第一个参与者 ACK 后（加分项 7 / T11） |
| `after_first_apply` | naive 写手 | 两次顺序直写之间（加分项 6 / T13） |

对照组手动复现：
```powershell
python naive.py --ops "p1:A-50;p2:B+50" --failpoint after_first_apply   # 写到一半崩
```

## 核心机制（报告"关键代码解释"素材）

**日志格式**：`[角色名] 动作 (tx-xxx)`，如 `[Coordinator] 收到客户端提交事务: p1:A-50;p2:B+50 (tx-001)`、
`[Participant-1] 写入 WAL 日志: PREPARED (tx-001)`；崩溃行前缀 `[故障注入]`，
阻塞提醒前缀 `[提示]`；单行只携带新信息、不重复。可直接摘进报告。

**写盘顺序（日志先行，顺序不能反）**
- 参与者 prepare：预执行（只算不写）→ `WAL.append(PREPARED/VOTED_NO)` + fsync → 回投票
  （[participant.py](participant.py) `prepare()`）
- 协调者：收齐投票 → `WAL.append(DECIDED)` + fsync → 广播 commit/abort
  （[coordinator.py](coordinator.py) `_run_from_prepare()`）
- 参与者 commit：`WAL.append(COMMITTED/ABORTED)` + fsync（**提交点**）→ 后像同步应用
  到内存页并标 dirty → 回 ACK → 后台 page cleaner 线程（`--flush-interval`，默认 0.5s）
  异步把 db.json 刷盘（写临时文件 + `os.replace` 原子替换）。日志是唯一事实源，
  数据文件只是可滞后的物化视图（对应 InnoDB page cleaner / PG background writer）

**幂等**：所有 handler 入口先查 `self.phase[tx]`，已处理直接返回缓存结果
（参考实现 `detectDup` 的等价物）；协调者 `submit` 对已完结 tx 返回缓存结果。

**并发控制（加分项 3/5）**：参与者进程级 per-key 锁表（ADD/PUT 排他、GET 共享），
`prepare` **先加锁后读**、`commit/abort` 落盘后释放（strict 2PL）；加锁全有或全无，
失败即回滚已拿的锁。冲突策略 `--lock-mode nowait`(默认，立即投 No)/`blocking`(等待)。

**死锁检测（加分项 4）**：协调者 `--deadlock-detect on` 后每 0.3s 汇总各参与者
`get_locks()/get_waits()` 构建全局等待图，输出 mermaid 并 `find_cycle` 找环；成环则选
环上最大 tx id 为受害者，`cancel_tx` 让它的 prepare 返回 No —— **复用 vote-No 路径中止，
不新增协议消息**。加锁顺序严格按 ops 给出（不排序），故"相反顺序 + blocking"可复现死锁。

**恢复**：启动时重放 WAL（末尾半条撕裂记录丢弃）。
- 协调者：只有 `PREPARING` → 重发 prepare；有 `DECIDED` 无 `DONE` → 按日志决定重发广播。
- 参与者：`COMMITTED` 但 db 未落盘 → 重放 writes（存的是绝对值，重放幂等）；
  `PREPARED` 无决定 → 保持 prepared 干等协调者（**2PC 阻塞场景**，打日志）。

**阻塞发生条件**（作业要求复现）：协调者故障 + 参与者处于 PREPARED → 参与者无限等待，
见 T5 与 `testrun/t5/p1/p1.log` 中"阻塞等待协调者重发决定"。

## 与参考实现（2pc/，Go）的对应关系

| 本 MVP | 参考实现 |
|---|---|
| `coordinator.py _run_from_prepare` | `shardkv/client.go runCurTxn`（参考里协调者在客户端内，本题要求独立进程） |
| `participant.py prepare/commit` | `shardkv/server.go Prepare_handler/Commit_handler + getPrepOp/doCommit` |
| `common.py Failpoint` | `server.go` 的 `failpoint` 参数 + `kill()`；`client.go` 的 BeforeDiskWrite 等 |
| `common.py WAL` | 参考里参与者状态靠持久 Paxos 日志；本题要求自写 WAL，故改用客户端 `MakePersistent` 模式 |
| `tests/run_tests.py` | 参考报告 §1.2.2 的 failpoint case 列表 + `Reboot()` |
| 未实现：Paxos 复制 / shardmaster / 行锁 | `src/paxos`、`src/shardmaster`、per-row locking（加分项 2/3） |

## 环境

Python 3.8+，仅标准库。Windows / Linux 均可（脚本为 PowerShell，Linux 可照 README 命令手启）。
