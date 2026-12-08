# 简化分布式事务系统（题目九）—— 2PC 最小 MVP

纯 Python 标准库实现（无第三方依赖），1 协调者 + 2 参与者 + 客户端脚本，
XML-RPC 通信，WAL 持久化，故障注入与重启恢复，一键自动化测试。

参考实现为 `2pc/`（MIT 6.824 学生作业，Go + Paxos）。本 MVP **只移植其中 2PC 与
故障注入部分**：Paxos 复制、shardmaster、行锁均未包含（对应加分项，后续再做）。
机制对照见文末"与参考实现的对应关系"。

## 目录结构

```
common.py        公共库: WAL / 故障注入 / 幂等重试 RPC / 原子写盘 / 预执行语义
coordinator.py   协调者进程 (端口 9000)
participant.py   参与者进程 (端口 9001 / 9002)
mian.py          客户端脚本 (提交事务, 同 tx_id 安全重试)
tests/run_tests.py  一键自动化测试 + 故障注入 (T1–T6, 8 个场景)
scripts/         一键启动 / 停止脚本
testrun/         测试运行产物 (每个场景的 WAL、db、日志)
```

## 一键启动 / 提交 / 停止

```powershell
powershell -ExecutionPolicy Bypass -File scripts/start_all.ps1     # 起 3 个进程, 数据在 data/
python mian.py --tx 1 --ops '[{"node":"p1","type":"ADD","key":"A","delta":-50},{"node":"p2","type":"ADD","key":"B","delta":50}]'
python mian.py --tx 1 --ops '[...同上...]'                          # 同 tx_id 再交 => 幂等返回缓存结果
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
| T1 全 Yes | 无 | 全部 COMMITTED，db 更新 |
| T2 有 No | p1 透支 | 全部 ABORTED，db 不变 |
| T3a 参与者崩 | `after_prepare_log`（写 prepare 日志后、回投票前） | 重启后恢复 PREPARED 并返回缓存投票，最终一致 |
| T3b 参与者被 kill | 协调者冻在 `before_decision_log` 时外部 kill 已投票的 p2 | 先重启 p2（停在 PREPARED）再重启协调者，最终一致 |
| T4a 协调者崩 | `before_decision_log`（收齐投票、写决定前） | 重启后重发 prepare → 决定 → 广播 |
| T4b 协调者崩 | `after_decision_log`（写决定后、广播前） | 重启后按 WAL 里的决定重发 commit/abort |
| T5 阻塞复现 | T4b 崩后**不**重启协调者，且重启参与者 | 参与者恢复后停在 PREPARED 无限等待（日志留证） |
| T6 重复提交 | 同 tx_id 提交两次 | 只执行一次，不重复扣款 |

每个场景结束都做**原子性不变量检查**：同一 tx 不允许一边 COMMITTED 一边 ABORTED。
过程日志在 `testrun/<场景>/<节点>/<节点>.log`，可直接摘进报告。

## 故障注入用法（手动复现）

任何进程启动时加 `--failpoint NAME`，运行到该点立即 `os._exit(9)` 真崩溃：

| 注入点 | 进程 | 对应参考报告 case |
|---|---|---|
| `before_prepare_log` / `after_prepare_log` | 参与者 | Server Case 1 / Case 2 |
| `before_commit_log` / `after_commit_log` | 参与者 | Server Case 4 / Case 4 之后 |
| `before_decision_log` / `after_decision_log` | 协调者 | Client Case 1 类比 / 写盘后崩 |

## 核心机制（报告"关键代码解释"素材）

**写盘顺序（日志先行，顺序不能反）**
- 参与者 prepare：预执行（只算不写）→ `WAL.append(PREPARED/VOTED_NO)` + fsync → 回投票
  （[participant.py](participant.py) `prepare()`）
- 协调者：收齐投票 → `WAL.append(DECIDED)` + fsync → 广播 commit/abort
  （[coordinator.py](coordinator.py) `_run_from_prepare()`）
- 参与者 commit：`WAL.append(COMMITTED/ABORTED)` + fsync → 才把预执行的新值落 `db.json`
  （写临时文件 + `os.replace` 原子替换）

**幂等**：所有 handler 入口先查 `self.phase[tx]`，已处理直接返回缓存结果
（参考实现 `detectDup` 的等价物）；协调者 `submit` 对已完结 tx 返回缓存结果。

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
