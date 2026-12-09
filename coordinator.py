# -*- coding: utf-8 -*-
"""
coordinator.py —— 事务协调者进程（2PC 的 coordinator 端）

流程（参考实现 client.go runCurTxn 的等价物，但搬进独立进程）：
    submit(tx, ops)
      -> WAL 写 PREPARING(带 ops, 供恢复时重发 prepare)
      -> 按 ops 中节点首次出现的顺序，向各参与者发 prepare 收投票
         (顺序=应用给定的加锁顺序; 交换顺序即可构造 T19 的交叉等待死锁)
      -> 汇总: 全 Yes => commit, 任一 No => abort （有锁冲突时即走到这里）
      -> WAL 写 DECIDED          <-- 作业要求"发决定前协调者写一次磁盘"
      -> 向每个参与者广播 commit/abort (失败无限重试, commit 幂等)
      -> WAL 写 DONE, 缓存结果

死锁检测（加分项 4，--deadlock-detect on）：
    后台线程每 0.3s 汇总各参与者 get_locks()/get_waits() 构建全局等待图，
    输出 mermaid 图并找环；一旦成环，选环上最大 tx id 为受害者，调 cancel_tx
    让其 prepare 返回 No —— 复现成的 vote-No 路径完成中止，无需新增协议消息。

幂等（作业第 8 条）：submit 入口查 self.result，同 tx_id 重复提交直接返回缓存结果。

恢复（作业第 7 条）：启动时重放 WAL，对未完结的 tx 起后台线程续跑：
    只有 PREPARING        -> 重发 prepare(参与者返回缓存投票) 后继续走完
    PREPARING+DECIDED     -> 按日志里的决定重发 commit/abort

用法:
    python coordinator.py --port 19000 --datadir data/coord \
        --participants p1:19001,p2:19002 [--failpoint X] [--deadlock-detect on]
"""
import argparse
import os
import socket
import socketserver
import sys
import threading
import time
from xmlrpc.server import SimpleXMLRPCServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (WAL, Failpoint, fmt_tx, make_proxy, ops_brief,  # noqa: E402
                    rpc_call, setup_logger)
from waitfor import DeadlockDetector  # noqa: E402

RETRY_DEADLINE = 60.0  # 单个 RPC 的重试截止时间(秒)：覆盖测试里"重启进程"的窗口


class Coordinator:
    def __init__(self, port, datadir, participants, failpoint,
                 deadlock_detect=False, detect_interval=0.3):
        self.port = port
        self.datadir = datadir
        self.participants = participants  # [(name, port), ...]
        os.makedirs(datadir, exist_ok=True)
        self.log = setup_logger("coord", os.path.join(datadir, "coord.log"))
        self.tag = "[Coordinator] "
        self.wal = WAL(os.path.join(datadir, "coord.wal"))
        self.fail = Failpoint(failpoint, self.log, "Coordinator")
        self.mu = threading.Lock()
        self.ops_of = {}    # tx -> ops
        self.decision = {}  # tx -> bool
        self.result = {}    # tx -> 返回给客户端的结果
        self.deadlock_detect = deadlock_detect
        self.detect_interval = detect_interval
        self.detector = None
        self._recover()
        if deadlock_detect:
            self.detector = DeadlockDetector(self.participants, self.log,
                                             self.tag, self.datadir,
                                             detect_interval)
            self.detector.start()
            self.log.info("%s死锁检测已开启, 周期 %.1fs", self.tag,
                          detect_interval)

    # -------------------------------------------------- 恢复
    def _recover(self):
        unfinished = {}
        for rec in self.wal.replay():
            tx, st = rec["tx"], rec["state"]
            if st == "PREPARING":
                self.ops_of[tx] = rec["ops"]
                unfinished[tx] = "PREPARING"
            elif st == "DECIDED":
                self.decision[tx] = rec["decision"]
                unfinished[tx] = "DECIDED"
            elif st == "DONE":
                self.result[tx] = rec.get("result", {"ok": True})
                unfinished.pop(tx, None)
        for tx, st in unfinished.items():
            self.log.info("%s恢复: 事务停在 %s, 后台续跑 (%s)",
                          self.tag, st, fmt_tx(tx))
            threading.Thread(target=self._finish, args=(tx, st),
                             daemon=True).start()

    def _finish(self, tx, st):
        if st == "PREPARING":
            self._run_from_prepare(tx)
        else:
            self._broadcast(tx, self.decision[tx])

    # -------------------------------------------------- RPC handlers
    def ping(self):
        return "pong"

    def get_state(self):
        with self.mu:
            # xmlrpc 的 struct 键必须是字符串, 故 tx 统一转 str
            return {"decision": {str(k): v for k, v in self.decision.items()},
                    "result": {str(k): v for k, v in self.result.items()},
                    "pending": [str(t) for t in self.ops_of
                                if t not in self.result]}

    def get_waitfor(self):
        """给测试/报告用: 输出当前等待图(mermaid 文本)与是否成环。"""
        det = self.detector or DeadlockDetector(self.participants, self.log,
                                                self.tag, self.datadir)
        mermaid, cycle = det.snapshot()
        return {"mermaid": mermaid, "cycle": cycle}

    def submit(self, tx, ops):
        """客户端入口。同 tx_id 重复提交 => 返回缓存结果, 绝不重复执行。"""
        with self.mu:
            if tx in self.result:
                self.log.info("%s重复提交, 返回缓存结果: %s (%s)", self.tag,
                              "COMMIT" if self.result[tx].get("decision")
                              else "ABORT", fmt_tx(tx))
                return self.result[tx]
            if tx in self.ops_of:
                self.log.info("%s事务正在恢复/执行中, 请稍后重试 (%s)",
                              self.tag, fmt_tx(tx))
                return {"ok": False, "err": "in progress"}
            self.ops_of[tx] = ops
            self.wal.append({"tx": tx, "state": "PREPARING", "ops": ops})
        self.log.info("%s收到客户端提交事务: %s (%s)",
                      self.tag, ops_brief(ops), fmt_tx(tx))
        self._run_from_prepare(tx)
        with self.mu:
            return self.result.get(tx, {"ok": False, "err": "failed"})

    # -------------------------------------------------- 2PC 主流程
    def _prepare_order(self, ops):
        """按 ops 中节点首次出现的顺序发 prepare —— 即应用指定的加锁顺序。
        只联系真正被本事务触碰的参与者(不向无子操作的参与者发空 prepare)。
        两个事务用相反顺序访问同一组 key 时，即形成交叉等待。"""
        names = [n for n, _ in self.participants]
        order = []
        for op in ops:
            n = op.get("node")
            if n in names and n not in order:
                order.append(n)
        return order

    def _run_from_prepare(self, tx):
        ops = self.ops_of[tx]
        order = self._prepare_order(ops)
        port_of = dict(self.participants)
        self.log.info("%s阶段一: 按 %s 顺序发 Prepare (%s)",
                      self.tag, order, fmt_tx(tx))
        votes = {}
        names = [n for n, _ in self.participants]
        dropped = [op for op in ops if op.get("node") not in names]
        if dropped:
            self.log.warning("%s忽略无归属节点的操作: %s (%s)",
                             self.tag, ops_brief(dropped), fmt_tx(tx))
        for name in order:
            # 路由: 每个参与者只收 node==自己 的子操作
            sub = [op for op in ops if op.get("node") == name]
            r = rpc_call(make_proxy("127.0.0.1", port_of[name]), "prepare",
                         (tx, sub), time.time() + RETRY_DEADLINE, self.log,
                         ctx="%s%s->%s " % (self.tag, fmt_tx(tx), name))
            votes[name] = r
        decision = all(v["vote"] for v in votes.values())
        with self.mu:
            self.decision[tx] = decision
        self.log.info("%s收齐投票: %s => 决定 %s (%s)", self.tag,
                      ", ".join("%s=%s" % (n, "Yes" if v["vote"] else "No")
                                for n, v in votes.items()),
                      "COMMIT" if decision else "ABORT", fmt_tx(tx))
        self.fail.maybe("before_decision_log", tx)  # 作业场景: 发最终决定前崩(未写盘)
        self.wal.append({"tx": tx, "state": "DECIDED", "decision": decision})
        self.log.info("%s写入 WAL 日志: DECIDED=%s (%s)", self.tag,
                      "COMMIT" if decision else "ABORT", fmt_tx(tx))
        self.fail.maybe("after_decision_log", tx)   # 作业场景: 写盘后、广播前崩
        self._broadcast(tx, decision)

    def _broadcast(self, tx, decision):
        self.log.info("%s阶段二: 广播 %s (%s)", self.tag,
                      "Commit" if decision else "Abort", fmt_tx(tx))
        for i, (name, port) in enumerate(self.participants):
            rpc_call(make_proxy("127.0.0.1", port), "commit", (tx, decision),
                     time.time() + RETRY_DEADLINE, self.log,
                     ctx="%s%s->%s " % (self.tag, fmt_tx(tx), name))
            if i == 0:
                # 加分项7: 广播一半崩(第一个已通知, 其余未通知)
                self.fail.maybe("after_first_commit_rpc", tx)
        with self.mu:
            self.result[tx] = {"ok": True, "decision": decision}
            self.wal.append({"tx": tx, "state": "DONE",
                             "result": self.result[tx]})
        self.log.info("%s事务完成: %s (%s)", self.tag,
                      "COMMIT" if decision else "ABORT", fmt_tx(tx))


class ReuseXMLRPCServer(SimpleXMLRPCServer):
    allow_reuse_address = True  # 类属性: 重启进程时端口可立即复用


class ThreadedXMLRPCServer(socketserver.ThreadingMixIn, ReuseXMLRPCServer):
    """多线程 RPC: 每个 submit 一个线程, 多个客户端事务可真正交叠执行。"""
    daemon_threads = True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=19000)
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--participants", default="p1:19001,p2:19002")
    ap.add_argument("--failpoint", default="")
    ap.add_argument("--deadlock-detect", choices=["on", "off"], default="off",
                    help="死锁检测开关(仅在参与者 blocking 模式下才有意义)")
    ap.add_argument("--detect-interval", type=float, default=0.3)
    ap.add_argument("--rpc-timeout", type=float, default=30.0,
                    help="socket 超时秒; 须大于参与者等锁超时, 否则会误判断线")
    ap.add_argument("--single-thread", action="store_true",
                    help="退回单线程 RPC(对照用, 默认多线程)")
    a = ap.parse_args()
    socket.setdefaulttimeout(a.rpc_timeout)

    parts = []
    for item in a.participants.split(","):
        n, p = item.split(":")
        parts.append((n, int(p)))
    c = Coordinator(a.port, a.datadir, parts, a.failpoint,
                    a.deadlock_detect == "on", a.detect_interval)
    cls = ReuseXMLRPCServer if a.single_thread else ThreadedXMLRPCServer
    srv = cls(("127.0.0.1", a.port), logRequests=False)
    for name in ("ping", "submit", "get_state", "get_waitfor"):
        srv.register_function(getattr(c, name), name)
    c.log.info("%s启动完成, 监听 127.0.0.1:%d, 参与者=%s%s", c.tag, a.port,
               [n for n, _ in parts],
               (", 故障注入点=" + a.failpoint) if a.failpoint else "")
    srv.serve_forever()


if __name__ == "__main__":
    main()