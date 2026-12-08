# -*- coding: utf-8 -*-
"""
coordinator.py —— 事务协调者进程（2PC 的 coordinator 端）

流程（参考实现 client.go runCurTxn 的等价物，但搬进独立进程）：
    submit(tx, ops)
      -> WAL 写 PREPARING(带 ops, 供恢复时重发 prepare)
      -> 向每个参与者发 prepare, 收投票 (失败无限重试, prepare 幂等)
      -> 汇总: 全 Yes => commit, 任一 No => abort
      -> WAL 写 DECIDED          <-- 作业要求"发决定前协调者写一次磁盘"
      -> 向每个参与者广播 commit/abort (失败无限重试, commit 幂等)
      -> WAL 写 DONE, 缓存结果

幂等（作业第 8 条）：submit 入口查 self.result，同 tx_id 重复提交直接返回缓存结果。

恢复（作业第 7 条）：启动时重放 WAL，对未完结的 tx 起后台线程续跑：
    只有 PREPARING        -> 重发 prepare(参与者返回缓存投票) 后继续走完
    PREPARING+DECIDED     -> 按日志里的决定重发 commit/abort
这正是参考报告里"coordinator 重启后按日志重发"的行为。

用法:
    python coordinator.py --port 9000 --datadir data/coord \
        --participants p1:9001,p2:9002 [--failpoint X]
"""
import argparse
import os
import socket
import sys
import threading
import time
from xmlrpc.server import SimpleXMLRPCServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import WAL, Failpoint, make_proxy, rpc_call, setup_logger  # noqa: E402

RETRY_DEADLINE = 60.0  # 单个 RPC 的重试截止时间(秒)：覆盖测试里"重启进程"的窗口


class Coordinator:
    def __init__(self, port, datadir, participants, failpoint):
        self.port = port
        self.datadir = datadir
        self.participants = participants  # [(name, port), ...]
        os.makedirs(datadir, exist_ok=True)
        self.log = setup_logger("coord", os.path.join(datadir, "coord.log"))
        self.wal = WAL(os.path.join(datadir, "coord.wal"))
        self.fail = Failpoint(failpoint, self.log)
        self.mu = threading.Lock()
        self.ops_of = {}    # tx -> ops
        self.decision = {}  # tx -> bool
        self.result = {}    # tx -> 返回给客户端的结果
        self._recover()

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
            self.log.info("恢复: tx=%s 停在 %s, 后台续跑", tx, st)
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

    def submit(self, tx, ops):
        """客户端入口。同 tx_id 重复提交 => 返回缓存结果, 绝不重复执行。"""
        with self.mu:
            if tx in self.result:
                self.log.info("submit tx=%s 重复提交, 返回缓存结果 %s",
                              tx, self.result[tx])
                return self.result[tx]
            if tx in self.ops_of:
                self.log.info("submit tx=%s 正在恢复/执行中, 请稍后重试", tx)
                return {"ok": False, "err": "in progress"}
            self.ops_of[tx] = ops
            self.wal.append({"tx": tx, "state": "PREPARING", "ops": ops})
        self._run_from_prepare(tx)
        with self.mu:
            return self.result.get(tx, {"ok": False, "err": "failed"})

    # -------------------------------------------------- 2PC 主流程
    def _run_from_prepare(self, tx):
        ops = self.ops_of[tx]
        self.log.info("tx=%s 阶段一: 向 %s 发 prepare", tx,
                      [n for n, _ in self.participants])
        votes = {}
        names = [n for n, _ in self.participants]
        dropped = [op for op in ops if op.get("node") not in names]
        if dropped:
            self.log.warning("tx=%s 忽略无归属节点的操作 %s", tx, dropped)
        for name, port in self.participants:
            # 路由: 每个参与者只收 node==自己 的子操作(转账= p1 扣款 + p2 加款)
            sub = [op for op in ops if op.get("node") == name]
            r = rpc_call(make_proxy("127.0.0.1", port), "prepare", (tx, sub),
                         time.time() + RETRY_DEADLINE, self.log)
            votes[name] = r
        decision = all(v["vote"] for v in votes.values())
        with self.mu:
            self.decision[tx] = decision
        self.log.info("tx=%s 投票=%s => 决定=%s",
                      tx, {k: v["vote"] for k, v in votes.items()},
                      "COMMIT" if decision else "ABORT")
        self.fail.maybe("before_decision_log")   # 作业场景: 发最终决定前崩(未写盘)
        self.wal.append({"tx": tx, "state": "DECIDED", "decision": decision})
        self.log.info("tx=%s 决定已写 WAL, 阶段二广播", tx)
        self.fail.maybe("after_decision_log")    # 作业场景: 写盘后、广播前崩
        self._broadcast(tx, decision)

    def _broadcast(self, tx, decision):
        for name, port in self.participants:
            rpc_call(make_proxy("127.0.0.1", port), "commit", (tx, decision),
                     time.time() + RETRY_DEADLINE, self.log)
        with self.mu:
            self.result[tx] = {"ok": True, "decision": decision}
            self.wal.append({"tx": tx, "state": "DONE",
                             "result": self.result[tx]})
        self.log.info("tx=%s 完成, decision=%s", tx, decision)


class ReuseXMLRPCServer(SimpleXMLRPCServer):
    allow_reuse_address = True  # 类属性: 重启进程时端口可立即复用


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--participants", default="p1:9001,p2:9002")
    ap.add_argument("--failpoint", default="")
    a = ap.parse_args()
    socket.setdefaulttimeout(1.5)

    parts = []
    for item in a.participants.split(","):
        n, p = item.split(":")
        parts.append((n, int(p)))
    c = Coordinator(a.port, a.datadir, parts, a.failpoint)
    srv = ReuseXMLRPCServer(("127.0.0.1", a.port), logRequests=False)
    for name in ("ping", "submit", "get_state"):
        srv.register_function(getattr(c, name), name)
    c.log.info("协调者启动, 监听 127.0.0.1:%d, 参与者=%s, failpoint=%r",
               a.port, parts, a.failpoint)
    srv.serve_forever()


if __name__ == "__main__":
    main()
