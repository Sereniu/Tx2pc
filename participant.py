# -*- coding: utf-8 -*-
"""
participant.py —— 资源管理参与者进程（2PC 的 subordinate 端）

状态机（每个 tx 一条链，状态只向前）：
    (未知) --prepare--> PREPARED(投Yes) / VOTED_NO(投No)
    PREPARED/VOTED_NO --commit--> COMMITTED / ABORTED

写盘时机（作业第 5 条，顺序不能反）：
    prepare : 预执行 -> 先写 WAL(PREPARED/VOTED_NO) -> 再回投票
    commit  : 先写 WAL(COMMITTED/ABORTED) -> 再把预执行算好的新值落 db.json

幂等（作业第 8 条）：所有 handler 入口先查 self.phase，
    已处理过的 tx 直接返回缓存结果（参考实现 detectDup 的等价物）。

恢复（作业第 7 条）：启动时重放 WAL：
    COMMITTED 但 db 未落盘(在 after_commit_log 处崩过) -> 重放 writes(幂等)
    PREPARED 且无决定 -> 保持 prepared 干等协调者重发决定
                        （这就是作业要求复现的 2PC 阻塞场景，会打日志）

用法:
    python participant.py --id p1 --port 9001 --datadir data/p1 [--failpoint X]
"""
import argparse
import json
import os
import sys
import threading
from xmlrpc.server import SimpleXMLRPCServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (WAL, Failpoint, load_json, pre_execute,  # noqa: E402
                    save_json_atomic, setup_logger)


def parse_init(s):
    """初始数据: DSL 'A=100,B=5' (无引号, 跨 shell 安全) 或 JSON 对象。"""
    s = (s or "").strip()
    if not s:
        return {}
    if s.startswith("{"):
        return json.loads(s)
    d = {}
    for item in s.split(","):
        item = item.strip()
        if item:
            k, v = item.split("=")
            d[k] = int(v)
    return d


class Participant:
    def __init__(self, pid, port, datadir, failpoint, init=None):
        self.pid = pid
        self.port = port
        self.datadir = datadir
        os.makedirs(datadir, exist_ok=True)
        self.log = setup_logger(pid, os.path.join(datadir, pid + ".log"))
        self.wal = WAL(os.path.join(datadir, pid + ".wal"))
        self.dbpath = os.path.join(datadir, "db.json")
        self.fail = Failpoint(failpoint, self.log)
        self.mu = threading.Lock()
        self.phase = {}   # tx -> 最新状态
        self.vote = {}    # tx -> {"vote":bool, "writes":{}, "reads":{}}
        self.db = load_json(self.dbpath, None)
        if self.db is None:                      # 首次启动: 用 --init 建初始数据
            self.db = parse_init(init)
            save_json_atomic(self.dbpath, self.db)
        self._recover()

    # -------------------------------------------------- 恢复
    def _recover(self):
        for rec in self.wal.replay():
            tx, st = rec["tx"], rec["state"]
            self.phase[tx] = st
            if st in ("PREPARED", "VOTED_NO"):
                self.vote[tx] = {"vote": st == "PREPARED",
                                 "writes": rec.get("writes", {}),
                                 "reads": rec.get("reads", {})}
        # 崩溃在 after_commit_log：WAL 已 COMMITTED 但 db 没落盘 -> 重放 writes
        for tx, st in self.phase.items():
            if st == "COMMITTED":
                for k, v in self.vote.get(tx, {}).get("writes", {}).items():
                    self.db[k] = v
                save_json_atomic(self.dbpath, self.db)
                self.log.info("恢复: tx=%s 已 COMMITTED, 重放 writes 到 db=%s",
                              tx, self.db)
        for tx, st in self.phase.items():
            if st == "PREPARED":
                self.log.info("恢复: tx=%s 处于 PREPARED 且无最终决定, "
                              "阻塞等待协调者重发决定 (2PC 阻塞场景)", tx)
        self.log.info("恢复完成: phase=%s db=%s", self.phase, self.db)

    # -------------------------------------------------- RPC handlers
    def ping(self):
        return "pong"

    def prepare(self, tx, ops):
        """阶段一：预执行 + 写日志 + 投票。"""
        with self.mu:
            if tx in self.phase:
                v = self.vote[tx]
                self.log.info("prepare tx=%s 重复请求, 直接返回缓存投票 %s",
                              tx, v["vote"])
                return {"vote": v["vote"], "writes": v["writes"],
                        "reads": v["reads"]}
            self.fail.maybe("before_prepare_log")      # 参考 case: 写 prepare 记录前崩
            ok, writes, reads, reason = pre_execute(self.db, ops)
            st = "PREPARED" if ok else "VOTED_NO"
            self.wal.append({"tx": tx, "state": st, "ops": ops,
                             "writes": writes, "reads": reads})
            self.phase[tx] = st
            self.vote[tx] = {"vote": ok, "writes": writes, "reads": reads}
            self.log.info("prepare tx=%s 预执行%s (%s), WAL 写入 %s",
                          tx, "通过" if ok else "失败", reason, st)
            self.fail.maybe("after_prepare_log")       # 参考 case: 写盘后、回投票前崩
            return {"vote": ok, "writes": writes, "reads": reads}

    def commit(self, tx, decision):
        """阶段二：先写决定日志，再(若 commit)把预执行结果落库。"""
        with self.mu:
            st = self.phase.get(tx)
            if st in ("COMMITTED", "ABORTED"):
                self.log.info("commit tx=%s 重复请求, 已是 %s, 直接返回", tx, st)
                return {"ok": True, "state": st}
            if st is None:
                self.log.warning("commit tx=%s 但本地无 prepare 记录, 拒绝", tx)
                return {"ok": False, "err": "unknown tx"}
            new = "COMMITTED" if decision else "ABORTED"
            self.fail.maybe("before_commit_log")       # 参考 case: 写 commit 记录前崩
            self.wal.append({"tx": tx, "state": new})
            self.phase[tx] = new
            self.log.info("commit tx=%s decision=%s, WAL 写入 %s",
                          tx, decision, new)
            self.fail.maybe("after_commit_log")        # 参考 case: 写盘后、回 ACK 前崩
            if decision:
                for k, v in self.vote[tx]["writes"].items():
                    self.db[k] = v
                save_json_atomic(self.dbpath, self.db)
                self.log.info("commit tx=%s 数据落盘 db=%s", tx, self.db)
            else:
                self.log.info("commit tx=%s 中止, 丢弃预执行结果, db 不变=%s",
                              tx, self.db)
            return {"ok": True, "state": new}

    def get_state(self):
        with self.mu:
            # xmlrpc 的 struct 键必须是字符串, 故 tx 统一转 str
            return {"phase": {str(k): v for k, v in self.phase.items()},
                    "db": dict(self.db)}


class ReuseXMLRPCServer(SimpleXMLRPCServer):
    allow_reuse_address = True  # 类属性: 重启进程时端口可立即复用


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--failpoint", default="")
    ap.add_argument("--init", default="", help="首次启动的初始数据, 如 A=100,B=5")
    a = ap.parse_args()

    p = Participant(a.id, a.port, a.datadir, a.failpoint, a.init)
    srv = ReuseXMLRPCServer(("127.0.0.1", a.port), logRequests=False)
    for name in ("ping", "prepare", "commit", "get_state"):
        srv.register_function(getattr(p, name), name)
    p.log.info("参与者 %s 启动, 监听 127.0.0.1:%d failpoint=%r",
               a.id, a.port, a.failpoint)
    srv.serve_forever()


if __name__ == "__main__":
    main()
