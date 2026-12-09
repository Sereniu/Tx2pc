# -*- coding: utf-8 -*-
"""
participant.py —— 资源管理参与者进程（2PC 的 subordinate 端）

状态机（每个 tx 一条链，状态只向前）：
    (未知) --prepare--> PREPARED(投Yes) / VOTED_NO(投No)
    PREPARED/VOTED_NO --commit--> COMMITTED / ABORTED

并发控制（加分项 3 / 5）：进程级 per-key 锁表 + 严格两阶段锁
    prepare : 先按 ops 顺序 **加锁**（ADD/PUT 排他 X, GET 共享 S）-> 预执行
              -> 写 PREPARED 日志 -> 回投票        （先锁后读, 保证可串行化）
    commit/abort : 写日志 -> 应用后像 -> **释放该 tx 的全部锁**
              （锁持有到决定落盘为止 = strict 2PL, 避免级联回滚）
    加锁是全有或全无：任一 key 冲突/预执行失败 => 释放已拿的锁
    冲突策略 --lock-mode:
        nowait  (默认) 立即投 No, 事务 abort, 客户端重试   —— 死锁不可能发生
        blocking        阻塞等待(超时 --lock-timeout), 可被死锁检测取消

故障注入点见 common.Failpoint；另有 --lock-delay 用于确定性构造死锁交错。

用法:
    python participant.py --id p1 --port 9001 --datadir data/p1 \
        [--failpoint X] [--lock-mode nowait|blocking] [--lock-timeout 5] [--lock-delay 0]
"""
import argparse
import json
import os
import socketserver
import sys
import threading
import time
from xmlrpc.server import SimpleXMLRPCServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (WAL, Failpoint, fmt_tx, load_json, pre_execute,  # noqa: E402
                    save_json_atomic, setup_logger)
from lockmgr import LockManager  # noqa: E402
from probe import ProbeDetector  # noqa: E402


def role_label(pid):
    """p1 -> Participant-1; 其他 id 原样带上。"""
    import re
    m = re.match(r"^p(\d+)$", pid)
    return "Participant-" + (m.group(1) if m else pid)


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


def need_modes(ops):
    """每个 key 需要的锁模式: ADD/PUT 排他 X, GET 共享 S。保持 ops 顺序(不排序:
    排序加锁可以预防死锁, 但那正是 T19 要演示的场景, 故此处保留应用给定的顺序)。"""
    need = {}
    for op in ops:
        k = op["key"]
        m = "S" if op["type"] == "GET" else "X"
        if need.get(k) != "X":
            need[k] = m
    return need


class Participant:
    def __init__(self, pid, port, datadir, failpoint, init=None,
                 flush_interval=0.5, lock_mode="nowait", lock_timeout=5.0,
                 lock_delay=0.0, probe=False, probe_timeout=0.6,
                 peers=None, probe_hop=8):
        self.pid = pid
        self.port = port
        self.datadir = datadir
        os.makedirs(datadir, exist_ok=True)
        self.log = setup_logger(pid, os.path.join(datadir, pid + ".log"))
        self.tag = "[" + role_label(pid) + "] "
        self.wal = WAL(os.path.join(datadir, pid + ".wal"))
        self.dbpath = os.path.join(datadir, "db.json")
        self.fail = Failpoint(failpoint, self.log, role_label(pid))
        self.mu = threading.Lock()
        self.phase = {}   # tx -> 最新状态
        self.vote = {}    # tx -> {"vote":bool, "writes":{}, "reads":{}}
        self.db = load_json(self.dbpath, None)
        if self.db is None:                      # 首次启动: 用 --init 建初始数据
            self.db = parse_init(init)
            save_json_atomic(self.dbpath, self.db)
        self.dirty = False
        self._stop = threading.Event()
        self._flush_interval = flush_interval
        # ---- 锁表(进程级, 全部 handler 共享; 逻辑见 lockmgr.py) ----
        self.lock_delay = lock_delay
        self.lm = LockManager(lock_mode, lock_timeout, self.log, self.tag)
        # ---- CMH 探针检测(加分项4; 逻辑见 probe.py) ----
        self.start_ts = {}   # tx -> 首次出现时间(受害者年龄)
        self.pd = None
        if probe:
            port_of = dict(peers or [])
            port_of[pid] = port
            self.pd = ProbeDetector(pid, port_of, self.lm, self.log, self.tag,
                                    probe_timeout, probe_hop)
            self.lm.on_wait = self.pd.on_wait
        self._recover()
        self._rebuild_locks()
        threading.Thread(target=self._page_cleaner, daemon=True).start()

    @property
    def lock_mode(self):
        return self.lm.mode

    # -------------------------------------------------- 恢复
    def _recover(self):
        for rec in self.wal.replay():
            tx, st = rec["tx"], rec["state"]
            self.phase[tx] = st
            if st in ("PREPARED", "VOTED_NO"):
                self.vote[tx] = {"vote": st == "PREPARED",
                                 "writes": rec.get("writes", {}),
                                 "reads": rec.get("reads", {}),
                                 "need": rec.get("need", {})}
        # 崩溃在 after_commit_log：WAL 已 COMMITTED 但 db 没落盘 -> 重放 writes
        for tx, st in self.phase.items():
            if st == "COMMITTED":
                for k, v in self.vote.get(tx, {}).get("writes", {}).items():
                    self.db[k] = v
                save_json_atomic(self.dbpath, self.db)
                self.log.info("%sRedo: 重放已提交事务的后像到数据页 db=%s (%s)",
                              self.tag, self.db, fmt_tx(tx))
        for tx, st in self.phase.items():
            if st == "PREPARED":
                self.log.info("%s恢复发现 PREPARED 且无最终决定 (%s)",
                              self.tag, fmt_tx(tx))
                self.log.info("[提示] 2PC 阻塞发生: 参与者阻塞等待协调者重发决定 (%s)",
                              fmt_tx(tx))
        self.log.info("%s恢复完成, 未尽事务状态: %s",
                      self.tag, self.phase or "无")

    def _rebuild_locks(self):
        """恢复时按 WAL 的 PREPARED 记录重建锁: 已准备好的事务继续持有其锁,
        并**保留原 S/X 模式**(老记录无 need 字段则默认 X)，避免恢复后并发度下降。"""
        held = {}
        for tx, st in self.phase.items():
            if st != "PREPARED":
                continue
            need = self.vote.get(tx, {}).get("need") or {}
            if not need:
                need = {k: "X" for k in
                        self.vote.get(tx, {}).get("writes", {})}
            held[tx] = need
        self.lm.rebuild(held)

    # -------------------------------------------------- 后台脏页刷盘
    def _page_cleaner(self):
        while not self._stop.is_set():
            self._stop.wait(self._flush_interval)
            self._flush_db()

    def _flush_db(self):
        with self.mu:
            if not self.dirty:
                return
            try:
                save_json_atomic(self.dbpath, self.db)
            except Exception as e:  # noqa: BLE001 —— 刷盘失败不能杀死 page cleaner
                self.log.warning("%s脏页刷盘失败(%s), 保持 dirty 下次重试",
                                 self.tag, e.__class__.__name__)
                return
            self.dirty = False
            self.log.info("%s脏页刷盘完成: db=%s", self.tag, self.db)

    # -------------------------------------------------- RPC handlers
    def ping(self):
        return "pong"

    def prepare(self, tx, ops):
        """阶段一：加锁 -> 预执行 -> 写 PREPARED 日志 -> 回投票。"""
        with self.mu:
            if tx in self.phase:
                v = self.vote[tx]
                self.log.info("%s重复 prepare 请求, 返回缓存投票 %s (%s)",
                              self.tag, "Yes" if v["vote"] else "No", fmt_tx(tx))
                return {"vote": v["vote"], "writes": v["writes"],
                        "reads": v["reads"]}
        self.fail.maybe("before_prepare_log", tx)  # 参考 case: 写 prepare 记录前崩

        need = need_modes(ops)
        with self.mu:
            self.start_ts.setdefault(tx, time.time())
        got, why = self.lm.acquire(tx, need)       # 先锁后读
        if got:
            self.log.info("%s加锁成功 %s (%s)", self.tag,
                          ",".join(sorted(need)), fmt_tx(tx))

        with self.mu:
            if not got:
                ok, writes, reads, reason = False, {}, {}, why
            else:
                ok, writes, reads, reason = pre_execute(self.db, ops)
            st = "PREPARED" if ok else "VOTED_NO"
            # need 一并落盘: 恢复时按原 S/X 模式重建锁
            self.wal.append({"tx": tx, "state": st, "ops": ops,
                             "writes": writes, "reads": reads, "need": need})
            self.phase[tx] = st
            self.vote[tx] = {"vote": ok, "writes": writes, "reads": reads,
                             "need": need}
            self.log.info("%s预执行%s%s (%s)", self.tag,
                          "通过" if ok else "失败",
                          "" if ok else ": " + reason, fmt_tx(tx))
            self.log.info("%s写入 WAL 日志: %s (%s)", self.tag, st, fmt_tx(tx))
            if not ok and got:
                self.lm.release(tx)    # 预执行失败: 释放已拿的锁, 避免锁泄漏
                self.log.info("%s已释放该事务占用的锁 (%s)", self.tag, fmt_tx(tx))
        self.fail.maybe("after_prepare_log", tx)   # 参考 case: 写盘后、回投票前崩
        if ok and self.lock_delay and need:
            # 仅用于测试: 持锁窗口内停留, 便于确定性构造冲突/死锁交错
            time.sleep(self.lock_delay)
        return {"vote": ok, "writes": writes, "reads": reads}

    def commit(self, tx, decision):
        """阶段二：先写决定日志，再(若 commit)应用后像，最后释放锁。"""
        with self.mu:
            st = self.phase.get(tx)
            if st in ("COMMITTED", "ABORTED"):
                self.log.info("%s重复 commit 请求, 已是 %s, 直接返回 (%s)",
                              self.tag, st, fmt_tx(tx))
                return {"ok": True, "state": st}
            if st is None:
                self.log.warning("%s拒绝 commit: 本地无 prepare 记录 (%s)",
                                 self.tag, fmt_tx(tx))
                return {"ok": False, "err": "unknown tx"}
            new = "COMMITTED" if decision else "ABORTED"
            self.fail.maybe("before_commit_log", tx)   # 参考 case: 写 commit 记录前崩
            self.wal.append({"tx": tx, "state": new})
            self.phase[tx] = new
            self.log.info("%s写入 WAL 日志: %s (%s)", self.tag, new, fmt_tx(tx))
            self.fail.maybe("after_commit_log", tx)    # 参考 case: 写盘后、回 ACK 前崩
            if decision:
                for k, v in self.vote[tx]["writes"].items():
                    self.db[k] = v
                self.dirty = True
                self.log.info("%s后像已应用内存页, dirty 待后台刷盘 (%s)",
                              self.tag, fmt_tx(tx))
            else:
                self.log.info("%s丢弃预执行结果, db 不变 (%s)",
                              self.tag, fmt_tx(tx))
            freed = self.lm.release(tx)
            if self.pd:
                self.pd.forget(tx)      # 释放即清探针去重标记(主清理手段)
            if freed:
                self.log.info("%s释放锁 %s (%s)", self.tag,
                              ",".join(sorted(freed)), fmt_tx(tx))
            return {"ok": True, "state": new}

    def cancel_tx(self, tx):
        """死锁检测选中受害者后调用: 让其阻塞中的 prepare 立即返回 No。"""
        self.lm.cancel(tx)
        self.log.info("%s收到取消通知, 标记 %s 为受害者", self.tag, fmt_tx(tx))
        return True

    # ------------------------------------------------ CMH 探针接口
    def handle_probe(self, probe):
        if not self.pd:
            return False
        self.pd.handle(probe)
        return True

    def is_still_waiting(self, waiter, holder, ver=None):
        return self.lm.is_still_waiting(waiter, holder, ver)

    def get_tx_info(self, tx):
        """受害者成本函数取数: 已写入 key 数 / 持锁数 / 事务年龄。"""
        with self.mu:
            writes = len(self.vote.get(tx, {}).get("writes", {}))
            age = time.time() - self.start_ts.get(tx, time.time())
        return {"writes": writes, "locks": self.lm.lock_count(int(tx)),
                "age": round(age, 3)}

    def get_locks(self):
        return self.lm.snapshot()[0]

    def get_waits(self):
        return self.lm.snapshot()[1]

    def get_state(self):
        with self.mu:
            # xmlrpc 的 struct 键必须是字符串, 故 tx 统一转 str
            return {"phase": {str(k): v for k, v in self.phase.items()},
                    "db": dict(self.db),
                    "lock_mode": self.lock_mode}

    def apply_now(self, ops):
        """对照组(加分项6)专用接口: 立即应用+同步刷盘, 不写任何 2PC 状态,
        也**故意不加锁**(对照组语义: 连并发控制都没有)。"""
        with self.mu:
            ok, writes, reads, reason = pre_execute(self.db, ops)
            if not ok:
                self.log.info("%s对照组直写被拒: %s", self.tag, reason)
                return {"ok": False, "err": reason}
            for k, v in writes.items():
                self.db[k] = v
            save_json_atomic(self.dbpath, self.db)
            self.log.info("%s对照组直写已应用并刷盘: db=%s", self.tag, self.db)
            return {"ok": True}


class ReuseXMLRPCServer(SimpleXMLRPCServer):
    allow_reuse_address = True  # 类属性: 重启进程时端口可立即复用


class ThreadedXMLRPCServer(socketserver.ThreadingMixIn, ReuseXMLRPCServer):
    """多线程 RPC (加分项5): 每个请求一个线程, 支持多个事务真正交叠执行。
    handler 自身的并发安全由 participant 的 mu + per-key 锁表保证。"""
    daemon_threads = True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--failpoint", default="")
    ap.add_argument("--init", default="", help="首次启动的初始数据, 如 A=100,B=5")
    ap.add_argument("--flush-interval", type=float, default=0.5,
                    help="后台脏页刷盘间隔秒; 测试调大以制造'已应用未刷盘'窗口")
    ap.add_argument("--lock-mode", choices=["nowait", "blocking"],
                    default="nowait", help="锁冲突策略; blocking 用于死锁演示")
    ap.add_argument("--lock-timeout", type=float, default=5.0,
                    help="blocking 模式下等锁超时秒")
    ap.add_argument("--lock-delay", type=float, default=0.0,
                    help="持锁窗口内额外停留秒(测试用, 构造确定性交错)")
    ap.add_argument("--single-thread", action="store_true",
                    help="退回单线程 RPC(对照用, 默认多线程)")
    ap.add_argument("--probe-detect", choices=["on", "off"], default="off",
                    help="CMH 探针式死锁检测(加分项4); 与协调者集中式检测二选一")
    ap.add_argument("--probe-timeout", type=float, default=0.6,
                    help="等待超过该秒数后发起探针, 并周期性重发")
    ap.add_argument("--probe-hop", type=int, default=8,
                    help="探针跳数上限(工程防护, 超过即丢弃)")
    ap.add_argument("--peers", default="p1:19001,p2:19002",
                    help="全部参与者(含自身)的 id:port 列表, 用于探针广播")
    a = ap.parse_args()

    peers = []
    for item in a.peers.split(","):
        n, pt = item.split(":")
        peers.append((n, int(pt)))
    p = Participant(a.id, a.port, a.datadir, a.failpoint, a.init,
                    a.flush_interval, a.lock_mode, a.lock_timeout,
                    a.lock_delay, a.probe_detect == "on", a.probe_timeout,
                    peers, a.probe_hop)
    cls = ReuseXMLRPCServer if a.single_thread else ThreadedXMLRPCServer
    srv = cls(("127.0.0.1", a.port), logRequests=False)
    for name in ("ping", "prepare", "commit", "get_state", "apply_now",
                 "get_locks", "get_waits", "cancel_tx", "handle_probe",
                 "is_still_waiting", "get_tx_info"):
        srv.register_function(getattr(p, name), name)
    p.log.info("%s启动完成, 监听 127.0.0.1:%d, 锁模式=%s, 探针=%s%s", p.tag,
               a.port, a.lock_mode, "on" if p.pd else "off",
               (", 故障注入点=" + a.failpoint) if a.failpoint else "")
    srv.serve_forever()


if __name__ == "__main__":
    main()