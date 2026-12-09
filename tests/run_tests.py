# -*- coding: utf-8 -*-
"""
run_tests.py —— 一键自动化测试 + 故障注入（作业第 6 / 9 / 10 条）

场景编号与 docs/test_cases.md 一致（T1–T12），编排逻辑:
  第1组 基础协议(无故障)      T1 T2
  第2组 幂等与安全重试        T3
  第3组 参与者时间线故障      T4 T5 T6 T7 T8
  第4组 协调者时间线故障      T9 T10 T11
  第5组 2PC 固有阻塞复现      T12
  横切  原子性断言 A0 内嵌每个场景末尾 (check_atomic)

用法: python tests/run_tests.py [场景名, 默认全跑]
"""
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from common import WAL, load_json, make_proxy, save_json_atomic  # noqa: E402

socket.setdefaulttimeout(25.0)
P_PORTS = {"p1": 9001, "p2": 9002}
C_PORT = 9000
INIT_DB = {"p1": {"A": 100}, "p2": {"B": 100}}


def wait_until(fn, timeout=25.0, interval=0.25):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if fn():
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(interval)
    return False


class Env:
    """一个测试场景的进程环境：datadir 独立，进程可 kill / 重启。"""

    def __init__(self, name):
        # 运行目录放在 testrun/ 下(沙箱可写); tests/ 只放脚本本身
        self.dir = os.path.join(ROOT, "testrun", name)
        shutil.rmtree(self.dir, ignore_errors=True)
        os.makedirs(self.dir)
        self.procs = {}
        self.snaps = {}      # tx -> 事务前数据层快照 {pid: db}

    def _popen(self, key, args):
        out = open(os.path.join(self.dir, key + ".out"), "ab")
        p = subprocess.Popen([sys.executable] + args, cwd=ROOT,
                             stdout=out, stderr=subprocess.STDOUT)
        self.procs[key + "#%d" % len(self.procs)] = p
        return p

    def start_p(self, pid, failpoint="", extra=()):
        dd = os.path.join(self.dir, pid)
        os.makedirs(dd, exist_ok=True)
        dbp = os.path.join(dd, "db.json")
        if not os.path.exists(dbp):          # 重启时不覆盖已有数据
            save_json_atomic(dbp, INIT_DB[pid])
        args = ["participant.py", "--id", pid, "--port", str(P_PORTS[pid]),
                "--datadir", dd]
        if failpoint:
            args += ["--failpoint", failpoint]
        args += list(extra)
        p = self._popen(pid, args)
        assert wait_until(lambda: self.alive_rpc(P_PORTS[pid])), \
            "%s 启动失败" % pid
        return p

    def start_c(self, failpoint=""):
        dd = os.path.join(self.dir, "coord")
        os.makedirs(dd, exist_ok=True)
        args = ["coordinator.py", "--port", str(C_PORT), "--datadir", dd,
                "--participants", "p1:9001,p2:9002"]
        if failpoint:
            args += ["--failpoint", failpoint]
        p = self._popen("coord", args)
        assert wait_until(lambda: self.alive_rpc(C_PORT)), "协调者启动失败"
        return p

    @staticmethod
    def alive_rpc(port):
        try:
            return make_proxy("127.0.0.1", port).ping() == "pong"
        except Exception:  # noqa: BLE001
            return False

    def pproc(self, pid):
        ks = [k for k in self.procs if k.startswith(pid + "#")]
        return self.procs[ks[-1]]

    def cproc(self):
        ks = [k for k in self.procs if k.startswith("coord#")]
        return self.procs[ks[-1]]

    def state(self, pid):
        return make_proxy("127.0.0.1", P_PORTS[pid]).get_state()

    def log_text(self, node):
        p = os.path.join(self.dir, node, node + ".log")
        if not os.path.exists(p):
            return ""
        with open(p, encoding="utf-8", errors="replace") as f:
            return f.read()

    def submit_async(self, tx, ops):
        """在后台线程里 submit(协调者可能阻塞/崩溃), 返回 (thread, result_box)"""
        box = {}

        def run():
            try:
                box["res"] = make_proxy("127.0.0.1", C_PORT).submit(tx, ops)
            except Exception as e:  # noqa: BLE001
                box["err"] = e.__class__.__name__
        t = threading.Thread(target=run, daemon=True)
        t.start()
        return t, box

    def stop_all(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.terminate()
        for p in self.procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()

    # ------------------------------------------------ 断言辅助
    def phases(self, tx):
        return {pid: self.state(pid)["phase"].get(str(tx)) for pid in P_PORTS}

    def dbs(self):
        return {pid: self.state(pid)["db"] for pid in P_PORTS}

    def snap(self, tx):
        """事务前数据层快照(内存 db), 供断言1/断言3 作参照系。"""
        self.snaps[tx] = {pid: dict(self.state(pid)["db"]) for pid in P_PORTS}

    def check_atomic(self, txs, log, expect=None):
        """A0 三断言: 数据层 -> 决策层 -> 状态与数值层。

        断言1 数据层"是否出现部分更新": 相对事务前快照, 数据发生变化的参与者集合
              必须是 空集(中止/阻塞) 或 全部写参与者(提交); 其余即部分更新(作业第9条)。
              本层不依赖 WAL, 同一词汇适用于对照组(naive 见 T13 的显式部分更新断言)。
        断言2 决策层"是否达成全员一致结果": 双方 WAL 终态一致——全 COMMITTED 或
              全 ABORTED/VOTED_NO, 禁止分裂; 中间态=尚未产生决定, 交断言3 期望裁决。
        断言3 状态与数值层"结果是否与预期严格一致": 状态符合场景期望(中间态仅当
              声明 BLOCKED 才合法), 且磁盘 db.json 严格匹配:
              提交 => 等于 WAL 后像(等异步刷盘收敛); 中止/阻塞 => 等于事务前快照。
        """
        expect = expect or {}
        st, writes = {}, {}
        for pid in P_PORTS:
            per, wr = {}, {}
            for rec in WAL(os.path.join(self.dir, pid, pid + ".wal")).replay():
                per[rec["tx"]] = rec["state"]
                if rec["state"] in ("PREPARED", "VOTED_NO"):
                    wr[rec["tx"]] = rec.get("writes", {})
            st[pid], writes[pid] = per, wr
        ok = True
        for tx in txs:
            pair = {st["p1"].get(tx), st["p2"].get(tx)}
            want = expect.get(tx)
            snap = self.snaps.get(tx, {})
            write_nodes = {pid for pid in P_PORTS if writes[pid].get(tx)}
            # 断言1 数据层: 部分更新
            if snap:
                changed = {pid for pid in P_PORTS
                           if self.state(pid)["db"] != snap[pid]}
                if changed not in (set(), write_nodes):
                    log.append("断言1 数据层部分更新: changed=%s 写节点=%s (tx=%s)"
                               % (sorted(changed), sorted(write_nodes), tx))
                    ok = False
            # 断言2 决策层: 全员一致结果(若已产生决定)
            if "COMMITTED" in pair and pair & {"ABORTED", "VOTED_NO"}:
                log.append("断言2 决策层分裂: p1=%s p2=%s (tx=%s)"
                           % (st["p1"].get(tx), st["p2"].get(tx), tx))
                ok = False
                continue
            # 断言3 状态与数值层: 与预期严格一致
            if pair == {"PREPARED"} or None in pair:
                if want != "BLOCKED":
                    log.append("断言3 中间态未达终态且未声明BLOCKED: %s (tx=%s)"
                               % (pair, tx))
                    ok = False
                continue
            if want == "COMMIT" and pair != {"COMMITTED"}:
                log.append("断言3 期望全提交, 实际 %s (tx=%s)" % (pair, tx))
                ok = False
                continue
            if want == "ABORT" and not pair <= {"ABORTED", "VOTED_NO"}:
                log.append("断言3 期望全中止, 实际 %s (tx=%s)" % (pair, tx))
                ok = False
                continue
            for pid in P_PORTS:
                dbp = os.path.join(self.dir, pid, "db.json")
                wr_tx = writes[pid].get(tx, {})
                if pair == {"COMMITTED"}:
                    def disk_ok(pid=pid, wr_tx=wr_tx):
                        d = load_json(os.path.join(self.dir, pid, "db.json"), {})
                        return all(d.get(k) == v for k, v in wr_tx.items())
                    if wr_tx and not wait_until(disk_ok, 5.0):
                        log.append("断言3 全COMMITTED但磁盘不等于后像: %s %s (tx=%s)"
                                   % (pid, load_json(dbp, {}), tx))
                        ok = False
                elif snap:
                    def disk_unchanged(pid=pid):
                        return load_json(os.path.join(self.dir, pid, "db.json"),
                                         {}) == snap[pid]
                    if not wait_until(disk_unchanged, 5.0):
                        log.append("断言3 全中止/阻塞但磁盘不等于快照: %s %s (tx=%s)"
                                   % (pid, load_json(dbp, {}), tx))
                        ok = False
        return ok


TRANSFER = [{"node": "p1", "type": "ADD", "key": "A", "delta": -50},
            {"node": "p2", "type": "ADD", "key": "B", "delta": 50}]
OVERDRAW = [{"node": "p1", "type": "ADD", "key": "A", "delta": -500},
            {"node": "p2", "type": "ADD", "key": "B", "delta": 500}]

RESULTS = []


def report(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    print("[%s] %s %s" % ("PASS" if ok else "FAIL", name, detail))


# ---------------------------------------------------------------- 第1组 基础协议

def t1_all_yes():
    env = Env("t1")
    try:
        env.start_p("p1"); env.start_p("p2"); env.start_c()
        env.snap(1)
        res = make_proxy("127.0.0.1", C_PORT).submit(1, TRANSFER)
        ok = res.get("ok") and res.get("decision") is True
        ok = ok and env.phases(1) == {"p1": "COMMITTED", "p2": "COMMITTED"}
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        errs = []
        ok = ok and env.check_atomic([1], errs, expect={1: "COMMIT"})
        report("T1 全Yes正常提交", ok, "res=%s db=%s %s" % (res, env.dbs(), errs))
    finally:
        env.stop_all()


def t2_one_no():
    env = Env("t2")
    try:
        env.start_p("p1"); env.start_p("p2"); env.start_c()
        env.snap(2)
        res = make_proxy("127.0.0.1", C_PORT).submit(2, OVERDRAW)
        ok = res.get("ok") and res.get("decision") is False
        ok = ok and env.phases(2) == {"p1": "ABORTED", "p2": "ABORTED"}
        ok = ok and env.dbs() == {"p1": {"A": 100}, "p2": {"B": 100}}
        errs = []
        ok = ok and env.check_atomic([2], errs, expect={2: "ABORT"})
        report("T2 至少一方No全回滚", ok, "res=%s db=%s %s" % (res, env.dbs(), errs))
    finally:
        env.stop_all()


# ---------------------------------------------------------------- 第2组 幂等

def t3_dup_submit():
    env = Env("t3")
    try:
        env.start_p("p1"); env.start_p("p2"); env.start_c()
        c = make_proxy("127.0.0.1", C_PORT)
        env.snap(3)
        r1 = c.submit(3, TRANSFER)
        r2 = c.submit(3, TRANSFER)                # 同 tx_id 再交一次
        ok = r1 == r2 and r1.get("decision") is True
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}  # 只扣一次
        ok = ok and "重复提交" in env.log_text("coord")
        errs = []
        ok = ok and env.check_atomic([3], errs, expect={3: "COMMIT"})
        report("T3 同tx_id重复提交->幂等只执行一次", ok,
               "r1=%s r2=%s %s" % (r1, r2, errs))
    finally:
        env.stop_all()


# ---------------------------------------------------------------- 第3组 参与者时间线

def t4_crash_after_prepare_log():
    """p2 在 写PREPARED日志后、回投票前 真崩溃; 重启后靠 WAL 恢复并返回缓存投票。"""
    env = Env("t4")
    try:
        env.start_p("p1")
        env.start_p("p2", failpoint="after_prepare_log")
        env.start_c()
        env.snap(4)
        t, box = env.submit_async(4, TRANSFER)
        assert wait_until(lambda: env.pproc("p2").poll() is not None, 15), \
            "p2 未按 failpoint 崩溃"
        time.sleep(0.5)
        env.start_p("p2")                         # 重启(不带 failpoint)
        t.join(30)
        ok = box.get("res", {}).get("decision") is True
        ok = ok and env.phases(4) == {"p1": "COMMITTED", "p2": "COMMITTED"}
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        lg = env.log_text("p2")
        ok = ok and "写入 WAL 日志: PREPARED" in lg \
            and ("阻塞等待" in lg or "重复 prepare 请求" in lg)
        errs = []
        ok = ok and env.check_atomic([4], errs, expect={4: "COMMIT"})
        report("T4 写PREPARED日志后回投票前崩->重启恢复一致", ok,
               "res=%s %s" % (box, errs))
    finally:
        env.stop_all()


def t5_killed_while_prepared():
    """协调者冻在 before_decision_log, 外部 kill 已投票的 p2; 先重启 p2 再重启协调者。"""
    env = Env("t5")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="before_decision_log")
        env.snap(5)
        t, box = env.submit_async(5, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15)
        assert wait_until(lambda: env.phases(5) ==
                          {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        env.pproc("p2").terminate(); env.pproc("p2").wait(timeout=5)
        time.sleep(0.5)
        env.start_p("p2")                         # 参与者先恢复: 应停在 PREPARED
        assert wait_until(lambda: "阻塞等待" in env.log_text("p2"), 10)
        env.start_c()                             # 再恢复协调者: 重发prepare->决定->广播
        t.join(5)
        ok = wait_until(lambda: env.phases(5) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        errs = []
        ok = ok and env.check_atomic([5], errs, expect={5: "COMMIT"})
        report("T5 PREPARED后被外部kill(先重启参与者)->一致", ok,
               "submit_err=%s %s" % (box.get("err"), errs))
    finally:
        env.stop_all()


def t6_reverse_restart_order():
    """同 T5 故障但反序重启: 先重启协调者(恢复线程在 prepare 重试中等 p2),
    再重启 p2 -> 终态应与 T5 一致(重启顺序只影响活性, 不影响安全性)。"""
    env = Env("t6")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="before_decision_log")
        env.snap(6)
        t, box = env.submit_async(6, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15)
        assert wait_until(lambda: env.phases(6) ==
                          {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        env.pproc("p2").terminate(); env.pproc("p2").wait(timeout=5)
        env.start_c()                             # 协调者先重启
        time.sleep(2.0)                           # 恢复线程在重试循环中等 p2
        env.start_p("p2")                         # 参与者后重启
        t.join(10)
        ok = wait_until(lambda: env.phases(6) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        errs = []
        ok = ok and env.check_atomic([6], errs, expect={6: "COMMIT"})
        report("T6 反序重启(先协调者后参与者)->终态同正序", ok,
               "submit_err=%s %s" % (box.get("err"), errs))
    finally:
        env.stop_all()


def t7_crash_after_commit_log():
    """p2 在 写COMMITTED日志后、改内存页前 崩(after_commit_log); 重启后恢复 Redo 补齐。"""
    env = Env("t7")
    try:
        env.start_p("p1")
        env.start_p("p2", failpoint="after_commit_log")
        env.start_c()
        env.snap(7)
        t, box = env.submit_async(7, TRANSFER)
        assert wait_until(lambda: env.pproc("p2").poll() is not None, 15), \
            "p2 未按 failpoint 崩溃"
        time.sleep(0.5)
        env.start_p("p2")
        t.join(30)
        ok = box.get("res", {}).get("decision") is True
        ok = ok and wait_until(lambda: env.phases(7) ==
                               {"p1": "COMMITTED", "p2": "COMMITTED"}, 15)
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        lg = env.log_text("p2")
        ok = ok and "Redo: 重放已提交事务的后像" in lg
        errs = []
        ok = ok and env.check_atomic([7], errs, expect={7: "COMMIT"})
        report("T7 写COMMITTED日志后改内存前崩->恢复Redo补齐", ok,
               "res=%s %s" % (box, errs))
    finally:
        env.stop_all()


def t8_crash_after_ack_before_flush():
    """异步脏页刷盘窗口: p2 刷盘间隔调大到 30s, submit 返回(已 ACK、内存页已改)
    后立即 kill -> db.json 仍是旧值; 重启后恢复 redo 补齐内存与磁盘。"""
    env = Env("t8")
    try:
        env.start_p("p1")
        env.start_p("p2", extra=["--flush-interval", "30"])
        env.start_c()
        env.snap(8)
        res = make_proxy("127.0.0.1", C_PORT).submit(8, TRANSFER)
        ok = res.get("decision") is True
        mem_fresh = env.state("p2")["db"] == {"B": 150}      # 内存页提交时已更新
        disk_stale = load_json(os.path.join(env.dir, "p2", "db.json"), {}) \
            == INIT_DB["p2"]                                  # 磁盘文件仍滞后
        env.pproc("p2").terminate(); env.pproc("p2").wait(timeout=5)
        env.start_p("p2")                                     # 默认刷盘间隔重启
        ok2 = wait_until(lambda: env.state("p2")["db"] == {"B": 150}, 15)
        disk_after = wait_until(
            lambda: load_json(os.path.join(env.dir, "p2", "db.json"), {})
            == {"B": 150}, 15)
        lg = "重放已提交事务的后像" in env.log_text("p2")
        errs = []
        ok = ok and mem_fresh and disk_stale and ok2 and disk_after and lg
        ok = ok and env.check_atomic([8], errs, expect={8: "COMMIT"})
        report("T8 ACK后刷盘前崩->恢复redo补齐内存与磁盘", ok,
               "mem_fresh=%s disk_stale=%s redo_log=%s %s"
               % (mem_fresh, disk_stale, lg, errs))
    finally:
        env.stop_all()


# ---------------------------------------------------------------- 第4组 协调者时间线

def t9_crash_before_decision_log():
    env = Env("t9")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="before_decision_log")
        env.snap(9)
        t, box = env.submit_async(9, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15), \
            "协调者未按 failpoint 崩溃"
        t.join(5)
        ok_pre = wait_until(lambda: env.phases(9) ==
                            {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        env.start_c()                             # 重启协调者, 按 WAL 续跑
        ok = wait_until(lambda: env.phases(9) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        ok = ok_pre and ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        errs = []
        ok = ok and env.check_atomic([9], errs, expect={9: "COMMIT"})
        report("T9 收齐投票后写决定前崩->重启按WAL续跑", ok,
               "submit_err=%s %s" % (box.get("err"), errs))
    finally:
        env.stop_all()


def t10_crash_after_decision_log():
    env = Env("t10")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="after_decision_log")
        env.snap(10)
        t, box = env.submit_async(10, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15), \
            "协调者未按 failpoint 崩溃"
        t.join(5)
        ok_pre = wait_until(lambda: env.phases(10) ==
                            {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        env.start_c()                             # 重启协调者, 按 WAL 续跑
        ok = wait_until(lambda: env.phases(10) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        ok = ok_pre and ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        errs = []
        ok = ok and env.check_atomic([10], errs, expect={10: "COMMIT"})
        report("T10 写决定后广播前崩->重启按WAL重发", ok,
               "submit_err=%s %s" % (box.get("err"), errs))
    finally:
        env.stop_all()


def t11_broadcast_mid_crash():
    """协调者广播一半崩(after_first_commit_rpc): p1 已通知、p2 未通知;
    重启后补发 commit, p1 的重复 commit 被幂等拦截, p2 补齐 COMMITTED。"""
    env = Env("t11")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="after_first_commit_rpc")
        env.snap(11)
        t, box = env.submit_async(11, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15), \
            "协调者未按 failpoint 崩溃"
        t.join(5)
        mid_ok = wait_until(lambda: env.phases(11) ==
                            {"p1": "COMMITTED", "p2": "PREPARED"}, 10)
        env.start_c()
        ok = wait_until(lambda: env.phases(11) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        ok = mid_ok and ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        lg = env.log_text("p1")
        ok = ok and "重复 commit 请求" in lg       # p1 幂等拦截重复补发
        errs = []
        ok = ok and env.check_atomic([11], errs, expect={11: "COMMIT"})
        report("T11 广播一半崩(p1已通知p2未)->补发+幂等拦截", ok,
               "mid=%s submit_err=%s %s" % (mid_ok, box.get("err"), errs))
    finally:
        env.stop_all()


# ---------------------------------------------------------------- 第5组 阻塞复现

def t12_blocking():
    env = Env("t12")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="after_decision_log")
        env.snap(12)
        t, box = env.submit_async(12, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15)
        t.join(5)
        ok = wait_until(lambda: env.phases(12) ==
                        {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        # 协调者保持死亡时重启 p1: 恢复后应停在 PREPARED 并留下阻塞日志
        env.pproc("p1").terminate(); env.pproc("p1").wait(timeout=5)
        env.start_p("p1")
        ok = ok and wait_until(lambda: "阻塞等待协调者重发决定" in
                               env.log_text("p1"), 10)
        time.sleep(3)                             # 协调者仍然死亡
        st = env.phases(12)
        ok = ok and st == {"p1": "PREPARED", "p2": "PREPARED"}
        lg = env.log_text("p1")
        ok = ok and "阻塞等待协调者重发决定" in lg
        errs = []
        ok = ok and env.check_atomic([12], errs, expect={12: "BLOCKED"})
        report("T12 阻塞复现: 协调者死+参与者PREPARED->无限等待", ok,
               "phases=%s %s" % (st, errs))
    finally:
        env.stop_all()


# ---------------------------------------------------------------- 第6组 对照实验(加分项6)

def t13_naive_partial_update():
    """对照组: naive 顺序直写在两次写之间崩 -> 部分更新, 且任何机制都救不回来
    (无全局决定日志), 重启参与者后脏状态原样保留, 总量不守恒。"""
    env = Env("t13")
    try:
        env.start_p("p1"); env.start_p("p2")
        out = open(os.path.join(env.dir, "naive.out"), "ab")
        np_ = subprocess.Popen([sys.executable, "naive.py",
                                "--ops", "p1:A-50;p2:B+50",
                                "--failpoint", "after_first_apply"],
                               cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
        np_.wait(timeout=15)
        d1 = load_json(os.path.join(env.dir, "p1", "db.json"), {})
        d2 = load_json(os.path.join(env.dir, "p2", "db.json"), {})
        partial = (d1 == {"A": 50} and d2 == {"B": 100})
        total = d1.get("A", 0) + d2.get("B", 0)
        # 重启两参与者: 不存在任何恢复机制, 部分更新原样保留
        env.pproc("p1").terminate(); env.pproc("p1").wait(timeout=5)
        env.pproc("p2").terminate(); env.pproc("p2").wait(timeout=5)
        env.start_p("p1"); env.start_p("p2")
        d1b = load_json(os.path.join(env.dir, "p1", "db.json"), {})
        d2b = load_json(os.path.join(env.dir, "p2", "db.json"), {})
        persists = (d1b == {"A": 50} and d2b == {"B": 100})
        ok = partial and persists and total == 150
        report("T13 naive顺序直写中间崩->部分更新且不可恢复(总量150!=200)", ok,
               "p1=%s p2=%s 重启后 p1=%s p2=%s" % (d1, d2, d1b, d2b))
    finally:
        env.stop_all()


def t14_2pc_preserves_total():
    """实验组: 同类崩溃(协调者猝死)下 2PC 恒总量守恒且恢复一致, 与 T13 对照。"""
    env = Env("t14")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="before_decision_log")
        env.snap(14)
        t, box = env.submit_async(14, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15)
        t.join(5)
        env.start_c()
        ok = wait_until(lambda: env.phases(14) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        dbs = env.dbs()
        total = dbs["p1"].get("A", 0) + dbs["p2"].get("B", 0)
        errs = []
        ok = ok and total == 200 and env.check_atomic([14], errs, expect={14: "COMMIT"})
        report("T14 2PC同类崩溃->总量守恒且恢复一致", ok,
               "db=%s total=%d %s" % (dbs, total, errs))
    finally:
        env.stop_all()


def t15_cost_comparison():
    """成本对照: 两模式各跑 N 笔无故障事务, 统计客户端延迟与写次数,
    输出 markdown 表(存 testrun/t15/cost.md, 供报告引用)。"""
    n_tx = 5
    SMALL = [{"node": "p1", "type": "ADD", "key": "A", "delta": -1},
             {"node": "p2", "type": "ADD", "key": "B", "delta": 1}]
    env = Env("t15")
    try:
        env.start_p("p1"); env.start_p("p2"); env.start_c()
        c = make_proxy("127.0.0.1", C_PORT)
        lat2 = []
        for i in range(n_tx):
            t0 = time.time()
            res = c.submit(100 + i, SMALL)
            assert res.get("decision") is True, "成本测量应全为提交路径"
            lat2.append(time.time() - t0)
        time.sleep(1.0)   # 等异步刷盘落定再计数
        wal2 = sum(len(WAL(os.path.join(env.dir, n, n + ".wal")).replay())
                   for n in ("p1", "p2", "coord"))
        flush2 = sum(env.log_text(n).count("脏页刷盘完成") for n in ("p1", "p2"))
        # naive: 客户端侧顺序直写(不计进程启动开销, 与 2PC 的客户端延迟口径一致)
        px = {n: make_proxy("127.0.0.1", P_PORTS[n]) for n in P_PORTS}
        wal_before = sum(len(WAL(os.path.join(env.dir, n, n + ".wal")).replay())
                         for n in ("p1", "p2"))
        lat1 = []
        for i in range(n_tx):
            t0 = time.time()
            r1 = px["p1"].apply_now([{"type": "ADD", "key": "A", "delta": -1}])
            r2 = px["p2"].apply_now([{"type": "ADD", "key": "B", "delta": 1}])
            assert r1.get("ok") and r2.get("ok"), "naive 直写应全部成功"
            lat1.append(time.time() - t0)
        wal_naive = sum(len(WAL(os.path.join(env.dir, n, n + ".wal")).replay())
                        for n in ("p1", "p2")) - wal_before
        apply_naive = sum(env.log_text(n).count("对照组直写已应用并刷盘")
                          for n in ("p1", "p2"))
        table = (
            "| 模式 | 平均延迟(ms) | WAL 条数/事务 | 数据刷盘/事务 | RPC 轮数/事务 | 崩溃原子性 | 可恢复 |\n"
            "|---|---|---|---|---|---|---|\n"
            "| naive 本地多次写 | %.1f | %.1f | %.1f | 1 | 否(T13) | 否 |\n"
            "| 2PC | %.1f | %.1f | %.1f | 2 | 是 | 是(T9/T10) |\n"
            % (1000 * sum(lat1) / len(lat1), wal_naive / n_tx, apply_naive / (2 * n_tx) * 2,
               1000 * sum(lat2) / len(lat2), wal2 / n_tx, flush2 / n_tx))
        with open(os.path.join(env.dir, "cost.md"), "w", encoding="utf-8") as f:
            f.write("# 成本对照(加分项6)\n\n" + table)
        print(table)
        report("T15 成本对照(2PC vs naive)", True,
               "naive=%.1fms 2pc=%.1fms 表见 testrun/t15/cost.md"
               % (1000 * sum(lat1) / len(lat1), 1000 * sum(lat2) / len(lat2)))
    finally:
        env.stop_all()


ALL = [("T1", t1_all_yes),
       ("T2", t2_one_no),
       ("T3", t3_dup_submit),
       ("T4", t4_crash_after_prepare_log),
       ("T5", t5_killed_while_prepared),
       ("T6", t6_reverse_restart_order),
       ("T7", t7_crash_after_commit_log),
       ("T8", t8_crash_after_ack_before_flush),
       ("T9", t9_crash_before_decision_log),
       ("T10", t10_crash_after_decision_log),
       ("T11", t11_broadcast_mid_crash),
       ("T12", t12_blocking),
       ("T13", t13_naive_partial_update),
       ("T14", t14_2pc_preserves_total),
       ("T15", t15_cost_comparison)]


def main():
    want = sys.argv[1:] or [n for n, _ in ALL]
    for name, fn in ALL:
        if name in want:
            print("---- 运行 %s ----" % name)
            fn()
    npass = sum(1 for _, ok, _ in RESULTS if ok)
    print("\n==== 汇总: %d/%d 通过 ====" % (npass, len(RESULTS)))
    for name, ok, detail in RESULTS:
        print("  %s %s" % ("PASS" if ok else "FAIL", name))
    return 0 if npass == len(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())
