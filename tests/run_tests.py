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
from common import (WAL, load_json, make_proxy, save_json_atomic)  # noqa: E402
from waitfor import build_waitfor, find_cycle  # noqa: E402

socket.setdefaulttimeout(25.0)
P_PORTS = {"p1": 19001, "p2": 19002}
C_PORT = 19000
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

    def start_c(self, failpoint="", extra=()):
        dd = os.path.join(self.dir, "coord")
        os.makedirs(dd, exist_ok=True)
        args = ["coordinator.py", "--port", str(C_PORT), "--datadir", dd,
                "--participants", "p1:19001,p2:19002"]
        if failpoint:
            args += ["--failpoint", failpoint]
        args += list(extra)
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

    def lock_graph(self):
        """汇总各参与者的锁视图, 构建全局等待图(测试侧独立构建, 与检测器同源)。"""
        lock_reports, wait_reports = [], []
        for pid in P_PORTS:
            px = make_proxy("127.0.0.1", P_PORTS[pid])
            lock_reports.append((pid, px.get_locks()))
            wait_reports.append((pid, px.get_waits()))
        return build_waitfor(lock_reports, wait_reports)

    def check_atomic(self, txs, log, expect=None, data_layer=True):
        """A0 三断言: 数据层 -> 决策层 -> 状态与数值层。

        data_layer=False: 用于"多笔事务写同一批 key"的场景(T17/T19), 此时逐笔比对
        快照会互相干扰, 改由场景自行断言总量守恒; 断言2/断言3(状态层)照常生效。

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
            # 只统计"本事务真正参与"的参与者(单节点事务不会在另一节点留下记录)
            involved = {pid for pid in P_PORTS if st[pid].get(tx) is not None}
            if not involved:
                log.append("断言2 决策层无任何参与者记录 (tx=%s)" % tx)
                ok = False
                continue
            pair = {st[pid].get(tx) for pid in involved}
            want = expect.get(tx)
            snap = self.snaps.get(tx, {})
            write_nodes = {pid for pid in P_PORTS if writes[pid].get(tx)}
            # 断言1 数据层: 部分更新
            if data_layer and snap:
                changed = {pid for pid in P_PORTS
                           if self.state(pid)["db"] != snap[pid]}
                if changed not in (set(), write_nodes):
                    log.append("断言1 数据层部分更新: changed=%s 写节点=%s (tx=%s)"
                               % (sorted(changed), sorted(write_nodes), tx))
                    ok = False
            # 断言2 决策层: 全员一致结果(若已产生决定)
            if "COMMITTED" in pair and pair & {"ABORTED", "VOTED_NO"}:
                log.append("断言2 决策层分裂: %s (tx=%s)"
                           % ({pid: st[pid].get(tx) for pid in sorted(involved)},
                              tx))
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
            # 磁盘层仅在"该场景独占这批 key"时才有意义; 多事务同键时后写者会
            # 合法覆盖先写者, 逐笔比对会误判, 改由场景自行断言总量/终值。
            if not data_layer:
                continue
            for pid in involved:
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
                elif data_layer and snap:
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


# ---------------------------------------------------------------- 第7组 并发与死锁(加分项3/5)

def submit_pair(pairs, timeout=90):
    """并发提交多笔事务: [(tx, ops), ...] -> {tx: result}"""
    box = {}

    def run(tx, ops):
        try:
            box[tx] = make_proxy("127.0.0.1", C_PORT).submit(tx, ops)
        except Exception as e:  # noqa: BLE001
            box[tx] = {"ok": False, "err": e.__class__.__name__}

    ths = [threading.Thread(target=run, args=(tx, ops), daemon=True)
           for tx, ops in pairs]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout)
    return box


A_ONLY_50 = [{"node": "p1", "type": "ADD", "key": "A", "delta": -50}]
A_ONLY_30 = [{"node": "p1", "type": "ADD", "key": "A", "delta": -30}]
B_ONLY_50 = [{"node": "p2", "type": "ADD", "key": "B", "delta": 50}]
XFER_AB = [{"node": "p1", "type": "ADD", "key": "A", "delta": -50},
           {"node": "p2", "type": "ADD", "key": "B", "delta": 50}]
XFER_BA = [{"node": "p2", "type": "ADD", "key": "B", "delta": -30},
           {"node": "p1", "type": "ADD", "key": "A", "delta": 30}]


def t16_parallel_disjoint():
    """不相交事务并发: 两笔各占一台参与者(锁互不冲突), 应真正交叠执行。
    用 --lock-delay 0.8 放大持锁窗口: 并行 ~0.9s, 串行则 ~1.6s, 以总耗时判定。"""
    env = Env("t16")
    try:
        env.start_p("p1", extra=["--lock-delay", "0.8"])
        env.start_p("p2", extra=["--lock-delay", "0.8"])
        env.start_c()
        t0 = time.time()
        box = submit_pair([(161, A_ONLY_50), (162, B_ONLY_50)])
        elapsed = time.time() - t0
        ok = all(box[t].get("decision") is True for t in (161, 162))
        ok = ok and elapsed < 1.3          # 串行需 ~1.6s, 并行应 ~0.9s
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        report("T16 不相交事务并发->真交叠(%.2fs<1.3s)且都提交" % elapsed, ok,
               "box=%s" % box)
    finally:
        env.stop_all()


def t17_nowait_conflict():
    """同 key 冲突 + nowait: 后到者立即投 No 并回滚, 客户端换新 tx_id 重试成功,
    两笔最终都生效且无丢失更新 (A=100-50-30=20)。"""
    env = Env("t17")
    try:
        env.start_p("p1", extra=["--lock-delay", "0.8"])
        env.start_p("p2")
        env.start_c()
        box = submit_pair([(171, A_ONLY_50), (172, A_ONLY_30)])
        okN = {t: box[t].get("decision") for t in (171, 172)}
        ok = sorted(okN.values()) == [False, True]       # 一笔提交、一笔冲突回滚
        winner = 171 if okN[171] else 172
        loser = 172 if winner == 171 else 171
        loser_ops = A_ONLY_50 if loser == 171 else A_ONLY_30
        retry = make_proxy("127.0.0.1", C_PORT).submit(173, loser_ops)
        ok = ok and retry.get("decision") is True
        ok = ok and env.dbs()["p1"] == {"A": 20}         # 无丢失更新
        report("T17 nowait冲突->一笔投No+重试后无丢失更新(A=20)", ok,
               "first=%s retry=%s db=%s" % (okN, retry, env.dbs()))
    finally:
        env.stop_all()


def t18_blocking_serialize():
    """同 key 冲突 + blocking: 后到者等待, 前者提交释放锁后它才继续, 两笔都成功。
    这是"阻塞式2PL"的正向验证(与 T17 的 nowait 策略对照)。"""
    env = Env("t18")
    try:
        env.start_p("p1", extra=["--lock-mode", "blocking", "--lock-timeout", "10",
                                 "--lock-delay", "0.8"])
        env.start_p("p2")
        env.start_c()
        box = submit_pair([(181, A_ONLY_50), (182, A_ONLY_30)])
        ok = all(box[t].get("decision") is True for t in (181, 182))
        ok = ok and env.dbs()["p1"] == {"A": 20}
        lg = env.log_text("p1")
        ok = ok and "等待锁" in lg and "释放锁" in lg
        errs = []
        ok = ok and env.check_atomic([181, 182], errs, expect={181: "COMMIT",
                                                              182: "COMMIT"},
                                     data_layer=False)
        report("T18 blocking冲突->后者等待, 串行化后两笔都提交(A=20)", ok,
               "%s" % errs)
    finally:
        env.stop_all()


def t19a_deadlock_undetected():
    """交叉等待构造死锁, 关闭检测 => 双方永久挂起(死锁成立)。
    tx1: 锁A@p1 -> 等B@p2 ;  tx2: 锁B@p2 -> 等A@p1  => 等待图成环。"""
    env = Env("t19a")
    try:
        for pid in ("p1", "p2"):
            env.start_p(pid, extra=["--lock-mode", "blocking",
                                    "--lock-timeout", "30",
                                    "--lock-delay", "1.2"])
        env.start_c(extra=["--deadlock-detect", "off"])
        submit_pair([(191, XFER_AB), (192, XFER_BA)])
        time.sleep(6)
        edges, mermaid = env.lock_graph()
        cyc = find_cycle(edges)
        ok = cyc is not None and set(cyc) == {191, 192}
        pend = make_proxy("127.0.0.1", C_PORT).get_state()["pending"]
        ok = ok and sorted(pend) == ["191", "192"]      # 两笔都没完成 = 挂起
        g = make_proxy("127.0.0.1", C_PORT).get_waitfor()
        ok = ok and set(g["cycle"]) == {191, 192}
        with open(os.path.join(env.dir, "waitfor.mermaid"), "w",
                  encoding="utf-8") as f:
            f.write(mermaid + "\n")
        report("T19a 交叉等待+检测off->死锁挂起(等待图成环)", ok,
               "cycle=%s pending=%s" % (cyc, pend))
    finally:
        env.stop_all()


def t19b_deadlock_detected():
    """同一死锁, 开启 CMH 探针检测(参与者侧) => 阻塞事务超时后发起探针,
    沿等待边跨节点转发, 回到发起者判定成环; 双检通过后按成本函数选受害者
    (tx191/tx192 写集相同 -> 并列取最年轻 tx192), cancel 使其 prepare 返回 No
    -> 按既有 ABORT 路径回滚 -> 释放锁 -> tx191 完成。"""
    env = Env("t19b")
    try:
        for pid in ("p1", "p2"):
            env.start_p(pid, extra=["--lock-mode", "blocking",
                                    "--lock-timeout", "30",
                                    "--lock-delay", "1.2",
                                    "--probe-detect", "on",
                                    "--probe-timeout", "0.6",
                                    "--peers", "p1:19001,p2:19002"])
        env.start_c(extra=["--deadlock-detect", "off"])   # 关掉集中式, 只靠探针
        submit_pair([(191, XFER_AB), (192, XFER_BA)])
        ok = wait_until(lambda: len(make_proxy("127.0.0.1", C_PORT)
                                    .get_state()["result"]) == 2, 40)
        res = make_proxy("127.0.0.1", C_PORT).get_state()["result"]
        d191 = res.get("191", {}).get("decision")
        d192 = res.get("192", {}).get("decision")
        # 成本函数按"写入/持锁/年龄"选受害者, 结果与两笔的相对启动时刻有关:
        # 因此不断言"哪一笔死", 只断言"恰好死一笔且另一笔完成", 再按存活者推导终值。
        ok = ok and {d191, d192} == {True, False}
        victim = 191 if d191 is False else 192
        survivor = 192 if victim == 191 else 191
        want_db = ({"p1": {"A": 50}, "p2": {"B": 150}} if survivor == 191
                   else {"p1": {"A": 130}, "p2": {"B": 70}})
        ok = ok and wait_until(lambda: env.dbs() == want_db, 10)
        lg = env.log_text("p1") + env.log_text("p2")
        for kw in ("发起探针", "转发探针", "环路确认", "成本矩阵", "选中受害者"):
            ok = ok and kw in lg
        # 两个节点可能同时检测到同一个环: 先到者取消受害者, 后到者的双检会发现
        # 边已消失并正确判为"幽灵死锁"放弃——这是期望行为, 不是误杀。
        if "双检未通过" in lg:
            ok = ok and "放弃" in lg
        errs = []
        ok = ok and env.check_atomic([191, 192], errs,
                                     expect={191: "COMMIT" if d191 else "ABORT",
                                             192: "COMMIT" if d192 else "ABORT"},
                                     data_layer=False)
        report("T19b CMH探针: 成环/双检/成本选受害者/回滚后另一笔完成", ok,
               "victim=%s survivor=%s %s" % (victim, survivor, errs))
    finally:
        env.stop_all()


def t20_phantom_double_check():
    """幽灵死锁防御的单元测试(不起进程): 双检发现任一边已消失/换代则放弃判定。"""
    from probe import verify_edges, choose_victim
    edges = [[192, 191, 7], [191, 192, 8]]
    alive = {(192, 191, 7): True, (191, 192, 8): True}
    ok = verify_edges(edges, lambda u, v, ve: alive[(u, v, ve)]) is True
    # 边消失 => 幽灵
    alive2 = {(192, 191, 7): True, (191, 192, 8): False}
    ok = ok and verify_edges(edges, lambda u, v, ve: alive2[(u, v, ve)]) is False
    # 版本换代(边被重建) => 也判幽灵
    stale = lambda u, v, ve, m={(192, 191, 7): True, (191, 192, 8): True}: \
        m[(u, v, ve)] and ve == 7
    ok = ok and verify_edges(edges, stale) is False
    # 成本函数: 写入少者优先; 并列取最年轻(最大 id)
    infos = {1: {"writes": 3, "locks": 1, "age": 2.0},
             2: {"writes": 1, "locks": 1, "age": 1.0}}
    ok = ok and choose_victim(infos) == 2
    infos2 = {5: {"writes": 2, "locks": 1, "age": 3.0},
              9: {"writes": 2, "locks": 1, "age": 1.0}}
    ok = ok and choose_victim(infos2) == 9
    report("T20 幽灵死锁双检+成本选受害者(单元)", ok, "")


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
       ("T15", t15_cost_comparison),
       ("T16", t16_parallel_disjoint),
       ("T17", t17_nowait_conflict),
       ("T18", t18_blocking_serialize),
       ("T19a", t19a_deadlock_undetected),
       ("T19b", t19b_deadlock_detected),
       ("T20", t20_phantom_double_check)]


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
