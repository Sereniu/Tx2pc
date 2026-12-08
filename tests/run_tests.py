# -*- coding: utf-8 -*-
"""
run_tests.py —— 一键自动化测试 + 故障注入（作业第 6 / 9 / 10 条）

场景表（failpoint 命名对齐参考报告 shuotao.pdf §1.2.2）：
  T1  全 Yes                -> 所有参与者 COMMITTED, db 更新
  T2  至少一个 No           -> 所有参与者 ABORTED, db 不变
  T3a 参与者 写prepare日志后、回投票前崩 (after_prepare_log)
  T3b 参与者 回投票后、收决定前崩        (外部 kill)
      -> 重启后仍 PREPARED, 协调者重试 prepare 得缓存投票, 最终一致
  T4a 协调者 收齐投票、写决定日志前崩    (before_decision_log)
  T4b 协调者 写决定日志后、广播前崩      (after_decision_log)
      -> 重启协调者后按 WAL 续跑, 参与者最终状态一致
  T5  阻塞复现: T4b 崩后不重启协调者 -> 参与者停在 PREPARED 干等(日志留证)
  T6  客户端同 tx_id 重复提交 -> 只执行一次, 不重复扣款
  每个场景结束额外做原子性不变量检查: 不允许一边 COMMITTED 一边 ABORTED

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

    def _popen(self, key, args):
        out = open(os.path.join(self.dir, key + ".out"), "ab")
        p = subprocess.Popen([sys.executable] + args, cwd=ROOT,
                             stdout=out, stderr=subprocess.STDOUT)
        self.procs[key + "#%d" % len(self.procs)] = p
        return p

    def start_p(self, pid, failpoint=""):
        dd = os.path.join(self.dir, pid)
        os.makedirs(dd, exist_ok=True)
        dbp = os.path.join(dd, "db.json")
        if not os.path.exists(dbp):          # 重启时不覆盖已有数据
            save_json_atomic(dbp, INIT_DB[pid])
        args = ["participant.py", "--id", pid, "--port", str(P_PORTS[pid]),
                "--datadir", dd]
        if failpoint:
            args += ["--failpoint", failpoint]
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

    def check_atomic(self, txs, log):
        """原子性不变量: 同一 tx 不允许一边 COMMITTED 一边 ABORTED。"""
        st = {}
        for pid in P_PORTS:
            per = {}
            for rec in WAL(os.path.join(self.dir, pid, pid + ".wal")).replay():
                per[rec["tx"]] = rec["state"]
            st[pid] = per
        ok = True
        for tx in txs:
            pair = {st["p1"].get(tx), st["p2"].get(tx)}
            if pair == {"COMMITTED", "ABORTED"}:
                log.append("原子性被破坏: tx=%s p1=%s p2=%s"
                           % (tx, st["p1"].get(tx), st["p2"].get(tx)))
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


# ---------------------------------------------------------------- 场景

def t1_all_yes():
    env = Env("t1")
    try:
        env.start_p("p1"); env.start_p("p2"); env.start_c()
        res = make_proxy("127.0.0.1", C_PORT).submit(1, TRANSFER)
        ok = res.get("ok") and res.get("decision") is True
        ok = ok and env.phases(1) == {"p1": "COMMITTED", "p2": "COMMITTED"}
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        ok = ok and env.check_atomic([1], [])
        report("T1 全Yes->全Commit", ok, "res=%s db=%s" % (res, env.dbs()))
    finally:
        env.stop_all()


def t2_one_no():
    env = Env("t2")
    try:
        env.start_p("p1"); env.start_p("p2"); env.start_c()
        res = make_proxy("127.0.0.1", C_PORT).submit(2, OVERDRAW)
        ok = res.get("ok") and res.get("decision") is False
        ok = ok and env.phases(2) == {"p1": "ABORTED", "p2": "ABORTED"}
        ok = ok and env.dbs() == {"p1": {"A": 100}, "p2": {"B": 100}}
        errs = []
        ok = ok and env.check_atomic([2], errs)
        report("T2 有No->全Abort", ok, "res=%s db=%s %s" % (res, env.dbs(), errs))
    finally:
        env.stop_all()


def t3a_participant_crash_at_failpoint():
    """p2 在 写prepare日志后、回投票前 真崩溃; 重启后靠 WAL 恢复并返回缓存投票。"""
    env = Env("t3a")
    try:
        env.start_p("p1")
        env.start_p("p2", failpoint="after_prepare_log")
        env.start_c()
        t, box = env.submit_async(3, TRANSFER)
        assert wait_until(lambda: env.pproc("p2").poll() is not None, 15), \
            "p2 未按 failpoint 崩溃"
        time.sleep(0.5)
        env.start_p("p2")                         # 重启(不带 failpoint)
        t.join(30)
        ok = box.get("res", {}).get("decision") is True
        ok = ok and env.phases(3) == {"p1": "COMMITTED", "p2": "COMMITTED"}
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        lg = env.log_text("p2")
        ok = ok and "PREPARED" in lg and ("阻塞等待" in lg or "重复请求" in lg)
        errs = []
        ok = ok and env.check_atomic([3], errs)
        report("T3a 参与者写prepare日志后崩->重启恢复一致", ok,
               "res=%s %s" % (box, errs))
    finally:
        env.stop_all()


def t3b_participant_killed_while_prepared():
    """协调者冻在 收齐投票后(before_decision_log), 此时外部 kill 已投票的 p2
    (=参与者在 Prepare 后、收到最终决定前故障); 先重启 p2 再重启协调者。"""
    env = Env("t3b")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="before_decision_log")
        t, box = env.submit_async(3, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15)
        assert wait_until(lambda: env.phases(3) ==
                          {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        env.pproc("p2").terminate(); env.pproc("p2").wait(timeout=5)
        time.sleep(0.5)
        env.start_p("p2")                         # 参与者先恢复: 应停在 PREPARED
        assert wait_until(lambda: "阻塞等待" in env.log_text("p2"), 10)
        env.start_c()                             # 再恢复协调者: 重发prepare->决定->广播
        t.join(5)
        ok = wait_until(lambda: env.phases(3) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        errs = []
        ok = ok and env.check_atomic([3], errs)
        report("T3b 参与者Prepare后收决定前被kill->双重启后一致", ok,
               "submit_err=%s %s" % (box.get("err"), errs))
    finally:
        env.stop_all()


def t4_coordinator_crash(failpoint, tag):
    env = Env("t4" + tag)
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint=failpoint)
        t, box = env.submit_async(4, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15), \
            "协调者未按 failpoint 崩溃"
        t.join(5)
        ok_pre = wait_until(lambda: env.phases(4) ==
                            {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        env.start_c()                             # 重启协调者, 按 WAL 续跑
        ok = wait_until(lambda: env.phases(4) ==
                        {"p1": "COMMITTED", "p2": "COMMITTED"}, 30)
        ok = ok_pre and ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}
        errs = []
        ok = ok and env.check_atomic([4], errs)
        report("T4%s 协调者发决定%s崩->重启按WAL续跑" % (tag, "前" if tag == "a" else "后"),
               ok, "submit_err=%s %s" % (box.get("err"), errs))
    finally:
        env.stop_all()


def t5_blocking():
    env = Env("t5")
    try:
        env.start_p("p1"); env.start_p("p2")
        env.start_c(failpoint="after_decision_log")
        t, box = env.submit_async(5, TRANSFER)
        assert wait_until(lambda: env.cproc().poll() is not None, 15)
        t.join(5)
        ok = wait_until(lambda: env.phases(5) ==
                        {"p1": "PREPARED", "p2": "PREPARED"}, 10)
        # 协调者保持死亡时重启 p1: 恢复后应停在 PREPARED 并留下阻塞日志
        env.pproc("p1").terminate(); env.pproc("p1").wait(timeout=5)
        env.start_p("p1")
        ok = ok and wait_until(lambda: "阻塞等待协调者重发决定" in
                               env.log_text("p1"), 10)
        time.sleep(3)                             # 协调者仍然死亡
        st = env.phases(5)
        ok = ok and st == {"p1": "PREPARED", "p2": "PREPARED"}
        lg = env.log_text("p1")
        ok = ok and "阻塞等待协调者重发决定" in lg
        errs = []
        ok = ok and env.check_atomic([5], errs)
        report("T5 阻塞复现: 协调者死+参与者PREPARED->无限等待", ok,
               "phases=%s %s" % (st, errs))
    finally:
        env.stop_all()


def t6_dup_submit():
    env = Env("t6")
    try:
        env.start_p("p1"); env.start_p("p2"); env.start_c()
        c = make_proxy("127.0.0.1", C_PORT)
        r1 = c.submit(6, TRANSFER)
        r2 = c.submit(6, TRANSFER)                # 同 tx_id 再交一次
        ok = r1 == r2 and r1.get("decision") is True
        ok = ok and env.dbs() == {"p1": {"A": 50}, "p2": {"B": 150}}  # 只扣一次
        ok = ok and "重复提交" in env.log_text("coord")
        errs = []
        ok = ok and env.check_atomic([6], errs)
        report("T6 同tx_id重复提交->幂等只执行一次", ok, "r1=%s r2=%s %s" % (r1, r2, errs))
    finally:
        env.stop_all()


ALL = [("T1", t1_all_yes),
       ("T2", t2_one_no),
       ("T3a", t3a_participant_crash_at_failpoint),
       ("T3b", t3b_participant_killed_while_prepared),
       ("T4a", lambda: t4_coordinator_crash("before_decision_log", "a")),
       ("T4b", lambda: t4_coordinator_crash("after_decision_log", "b")),
       ("T5", t5_blocking),
       ("T6", t6_dup_submit)]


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
