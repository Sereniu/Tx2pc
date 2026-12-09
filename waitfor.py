# -*- coding: utf-8 -*-
"""
waitfor.py —— 等待图构建、环检测与死锁检测器（加分项 4）

纯粹图论 + 一个轮询线程，与 2PC 协议解耦：
    build_waitfor()  由各参与者的锁快照汇总成全局等待图(边 = tx 等 holder)
    find_cycle()     DFS 找环（等待图的环 == 死锁）
    DeadlockDetector 协调者后台线程: 周期收集 -> 出图(mermaid) -> 找环 -> 选受害者 -> 通知取消

受害者选择：环上最大 tx id（简单、确定、可复现）；工程上可换成"持锁最少/最早开始"。

为什么"取消"不需要新协议消息：让受害者的 prepare 返回 No 即可，协调者随后按既有的
voted-No 路径走 ABORT 广播，锁随之释放。
"""
import os
import threading
import time

from common import make_proxy


def build_waitfor(lock_reports, wait_reports):
    """由各参与者视图构建全局等待图。

    lock_reports: [(pid, [[key, tx, mode], ...])]  某参与者上 key 被谁持有
    wait_reports: [(pid, [[tx, key], ...])]        某事务在该参与者上等哪个 key
    返回 (edges{tx: {holder: 标签}}, mermaid 文本)
    """
    edges = {}
    for pid, waits in wait_reports:
        held = {}
        for p, locks in lock_reports:
            if p == pid:
                for key, tx, mode in locks:
                    held.setdefault(key, []).append((int(tx), mode))
        for row in waits:
            # waits 行: [tx, key] (旧) 或 [tx, key, holder, ver] (带版本)
            tx, key = int(row[0]), row[1]
            holder = int(row[2]) if len(row) > 2 else None
            if holder is None:
                cands = held.get(key) or []
                holder = cands[0][0] if cands else None
            if holder is not None and holder != tx:
                edges.setdefault(tx, {})[holder] = "等 %s@%s" % (key, pid)
    lines = ["graph LR"]
    for a, outs in edges.items():
        for b, lab in outs.items():
            lines.append("  tx%s -->|%s| tx%s" % (a, lab, b))
    if len(lines) == 1:
        lines.append("  none[无等待边：未发生锁等待]")
    return edges, "\n".join(lines)


def find_cycle(edges):
    """DFS 找环。返回环上节点列表，无环返回 None。"""
    color, stack = {}, []

    def dfs(u):
        color[u] = 1
        stack.append(u)
        for v in edges.get(u, {}):
            if color.get(v) == 1:
                return stack[stack.index(v):]
            if color.get(v, 0) == 0:
                r = dfs(v)
                if r:
                    return r
        color[u] = 2
        stack.pop()
        return None

    for u in list(edges):
        if color.get(u, 0) == 0:
            r = dfs(u)
            if r:
                return r
    return None


class DeadlockDetector(threading.Thread):
    def __init__(self, participants, log, tag, datadir, interval=0.3):
        super().__init__(daemon=True)
        self.participants = participants   # [(name, port), ...]
        self.log = log
        self.tag = tag
        self.datadir = datadir
        self.interval = interval
        self.cancelled = set()

    # -------------------------------------------------- 收集/出图
    def collect(self):
        lock_reports, wait_reports = [], []
        for name, port in self.participants:
            try:
                px = make_proxy("127.0.0.1", port)
                lock_reports.append((name, px.get_locks()))
                wait_reports.append((name, px.get_waits()))
            except Exception:  # noqa: BLE001 —— 对端暂不可用则本轮少一个视图
                continue
        return build_waitfor(lock_reports, wait_reports)

    def snapshot(self):
        """给 RPC/测试用: (mermaid 文本, 环或空列表)"""
        edges, mermaid = self.collect()
        return mermaid, (find_cycle(edges) or [])

    # -------------------------------------------------- 主循环
    def run(self):
        while True:
            time.sleep(self.interval)
            try:
                self.detect_once()
            except Exception as e:  # noqa: BLE001
                self.log.info("%s死锁检测异常: %s", self.tag, e)

    def detect_once(self):
        edges, mermaid = self.collect()
        cyc = find_cycle(edges)
        if not cyc:
            return None
        victim = max(cyc)
        if victim in self.cancelled:
            return None
        self.cancelled.add(victim)
        path = os.path.join(self.datadir, "waitfor-tx-%03d.mermaid" % victim)
        with open(path, "w", encoding="utf-8") as f:
            f.write(mermaid + "\n")
        self.log.info("%s等待图:\n%s", self.tag, mermaid)
        self.log.info("%s检测到死锁环: %s (图已存 %s)", self.tag,
                      " -> ".join("tx-%03d" % t for t in cyc + [cyc[0]]),
                      os.path.basename(path))
        self.log.info("%s选择受害者 tx-%03d(环上最大 id), 通知各参与者取消",
                      self.tag, victim)
        for name, port in self.participants:
            try:
                make_proxy("127.0.0.1", port).cancel_tx(victim)
            except Exception:  # noqa: BLE001
                pass
        return cyc