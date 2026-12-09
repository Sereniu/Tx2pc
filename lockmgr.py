# -*- coding: utf-8 -*-
"""
lockmgr.py —— 参与者侧的进程级 per-key 锁表（分布式两阶段锁的本地部分）

职责单一：只管"谁持有哪个 key 的锁"与"谁在等"，不含 2PC 状态、不碰 WAL/db。

锁语义：
    ADD/PUT -> 排他 X, GET -> 共享 S; 一把 key 的 S 锁可以有多个持有者
    加锁「全有或全无」：任一 key 冲突则释放本次已拿到的锁
    --lock-mode nowait : 冲突立即失败(调用方据此投 No)
    --lock-mode blocking: 等待释放, 可被 cancel() 取消, 受 --lock-timeout 约束
    加锁顺序 = 调用方给定的顺序(不排序) —— 排序加锁可预防死锁, 但那正是 T19 要演示的场景

等待边与版本号（供 CMH 探针双检）：
    waits[tx] = {"key": k, "holder": holder_tx, "ver": v}
    ver 由同一把 cond 下的单调计数器分配，**与等待边在同一个临界区内原子更新**，
    离开临界区后不会被撕裂；双检查到版本不符即判定"边已换代"（幽灵死锁）。
"""
import threading
import time


class LockManager:
    def __init__(self, mode="nowait", timeout=5.0, log=None, tag="",
                 on_wait=None):
        self.mode = mode
        self.timeout = timeout
        self.log = log
        self.tag = tag
        self.on_wait = on_wait          # 进入等待时回调(tx, holder): 触发探针定时器
        self.cond = threading.Condition()
        self.locks = {}      # key -> {"mode": "X"|"S", "owners": set(tx)}
        self.waits = {}      # tx -> {"key","holder","ver"}
        self.cancelled = set()
        self._ver = 0

    # -------------------------------------------------- 内部
    def _log(self, fmt, *args):
        if self.log:
            self.log.info(self.tag + fmt, *args)

    @staticmethod
    def _compatible(entry, mode):
        return entry["mode"] == "S" and mode == "S"

    # -------------------------------------------------- 对外
    def rebuild(self, held):
        """恢复时重建锁: held = {tx: {key: mode}}（来自 WAL 的 PREPARED 记录）。
        保留原 S/X 模式，避免恢复后一律降级成 X 而把并发度打掉。"""
        with self.cond:
            for tx, keys in held.items():
                for k, m in keys.items():
                    e = self.locks.get(k)
                    if e is None:
                        self.locks[k] = {"mode": m, "owners": {tx}}
                    else:
                        e["owners"].add(tx)
                        if m == "X" or e["mode"] == "X":
                            e["mode"] = "X"

    def acquire(self, tx, need):
        """全有或全无地获取 need={key: mode}。返回 (ok, reason)。"""
        acquired = []
        with self.cond:
            for key, mode in need.items():
                deadline = time.time() + self.timeout
                while True:
                    e = self.locks.get(key)
                    if e is None:
                        self.locks[key] = {"mode": mode, "owners": {tx}}
                        acquired.append(key)
                        break
                    if tx in e["owners"]:               # 已持有
                        if e["mode"] == "X" or mode == "S":
                            break
                        if len(e["owners"]) == 1:       # S -> X 升级
                            e["mode"] = "X"
                            break
                    elif self._compatible(e, mode):     # S 与 S 相容
                        e["owners"].add(tx)
                        acquired.append(key)
                        break
                    # ---- 冲突 ----
                    holder = next(iter(e["owners"]))
                    if self.mode == "nowait":
                        for k in acquired:
                            self._drop(k, tx)
                        self.cond.notify_all()
                        self._log("加锁失败(key %s 由 tx-%03d 持有), nowait 立即投 No",
                                  key, holder)
                        return False, "key %s 被 tx-%03d 占用(nowait)" % (key, holder)
                    # blocking: 原子登记等待边(含版本号), 再等待唤醒(不持 participant 的 mu)
                    self._ver += 1
                    self.waits[tx] = {"key": key, "holder": holder,
                                      "ver": self._ver}
                    self._log("等待锁 key=%s, 当前由 tx-%03d 持有 (ver=%d)",
                              key, holder, self._ver)
                    self.cond.notify_all()
                    if self.on_wait:
                        self.on_wait(tx, holder)
                    remain = deadline - time.time()
                    if remain <= 0:
                        self.waits.pop(tx, None)
                        for k in acquired:
                            self._drop(k, tx)
                        self.cond.notify_all()
                        self._log("等锁超时(%.1fs), 投 No", self.timeout)
                        return False, "等锁超时 %s" % key
                    self.cond.wait(remain)              # 精确等待: 释放/取消时 notify 唤醒
                    if tx in self.cancelled:
                        self.waits.pop(tx, None)
                        for k in acquired:
                            self._drop(k, tx)
                        self.cond.notify_all()
                        self._log("被死锁检测取消, 释放已拿的锁并投 No")
                        return False, "被死锁检测取消"
        self.waits.pop(tx, None)
        return True, None

    def _drop(self, key, tx):
        e = self.locks.get(key)
        if not e:
            return
        e["owners"].discard(tx)
        if not e["owners"]:
            del self.locks[key]

    def release(self, tx):
        """释放某事务持有的全部锁(commit/abort/prepare失败 都走这里)。"""
        with self.cond:
            freed = [k for k, e in self.locks.items() if tx in e["owners"]]
            for k in freed:
                self._drop(k, tx)
            self.waits.pop(tx, None)
            self.cancelled.discard(tx)
            self.cond.notify_all()
            return freed

    def cancel(self, tx):
        """死锁检测选中受害者后调用: 让其阻塞中的 acquire 立即失败。"""
        with self.cond:
            self.cancelled.add(int(tx))
            self.cond.notify_all()

    def is_cancelled(self, tx):
        with self.cond:
            return int(tx) in self.cancelled

    def is_still_waiting(self, waiter, holder, ver=None):
        """双检用: waiter 此刻是否仍因持锁者 holder 而等待(且版本一致)。"""
        with self.cond:
            w = self.waits.get(int(waiter))
            if not w or w["holder"] != int(holder):
                return False
            return ver is None or int(w["ver"]) == int(ver)

    def lock_count(self, tx):
        with self.cond:
            return sum(1 for e in self.locks.values() if tx in e["owners"])

    def snapshot(self):
        """给死锁检测器/RPC 的快照:
        ([[key, tx, mode], ...], [[tx, key, holder, ver], ...])"""
        with self.cond:
            locks = [[k, int(t), e["mode"]]
                     for k, e in self.locks.items() for t in e["owners"]]
            waits = [[int(t), w["key"], int(w["holder"]), int(w["ver"])]
                     for t, w in self.waits.items()]
            return locks, waits