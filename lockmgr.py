# -*- coding: utf-8 -*-
"""
lockmgr.py —— 参与者侧的进程级 per-key 锁表（分布式两阶段锁的本地部分）

职责单一：只管"谁持有哪个 key 的锁"与"谁在等"，不含 2PC 状态、不碰 WAL/db。
由 participant.Participant 持有；coordinator 的死锁检测器通过 RPC 读它的快照。

锁语义：
    ADD/PUT -> 排他 X, GET -> 共享 S; S 与 S 相容, 其余冲突
    加锁「全有或全无」：任一 key 冲突则释放本次已拿到的锁
    --lock-mode nowait : 冲突立即失败(调用方据此投 No)
    --lock-mode blocking: 等待释放, 可被 cancel() 取消, 受 --lock-timeout 约束
    加锁顺序 = 调用方给定的顺序(不排序) —— 排序加锁可预防死锁, 但那正是 T19 要演示的场景
"""
import threading
import time


class LockManager:
    def __init__(self, mode="nowait", timeout=5.0, log=None, tag=""):
        self.mode = mode
        self.timeout = timeout
        self.log = log
        self.tag = tag
        self.cond = threading.Condition()
        self.locks = {}      # key -> (tx, "X"|"S")
        self.waits = {}      # tx -> 正在等的 key
        self.cancelled = set()

    # -------------------------------------------------- 内部
    def _log(self, fmt, *args):
        if self.log:
            self.log.info(self.tag + fmt, *args)

    @staticmethod
    def _conflict(cur, mode):
        """cur=(holder_tx, held_mode); 共享锁之间不冲突, 其余都冲突。"""
        return not (cur[1] == "S" and mode == "S")

    # -------------------------------------------------- 对外
    def rebuild(self, held):
        """恢复时重建锁: held = {tx: [key, ...]}（来自 WAL 的 PREPARED 记录）。"""
        with self.cond:
            for tx, keys in held.items():
                for k in keys:
                    self.locks[k] = (tx, "X")

    def acquire(self, tx, need):
        """全有或全无地获取 need={key: mode}。返回 (ok, reason)。"""
        acquired = []
        with self.cond:
            for key, mode in need.items():
                deadline = time.time() + self.timeout
                while True:
                    cur = self.locks.get(key)
                    if cur is None or cur[0] == tx:
                        self.locks[key] = (tx, mode)
                        acquired.append(key)
                        break
                    if not self._conflict(cur, mode):      # 共享/共享
                        self.locks[key] = (tx, mode)
                        acquired.append(key)
                        break
                    if self.mode == "nowait":
                        for k in acquired:
                            self.locks.pop(k, None)
                        self.cond.notify_all()
                        self._log("加锁失败(key %s 由 tx-%03d 持有), nowait 立即投 No",
                                  key, cur[0])
                        return False, "key %s 被 tx-%03d 占用(nowait)" % (key, cur[0])
                    # blocking: 登记等待边并睡眠等待(不持 participant 的 mu)
                    self.waits[tx] = key
                    self._log("等待锁 key=%s, 当前由 tx-%03d 持有", key, cur[0])
                    self.cond.notify_all()
                    remain = deadline - time.time()
                    if remain <= 0:
                        self.waits.pop(tx, None)
                        for k in acquired:
                            self.locks.pop(k, None)
                        self.cond.notify_all()
                        self._log("等锁超时(%.1fs), 投 No", self.timeout)
                        return False, "等锁超时 %s" % key
                    self.cond.wait(min(0.2, remain))
                    if tx in self.cancelled:
                        self.waits.pop(tx, None)
                        for k in acquired:
                            self.locks.pop(k, None)
                        self.cond.notify_all()
                        self._log("被死锁检测取消, 释放已拿的锁并投 No")
                        return False, "被死锁检测取消"
        self.waits.pop(tx, None)
        return True, None

    def release(self, tx):
        """释放某事务持有的全部锁(commit/abort/prepare失败 都走这里)。"""
        with self.cond:
            keys = [k for k, v in self.locks.items() if v[0] == tx]
            for k in keys:
                del self.locks[k]
            self.waits.pop(tx, None)
            self.cond.notify_all()
            return keys

    def cancel(self, tx):
        """死锁检测选中受害者后调用: 让其阻塞中的 acquire 立即失败。"""
        with self.cond:
            self.cancelled.add(int(tx))
            self.cond.notify_all()

    def is_cancelled(self, tx):
        with self.cond:
            return int(tx) in self.cancelled

    def snapshot(self):
        """给死锁检测器/RPC 的快照: ([[key, tx, mode]], [[tx, key]])"""
        with self.cond:
            return ([[k, int(t), m] for k, (t, m) in self.locks.items()],
                    [[int(t), k] for t, k in self.waits.items()])