# -*- coding: utf-8 -*-
"""
probe.py —— CMH(Chandy-Misra-Haas) 边缘追逐探针式分布式死锁检测（加分项 4）

四阶段：
    Suspect     等待超过 --probe-timeout 的阻塞事务发起探针，并**每 timeout 重发一次**
                （CMH 完成性要求：只要还阻塞，就持续发起，直到解锁或被取消）
    Propagation 收到探针的节点查本地等待边继续下探；本节点查不到该事务的等待边时
                **广播给其他参与者**（取代路由表，2~3 节点下多 1 次 RPC 而已）
    Cycle       探针回到发起者 => 疑似成环；path 记录走过的边与版本号，hop 上限防风暴
    DoubleCheck 逐边 RPC 复核"这条边是否仍是探针看到的那一条"（版本号比对），
                任一边消失/换代 => 幽灵死锁, 放弃本次判定

受害者选择（简化成本函数，字典序取最小）：
    (写入 key 数, 当前持锁数, -开始时间)  —— 对应题面"已写入数据最少/持锁最少"，并列取最年轻
    日志打印成本矩阵，供报告使用。

与 2PC 的衔接：选中受害者后向各参与者广播 cancel_tx(victim)，
其阻塞中的 prepare 返回 No，协调者按既有 vote-No 路径 ABORT，锁随之释放——不需要新协议消息。

探针消息（CMH 的 (i,k,j) 三元组在本实现中表达为 (initiator, dest, path)）：
    {"initiator": i, "dest": 当前被追问的事务, "hop": n, "path": [[u, v, ver], ...]}
"""
import threading
import time

from common import make_proxy


# ---------------------------------------------------------------- 纯函数（可单测）

def verify_edges(edges, query):
    """双检：edges=[[u, v, ver], ...]；query(u, v, ver)->bool。
    任一边不再激活 => 返回 False（幽灵死锁）。"""
    for u, v, ver in edges:
        if not query(u, v, ver):
            return False
    return True


def tx_cost(info):
    """单事务代价元组，字典序最小者优先回滚。
    (写入 key 数, 持锁数, 事务年龄) —— 题面"已写入数据最少/持锁最少"优先，
    并列时年龄最小者（最年轻、投入最少）先回滚。"""
    return (info.get("writes", 0), info.get("locks", 0), info.get("age", 0.0))


def choose_victim(infos):
    """infos: {tx: 汇总指标} -> 受害者 tx（代价最小；并列取 tx id 最大/最年轻）。"""
    return sorted(infos, key=lambda t: (tx_cost(infos[t]), -t))[0]


def cycle_mermaid(edges, tag=""):
    lines = ["graph LR"]
    for u, v, _ in edges:
        lines.append("  tx%s --> tx%s" % (u, v))
    return "\n".join(lines)


# ---------------------------------------------------------------- 探针节点

class ProbeDetector:
    def __init__(self, pid, port_of, lm, log, tag,
                 timeout=0.6, max_hop=8, interval=0.2):
        self.pid = pid
        self.port_of = port_of            # {name: port}
        self.lm = lm
        self.log = log
        self.tag = tag
        self.timeout = timeout
        self.max_hop = max_hop
        self.visited = set()              # (initiator, dest) 去重
        self._threads = {}
        self._stop = threading.Event()
        self.stats = {"sent": 0, "recv": 0, "dropped_hop": 0, "phantom": 0,
                      "cycles": 0}

    # ------------------------------------------------ 工具
    def _rpc(self, name, method, *args):
        return getattr(make_proxy("127.0.0.1", self.port_of[name]), method)(*args)

    def _others(self):
        return [n for n in self.port_of if n != self.pid]

    # ------------------------------------------------ Suspect: 周期重发
    def on_wait(self, tx, holder):
        """锁管理器进入等待时回调：超时后周期发起探针，直到该事务不再等待。"""
        if tx in self._threads:
            return
        t = threading.Thread(target=self._probe_loop, args=(tx, holder),
                             daemon=True)
        self._threads[tx] = t
        t.start()

    def _still_waiting(self, tx):
        return tx in self.lm.waits

    def _probe_loop(self, tx, holder):
        try:
            while not self._stop.is_set():
                time.sleep(self.timeout)
                if not self._still_waiting(tx):
                    return
                w = self.lm.waits.get(tx)
                if not w:
                    return
                edge = [tx, w["holder"], w["ver"]]
                self.log.info("%s发起探针: initiator=tx-%03d dest=tx-%03d (等待 %.1fs)",
                              self.tag, tx, w["holder"], self.timeout)
                self._send(tx, w["holder"], 0, [edge])
        finally:
            self._threads.pop(tx, None)

    def _send(self, initiator, dest, hop, path):
        self.stats["sent"] += 1
        msg = {"initiator": int(initiator), "dest": int(dest),
               "hop": int(hop), "path": [[int(u), int(v), int(ver)]
                                         for u, v, ver in path]}
        # 先问本节点(可能 dest 就在本节点等待), 再广播其他节点
        self.handle(msg)
        for n in self._others():
            try:
                self._rpc(n, "handle_probe", msg)
            except Exception as e:  # noqa: BLE001 —— 分区/丢包: 放弃本轮, 下次重发
                self.log.info("%s探针投递 %s 失败(%s), 放弃本轮",
                              self.tag, n, e.__class__.__name__)

    # ------------------------------------------------ Propagation / Cycle
    def handle(self, probe):
        i = int(probe["initiator"])
        dest = int(probe["dest"])
        hop = int(probe.get("hop", 0))
        path = [tuple(e) for e in probe.get("path", [])]
        self.stats["recv"] += 1

        if hop > self.max_hop:
            self.stats["dropped_hop"] += 1
            self.log.info("%s丢弃探针: hop=%d 超过上限 %d (initiator=tx-%03d)",
                          self.tag, hop, self.max_hop, i)
            return
        if (i, dest) in self.visited:
            return
        self.visited.add((i, dest))

        if dest == i:
            self.stats["cycles"] += 1
            self.log.info("%s环路确认: 探针回到发起者 tx-%03d, 路径 %s", self.tag, i,
                          " -> ".join("tx-%03d" % u for u, _, _ in path))
            self.log.info("%s等待图:\n%s", self.tag, cycle_mermaid(path))
            if verify_edges(path, self._query_edge):
                self._resolve(i, path)
            else:
                self.stats["phantom"] += 1
                self.log.info("%s双检未通过: 等待边已消失/换代, 判定幽灵死锁, 放弃",
                              self.tag)
            return

        w = self.lm.waits.get(dest)
        if w:   # 本节点知道 dest 在等谁 => 继续下探
            nxt = int(w["holder"])
            new_path = path + [(dest, nxt, int(w["ver"]))]
            self.log.info("%s转发探针: tx-%03d -> tx-%03d (hop=%d)",
                          self.tag, dest, nxt, hop + 1)
            self.handle({"initiator": i, "dest": nxt, "hop": hop + 1,
                         "path": [[u, v, ver] for u, v, ver in new_path]})
        else:   # 本节点不知道 dest 的等待边: 交给其他节点
            self.log.info("%s本节点无 tx-%03d 的等待边, 广播追问 (hop=%d)",
                          self.tag, dest, hop + 1)
            msg = {"initiator": i, "dest": dest, "hop": hop + 1,
                   "path": [[u, v, ver] for u, v, ver in path]}
            for n in self._others():
                try:
                    self._rpc(n, "handle_probe", msg)
                except Exception:  # noqa: BLE001
                    pass

    # ------------------------------------------------ Double check / 受害者
    def _query_edge(self, u, v, ver):
        """双检: 是否存在某个节点报告"u 仍因 v 而等待(版本一致)"。"""
        for name in self.port_of:
            try:
                if self._rpc(name, "is_still_waiting", u, v, ver):
                    return True
            except Exception:  # noqa: BLE001 —— 查询失败按"该边不可证"处理
                continue
        return False

    def _collect_info(self, txs):
        infos = {}
        for tx in txs:
            agg = {"writes": 0, "locks": 0, "age": 0.0}
            for name in self.port_of:
                try:
                    info = self._rpc(name, "get_tx_info", tx)
                except Exception:  # noqa: BLE001
                    continue
                agg["writes"] += info.get("writes", 0)
                agg["locks"] += info.get("locks", 0)
                agg["age"] = max(agg["age"], info.get("age", 0.0))
            infos[tx] = agg
        return infos

    def _resolve(self, initiator, path):
        txs = sorted({u for u, _, _ in path} | {initiator})
        infos = self._collect_info(txs)
        victim = choose_victim(infos)
        self.log.info("%s成本矩阵: %s", self.tag,
                      " | ".join("tx-%03d(writes=%d,locks=%d,age=%.1fs)"
                                 % (t, infos[t]["writes"], infos[t]["locks"],
                                    infos[t]["age"]) for t in txs))
        self.log.info("%s选中受害者 tx-%03d(写入最少/持锁最少/最年轻), 广播取消",
                      self.tag, victim)
        for name in self.port_of:
            try:
                self._rpc(name, "cancel_tx", victim)
            except Exception:  # noqa: BLE001
                pass

    # ------------------------------------------------ 清理
    def forget(self, tx):
        """事务释放锁/中止时清理其相关去重标记（主清理手段，防止标记泄漏）。"""
        self.visited = {k for k in self.visited if k[0] != tx}