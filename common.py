# -*- coding: utf-8 -*-
"""
common.py —— 2PC 最小 MVP 的公共基础设施（全标准库，无第三方依赖）

包含：
  1. WAL        ：追加式事务日志（JSON lines），append 时 flush+fsync 保证落盘；
                  重放时忽略末尾半条记录（模拟"写日志中途断电"留下的撕裂记录）。
  2. Failpoint  ：故障注入。进程启动时带 --failpoint NAME，代码运行到
                  fail.maybe(NAME) 时立即 os._exit(9) 真崩溃（不等任何清理），
                  等价于参考实现(Go)里 StartServer(failpoint) + kill() 的作用。
  3. rpc_call   ：带截止时间的幂等重试 RPC。2PC 里 commit/prepare 都是幂等操作，
                  因此"一直重发到成功"是安全的恢复手段。
  4. save_json_atomic / load_json：数据文件原子写（写临时文件 + os.replace）。
  5. pre_execute：参与者"预执行"——只计算新值、绝不修改数据库，
                  余额会变负则投 No（对应参考实现 getPrepOp 的规则）。
"""
import json
import logging
import os
import socket
import sys
import threading
import time

# ---------------------------------------------------------------- 日志

def setup_logger(name, logfile=None):
    """同时输出到 stdout 和日志文件，方便作业要求'输出事务执行过程日志'。"""
    lg = logging.getLogger(name)
    lg.setLevel(logging.INFO)
    lg.propagate = False
    lg.handlers.clear()
    fmt = logging.Formatter("%(asctime)s.%(msecs)03d [%(name)s] %(message)s",
                            "%H:%M:%S")
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    lg.addHandler(sh)
    if logfile:
        fh = logging.FileHandler(logfile, encoding="utf-8")
        fh.setFormatter(fmt)
        lg.addHandler(fh)
    return lg

# ---------------------------------------------------------------- WAL

class WAL:
    """追加式事务日志。每条记录一行 JSON。

    写盘顺序是 2PC 正确性的核心：每次状态转换 *之前* 调用 append()，
    append 内部 flush + fsync，保证"日志先行"(write-ahead)。
    """

    def __init__(self, path):
        self.path = path
        self._lock = threading.Lock()

    def append(self, record):
        rec = dict(record)
        rec.setdefault("ts", round(time.time(), 3))
        line = json.dumps(rec, ensure_ascii=False) + "\n"
        with self._lock:
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())

    def replay(self):
        """重放日志。末尾解析失败的半条记录视为崩溃撕裂记录，直接丢弃。"""
        recs = []
        if not os.path.exists(self.path):
            return recs
        with open(self.path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    recs.append(json.loads(line))
                except json.JSONDecodeError:
                    break  # 撕裂的尾记录：后面的都不可能更完整
        return recs

# ---------------------------------------------------------------- 故障注入

class Failpoint:
    """--failpoint NAME：运行到 maybe(NAME) 时进程立即崩溃。

    注入点命名（与参考报告 shuotao.pdf §1.2.2 的 case 对应）：
      参与者: before_prepare_log / after_prepare_log /
              before_commit_log  / after_commit_log
      协调者: before_decision_log / after_decision_log
    """

    def __init__(self, name, log):
        self.name = name or ""
        self.log = log

    def maybe(self, point):
        if self.name == point:
            self.log.info("FAILPOINT: 在 %s 处注入崩溃, 进程立即退出", point)
            for h in self.log.handlers:
                h.flush()
            os._exit(9)

# ---------------------------------------------------------------- RPC 辅助

def make_proxy(host, port):
    import xmlrpc.client
    return xmlrpc.client.ServerProxy("http://%s:%d/" % (host, port),
                                     allow_none=True)

def rpc_call(proxy, method, args, deadline, log, interval=0.3):
    """幂等重试 RPC：失败(对端崩溃/未启动)就睡 interval 再试，直到 deadline。

    参考实现里 client.go 的 for !committed { call(...); sleep } 循环的等价物。
    """
    last = None
    while True:
        try:
            return getattr(proxy, method)(*args)
        except Exception as e:  # noqa: BLE001 —— 网络层任何异常都视为"对端暂不可用"
            last = e
            if time.time() > deadline:
                raise
            log.info("RPC %s 失败(%s), 0.3s 后重试", method, e.__class__.__name__)
            time.sleep(interval)

# ---------------------------------------------------------------- 持久化文件

def save_json_atomic(path, obj):
    """原子写：先写 .tmp 再 os.replace，崩溃时不会留下半个文件。"""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)

def load_json(path, default):
    if not os.path.exists(path):
        return default
    with open(path, encoding="utf-8-sig") as f:  # utf-8-sig: 容忍带 BOM 的文件
        return json.load(f)

# ---------------------------------------------------------------- 事务操作语义

def pre_execute(db, ops):
    """预执行：只算不写。返回 (ok, writes, reads, reason)。

    ops 形如 [{"type":"ADD","key":"A","delta":-50},
              {"type":"PUT","key":"C","value":7},
              {"type":"GET","key":"A"}]
    规则（同参考实现 getPrepOp）：ADD 后值为负 => 投 No；
    writes 里存的是"提交时才落库的绝对新值"，因此恢复时重放 writes 是幂等的。
    """
    writes, reads = {}, {}
    for op in ops:
        t, k = op["type"], op["key"]
        cur = db.get(k, 0)
        if t == "GET":
            reads[k] = cur
        elif t == "PUT":
            writes[k] = op["value"]
        elif t == "ADD":
            v = cur + op["delta"]
            if v < 0:
                return False, {}, {}, "key %s 预执行后为 %d (<0), 投 No" % (k, v)
            writes[k] = v
        else:
            return False, {}, {}, "不支持的操作类型 %s" % t
    return True, writes, reads, "ok"
