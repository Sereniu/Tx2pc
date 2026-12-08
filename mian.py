# -*- coding: utf-8 -*-
"""
mian.py —— 客户端脚本（文件名沿用你的命名, 想改叫 client.py 也可以）

职责只有一个：把事务提交给协调者；RPC 失败时携带 *同一个 tx_id* 重试
（作业第 8 条：客户端可安全重试，协调者按 tx_id 幂等去重，不会重复扣款）。

用法示例（账户 A 在 p1、B 在 p2 的转账）:
    python mian.py --tx 1 --ops "p1:A-50;p2:B+50"
    python mian.py --tx 1 --retry 5        # 同 tx_id 再交一次 => 返回缓存结果

--ops 支持两种写法:
    简写 DSL(推荐, 不含引号、跨 shell 安全): 分号分隔, 每项 node:KEY op VAL
        + / -  => ADD (delta=±VAL)     = => PUT      ? => GET
        例: "p1:A-50;p2:B+50;p1:C=7;p1:A?"
    或完整 JSON 数组: '[{"node":"p1","type":"ADD","key":"A","delta":-50}]'
"""
import argparse
import json
import re
import socket
import sys
import time

from common import make_proxy

_DSL = re.compile(r"^([A-Za-z0-9_]+):([A-Za-z0-9_]+)([+\-=?])(.*)$")


def parse_ops(s):
    s = s.strip()
    if s.startswith("["):
        return json.loads(s)
    ops = []
    for item in s.split(";"):
        item = item.strip()
        if not item:
            continue
        m = _DSL.match(item)
        if not m:
            raise SystemExit("无法解析的操作: %r (形如 p1:A-50 / p1:C=7 / p1:A?)"
                             % item)
        node, key, op, val = m.groups()
        if op in "+-":
            ops.append({"node": node, "type": "ADD", "key": key,
                        "delta": (1 if op == "+" else -1) * int(val)})
        elif op == "=":
            ops.append({"node": node, "type": "PUT", "key": key,
                        "value": int(val)})
        else:
            ops.append({"node": node, "type": "GET", "key": key})
    return ops


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tx", type=int, required=True, help="事务 id(重试必须复用)")
    ap.add_argument("--ops", required=True,
                    help='简写 "p1:A-50;p2:B+50" 或 JSON 数组, 见文件头注释')
    ap.add_argument("--coord-port", type=int, default=9000)
    ap.add_argument("--retry", type=int, default=5, help="RPC 失败时的重试次数")
    a = ap.parse_args()
    socket.setdefaulttimeout(2.0)

    ops = parse_ops(a.ops)
    proxy = make_proxy("127.0.0.1", a.coord_port)
    for i in range(a.retry + 1):
        try:
            res = proxy.submit(a.tx, ops)
            print("tx=%d 结果: %s" % (a.tx, json.dumps(res, ensure_ascii=False)))
            return 0 if res.get("ok") else 1
        except Exception as e:  # noqa: BLE001
            print("第 %d 次提交失败(%s), 携带同一 tx_id=%d 重试..."
                  % (i + 1, e.__class__.__name__, a.tx))
            time.sleep(1.0)
    print("提交失败: 重试耗尽", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
