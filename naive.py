# -*- coding: utf-8 -*-
"""
naive.py —— 对照组: 无提交协议的"本地多次写"（加分项 6 对照实验）

刻意朴素的基线实现，与 2PC 的唯一区别就是"没有协议"：
  无 Prepare / 无投票 / 无决定日志 / 无恢复 / 无幂等。
按顺序对每个参与者发 apply_now（立即改数据+同步刷盘），写完即退出（一次性进程）。

崩溃注入点:
    after_first_apply = "写完第一个参与者、还没写第二个" 之间猝死
    => 留下不可恢复的部分更新（总量不守恒），见测试 T13。

用法:
    python naive.py --ops "p1:A-50;p2:B+50" [--failpoint after_first_apply]
"""
import argparse
import socket
import sys

from common import Failpoint, make_proxy, ops_brief, parse_ops, setup_logger


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ops", required=True)
    ap.add_argument("--participants", default="p1:19001,p2:19002")
    ap.add_argument("--failpoint", default="")
    a = ap.parse_args()
    socket.setdefaulttimeout(2.0)

    log = setup_logger("naive")
    fail = Failpoint(a.failpoint, log, "NaiveWriter")
    ops = parse_ops(a.ops)
    parts = []
    for item in a.participants.split(","):
        n, p = item.split(":")
        parts.append((n, int(p)))

    log.info("[NaiveWriter] 开始顺序直写(无Prepare/无决定日志/无恢复): %s",
             ops_brief(ops))
    applied = 0
    for name, port in parts:
        sub = [op for op in ops if op.get("node") == name]
        if not sub:
            continue
        make_proxy("127.0.0.1", port).apply_now(sub)
        applied += 1
        log.info("[NaiveWriter] %s 直写完成(已刷盘)", name)
        if applied == 1:
            fail.maybe("after_first_apply")   # 两次写之间猝死
    log.info("[NaiveWriter] 全部直写完成")


if __name__ == "__main__":
    main()
