"""Python 侧进程内 unary 压测工具，输出与 Go benchmark 同格式单行 JSON。

用法：
  python benchmark.py --duration 5 --concurrency 32
  python benchmark.py --requests 100000 --concurrency 32
"""
import argparse
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from echo_pb2 import EchoReq, EchoResp
from racerpc import client as cli_mod
from racerpc import server as srv_mod

SERVICE_KEY = "default/com.meepio.middleware.rpc.example.api.EchoService:1.0.0"


class _EchoHandler(srv_mod.Handler):
    def handle(self, param_types, param_bytes):
        req = EchoReq()
        req.ParseFromString(param_bytes[0])
        return EchoResp(message=req.message, **{"from": "py-server"})


def percentile(sorted_list, p):
    if not sorted_list:
        return 0
    idx = (len(sorted_list) * p) // 100
    if idx >= len(sorted_list):
        idx = len(sorted_list) - 1
    return sorted_list[idx]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=float, default=5.0, help="压测秒数；>0 按时长跑")
    ap.add_argument("--requests", type=int, default=0, help="总请求数；>0 按数量跑")
    ap.add_argument("--concurrency", type=int, default=32)
    ap.add_argument("--message", default="hi")
    args = ap.parse_args()

    srv = srv_mod.Server(("127.0.0.1", 0))
    srv.register(SERVICE_KEY, "echo", _EchoHandler())
    srv.start()
    host, port = srv.actual_addr()

    c = cli_mod.Client((host, port))
    try:
        # 预热
        for _ in range(200):
            c.call(SERVICE_KEY, "echo", [EchoReq(message=args.message)], EchoResp())

        latencies = []
        lat_lock = threading.Lock()
        total = [0]
        errs = [0]

        stop = threading.Event()

        def invoke():
            while True:
                if args.requests > 0:
                    with lat_lock:
                        if total[0] >= args.requests:
                            return
                elif stop.is_set():
                    return
                start = time.perf_counter()
                try:
                    c.call(SERVICE_KEY, "echo", [EchoReq(message=args.message)], EchoResp())
                    d = (time.perf_counter() - start) * 1e6  # us
                except Exception:
                    d = (time.perf_counter() - start) * 1e6
                    with lat_lock:
                        errs[0] += 1
                        total[0] += 1
                        latencies.append(d)
                    continue
                with lat_lock:
                    total[0] += 1
                    latencies.append(d)

        threads = [threading.Thread(target=invoke, daemon=True) for _ in range(args.concurrency)]
        t0 = time.perf_counter()
        for t in threads:
            t.start()
        if args.requests > 0:
            for t in threads:
                t.join()
            elapsed = time.perf_counter() - t0
        else:
            time.sleep(args.duration)
            stop.set()
            for t in threads:
                t.join()
            elapsed = args.duration

        with lat_lock:
            latencies.sort()
            p50 = percentile(latencies, 50)
            p99 = percentile(latencies, 99)

        qps = total[0] / elapsed if elapsed > 0 else 0
        out = {
            "lang": "python", "concurrency": args.concurrency,
            "requests": total[0], "duration_s": round(elapsed, 2),
            "qps": round(qps), "p50_us": int(p50), "p99_us": int(p99),
            "err": errs[0], "threads": threading.active_count(),
        }
        print(json.dumps(out))
    finally:
        c.close()
        srv.stop()


if __name__ == "__main__":
    main()
