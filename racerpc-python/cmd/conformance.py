"""Java↔Python 跨语言互通的 Python 侧驱动程序。

用法：
  python conformance.py -mode server -port 18892
    启动 Python provider，就绪后打印 "READY host:port"，阻塞直到被 kill。
  python conformance.py -mode client -addr 127.0.0.1:18890 -message hello
    作为 Python consumer 调用对端 provider 的 unary echo，打印 "OK <message>|<from>" 或 "ERR <msg>" 后退出。
  python conformance.py -mode client -addr 127.0.0.1:18890 -message hi -stream=true
    作为 Python consumer 消费对端 server-streaming，打印 "OKSTREAM <count>|<last>" 或 "ERR <msg>" 后退出。
"""
import argparse
import os
import signal
import sys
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


def run_server(port):
    srv = srv_mod.Server(("127.0.0.1", port))
    srv.register(SERVICE_KEY, "echo", _EchoHandler())
    srv.start()
    host, p = srv.actual_addr()
    sys.stdout.write(f"READY {host}:{p}\n")
    sys.stdout.flush()
    try:
        signal.pause()
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        srv.stop()


def run_client(addr, message, stream=False):
    host, port_s = addr.split(":")
    c = cli_mod.Client((host, int(port_s)))
    try:
        if stream:
            _run_stream_client(c, message)
        else:
            _run_unary_client(c, message)
    except Exception as e:
        print(f"ERR {e}")
    finally:
        c.close()


def _run_unary_client(c, message):
    resp = c.call(SERVICE_KEY, "echo", [EchoReq(message=message)], EchoResp())
    print(f"OK {resp.message}|{getattr(resp, 'from')}")


def _run_stream_client(c, message):
    bs = c.invoke_bidi_stream(SERVICE_KEY, "echo", [EchoReq(message=message)],
                              lambda: EchoResp(), timeout_millis=10000)
    count = 0
    last = None
    while True:
        resp = bs.recv(timeout=5)
        if resp is None:
            break
        count += 1
        last = resp
    if count == 0:
        print("ERR stream: no messages received")
        return
    print(f"OKSTREAM {count}|{last.message}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("-mode", default="server")
    ap.add_argument("-port", default="18892")
    ap.add_argument("-addr", default="")
    ap.add_argument("-message", default="hi")
    ap.add_argument("-stream", default="false")
    args = ap.parse_args()
    stream = args.stream.lower() in ("1", "true", "yes")
    if args.mode == "server":
        run_server(int(args.port))
    elif args.mode == "client":
        if not args.addr:
            print("ERR client: -addr required")
            sys.exit(2)
        run_client(args.addr, args.message, stream=stream)
    else:
        sys.stderr.write(f"unknown mode: {args.mode}\n")
        sys.exit(2)


if __name__ == "__main__":
    main()
