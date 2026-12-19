"""Throughput benchmark using only Python (redis-benchmark gives the same kind of numbers).

    python bench.py                       starts its own MiniRedis and benchmarks it
    python bench.py --port 6379           benchmark whatever is on that port (e.g. real Redis)
"""
import argparse
import threading
import time

from miniredis.client import RedisClient


def run(port, clients, n, pipeline, cmd):
    per = n // clients
    def worker():
        c = RedisClient(port=port)
        if pipeline == 1:
            for i in range(per):
                c.call(*cmd(i))
        else:
            for i in range(0, per, pipeline):
                c.pipeline([cmd(j) for j in range(i, min(i + pipeline, per))])
        c.close()
    threads = [threading.Thread(target=worker) for _ in range(clients)]
    t = time.perf_counter()
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    return per * clients / (time.perf_counter() - t)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=0, help="0 = start a MiniRedis here")
    ap.add_argument("-n", type=int, default=20000)
    ap.add_argument("-c", type=int, default=10)
    a = ap.parse_args()
    port, proc = a.port, None
    if not port:                       # the server gets its own process, so it doesn't share the GIL with clients
        import socket
        import subprocess
        import sys
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        proc = subprocess.Popen([sys.executable, "-m", "miniredis", "--port", str(port), "--snapshot", ""])
        for _ in range(100):
            try:
                RedisClient(port=port).close()
                break
            except OSError:
                time.sleep(0.05)
    tests = [("SET", lambda i: ("SET", f"key:{i % 1000}", "value")), ("GET", lambda i: ("GET", f"key:{i % 1000}")),
             ("INCR", lambda i: ("INCR", "counter")), ("LPUSH", lambda i: ("LPUSH", "list", "x"))]
    print(f"{a.c} clients, {a.n} requests each test\n")
    print(f"{'command':<8}{'one at a time':>16}{'pipelined x16':>16}")
    for name, cmd in tests:
        print(f"{name:<8}{run(port, a.c, a.n, 1, cmd):>12,.0f} /s{run(port, a.c, a.n, 16, cmd):>12,.0f} /s")
    if proc:
        proc.terminate()


if __name__ == "__main__":
    main()
