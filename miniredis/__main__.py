"""python -m miniredis [--port 6379] [--aof appendonly.aof] [--appendfsync everysec] [--maxkeys N]"""
import argparse
import asyncio

from .server import Server


def main():
    p = argparse.ArgumentParser(prog="miniredis", description="A Redis-compatible server in pure Python")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6379)
    p.add_argument("--aof", default=None, help="append-only file path (turns on AOF persistence)")
    p.add_argument("--appendfsync", default="everysec", choices=["always", "everysec", "no"])
    p.add_argument("--snapshot", default="dump.resp", help="file used by SAVE/BGSAVE and loaded at start if there's no AOF")
    p.add_argument("--maxkeys", type=int, default=0, help="evict when there are more keys than this (0 = no limit)")
    p.add_argument("--eviction", default="allkeys-lru", choices=["noeviction", "allkeys-lru", "allkeys-random"])
    a = p.parse_args()

    async def run():
        srv = Server(a.host, a.port, a.aof, a.appendfsync, a.snapshot, a.maxkeys, a.eviction)
        loaded = await srv.start()
        print(f"MiniRedis ready on {a.host}:{srv.port}" + (f" (loaded {loaded} commands)" if loaded else ""), flush=True)
        try:
            await asyncio.Event().wait()
        finally:
            await srv.stop()
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
