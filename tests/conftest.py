import asyncio
import sys
import threading
from contextlib import contextmanager
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from miniredis.client import RedisClient  # noqa: E402
from miniredis.server import Server  # noqa: E402


@contextmanager
def running(**kw):
    """Run a MiniRedis server on its own event-loop thread; yield it with a connected client."""
    started, holder = threading.Event(), {}

    def run():
        loop = asyncio.new_event_loop()
        holder["loop"] = loop
        srv = Server(port=0, **kw)
        loop.run_until_complete(srv.start())
        holder["srv"] = srv
        started.set()
        loop.run_forever()
        loop.run_until_complete(srv.stop())
        loop.close()

    t = threading.Thread(target=run, daemon=True)
    t.start()
    assert started.wait(5)
    srv = holder["srv"]
    clients = []

    def connect():
        c = RedisClient(port=srv.port)
        clients.append(c)
        return c
    srv.connect = connect
    try:
        yield srv
    finally:
        for c in clients:
            c.close()
        holder["loop"].call_soon_threadsafe(holder["loop"].stop)
        t.join(5)


@pytest.fixture
def server(tmp_path):
    with running(snapshot=str(tmp_path / "dump.resp")) as srv:
        yield srv


@pytest.fixture
def r(server):
    return server.connect()
