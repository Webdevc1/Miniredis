"""The real redis-cli and redis-benchmark talk to MiniRedis (skipped if they're not installed)."""
import shutil
import subprocess

import pytest

pytestmark = pytest.mark.skipif(not shutil.which("redis-cli"), reason="redis-cli not installed")


def cli(srv, *args):
    return subprocess.run(["redis-cli", "-p", str(srv.port), *args], capture_output=True, text=True, timeout=10).stdout.strip()


def test_redis_cli(server):
    assert cli(server, "PING") == "PONG"
    assert cli(server, "SET", "greeting", "namaste") == "OK"
    assert cli(server, "GET", "greeting") == "namaste"
    assert cli(server, "RPUSH", "l", "a", "b") == "2"
    assert cli(server, "LRANGE", "l", "0", "-1").splitlines() == ["a", "b"]
    assert "WRONGTYPE" in cli(server, "INCR", "l")


@pytest.mark.skipif(not shutil.which("redis-benchmark"), reason="redis-benchmark not installed")
def test_redis_benchmark_runs_cleanly(server):
    out = subprocess.run(["redis-benchmark", "-p", str(server.port), "-t", "set,get", "-n", "2000", "-q"],
                         capture_output=True, text=True, timeout=60).stdout
    assert "SET:" in out and "GET:" in out
