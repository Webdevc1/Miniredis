"""Durability, the two ways Redis does it.

AOF (append-only file): every write command is appended to a log in RESP, the same format the
client sent and the same format Redis uses. On restart the log is replayed. How often the log is
forced to disk is the classic durability/speed trade-off:
    always    fsync after every write: lose nothing, slowest
    everysec  fsync once a second in the background: lose at most ~1 second (the default)
    no        leave it to the OS: fastest, lose whatever was in the OS cache
The log only grows, so BGREWRITEAOF compacts it: the current dataset is written out as the
shortest list of commands that recreates it, in a background thread. Writes that happen
meanwhile go to the old log AND a rewrite buffer, which is appended to the new file before it
atomically replaces the old one.

Snapshots (SAVE / BGSAVE) write the whole dataset to one file in the same command format.
A torn last command (crash mid-write) is detected on load and cut off.
"""
import os
import threading
from collections import deque

from .resp import Parser, ProtocolError, command, format_float
from .skiplist import SortedSet


def dataset_commands(data, expires):
    """The commands that rebuild this dataset. `data` should be a snapshot copy."""
    for key, v in data.items():
        if isinstance(v, bytes):
            yield command(b"SET", key, v)
        elif isinstance(v, deque):
            items = list(v)
            for i in range(0, len(items), 512):
                yield command(b"RPUSH", key, *items[i:i + 512])
        elif isinstance(v, dict):
            flat = [x for kv in v.items() for x in kv]
            for i in range(0, len(flat), 1024):
                yield command(b"HSET", key, *flat[i:i + 1024])
        elif isinstance(v, set):
            items = sorted(v)
            for i in range(0, len(items), 512):
                yield command(b"SADD", key, *items[i:i + 512])
        elif isinstance(v, SortedSet):
            flat = [x for m, s in v.scores.items() for x in (format_float(s), m)]
            for i in range(0, len(flat), 1024):
                yield command(b"ZADD", key, *flat[i:i + 1024])
        if key in expires:
            yield command(b"PEXPIREAT", key, str(expires[key]).encode())


def copy_dataset(store):
    """A snapshot that later writes can't change (containers are copied; bytes are immutable)."""
    def cp(v):
        if isinstance(v, bytes):
            return v
        if isinstance(v, SortedSet):
            z = SortedSet()
            for m, s in v.scores.items():
                z.add(m, s)
            return z
        return type(v)(v)
    now = store.now()
    data = {k: cp(v) for k, v in store.data.items() if not (k in store.expires and store.expires[k] <= now)}
    return data, {k: t for k, t in store.expires.items() if k in data}


def write_file_atomically(path, chunks):
    tmp = f"{path}.tmp-{os.getpid()}"
    with open(tmp, "wb") as f:
        for c in chunks:
            f.write(c)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_commands(path):
    """-> (list of commands, bytes of torn tail that was ignored)."""
    with open(path, "rb") as f:
        raw = f.read()
    p = Parser()
    p.feed(raw)
    cmds = []
    try:
        for c in p.commands():
            cmds.append(c)
    except ProtocolError:
        pass
    return cmds, len(p.buf)


class AOF:
    def __init__(self, path, fsync="everysec"):
        if fsync not in ("always", "everysec", "no"):
            raise ValueError("appendfsync must be always, everysec or no")
        self.path, self.policy = path, fsync
        self.f = open(path, "ab")
        self.lock = threading.Lock()
        self.rewrite_buf = None
        self.rewriting = False
        self.rewrites = 0
        self.dirty = False

    def append(self, cmds):
        data = b"".join(command(*c) for c in cmds)
        with self.lock:
            self.f.write(data)
            if self.rewrite_buf is not None:
                self.rewrite_buf.append(data)
            if self.policy == "always":
                self.f.flush()
                os.fsync(self.f.fileno())
            else:
                self.dirty = True

    def flush(self, fsync=True):
        """Called once a second by the server (in a worker thread, so fsync never stalls clients)."""
        with self.lock:
            if not self.dirty:
                return
            self.f.flush()
            self.dirty = False
            fd = self.f.fileno()
        if fsync and self.policy == "everysec":
            os.fsync(fd)

    def rewrite(self, store, on_done=None):
        if self.rewriting:
            return False
        data, expires = copy_dataset(store)               # main thread: a consistent point in time
        with self.lock:
            self.rewrite_buf = []
        self.rewriting = True

        def work():
            tmp = f"{self.path}.rewrite"
            with open(tmp, "wb") as f:
                for c in dataset_commands(data, expires):
                    f.write(c)
                with self.lock:                          # writes that happened during the rewrite
                    for chunk in self.rewrite_buf:
                        f.write(chunk)
                    self.rewrite_buf = None
                    f.flush()
                    os.fsync(f.fileno())
                    self.f.close()
                    os.replace(tmp, self.path)
                    self.f = open(self.path, "ab")
            self.rewriting = False
            self.rewrites += 1
            if on_done:
                on_done()

        t = threading.Thread(target=work, daemon=True)
        t.start()
        return t

    def close(self):
        with self.lock:
            self.f.flush()
            os.fsync(self.f.fileno())
            self.f.close()
