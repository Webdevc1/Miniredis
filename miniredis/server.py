"""The server: one asyncio event loop, like Redis's single thread.

Every command runs to completion before the next one starts, so commands are atomic without
any locks. Each connection's socket data goes through an incremental parser; all the commands
that arrived together (pipelining) are executed and their replies written back in ONE write.
Connection-level features live here: MULTI/EXEC/WATCH transactions, publish/subscribe and
blocking pops (BLPOP), which park a client until another client pushes to the list.
"""
import asyncio
import os
import time
from collections import defaultdict, deque

from .commands import COMMANDS, Block, Ctx, glob
from .persistence import AOF, copy_dataset, dataset_commands, read_commands, write_file_atomically
from .resp import NIL_ARRAY, OK, QUEUED, Error, Parser, ProtocolError, encode
from .store import Store

PUBSUB_ALLOWED = {"SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT", "RESET"}
CONNECTION_COMMANDS = {"QUIT", "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "SUBSCRIBE", "UNSUBSCRIBE",
                       "PSUBSCRIBE", "PUNSUBSCRIBE", "PUBLISH", "RESET"}


class Client:
    _next = 0

    def __init__(self, writer=None, addr="internal"):
        Client._next += 1
        self.id, self.addr, self.writer, self.name = Client._next, addr, writer, None
        self.in_multi, self.queued, self.multi_error = False, [], False
        self.watched, self.dirty = set(), False
        self.subs, self.psubs = set(), set()
        self.closing = False

    def push(self, data: bytes):
        if self.writer is not None and not self.writer.is_closing():
            self.writer.write(data)


class Server:
    def __init__(self, host="127.0.0.1", port=6379, aof=None, appendfsync="everysec", snapshot="dump.resp",
                 maxkeys=0, eviction="noeviction", seed=None):
        self.host, self.port = host, port
        self.store = Store(maxkeys=maxkeys, eviction=eviction, seed=seed)
        self.store.on_change = self._key_changed
        self.aof_path, self.appendfsync, self.snapshot_path = aof, appendfsync, snapshot
        self.aof = None
        self.clients = set()
        self.watchers = defaultdict(set)              # key -> clients WATCHing it
        self.channels = defaultdict(set)              # channel -> subscribers
        self.patterns = defaultdict(set)              # pattern -> subscribers
        self.waiting = defaultdict(deque)             # key -> [(client, future, left)] blocked on BLPOP
        self.loading = False
        self.last_save = time.time()
        self.started = time.time()
        self.commands_processed = 0
        self.connections_received = 0
        self._tasks = []

    def config(self):
        return {"port": self.port, "appendonly": "yes" if self.aof_path else "no", "appendfsync": self.appendfsync,
                "save": "", "maxkeys": self.store.maxkeys, "maxmemory-policy": self.store.eviction,
                "dbfilename": os.path.basename(self.snapshot_path or "")}

    # ---- lifecycle -----------------------------------------------------------------------------
    def load(self):
        path = self.aof_path if self.aof_path and os.path.exists(self.aof_path) else self.snapshot_path
        if not path or not os.path.exists(path):
            return 0
        cmds, torn = read_commands(path)
        self.loading = True
        loader = Client()
        try:
            for c in cmds:
                self.execute(loader, c)
        finally:
            self.loading = False
        if torn and path == self.aof_path:             # drop a half-written last command
            size = os.path.getsize(path)
            with open(path, "r+b") as f:
                f.truncate(size - torn)
        return len(cmds)

    async def start(self):
        n = self.load()
        if self.aof_path:
            self.aof = AOF(self.aof_path, self.appendfsync)
        self.server = await asyncio.start_server(self._handle, self.host, self.port, limit=2 ** 20)
        self.port = self.server.sockets[0].getsockname()[1]
        self._tasks.append(asyncio.ensure_future(self._cron()))
        return n

    async def stop(self):
        for t in self._tasks:
            t.cancel()
        self.server.close()
        for c in list(self.clients):
            if c.writer:
                c.writer.close()
        await self.server.wait_closed()
        if self.aof:
            self.aof.close()

    async def _cron(self):
        """Background work, 10 times a second: expire keys; once a second: flush the AOF."""
        loop, n = asyncio.get_running_loop(), 0
        while True:
            await asyncio.sleep(0.1)
            self.store.active_expire_cycle()
            n += 1
            if self.aof and n % 10 == 0:
                await loop.run_in_executor(None, self.aof.flush)

    # ---- networking ----------------------------------------------------------------------------
    async def _handle(self, reader, writer):
        peer = writer.get_extra_info("peername")
        client = Client(writer, f"{peer[0]}:{peer[1]}" if peer else "?")
        self.clients.add(client)
        self.connections_received += 1
        parser = Parser()
        try:
            while not client.closing:
                data = await reader.read(65536)
                if not data:
                    break
                parser.feed(data)
                out = []
                try:
                    for args in parser.commands():
                        reply = self.execute(client, args)
                        if isinstance(reply, Block):              # BLPOP with nothing to pop: wait
                            if out:
                                writer.write(b"".join(out))
                                out = []
                            reply = await self._block(client, reply)
                        out.append(reply)
                        if client.closing:
                            break
                except ProtocolError as e:
                    out.append(encode(Error(f"ERR Protocol error: {e}")))
                    client.closing = True
                if out:
                    writer.write(b"".join(out))
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self._disconnect(client)
            writer.close()

    def _disconnect(self, client):
        self.clients.discard(client)
        self._unwatch(client)
        for ch in client.subs:
            self.channels[ch].discard(client)
        for p in client.psubs:
            self.patterns[p].discard(client)

    # ---- command execution -----------------------------------------------------------------------
    def execute(self, client, args):
        """Run one command. Returns RESP bytes (or a Block for a blocking pop)."""
        name = args[0].decode("utf-8", "replace").upper()
        if (client.subs or client.psubs) and name not in PUBSUB_ALLOWED:
            return encode(Error(f"ERR Can't execute '{name.lower()}': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"))
        if name in CONNECTION_COMMANDS and not (client.in_multi and name not in ("EXEC", "DISCARD", "MULTI", "WATCH", "QUIT")):
            return self._connection_command(client, name, args)
        entry = COMMANDS.get(name)
        if entry is None:
            client.multi_error = client.in_multi
            preview = " ".join(f"'{a.decode('utf-8', 'replace')}'" for a in args[1:3])
            return encode(Error(f"ERR unknown command '{args[0].decode('utf-8', 'replace')}', with args beginning with: {preview}"))
        fn, arity, flags = entry
        if (arity > 0 and len(args) != arity) or (arity < 0 and len(args) < -arity):
            client.multi_error = client.in_multi
            return encode(Error(f"ERR wrong number of arguments for '{name.lower()}' command"))
        if client.in_multi:
            client.queued.append(args)
            return encode(QUEUED)
        return self._run(client, fn, flags, args)

    def _run(self, client, fn, flags, args):
        ctx = Ctx(self, client)
        self.commands_processed += 1
        try:
            result = fn(ctx, args)
        except Error as e:
            return encode(e)
        except MemoryError as e:
            return encode(Error(f"OOM {e}"))
        if isinstance(result, Block):
            return result
        if "write" in flags:
            self._propagate(ctx.propagate if ctx.propagate is not None else [args])
        return encode(result)

    def _propagate(self, cmds):
        if self.aof and cmds and not self.loading:
            self.aof.append(cmds)

    def _connection_command(self, client, name, args):
        if name == "QUIT":
            client.closing = True
            return encode(OK)
        if name == "RESET":
            client.in_multi, client.queued, client.multi_error = False, [], False
            self._unwatch(client)
            for ch in list(client.subs):
                self.channels[ch].discard(client)
            for p in list(client.psubs):
                self.patterns[p].discard(client)
            client.subs.clear()
            client.psubs.clear()
            return b"+RESET\r\n"
        if name == "MULTI":
            if client.in_multi:
                return encode(Error("ERR MULTI calls can not be nested"))
            client.in_multi, client.queued, client.multi_error = True, [], False
            return encode(OK)
        if name == "DISCARD":
            if not client.in_multi:
                return encode(Error("ERR DISCARD without MULTI"))
            client.in_multi, client.queued = False, []
            self._unwatch(client)
            return encode(OK)
        if name == "EXEC":
            if not client.in_multi:
                return encode(Error("ERR EXEC without MULTI"))
            queued, error, dirty = client.queued, client.multi_error, client.dirty
            client.in_multi, client.queued, client.multi_error = False, [], False
            self._unwatch(client)
            if error:
                return encode(Error("EXECABORT Transaction discarded because of previous errors."))
            if dirty:                                       # a WATCHed key changed: abort
                return encode(NIL_ARRAY)
            replies = []
            for a in queued:                                # nothing else runs in between: atomic
                fn, _, flags = COMMANDS[a[0].decode().upper()]
                r = self._run(client, fn, flags, a)
                replies.append(r if isinstance(r, bytes) else encode(NIL_ARRAY))
            return b"*%d\r\n" % len(replies) + b"".join(replies)
        if name == "WATCH":
            if client.in_multi:
                return encode(Error("ERR WATCH inside MULTI is not allowed"))
            if len(args) < 2:
                return encode(Error("ERR wrong number of arguments for 'watch' command"))
            for k in args[1:]:
                client.watched.add(k)
                self.watchers[k].add(client)
            return encode(OK)
        if name == "UNWATCH":
            self._unwatch(client)
            return encode(OK)
        if name == "PUBLISH":
            if len(args) != 3:
                return encode(Error("ERR wrong number of arguments for 'publish' command"))
            return encode(self.publish(args[1], args[2]))
        if name in ("SUBSCRIBE", "PSUBSCRIBE"):
            if len(args) < 2:
                return encode(Error(f"ERR wrong number of arguments for '{name.lower()}' command"))
            subs, table, kind = (client.subs, self.channels, b"subscribe") if name == "SUBSCRIBE" else (client.psubs, self.patterns, b"psubscribe")
            out = []
            for ch in args[1:]:
                subs.add(ch)
                table[ch].add(client)
                out.append(encode([kind, ch, len(client.subs) + len(client.psubs)]))
            return b"".join(out)
        if name in ("UNSUBSCRIBE", "PUNSUBSCRIBE"):
            subs, table, kind = (client.subs, self.channels, b"unsubscribe") if name == "UNSUBSCRIBE" else (client.psubs, self.patterns, b"punsubscribe")
            targets = args[1:] or sorted(subs)
            out = []
            for ch in targets:
                subs.discard(ch)
                table[ch].discard(client)
                out.append(encode([kind, ch, len(client.subs) + len(client.psubs)]))
            return b"".join(out) or encode([kind, None, 0])

    def publish(self, channel, message):
        n = 0
        for c in list(self.channels.get(channel, ())):
            c.push(encode([b"message", channel, message]))
            n += 1
        for pat, subs in list(self.patterns.items()):
            if subs and glob(pat, channel):
                for c in list(subs):
                    c.push(encode([b"pmessage", pat, channel, message]))
                    n += 1
        return n

    # ---- WATCH and blocking pops: both react to "this key changed" --------------------------------
    def _unwatch(self, client):
        for k in client.watched:
            self.watchers[k].discard(client)
            if not self.watchers[k]:
                del self.watchers[k]
        client.watched.clear()
        client.dirty = False

    def _key_changed(self, key):
        for c in self.watchers.get(key, ()):
            c.dirty = True
        if self.waiting.get(key):
            asyncio.get_event_loop().call_soon(self._serve_waiters, key)

    def _serve_waiters(self, key):
        q = self.waiting.get(key)
        while q:
            lst = self.store.data.get(key)
            if not lst or not hasattr(lst, "popleft") or not self.store.exists(key):
                return
            client, fut, left = q.popleft()
            if fut.done():
                continue
            v = lst.popleft() if left else lst.pop()
            if not lst:
                self.store.delete(key)
            self._propagate([[b"LPOP" if left else b"RPOP", key]])
            fut.set_result(encode([key, v]))

    async def _block(self, client, block):
        fut = asyncio.get_running_loop().create_future()
        for k in block.keys:
            self.waiting[k].append((client, fut, block.left))
        try:
            return await asyncio.wait_for(fut, block.timeout or None)
        except asyncio.TimeoutError:
            return encode(NIL_ARRAY)
        finally:
            for k in block.keys:
                q = self.waiting.get(k)
                if q:
                    self.waiting[k] = deque(x for x in q if x[1] is not fut)
                    if not self.waiting[k]:
                        del self.waiting[k]

    # ---- persistence & info ------------------------------------------------------------------------
    def save_snapshot(self, background=False):
        data, expires = copy_dataset(self.store)
        path = self.snapshot_path

        def work():
            write_file_atomically(path, dataset_commands(data, expires))
            self.last_save = time.time()
        if background:
            import threading
            threading.Thread(target=work, daemon=True).start()
        else:
            work()

    def info(self):
        s = self.store
        ttl_keys = len(s.with_ttl)
        lines = ["# Server", "redis_version:7.0.0-miniredis", "redis_mode:standalone", f"tcp_port:{self.port}",
                 f"uptime_in_seconds:{int(time.time() - self.started)}", "",
                 "# Clients", f"connected_clients:{len(self.clients)}", "",
                 "# Persistence", f"aof_enabled:{int(bool(self.aof))}",
                 f"aof_rewrite_in_progress:{int(bool(self.aof and self.aof.rewriting))}",
                 f"aof_rewrites:{self.aof.rewrites if self.aof else 0}", f"rdb_last_save_time:{int(self.last_save)}", "",
                 "# Stats", f"total_connections_received:{self.connections_received}",
                 f"total_commands_processed:{self.commands_processed}", f"keyspace_hits:{s.hits}",
                 f"keyspace_misses:{s.misses}", f"expired_keys:{s.expired_count}", f"evicted_keys:{s.evicted_count}", "",
                 "# Keyspace"]
        if s.data:
            lines.append(f"db0:keys={len(s.data)},expires={ttl_keys},avg_ttl=0")
        return "\r\n".join(lines) + "\r\n"
