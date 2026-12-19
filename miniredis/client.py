"""A tiny blocking Redis client (used by the tests and the benchmark; any Redis client works too)."""
import socket

from .resp import Error, ReplyParser, command


class RedisClient:
    def __init__(self, host="127.0.0.1", port=6379, timeout=5):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.parser = ReplyParser()

    def _read(self):
        while True:
            r = self.parser.get()
            if r is not ReplyParser.INCOMPLETE:
                return r
            data = self.sock.recv(65536)
            if not data:
                raise ConnectionError("server closed the connection")
            self.parser.feed(data)

    def call(self, *args, raise_errors=True):
        self.sock.sendall(command(*args))
        r = self._read()
        if raise_errors and isinstance(r, Error):
            raise r
        return r

    def pipeline(self, cmds):
        self.sock.sendall(b"".join(command(*c) for c in cmds))
        return [self._read() for _ in cmds]

    def read_message(self):
        return self._read()

    def close(self):
        self.sock.close()
