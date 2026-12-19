"""RESP2, the Redis wire protocol, in both directions.

Clients send commands as arrays of bulk strings:   *2\r\n$3\r\nGET\r\n$3\r\nkey\r\n
Servers reply with one of five types:
  +OK\r\n            simple string        -ERR message\r\n   error
  :42\r\n            integer              $5\r\nhello\r\n     bulk string ($-1 = nil)
  *2\r\n...          array (*-1 = nil array)

The parser is incremental: feed it whatever bytes arrived from the socket, take out every
complete command. Pipelined commands (many in one packet) and commands split across packets
both just work. Telnet-style "inline" commands (PING\r\n) are accepted too.
"""


class ProtocolError(Exception):
    pass


class Error(Exception):
    """A Redis error reply. The message starts with its code, e.g. 'ERR ...' or 'WRONGTYPE ...'."""


class SimpleString(str):
    """A reply sent as +text instead of a bulk string."""


OK = SimpleString("OK")
QUEUED = SimpleString("QUEUED")
PONG = SimpleString("PONG")
MAX_BULK = 512 * 1024 * 1024
MAX_INLINE = 64 * 1024


class Parser:
    def __init__(self):
        self.buf = bytearray()

    def feed(self, data: bytes):
        self.buf += data

    def commands(self):
        """Yield every complete command (a list of bytes) currently in the buffer."""
        while True:
            cmd = self._one()
            if cmd is None:
                return
            if cmd:                                   # an empty inline line is just skipped
                yield cmd

    def _one(self):
        buf = self.buf
        if not buf:
            return None
        if buf[0] != ord("*"):                        # inline command
            end = buf.find(b"\n")
            if end < 0:
                if len(buf) > MAX_INLINE:
                    raise ProtocolError("too big inline request")
                return None
            line = bytes(buf[:end]).rstrip(b"\r")
            del buf[:end + 1]
            return line.split()
        end = buf.find(b"\r\n")
        if end < 0:
            return None
        try:
            n = int(buf[1:end])
        except ValueError:
            raise ProtocolError("invalid multibulk length")
        if n > 1024 * 1024:
            raise ProtocolError("invalid multibulk length")
        pos, args = end + 2, []
        for _ in range(max(n, 0)):
            if pos >= len(buf):
                return None
            if buf[pos] != ord("$"):
                raise ProtocolError(f"expected '$', got '{chr(buf[pos])}'")
            end = buf.find(b"\r\n", pos)
            if end < 0:
                return None
            try:
                size = int(buf[pos + 1:end])
            except ValueError:
                raise ProtocolError("invalid bulk length")
            if size < 0 or size > MAX_BULK:
                raise ProtocolError("invalid bulk length")
            start = end + 2
            if len(buf) < start + size + 2:
                return None
            args.append(bytes(buf[start:start + size]))
            pos = start + size + 2
        del buf[:pos]
        return args


def encode(value) -> bytes:
    """Python value -> RESP bytes. bytes/str -> bulk, int -> integer, list -> array, None -> nil."""
    out = []
    _encode(value, out)
    return b"".join(out)


def _encode(v, out):
    if isinstance(v, SimpleString):
        out.append(b"+" + v.encode() + b"\r\n")
    elif isinstance(v, Error):
        out.append(b"-" + str(v).encode() + b"\r\n")
    elif v is None:
        out.append(b"$-1\r\n")
    elif isinstance(v, bool):
        out.append(b":1\r\n" if v else b":0\r\n")
    elif isinstance(v, int):
        out.append(b":%d\r\n" % v)
    elif isinstance(v, (bytes, bytearray)):
        out.append(b"$%d\r\n" % len(v) + bytes(v) + b"\r\n")
    elif isinstance(v, str):
        b = v.encode()
        out.append(b"$%d\r\n" % len(b) + b + b"\r\n")
    elif isinstance(v, float):
        _encode(format_float(v), out)
    elif isinstance(v, NilArray):
        out.append(b"*-1\r\n")
    elif isinstance(v, (list, tuple)):
        out.append(b"*%d\r\n" % len(v))
        for x in v:
            _encode(x, out)
    else:
        raise TypeError(f"can't encode {type(v)}")


class NilArray:
    """The *-1 reply (e.g. EXEC aborted by WATCH, BLPOP timeout)."""


NIL_ARRAY = NilArray()


def format_float(x: float) -> bytes:
    if x == int(x) and abs(x) < 1e17:
        return str(int(x)).encode()
    return repr(x).encode()


def command(*args) -> bytes:
    """Encode a command the way a client sends it (used by the AOF and the client)."""
    parts = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    return b"*%d\r\n" % len(parts) + b"".join(b"$%d\r\n" % len(p) + p + b"\r\n" for p in parts)


class ReplyParser:
    """Client side: parse server replies (used by tests and the benchmark)."""

    def __init__(self):
        self.buf = bytearray()

    def feed(self, data):
        self.buf += data

    INCOMPLETE = object()

    def get(self):
        """The next complete reply, or ReplyParser.INCOMPLETE if more bytes are needed."""
        r = self._parse(0)
        if r is None:
            return ReplyParser.INCOMPLETE
        value, pos = r
        del self.buf[:pos]
        return value

    def _parse(self, pos):
        buf = self.buf
        if pos >= len(buf):
            return None
        end = buf.find(b"\r\n", pos)
        if end < 0:
            return None
        kind, line = chr(buf[pos]), bytes(buf[pos + 1:end])
        nxt = end + 2
        if kind == "+":
            return line.decode(), nxt
        if kind == "-":
            return Error(line.decode()), nxt
        if kind == ":":
            return int(line), nxt
        if kind == "$":
            n = int(line)
            if n < 0:
                return None, nxt
            if len(buf) < nxt + n + 2:
                return None
            return bytes(buf[nxt:nxt + n]), nxt + n + 2
        if kind == "*":
            n = int(line)
            if n < 0:
                return NIL_ARRAY, nxt
            items = []
            for _ in range(n):
                r = self._parse(nxt)
                if r is None:
                    return None
                items.append(r[0])
                nxt = r[1]
            return items, nxt
        raise ProtocolError(f"bad reply type {kind!r}")
