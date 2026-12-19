from miniredis.resp import NIL_ARRAY, OK, Error, Parser, ReplyParser, command, encode


def test_commands_split_at_every_byte_and_pipelined():
    wire = command("SET", "key", "va\r\nlue") + command("GET", "key") + b"PING\r\n"
    for cut in range(len(wire) + 1):
        p, got = Parser(), []
        p.feed(wire[:cut])
        got += list(p.commands())
        p.feed(wire[cut:])
        got += list(p.commands())
        assert got == [[b"SET", b"key", b"va\r\nlue"], [b"GET", b"key"], [b"PING"]]


def test_encode_and_parse_replies_round_trip():
    values = [OK, Error("ERR bad"), 42, b"bulk", None, [b"a", None, [1, b"x"]], NIL_ARRAY, []]
    p = ReplyParser()
    p.feed(b"".join(encode(v) for v in values))
    out = [p.get() for _ in values]
    assert out[0] == "OK" and str(out[1]) == "ERR bad" and out[2:5] == [42, b"bulk", None]
    assert out[5] == [b"a", None, [1, b"x"]] and out[6] is NIL_ARRAY and out[7] == []
    assert p.get() is ReplyParser.INCOMPLETE


def test_binary_safe():
    blob = bytes(range(256)) * 3
    p = Parser()
    p.feed(command("SET", b"k", blob))
    assert list(p.commands()) == [[b"SET", b"k", blob]]
