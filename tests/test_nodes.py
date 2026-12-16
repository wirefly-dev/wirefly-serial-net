"""The nodes on their own (NodeHarness): a pseudo-terminal stands in for the serial device, sockets on 127.0.0.1."""

from __future__ import annotations

import asyncio
import os
import socket
import tty

import pytest
from pydantic import ValidationError
from wirefly.testing import NodeHarness

import serial_net_nodes as sn
from serial_net_nodes import SerialPort, TcpNode, UdpNode, to_bytes


@pytest.fixture(autouse=True)
def fast_reconnect(monkeypatch):
    monkeypatch.setattr(sn, "RECONNECT_DELAY", 0.05)


def free_port(kind: int = socket.SOCK_STREAM) -> int:
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def until(cond, timeout: float = 3.0) -> None:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not cond():
        assert loop.time() < end, "condition not reached in time"
        await asyncio.sleep(0.02)


def payloads(h: NodeHarness) -> list:
    return [m["payload"] for _, m in h.sent]


# ------------------------------------------------ encoding


@pytest.mark.parametrize(
    ("payload", "split", "data"),
    [
        ("on", "lines", b"on\n"),
        ("on\n", "lines", b"on\n"),
        ("on", "none", b"on"),
        (b"\x01\x02", "lines", b"\x01\x02"),
        ({"a": 1}, "lines", b'{"a": 1}\n'),
        (42, "none", b"42"),
        ("é", "none", "é".encode()),
    ],
)
def test_to_bytes(payload, split, data) -> None:
    assert to_bytes(payload, split) == data


# ------------------------------------------------ serial port (a pty)


@pytest.fixture
def pty():
    main, sub = os.openpty()
    tty.setraw(main)
    tty.setraw(sub)
    yield main, os.ttyname(sub)
    os.close(main)
    os.close(sub)


async def test_serial_reads_lines_decoded(pty) -> None:
    main, path = pty
    h = NodeHarness(SerialPort, {"port": path})
    await h.start()
    await until(lambda: (h.status or {}).get("color") == "green")
    assert h.status == {"color": "green", "text": f"{path} connected"}
    os.write(main, b'{"t": 21.5}\r\n\r\nhello\n42\n\xff\xfe\n')
    await until(lambda: len(h.sent) == 4)
    assert payloads(h) == [{"t": 21.5}, "hello", 42, b"\xff\xfe"]
    await h.stop()


async def test_serial_output_text_and_bytes(pty) -> None:
    main, path = pty
    t = NodeHarness(SerialPort, {"port": path, "output": "text"})
    await t.start()
    await until(lambda: (t.status or {}).get("color") == "green")
    os.write(main, b"42\n")
    await until(lambda: len(t.sent) == 1)
    await t.stop()
    b = NodeHarness(SerialPort, {"port": path, "output": "bytes", "split": "none"})
    await b.start()
    await until(lambda: (b.status or {}).get("color") == "green")
    os.write(main, b"\x00\x01")
    await until(lambda: b.sent)
    assert payloads(t) == ["42"] and b"".join(payloads(b)) == b"\x00\x01"
    await b.stop()


async def test_serial_writes(pty) -> None:
    main, path = pty
    h = NodeHarness(SerialPort, {"port": path})
    await h.start()
    await until(lambda: (h.status or {}).get("color") == "green")
    await h.input({"payload": "LED on"})
    await h.input({"payload": {"pwm": 128}})
    await asyncio.sleep(0.1)
    assert os.read(main, 100) == b'LED on\n{"pwm": 128}\n'
    await h.stop()


async def test_serial_missing_port_is_red_queues_then_sends_when_it_appears(tmp_path) -> None:
    link = tmp_path / "ttyUSB0"
    h = NodeHarness(SerialPort, {"port": str(link)})
    await h.start()
    await until(lambda: (h.status or {}).get("color") == "red")
    await h.input({"payload": "first"})
    await h.input({"payload": "second"})
    assert h.status == {"color": "red", "text": f"{link} disconnected — 2 queued"}
    main, sub = os.openpty()
    tty.setraw(main)
    tty.setraw(sub)
    link.symlink_to(os.ttyname(sub))  # the device is plugged in
    await until(lambda: (h.status or {}).get("color") == "green")
    await asyncio.sleep(0.1)
    assert os.read(main, 100) == b"first\nsecond\n"
    await h.stop()
    os.close(main)
    os.close(sub)


async def test_serial_backlog_keeps_the_last_100(tmp_path) -> None:
    h = NodeHarness(SerialPort, {"port": str(tmp_path / "none")})
    await h.start()
    for i in range(150):
        await h.input({"payload": i})
    assert len(h.node._backlog) == 100 and h.node._backlog[0] == b"50\n"
    await h.stop()


def test_serial_config() -> None:
    with pytest.raises(ValidationError):
        SerialPort.Config(port="")
    assert SerialPort.Config().port == "/dev/ttyUSB0"
    for bad in (0, 49, 4_000_001):
        with pytest.raises(ValidationError):
            SerialPort.Config(port="/dev/ttyUSB0", baud=bad)
    assert SerialPort.Config(port="COM3").baud == 115200


# ------------------------------------------------ TCP


async def test_tcp_client_reconnects_and_sends_the_backlog() -> None:
    port = free_port()
    h = NodeHarness(TcpNode, {"host": "127.0.0.1", "port": port})
    await h.start()
    await until(lambda: (h.status or {}).get("color") == "red")
    await h.input({"payload": "queued"})
    got: list[bytes] = []
    conns: list[asyncio.StreamWriter] = []

    async def serve(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        conns.append(w)
        w.write(b"welcome\n")
        await w.drain()
        while line := await r.readline():
            got.append(line)

    server = await asyncio.start_server(serve, "127.0.0.1", port)
    await until(lambda: got == [b"queued\n"])
    await until(lambda: payloads(h) == ["welcome"])
    assert h.status == {"color": "green", "text": f"127.0.0.1:{port} connected"}
    conns[0].close()  # the server drops the connection: the node connects again
    await until(lambda: len(conns) == 2)
    await h.input({"payload": "again"})
    await until(lambda: got[-1] == b"again\n")
    await h.stop()
    server.close()


async def test_tcp_server_sessions_and_broadcast() -> None:
    port = free_port()
    h = NodeHarness(TcpNode, {"mode": "server", "port": port})
    await h.start()
    assert h.status == {"color": "grey", "text": f":{port} · 0 clients"}
    r1, w1 = await asyncio.open_connection("127.0.0.1", port)
    r2, _w2 = await asyncio.open_connection("127.0.0.1", port)
    await until(lambda: h.status["text"] == f":{port} · 2 clients")
    assert h.status["color"] == "green"
    w1.write(b"from one\n")
    await w1.drain()
    await until(lambda: h.sent)
    msg = h.sent[0][1]
    assert msg["payload"] == "from one" and msg["_session"]["host"] == "127.0.0.1"
    await h.input({"payload": "only you", "_session": msg["_session"]})
    await h.input({"payload": "everyone"})
    assert await r1.readline() == b"only you\n"
    assert await r1.readline() == b"everyone\n"
    assert await r2.readline() == b"everyone\n"
    w1.close()
    await until(lambda: h.status["text"] == f":{port} · 1 client")
    with pytest.raises(ConnectionError, match="has left"):
        await h.node.on_message({"payload": "x", "_session": msg["_session"]}, h.node.send)
    await h.stop()
    assert await r2.read() == b""  # closed on stop


async def test_tcp_server_port_in_use_is_an_error() -> None:
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        h = NodeHarness(TcpNode, {"mode": "server", "host": "127.0.0.1", "port": port})
        with pytest.raises(OSError):
            await h.start()
        assert h.status["color"] == "red"


async def test_tcp_server_split_none_keeps_bytes() -> None:
    port = free_port()
    h = NodeHarness(TcpNode, {"mode": "server", "port": port, "split": "none", "output": "bytes"})
    await h.start()
    _, w = await asyncio.open_connection("127.0.0.1", port)
    w.write(b"\x00\n\x01")
    await w.drain()
    await until(lambda: b"".join(payloads(h)) == b"\x00\n\x01")
    await h.stop()


def test_tcp_client_needs_a_host() -> None:
    with pytest.raises(ValidationError, match="Host"):
        TcpNode.Config(mode="client", host=" ")
    assert TcpNode.Config().host == "localhost"
    assert TcpNode.Config(mode="server", host="").host == ""
    with pytest.raises(ValidationError):
        TcpNode.Config(host="x", port=0)


# ------------------------------------------------ UDP


async def test_udp_receives_with_the_sender_and_replies() -> None:
    port = free_port(socket.SOCK_DGRAM)
    h = NodeHarness(UdpNode, {"listen": port})
    await h.start()
    assert h.status == {"color": "grey", "text": f"listening on :{port}"}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(2)
        peer.sendto(b'{"v": 1}', ("127.0.0.1", port))
        await until(lambda: h.sent)
        msg = h.sent[0][1]
        assert msg["payload"] == {"v": 1} and msg["remote"] == {"host": "127.0.0.1", "port": peer.getsockname()[1]}
        await h.input({"payload": "pong", "host": msg["remote"]["host"], "port": msg["remote"]["port"]})
        data, addr = peer.recvfrom(100)
        assert data == b"pong" and addr[1] == port  # sent from the listening port
    await h.stop()


async def test_udp_sends_to_the_configured_destination_without_listening() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(2)
        h = NodeHarness(UdpNode, {"host": "127.0.0.1", "port": peer.getsockname()[1]})
        await h.start()
        assert h.status is None
        await h.input({"payload": {"a": [1]}})
        await h.input({"payload": b"\x00"})
        assert peer.recvfrom(100)[0] == b'{"a": [1]}'
        assert peer.recvfrom(100)[0] == b"\x00"
        await h.stop()


@pytest.mark.parametrize(
    "msg",
    [
        {"payload": 1},
        {"payload": 1, "host": "x"},
        {"payload": 1, "host": "x", "port": "9"},
        {"payload": 1, "host": "x", "port": True},
        {"payload": 1, "host": "x", "port": 70000},
    ],
)
async def test_udp_without_a_destination_is_an_error(msg) -> None:
    h = NodeHarness(UdpNode, {})
    await h.start()
    with pytest.raises(ValueError, match="no destination"):
        await h.node.on_message(msg, h.node.send)
    await h.stop()


async def test_udp_port_in_use_is_an_error() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as taken:
        taken.bind(("0.0.0.0", 0))
        h = NodeHarness(UdpNode, {"listen": taken.getsockname()[1]})
        with pytest.raises(OSError):
            await h.start()
        assert h.status["color"] == "red"
