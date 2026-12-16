"""Serial, TCP & UDP: talk to an Arduino on a USB port, to a device over TCP, or to anything over UDP.

Serial and TCP client keep one connection open, open it again when it is lost, and queue what is sent
meanwhile; TCP server serves many clients; UDP listens on a port and sends datagrams.
"""

from __future__ import annotations

import asyncio
import uuid
from collections import deque
from collections.abc import AsyncIterator
from typing import Any, Literal

from pydantic import model_validator
from serial_asyncio_fast import open_serial_connection
from wirefly.node import Field, Msg, Node, SendFn
from wirefly.nodes.websocket import decode, encode

RECONNECT_DELAY = 3.0
BACKLOG = 100  # messages kept while disconnected, the oldest dropped first
CHUNK = 65536

Split = Literal["lines", "none"]
Output = Literal["auto", "text", "bytes"]


def split_field() -> Any:
    return Field(default="lines", title="Split", hint="lines: one message per line; none: as the data arrives")


def output_field() -> Any:
    return Field(default="auto", title="Output", hint="auto: JSON when it is, else text, else bytes")


def to_bytes(payload: Any, split: str) -> bytes:
    """Text as UTF-8 (with a newline added in lines mode), bytes as they are, other values as JSON."""
    data = encode(payload)
    if isinstance(data, bytes):
        return data
    if split == "lines" and not data.endswith("\n"):
        data += "\n"
    return data.encode()


async def frames(reader: asyncio.StreamReader, split: str) -> AsyncIterator[bytes]:
    """What the peer sends, line by line (empty lines skipped) or chunk by chunk, until it closes."""
    while True:
        data = await (reader.readline() if split == "lines" else reader.read(CHUNK))
        if not data:
            return
        if split == "lines":
            data = data.rstrip(b"\r\n")
            if not data:
                continue
        yield data


class _Stream(Node):
    """One connection (serial port, TCP client): opened again when lost, messages queued meanwhile."""

    inputs = 1
    outputs = 1

    async def open(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        raise NotImplementedError

    @property
    def where(self) -> str:
        raise NotImplementedError

    async def on_start(self) -> None:
        self._writer: asyncio.StreamWriter | None = None
        self._backlog: deque[bytes] = deque(maxlen=BACKLOG)
        self.status("yellow", "connecting…")
        self.create_task(self._loop())

    async def on_stop(self) -> None:
        if self._writer is not None:
            self._writer.close()
            self._writer = None

    async def _loop(self) -> None:
        while True:
            try:
                reader, writer = await asyncio.wait_for(self.open(), 10)
                try:
                    while self._backlog:  # in order, before what comes next
                        writer.write(self._backlog.popleft())
                    await writer.drain()
                    self._writer = writer
                    self.status("green", f"{self.where} connected")
                    async for data in frames(reader, self.config.split):
                        await self.send(self.new_message(decode(data, self.config.output), ""))
                finally:
                    self._writer = None
                    writer.close()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - OSError, SerialException, TimeoutError, a line too long…
                self.log.info("%s: %s", self.where, exc)
            queued = f" — {len(self._backlog)} queued" if self._backlog else ""
            self.status("red", f"{self.where} disconnected{queued}")
            await asyncio.sleep(RECONNECT_DELAY)

    async def write(self, data: bytes) -> None:
        if self._writer is None:
            self._backlog.append(data)
            self.status("red", f"{self.where} disconnected — {len(self._backlog)} queued")
            return
        self._writer.write(data)
        await self._writer.drain()

    async def on_message(self, msg: Msg, send: SendFn) -> None:
        await self.write(to_bytes(msg.get("payload"), self.config.split))


class SerialPort(_Stream):
    """Reads and writes a serial port: an Arduino, an ESP32, a GPS or a meter on USB.

    ### Inputs
    - `payload` — written to the port: text as UTF-8 (a newline added when **Split** is `lines`), bytes as
      they are, other values as JSON.

    ### Outputs
    - **Output** — one message per line received (or per chunk, see **Split**), `payload` decoded as set
      by **Output**.

    ### Configuration
    - **Port** — required, `/dev/ttyUSB0` by default; `/dev/ttyACM0`, `COM3`, or `socket://192.168.1.30:2000` for a
      serial port shared over the network (ser2net, ESP-Link).
    - **Baud rate** — the speed the device talks at, as in its `Serial.begin(…)`. Default 115200.
    - **Split** — `lines` (default): one message per line, the line end (`\\n` or `\\r\\n`) removed, empty
      lines skipped; `none`: the bytes as they arrive (a binary protocol).
    - **Output** — `auto` (default): JSON when the data is JSON (`42`, `{"t": 21.5}`), else text, else
      bytes; `text`: text (bytes when it is not UTF-8); `bytes`: the raw bytes.

    ### Details
    - Status: yellow `connecting…`, green `/dev/ttyUSB0 connected`, red `disconnected` (a new attempt
      every 3 seconds, so a device unplugged and plugged back comes back by itself).
    - While disconnected, what is sent is queued (the last 100 messages) and written when the port opens.
    - 8 data bits, no parity, 1 stop bit (8N1), as the Arduino's default.
    - Opening the port resets most Arduinos: their first lines may arrive a second or two later.
    - In Docker, give the container the device (`devices: ["/dev/ttyUSB0:/dev/ttyUSB0"]`).
    """

    type = "serial-port"
    label = "Serial port"
    category = "network"
    icon = "usb"

    class Config(Node.Config):
        port: str = Field(
            default="/dev/ttyUSB0", title="Port", check="required", hint="/dev/ttyUSB0, COM3, socket://host:port"
        )
        baud: int = Field(default=115200, ge=50, le=4_000_000, title="Baud rate")
        split: Split = split_field()
        output: Output = output_field()

    @property
    def where(self) -> str:
        return self.config.port.strip()

    async def open(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        return await open_serial_connection(url=self.where, baudrate=self.config.baud)


class TcpNode(_Stream):
    """Connects to a TCP server, or serves TCP clients: a device's raw socket, a text protocol, a bridge.

    ### Inputs
    - `payload` — sent: text as UTF-8 (a newline added when **Split** is `lines`), bytes as they are,
      other values as JSON. In **server** mode, a message carrying `_session` (copied from a received
      message) goes to that client only; without it, to every connected client.

    ### Outputs
    - **Output** — one message per line received (or per chunk, see **Split**), `payload` decoded as set
      by **Output**. In **server** mode, `_session` holds the client: `{"id": "a1b2c3d4", "host": …,
      "port": …}`, so that a reply goes back to it.

    ### Configuration
    - **Mode** — `client` (default): connects to a server; `server`: listens for clients.
    - **Host** — client: the server's address, required (`192.168.1.40`). Server: the address to listen
      on — `localhost` (default) for this machine only, empty for the whole network.
    - **Port** — the TCP port: the server's in client mode, the one to listen on in server mode.
    - **Split** — `lines` (default): one message per line, the line end removed, empty lines skipped;
      `none`: the bytes as they arrive.
    - **Output** — `auto` (default): JSON when the data is JSON, else text, else bytes; `text`; `bytes`.

    ### Details
    - Client status: yellow `connecting…`, green `connected`, red `disconnected` (a new attempt every 3
      seconds). What is sent while disconnected is queued (the last 100) and sent when connected again.
    - Server status: grey `:5000 · 0 clients`, green with clients. A message without `_session` is
      dropped when no client is connected; a reply to a client that has left is an error (a Catch node
      gets it).
    - A server port already used by another program is an error, shown in red.
    """

    type = "tcp"
    label = "TCP"
    category = "network"
    icon = "ethernet-port"

    class Config(Node.Config):
        mode: Literal["client", "server"] = Field(default="client", title="Mode")
        host: str = Field(default="localhost", title="Host", hint="client: the server's address; server: empty for all")
        port: int = Field(default=5000, ge=1, le=65535, title="Port")
        split: Split = split_field()
        output: Output = output_field()

        @model_validator(mode="after")
        def _check_host(self) -> TcpNode.Config:
            if self.mode == "client" and not self.host.strip():
                raise ValueError("Host: the address of the server to connect to")
            return self

    @property
    def where(self) -> str:
        return f"{self.config.host.strip()}:{self.config.port}"

    async def open(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        return await asyncio.open_connection(self.config.host.strip(), self.config.port)

    async def on_start(self) -> None:
        if self.config.mode == "client":
            return await super().on_start()
        self._clients: dict[str, asyncio.StreamWriter] = {}
        try:
            self._server = await asyncio.start_server(self._serve, self.config.host.strip() or None, self.config.port)
        except OSError as exc:
            self.status("red", f":{self.config.port} {exc.strerror or exc}")
            raise
        self._show_clients()

    async def on_stop(self) -> None:
        if self.config.mode == "client":
            return await super().on_stop()
        self._server.close()
        for writer in list(self._clients.values()):
            writer.close()
        self._clients.clear()

    def _show_clients(self) -> None:
        n = len(self._clients)
        self.status("green" if n else "grey", f":{self.config.port} · {n} client{'' if n == 1 else 's'}")

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        sid = uuid.uuid4().hex[:8]
        host, port = writer.get_extra_info("peername")[:2]
        self._clients[sid] = writer
        self._show_clients()
        try:
            async for data in frames(reader, self.config.split):
                payload = decode(data, self.config.output)
                await self.send(self.new_message(payload, "", _session={"id": sid, "host": host, "port": port}))
        except (OSError, ValueError) as exc:  # reset by the peer, a line too long
            self.log.info("client %s:%s: %s", host, port, exc)
        finally:
            writer.close()
            if self._clients.pop(sid, None) is not None:  # a stopped node does not bring its status back
                self._show_clients()

    async def on_message(self, msg: Msg, send: SendFn) -> None:
        if self.config.mode == "client":
            return await super().on_message(msg, send)
        data = to_bytes(msg.get("payload"), self.config.split)
        session = msg.get("_session")
        sid = session.get("id") if isinstance(session, dict) else None
        if sid is None:
            targets = list(self._clients.values())
        elif sid in self._clients:
            targets = [self._clients[sid]]
        else:
            raise ConnectionError(f"TCP client {sid} has left")
        for writer in targets:
            writer.write(data)
            await writer.drain()


class UdpNode(Node):
    """Sends and receives UDP datagrams: a device's broadcast, a sensor's packets, a trigger to a program.

    ### Inputs
    - `payload` — sent as one datagram: text as UTF-8, bytes as they are, other values as JSON. To **Host**
      and **Port**, or to `msg.host` and `msg.port` when the message has them (to reply to a datagram:
      `msg.host = msg.remote.host`, `msg.port = msg.remote.port`).

    ### Outputs
    - **Output** — one message per datagram received on **Listen on**, `payload` decoded as set by
      **Output**, `remote` the sender: `{"host": "192.168.1.42", "port": 51234}`.

    ### Configuration
    - **Listen on** — the UDP port to receive on; 0 (default): receive nothing, only send.
    - **Host**, **Port** — where the messages go when they do not say: `192.168.1.42` and `9000`, or
      `255.255.255.255` to broadcast on the local network. Empty and 0 by default.
    - **Output** — `auto` (default): JSON when the datagram is JSON, else text, else bytes; `text`; `bytes`.

    ### Details
    - Status: grey `listening on :9000`; red when the port is already used by another program.
    - A message without a destination (no **Host** / **Port**, no `msg.host` / `msg.port`) is an error,
      for a Catch node. Sending uses the listening port, so a device that replies to the sender reaches
      this node.
    """

    type = "udp"
    label = "UDP"
    category = "network"
    icon = "radio-tower"
    inputs = 1
    outputs = 1

    class Config(Node.Config):
        listen: int = Field(default=0, ge=0, le=65535, title="Listen on", hint="a UDP port; 0 to only send")
        host: str = Field(default="", title="Host", hint="where to send, or msg.host")
        port: int = Field(default=0, ge=0, le=65535, title="Port", hint="where to send, or msg.port")
        output: Output = output_field()

    async def on_start(self) -> None:
        node = self

        class Receive(asyncio.DatagramProtocol):
            def datagram_received(self, data: bytes, addr: tuple[Any, ...]) -> None:
                msg = node.new_message(decode(data, node.config.output), "", remote={"host": addr[0], "port": addr[1]})
                node.create_task(node.send(msg))

        try:
            self._transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
                Receive, local_addr=("0.0.0.0", self.config.listen), allow_broadcast=True
            )
        except OSError as exc:
            self.status("red", f":{self.config.listen} {exc.strerror or exc}")
            raise
        if self.config.listen:
            self.status("grey", f"listening on :{self.config.listen}")

    async def on_stop(self) -> None:
        self._transport.close()

    async def on_message(self, msg: Msg, send: SendFn) -> None:
        host = str(msg.get("host") or self.config.host).strip()
        port = msg.get("port") or self.config.port
        if not host or not isinstance(port, int) or isinstance(port, bool) or not 0 < port < 65536:
            raise ValueError(f"no destination: Host and Port, or msg.host and msg.port (got {host!r}, {port!r})")
        self._transport.sendto(to_bytes(msg.get("payload"), "none"), (host, port))
