# Wirefly — Serial, TCP & UDP

Nodes to talk to devices from Wirefly. **Serial port** reads and writes a USB serial port: an Arduino, an
ESP32, a GPS, a meter. **TCP** connects to a device's socket, or serves clients itself. **UDP** listens for
datagrams and sends them, broadcast included. To act on an Arduino's readings, drive an amplifier that speaks a
text protocol, or catch an ESP32's motion alert.

All three decode what they receive the same way: JSON when it is JSON (`{"temp": 21.5}` becomes an object),
else text, else bytes. A lost connection is opened again by itself every 3 seconds: a device unplugged and
plugged back comes back without a redeploy. The serial port goes through
[pyserial-asyncio-fast](https://pypi.org/project/pyserial-asyncio-fast/), installed with the pack; TCP and UDP
need nothing.

## Install

In Wirefly: **Manage palette** › **Install**, then either pick **Serial, TCP & UDP** in the catalogue, or
choose *From git* and give this repository's address, `https://github.com/wirefly-dev/wirefly-serial-net` (a
path to a local clone works too). Then **Preview**.

Wirefly reads `wirefly-pack.toml` and shows every check it made: the Wirefly version it needs (0.17 or later),
the node file, and the Python package it installs (pyserial-asyncio-fast). The nodes appear in the palette's
**Network** category.

In Docker, the container must be given the serial port:

```yaml
services:
  wirefly:
    devices:
      - /dev/ttyUSB0:/dev/ttyUSB0
```

## Nodes

What the nodes send is written the same way everywhere: text as UTF-8, bytes as they are, any other value as
JSON. **Split** chooses how what arrives is cut: `lines` (one message per line, the line end removed, empty
lines skipped; a newline is added to what is sent) or `none` (the bytes as they come, for a binary protocol).
**Output** chooses how it is decoded: `auto` (JSON, else text, else bytes), `text` or `bytes`.

### Serial port

![Serial port: an Arduino's readings, one message per line](docs/nodes/serial-port.png)

Reads and writes a serial port. **Port** is the device: `/dev/ttyUSB0` or `/dev/ttyACM0` on Linux, `COM3` on
Windows, or `socket://192.168.1.30:2000` for a serial port shared over the network (ser2net, ESP-Link).
**Baud rate** is the speed the device talks at, as in its `Serial.begin(115200)`. The port runs at 8N1, the
Arduino's default.

Each line the device prints is a message, so an Arduino that prints `{"temp": 21.5, "humidity": 48}` gives
`msg.payload.temp`. A message sent to the node is written to the port.

The status shows `/dev/ttyUSB0 connected` in green, or red when the device is gone. What is sent meanwhile is
kept (the last 100 messages) and written when the port opens again. Opening the port resets most Arduinos:
their first lines arrive a second or two later.

### TCP

![TCP: a question to an amplifier every 5 seconds, and a fake amplifier that answers](docs/nodes/tcp.png)

In **client** mode, connects to **Host** and **Port** and keeps the connection open: each line received is a
message, each message sent is written. What is sent while disconnected is queued (the last 100) and sent once
connected again. The status shows `192.168.1.40:5000 connected`.

In **server** mode, listens on **Port** (on **Host**: `localhost` for this machine only, empty for the whole
network). Each message received carries `_session`, the client it came from; a message sent back with it goes
to that client only, one without it to every client. The status counts the clients: `:5025 · 1 client`.

### UDP

![UDP: datagrams received on port 9000, and a message sent to it every 3 seconds](docs/nodes/udp.png)

Receives the datagrams of **Listen on** (0: only sends) and sends one datagram per message, to **Host** and
**Port**, or to `msg.host` and `msg.port` when the message has them. `255.255.255.255` broadcasts on the local
network.

Each datagram received carries `remote`, the sender (`{"host": "192.168.1.42", "port": 51234}`). To answer it,
set `msg.host` to `msg.remote.host` and `msg.port` to `msg.remote.port`: the answer leaves from the listening
port, where a device that replies to the sender reaches the node again.

A message with nowhere to go, and a port already used by another program, are the node's errors, for a Catch
node.

## Example flows

`examples/serial-net.yaml` forwards an Arduino's lines as UDP datagrams: the line `foobar` sends the message
`update` to `192.168.1.42:9000`. Set the serial port and the address before deploying.

After installing the pack, copy it into the project's `flows/` folder and restart Wirefly:

```bash
cp examples/serial-net.yaml <project>/flows/
```

## Test flows

`examples/tests` is a Wirefly project that checks the three nodes against each other on 127.0.0.1: a TCP
server stands in for the Arduino (the serial port opens `socket://127.0.0.1:…`), a TCP client talks to a TCP
server, UDP nodes send to each other. It needs no device and no settings. **All tests** turns green on the
**Tests** page when the 7 checks pass, which takes a few seconds.

```bash
cp -r examples/tests/{flows,dashboard.yaml,wirefly.yaml} <project>/   # an empty project: they replace its flows
```

## Development

```bash
uv sync                 # Wirefly (../wirefly/backend, editable), pyserial-asyncio-fast, pytest
uv run wirefly pack check   # the checks Manage palette runs before installing: https://wirefly.dev/nodes/pack-checks/
uv run ruff check . && uv run ruff format --check .   # lint, as the CI
uv run pytest           # WIREFLY_OFFLINE=1 skips the install-as-a-pack test (it needs PyPI)
uv run python scripts/build_test_flows.py   # writes examples/tests again after a change of its checks
```

The tests open a real pseudo-terminal for the serial port, the way a USB adapter shows up.

The CI (`.github/workflows/ci.yml`) runs ruff, `wirefly pack check --head` and the tests against the newest
Wirefly release. It runs on every push and every Monday. To test another Wirefly tag or branch, use Actions ›
CI › Run workflow.

The pack is what `wirefly-pack.toml` names:

- the node file at the root (`serial_net_nodes.py`);
- the Python dependency, pyserial-asyncio-fast.

`pyproject.toml`, `scripts/` and `tests/` are for development only.
