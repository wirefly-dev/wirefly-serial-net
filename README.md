# Serial, TCP & UDP for Wirefly

Three nodes to talk to devices:

- **Serial port** — reads and writes a USB serial port (Arduino, ESP32, GPS, meter), line by line or as raw
  bytes; reopens it when the device is unplugged and plugged back. `socket://host:port` reaches a serial
  port shared over the network (ser2net, ESP-Link).
- **TCP** — client (keeps the connection open, reconnects, queues what is sent meanwhile) or server (many
  clients, replies go back to the client that asked).
- **UDP** — listens on a port and sends datagrams, broadcast included; a reply can go back to the sender.

Each one decodes what it receives as JSON when it is, else as text, else as bytes (see **Output**).

## Install

In Wirefly: *Manage palette › Install from git* — `https://github.com/wirefly-dev/wirefly-serial-net`.

In Docker, a serial port must be given to the container:

```yaml
services:
  wirefly:
    devices:
      - /dev/ttyUSB0:/dev/ttyUSB0
```

## Example

`examples/serial-net.yaml`: an Arduino's lines on a serial port forwarded as UDP datagrams, the line
`foobar` turned into the message `update` (the `serial_to_udp` script, as a flow).

## Development

```sh
uv sync
uv run pytest
uv run python scripts/build_test_flows.py   # rewrites examples/tests
```

The test flows (`examples/tests`) run in a real Wirefly: a pseudo-terminal stands in for the Arduino, and
TCP / UDP talk to the nodes themselves on 127.0.0.1.
