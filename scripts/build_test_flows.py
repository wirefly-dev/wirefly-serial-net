"""Writes examples/tests: the test flows of the pack, run in a real Wirefly (tests/test_flows.py).

No hardware: the nodes talk to each other on 127.0.0.1. The serial port opens `socket://127.0.0.1:<port>`,
served by a TCP node of the same flow. Each check is a small flow ending in a Function that gathers what
arrives and decides after SETTLE seconds, a Light on the Tests page, and a link to the Summary tab.

    uv run python scripts/build_test_flows.py
"""

from __future__ import annotations

import shutil
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parent.parent / "examples" / "tests"
CHANNEL = "serial-net-tests-results"
LOCAL = "127.0.0.1"

TABS = {
    "udp": "UDP",
    "tcp": "TCP",
    "serial": "Serial port",
}


@dataclass
class Check:
    tab: str
    slug: str
    label: str
    nodes: list[dict[str, Any]]  # ids local to the check; a wire to "check" reaches the deciding Function
    verdict: str  # body of verdict(msgs) -> (ok, shown)


def n(id_: str, type_: str, x: int, dy: int, config: dict[str, Any] | None = None, to: list[str] | None = None) -> dict:
    return {"id": id_, "type": type_, "x": x, "y": dy, "config": config or {}, "wires": [to] if to is not None else []}


def inject(payload: Any, to: str, x: int = 0, dy: int = 0, id_: str = "in") -> dict:
    return n(
        id_,
        "inject",
        x,
        dy,
        {
            "name": "send",
            "once": True,
            "payload": yaml.safe_dump(payload, default_flow_style=True).strip()
            if not isinstance(payload, str)
            else payload,
        },
        [to],
    )


def fn(id_: str, code: str, to: list[str], x: int, dy: int = 0) -> dict:
    body = textwrap.indent(textwrap.dedent(code).strip(), "    ")
    return n(id_, "function", x, dy, {"name": id_, "code": f"def on_message(msg, send):\n{body}\n"}, to)


CHECKS = [
    Check(
        "udp",
        "json",
        "JSON goes and comes back as JSON",
        [
            inject('{"t": 21.5}', "out"),
            n("out", "udp", 230, 0, {"host": LOCAL, "port": 47101}, []),
            n("listen", "udp", 460, 0, {"listen": 47101}, ["check"]),
        ],
        "m = msgs[0]\nreturn m['payload'] == {'t': 21.5} and m['remote']['host'] == '127.0.0.1', m['payload']",
    ),
    Check(
        "udp",
        "reply",
        "A reply reaches the sender",
        [
            inject('"ping"', "a"),
            n("a", "udp", 230, 0, {"listen": 47103, "host": LOCAL, "port": 47102}, ["check"]),
            n("b", "udp", 460, 60, {"listen": 47102}, ["pong"]),
            fn(
                "pong",
                """
                msg["host"], msg["port"], msg["payload"] = msg["remote"]["host"], msg["remote"]["port"], "pong"
                return msg
            """,
                ["b"],
                690,
                60,
            ),
        ],
        "return [m['payload'] for m in msgs] == ['pong'], [m['payload'] for m in msgs]",
    ),
    Check(
        "udp",
        "nowhere",
        "No destination is an error",
        [
            inject('"lost"', "out"),
            n("out", "udp", 230, 0, {}, []),
            n("catch", "catch", 460, 0, {"scope": "selected nodes", "nodes": ["out"]}, ["check"]),
        ],
        "shown = [m['error']['message'] for m in msgs]\nreturn len(msgs) == 1 and 'no destination' in shown[0], shown",
    ),
    Check(
        "tcp",
        "lines",
        "A client's lines reach the server",
        [
            inject('"hello"', "client"),
            n("client", "tcp", 230, 0, {"host": LOCAL, "port": 47111}, []),
            n("server", "tcp", 460, 0, {"mode": "server", "host": LOCAL, "port": 47111}, ["check"]),
        ],
        "m = msgs[0]\nreturn len(msgs) == 1 and m['payload'] == 'hello' and len(m['_session']['id']) == 8, msgs",
    ),
    Check(
        "tcp",
        "reply",
        "The server replies to its client",
        [
            inject("[1, 2]", "client"),
            n("client", "tcp", 230, 0, {"host": LOCAL, "port": 47112}, ["check"]),
            n("server", "tcp", 460, 60, {"mode": "server", "host": LOCAL, "port": 47112}, ["ack"]),
            fn(
                "ack",
                """
                msg["payload"] = {"got": msg["payload"]}
                return msg
            """,
                ["server"],
                690,
                60,
            ),
        ],
        "return [m['payload'] for m in msgs] == [{'got': [1, 2]}], [m['payload'] for m in msgs]",
    ),
    Check(
        "serial",
        "write",
        "Writes a line to the port",
        [
            inject('{"cmd": "on"}', "port"),
            n("port", "serial-port", 230, 0, {"port": f"socket://{LOCAL}:47121"}, []),
            n("device", "tcp", 460, 0, {"mode": "server", "host": LOCAL, "port": 47121}, ["check"]),
        ],
        "return [m['payload'] for m in msgs] == [{'cmd': 'on'}], [m['payload'] for m in msgs]",
    ),
    Check(
        "serial",
        "read",
        "Reads the device's lines",
        [
            inject('"go"', "port"),
            n("port", "serial-port", 230, 0, {"port": f"socket://{LOCAL}:47122", "output": "text"}, ["check"]),
            n("device", "tcp", 460, 60, {"mode": "server", "host": LOCAL, "port": 47122}, ["talk"]),
            fn(
                "talk",
                """
                msg["payload"] = b"temp=21\\r\\n\\r\\n42\\n"
                return msg
            """,
                ["device"],
                690,
                60,
            ),
        ],
        "shown = [m['payload'] for m in msgs]\nreturn shown == ['temp=21', '42'], shown",
    ),
]

CHECK_CODE = """\
import asyncio

LABEL = {label!r}
SETTLE = 2.0


def verdict(msgs):
{verdict}


async def decide(send):
    await asyncio.sleep(SETTLE)
    msgs = context.get("msgs", [])
    try:
        ok, shown = verdict(msgs)
    except Exception as exc:
        ok, shown = False, repr(exc)
    ok = bool(ok)
    node.status("green" if ok else "red", "as expected" if ok else f"got {{shown!r}}"[:120])
    await send({{"payload": shown, "ok": ok, "topic": LABEL}})


def on_message(msg, send):
    msgs = context.get("msgs", []) + [msg]
    context.set("msgs", msgs)
    if len(msgs) == 1:
        context.set("task", asyncio.ensure_future(decide(send)))
"""

SUMMARY_CODE = '''\
TOTAL = {total}


def on_message(msg, send):
    """Counts the results of the checks (one per Light of the Tests page)."""
    results = context.get("results", {{}})
    results[msg["topic"]] = bool(msg.get("ok"))
    context.set("results", results)
    failed = sorted(k for k, ok in results.items() if not ok)
    passed = sum(results.values())
    ok = passed == TOTAL
    text = f"{{passed}}/{{TOTAL}} passed"
    if failed:
        text += " — failed: " + ", ".join(failed)
    elif len(results) < TOTAL:
        text += f" — {{TOTAL - len(results)}} waiting"
    node.status("green" if ok else ("red" if failed else "blue"), text[:120])
    return {{"payload": text, "ok": ok, "topic": "All tests"}}
'''


def dump(path: Path, data: Any) -> None:
    path.write_text(yaml.safe_dump(data, sort_keys=False, allow_unicode=True, width=110))


def build() -> None:
    if ROOT.exists():
        shutil.rmtree(ROOT)
    flows_dir = ROOT / "flows"
    flows_dir.mkdir(parents=True)
    layouts = [
        {"id": "summary-light", "x": 0, "y": 0, "w": 3, "h": 1},
        {"id": "summary-text", "x": 3, "y": 0, "w": 9, "h": 1},
    ]
    order = ["summary"]
    for tab, title in TABS.items():
        (flows_dir / tab).mkdir()
        nodes = [n(f"{tab}-report", "link-out", 1380, -90, {"name": "to the summary", "channel": CHANNEL})]
        y = 0
        for c in [c for c in CHECKS if c.tab == tab]:
            base = f"{tab}-{c.slug}"
            label = f"{title} · {c.label}"
            check_id, light_id = f"{base}-check", f"{base}-light"
            local = {node["id"]: f"{base}-{node['id']}" for node in c.nodes} | {"check": check_id}
            for node in c.nodes:
                node = yaml.safe_load(yaml.safe_dump(node))  # a copy
                node["id"] = local[node["id"]]
                node["y"] += y
                node["wires"] = [[local[w] for w in out] for out in node["wires"]]
                if node["type"] == "catch":
                    node["config"]["nodes"] = [local[i] for i in node["config"]["nodes"]]
                nodes.append(node)
            (flows_dir / tab / f"{base}-check.py").write_text(
                CHECK_CODE.format(label=label, verdict=textwrap.indent(c.verdict, "    "))
            )
            code = {"$file": f"{tab}/{base}-check.py"}
            nodes.append(
                n(
                    check_id,
                    "function",
                    920,
                    y,
                    {"name": f"check: {c.label}", "code": code},
                    [light_id, f"{tab}-report"],
                )
            )
            nodes.append(
                n(light_id, "ui-light", 1150, y, {"name": c.label, "group": "Tests", "label": label, "property": "ok"})
            )
            i = len(layouts) - 2
            layouts.append({"id": light_id, "x": 3 * i % 12, "y": 1 + i // 4, "w": 3, "h": 1})
            y += 160
        dump(flows_dir / f"{tab}.yaml", {"id": tab, "label": title, "nodes": nodes})
        order.append(tab)

    (flows_dir / "summary").mkdir()
    (flows_dir / "summary" / "summary-count.py").write_text(SUMMARY_CODE.format(total=len(CHECKS)))
    summary = [
        n("summary-in", "link-in", 0, 0, {"name": "results", "channel": CHANNEL}, ["summary-count"]),
        n(
            "summary-count",
            "function",
            230,
            0,
            {"name": "count the results", "code": {"$file": "summary/summary-count.py"}},
            ["summary-light", "summary-text"],
        ),
        n(
            "summary-light",
            "ui-light",
            460,
            0,
            {"name": "All tests", "group": "Tests", "label": "All tests", "property": "ok"},
        ),
        n("summary-text", "ui-text", 460, 90, {"name": "Results", "group": "Tests", "label": "Results"}),
    ]
    dump(flows_dir / "summary.yaml", {"id": "summary", "label": "Summary", "nodes": summary})
    (ROOT / "dashboard.yaml").write_text(
        yaml.safe_dump({"pages": ["Tests"], "layouts": {"Tests": layouts}}, sort_keys=False)
    )
    (ROOT / "wirefly.yaml").write_text(yaml.safe_dump({"name": "serial-net-tests", "flows": order}, sort_keys=False))
    print(f"{len(CHECKS)} checks in {len(order)} tabs → {ROOT}")


if __name__ == "__main__":
    build()
