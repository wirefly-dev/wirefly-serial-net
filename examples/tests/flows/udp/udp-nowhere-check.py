import asyncio

LABEL = 'UDP · No destination is an error'
SETTLE = 2.0


def verdict(msgs):
    shown = [m['error']['message'] for m in msgs]
    return len(msgs) == 1 and 'no destination' in shown[0], shown


async def decide(send):
    await asyncio.sleep(SETTLE)
    msgs = context.get("msgs", [])
    try:
        ok, shown = verdict(msgs)
    except Exception as exc:
        ok, shown = False, repr(exc)
    ok = bool(ok)
    node.status("green" if ok else "red", "as expected" if ok else f"got {shown!r}"[:120])
    await send({"payload": shown, "ok": ok, "topic": LABEL})


def on_message(msg, send):
    msgs = context.get("msgs", []) + [msg]
    context.set("msgs", msgs)
    if len(msgs) == 1:
        context.set("task", asyncio.ensure_future(decide(send)))
