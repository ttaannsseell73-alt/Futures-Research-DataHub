"""TANSEL V5 agent: connects this PC to the gateway hub over an outbound WebSocket.

All command execution and every safety rule stay in the existing V4 bridge (bridge_agent.py and its
v4_safe_* installs): this file only replaces the Supabase polling transport.

    py -3 v5_agent.py            (normal run)
    py -3 v5_agent.py --check    (read config, import bridge, print allowed commands, exit)

Config: %LOCALAPPDATA%\\ChatGPTBridge\\v5_agent.json
    {"hub_url": "wss://<service>.onrender.com/agent", "device": "MAIN-PC", "token": "<V5 agent token>"}
The token is never logged. Executed command ids and results are kept in v5_agent.sqlite3 next to it,
so a command that arrives twice (reconnect, re-send) is never executed twice.
"""
import asyncio
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

STATE = Path(os.environ.get("LOCALAPPDATA", ".")) / "ChatGPTBridge"
CFG_PATH = STATE / "v5_agent.json"
DB_PATH = STATE / "v5_agent.sqlite3"
BRIDGE_DIR = Path(os.environ.get("V5_BRIDGE_DIR", Path(__file__).resolve().parent))
PING_SECONDS = 25
KEEP_DAYS = 7


def log(msg: str) -> None:
    line = time.strftime("%Y-%m-%d %H:%M:%S ") + msg
    print(line, flush=True)
    try:
        with open(STATE / "v5_agent.log", "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


class Store:
    """Executed commands: id -> result. 'acked' = hub confirmed it received the result."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path), isolation_level=None)
        self.db.execute("create table if not exists done(id text primary key, result text, at real, acked int default 0)")
        self.db.execute("delete from done where at < ?", (time.time() - KEEP_DAYS * 86400,))

    def get(self, cid: str):
        row = self.db.execute("select result from done where id=?", (cid,)).fetchone()
        return json.loads(row[0]) if row else None

    def claim(self, cid: str) -> bool:
        """Mark as started before executing; False if this id was seen before."""
        try:
            self.db.execute("insert into done(id, result, at) values(?, ?, ?)", (cid, json.dumps({"ok": False, "payload": {
                "error": "interrupted before completion; not re-run", "type": "InterruptedCommand"}}), time.time()))
            return True
        except sqlite3.IntegrityError:
            return False

    def put(self, cid: str, result: dict) -> None:
        self.db.execute("update done set result=? where id=?", (json.dumps(result, ensure_ascii=False, default=str), cid))

    def ack(self, cid: str) -> None:
        self.db.execute("update done set acked=1 where id=?", (cid,))

    def unacked(self):
        return [(r[0], json.loads(r[1])) for r in self.db.execute(
            "select id, result from done where acked=0 and at > ?", (time.time() - 6 * 3600,))]


def load_bridge():
    """Import the V4 bridge (all ops + safety installs) without starting its polling loop."""
    sys.path.insert(0, str(BRIDGE_DIR))
    import bridge_agent  # noqa: E402  (module import runs the v4_safe_* installs, not main())
    return bridge_agent


async def run(cfg: dict, bridge, store: Store) -> None:
    import websockets  # pip install websockets
    url, device, token = cfg["hub_url"], cfg["device"].upper(), cfg["token"]
    headers = {"Authorization": "Bearer " + token, "X-Device": device}
    lock = asyncio.Lock()   # one command at a time, same as the V4 polling loop
    delay = 2
    while True:
        try:
            async with websockets.connect(url, additional_headers=headers, max_size=8 * 1024 * 1024,
                                          ping_interval=None, open_timeout=90) as ws:
                log(f"connected to hub as {device}")
                delay = 2
                for cid, result in store.unacked():   # results the hub may not have
                    await ws.send(json.dumps({"type": "result", "id": cid, **result}, ensure_ascii=False, default=str))

                async def pinger():
                    while True:
                        await asyncio.sleep(PING_SECONDS)
                        await ws.send('{"type":"ping"}')

                async def handle(msg: dict):
                    cid = str(msg.get("id", ""))
                    if not cid.startswith("v5-"):
                        return
                    async with lock:
                        if not store.claim(cid):
                            result = store.get(cid)   # seen before: send stored result, never re-run
                            log(f"{cid} repeat, stored result re-sent")
                        else:
                            started = time.time()
                            try:
                                payload = await asyncio.to_thread(bridge.execute, {
                                    "command_type": msg.get("command_type"), "payload": msg.get("payload") or {}})
                                result = {"ok": True, "payload": payload}
                            except Exception as exc:
                                result = {"ok": False, "payload": {"error": str(exc), "type": type(exc).__name__}}
                            store.put(cid, result)
                            log(f"{cid} {msg.get('command_type')} ok={result['ok']} {time.time() - started:.1f}s")
                    await ws.send(json.dumps({"type": "result", "id": cid, **result}, ensure_ascii=False, default=str))

                ping_task = asyncio.create_task(pinger())
                tasks = set()
                try:
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except ValueError:
                            continue
                        if msg.get("type") == "command":
                            t = asyncio.create_task(handle(msg))
                            tasks.add(t)
                            t.add_done_callback(tasks.discard)
                        elif msg.get("type") == "ack":
                            store.ack(str(msg.get("id", "")))
                finally:
                    ping_task.cancel()
        except Exception as exc:
            log(f"hub connection lost: {type(exc).__name__}; retry in {delay}s")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


def main() -> None:
    cfg = json.loads(CFG_PATH.read_text(encoding="utf-8-sig"))
    for k in ("hub_url", "device", "token"):
        if not cfg.get(k):
            raise SystemExit(f"v5_agent.json missing {k}")
    if not (cfg["hub_url"].startswith("wss://") or cfg["hub_url"].startswith("ws://127.0.0.1")):
        raise SystemExit("hub_url must start with wss://")
    bridge = load_bridge()
    if "--check" in sys.argv:
        print("device:", cfg["device"], "| hub:", cfg["hub_url"])
        print("commands:", ", ".join(sorted(bridge.OPS)))
        return
    asyncio.run(run(cfg, bridge, Store(DB_PATH)))


if __name__ == "__main__":
    main()
