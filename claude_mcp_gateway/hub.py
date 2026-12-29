"""V5 hub: PCs connect here over an outbound WebSocket; no Supabase, no polling.

The hub implements the same `call(action, body)` contract as `server.Bridge`, so the Gateway
(tools, auth, limits, audit) is unchanged:

    invoke  -> send to device, wait up to wait_seconds, return {command_id, completed, result}
    enqueue -> send to device, return {command_id, completed: False} at once
    result  -> {command_id, completed, result} for a known command
    health  -> connected devices

Reliability:
    * Every command has a hub-generated command_id. The agent stores executed ids and their results
      (sqlite) and never executes the same id twice; a re-sent id gets the stored result back.
    * If the socket drops, the hub re-sends unfinished commands when the device reconnects, and the
      agent re-sends results the hub has not acknowledged.
    * A command is only accepted when its device is connected, so "not sent" is never ambiguous.
"""
import asyncio
import hmac
import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Mapping

COMMAND_TTL_SECONDS = 6 * 3600
MAX_COMMANDS = 2000
MAX_FRAME_BYTES = 4 * 1024 * 1024
PING_SECONDS = 30


@dataclass
class Command:
    id: str
    device: str
    command_type: str
    payload: dict[str, Any]
    created: float
    done: asyncio.Event = field(default_factory=asyncio.Event)
    result: dict[str, Any] | None = None
    sent: bool = False


def parse_agent_tokens(raw: str) -> dict[str, str]:
    """V5_AGENT_TOKENS='{"MAIN-PC": "<long secret>", "CASPER": "<long secret>"}'"""
    try:
        data = json.loads(raw or "{}")
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    return {str(k).upper(): str(v) for k, v in data.items() if isinstance(v, str) and len(v) >= 24}


class Hub:
    def __init__(self, agent_tokens: Mapping[str, str], clock=time.monotonic):
        self.tokens = dict(agent_tokens)
        self.clock = clock
        self.sockets: dict[str, Any] = {}          # device -> starlette WebSocket
        self.seen: dict[str, float] = {}           # device -> last message time
        self.commands: dict[str, Command] = {}

    # -- agent side -------------------------------------------------------
    def authenticate(self, headers: Mapping[bytes, bytes] | list) -> str | None:
        h = dict(headers) if not isinstance(headers, dict) else headers
        auth = h.get(b"authorization", b"").decode("latin-1")
        device = h.get(b"x-device", b"").decode("latin-1").strip().upper()
        want = self.tokens.get(device)
        if not want or not auth.startswith("Bearer "):
            return None
        return device if hmac.compare_digest(auth[7:].encode(), want.encode()) else None

    async def serve_agent(self, ws, device: str) -> None:
        old = self.sockets.get(device)
        if old is not None:
            try:
                await old.close(code=4000)
            except Exception:
                pass
        self.sockets[device] = ws
        self.seen[device] = self.clock()
        print(json.dumps({"event": "agent_connected", "device": device}), flush=True)
        try:
            for cmd in list(self.commands.values()):   # re-send unfinished commands
                if cmd.device == device and cmd.result is None:
                    await self._send(ws, cmd)
            while True:
                text = await ws.receive_text()
                self.seen[device] = self.clock()
                if len(text) > MAX_FRAME_BYTES:
                    continue
                try:
                    msg = json.loads(text)
                except ValueError:
                    continue
                kind = msg.get("type")
                if kind == "ping":
                    await ws.send_text('{"type":"pong"}')
                elif kind == "result":
                    cid = str(msg.get("id", ""))
                    cmd = self.commands.get(cid)
                    if cmd is not None and cmd.device == device and cmd.result is None:
                        cmd.result = {"ok": bool(msg.get("ok")), "payload": msg.get("payload")}
                        cmd.done.set()
                    await ws.send_text(json.dumps({"type": "ack", "id": cid}))
        except Exception:
            pass
        finally:
            if self.sockets.get(device) is ws:
                del self.sockets[device]
            print(json.dumps({"event": "agent_disconnected", "device": device}), flush=True)

    async def _send(self, ws, cmd: Command) -> None:
        await ws.send_text(json.dumps({"type": "command", "id": cmd.id, "command_type": cmd.command_type,
                                       "payload": cmd.payload}, ensure_ascii=False))
        cmd.sent = True

    # -- gateway side (same contract as server.Bridge.call) ---------------
    def _gc(self) -> None:
        now = self.clock()
        for cid, cmd in list(self.commands.items()):
            if now - cmd.created > COMMAND_TTL_SECONDS:
                del self.commands[cid]
        while len(self.commands) > MAX_COMMANDS:
            self.commands.pop(next(iter(self.commands)))

    @staticmethod
    def _view(cmd: Command) -> dict[str, Any]:
        if cmd.result is None:
            return {"command_id": cmd.id, "completed": False, "status": "running"}
        r = cmd.result
        return {"command_id": cmd.id, "completed": True,
                "result": {"status": "done" if r["ok"] else "failed", "ok": r["ok"], "payload": r["payload"]}}

    async def call(self, action: str, body: dict[str, Any], read_timeout: float = 30.0) -> tuple[int, dict[str, Any]]:
        from server import UpstreamError  # late import: server imports hub
        if action == "health":
            now = self.clock()
            return 200, {"ok": True, "devices": {d: {"connected": True, "last_seen_s": round(now - self.seen.get(d, now), 1)}
                                                 for d in self.sockets},
                         "known_devices": sorted(self.tokens)}
        if action == "result":
            cmd = self.commands.get(str(body.get("command_id", "")))
            if cmd is None:
                raise UpstreamError("unknown_command_id")
            return 200, self._view(cmd)
        if action not in ("invoke", "enqueue"):
            raise UpstreamError("forbidden_action")
        device = str(body.get("target_device") or "MAIN-PC").upper()
        ws = self.sockets.get(device)
        if ws is None:
            raise UpstreamError("device_offline")   # nothing sent: not ambiguous
        self._gc()
        cmd = Command(id="v5-" + uuid.uuid4().hex, device=device, command_type=str(body["command_type"]),
                      payload=dict(body.get("payload") or {}), created=self.clock())
        self.commands[cmd.id] = cmd
        try:
            await self._send(ws, cmd)
        except Exception:
            # The frame may have left; the agent dedupes by id and the hub re-sends on reconnect.
            raise UpstreamError("upstream_transport_error", ambiguous=True) from None
        if action == "enqueue":
            return 202, {"command_id": cmd.id, "completed": False}
        wait = max(0.0, min(float(body.get("wait_seconds") or 22), read_timeout))
        try:
            await asyncio.wait_for(cmd.done.wait(), timeout=wait)
        except asyncio.TimeoutError:
            pass
        return 200, self._view(cmd)
