#!/usr/bin/env python3
"""Compatible MK9 lobby prototype (original implementation).

Protocol shape follows the public MK9 by Lauta lobby documentation:
JSON messages over WebSocket, one lobby per ?game= value, room relay via
sig messages, quick match, global chat, and GET /ice for STUN/TURN config.

No game files are served. ICE servers are supplied by deployment config;
the default only advertises a public STUN server and no TURN credentials.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import socket
import struct
import threading
import time
import urllib.parse
from dataclasses import dataclass, field

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_MESSAGE = 256 * 1024
ROOM_RE = re.compile(r"^[A-Za-z0-9]{4,8}$")
NAME_RE = re.compile(r"^[\w .\-]{1,24}$", re.UNICODE)


def now_ms() -> int:
    return int(time.time() * 1000)


def ws_accept(key: str) -> str:
    digest = hashlib.sha1((key + GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_frame(payload: bytes, opcode: int = 1) -> bytes:
    header = bytearray([0x80 | opcode])
    n = len(payload)
    if n < 126:
        header.append(n)
    elif n < 65536:
        header.append(126)
        header += struct.pack("!H", n)
    else:
        header.append(127)
        header += struct.pack("!Q", n)
    return bytes(header) + payload


class FrameReader:
    def __init__(self, conn: socket.socket, initial: bytes = b"", on_ping=None):
        self.conn = conn
        self.buf = bytearray(initial)
        self.on_ping = on_ping

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.conn.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def read_message(self) -> str | None:
        payload = bytearray()
        while True:
            first, second = self._read_exact(2)
            fin = bool(first & 0x80)
            opcode = first & 0x0F
            masked = bool(second & 0x80)
            length = second & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            if length > MAX_MESSAGE:
                raise ConnectionError("message too large")
            mask = self._read_exact(4) if masked else b""
            data = bytearray(self._read_exact(length)) if length else bytearray()
            if masked:
                for i in range(len(data)):
                    data[i] ^= mask[i % 4]
            if not masked:
                # RFC 6455: a server must close on an unmasked client frame
                raise ConnectionError("unmasked client frame")
            if opcode == 8:  # close
                return None
            if opcode == 9:  # ping: answer without losing fragment state
                if self.on_ping:
                    self.on_ping(bytes(data))
                continue
            if opcode == 10:
                continue
            if opcode not in (0, 1, 2):
                raise ConnectionError("bad opcode")
            payload += data
            if len(payload) > MAX_MESSAGE:
                raise ConnectionError("message too large")
            if fin:
                return payload.decode("utf-8", "replace")


class PingFrame(Exception):
    def __init__(self, payload: bytes):
        self.payload = payload


@dataclass(eq=False)
class Client:
    conn: socket.socket
    addr: tuple
    game: str = "mk9pc"
    name: str = ""
    wanted_name: str = ""
    country: str = ""
    sub: bool = True
    hosted_room: str = ""
    guest_room: str = ""
    guest_id: str = ""
    send_lock: threading.Lock = field(default_factory=threading.Lock)
    msg_times: list[float] = field(default_factory=list)
    chat_times: list[float] = field(default_factory=list)
    pending_host_msg: dict | None = None
    outbox: list[bytes] = field(default_factory=list)
    outbox_cv: threading.Condition = field(default_factory=threading.Condition)
    sender_started: bool = False
    closed: bool = False

    def _sender(self) -> None:
        while True:
            with self.outbox_cv:
                while not self.outbox and not self.closed:
                    self.outbox_cv.wait(timeout=30)
                if self.closed and not self.outbox:
                    return
                frame = self.outbox.pop(0)
            try:
                with self.send_lock:
                    self.conn.sendall(frame)
            except OSError:
                self.closed = True
                try:
                    self.conn.close()
                except OSError:
                    pass
                return

    def _enqueue(self, frame: bytes) -> bool:
        if self.closed:
            return False
        with self.outbox_cv:
            if len(self.outbox) > 512:
                return False  # slow consumer: drop rather than block everyone
            self.outbox.append(frame)
            if not self.sender_started:
                self.sender_started = True
                threading.Thread(target=self._sender, daemon=True).start()
            self.outbox_cv.notify()
        return True

    def send(self, obj: dict) -> bool:
        data = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return self._enqueue(encode_frame(data))

    def send_pong(self, payload: bytes) -> None:
        self._enqueue(encode_frame(payload, opcode=10))

    def close(self) -> None:
        self.closed = True
        with self.outbox_cv:
            self.outbox_cv.notify_all()
        try:
            self.conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.conn.close()
        except OSError:
            pass


@dataclass
class Room:
    code: str
    host: Client | None
    title: str
    open: bool
    mode: str
    status: str
    since: int
    guests: dict[str, Client] = field(default_factory=dict)
    pending_host: list[dict] = field(default_factory=list)
    pending_guests: dict[str, list[dict]] = field(default_factory=dict)
    touched: float = field(default_factory=time.monotonic)


class Lobby:
    def __init__(self, ice_servers: list | None = None):
        self.lock = threading.RLock()
        self.clients: set[Client] = set()
        self.rooms: dict[tuple[str, str], Room] = {}
        self.history: dict[str, list[dict]] = {}
        self.chat_id = 0
        self.notice: dict | None = None
        self.ice_servers = ice_servers if ice_servers is not None else [
            {"urls": ["stun:stun.cloudflare.com:3478"]}
        ]

    def online_count(self, game: str) -> int:
        return sum(1 for c in self.clients if c.game == game and c.name)

    def room_list(self, game: str) -> list[dict]:
        out = []
        for (g, code), room in sorted(self.rooms.items(), key=lambda kv: kv[1].since):
            if g != game or not room.open:
                continue
            if room.host is None:
                continue
            out.append({
                "room": code,
                "title": room.title,
                "host": room.host.name,
                "cc": room.host.country,
                "status": room.status,
                "since": room.since,
            })
        return out

    def broadcast_rooms(self, game: str) -> None:
        msg = {"t": "rooms", "rooms": self.room_list(game), "online": self.online_count(game)}
        for c in list(self.clients):
            if c.game == game and c.sub:
                c.send(msg)

    def broadcast_online(self, game: str) -> None:
        msg = {"t": "online", "n": self.online_count(game)}
        for c in list(self.clients):
            if c.game == game and c.sub:
                c.send(msg)

    def validate_name(self, client: Client, raw: str) -> tuple[str, bool, str]:
        name = " ".join(str(raw or "").split())[:24]
        if not name or not NAME_RE.match(name):
            return "", False, "empty"
        if name.lower() == "lauta":
            return name, False, "reserved"
        with self.lock:
            taken = any(c is not client and c.game == client.game and c.name.lower() == name.lower()
                        for c in self.clients)
        if taken:
            return name, False, "token"
        return name, True, ""

    def set_name(self, client: Client, raw: str, country: str = "") -> None:
        name, ok, error = self.validate_name(client, raw)
        with self.lock:
            client.wanted_name = name
            if not ok and error == "token":
                # A restarted game can reconnect while its previous lobby
                # socket is still half-open. The stale same-name connection
                # made the new profile show "token" and its room never
                # registered, so guests got no room welcome. This private
                # lobby has no account token; newest same-name connection
                # takes over and the stale socket is closed.
                duplicates = [c for c in self.clients if c is not client
                              and c.game == client.game
                              and c.name.lower() == name.lower()]
                for stale in duplicates:
                    self.clients.discard(stale)
                    if stale.hosted_room:
                        room = self.rooms.get((stale.game, stale.hosted_room))
                        if room and room.host is stale:
                            room.host = None
                    stale.close()
                ok, error = True, ""
            if ok:
                client.name = name
            if country:
                client.country = str(country)[:2].upper()
            client.send({"t": "me", "name": client.name or name, "ok": ok, "error": error})
            self.broadcast_online(client.game)
            self.broadcast_rooms(client.game)

    def welcome(self, client: Client) -> None:
        with self.lock:
            client.send({
                "t": "welcome",
                "online": self.online_count(client.game),
                "rooms": self.room_list(client.game),
                "notice": self.notice,
                "history": list(self.history.get(client.game, []))[-50:],
            })

    def add_client(self, client: Client) -> None:
        with self.lock:
            self.clients.add(client)

    def remove_client(self, client: Client) -> None:
        with self.lock:
            self.clients.discard(client)
            if client.hosted_room:
                room = self.rooms.get((client.game, client.hosted_room))
                if room and room.host is client:
                    # Host game restarts for the session: keep room/guests and
                    # queue signaling until the new host connection re-hosts.
                    room.host = None
            if client.guest_room:
                room = self.rooms.get((client.game, client.guest_room))
                if room and room.guests.get(client.guest_id) is client:
                    room.guests.pop(client.guest_id, None)
            self.broadcast_rooms(client.game)
            self.broadcast_online(client.game)

    def cleanup(self) -> None:
        # Hostless rooms are kept for a session restart, not forever:
        # expire them (and guest-only/profile rooms) after 10 idle minutes
        # so pending queues and room codes cannot leak without bound.
        now = time.monotonic()
        dead = [key for key, room in self.rooms.items()
                if room.host is None and now - room.touched > 600]
        for key in dead:
            self.rooms.pop(key, None)

    def rate_limited(self, client: Client, kind: str) -> bool:
        now = time.monotonic()
        client.msg_times = [t for t in client.msg_times if now - t < 10]
        client.msg_times.append(now)
        if kind == "chat":
            client.chat_times = [t for t in client.chat_times if now - t < 10]
            client.chat_times.append(now)
            return len(client.chat_times) > 20
        # sig carries ICE candidates, room pings (3 s), avatar transfers:
        # a generous ceiling that still bounds a flooding client
        return len(client.msg_times) > 600

    def handle(self, client: Client, msg: dict) -> None:
        if not isinstance(msg, dict):
            return
        t = msg.get("t")
        if self.rate_limited(client, t):
            if t == "chat":
                client.send({"t": "error", "text": "slow"})
            return
        with self.lock:
            self.cleanup()
            if t == "hello":
                client.sub = bool(msg.get("sub", True))
                self.set_name(client, msg.get("name", ""), msg.get("country", ""))
                self.welcome(client)
                if client.pending_host_msg is not None:
                    pending = client.pending_host_msg
                    client.pending_host_msg = None
                    self.handle(client, pending)
            elif t == "name":
                self.set_name(client, msg.get("name", ""), msg.get("country", ""))
                if client.pending_host_msg is not None:
                    pending = client.pending_host_msg
                    client.pending_host_msg = None
                    self.handle(client, pending)
            elif t == "sub":
                client.sub = bool(msg.get("sub", msg.get("on", True)))
            elif t == "ping":
                client.send({"t": "pong"})
            elif t == "chat":
                text = str(msg.get("text", "")).strip()[:300]
                if not client.name or not text:
                    return
                if "http://" in text or "https://" in text:
                    client.send({"t": "error", "text": "links"})
                    return
                self.chat_id += 1
                line = {"t": "chat", "id": self.chat_id, "name": client.name,
                        "cc": client.country, "text": text, "at": now_ms(), "staff": False}
                hist = self.history.setdefault(client.game, [])
                hist.append(line)
                del hist[:-200]
                for c in list(self.clients):
                    if c.game == client.game and c.sub:
                        c.send(line)
            elif t == "host":
                code = str(msg.get("room", "")).upper()
                if not ROOM_RE.match(code):
                    client.send({"t": "error", "text": "room"})
                    return
                if not (client.name or client.wanted_name):
                    # The game queues host registration before connecting; its
                    # sender thread can flush it before the hello that carries
                    # the player name. Keep it and apply after hello/name.
                    client.pending_host_msg = dict(msg)
                    return
                old = self.rooms.get((client.game, code))
                # Session restart uses the same player name while the room's
                # previous connection may still be registered. That made
                # validate_name return "token", left client.name empty, and
                # this host registration was rejected; ICE offers then went
                # to the stale host or nowhere. Same-name re-host of the same
                # room is a takeover by the restarted game.
                if not client.name:
                    same_room = old is not None and (
                        old.host is None or old.host.name.lower() == client.wanted_name.lower())
                    duplicate = [c for c in self.clients if c is not client
                                 and c.game == client.game
                                 and c.name.lower() == client.wanted_name.lower()]
                    if not same_room and not duplicate:
                        client.send({"t": "error", "text": "room"})
                        return
                    client.name = client.wanted_name
                    for stale in duplicate:
                        self.clients.discard(stale)
                        stale.close()
                if (old is not None and old.host is not None
                        and old.host is not client
                        and old.host.name.lower() != client.name.lower()):
                    # another connected player owns this room code
                    client.send({"t": "error", "text": "room"})
                    return
                guests = old.guests if old else {}
                pending = old.pending_host if old else []
                room = Room(code=code, host=client, title=str(msg.get("title", ""))[:80],
                            open=bool(msg.get("open", True)), mode=str(msg.get("mode", "fight"))[:16],
                            status=("playing" if msg.get("status") == "playing" else "waiting"),
                            since=old.since if old else now_ms(),
                            guests=guests, pending_host=[],
                            pending_guests=old.pending_guests if old else {})
                self.rooms[(client.game, code)] = room
                client.hosted_room = code
                for queued in pending:
                    client.send(queued)
                self.broadcast_rooms(client.game)
            elif t == "unhost":
                if client.hosted_room:
                    room = self.rooms.get((client.game, client.hosted_room))
                    # a stale connection must not delete the room its
                    # restarted successor now hosts
                    if room is not None and room.host is client:
                        self.rooms.pop((client.game, client.hosted_room), None)
                    client.hosted_room = ""
                    self.broadcast_rooms(client.game)
            elif t == "join":
                code = str(msg.get("room", "")).upper()
                gid = str(msg.get("id", ""))[:32]
                if code and not ROOM_RE.match(code):
                    return
                if client.guest_room and (client.guest_room != code
                                          or client.guest_id != gid):
                    old = self.rooms.get((client.game, client.guest_room))
                    if old and old.guests.get(client.guest_id) is client:
                        old.guests.pop(client.guest_id, None)
                client.guest_room = code
                client.guest_id = gid
                if not code:
                    return  # leaving the room (join "" / "")
                room = self.rooms.get((client.game, code))
                if room is None:
                    room = Room(code=code, host=None, title="", open=False,
                                mode="fight", status="playing", since=now_ms())
                    self.rooms[(client.game, code)] = room
                room.touched = time.monotonic()
                if gid:
                    existing = room.guests.get(gid)
                    if (existing is not None and existing is not client
                            and existing.name.lower() != client.name.lower()):
                        return  # guest id already held by another player
                    room.guests[gid] = client
                    for queued in room.pending_guests.pop(gid, []):
                        client.send(queued)
            elif t == "quick":
                # 1v1 quick match: the longest-waiting open room, never a
                # 2v2 ("2v2 · ") or King of the Hill ("KOTH · ") room, and
                # the room given out is marked playing (room.cpp expects
                # this) so it is not handed to a second seeker as well.
                mode = str(msg.get("mode", "fight"))
                waiting = [r for (g, _), r in self.rooms.items()
                           if g == client.game and r.host is not None and r.open
                           and r.status == "waiting" and r.host is not client
                           and r.mode == mode
                           and not r.title.startswith("2v2 \u00b7 ")
                           and not r.title.startswith("KOTH \u00b7 ")]
                waiting.sort(key=lambda r: r.since)
                if waiting:
                    waiting[0].status = "playing"
                    waiting[0].touched = time.monotonic()
                    client.send({"t": "match", "room": waiting[0].code})
                    self.broadcast_rooms(client.game)
                else:
                    client.send({"t": "match", "room": ""})
            elif t == "sig":
                code = str(msg.get("room", "")).upper()
                room = self.rooms.get((client.game, code))
                if not room:
                    return
                room.touched = time.monotonic()
                data = msg.get("data")
                # Room control and ICE signaling only from the room's own
                # host/guests: knowing a code must not let a stranger forge
                # ready/start/bye or ICE offers. Profile-card messages
                # ("pf") are the exception: the asker is not a member of
                # the profile room it asks (profiles.cpp).
                is_pf = isinstance(data, dict) and "pf" in data
                is_member = (room.host is client
                             or client in room.guests.values())
                if not is_pf and not is_member:
                    return
                target = None
                queued = {"t": "sig", "room": code, "data": msg.get("data")}
                if msg.get("to") == "host":
                    target = room.host
                    if target is None:
                        room.pending_host.append(queued)
                        del room.pending_host[:-64]
                elif msg.get("to") == "guest":
                    gid = str(msg.get("id", ""))
                    target = room.guests.get(gid)
                    if target is None and gid:
                        pending = room.pending_guests.setdefault(gid, [])
                        pending.append(queued)
                        del pending[:-64]
                if target is not None and target is not client:
                    target.send(queued)


def read_http_head(conn: socket.socket) -> tuple[str, dict[str, str], bytes]:
    data = bytearray()
    while b"\r\n\r\n" not in data and len(data) < 65536:
        chunk = conn.recv(4096)
        if not chunk:
            raise ConnectionError("closed")
        data += chunk
    head_bytes, _, leftover = bytes(data).partition(b"\r\n\r\n")
    head = head_bytes.decode("iso-8859-1", "replace")
    lines = head.split("\r\n")
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    return lines[0], headers, leftover


def serve_client(conn: socket.socket, addr, lobby: Lobby) -> None:
    client = None
    try:
        conn.settimeout(90)
        request_line, headers, leftover = read_http_head(conn)
        parts = request_line.split(" ")
        if len(parts) < 2:
            return
        parsed = urllib.parse.urlparse(parts[1])
        if parsed.path == "/ice":
            body = json.dumps(lobby.ice_servers).encode()
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Content-Length: " + str(len(body)).encode() +
                         b"\r\nConnection: close\r\n\r\n" + body)
            return
        if parsed.path == "/health":
            body = b'{"ok":true}'
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                         b"Content-Length: " + str(len(body)).encode() +
                         b"\r\nConnection: close\r\n\r\n" + body)
            return
        key = headers.get("sec-websocket-key", "")
        if parsed.path != "/lobby" or not key:
            conn.sendall(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            return
        query = urllib.parse.parse_qs(parsed.query)
        game = (query.get("game") or ["mk9pc"])[0][:32] or "mk9pc"
        response = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {ws_accept(key)}\r\n\r\n"
        )
        conn.sendall(response.encode("ascii"))
        client = Client(conn=conn, addr=addr, game=game)
        lobby.add_client(client)
        reader = FrameReader(conn, initial=leftover, on_ping=client.send_pong)
        while True:
            text = reader.read_message()
            if text is None:
                break
            try:
                msg = json.loads(text)
            except json.JSONDecodeError:
                continue
            lobby.handle(client, msg)
    except (ConnectionError, OSError, socket.timeout):
        pass
    finally:
        if client is not None:
            lobby.remove_client(client)
            client.close()
        try:
            conn.close()
        except OSError:
            pass


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("port", nargs="?", type=int, default=int(os.environ.get("PORT", "8791")))
    ap.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0" if os.environ.get("PORT") else "127.0.0.1"))
    ap.add_argument("--ice-json", default=os.environ.get("MK9_ICE_JSON", ""))
    args = ap.parse_args()
    ice = json.loads(args.ice_json) if args.ice_json else None
    lobby = Lobby(ice)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((args.host, args.port))
        srv.listen(128)
        print(f"lobby listening on ws://{args.host}:{args.port}/lobby?game=mk9pc", flush=True)
        while True:
            conn, addr = srv.accept()
            threading.Thread(target=serve_client, args=(conn, addr, lobby), daemon=True).start()


if __name__ == "__main__":
    main()
