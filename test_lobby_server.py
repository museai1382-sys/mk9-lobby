import base64
import json
import os
import socket
import struct
import threading
import unittest
import urllib.request

from lobby_server import Lobby, serve_client


def client_frame(payload: bytes) -> bytes:
    mask = os.urandom(4)
    header = bytearray([0x81])
    n = len(payload)
    if n < 126:
        header.append(0x80 | n)
    elif n < 65536:
        header.append(0x80 | 126)
        header += struct.pack("!H", n)
    else:
        header.append(0x80 | 127)
        header += struct.pack("!Q", n)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return bytes(header) + mask + masked


class WS:
    def __init__(self, port, game="mk9pc"):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (f"GET /lobby?game={game} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
               "Upgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n")
        self.sock.sendall(req.encode())
        data = b""
        while b"\r\n\r\n" not in data:
            data += self.sock.recv(4096)
        assert b"101" in data.split(b"\r\n", 1)[0], data
        self.buf = data.split(b"\r\n\r\n", 1)[1]

    def send(self, obj):
        self.sock.sendall(client_frame(json.dumps(obj).encode()))

    def _exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def recv(self):
        first, second = self._exact(2)
        length = second & 0x7F
        if length == 126:
            length = struct.unpack("!H", self._exact(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", self._exact(8))[0]
        return json.loads(self._exact(length).decode())

    def recv_until(self, kind):
        for _ in range(30):
            msg = self.recv()
            if msg.get("t") == kind:
                return msg
        raise AssertionError(f"no {kind}")

    def close(self):
        self.sock.close()


class LobbyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lobby = Lobby()
        cls.srv = socket.socket()
        cls.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        cls.srv.bind(("127.0.0.1", 0))
        cls.port = cls.srv.getsockname()[1]
        cls.srv.listen(16)
        cls.stop = False

        def accept_loop():
            while not cls.stop:
                try:
                    conn, addr = cls.srv.accept()
                except OSError:
                    return
                threading.Thread(target=serve_client, args=(conn, addr, cls.lobby), daemon=True).start()

        cls.thread = threading.Thread(target=accept_loop, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.stop = True
        cls.srv.close()

    def test_room_relay_quick_and_ice(self):
        host = WS(self.port)
        guest = WS(self.port)
        try:
            host.send({"t": "hello", "v": 2, "sub": True, "name": "Host1", "country": "IR"})
            self.assertTrue(host.recv_until("me")["ok"])
            host.recv_until("welcome")
            guest.send({"t": "hello", "v": 2, "sub": True, "name": "Guest1", "country": "TR"})
            self.assertTrue(guest.recv_until("me")["ok"])
            guest.recv_until("welcome")

            host.send({"t": "host", "room": "ABC234", "title": "test", "open": True,
                       "mode": "fight", "status": "waiting"})
            rooms = guest.recv_until("rooms")["rooms"]
            self.assertEqual(rooms[0]["room"], "ABC234")

            guest.send({"t": "quick", "mode": "fight"})
            self.assertEqual(guest.recv_until("match")["room"], "ABC234")

            guest.send({"t": "join", "room": "ABC234", "id": "g1"})
            guest.send({"t": "sig", "room": "ABC234", "to": "host",
                        "data": {"hi": {"name": "Guest1", "id": "g1"}}})
            sig = host.recv_until("sig")
            self.assertEqual(sig["data"]["hi"]["name"], "Guest1")

            host.send({"t": "sig", "room": "ABC234", "to": "guest", "id": "g1",
                       "data": {"welcome": {"name": "Host1"}}})
            sig = guest.recv_until("sig")
            self.assertEqual(sig["data"]["welcome"]["name"], "Host1")

            guest.send({"t": "ping"})
            self.assertEqual(guest.recv_until("pong")["t"], "pong")
        finally:
            host.close()
            guest.close()

        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/ice", timeout=5) as r:
            ice = json.loads(r.read().decode())
        self.assertTrue(ice[0]["urls"][0].startswith("stun:"))

    def test_reserved_name(self):
        c = WS(self.port)
        try:
            c.send({"t": "hello", "v": 2, "sub": True, "name": "lauta"})
            me = c.recv_until("me")
            self.assertFalse(me["ok"])
            self.assertEqual(me["error"], "reserved")
        finally:
            c.close()

    def test_host_restart_same_name_queued_offer(self):
        host = WS(self.port); guest = WS(self.port); host2 = None
        try:
            host.send({"t":"hello","v":2,"sub":True,"name":"RestartHost","country":"IR"})
            self.assertTrue(host.recv_until("me")["ok"]); host.recv_until("welcome")
            guest.send({"t":"hello","v":2,"sub":True,"name":"RestartGuest","country":"IR"})
            self.assertTrue(guest.recv_until("me")["ok"]); guest.recv_until("welcome")
            host.send({"t":"host","room":"RST234","title":"t","open":True,"mode":"fight","status":"waiting"})
            guest.recv_until("rooms")
            guest.send({"t":"join","room":"RST234","id":"g-restart"})
            host2 = WS(self.port)
            host2.send({"t":"hello","v":2,"sub":True,"name":"RestartHost","country":"IR"})
            me = host2.recv_until("me")
            # Newest same-name connection takes over from the stale socket.
            self.assertTrue(me["ok"]); self.assertEqual(me["error"], "")
            host2.recv_until("welcome")
            host2.send({"t":"host","room":"RST234","title":"t","open":True,"mode":"fight","status":"playing"})
            guest.send({"t":"sig","room":"RST234","to":"host","data":{"ice":"offer","from":"g-restart","s":123,"sdp":"x"}})
            sig = host2.recv_until("sig")
            self.assertEqual(sig["data"]["ice"], "offer")
            host2.send({"t":"sig","room":"RST234","to":"guest","id":"g-restart","data":{"ice":"answer","s":123,"sdp":"y"}})
            self.assertEqual(guest.recv_until("sig")["data"]["ice"], "answer")
        finally:
            guest.close()
            if host2: host2.close()

    def test_host_before_hello(self):
        host = WS(self.port); guest = WS(self.port)
        try:
            # Game sender thread can flush queued host registration before hello.
            host.send({"t":"host","room":"BEF234","title":"t","open":True,"mode":"fight","status":"playing"})
            host.send({"t":"hello","v":2,"sub":True,"name":"EarlyHost","country":"IR"})
            self.assertTrue(host.recv_until("me")["ok"]); host.recv_until("welcome")
            guest.send({"t":"hello","v":2,"sub":True,"name":"EarlyGuest","country":"IR"})
            self.assertTrue(guest.recv_until("me")["ok"])
            rooms = guest.recv_until("welcome")["rooms"]
            self.assertIn("BEF234", [r["room"] for r in rooms])
            guest.send({"t":"join","room":"BEF234","id":"g-early"})
            guest.send({"t":"sig","room":"BEF234","to":"host","data":{"ice":"offer","from":"g-early","s":7,"sdp":"x"}})
            self.assertEqual(host.recv_until("sig")["data"]["ice"], "offer")
        finally:
            host.close(); guest.close()


    def test_quick_marks_playing_and_skips_2v2(self):
        host = WS(self.port); seeker = WS(self.port); seeker2 = WS(self.port)
        try:
            host.send({"t":"hello","v":2,"sub":True,"name":"QuickHost","country":"IR"})
            host.recv_until("me"); host.recv_until("welcome")
            host.send({"t":"host","room":"QCK234","title":"2v2 \u00b7 Sala de QuickHost","open":True,"mode":"fight","status":"waiting"})
            seeker.send({"t":"hello","v":2,"sub":True,"name":"QuickSeek","country":"IR"})
            seeker.recv_until("me"); seeker.recv_until("welcome")
            seeker.send({"t":"quick","mode":"fight"})
            self.assertEqual(seeker.recv_until("match")["room"], "")
            host.send({"t":"host","room":"QCK234","title":"Sala de QuickHost","open":True,"mode":"fight","status":"waiting"})
            seeker.send({"t":"quick","mode":"fight"})
            self.assertEqual(seeker.recv_until("match")["room"], "QCK234")
            seeker2.send({"t":"hello","v":2,"sub":True,"name":"QuickSeek2","country":"IR"})
            seeker2.recv_until("me"); seeker2.recv_until("welcome")
            seeker2.send({"t":"quick","mode":"fight"})
            self.assertEqual(seeker2.recv_until("match")["room"], "")
        finally:
            host.close(); seeker.close(); seeker2.close()

    def test_stranger_sig_dropped(self):
        host = WS(self.port); stranger = WS(self.port)
        try:
            host.send({"t":"hello","v":2,"sub":True,"name":"SigHost","country":"IR"})
            host.recv_until("me"); host.recv_until("welcome")
            host.send({"t":"host","room":"SIG234","title":"t","open":True,"mode":"fight","status":"waiting"})
            stranger.send({"t":"hello","v":2,"sub":True,"name":"Stranger1","country":"IR"})
            stranger.recv_until("me"); stranger.recv_until("welcome")
            stranger.send({"t":"sig","room":"SIG234","to":"host","data":{"room":"start"}})
            host.sock.settimeout(0.7)
            got = []
            try:
                while True:
                    got.append(host.recv())
            except (socket.timeout, TimeoutError):
                pass
            self.assertFalse(any(m.get("t") == "sig" for m in got), got)
        finally:
            host.close(); stranger.close()


if __name__ == "__main__":
    unittest.main()
