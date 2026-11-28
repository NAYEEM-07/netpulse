"""
Tests for NetPulse.  Run:  python -m unittest discover -s tests -v
"""

import json
import os
import socket
import sys
import threading
import time
import unittest
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from netpulse import protocol as P
from netpulse.agent import Agent
from netpulse.server import AgentState, Collector


def free_port(kind=socket.SOCK_STREAM):
    s = socket.socket(socket.AF_INET, kind)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class FramingTests(unittest.TestCase):
    """TCP is a byte stream: our framing must survive arbitrary splitting."""

    def test_roundtrip(self):
        a, b = socket.socketpair()
        P.send_frame(a, {"type": "hello", "id": "x"})
        P.send_frame(a, {"type": "ping", "ts": 1})
        self.assertEqual(P.recv_frame(b)["type"], "hello")
        self.assertEqual(P.recv_frame(b)["type"], "ping")

    def test_frame_split_into_single_bytes(self):
        a, b = socket.socketpair()
        body = json.dumps({"type": "alert", "text": "é" * 300}).encode()
        raw = P.HEADER.pack(len(body)) + body

        def dribble():
            for i in range(len(raw)):
                a.send(raw[i:i + 1])
        threading.Thread(target=dribble).start()
        self.assertEqual(P.recv_frame(b)["text"], "é" * 300)

    def test_two_frames_in_one_send(self):
        a, b = socket.socketpair()
        f = lambda m: (lambda d: P.HEADER.pack(len(d)) + d)(json.dumps(m).encode())
        a.sendall(f({"n": 1}) + f({"n": 2}))   # coalesced, like Nagle would do
        self.assertEqual([P.recv_frame(b)["n"], P.recv_frame(b)["n"]], [1, 2])

    def test_oversized_frame_rejected(self):
        a, b = socket.socketpair()
        a.sendall(P.HEADER.pack(P.MAX_FRAME + 1))
        with self.assertRaises(ValueError):
            P.recv_frame(b)

    def test_peer_close_raises(self):
        a, b = socket.socketpair()
        a.sendall(P.HEADER.pack(10) + b"abc")
        a.close()
        with self.assertRaises(ConnectionError):
            P.recv_frame(b)


class UdpAccountingTests(unittest.TestCase):
    """Feed hand-crafted sequences into AgentState and check what it infers."""

    def feed(self, seqs, spacing_ms=100, jitter=None):
        s = AgentState("t")
        for i, q in enumerate(seqs):
            sent = 1000 + q * spacing_ms
            arrive = sent + 5 + (jitter[i] if jitter else 0)
            s.on_datagram({"seq": q, "ts": sent, "cpu": 1}, ("127.0.0.1", 1), 50, arrive)
        return s

    def test_clean(self):
        s = self.feed(range(1, 101))
        self.assertEqual((s.received, s.lost, s.out_of_order, s.duplicates), (100, 0, 0, 0))
        self.assertAlmostEqual(s.jitter_ms, 0.0)

    def test_loss(self):
        s = self.feed([q for q in range(1, 101) if q % 10 != 0])  # drop 10,20,...,90,100
        # 100 is the last one and was never seen, so the receiver cannot know it existed:
        self.assertEqual(s.expected, 99)
        self.assertEqual(s.lost, 9)

    def test_reorder_is_not_loss(self):
        s = self.feed([1, 2, 4, 3, 5, 7, 6, 8])
        self.assertEqual(s.lost, 0)
        self.assertEqual(s.out_of_order, 2)

    def test_duplicates(self):
        s = self.feed([1, 2, 2, 3, 3, 3, 4])
        self.assertEqual((s.received, s.duplicates, s.lost), (4, 3, 0))

    def test_jitter_grows_with_variable_delay(self):
        s = self.feed(range(1, 200), jitter=[(i % 2) * 20 for i in range(199)])
        self.assertGreater(s.jitter_ms, 10)   # alternating 0/20 ms -> converges toward 20

    def test_window_loss(self):
        s = self.feed(range(1, 11))
        s.tick()
        for q in range(11, 21):
            if q % 2:
                s.on_datagram({"seq": q, "ts": 0}, ("x", 1), 1, 0)
        s.tick()
        # saw 11,13,15,17,19: highest is 19 so 9 expected, 5 arrived (20 is invisible)
        self.assertAlmostEqual(s.window_loss, 4 / 9)


class EndToEndTests(unittest.TestCase):
    """Real sockets: collector + agent on localhost."""

    @classmethod
    def setUpClass(cls):
        cls.udp, cls.tcp, cls.http = free_port(socket.SOCK_DGRAM), free_port(), free_port()
        cls.c = Collector("127.0.0.1", cls.udp, cls.tcp, cls.http)
        cls.c.start()
        time.sleep(0.3)
        cls.agent = Agent("127.0.0.1", "lossy", interval_ms=20, loss=0.25, reorder=0.05,
                          simulate=True, udp_port=cls.udp, tcp_port=cls.tcp)
        cls.agent.run()
        time.sleep(3)

    @classmethod
    def tearDownClass(cls):
        cls.agent.shutdown()
        cls.c.stop()

    def state(self):
        with urllib.request.urlopen(f"http://127.0.0.1:{self.http}/api/state") as r:
            return json.load(r)

    def agent_state(self):
        return next(a for a in self.state()["agents"] if a["id"] == "lossy")

    def test_udp_loss_is_measured(self):
        a = self.agent_state()
        self.assertGreater(a["udp"]["expected"], 80)
        # agent drops ~25%; the collector should land near that
        self.assertTrue(12 < a["udp"]["loss_pct"] < 40, a["udp"])
        self.assertGreater(a["udp"]["out_of_order"], 0)

    def test_tcp_link_and_rtt(self):
        a = self.agent_state()
        self.assertTrue(a["tcp"]["connected"])
        self.assertIsNotNone(a["tcp"]["rtt_ms"])
        self.assertLess(a["tcp"]["rtt_ms"], 100)

    def test_zz_command_is_acknowledged_over_tcp(self):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.http}/api/command",
            data=json.dumps({"agent": "lossy", "cmd": "set_loss", "value": 0}).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req) as r:
            cid = json.load(r)["cmd_id"]
        time.sleep(0.3)
        self.assertEqual(self.agent.sim_loss, 0.0)
        texts = [e["text"] for e in self.c.events if e["kind"] == "ack"]
        self.assertTrue(any(f"#{cid}" in t for t in texts), texts)
        self.assertEqual(self.agent_state()["sim_loss"], 0.0)

    def test_malformed_datagram_is_counted_not_fatal(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        before = self.c.udp_bad
        s.sendto(b"not json", ("127.0.0.1", self.udp))
        s.sendto(b'{"id":"x"}', ("127.0.0.1", self.udp))
        time.sleep(0.2)
        self.assertEqual(self.c.udp_bad, before + 2)
        self.assertTrue(self.agent_state()["tcp"]["connected"])

    def test_bad_tcp_client_rejected(self):
        s = socket.create_connection(("127.0.0.1", self.tcp))
        P.send_frame(s, {"type": "nonsense"})
        s.settimeout(2)
        self.assertEqual(s.recv(1), b"")   # server closed us
        self.assertTrue(any(e["kind"] == "reject" for e in self.c.events))


if __name__ == "__main__":
    unittest.main(verbosity=2)
