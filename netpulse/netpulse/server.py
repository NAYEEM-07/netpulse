"""
NetPulse collector server.

Runs three listeners in one process:

  * UDP :9999  receives telemetry datagrams and measures loss / reorder /
               duplicates / jitter from their sequence numbers & timestamps.
  * TCP :9998  one persistent, framed connection per agent: HELLO, ALERT,
               PING/PONG (RTT), CMD/ACK (reliable command delivery).
  * HTTP :8080 serves the live dashboard and a Server-Sent-Events stream.
               (HTTP is itself an application protocol running on TCP.)

Standard library only.  Run:  python -m netpulse.server
"""

import argparse
import itertools
import json
import os
import queue
import socket
import sys
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import protocol as P

WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "web")
STALE_AFTER_S = 3.0      # no UDP for this long => agent is "silent"
HISTORY_POINTS = 120     # one point per second => 2 minutes of charts
SEEN_WINDOW = 4096       # how many recent sequence numbers we remember


class AgentState:
    """Everything the server knows about one agent."""

    def __init__(self, agent_id):
        self.id = agent_id
        self.host = "?"
        self.udp_addr = None
        self.tcp_peer = None
        self.tcp_conn = None
        self.tcp_lock = threading.Lock()   # one writer at a time on the socket
        self.tcp_connected = False
        self.registered_at = time.time()
        self.interval_ms = None
        self.sim_loss = 0.0

        # ---- UDP accounting ----
        self.first_seq = None
        self.max_seq = None
        self.received = 0          # unique datagrams
        self.duplicates = 0
        self.out_of_order = 0
        self.seen = deque()        # FIFO of recent seqs (for duplicate check)
        self.seen_set = set()
        self.jitter_ms = 0.0       # RFC 3550 interarrival jitter
        self._last_transit = None
        self.last_udp = 0.0
        self.last_metrics = {}
        self.bytes_udp = 0

        # windowed loss (recomputed each second)
        self._win_received = 0
        self._win_max_seq = None
        self.window_loss = 0.0

        # ---- TCP accounting ----
        self.rtt_ms = None
        self.frames_in = 0
        self.frames_out = 0
        self.bytes_tcp = 0

        self.history = deque(maxlen=HISTORY_POINTS)

    # -- UDP -----------------------------------------------------------------
    def on_datagram(self, msg, addr, size, arrival_ms):
        seq = int(msg["seq"])
        self.udp_addr = addr
        self.last_udp = time.time()
        self.bytes_udp += size

        if seq in self.seen_set:
            self.duplicates += 1
            return

        self.seen.append(seq)
        self.seen_set.add(seq)
        if len(self.seen) > SEEN_WINDOW:
            self.seen_set.discard(self.seen.popleft())

        if self.first_seq is None:
            self.first_seq = seq
            self.max_seq = seq
            self._win_max_seq = seq - 1
        elif seq < self.max_seq:
            self.out_of_order += 1          # arrived after a later packet
        else:
            self.max_seq = seq
        self.received += 1
        self._win_received += 1

        # RFC 3550 jitter: compares spacing at the receiver with spacing at
        # the sender.  Any fixed clock offset between hosts cancels out.
        transit = arrival_ms - float(msg["ts"])
        if self._last_transit is not None:
            d = abs(transit - self._last_transit)
            self.jitter_ms += (d - self.jitter_ms) / 16.0
        self._last_transit = transit

        self.last_metrics = {k: msg[k] for k in ("cpu", "mem", "rx_kbps", "tx_kbps", "load") if k in msg}
        if "interval_ms" in msg:
            self.interval_ms = msg["interval_ms"]

    @property
    def expected(self):
        return 0 if self.first_seq is None else self.max_seq - self.first_seq + 1

    @property
    def lost(self):
        # Packets still "in flight" look lost until they arrive, so this is a
        # lower bound that gets corrected by late (out-of-order) arrivals.
        return max(0, self.expected - self.received)

    def tick(self):
        """Called once per second: close the loss window and record history."""
        if self._win_max_seq is not None and self.max_seq is not None:
            exp = self.max_seq - self._win_max_seq
            if exp > 0:
                self.window_loss = max(0.0, 1.0 - self._win_received / exp)
            self._win_max_seq = self.max_seq
        self._win_received = 0
        m = self.last_metrics
        self.history.append({
            "t": int(time.time()),
            "cpu": m.get("cpu"),
            "mem": m.get("mem"),
            "rx": m.get("rx_kbps"),
            "tx": m.get("tx_kbps"),
            "loss": round(self.window_loss * 100, 2),
            "jitter": round(self.jitter_ms, 2),
            "rtt": None if self.rtt_ms is None else round(self.rtt_ms, 2),
        })

    def status(self):
        silent = (time.time() - self.last_udp) > STALE_AFTER_S
        if self.tcp_connected and not silent:
            return "online"
        if self.tcp_connected and silent:
            return "udp-silent"     # control link up, telemetry not arriving
        if not self.tcp_connected and not silent:
            return "tcp-down"       # telemetry still arriving, control lost
        return "offline"

    def to_json(self, with_history=True):
        exp = self.expected
        d = {
            "id": self.id,
            "host": self.host,
            "status": self.status(),
            "udp_addr": f"{self.udp_addr[0]}:{self.udp_addr[1]}" if self.udp_addr else None,
            "tcp_peer": self.tcp_peer,
            "interval_ms": self.interval_ms,
            "sim_loss": self.sim_loss,
            "metrics": self.last_metrics,
            "udp": {
                "received": self.received,
                "expected": exp,
                "lost": self.lost,
                "loss_pct": round(100.0 * self.lost / exp, 2) if exp else 0.0,
                "window_loss_pct": round(self.window_loss * 100, 2),
                "out_of_order": self.out_of_order,
                "duplicates": self.duplicates,
                "jitter_ms": round(self.jitter_ms, 2),
                "bytes": self.bytes_udp,
                "last_seq": self.max_seq,
            },
            "tcp": {
                "connected": self.tcp_connected,
                "rtt_ms": None if self.rtt_ms is None else round(self.rtt_ms, 2),
                "frames_in": self.frames_in,
                "frames_out": self.frames_out,
                "bytes": self.bytes_tcp,
            },
        }
        if with_history:
            d["history"] = list(self.history)
        return d


class Collector:
    def __init__(self, host="0.0.0.0", udp_port=P.UDP_PORT, tcp_port=P.TCP_PORT,
                 http_port=P.HTTP_PORT):
        self.host = host
        self.udp_port, self.tcp_port, self.http_port = udp_port, tcp_port, http_port
        self.lock = threading.RLock()
        self.agents = {}
        self.events = deque(maxlen=300)
        self.subscribers = set()
        self.cmd_ids = itertools.count(1)
        self.pending_cmds = {}     # cmd_id -> (agent_id, sent_ms, description)
        self.udp_total = 0
        self.udp_bad = 0
        self.started = time.time()
        self.stop_event = threading.Event()

    # ---------------------------------------------------------- utilities --
    def log(self, kind, text, agent=None, proto=None):
        ev = {"ts": time.time(), "kind": kind, "text": text, "agent": agent, "proto": proto}
        with self.lock:
            self.events.append(ev)
            subs = list(self.subscribers)
        for q in subs:
            try:
                q.put_nowait(("event", ev))
            except queue.Full:
                pass
        # one write() per line so lines from different threads never interleave
        sys.stdout.write(f"[{time.strftime('%H:%M:%S')}] {proto or '--':4} {kind:10} {agent or '':12} {text}\n")
        sys.stdout.flush()

    def agent(self, agent_id):
        with self.lock:
            a = self.agents.get(agent_id)
            if a is None:
                a = self.agents[agent_id] = AgentState(agent_id)
            return a

    def snapshot(self, with_history=True):
        with self.lock:
            return {
                "server": {
                    "uptime_s": int(time.time() - self.started),
                    "udp_port": self.udp_port,
                    "tcp_port": self.tcp_port,
                    "http_port": self.http_port,
                    "udp_datagrams": self.udp_total,
                    "udp_malformed": self.udp_bad,
                    "agents": len(self.agents),
                },
                "agents": [a.to_json(with_history) for a in self.agents.values()],
            }

    def send_to_agent(self, a, msg):
        """Write a framed message on the agent's TCP connection."""
        with a.tcp_lock:
            if not a.tcp_conn:
                raise ConnectionError("agent has no TCP connection")
            P.send_frame(a.tcp_conn, msg)
            a.frames_out += 1
            a.bytes_tcp += len(json.dumps(msg)) + 4

    # ----------------------------------------------------------------- UDP --
    def udp_loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Bigger receive buffer: if the app falls behind, the kernel silently
        # drops datagrams once this fills.  That is real UDP loss, too.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
        sock.bind((self.host, self.udp_port))
        sock.settimeout(0.5)
        self.log("listen", f"UDP telemetry on {self.host}:{self.udp_port}", proto="UDP")
        while not self.stop_event.is_set():
            try:
                data, addr = sock.recvfrom(2048)
            except socket.timeout:
                continue
            arrival = P.now_ms()
            with self.lock:
                self.udp_total += 1
            try:
                msg = P.decode_datagram(data)
                agent_id = str(msg["id"])[:32]
                msg["seq"], msg["ts"]
            except Exception:
                with self.lock:
                    self.udp_bad += 1
                continue
            a = self.agent(agent_id)
            with self.lock:
                first = a.first_seq is None
                a.on_datagram(msg, addr, len(data), arrival)
            if first:
                self.log("udp-first", f"first datagram from {addr[0]}:{addr[1]} (no handshake needed)",
                         agent_id, "UDP")
        sock.close()

    # ----------------------------------------------------------------- TCP --
    def tcp_loop(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.tcp_port))
        srv.listen(64)
        srv.settimeout(0.5)
        self.log("listen", f"TCP control on {self.host}:{self.tcp_port}", proto="TCP")
        while not self.stop_event.is_set():
            try:
                conn, addr = srv.accept()   # returns only after the 3-way handshake
            except socket.timeout:
                continue
            threading.Thread(target=self.handle_tcp, args=(conn, addr), daemon=True).start()
        srv.close()

    def handle_tcp(self, conn, addr):
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)   # no Nagle delay for tiny frames
        conn.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        peer = f"{addr[0]}:{addr[1]}"
        a = None
        try:
            conn.settimeout(5)
            hello = P.recv_frame(conn)
            if hello.get("type") != "hello" or "id" not in hello:
                raise ValueError("expected HELLO frame")
            a = self.agent(str(hello["id"])[:32])
            with self.lock:
                if a.tcp_conn:        # a reconnect replaces the old socket
                    try:
                        a.tcp_conn.close()
                    except OSError:
                        pass
                a.tcp_conn = conn
                a.tcp_connected = True
                a.tcp_peer = peer
                a.host = hello.get("host", "?")
                a.interval_ms = hello.get("interval_ms")
                a.sim_loss = hello.get("sim_loss", 0.0)
                a.frames_in += 1
            self.log("connect", f"handshake complete from {peer}, HELLO host={a.host}", a.id, "TCP")
            self.send_to_agent(a, {"type": "welcome", "udp_port": self.udp_port,
                                   "server_time": P.now_ms()})
            conn.settimeout(None)
            while not self.stop_event.is_set():
                msg = P.recv_frame(conn)
                with self.lock:
                    a.frames_in += 1
                    a.bytes_tcp += len(json.dumps(msg)) + 4
                self.on_tcp_message(a, msg)
        except (ConnectionError, OSError, ValueError) as e:
            if a is not None:
                self.log("disconnect", f"TCP connection closed ({e.__class__.__name__}: {e})", a.id, "TCP")
            else:
                self.log("reject", f"bad client {peer}: {e}", None, "TCP")
        finally:
            if a is not None:
                with self.lock:
                    if a.tcp_conn is conn:
                        a.tcp_conn = None
                        a.tcp_connected = False
            try:
                conn.close()
            except OSError:
                pass

    def on_tcp_message(self, a, msg):
        t = msg.get("type")
        if t == "pong":
            with self.lock:
                a.rtt_ms = P.now_ms() - float(msg["ts"])
        elif t == "alert":
            self.log("alert", f"[{msg.get('level', 'warn')}] {msg.get('text')}", a.id, "TCP")
        elif t == "ack":
            cid = msg.get("cmd_id")
            with self.lock:
                pend = self.pending_cmds.pop(cid, None)
                if "interval_ms" in msg:
                    a.interval_ms = msg["interval_ms"]
                if "sim_loss" in msg:
                    a.sim_loss = msg["sim_loss"]
            if pend:
                rtt = P.now_ms() - pend[1]
                self.log("ack", f"command #{cid} '{pend[2]}' acknowledged in {rtt:.1f} ms", a.id, "TCP")
        elif t == "bye":
            self.log("bye", "agent is shutting down cleanly", a.id, "TCP")
        else:
            self.log("unknown", f"unknown frame type {t!r}", a.id, "TCP")

    def issue_command(self, agent_id, cmd, value):
        with self.lock:
            a = self.agents.get(agent_id)
        if not a:
            raise KeyError(agent_id)
        cid = next(self.cmd_ids)
        desc = f"{cmd}={value}"
        with self.lock:
            self.pending_cmds[cid] = (agent_id, P.now_ms(), desc)
        self.send_to_agent(a, {"type": "cmd", "cmd_id": cid, "cmd": cmd, "value": value})
        self.log("command", f"sent command #{cid} {desc}", agent_id, "TCP")
        return cid

    # -------------------------------------------------------- housekeeping --
    def ticker(self):
        """Once a second: RTT probes, loss windows, liveness, push to dashboards."""
        last_status = {}
        while not self.stop_event.wait(1.0):
            with self.lock:
                agents = list(self.agents.values())
            for a in agents:
                if a.tcp_conn:
                    try:
                        self.send_to_agent(a, {"type": "ping", "ts": P.now_ms()})
                    except OSError:
                        pass
                with self.lock:
                    a.tick()
                    st = a.status()
                    grace = a.first_seq is None and time.time() - a.registered_at < STALE_AFTER_S
                if grace:      # TCP HELLO can beat the first datagram; don't call that an outage
                    continue
                prev = last_status.get(a.id)
                if prev and prev != st:
                    note = {
                        "udp-silent": f"no UDP datagram for {STALE_AFTER_S:.0f}s; UDP never says it stopped, silence is the only signal",
                        "offline": "both channels gone",
                        "online": "telemetry and control both healthy",
                        "tcp-down": "control channel lost, telemetry still arriving",
                    }[st]
                    self.log("status", f"{prev} -> {st}: {note}", a.id, "UDP" if "udp" in st else "TCP")
                last_status[a.id] = st
            snap = self.snapshot()
            with self.lock:
                subs = list(self.subscribers)
            for q in subs:
                try:
                    q.put_nowait(("state", snap))
                except queue.Full:
                    pass

    # ---------------------------------------------------------------- HTTP --
    def make_http_handler(self):
        collector = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def _json(self, obj, code=200):
                body = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                path = self.path.split("?")[0]
                if path in ("/", "/index.html"):
                    return self._static("index.html", "text/html; charset=utf-8")
                if path == "/api/state":
                    return self._json(collector.snapshot())
                if path == "/api/events":
                    with collector.lock:
                        return self._json(list(collector.events))
                if path == "/api/stream":
                    return self._stream()
                self._json({"error": "not found"}, 404)

            def do_POST(self):
                if self.path != "/api/command":
                    return self._json({"error": "not found"}, 404)
                try:
                    n = int(self.headers.get("Content-Length", 0))
                    req = json.loads(self.rfile.read(n) or b"{}")
                    cmd = req["cmd"]
                    if cmd not in ("set_interval", "set_loss", "burst", "alert_test"):
                        raise ValueError("unknown command")
                    cid = collector.issue_command(req["agent"], cmd, req.get("value"))
                    self._json({"ok": True, "cmd_id": cid})
                except KeyError as e:
                    self._json({"ok": False, "error": f"missing/unknown {e}"}, 400)
                except Exception as e:
                    self._json({"ok": False, "error": str(e)}, 400)

            def _static(self, name, ctype):
                try:
                    with open(os.path.join(WEB_DIR, name), "rb") as f:
                        body = f.read()
                except FileNotFoundError:
                    return self._json({"error": "dashboard missing"}, 500)
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _stream(self):
                """Server-Sent Events: one long HTTP response we keep writing to."""
                q = queue.Queue(maxsize=50)
                with collector.lock:
                    collector.subscribers.add(q)
                    backlog = list(collector.events)[-60:]
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()
                    for ev in backlog:
                        self._sse("event", ev)
                    self._sse("state", collector.snapshot())
                    while not collector.stop_event.is_set():
                        try:
                            kind, payload = q.get(timeout=15)
                            self._sse(kind, payload)
                        except queue.Empty:
                            self.wfile.write(b": keep-alive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    with collector.lock:
                        collector.subscribers.discard(q)

            def _sse(self, kind, payload):
                self.wfile.write(f"event: {kind}\ndata: {json.dumps(payload)}\n\n".encode())
                self.wfile.flush()

        return Handler

    # ----------------------------------------------------------------- run --
    def start(self):
        self.httpd = ThreadingHTTPServer((self.host, self.http_port), self.make_http_handler())
        self.httpd.daemon_threads = True
        self.threads = [
            threading.Thread(target=self.udp_loop, daemon=True, name="udp"),
            threading.Thread(target=self.tcp_loop, daemon=True, name="tcp"),
            threading.Thread(target=self.ticker, daemon=True, name="ticker"),
            threading.Thread(target=self.httpd.serve_forever, daemon=True, name="http"),
        ]
        for t in self.threads:
            t.start()
        self.log("listen", f"dashboard on http://localhost:{self.http_port}", proto="HTTP")

    def stop(self):
        self.stop_event.set()
        self.httpd.shutdown()


def main():
    ap = argparse.ArgumentParser(description="NetPulse collector (UDP telemetry + TCP control + web dashboard)")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--udp-port", type=int, default=P.UDP_PORT)
    ap.add_argument("--tcp-port", type=int, default=P.TCP_PORT)
    ap.add_argument("--http-port", type=int, default=P.HTTP_PORT)
    args = ap.parse_args()
    c = Collector(args.host, args.udp_port, args.tcp_port, args.http_port)
    c.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nshutting down")
        c.stop()


if __name__ == "__main__":
    main()
