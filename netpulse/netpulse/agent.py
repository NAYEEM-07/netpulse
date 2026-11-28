"""
NetPulse agent: runs on each machine you want to monitor.

  * Streams a metrics sample every `interval` ms as a UDP datagram.
  * Keeps one TCP connection to the collector for HELLO, PING/PONG,
    commands (with ACKs) and alerts.  Reconnects with backoff if it drops.
  * Can deliberately misbehave (--loss, --reorder, --dup) so you can watch
    the collector detect exactly what UDP does not guarantee.

Run:  python -m netpulse.agent --server 127.0.0.1 --id laptop
"""

import argparse
import math
import os
import random
import socket
import sys
import threading
import time

from . import protocol as P

try:
    import psutil  # optional
except ImportError:
    psutil = None


# --------------------------------------------------------- metric sources --

class ProcMetrics:
    """Real metrics from psutil, or Linux /proc if psutil is missing."""

    def __init__(self):
        self._cpu_prev = self._read_cpu()
        self._net_prev = (self._read_net(), time.time())

    @staticmethod
    def available():
        return psutil is not None or os.path.exists("/proc/stat")

    def _read_cpu(self):
        if psutil:
            return None
        with open("/proc/stat") as f:
            vals = list(map(int, f.readline().split()[1:]))
        idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
        return idle, sum(vals)

    def _read_net(self):
        if psutil:
            c = psutil.net_io_counters()
            return c.bytes_recv, c.bytes_sent
        rx = tx = 0
        with open("/proc/net/dev") as f:
            for line in f.readlines()[2:]:
                name, data = line.split(":", 1)
                if name.strip() == "lo":
                    continue
                cols = data.split()
                rx += int(cols[0]); tx += int(cols[8])
        return rx, tx

    def sample(self):
        if psutil:
            cpu = psutil.cpu_percent(interval=None)
            mem = psutil.virtual_memory().percent
        else:
            idle, total = self._read_cpu()
            pi, pt = self._cpu_prev
            self._cpu_prev = (idle, total)
            cpu = 100.0 * (1 - (idle - pi) / max(1, total - pt))
            info = {}
            with open("/proc/meminfo") as f:
                for line in f:
                    k, v = line.split(":")
                    info[k] = int(v.split()[0])
            mem = 100.0 * (1 - info.get("MemAvailable", info["MemFree"]) / info["MemTotal"])
        (rx, tx), now = self._read_net(), time.time()
        (prx, ptx), pt = self._net_prev
        self._net_prev = ((rx, tx), now)
        dt = max(1e-3, now - pt)
        load = os.getloadavg()[0] if hasattr(os, "getloadavg") else 0.0
        return {"cpu": round(cpu, 1), "mem": round(mem, 1),
                "rx_kbps": round((rx - prx) * 8 / 1000 / dt, 1),
                "tx_kbps": round((tx - ptx) * 8 / 1000 / dt, 1),
                "load": round(load, 2)}


class SimMetrics:
    """Synthetic but realistic-looking waves, so a demo on one laptop still
    shows several machines behaving differently."""

    def __init__(self, seed):
        self.r = random.Random(seed)
        self.phase = self.r.random() * 10
        self.base = 20 + self.r.random() * 30
        self.t0 = time.time()
        self.spike_until = 0

    def sample(self):
        t = time.time() - self.t0 + self.phase
        if self.r.random() < 0.004:
            self.spike_until = time.time() + self.r.uniform(4, 8)
        spike = 45 if time.time() < self.spike_until else 0
        cpu = self.base + 15 * math.sin(t / 7) + self.r.gauss(0, 4) + spike
        mem = 40 + 10 * math.sin(t / 40) + self.r.gauss(0, 0.5)
        rx = max(0, 800 + 600 * math.sin(t / 5) + self.r.gauss(0, 120))
        tx = max(0, 300 + 200 * math.cos(t / 9) + self.r.gauss(0, 60))
        return {"cpu": round(min(100, max(0, cpu)), 1), "mem": round(mem, 1),
                "rx_kbps": round(rx, 1), "tx_kbps": round(tx, 1),
                "load": round(cpu / 25, 2)}


# ------------------------------------------------------------------ agent --

class Agent:
    def __init__(self, server, agent_id, interval_ms=500, loss=0.0, reorder=0.0, dup=0.0,
                 simulate=False, cpu_alert=85.0, udp_port=P.UDP_PORT, tcp_port=P.TCP_PORT):
        self.server = server
        self.id = agent_id
        self.interval_ms = interval_ms
        self.sim_loss = loss
        self.reorder = reorder
        self.dup = dup
        self.cpu_alert = cpu_alert
        self.udp_port = udp_port
        self.tcp_port = tcp_port
        self.metrics = SimMetrics(agent_id) if simulate or not ProcMetrics.available() else ProcMetrics()
        self.source = "simulated" if isinstance(self.metrics, SimMetrics) else "real"
        self.seq = 0
        self.sent = self.dropped = 0
        self.stop = threading.Event()
        self.tcp = None
        self.tcp_lock = threading.Lock()
        self._held = None          # datagram held back to simulate reordering
        self._hot = 0
        self._alerting = False
        self.burst_pending = 0
        self.udp_paused = False    # demo "outage": datagrams are sent into the void

    def log(self, *a):
        sys.stdout.write(f"[{time.strftime('%H:%M:%S')}] agent {self.id}: {' '.join(map(str, a))}\n")
        sys.stdout.flush()

    # ---- UDP --------------------------------------------------------------
    def udp_loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # No connect(), no handshake: we just address each datagram.
        dest = (self.server, self.udp_port)
        self.log(f"UDP telemetry -> {dest[0]}:{dest[1]} every {self.interval_ms} ms ({self.source} metrics)")
        next_t = time.monotonic()
        while not self.stop.is_set():
            m = self.metrics.sample()
            self._send_sample(sock, dest, m)
            self._check_alert(m)
            if self.burst_pending:
                n, self.burst_pending = self.burst_pending, 0
                for _ in range(n):
                    self._send_sample(sock, dest, m)
            next_t += self.interval_ms / 1000.0
            delay = next_t - time.monotonic()
            if delay < -1:                       # fell far behind: resync
                next_t = time.monotonic()
            self.stop.wait(max(0, delay))
        sock.close()

    def _send_sample(self, sock, dest, m):
        self.seq += 1
        msg = {"id": self.id, "seq": self.seq, "ts": P.now_ms(),
               "interval_ms": self.interval_ms, **m}
        data = P.encode_datagram(msg)
        self.sent += 1
        if self.udp_paused or random.random() < self.sim_loss:   # pretend the network ate it
            self.dropped += 1
            return
        if self._held is None and random.random() < self.reorder:
            self._held = data                     # send it after the next one
            return
        try:
            sock.sendto(data, dest)
            if random.random() < self.dup:
                sock.sendto(data, dest)
            if self._held is not None:
                sock.sendto(self._held, dest)
                self._held = None
        except OSError as e:
            # e.g. ICMP port-unreachable surfaced as ConnectionRefused on some OSes.
            # UDP has no delivery guarantee, so we just carry on.
            self.log("UDP send error (ignored):", e)

    def _check_alert(self, m):
        cpu = m.get("cpu", 0)
        self._hot = self._hot + 1 if cpu >= self.cpu_alert else 0
        if self._hot >= 3 and not self._alerting:
            self._alerting = True
            self.send_tcp({"type": "alert", "level": "warn",
                           "text": f"CPU {cpu:.0f}% for 3 consecutive samples (threshold {self.cpu_alert:.0f}%)"})
        elif cpu < self.cpu_alert - 10 and self._alerting:
            self._alerting = False
            self.send_tcp({"type": "alert", "level": "info", "text": f"CPU recovered ({cpu:.0f}%)"})

    # ---- TCP --------------------------------------------------------------
    def send_tcp(self, msg):
        """Alerts matter, so they go over TCP. If the link is down we keep them
        for the next connection rather than lose them."""
        with self.tcp_lock:
            if self.tcp is None:
                return False
            try:
                P.send_frame(self.tcp, msg)
                return True
            except OSError:
                return False

    def tcp_loop(self):
        backoff = 1.0
        while not self.stop.is_set():
            try:
                s = socket.create_connection((self.server, self.tcp_port), timeout=5)  # SYN, SYN-ACK, ACK
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                P.send_frame(s, {"type": "hello", "id": self.id, "host": socket.gethostname(),
                                 "interval_ms": self.interval_ms, "sim_loss": self.sim_loss,
                                 "source": self.source})
                welcome = P.recv_frame(s)
                if welcome.get("type") != "welcome":
                    raise ConnectionError("no WELCOME")
                s.settimeout(None)
                with self.tcp_lock:
                    self.tcp = s
                self.log(f"TCP control connected to {self.server}:{self.tcp_port}")
                backoff = 1.0
                while not self.stop.is_set():
                    self._on_frame(P.recv_frame(s))
            except (OSError, ConnectionError, ValueError) as e:
                if self.stop.is_set():
                    break
                self.log(f"TCP control down ({e}); retry in {backoff:.0f}s. UDP keeps streaming.")
            finally:
                with self.tcp_lock:
                    if self.tcp:
                        try:
                            self.tcp.close()
                        except OSError:
                            pass
                    self.tcp = None
            self.stop.wait(backoff)
            backoff = min(backoff * 2, 15)

    def _on_frame(self, msg):
        t = msg.get("type")
        if t == "ping":
            self.send_tcp({"type": "pong", "ts": msg["ts"]})
        elif t == "cmd":
            cmd, val, cid = msg.get("cmd"), msg.get("value"), msg.get("cmd_id")
            ack = {"type": "ack", "cmd_id": cid, "cmd": cmd}
            if cmd == "set_interval":
                self.interval_ms = max(20, min(10000, int(val)))
                ack["interval_ms"] = self.interval_ms
            elif cmd == "set_loss":
                self.sim_loss = max(0.0, min(1.0, float(val)))
                ack["sim_loss"] = self.sim_loss
            elif cmd == "burst":
                self.burst_pending = max(1, min(5000, int(val or 500)))
            elif cmd == "alert_test":
                self.send_tcp({"type": "alert", "level": "info", "text": "test alert requested from dashboard"})
            self.log(f"command #{cid}: {cmd}={val}")
            self.send_tcp(ack)

    # ---- lifecycle --------------------------------------------------------
    def run(self):
        threads = [threading.Thread(target=self.udp_loop, daemon=True),
                   threading.Thread(target=self.tcp_loop, daemon=True)]
        for t in threads:
            t.start()
        return threads

    def shutdown(self):
        self.send_tcp({"type": "bye"})
        self.stop.set()
        self.log(f"sent {self.sent} samples, simulated-dropped {self.dropped}")


def main():
    ap = argparse.ArgumentParser(description="NetPulse agent")
    ap.add_argument("--server", default="127.0.0.1", help="collector address")
    ap.add_argument("--id", default=socket.gethostname()[:24])
    ap.add_argument("--interval", type=int, default=500, help="ms between UDP samples")
    ap.add_argument("--loss", type=float, default=0.0, help="simulated loss probability 0..1")
    ap.add_argument("--reorder", type=float, default=0.0, help="probability to swap a datagram with the next")
    ap.add_argument("--dup", type=float, default=0.0, help="probability to send a datagram twice")
    ap.add_argument("--simulate", action="store_true", help="synthetic metrics instead of real ones")
    ap.add_argument("--cpu-alert", type=float, default=85.0)
    ap.add_argument("--udp-port", type=int, default=P.UDP_PORT)
    ap.add_argument("--tcp-port", type=int, default=P.TCP_PORT)
    a = ap.parse_args()
    agent = Agent(a.server, a.id, a.interval, a.loss, a.reorder, a.dup, a.simulate,
                  a.cpu_alert, a.udp_port, a.tcp_port)
    agent.run()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        agent.shutdown()
        time.sleep(0.2)


if __name__ == "__main__":
    main()
