"""
One-command demo: collector + four agents with different network personalities.

    python demo.py            then open http://localhost:8080

  this-machine  real CPU/mem/network of the computer running the demo, clean link
  web-01        simulated server on a clean wired link
  db-01         simulated server, 5% UDP loss
  edge-wifi     simulated device on bad Wi-Fi: 15% loss, 5% reordering, 2% duplicates

With --chaos (default on), every 45 s one agent suffers a 6-second "outage" so
you can watch UDP go silent while its TCP control link stays up.
"""

import argparse
import random
import threading
import time

from netpulse.agent import Agent
from netpulse.server import Collector

PROFILES = [
    dict(agent_id="this-machine", simulate=False),
    dict(agent_id="web-01", simulate=True),
    dict(agent_id="db-01", simulate=True, loss=0.05),
    dict(agent_id="edge-wifi", simulate=True, loss=0.15, reorder=0.05, dup=0.02, interval_ms=400),
]


def chaos(agents, collector, stop):
    while not stop.wait(45):
        victim = random.choice(agents[1:])
        collector.log("chaos", f"demo: simulating a 6 s UDP outage on {victim.id}", victim.id, "UDP")
        victim.udp_paused = True
        stop.wait(6)
        victim.udp_paused = False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--http-port", type=int, default=8080)
    ap.add_argument("--no-chaos", action="store_true")
    args = ap.parse_args()

    c = Collector(host="127.0.0.1", http_port=args.http_port)
    c.start()
    time.sleep(0.3)
    agents = []
    for p in PROFILES:
        a = Agent("127.0.0.1", **p)
        a.run()
        agents.append(a)
        time.sleep(0.2)

    stop = threading.Event()
    if not args.no_chaos:
        threading.Thread(target=chaos, args=(agents, c, stop), daemon=True).start()

    print(f"\n  NetPulse demo running -> open http://localhost:{args.http_port}  (Ctrl+C to stop)\n")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        stop.set()
        for a in agents:
            a.shutdown()
        time.sleep(0.3)
        c.stop()


if __name__ == "__main__":
    main()
