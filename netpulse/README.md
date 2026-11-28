# NetPulse

**Live network monitoring with UDP telemetry and TCP control.** NetPulse watches the machines on a network and shows, in real time, what each transport protocol actually does on the wire.

![NetPulse dashboard](docs/dashboard.png)

Each monitored machine runs a small **agent**. The agent streams CPU, memory and network throughput to a **collector** over **UDP** twice a second. It also holds a single **TCP** connection to the collector for things that must not get lost: registration, alerts, commands and round-trip-time probes. The collector serves a browser **dashboard** that updates every second.

The collector doesn't just receive the data. It measures what UDP leaves out: every datagram carries a sequence number and a timestamp, so the collector can tell you exactly how many packets were **lost**, **reordered** or **duplicated**, and how much **jitter** the link has. The TCP side shows what you get by paying for a connection: a handshake, ordered and acknowledged delivery, and a link that tells you when it breaks.

Pure Python standard library. Nothing to install.

---

## The problem it solves

When a server or Wi-Fi device starts misbehaving, the first questions are "is it overloaded?" and "is the network between us healthy?" Most simple monitors only answer the first one. NetPulse answers both at once: the metrics stream itself is the network probe. If a machine's datagrams start arriving late, out of order or not at all, you see it next to that machine's CPU graph.

It is also built to teach. The dashboard's live "wire" view, event log and comparison table show the difference between TCP and UDP as it happens, instead of as a table in a textbook.

---

## Quick start

Requires Python 3.8+. No dependencies (it uses `psutil` for metrics if it's installed, and reads Linux `/proc` otherwise).

```bash
git clone https://github.com/<NAYEEM-07>/netpulse.git
cd netpulse
python demo.py
```

Open **http://localhost:8080**. The demo starts the collector and four agents:

| Agent | Metrics | Network personality |
|---|---|---|
| `this-machine` | **real** CPU, memory, network of your computer | clean |
| `web-01` | simulated server | clean |
| `db-01` | simulated server | 5% UDP loss |
| `edge-wifi` | simulated device on bad Wi-Fi | 15% loss, 5% reordering, 2% duplicates |

Every 45 seconds the demo cuts one agent's UDP for 6 seconds, so you can watch it go `udp-silent` while its TCP link stays `established`.

### Monitoring real machines on a LAN

```bash
# on the collector machine
python -m netpulse.server

# on every machine you want to monitor
python -m netpulse.agent --server 192.168.1.10 --id kitchen-pi
```

Open port 9999/udp, 9998/tcp and 8080/tcp in the collector's firewall.

Agent options: `--interval 500` (ms between samples), `--loss 0.1`, `--reorder 0.05`, `--dup 0.02` (inject faults), `--simulate` (synthetic metrics), `--cpu-alert 85`.

### Run the tests

```bash
python -m unittest discover -s tests -v
```

16 tests: TCP framing under byte-by-byte delivery and coalesced sends, UDP loss/reorder/duplicate/jitter accounting, and end-to-end runs over real sockets.

---

## Architecture

```
          ┌──────────── agent (each machine) ────────────┐
          │  metrics ─► UDP sender ── seq, ts, cpu … ──────────┐
          │                                              │     │  UDP :9999
          │  TCP client ◄── PING / CMD ──────────────────────┐ │  1 datagram = 1 sample
          │      └──────── HELLO / PONG / ACK / ALERT ──────┐│ │
          └──────────────────────────────────────────────┘  ││ │
                                                  TCP :9998  ││ │
          ┌─────────────────── collector ─────────────────┐ ││ │
          │  UDP loop: loss, reorder, dupes, jitter ◄──────────┘ │
          │  TCP loop: one thread per agent ◄───────────────┘│   │
          │  ticker (1 s): RTT probes, loss window, status   │   │
          │  HTTP :8080 ── dashboard + Server-Sent Events ──────► browser
          └───────────────────────────────────────────────┘
```

| File | What it does |
|---|---|
| `netpulse/protocol.py` | Ports, datagram encoding, TCP length-prefix framing |
| `netpulse/server.py` | Collector: UDP listener, TCP listener, HTTP/SSE server, all statistics |
| `netpulse/agent.py` | Agent: metric sources, UDP sender, TCP client with reconnect, fault injection |
| `web/index.html` | Dashboard (vanilla JS + canvas, no libraries, works offline) |
| `demo.py` | Collector + four agents + periodic outage |
| `tests/` | Unit and end-to-end tests |

---

## How each protocol is used, and why

### UDP: telemetry (`:9999`)

A metrics sample is small, sent often, and only useful while it's fresh. If one is lost, the next one arrives half a second later anyway. Retransmitting the old one, which is what TCP would do, would only delay the newer data behind it (head-of-line blocking). So samples go over UDP:

```json
{"id":"edge-wifi","seq":1042,"ts":1764312345123.4,"interval_ms":400,
 "cpu":41.8,"mem":49.2,"rx_kbps":570.1,"tx_kbps":378.0,"load":1.67}
```

The agent calls `sendto()` with no `connect()` and no handshake. The first datagram is accepted immediately, as the event log shows. Datagrams are kept under 1200 bytes so they are never IP-fragmented.

Because UDP guarantees nothing, the collector measures it:

* **Loss**: `expected = highest_seq − first_seq + 1`, `lost = expected − unique_received`. Shown both cumulatively and per one-second window.
* **Reordering**: a datagram whose `seq` is lower than the highest already seen arrived late. It is counted as reordered, not lost.
* **Duplicates**: a `seq` already seen (the last 4096 are remembered).
* **Jitter**: the RFC 3550 (RTP) interarrival estimator, `J += (|D| − J) / 16`, where `D` compares the gap between two arrivals with the gap between their send timestamps. Any constant clock offset between the two machines cancels out, so this works across hosts without synchronized clocks.
* **Liveness**: UDP has no "connection closed" signal. If nothing arrives for 3 seconds, the agent is marked `udp-silent`. Silence is the only evidence.

### TCP: control (`:9998`)

Commands, alerts and probes must arrive exactly once and in order, so they use one long-lived TCP connection per agent.

TCP is a **byte stream**, not a message stream. One `send()` can arrive as several `recv()`s, and two `send()`s can arrive as one. NetPulse adds its own framing: a 4-byte big-endian length, then a JSON body. `recv_exact()` loops until it has the whole frame. The tests feed frames one byte at a time, and two frames glued together, to prove this works.

| Frame | Direction | Purpose |
|---|---|---|
| `hello` / `welcome` | agent → collector → agent | Registration after the 3-way handshake |
| `ping` / `pong` | collector → agent → collector | RTT, measured every second |
| `cmd` / `ack` | collector → agent → collector | Change interval, change simulated loss, send a burst, test alert. Each ACK is logged with its round-trip time |
| `alert` | agent → collector | CPU over threshold for 3 samples, and recovery |
| `bye` | agent → collector | Clean shutdown |

Socket options worth noticing: `TCP_NODELAY` turns off Nagle's algorithm so tiny control frames aren't held back waiting to be batched. `SO_KEEPALIVE` lets the OS detect a dead peer. If the TCP link drops, the agent reconnects with exponential backoff (1 s up to 15 s) while its UDP stream carries on independently. The dashboard shows that state as `tcp-down`.

### HTTP: dashboard (`:8080`)

HTTP is an application protocol that runs on TCP. The dashboard uses **Server-Sent Events**: one long HTTP response the server keeps writing to, so updates are pushed rather than polled.

### Combined status

| Status | UDP | TCP | Meaning |
|---|---|---|---|
| `online` | arriving | established | healthy |
| `udp-silent` | silent > 3 s | established | machine is up but telemetry is being lost |
| `tcp-down` | arriving | closed | control channel lost; reconnecting |
| `offline` | silent | closed | machine or network down |

---

## Things to try in the dashboard

1. **Click `edge-wifi`**. Loss, reordering and duplicates climb, and jitter is far higher than on the clean agents.
2. **Drag "Simulated UDP loss" to 50%**. The command travels over TCP, the agent ACKs it (see the log), and the loss chart jumps within a second.
3. **Set the interval to 50 ms**. Twenty datagrams a second; the wire view fills up.
4. **Press "Send UDP burst ×500"**. 500 datagrams leave at once. Watch jitter spike.
5. **Stop a standalone agent with Ctrl+C**. The collector logs the TCP close immediately (`bye` then FIN). Kill one with `kill -9` and TCP still reports the reset, but UDP only notices after 3 seconds of silence.

---

## How Agentic AI was used

This project was built with an AI coding agent (Claude, in an agentic session that could write files, run commands and test its own code) as a development partner. In practice:

* **Design.** I described the goal: a real monitoring tool that demonstrates both protocols. The agent proposed the split (UDP for telemetry, TCP for control), the wire format, and the measurements, and explained the trade-off behind each choice.
* **Implementation.** The agent wrote the protocol module, collector, agent, dashboard and tests.
* **Verification loop.** The agent ran the test suite, started the full demo, queried the API, and opened the dashboard in a headless browser to screenshot it and check for JavaScript errors. It then fixed what it found:
  * A test expected 50% loss in a window. The agent worked out that the last packet in that window was never sent, so the receiver couldn't know it existed and 4/9 was correct. It fixed the test, not the code. This is a real property of sequence-number loss detection.
  * Log lines from different threads were interleaving, so `print()` was replaced with one `write()` per line.
  * The loss chart was flattened by jitter spikes after a burst, so each chart series got its own scale.
* **What I did myself.** Read and understood every module, ran the demo on my own Windows laptop, and tested the loss slider and burst button, and watched the UDP outage in the event log.

---

## Ideas for extending it

* Detect real (non-simulated) loss by running agents over Wi-Fi or a throttled link (`tc qdisc add dev eth0 root netem loss 5% delay 40ms 10ms` on Linux).
* Store history in SQLite.
* Authenticate agents (HMAC on each datagram) so a spoofed UDP source can't inject metrics.
* Add a UDP broadcast discovery step so agents find the collector without `--server`.

## License

MIT
