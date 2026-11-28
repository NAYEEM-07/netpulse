"""
NetPulse wire protocol.

Two transports, two jobs:

  UDP  (port 9999)  Telemetry. One datagram = one metrics sample.
                    Fire-and-forget: no handshake, no retransmit, no ordering.
                    Every datagram carries a sequence number and a send
                    timestamp so the server can *measure* what UDP does not
                    guarantee: loss, reordering, duplication and jitter.

  TCP  (port 9998)  Control. A long-lived connection per agent used for
                    registration, alerts, commands and RTT probes.
                    TCP is a byte stream, not a message stream, so we add our
                    own framing: a 4-byte big-endian length prefix followed by
                    a UTF-8 JSON body.

Kept in one module so the server and agent can never disagree on the format.
"""

import json
import socket
import struct
import time

UDP_PORT = 9999
TCP_PORT = 9998
HTTP_PORT = 8080

MAX_FRAME = 64 * 1024          # refuse absurd frames instead of allocating them
HEADER = struct.Struct("!I")   # network byte order, unsigned 32-bit length


def now_ms() -> float:
    return time.time() * 1000.0


# ---------------------------------------------------------------- UDP ------

def encode_datagram(msg: dict) -> bytes:
    data = json.dumps(msg, separators=(",", ":")).encode()
    if len(data) > 1200:
        # Stay under a typical path MTU so the datagram is never IP-fragmented.
        raise ValueError(f"datagram too large ({len(data)} bytes)")
    return data


def decode_datagram(data: bytes) -> dict:
    return json.loads(data.decode())


# ---------------------------------------------------------------- TCP ------

def send_frame(sock: socket.socket, msg: dict) -> None:
    body = json.dumps(msg, separators=(",", ":")).encode()
    # sendall loops until every byte is handed to the kernel; a plain send()
    # may write only part of the buffer.
    sock.sendall(HEADER.pack(len(body)) + body)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    """TCP may deliver our frame in any number of pieces. Keep reading."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("peer closed the connection")
        buf.extend(chunk)
    return bytes(buf)


def recv_frame(sock: socket.socket) -> dict:
    (length,) = HEADER.unpack(_recv_exact(sock, HEADER.size))
    if length > MAX_FRAME:
        raise ValueError(f"frame too large ({length} bytes)")
    return json.loads(_recv_exact(sock, length).decode())
