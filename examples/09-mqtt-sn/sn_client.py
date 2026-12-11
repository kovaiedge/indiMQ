#!/usr/bin/env python3
"""Tiny MQTT-SN v1.2 client for trying the gateway (Python 3, no packages).

  python3 sn_client.py                 # connect, register, publish QoS 1, subscribe
  python3 sn_client.py --qos-1         # QoS -1 publish to predefined topic 1
"""
import socket, struct, sys

GW = ("127.0.0.1", 1884)
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.settimeout(5)

def pkt(t, body=b""):
    return bytes([len(body) + 2, t]) + body

def recv():
    d, _ = s.recvfrom(2048)
    return d[1], d[2:]

if "--qos-1" in sys.argv:
    # flags: QoS -1 (0x60) | predefined topic id (0x01)
    s.sendto(pkt(0x0C, bytes([0x61]) + struct.pack(">HH", 1, 0) + b"23.5"), GW)
    print("sent QoS -1 publish to predefined topic 1 (plant/field/soil-moisture)")
    sys.exit()

s.sendto(pkt(0x04, bytes([0x04, 0x01]) + struct.pack(">H", 60) + b"sensor-42"), GW)
t, b = recv(); print("CONNACK rc", b[0])

s.sendto(pkt(0x0A, struct.pack(">HH", 0, 1) + b"plant/field/temp"), GW)
t, b = recv(); tid = struct.unpack(">H", b[:2])[0]; print("REGACK topic id", tid)

s.sendto(pkt(0x0C, bytes([0x20]) + struct.pack(">HH", tid, 2) + b"19.8"), GW)
t, b = recv(); print("PUBACK rc", b[4])

s.sendto(pkt(0x12, bytes([0x21]) + struct.pack(">HH", 3, 10)), GW)  # QoS 1, predefined id 10
t, b = recv(); print("SUBACK rc", b[5], "- now publish to cmd/field/valve from any MQTT client")
try:
    while True:
        t, b = recv()
        if t == 0x0C:
            flags, tid, mid = b[0], *struct.unpack(">HH", b[1:5])
            print("PUBLISH topic id", tid, "payload", b[5:].decode(errors="replace"))
            if (flags >> 5) & 3 == 1:
                s.sendto(pkt(0x0D, struct.pack(">HHB", tid, mid, 0)), GW)
except socket.timeout:
    s.sendto(pkt(0x18), GW)
    print("done")
