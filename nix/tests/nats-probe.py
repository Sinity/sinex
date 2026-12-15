"""Publish one message as a NATS user and print what the server answers.

Usage: nats-probe HOST:PORT USER PASSWORD_FILE SUBJECT

Speaks the NATS client protocol directly: CONNECT, PUB, then PING. The
server answers a publish it refuses with an -ERR line before the PONG and
keeps the connection, so every line up to the PONG is the server's verdict
on this publish. Prints those lines (without the PONG); nothing printed
means the publish was accepted.
"""

import json
import socket
import sys

address, user, password_file, subject = sys.argv[1:]
host, port = address.rsplit(":", 1)
with open(password_file) as f:
    password = f.read().rstrip("\n")

connection = socket.create_connection((host, int(port)), timeout=30)
stream = connection.makefile("rb")
info = stream.readline()
if not info.startswith(b"INFO "):
    sys.exit(f"expected INFO, got {info!r}")
connect = {"user": user, "pass": password, "verbose": False, "pedantic": True}
payload = b"probe"
connection.sendall(
    b"CONNECT " + json.dumps(connect).encode() + b"\r\n"
    + b"PUB " + subject.encode() + b" " + str(len(payload)).encode() + b"\r\n"
    + payload + b"\r\nPING\r\n"
)
while True:
    line = stream.readline()
    if not line:
        sys.exit("the server closed the connection before PONG")
    line = line.decode().rstrip("\r\n")
    if line == "PONG":
        break
    print(line)
