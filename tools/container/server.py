"""Three servers on the loopback, for post.sh. Usage: server.py READY

4318 answers every POST with an empty 200 and keeps the connection.
4319 answers whatever it gets with plain text, as a server that does not speak
     TLS does to a ClientHello.
4320 accepts and never answers.
Creates the ready file once all three listen.
"""

import socket
import sys
import threading
import time


def listen(port):
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", port))
    s.listen(16)
    return s


def serve(sock, handle):
    while True:
        conn, _ = sock.accept()
        threading.Thread(target=handle, args=(conn,), daemon=True).start()


def ok(conn):
    data = b""
    try:
        while True:
            while b"\r\n\r\n" not in data:
                chunk = conn.recv(65536)
                if not chunk:
                    return
                data += chunk
            head, _, rest = data.partition(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n")[1:]:
                name, _, value = line.partition(b":")
                if name.strip().lower() == b"content-length":
                    length = int(value)
            while len(rest) < length:
                chunk = conn.recv(65536)
                if not chunk:
                    return
                rest += chunk
            data = rest[length:]
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
    finally:
        conn.close()


def plain(conn):
    try:
        conn.recv(65536)
        conn.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        time.sleep(1)
    finally:
        conn.close()


def hang(conn):
    try:
        while conn.recv(65536):
            pass
    finally:
        conn.close()


servers = [(listen(4318), ok), (listen(4319), plain), (listen(4320), hang)]
for sock, handle in servers[1:]:
    threading.Thread(target=serve, args=(sock, handle), daemon=True).start()
open(sys.argv[1], "w").close()
serve(*servers[0])
