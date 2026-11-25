"""Two name servers: 127.0.0.1 never answers, 127.0.0.2 does.

Writes one line per query to the log, with the server that got it, and creates
the ready file once both sockets are bound. Usage: dns.py LOG READY
"""

import select
import socket
import struct
import sys

A, AAAA = 1, 28
ANSWERS = {
    A: socket.inet_pton(socket.AF_INET, "192.0.2.10"),
    AAAA: socket.inet_pton(socket.AF_INET6, "2001:db8::10"),
}


def question(query):
    """The end of the first question and its type."""
    at = 12
    while query[at] != 0:
        at += 1 + query[at]
    (kind,) = struct.unpack_from("!H", query, at + 1)
    return at + 5, kind


def reply(query):
    """One answer for A and AAAA, none for anything else."""
    end, kind = question(query)
    data = ANSWERS.get(kind)
    # A response, recursion desired and available, no error.
    out = query[:2] + struct.pack("!HHHHH", 0x8180, 1, 1 if data else 0, 0, 0)
    out += query[12:end]
    if data:
        # The name is a pointer to the question.
        out += struct.pack("!HHHIH", 0xC00C, kind, 1, 60, len(data)) + data
    return kind, out


def main():
    log_path, ready_path = sys.argv[1:]
    sockets = {}
    for address in ("127.0.0.1", "127.0.0.2"):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind((address, 53))
        sockets[s] = address
    with open(log_path, "w", encoding="ascii", buffering=1) as log:
        with open(ready_path, "w", encoding="ascii"):
            pass
        while True:
            for s in select.select(list(sockets), [], [])[0]:
                query, peer = s.recvfrom(4096)
                kind, out = reply(query)
                print(sockets[s], kind, file=log)
                if sockets[s] == "127.0.0.2":
                    s.sendto(out, peer)


main()
