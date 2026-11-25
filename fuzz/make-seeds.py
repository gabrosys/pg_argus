#!/usr/bin/env python3
"""Writes the seed corpora of the fuzz targets into fuzz/seeds/<target>.

The seeds come from the fixtures of the core crate and from the literals of
its tests. Each target gets at most 200 files and 1 MiB. The output is
deterministic: run it again after the fixtures change and commit the result.
Usage: python3 -I fuzz/make-seeds.py
"""

import base64
import hashlib
import json
import pathlib
import re
import shutil
import struct

ROOT = pathlib.Path(__file__).resolve().parent.parent
TESTS = ROOT / "crates" / "argus-core" / "tests"
FIXTURES = TESTS / "fixtures"
OUT = ROOT / "fuzz" / "seeds"
MAX_FILES = 200
MAX_BYTES = 1 << 20
# A seed of the query file target stays under this, so that 200 of them fit.
MAX_QUERY_SEED = 4096


def load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def literals(path, start):
    """The string literals of a test file that begin with `start`."""
    text = (TESTS / path).read_text(encoding="utf-8")
    found = re.findall(r'"(' + start + r'[^"\\]*)"', text)
    return [f.encode() for f in found]


def spread(items, n):
    """At most n items, evenly spread over a sorted list."""
    items = sorted(set(items), key=lambda b: (len(b), b))
    if len(items) <= n:
        return items
    step = len(items) / n
    return [items[int(i * step)] for i in range(n)]


def write(target, seeds):
    seeds = spread(seeds, MAX_FILES)
    d = OUT / target
    if d.exists():
        shutil.rmtree(d)
    d.mkdir(parents=True)
    total = 0
    for s in seeds:
        if total + len(s) > MAX_BYTES:
            break
        total += len(s)
        (d / hashlib.sha256(s).hexdigest()[:16]).write_bytes(s)
    print(f"{target}: {len(list(d.iterdir()))} files, {total} bytes")


def query_file():
    seeds = []
    for case in load("yaml.json"):
        data = base64.b64decode(case["input"])
        if len(data) <= MAX_QUERY_SEED:
            seeds.append(data)
    # The samples are whole query files that compile.
    half = [s["yaml"].encode() for s in load("samples.json") if s["yaml"]]
    return spread(seeds, 100) + spread(half, 100)


def semver():
    seeds = []
    versions = struct.pack("<III", 17, 0, 12)
    for case in load("semver.json"):
        c = case["constraint"].encode()
        seeds.append(c)
        if case["ok"]:
            seeds.append(c + b"\0" + versions)
    return seeds


def pg_array():
    seeds = []
    for sample in load("samples.json"):
        for row in sample["rows"]:
            cells = [list(v.items())[0] if isinstance(v, dict) else None for v in row]
            texts = [c[1] for c in cells if c and c[0] == "string" and isinstance(c[1], str)]
            arrays = [t for t in texts if isinstance(t, str) and t.startswith("{")]
            for a in arrays:
                seeds.append(a.encode())
            if len(arrays) >= 2:
                seeds.append(b"\0".join(a.encode() for a in arrays) + b"\0" + b"7")
    return seeds


def getent_output():
    seeds = [
        b"93.184.216.34   STREAM example.com\n93.184.216.34   DGRAM\n"
        b"93.184.216.34   RAW\n2606:2800::1  STREAM example.com\n",
        b"\nnot-an-address STREAM x\n\xff\xfe STREAM\n::ffff:10.0.0.1 STREAM x\n10.0.0.1 DGRAM\n",
        b"fe80::1%eth0 STREAM x\n::1 STREAM x\n",
        b"",
        b"garbage\n",
        b"127.0.0.1\tSTREAM localhost\r\n",
    ]
    seeds += [s.encode("latin-1") for s in re.findall(
        r'b"([^"]*)"', (TESTS / "lookup.rs").read_text(encoding="utf-8"))]
    return seeds


def headers():
    seeds = [
        b"authorization=Bearer%20abc,x-tenant=a\0https://collector:4318\0service.name=pg,k=v\0120",
        b"a=b\0http://[::1]:4318/prefix/\0\0Wed, 21 Oct 2015 07:28:00 GMT",
        b"\0\0\0",
        b"k=v,\0http://u:p@host\0a\0Sunday, 06-Nov-94 08:49:37 GMT",
        b"content-type=x\0https://host?q=1\0=v\0Sun Nov  6 08:49:37 1994",
        b"k=%FF\0http://host:0\0k=%zz\0999999999999999999999",
    ]
    for lit in literals("endpoint.rs", "https?://"):
        seeds.append(b"\0" + lit)
    return seeds


for name, fn in [
    ("query_file", query_file),
    ("semver", semver),
    ("pg_array", pg_array),
    ("getent_output", getent_output),
    ("headers", headers),
]:
    write(name, fn())
