#!/usr/bin/env python3
"""Kills a server while it is starting its log, as `CONFIG SET appendonly yes`
does, and checks that the next start finds either the log that was there
before, untouched, or all the data.

usage: logstart.py [ROUNDS] [SEED]   (needs `cargo build --release`)
"""

import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.dont_write_bytecode = True
from compat import connect  # noqa: E402

OK = ("+", "OK")
BINARY = str(Path(__file__).resolve().parent.parent / "target/release/mq-kv")
KEYS = 100_000
# Long enough that some kills come before the log is in place, and some after.
LONGEST = 0.25


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Server:
    def __init__(self, directory, *args):
        port = free_port()
        command = [BINARY, *args, f"127.0.0.1:{port}"]
        self.process = subprocess.Popen(command, cwd=directory, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 30
        while True:
            try:
                self.send = connect(port)
                break
            except OSError:
                assert self.process.poll() is None, "the server did not start"
                assert time.monotonic() < deadline, "the server does not answer"
                time.sleep(0.05)

    def run(self, line):
        return self.send([word.encode() for word in line.split()])

    def kill(self):
        self.process.kill()
        self.process.wait()


def round_(directory, wait):
    """Whether the log was in place when the server was killed."""
    log = directory / "appendonly.aof"

    # A log of an earlier run, without which the data there is now.
    earlier = Server(directory, "--appendonly", "yes")
    earlier.run("SET earlier 1")
    earlier.kill()
    before = log.read_bytes()

    server = Server(directory)
    for first in range(0, KEYS, 1000):
        pairs = " ".join(f"k:{n} {'v' * 100}" for n in range(first, first + 1000))
        assert server.run(f"MSET {pairs}") == OK
    assert server.run("CONFIG SET appendonly yes") == OK

    written, started = 0, False
    deadline = time.monotonic() + wait
    while time.monotonic() < deadline:
        assert server.run(f"SET after:{written} 1") == OK
        written += 1
        started = started or b"aof_rewrite_in_progress:0" in server.run("INFO persistence")
    # Answered once the log is known to be in place.
    if started:
        assert server.run("SET last 1") == OK
    server.kill()

    replaced = log.read_bytes() != before
    found = Server(directory, "--appendonly", "yes")
    size = int(found.run("DBSIZE")[1])
    held = found.run("GET earlier")
    found.kill()

    if not replaced:
        assert not started, "said to be in place, and the old log is still there"
        assert (size, held) == (1, b"1"), f"the old log gives {size} keys"
    else:
        assert size == KEYS + written + started, f"{size} keys of {KEYS + written + started}"
        assert held is None, "data of the old log is in the new one"
        kept = [p for p in directory.glob("appendonly.aof.before-*") if p.read_bytes() == before]
        assert kept, "the old log was not kept"

    left = [p.name for p in directory.iterdir() if p.suffix in (".starting", ".rewrite")]
    assert not left, f"left behind: {left}"
    return replaced


def main():
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 20
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else random.randrange(1 << 30)
    print(f"seed {seed}", flush=True)
    random.seed(seed)
    replaced = 0

    for n in range(rounds):
        directory = Path(tempfile.mkdtemp(prefix="mq-kv-logstart-"))
        try:
            replaced += round_(directory, random.uniform(0, LONGEST))
        except BaseException:
            print(f"round {n} failed, kept: {directory}")
            raise
        shutil.rmtree(directory)

    print(f"ok: killed {rounds - replaced} times before the log was in place, {replaced} times after")


if __name__ == "__main__":
    main()
