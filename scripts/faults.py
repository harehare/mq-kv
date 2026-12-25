#!/usr/bin/env python3
"""Kills servers under load and checks what synchronous replication promises:
every write that was answered, and every value that was read, is on the replica
promoted in place of a killed primary.

usage: faults.py [ROUNDS] [SEED] [--group]   (needs `cargo build --release`)

With --group, servers run with `--group-size 3` instead of `--sync-replicas 1`.
"""

import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.dont_write_bytecode = True
from compat import connect  # noqa: E402

BINARY = str(Path(__file__).resolve().parent.parent / "target/release/mq-kv")
PORTS = (6391, 6392, 6393)
GROUP = "--group" in sys.argv


class Node:
    def __init__(self, port, directory):
        self.port = port
        self.aof = f"{directory}/{port}.aof"
        self.process = None

    def start(self, primary=None):
        mode = ["--group-size", "3"] if GROUP else ["--sync-replicas", "1"]
        args = [BINARY, "--aof", self.aof, *mode, "--sync-timeout", "1000"]
        if primary:
            args += ["--replicaof", "127.0.0.1", str(primary.port)]
        args.append(f"127.0.0.1:{self.port}")
        self.process = subprocess.Popen(args, stderr=subprocess.DEVNULL)
        until(lambda: self.run("PING") is not None)

    def kill(self):
        self.process.kill()
        self.process.wait()

    def run(self, line):
        try:
            return connect(self.port)(line.encode().split())
        except (OSError, IndexError):
            return None

    def info(self, field):
        text = self.run("INFO replication")
        for line in (text or b"").decode().splitlines():
            if line.startswith(field + ":"):
                return line.split(":", 1)[1]
        return None


def until(done, seconds=10):
    end = time.time() + seconds
    while not done():
        if time.time() > end:
            raise AssertionError("timed out")
        time.sleep(0.02)


class Traffic:
    """Writers and readers aimed at whichever node is primary."""

    def __init__(self):
        self.primary = None
        self.answered = {}
        self.seen = {}
        self.tried = []
        self.stopping = False
        self.threads = [threading.Thread(target=self.write, args=(n,)) for n in range(4)]
        self.threads.append(threading.Thread(target=self.read))
        for thread in self.threads:
            thread.start()

    def client(self):
        """The primary and a connection to it, or `None` for both."""
        node = self.primary
        if node is not None:
            try:
                return node, connect(node.port)
            except OSError:
                pass
        time.sleep(0.01)
        return None, None

    def write(self, writer):
        node, run, n = None, None, 0
        while not self.stopping:
            if run is None or node is not self.primary:
                node, run = self.client()
                continue
            n += 1
            key = f"k:{writer}:{n}"
            self.tried.append(key)
            try:
                if run([b"SET", key.encode(), str(n).encode()]) == ("+", "OK"):
                    self.answered[key] = str(n).encode()
            except (OSError, IndexError):
                run = None

    def read(self):
        node, run = None, None
        while not self.stopping:
            if run is None or node is not self.primary or not self.tried:
                node, run = self.client()
                continue
            key = random.choice(self.tried[-8:])
            try:
                value = run([b"GET", key.encode()])
                if isinstance(value, bytes):
                    self.seen[key] = value
            except (OSError, IndexError):
                run = None

    def pause(self):
        self.primary = None
        time.sleep(0.05)

    def stop(self):
        self.stopping = True
        for thread in self.threads:
            thread.join()


def missing(node, expected):
    run, keys = connect(node.port), list(expected)
    lost = []
    for start in range(0, len(keys), 500):
        batch = keys[start : start + 500]
        values = run([b"MGET", *(k.encode() for k in batch)])
        assert isinstance(values, list), values
        lost += [k for k, v in zip(batch, values) if v != expected[k]]
    return lost


def follow(replica, primary):
    assert replica.run(f"REPLICAOF 127.0.0.1 {primary.port}") == ("+", "OK")


def up(replica):
    until(lambda: replica.info("master_link_status") == "up")


def promote(candidates):
    """The one of the latest term that has applied most of its stream."""
    offsets = {node: int(node.info("slave_repl_offset")) for node in candidates}
    terms = {node: int(node.info("master_repl_term")) for node in candidates}
    best = max(candidates, key=lambda node: (terms[node], offsets[node]))
    assert best.run("REPLICAOF NO ONE") == ("+", "OK")
    return best, {node.port: offset for node, offset in offsets.items()}


class Cluster:
    def __init__(self, directory):
        self.nodes = [Node(port, directory) for port in PORTS]
        self.primary = self.nodes[0]
        self.primary.start()
        for node in self.replicas():
            node.start(self.primary)
            up(node)
        self.traffic = Traffic()
        self.traffic.primary = self.primary

    def replicas(self):
        return [n for n in self.nodes if n is not self.primary]

    def check(self, what):
        # Waits for the replicas, so that the reads below are not held.
        for node in self.replicas():
            up(node)
        time.sleep(0.3)
        expected = {**self.traffic.seen, **self.traffic.answered}
        lost = missing(self.primary, expected)
        assert not lost, f"{what}: {len(lost)} of {len(expected)} lost, such as {lost[:3]}"

    def restart_replica(self):
        node = random.choice(self.replicas())
        node.kill()
        time.sleep(random.uniform(0.1, 0.5))
        node.start(self.primary)
        up(node)

    def fail_over(self):
        old = self.primary
        old.kill()
        self.traffic.pause()
        self.primary, _ = promote(self.replicas())
        other = next(n for n in self.replicas() if n is not old)
        follow(other, self.primary)
        old.start(self.primary)
        self.check("after a failover")
        self.traffic.primary = self.primary

    def restart_primary(self):
        self.primary.kill()
        self.traffic.pause()
        time.sleep(random.uniform(0.1, 0.5))
        self.primary.start()
        self.check("after restarting the primary")
        self.traffic.primary = self.primary

    def fail_over_twice_leaving_one_behind(self):
        """One replica is not told of the first failover, so it stays with
        what it had; it must not win the second."""
        old = self.primary
        old.kill()
        self.traffic.pause()
        self.primary, _ = promote(self.replicas())
        behind = next(n for n in self.replicas() if n is not old)
        old.start(self.primary)
        up(old)
        self.traffic.primary = self.primary
        time.sleep(random.uniform(0.3, 0.8))

        second = self.primary
        second.kill()
        self.traffic.pause()
        self.primary, offsets = promote([old, behind])
        follow(next(n for n in (old, behind) if n is not self.primary), self.primary)
        second.start(self.primary)
        self.check(f"after leaving {behind.port} behind, with offsets {offsets}")
        self.traffic.primary = self.primary

    def stop(self):
        self.traffic.stop()
        for node in self.nodes:
            if node.process:
                node.kill()


def main():
    numbers = [int(arg) for arg in sys.argv[1:] if arg != "--group"]
    rounds = numbers[0] if numbers else 20
    seed = numbers[1] if len(numbers) > 1 else random.randrange(1 << 30)
    random.seed(seed)
    print(f"seed {seed}")
    directory = tempfile.mkdtemp(prefix="mq-kv-faults-")
    cluster = Cluster(directory)
    faults = [
        cluster.restart_replica,
        cluster.fail_over,
        cluster.restart_primary,
        cluster.fail_over_twice_leaving_one_behind,
    ]
    try:
        for n in range(rounds):
            time.sleep(random.uniform(0.3, 1.0))
            fault = faults[n % len(faults)] if n < len(faults) else random.choice(faults)
            print(f"round {n + 1}: {fault.__name__}, {len(cluster.traffic.answered)} answered", flush=True)
            fault()
        cluster.check("at the end")
        print(f"ok: {len(cluster.traffic.answered)} answered, {len(cluster.traffic.seen)} read, none lost")
    finally:
        cluster.stop()
        shutil.rmtree(directory)


if __name__ == "__main__":
    main()
