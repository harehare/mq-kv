#!/usr/bin/env python3
"""Kills servers under load and checks what synchronous replication promises:
every write that was answered, and every value that was read, is on the replica
promoted in place of a killed primary.

usage: faults.py [ROUNDS] [SEED] [--group | --elect]   (needs `cargo build --release`)

With --elect, servers form a `--group` and replace a lost primary themselves.
Runs with different seeds can go on at once: the seed picks the ports.
With --group, servers run with `--group-size 3` instead of `--sync-replicas 1`.
"""

import random
import signal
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
ELECT = "--elect" in sys.argv
GROUP = "--group" in sys.argv


class Node:
    def __init__(self, port, ports, directory):
        self.port = port
        self.members = ",".join(f"127.0.0.1:{p}" for p in ports)
        self.aof = f"{directory}/{port}.aof"
        self.process = None

    def start(self, primary=None):
        mode = ["--group-size", "3"] if GROUP else ["--sync-replicas", "1"]
        if ELECT:
            mode = ["--group", self.members]
        args = [BINARY, "--aof", self.aof, *mode, "--sync-timeout", "1000"]
        # Nearly always being rewritten, so that servers die in the middle of it.
        args += ["--aof-rewrite-min-size", "100000", "--aof-rewrite-percentage", "10"]
        if primary and not ELECT:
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
            if n % 8 == 0:
                # Shows if a replica goes on from a wrong place.
                run = self.change(run, writer, n)
                continue
            key = f"k:{writer}:{n}"
            self.tried.append(key)
            try:
                if run([b"SET", key.encode(), str(n).encode()]) == ("+", "OK"):
                    self.answered[key] = str(n).encode()
            except (OSError, IndexError):
                run = None

    def change(self, run, writer, n):
        """A write that must be applied exactly once and in order."""
        a, b = random.randrange(50), random.randrange(50)
        commands = random.choice(
            [
                [f"INCR n:{a}"],
                [f"RPUSH l:{a} {writer}:{n}"],
                [f"LMOVE l:{a} l:{b} LEFT RIGHT"],
                [f"RENAME n:{a} n:{b}"],
                [f"DEL l:{a}"],
                [f"SET t:{a} {n} PX 300"],
                ["MULTI", f"INCR n:{a}", f"RPUSH l:{b} {writer}:{n}", "EXEC"],
            ]
        )
        try:
            for command in commands:
                run(command.encode().split())
        except (OSError, IndexError):
            return None
        return run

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


def contents(node):
    """Everything a node holds, but for what expires."""
    run, data = connect(node.port), {}
    for key in run([b"KEYS", b"n:*"]):
        data[key] = run([b"GET", key])
    for key in run([b"KEYS", b"l:*"]):
        data[key] = run([b"LRANGE", key, b"0", b"-1"])
    keys = sorted(run([b"KEYS", b"k:*"]))
    for i in range(0, len(keys), 1000):
        data.update(zip(keys[i : i + 1000], run([b"MGET", *keys[i : i + 1000]])))
    return data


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
    def __init__(self, directory, ports):
        self.syncs = {}
        self.handed = []
        self.nodes = [Node(port, ports, directory) for port in ports]
        self.primary = self.nodes[0]
        for node in self.nodes:
            node.start(None if ELECT or node is self.primary else self.primary)
        if ELECT:
            self.primary = self.elected(self.nodes)
        for node in self.replicas():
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
        if self.traffic.primary is None:
            wanted = contents(self.primary)
            for node in self.replicas():
                got = contents(node)
                differ = [k for k in wanted.keys() | got.keys() if wanted.get(k) != got.get(k)]
                assert not differ, f"{what}: {node.port} differs in {len(differ)}: {differ[:3]}"
        self.count_syncs()

    def count_syncs(self):
        for node in self.nodes:
            text = (node.run("INFO stats") or b"").decode()
            for kind in ("sync_full", "sync_partial_ok"):
                count = int(text.split(kind + ":")[1].split()[0])
                self.syncs[node.process.pid, kind] = count

    def syncs_of(self, wanted):
        return sum(n for (_, kind), n in self.syncs.items() if kind == wanted)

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

    # With --elect, no one is told who the primary is.

    def elected(self, nodes):
        def leads(node):
            return node.info("role") == "master" and node.info("master_quorum") == "1"

        until(lambda: any(leads(n) for n in nodes), 20)
        return next(n for n in nodes if leads(n))

    def back(self, what):
        self.check(what)
        self.traffic.primary = self.primary

    def lose_primary(self):
        old = self.primary
        old.kill()
        self.traffic.pause()
        self.primary = self.elected([n for n in self.nodes if n is not old])
        # The two left serve on without it.
        self.traffic.primary = self.primary
        time.sleep(random.uniform(0, 1))
        old.start()
        self.back("after losing the primary")

    def bounce_primary(self):
        """Back before, while or after the others elect."""
        self.primary.kill()
        self.traffic.pause()
        time.sleep(random.uniform(0, 2.5))
        self.primary.start()
        self.primary = self.elected(self.nodes)
        self.back("after a quick restart of the primary")

    def crash_all(self):
        for node in self.nodes:
            node.kill()
        self.traffic.pause()
        for node in random.sample(self.nodes, 3):
            node.start()
            time.sleep(random.uniform(0, 0.5))
        self.primary = self.elected(self.nodes)
        self.back("after crashing all")

    def pause_primary(self):
        """It wakes up not knowing that it was replaced."""
        old = self.primary
        old.process.send_signal(signal.SIGSTOP)
        self.traffic.pause()
        self.primary = self.elected([n for n in self.nodes if n is not old])
        run = connect(self.primary.port)
        assert run([b"SET", b"news", str(self.primary.port).encode()]) == ("+", "OK")
        old.process.send_signal(signal.SIGCONT)
        # It must refuse, or have become a replica, which says so.
        answer = old.run("GET news")
        if old.info("role") == "master":
            assert not isinstance(answer, bytes) and answer is not None, answer
        self.back("after pausing the primary")

    def hand_over(self):
        """Told to, with writes going on. Far faster than an election."""
        old, new = self.primary, random.choice(self.replicas())
        started = time.time()
        reply = old.run(f"FAILOVER TO 127.0.0.1 {new.port}")
        assert reply == ("+", "OK"), reply
        until(lambda: new.info("role") == "master" and new.info("master_quorum") == "1")
        took = time.time() - started
        assert took < 1.4, f"handing over took {took:.2f} s"
        self.handed.append(took)
        self.traffic.pause()
        self.primary = new
        self.back("after handing over")

    def hand_over_to_one_that_dies(self):
        """Before, while or after it is elected."""
        old, new = self.primary, random.choice(self.replicas())
        reply = old.run(f"FAILOVER TO 127.0.0.1 {new.port} TIMEOUT 1000")
        assert reply == ("+", "OK"), reply
        time.sleep(random.choice([0, 0.001, 0.003, 0.01, 0.05]))
        new.kill()
        self.traffic.pause()
        # Or the old one hands over once the other is back.
        until(lambda: old.info("master_failover_state") == "no-failover")
        self.primary = self.elected([n for n in self.nodes if n is not new])
        new.start()
        self.back("after handing over to one that died")

    def lose_two_in_turn(self):
        """What the last one standing has decides who may win."""
        first, second = random.sample(self.replicas(), 2)
        first.kill()
        time.sleep(random.uniform(0.2, 0.6))
        self.primary.kill()
        self.traffic.pause()
        old = self.primary
        first.start()
        self.primary = self.elected([first, second])
        old.start()
        self.back("after a stale replica voted")

    def stop(self):
        self.traffic.stop()
        for node in self.nodes:
            if node.process:
                node.kill()


def main():
    numbers = [int(arg) for arg in sys.argv[1:] if not arg.startswith("--")]
    rounds = numbers[0] if numbers else 20
    seed = numbers[1] if len(numbers) > 1 else random.randrange(1 << 30)
    random.seed(seed)
    print(f"seed {seed}")
    directory = tempfile.mkdtemp(prefix="mq-kv-faults-")
    base = 20000 + seed % 1000 * 3
    cluster = Cluster(directory, (base, base + 1, base + 2))
    faults = [
        cluster.restart_replica,
        cluster.fail_over,
        cluster.restart_primary,
        cluster.fail_over_twice_leaving_one_behind,
    ]
    if ELECT:
        faults = [
            cluster.hand_over,
            cluster.hand_over_to_one_that_dies,
            cluster.lose_primary,
            cluster.lose_two_in_turn,
            cluster.pause_primary,
            cluster.bounce_primary,
            cluster.crash_all,
            cluster.restart_replica,
        ]
    try:
        for n in range(rounds):
            time.sleep(random.uniform(0.3, 1.0))
            fault = faults[n % len(faults)] if n < len(faults) else random.choice(faults)
            print(f"round {n + 1}: {fault.__name__}, {len(cluster.traffic.answered)} answered", flush=True)
            fault()
        cluster.traffic.pause()
        cluster.check("at the end")
        full, partial = map(cluster.syncs_of, ("sync_full", "sync_partial_ok"))
        print(f"replicas took {full} whole copies and {partial} times only what they had missed")
        if cluster.handed:
            print(f"handed over {len(cluster.handed)} times, in {max(cluster.handed):.2f} s at most")
        print(f"ok: {len(cluster.traffic.answered)} answered, {len(cluster.traffic.seen)} read, none lost")
    finally:
        cluster.stop()
        shutil.rmtree(directory)


if __name__ == "__main__":
    main()
