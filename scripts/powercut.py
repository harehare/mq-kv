#!/usr/bin/env python3
"""Cuts the power of servers: kills them and puts their files back to what a
disk would hold, which is what was synced and, of what was not, some of it,
zeros in its place, or nothing. Then checks what they come back with.

usage: powercut.py [SECONDS] [SEED] [SCENARIO]   (needs `cargo build --release`; macOS)

Answered writes have to survive under `--appendfsync always`, and under
`everysec` those that `WAITAOF` answered for, on one server. In a `--group`,
under `always` all of them, however many servers lose power at once; under
`everysec` the servers have to come back and agree. SCENARIO, from 0 to 3, runs
one of the four alone.
"""

import os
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

ROOT = Path(__file__).resolve().parent.parent
BINARY = str(ROOT / "target/release/mq-kv")


def keep(disk, directory):
    """Takes all the files of `directory` to be on the disk."""
    names = []
    for file in directory.iterdir():
        ino = file.stat().st_ino
        shutil.copyfile(file, disk / f"ino-{ino}")
        names.append(f"{ino} {file.name}\n")
    (disk / "names").write_text("".join(names))


def left(synced, live):
    """What a power cut may leave of a file that holds `live` and was synced
    when it held `synced`."""
    if live.startswith(synced):
        more = live[len(synced) :]
        kept = synced + more[: random.choice([0, len(more), random.randint(0, len(more))])]
        if more and random.random() < 0.3:
            kept += bytes(random.choice([1, random.randint(1, len(more)), 5000]))
        return kept
    # Written over in place.
    return random.choice([synced, live])


def cut(disk, directory):
    """Puts `directory` back to what is on the disk. No server may use it."""
    live = {f.stat().st_ino: f.read_bytes() for f in directory.iterdir()}
    files = {}
    names = disk / "names"
    for line in names.read_text().splitlines() if names.exists() else []:
        ino, name = line.split(" ", 1)
        kept = disk / f"ino-{ino}"
        synced = kept.read_bytes() if kept.exists() else b""
        files[name] = left(synced, live.get(int(ino), synced))
    shutil.rmtree(directory)
    shutil.rmtree(disk)
    directory.mkdir()
    disk.mkdir()
    for name, content in files.items():
        (directory / name).write_bytes(content)
    keep(disk, directory)


class Node:
    def __init__(self, library, base, port, policy, members):
        self.port = port
        self.directory, self.disk = base / f"{port}", base / f"{port}.disk"
        self.directory.mkdir()
        self.disk.mkdir()
        self.log = base / f"{port}.log"
        args = [BINARY, "--aof", str(self.directory / "aof"), "--appendfsync", policy]
        args += ["--aof-rewrite-min-size", "200000", "--aof-rewrite-percentage", "50"]
        if members:
            args += ["--group", ",".join(f"127.0.0.1:{p}" for p in members), "--sync-timeout", "1000"]
        self.args = args + [f"127.0.0.1:{port}"]
        self.env = dict(os.environ, DYLD_INSERT_LIBRARIES=library, POWERCUT_DISK=str(self.disk))
        self.process = None
        self.start()

    def start(self):
        with open(self.log, "ab") as log:
            self.process = subprocess.Popen(self.args, stderr=log, env=self.env)
        until(lambda: self.run("PING") == ("+", "PONG"), what=f"{self.port} did not start")

    def kill(self):
        self.process.kill()
        self.process.wait()

    def run(self, line):
        if self.process.poll() is not None:
            raise AssertionError(f"{self.port} is gone")
        try:
            return connect(self.port)(line.encode().split())
        except (OSError, IndexError):
            return None

    def info(self, field):
        for line in (self.run("INFO replication") or b"").decode().splitlines():
            if line.startswith(field + ":"):
                return line.split(":", 1)[1]
        return None


def until(done, seconds=15, what="timed out"):
    end = time.time() + seconds
    while not done():
        if time.time() > end:
            raise AssertionError(what)
        time.sleep(0.02)


def number(reply):
    if isinstance(reply, tuple) and reply[0] == ":":
        return int(reply[1])
    return None


class Traffic:
    """Writers, and what they were told is safe."""

    def __init__(self, ports, waits):
        self.ports, self.waits = ports, waits
        self.sets, self.counts, self.pairs = {}, set(), {}
        self.newest = 0
        self.twice = []
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.round = 0
        self.threads = []

    def start(self):
        self.round += 1
        self.stopping.clear()
        self.threads = [
            threading.Thread(target=self.write, args=(port, f"{self.round}:{port}:{i}"))
            for port in self.ports
            for i in range(8)
        ]
        for thread in self.threads:
            thread.start()

    def write(self, port, name):
        run, n = None, 0
        ok = ("+", "OK")
        while not self.stopping.is_set():
            n += 1
            key = f"{name}:{n}".encode()
            value = key * random.choice([1, 1, 1, 200])
            try:
                run = run or connect(port)
                count = number(run([b"INCR", b"c"]))
                if count is None:
                    time.sleep(0.01)
                    continue
                stored = run([b"SET", b"s:" + key, value]) == ok
                paired = False
                if n % 7 == 0 and run([b"MULTI"]) == ok:
                    run([b"SET", b"a:" + key, value])
                    run([b"SET", b"b:" + key, value])
                    paired = isinstance(run([b"EXEC"]), list)
                if self.waits:
                    held = run([b"WAITAOF", b"1", b"0", b"3000"])
                    if not (isinstance(held, list) and number(held[0]) == 1):
                        continue
                with self.lock:
                    if count in self.counts:
                        self.twice.append(count)
                    self.counts.add(count)
                    self.newest = max(self.newest, count)
                    if stored:
                        self.sets[b"s:" + key] = value
                    if paired:
                        self.pairs[key] = value
            except (OSError, IndexError):
                run = None
                time.sleep(0.01)

    def stop(self):
        self.stopping.set()
        for thread in self.threads:
            thread.join()


def contents(node):
    run = connect(node.port)
    keys = run([b"KEYS", b"*"])
    data = {}
    for i in range(0, len(keys), 500):
        data.update(zip(keys[i : i + 500], run([b"MGET", *keys[i : i + 500]])))
    return data


def check(traffic, held, strict):
    halves = [k for k in held if k[:2] == b"a:" and held.get(b"b:" + k[2:]) != held[k]]
    halves += [k for k in held if k[:2] == b"b:" and b"a:" + k[2:] not in held]
    assert not halves, f"half a transaction: {halves[:3]}"
    if not strict:
        return
    assert not traffic.twice, f"answered twice: {traffic.twice[:3]}"
    lost = [k for k, v in traffic.sets.items() if held.get(k) != v]
    lost += [k for k, v in traffic.pairs.items() if held.get(b"a:" + k) != v]
    assert not lost, f"{len(lost)} of {len(traffic.sets)} lost, such as {lost[:3]}"
    assert int(held.get(b"c", 0)) >= traffic.newest, (held.get(b"c"), traffic.newest)


def scenario(library, base, policy, grouped, seconds):
    ports = random.sample(range(26000, 30000), 3 if grouped else 1)
    nodes, traffic, rounds = [], None, 0
    strict = policy == "always" or not grouped

    def primary():
        found = []

        def one():
            found[:] = [n for n in nodes if n.info("role") == "master" and n.info("master_quorum") != "0"]
            return len(found) == 1

        until(one, what="no primary")
        return found[0]

    def agreed():
        leader = primary() if grouped else nodes[0]
        if grouped:
            until(lambda: leader.info("connected_slaves") == "2", what="replicas did not join")
            offset = int(leader.info("master_repl_offset"))
            for node in nodes:
                if node is not leader:
                    until(lambda: int(node.info("slave_repl_offset") or 0) >= offset, what="behind")
        held = contents(leader)
        for node in nodes:
            other = contents(node)
            differ = [k for k in held.keys() | other.keys() if held.get(k) != other.get(k)]
            assert not differ, f"{node.port} differs from {leader.port} in {len(differ)}, such as {differ[:3]}"
        return held

    try:
        for port in ports:
            nodes.append(Node(library, base, port, policy, ports if grouped else None))
        if grouped:
            primary()
        traffic = Traffic(ports, policy != "always" and not grouped)
        end = time.time() + seconds
        while time.time() < end:
            rounds += 1
            traffic.start()
            # Every other one soon, so that there are many elections.
            longest = 2.5 if policy == "everysec" else 1.2
            time.sleep(random.uniform(0.01, 0.25) if rounds % 2 else random.uniform(0.2, longest))
            if not grouped and random.random() < 0.3:
                nodes[0].run("BGREWRITEAOF")
                time.sleep(random.choice([0, 0.002, 0.02, 0.2]))
            if not grouped and random.random() < 0.3:
                # With nothing written after it, to sync what a rewrite left.
                traffic.stop()
                nodes[0].run("BGREWRITEAOF")
                until(lambda: b"aof_rewrite_in_progress:0" in nodes[0].run("INFO persistence"))
            victims = random.sample(nodes, random.randint(1, len(nodes)))
            if grouped and random.random() < 0.4:
                victims = [primary()]
            for node in victims:
                node.kill()
            if len(victims) < len(nodes) and random.random() < 0.5:
                # The others go on for a while without them.
                time.sleep(random.uniform(0.0, 2.5))
            traffic.stop()
            for node in victims:
                cut(node.disk, node.directory)
                node.start()
            # A write gets through again before the data is looked at.
            count = traffic.newest

            def writes():
                leader = primary() if grouped else nodes[0]
                return number(leader.run("INCR c")) is not None

            until(writes, what="no write after the cut")
            check(traffic, agreed(), strict)
        held = contents(primary() if grouped else nodes[0])
        lost = sum(1 for k in traffic.sets if k not in held)
        print(
            f"ok: {policy}{' group' if grouped else ''}: {rounds} cuts, "
            f"{len(traffic.sets)} writes answered, {lost} of them lost",
            flush=True,
        )
    except BaseException:
        print(f"failed: {policy}{' group' if grouped else ''}, cut {rounds}")
        for node in nodes:
            info = node.run("INFO replication") if node.process.poll() is None else None
            print(node.port, (info or b"gone").decode().split())
            for suffix in ["vote", "position"]:
                file = node.directory / f"aof.{suffix}"
                print(f"  {suffix}: {file.read_bytes() if file.exists() else None}")
            print("\n".join(node.log.read_text().splitlines()[-30:]))
        raise
    finally:
        if traffic:
            traffic.stopping.set()
        for node in nodes:
            node.kill()


def main():
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else random.randrange(1 << 30)
    print(f"seed {seed}", flush=True)
    directory = Path(tempfile.mkdtemp(prefix="mq-kv-powercut-"))
    library = str(directory / "powercut.dylib")
    subprocess.run(["cc", "-dynamiclib", "-O2", "-o", library, str(ROOT / "scripts/powercut.c")], check=True)
    scenarios = [("always", False), ("everysec", False), ("always", True), ("everysec", True)]
    only = [int(sys.argv[3])] if len(sys.argv) > 3 else range(len(scenarios))
    for i in only:
        policy, grouped = scenarios[i]
        random.seed(seed + i)
        base = directory / f"{i}"
        base.mkdir()
        try:
            scenario(library, base, policy, grouped, seconds / len(only))
        except BaseException:
            print("kept:", base)
            raise
    shutil.rmtree(directory)


if __name__ == "__main__":
    main()
