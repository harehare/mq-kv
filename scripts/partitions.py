#!/usr/bin/env python3
"""Cuts and slows the links between the servers of a `--group`, while they all
stay up and clients reach every one of them, and checks that there is never more
than one primary to be heard from.

usage: partitions.py [SECONDS] [SEED] [LONG]   (needs `cargo build --release`)

LONG is how often, from 0 to 1, a cut lasts 11 seconds.

Every server is listed by the address of a proxy in front of it. A proxy learns
from the first command of a connection who sent it, so that one direction of one
link can be cut. What is sent over a cut link arrives when it is healed, as TCP
would have it.
"""

import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.dont_write_bytecode = True
from compat import connect  # noqa: E402

BINARY = str(Path(__file__).resolve().parent.parent / "target/release/mq-kv")
NODES = 3


class Network:
    def __init__(self, ports):
        self.ports = ports
        self.cut = set()
        self.delay = 0.0
        self.changed = threading.Condition()

    def set(self, cut=(), delay=0.0):
        with self.changed:
            self.cut, self.delay = set(cut), delay
            self.changed.notify_all()

    def wait(self, link):
        with self.changed:
            while link in self.cut:
                self.changed.wait()
            delay = self.delay
        if delay:
            time.sleep(random.uniform(0, delay))


class Proxy:
    """In front of server `index`, at `network.ports[index]`."""

    def __init__(self, network, index, port):
        self.network, self.index, self.port = network, index, port
        self.listener = socket.create_server(("127.0.0.1", network.ports[index]))
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            client, _ = self.listener.accept()
            threading.Thread(target=self.serve, args=(client,), daemon=True).start()

    def serve(self, client):
        try:
            first = client.recv(65536)
        except OSError:
            first = b""
        words = first.split(b"\r\n")
        sources = [
            i
            for i, port in enumerate(self.network.ports)
            if i != self.index and f"127.0.0.1:{port}".encode() in words
        ]
        if not sources:
            client.close()
            return
        source = sources[0]
        self.network.wait((source, self.index))
        try:
            server = socket.create_connection(("127.0.0.1", self.port))
            server.sendall(first)
        except OSError:
            client.close()
            return
        back = threading.Thread(target=self.pump, args=(server, client, (self.index, source)), daemon=True)
        back.start()
        self.pump(client, server, (source, self.index))

    def pump(self, source, sink, link):
        try:
            while data := source.recv(65536):
                self.network.wait(link)
                sink.sendall(data)
        except OSError:
            pass
        # The end is only heard of over a link that works.
        self.network.wait(link)
        for end in (source, sink):
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class Node:
    def __init__(self, index, port, network, directory):
        self.index, self.port = index, port
        members = [f"127.0.0.1:{p}" for p in network.ports]
        args = [BINARY, "--aof", f"{directory}/{index}.aof", "--group", ",".join(members)]
        args += ["--group-me", members[index], "--sync-timeout", "1000"]
        args.append(f"127.0.0.1:{port}")
        self.args = args
        self.log = open(f"{directory}/{index}.log", "ab")
        self.start()

    def start(self):
        self.process = subprocess.Popen(self.args, stderr=self.log)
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
        for line in (self.run("INFO replication") or b"").decode().splitlines():
            if line.startswith(field + ":"):
                return line.split(":", 1)[1]
        return None

    def leads(self):
        return self.info("role") == "master" and self.info("master_quorum") == "1"


def until(done, seconds=15, what="timed out"):
    end = time.time() + seconds
    while not done():
        if time.time() > end:
            raise AssertionError(what)
        time.sleep(0.02)


class Traffic:
    """A writer for each server, whatever it is, and a reader that asks each
    whether it is the primary and believes those that say so."""

    def __init__(self, nodes):
        self.nodes = nodes
        self.counts = {}
        self.keys = {}
        self.newest = 0
        # The newest value of each writer's own key that was answered.
        self.latest = [0] * len(nodes)
        self.lock = threading.Lock()
        self.wrong = []
        self.stopping = threading.Event()
        self.threads = [threading.Thread(target=self.write, args=(n,)) for n in nodes]
        self.threads.append(threading.Thread(target=self.read))
        for thread in self.threads:
            thread.start()

    def write(self, node):
        run, n = None, 0
        while not self.stopping.is_set():
            n += 1
            try:
                run = run or connect(node.port)
                reply = run([b"INCR", b"c"])
                if isinstance(reply, tuple) and reply[0] == ":":
                    reply = reply[1]
                if not isinstance(reply, (int, str)):
                    reply = None
                if isinstance(reply, str) and not reply.lstrip("-").isdigit():
                    reply = None
                if reply is None:
                    time.sleep(0.01)
                    continue
                with self.lock:
                    count = int(reply)
                    if count in self.counts:
                        self.wrong.append(f"{count} answered by {self.counts[count]} and {node.index}")
                    self.counts[count] = node.index
                    self.newest = max(self.newest, count)
                key = f"k:{node.index}:{n}"
                if run([b"SET", key.encode(), str(n).encode()]) == ("+", "OK"):
                    self.keys[key] = str(n).encode()
                if run([b"SET", b"last:%d" % node.index, str(n).encode()]) == ("+", "OK"):
                    self.latest[node.index] = n
            except (OSError, IndexError):
                run = None
                time.sleep(0.01)

    def read(self):
        """A primary that was replaced must not answer with what is old. Each
        writer's own key is asked for: a server still being written to by it holds
        such a read, but not one that only the new primary's writer changes."""
        while not self.stopping.is_set():
            node = random.choice(self.nodes)
            writer = random.randrange(len(self.nodes))
            newest = self.latest[writer]
            try:
                run = connect(node.port)
                role = run([b"ROLE"])
                value = run([b"GET", b"last:%d" % writer])
            except (OSError, IndexError):
                continue
            if isinstance(role, list) and role[0] == b"master" and isinstance(value, bytes):
                if int(value) < newest:
                    self.wrong.append(f"{node.index} told {value} after {newest} was answered")
            elif isinstance(role, list) and role[0] == b"master" and value is None and newest:
                self.wrong.append(f"{node.index} told nothing after {newest} was answered")
            time.sleep(0.005)

    def stop(self):
        self.stopping.set()
        for thread in self.threads:
            thread.join()


def contents(node):
    run = connect(node.port)
    keys = sorted(run([b"KEYS", b"*"]))
    data = {}
    for i in range(0, len(keys), 500):
        data.update(zip(keys[i : i + 500], run([b"MGET", *keys[i : i + 500]])))
    return data


def both(a, b):
    return [(a, b), (b, a)]


def scenario(nodes, leader):
    """The links to cut, how slow the rest is, and whether a primary must be had."""
    others = [n.index for n in nodes if n.index != leader]
    a, b = random.sample(others, 2)
    lone = random.choice([leader, a])
    behind = [both(a, leader) + both(a, b), both(leader, a) + both(leader, b)]
    name, cut, delay, lives = random.choice(
        [
            ("the primary alone", both(leader, a) + both(leader, b), 0, True),
            ("a replica alone", both(a, leader) + both(a, b), 0, True),
            ("one link to the primary", both(leader, a), 0, True),
            ("the link between replicas", both(a, b), 0, True),
            ("nothing from the primary", [(leader, a), (leader, b)], 0, None),
            ("nothing to the primary", [(a, leader), (b, leader)], 0, None),
            ("one way out of one", [(lone, x) for x in (leader, a, b) if x != lone], 0, None),
            ("only a chain", both(leader, b), 0.02, True),
            ("all cut", both(leader, a) + both(leader, b) + both(a, b), 0, False),
            ("all slow", [], 0.1, None),
            ("all very slow", [], 0.8, False),
            # The one that missed writes must not be elected.
            ("one left behind, then the primary", behind, 0, True),
        ]
    )
    return name, cut, delay, lives


def main():
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else random.randrange(1 << 30)
    random.seed(seed)
    # How often a cut outlasts the time a replica waits to hear anything.
    long = float(sys.argv[3]) if len(sys.argv) > 3 else 0.03
    print(f"seed {seed}", flush=True)
    directory = tempfile.mkdtemp(prefix="mq-kv-partitions-")
    base = 25000 + seed % 500 * 6
    network = Network([base + i for i in range(NODES)])
    nodes, traffic = [], None

    def leader():
        found = []

        def one():
            found[:] = [n for n in nodes if n.leads()]
            return len(found) == 1

        until(one, what="no primary")
        return found[0]

    try:
        ports = [base + NODES + i for i in range(NODES)]
        for i in range(NODES):
            Proxy(network, i, ports[i])
        for i in range(NODES):
            nodes.append(Node(i, ports[i], network, directory))
        leader()
        traffic = Traffic(nodes)
        end, rounds = time.time() + seconds, 0

        while time.time() < end:
            rounds += 1
            primary = leader()
            until(lambda: primary.info("connected_slaves") == "2", what="replicas did not join")
            name, cut, delay, lives = scenario(nodes, primary.index)
            hand = random.random() < 0.25
            print(f"round {rounds}: {name}{', handing over' if hand else ''}, {len(traffic.counts)} answered", flush=True)
            if hand:
                target = random.choice([n for n in nodes if n is not primary])
                primary.run(f"FAILOVER TO 127.0.0.1 {network.ports[target.index]} TIMEOUT 1000")
                time.sleep(random.choice([0, 0.001, 0.01]))
            if cut and isinstance(cut[0], list):
                first, cut = cut
                network.set(first, delay)
                time.sleep(random.uniform(0.3, 1.5))
                # Not healed in between.
            network.set(cut, delay)
            extra = random.random()
            if extra < 0.2:
                # A server crashes and comes back while the links are as they are.
                victim = random.choice(nodes)
                time.sleep(random.uniform(0, 2.5))
                victim.kill()
                time.sleep(random.uniform(0, 2))
                victim.start()
                lives = None
                print(f"  restarted {victim.index}", flush=True)
            elif extra < 0.4:
                # Cut and healed over and over.
                for _ in range(random.randrange(3, 20)):
                    time.sleep(random.uniform(0.02, 0.4))
                    network.set([], delay)
                    time.sleep(random.uniform(0.02, 0.4))
                    network.set(cut, delay)
            # Now and then for longer than a replica waits to hear anything.
            if extra > 1 - long:
                print("  held for 11 s", flush=True)
                time.sleep(11)
            else:
                time.sleep(random.uniform(0.5, 3))
            if lives:
                # Those in touch with a majority get on by themselves.
                before = traffic.newest
                until(lambda: traffic.newest > before, what=f"{name}: no write gets through")
            elif lives is False and not delay and extra >= 0.4:
                time.sleep(1.5)
                before = traffic.newest
                time.sleep(0.5)
                assert traffic.newest == before, f"{name}: writes were answered"
            network.set()
            before = traffic.newest
            until(lambda: traffic.newest > before, what=f"{name}: no write after healing")
            assert not traffic.wrong, f"{name}: {len(traffic.wrong)} wrong, such as {traffic.wrong[:3]}"

        traffic.stop()
        primary = leader()
        for node in nodes:
            if node is not primary:
                until(lambda: node.info("master_link_status") == "up")
        time.sleep(0.5)
        assert not traffic.wrong, traffic.wrong[:3]
        held = contents(primary)
        lost = [k for k, v in traffic.keys.items() if held.get(k.encode()) != v]
        assert not lost, f"{len(lost)} of {len(traffic.keys)} lost, such as {lost[:3]}"
        assert int(held[b"c"]) >= traffic.newest, (held[b"c"], traffic.newest)
        for node in nodes:
            differ = [k for k in held.keys() ^ contents(node).keys()]
            assert contents(node) == held, f"{node.index} differs, such as {differ[:3]}"
        print(f"ok: {rounds} rounds, {len(traffic.counts)} counted and {len(traffic.keys)} keys answered, none lost or twice")
    except BaseException:
        for node in nodes:
            print(node.index, (node.run("INFO replication") or b"").decode().split())
            print("\n".join(Path(node.log.name).read_text().splitlines()[-12:]))
        print("kept:", directory)
        directory = None
        raise
    finally:
        if traffic:
            traffic.stopping.set()
        network.set()
        for node in nodes:
            node.kill()
        if directory:
            shutil.rmtree(directory)


if __name__ == "__main__":
    main()
