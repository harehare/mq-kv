#!/usr/bin/env python3
"""Follows a group's primary with redis-py while primaries are killed and paused.

usage: switch.py [ROUNDS]   (needs `cargo build --release` and `pip install redis`)
"""

import random
import signal
import shutil
import sys
import tempfile
import time

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

sys.argv, ROUNDS = [sys.argv[0], "--elect"], int((sys.argv[1:] or [6])[0])
from faults import Node, up  # noqa: E402

# The server did nothing, so the command can be sent again whatever it is.
REFUSED = ("NOQUORUM", "NOREPLICAS", "READONLY")


class GroupClient:
    """Finds the primary among `addresses`, and looks again when it is gone."""

    def __init__(self, addresses, patience=15):
        self.addresses, self.patience = addresses, patience
        self.redis = None

    def find(self):
        ask = list(self.addresses)
        while ask:
            host, port = ask.pop(0)
            # Without this redis-py repeats commands itself, `INCR` too.
            once = Retry(NoBackoff(), 0)
            found = redis.Redis(host, port, socket_timeout=1, retry=once)
            try:
                role = found.execute_command("ROLE")
                if role[0] == b"master":
                    # Refused by one that is cut off from the others.
                    found.exists("any")
                    return found
                told = (role[1].decode(), role[2])
                if told in ask:
                    ask.remove(told)
                    ask.insert(0, told)
            except redis.RedisError:
                pass
            found.close()
        return None

    def run(self, *command, repeat):
        """`repeat` says whether the command may take effect twice. If not, a
        connection lost before the reply raises: it may or may not have run."""
        end = time.time() + self.patience
        while time.time() < end:
            if self.redis is None:
                self.redis = self.find()
            if self.redis is None:
                time.sleep(0.05)
                continue
            try:
                return self.redis.execute_command(*command)
            except (redis.ConnectionError, redis.TimeoutError):
                self.redis = None
                if not repeat:
                    raise
            except redis.ResponseError as e:
                # redis-py takes the code off some errors, such as READONLY.
                refused = isinstance(e, redis.ReadOnlyError) or str(e).startswith(REFUSED)
                if not refused:
                    raise
                self.redis = None
        raise TimeoutError("no primary")


def main():
    directory = tempfile.mkdtemp()
    base = random.randrange(26000, 29000)
    ports = (base, base + 1, base + 2)
    nodes = {port: Node(port, ports, directory) for port in ports}
    try:
        for node in nodes.values():
            node.start()
        client = GroupClient([("127.0.0.1", port) for port in ports])
        counted = unknown = n = 0
        waits = []
        for i in range(ROUNDS):
            end = time.time() + 1
            while time.time() < end:
                n += 1
                client.run("SET", f"k:{n}", n, repeat=True)
                client.run("INCR", "n", repeat=False)
                counted += 1
            port = client.redis.connection_pool.connection_kwargs["port"]
            old, kill = nodes[port], i % 2 == 0
            old.kill() if kill else old.process.send_signal(signal.SIGSTOP)
            started = time.time()
            try:
                client.run("INCR", "n", repeat=False)
                counted += 1
            except redis.RedisError:
                unknown += 1
            n += 1
            client.run("SET", f"k:{n}", n, repeat=True)
            waits.append(time.time() - started)
            new = client.redis.connection_pool.connection_kwargs["port"]
            assert new != port
            what = "killed" if kill else "paused"
            print(f"round {i + 1}: {port} {what}, writing to {new} after {waits[-1]:.1f} s", flush=True)
            old.start() if kill else old.process.send_signal(signal.SIGCONT)
            up(old)
        lost = [i for i in range(1, n + 1) if client.run("GET", f"k:{i}", repeat=True) != b"%d" % i]
        assert not lost, f"{len(lost)} lost: {lost[:3]}"
        total = int(client.run("GET", "n", repeat=True))
        assert counted <= total <= counted + unknown, (counted, total, unknown)
        print(f"ok: {n} SET, none lost; {counted} INCR answered, {unknown} unknown, counter at {total}")
    finally:
        for node in nodes.values():
            if node.process:
                node.kill()
        shutil.rmtree(directory)


if __name__ == "__main__":
    main()
