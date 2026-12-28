#!/usr/bin/env python3
"""Keep a server busy through redis-py for a long time, gently, and watch it.

    python3 scripts/soak.py SECONDS [SEED] [COMMANDS_PER_SECOND]

Needs redis-py and a release build. One connection sends writes that expire and
are evicted, and others whose outcome is followed here and checked. Memory,
latency and the log are sampled each minute. At the end the server is stopped,
started again from its log, and checked once more.
"""

import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import redis

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BINARY = os.path.join(ROOT, "target", "release", "mq-kv")
MAXMEMORY = 100 * 1024 * 1024
# Keys whose contents are followed. They have no expiry, so that with
# `volatile-lru` none of them is evicted.
FOLLOWED = 50


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start(directory, port):
    server = subprocess.Popen(
        ["nice", BINARY, "--aof", os.path.join(directory, "data.aof"),
         "--maxmemory", str(MAXMEMORY), "--maxmemory-policy", "volatile-lru",
         "--aof-rewrite-min-size", str(64 * 1024 * 1024), f"127.0.0.1:{port}"],
        stderr=open(os.path.join(directory, "server.log"), "a"))
    client = redis.Redis(port=port, decode_responses=True, socket_timeout=30)
    started = time.monotonic()

    while True:
        try:
            client.ping()
            return server, client, time.monotonic() - started
        except redis.RedisError:
            if server.poll() is not None or time.monotonic() - started > 60:
                raise SystemExit("the server did not start")
            time.sleep(0.1)


class Model:
    """What the followed keys should hold."""

    def __init__(self, seed):
        self.random = random.Random(seed)
        self.expected = {}

    def write(self, pipe):
        r = self.random
        kind = r.choice(["string", "counter", "hash", "list", "set", "zset", "path", "stream"])
        key = f"m:{kind}:{r.randrange(FOLLOWED)}"
        item, value = str(r.randrange(20)), "x" * r.randrange(1, 100) + str(r.random())
        remove = r.random() < 0.2
        had = self.expected.get(key)

        if kind == "string":
            pipe.set(key, value)
            self.expected[key] = value
        elif kind == "counter":
            pipe.incr(key)
            self.expected[key] = str(int(had or 0) + 1)
        elif kind == "list":
            items = self.expected.setdefault(key, [])
            pipe.rpush(key, value)
            pipe.ltrim(key, -10, -1)
            items.append(value)
            del items[:-10]
        elif kind == "stream":
            items = self.expected.setdefault(key, [])
            pipe.xadd(key, {"v": value}, maxlen=10, approximate=False)
            items.append(value)
            del items[:-10]
        else:
            fields = self.expected.setdefault(key, {})

            if remove:
                fields.pop(item, None)
                {"hash": lambda: pipe.hdel(key, item),
                 "set": lambda: pipe.srem(key, item),
                 "zset": lambda: pipe.zrem(key, item),
                 "path": lambda: pipe.execute_command("PHDEL", key, "/a", item)}[kind]()
            elif kind == "hash":
                pipe.hset(key, item, value)
                fields[item] = value
            elif kind == "set":
                pipe.sadd(key, item)
                fields[item] = True
            elif kind == "zset":
                score = float(r.randrange(1000))
                pipe.zadd(key, {item: score})
                fields[item] = score
            else:
                pipe.execute_command("PHSET", key, "/a", "FIELDS", 1, item, value)
                fields[item] = value

    def check(self, client):
        """The keys that do not hold what they should."""
        wrong = []

        for key, want in self.expected.items():
            kind = key.split(":")[1]

            if kind in ("string", "counter"):
                got = client.get(key)
            elif kind == "list":
                got = client.lrange(key, 0, -1)
            elif kind == "stream":
                got = [fields["v"] for _, fields in client.xrange(key)]
            elif kind == "hash":
                got = client.hgetall(key)
            elif kind == "set":
                got = {member: True for member in client.smembers(key)}
            elif kind == "zset":
                got = dict(client.zrange(key, 0, -1, withscores=True))
            else:
                flat = client.execute_command("PHGETALL", key, "/a")
                got = flat if isinstance(flat, dict) else dict(zip(flat[::2], flat[1::2]))

            if got != want:
                wrong.append(key)

        return wrong


def fill(pipe, r):
    """A write that is left to expire or to be evicted."""
    key = f"f:{r.randrange(300_000)}"
    ttl = r.randrange(30, 1200)
    pick = r.random()

    if pick < 0.8:
        pipe.set(key, "v" * r.randrange(100, 4000), ex=ttl)
    elif pick < 0.9:
        pipe.hset(f"{key}:h", mapping={str(i): "v" * 50 for i in range(r.randrange(1, 40))})
        pipe.expire(f"{key}:h", ttl)
    else:
        pipe.zadd(f"{key}:z", {str(i): i for i in range(r.randrange(1, 300))})
        pipe.expire(f"{key}:z", ttl)


def percentile(sorted_values, share):
    return sorted_values[min(len(sorted_values) - 1, int(len(sorted_values) * share))]


def cpu(pid):
    out = subprocess.run(["ps", "-o", "%cpu=", "-p", str(pid)], capture_output=True, text=True)
    return float(out.stdout.strip() or 0)


def main():
    seconds = int(sys.argv[1])
    seed = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    rate = int(sys.argv[3]) if len(sys.argv) > 3 else 500
    directory = tempfile.mkdtemp(prefix="mq-kv-soak-")
    port = free_port()
    server, client, _ = start(directory, port)
    model = Model(seed)
    r = random.Random(seed + 1)
    subscriber = client.pubsub(ignore_subscribe_messages=True)
    subscriber.subscribe("news")
    subscriber.get_message(timeout=1)
    failures = []
    latencies, sent, published = [], 0, 0
    begun = time.monotonic()
    next_tick, next_sample, next_check = begun, begun + 60, begun + 30
    batch = 10

    print("minute  used_MB  rss_MB    keys  aof_MB  expired  evicted  p50_ms  p99_ms  max_ms  cpu_%",
          flush=True)

    try:
        while time.monotonic() - begun < seconds:
            pipe = client.pipeline(transaction=r.random() < 0.1)

            for _ in range(batch):
                if r.random() < 0.3:
                    model.write(pipe)
                elif r.random() < 0.6:
                    fill(pipe, r)
                else:
                    pipe.get(f"f:{r.randrange(300_000)}")

            sent += len(pipe.command_stack)
            pipe.execute()
            before = time.perf_counter()
            client.get(f"m:string:{r.randrange(FOLLOWED)}")
            latencies.append((time.perf_counter() - before) * 1000)

            if r.random() < 0.02:
                published += 1
                client.publish("news", published)
                message = subscriber.get_message(timeout=5)

                if not message or message["data"] != str(published):
                    failures.append(f"message {published} came as {message}")

            now = time.monotonic()

            if now >= next_check:
                wrong = model.check(client)
                failures.extend(f"{key} differs" for key in wrong[:5])
                next_check = now + 60

            if now >= next_sample:
                info = client.info()
                latencies.sort()
                print(f"{(now - begun) / 60:6.0f}  {info.get('used_memory', 0) / 2**20:7.1f}"
                      f"  {info.get('used_memory_rss', 0) / 2**20:6.1f}  {client.dbsize():6}"
                      f"  {os.path.getsize(os.path.join(directory, 'data.aof')) / 2**20:6.1f}"
                      f"  {info.get('expired_keys', 0):7}  {info.get('evicted_keys', 0):7}"
                      f"  {percentile(latencies, 0.5):6.2f}  {percentile(latencies, 0.99):6.2f}"
                      f"  {latencies[-1]:6.1f}  {cpu(server.pid):5.1f}", flush=True)
                latencies = []
                next_sample += 60

            # Behind after a slow spell, it does not hurry to catch up.
            next_tick = max(next_tick + batch / rate, time.monotonic())
            time.sleep(max(0, next_tick - time.monotonic()))

        failures.extend(f"{key} differs at the end" for key in model.check(client)[:10])
        keys = client.dbsize()
        server.send_signal(signal.SIGTERM)

        if server.wait(timeout=60) != 0:
            failures.append(f"the server ended with {server.returncode}")

        server, client, took = start(directory, port)
        failures.extend(f"{key} differs after a restart" for key in model.check(client)[:10])
        print(f"sent {sent} commands and {published} messages; followed {len(model.expected)} keys")
        print(f"restart: {keys} keys before, {client.dbsize()} after, loaded in {took:.1f} s")
    finally:
        server.kill()
        server.wait()
        log = open(os.path.join(directory, "server.log")).read()
        print("server log:", *log.strip().splitlines()[-8:], sep="\n  ")
        shutil.rmtree(directory)

    print("failures:", len(failures))

    for failure in failures[:20]:
        print(" ", failure)

    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
