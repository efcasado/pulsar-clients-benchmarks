#!/usr/bin/env python3
"""Benchmark the clients and write docs/results.json. See README.md."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import pairwise
import json
from math import ceil
from pathlib import Path
from statistics import mean, median, pstdev
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import urlopen

ROOT = Path(__file__).parent
CLIENTS = ["elixir", "go", "java"]

# Timing every send slows some clients down far more than others, so senders time one in latency_every.
SETTINGS = {"size": 1024, "receiver_queue": 1000, "batch_size": 100, "batch_delay_ms": 5, "latency_every": 100}
# Messages measured in each run. A fifth as many are handled first, as a warmup.
CASES = {
    "unbatched": {"batching": False, "compression": "none", "concurrency": 100,
                  "producer": 400_000, "consumer": 1_000_000},
    # Enough senders to keep several batches in flight.
    "batched": {"batching": True, "compression": "none", "concurrency": 1000,
                "producer": 1_500_000, "consumer": 4_000_000},
    "batched-zstd": {"batching": True, "compression": "zstd", "concurrency": 1000,
                     "producer": 1_500_000, "consumer": 5_000_000},
}

# Bytes that the largest case writes, with some room.
DISK_NEEDED = 6_500_000_000


def compose(*args, **options):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, text=True, **options)


def run_client(client, config):
    output = compose("run", "--rm", "-T", client, json.dumps(config), stdout=subprocess.PIPE, timeout=1800).stdout
    return json.loads(output.splitlines()[-1])


def run_consumer(client, config):
    """Run a consumer, which counts its own messages: Pulsar counts those it delivered, handled or not."""
    raw = run_client(client, config)
    return raw | {"per_second": complete_seconds(raw)}


def complete_seconds(raw):
    return [raw["per_second"].get(str(second), 0) for second in range(raw["duration_us"] // 1_000_000)]


def run_producer(client, config):
    """Run a producer while the broker counts its messages, which costs the client nothing."""
    address = compose("port", "pulsar", "8080", stdout=subprocess.PIPE).stdout.strip()
    counts = []
    with ThreadPoolExecutor() as pool:
        running = pool.submit(run_client, client, config)
        while not running.done():
            counts.append((time.monotonic(), messages_in(address, config["topic"])))
            time.sleep(1)
    raw = running.result()
    total = config["warmup"] + config["messages"]
    received = messages_in(address, config["topic"])
    if received != total:
        raise SystemExit(f"{client} sent {total} messages, but Pulsar received {received}")
    return raw | {"per_second": rates(counts, config["warmup"], total)}


def messages_in(address, topic):
    try:
        with urlopen(f"http://{address}/admin/v2/persistent/public/default/{topic}/stats") as response:
            return json.load(response)["msgInCounter"]
    except HTTPError as error:
        if error.code == 404:  # The client has not created the topic yet.
            return 0
        raise


def rates(counts, warmup, total):
    """Messages per second between the counts taken after the warmup and before the last message."""
    measured = [(at, count) for at, count in counts if warmup < count < total]
    return [round((after - before) / (end - start)) for (start, before), (end, after) in pairwise(measured)]


def check_disk():
    """At its disk limit, in docker-compose.yml, Pulsar hangs consumers instead of failing them."""
    output = compose("exec", "-T", "pulsar", "df", "-Pk", "/pulsar", stdout=subprocess.PIPE).stdout
    size, _used, available = (int(kib) * 1024 for kib in output.splitlines()[-1].split()[1:4])
    spare = available - size * 0.05
    if spare < DISK_NEEDED:
        raise SystemExit(f"Docker needs {(DISK_NEEDED - spare) / 1e9:.1f} GB more free disk")


def percentile(samples, percent):
    """The smallest sample that at least this share of the samples do not exceed."""
    return sorted(samples)[ceil(len(samples) * percent / 100) - 1]


def summarize(raw, messages):
    per_second = raw["per_second"]
    cpu_used = raw["cpu_us"] / raw["duration_us"]
    summary = {
        "version": raw["version"],
        "messages_per_second": round(messages * 1_000_000 / raw["duration_us"]),
        "per_second": per_second,
        "jitter": round(pstdev(per_second) / mean(per_second), 3) if per_second else None,
        "cpu_seconds_per_million": round(raw["cpu_us"] / messages, 3),
        "cpu_used": round(cpu_used, 2),
        "limited_by": "client" if cpu_used >= 0.9 else "broker",
        "memory_mib": round(raw["memory_peak"] / 1024**2),
    }
    if raw["latency_us"]:
        summary |= {f"p{p}_ms": percentile(raw["latency_us"], p) / 1000 for p in (50, 99)}
    return summary


def elixir_source():
    """Where pulsar-elixir is built from, and a version that tells apart commits between releases."""
    config = json.loads(compose("--profile", "client", "config", "--format", "json", stdout=subprocess.PIPE).stdout)
    source = config["services"]["elixir"]["build"]["additional_contexts"]["pulsar_elixir"]
    ref = source.partition("#")[2]
    return source, ref[:7] if len(ref) == 40 else ref or "checkout"


def run_case(operation, case, clients):
    settings = CASES[case]
    messages = settings[operation]
    config = SETTINGS | {key: settings[key] for key in ("batching", "compression", "concurrency")}
    config |= {"operation": operation, "topic": "drain", "messages": messages, "warmup": messages // 5}

    # A new broker each time, so that data does not accumulate from one repetition to the next.
    compose("up", "--detach", "--wait", "pulsar")
    try:
        check_disk()
        if operation == "consumer":
            print(f"{case}: filling the topic", flush=True)
            run_client("go", config | {"operation": "producer", "concurrency": 1000})
        for client in clients:
            own = {"subscription": client} if operation == "consumer" else {"topic": client}
            measure = run_producer if operation == "producer" else run_consumer
            result = summarize(measure(client, config | own), messages)
            print(f"{operation} {case} {client}: {result}", flush=True)
            yield {"operation": operation, "case": case, "client": client} | result
    finally:
        compose("down", "--volumes")


def report(runs):
    print(f"\n{'':33}{'msg/s':>10}{'jitter':>8}{'CPU s/1M':>10}{'CPU used':>10}{'MiB':>6}  limited by")
    for key in dict.fromkeys((run["operation"], run["case"], run["client"]) for run in runs):
        group = [run for run in runs if (run["operation"], run["case"], run["client"]) == key]
        rate, jitter, cpu, cpu_used, memory = (
            median(run[field] or 0 for run in group)
            for field in ("messages_per_second", "jitter", "cpu_seconds_per_million", "cpu_used", "memory_mib")
        )
        print(f"{' '.join(key):33}{rate:>10,.0f}{jitter:>8.1%}{cpu:>10.2f}{cpu_used:>10.0%}{memory:>6.0f}"
              f"  {'/'.join(sorted({run['limited_by'] for run in group}))}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", nargs="?", choices=["consumer", "producer"], help="default: both")
    parser.add_argument("--clients", nargs="+", choices=CLIENTS, default=CLIENTS)
    parser.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--output", type=Path, default=ROOT / "docs/results.json")
    args = parser.parse_args()
    operations = [args.operation] if args.operation else ["consumer", "producer"]

    compose("build", *CLIENTS)
    source, elixir_version = elixir_source()
    runs = []
    for operation in operations:
        for case in args.cases:
            for repetition in range(args.repetitions):
                first = repetition % len(args.clients)
                runs += run_case(operation, case, args.clients[first:] + args.clients[:first])
    for run in runs:
        if run["client"] == "elixir":
            run["version"] = elixir_version
    docker = json.loads(subprocess.check_output(["docker", "info", "--format", "{{json .}}"]))
    args.output.write_text(json.dumps({
        "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "docker": {key: docker[key] for key in ("ServerVersion", "OperatingSystem", "Architecture", "NCPU", "MemTotal")},
        "elixir_source": source,
        "settings": SETTINGS,
        "cases": CASES,
        "runs": runs,
    }, indent=1) + "\n")
    report(runs)


if __name__ == "__main__":
    main()
