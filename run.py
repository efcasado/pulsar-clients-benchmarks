#!/usr/bin/env python3
"""Benchmark the clients and update the published results. See README.md."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import pairwise
import json
from math import ceil
import os
from pathlib import Path
from random import Random
from statistics import mean, median, pstdev
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import UUID

ROOT = Path(__file__).resolve().parent
# Each sender sends its share of in_flight, waits until all of it is acknowledged, and starts over.
# In total that is the default limit of the Go and Elixir clients.
# Timing every send slows some clients down far more than others, so senders time one in latency_every. It is not a
# divisor of what they send at once, or they would always time the same positions.
# Every message has these properties, and one of in_flight keys: a single key would leave a partition idle.
# Pulsar pauses a consumer with 50,000 messages to acknowledge. With a delay of 100 ms, the default of the main clients,
# that would limit a consumer to about 500,000 messages per second.
SETTINGS = {"size": 1024, "receiver_queue": 1000, "ack_group_size": 1000, "ack_delay_ms": 10,
            "batch_index_ack": False, "batch_size": 100, "batch_delay_ms": 5,
            "senders": 10, "in_flight": 1000, "latency_every": 101,
            "properties": {"content-type": "application/json", "source": "orders",
                           "trace-id": "4bf92f3577b34da6a3ce929d0e0e4736"}}
# Which CPUs a client gets. Pulsar has 1 to 4, in docker-compose.yml.
CPUS = {1: "0", 4: "0,5-7"}

# A worker is a producer or a consumer. Without partitions, the topic is not a partitioned one.
# With more connections than workers, each partition of a worker gets a connection of its own.
SINGLE = {"cpus": 1, "workers": 1, "connections": 1, "partitions": 0}
# With little data in each message, what a client does for every message counts most.
SMALL = SINGLE | {"size": 100, "producer": 4_000_000}
# A single CPU leaves nothing to run in parallel.
SCALING = SINGLE | {"cpus": 4, "batching": True, "compression": "zstd",
                    "producer": 2_000_000, "consumer": 4_000_000}
# What all clients for the BEAM can do: not all of them have properties, or a way to send without waiting.
# The slowest one handles about 10,000 messages per second, so there are fewer messages.
BEAM = SINGLE | {"compression": "none", "properties": {}, "senders": SETTINGS["in_flight"]}
# The producer and consumer values are the messages measured in each run. A fifth as many are handled first, as a warmup.
MAIN_CASES = {
    "unbatched": SINGLE | {"batching": False, "compression": "none",
                           "producer": 2_000_000, "consumer": 1_000_000},
    "batched": SINGLE | {"batching": True, "compression": "none",
                         "producer": 2_000_000, "consumer": 4_000_000},
    "batched-zstd": SINGLE | {"batching": True, "compression": "zstd",
                              "producer": 2_000_000, "consumer": 4_000_000},
    "small-unbatched": SMALL | {"batching": False, "compression": "none", "consumer": 2_000_000},
    "small-batched": SMALL | {"batching": True, "compression": "none", "consumer": 8_000_000},
    "small-batched-zstd": SMALL | {"batching": True, "compression": "zstd", "consumer": 8_000_000},
    "scaling-one": SCALING,
    "scaling-workers": SCALING | {"workers": 2},
    "scaling-connections": SCALING | {"workers": 2, "connections": 2},
    "scaling-partitions": SCALING | {"connections": 2, "partitions": 2},
    "scaling-all": SCALING | {"workers": 2, "connections": 4, "partitions": 2},
}
BEAM_CASES = {
    "unbatched": BEAM | {"batching": False, "producer": 500_000, "consumer": 500_000},
    "small-unbatched": BEAM | {"size": 100, "batching": False, "producer": 500_000, "consumer": 500_000},
    "batched": BEAM | {"batching": True, "producer": 1_000_000, "consumer": 2_000_000},
    "small-batched": BEAM | {"size": 100, "batching": True, "producer": 1_000_000, "consumer": 2_000_000},
}

# Each benchmark has clients, scenarios and results of its own.
BENCHMARKS = {
    "main": {"clients": ["elixir", "go", "java"], "cases": MAIN_CASES, "results": ROOT / "docs/results-main.json"},
    # Clients for the BEAM, the virtual machine of Elixir and Erlang.
    "beam": {"clients": ["elixir", "pulsar_ex", "erlang", "stargate"], "cases": BEAM_CASES,
             "results": ROOT / "docs/results-beam.json"},
}


def compose(*args, **options):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, text=True, **options)


def events(count, size):
    """Distinct JSON events of the same size, which compress about as well as real ones. Small ones have fewer fields."""
    random = Random(1)
    words = ["delivery", "please", "leave", "the", "parcel", "with", "a", "neighbour", "at", "door", "call", "before"]
    for number in range(count):
        event = {
            "id": str(UUID(int=random.getrandbits(128))),
            "type": random.choice(["order.created", "order.paid", "order.shipped", "order.cancelled"]),
        }
        if size >= 1000:
            event |= {
                "time": f"2026-{random.randint(1, 12):02}-{random.randint(1, 28):02}T{random.randint(0, 23):02}:"
                        f"{random.randint(0, 59):02}:{random.randint(0, 59):02}.{random.randint(0, 999):03}Z",
                "customer": {"id": random.randint(1, 10**7), "country": random.choice(["DE", "ES", "FR", "SE", "US"]),
                             "session": f"{random.getrandbits(128):032x}"},
                "items": [{"sku": f"SKU-{random.randint(1, 99999):05}", "quantity": random.randint(1, 5),
                           "price": random.randint(100, 50_000) / 100, "currency": "EUR"}
                          for _ in range(random.randint(3, 6))],
            }
        event |= {"number": number, "note": ""}
        missing = size - len(json.dumps(event))
        event["note"] = " ".join(random.choice(words) for _ in range(missing))[:missing]
        yield json.dumps(event)


def run_client(client, config):
    """Run a client while the broker counts its messages, which costs the client nothing."""
    address = admin_address()
    counts = []
    with ThreadPoolExecutor() as pool:
        running = pool.submit(measure, client, config)
        while not running.done():
            counts.append((time.monotonic(), broker_count(address, config)))
            time.sleep(1)
    total = config["warmup"] + config["messages"]
    raw = running.result()
    if (count := broker_count(address, config)) != total:
        raise SystemExit(f"{client} handled {total} messages, but Pulsar counted {count}")
    return raw | {"per_second": rates(counts, config["warmup"], total)}


def measure(client, config):
    payloads = "".join(events(1000, config["size"])) if config["operation"] == "producer" else ""
    output = compose("run", "--rm", "-T", client, json.dumps(config), input=payloads, stdout=subprocess.PIPE,
                     timeout=1800, env=os.environ | {"CLIENT_CPUS": CPUS[config["cpus"]]}).stdout
    return json.loads(output.splitlines()[-1])


def broker_count(address, config):
    """Messages the topic received, or delivered to the subscription."""
    try:
        with admin(address, f"{config['topic']}/{'partitioned-stats' if config['partitions'] else 'stats'}") as response:
            stats = json.load(response)
    except HTTPError as error:
        if error.code == 404:  # The client has not created the topic yet.
            return 0
        raise
    if config["operation"] == "producer":
        return stats["msgInCounter"]
    return stats["subscriptions"].get(config["subscription"], {}).get("msgOutCounter", 0)


def admin_address():
    return compose("port", "pulsar", "8080", stdout=subprocess.PIPE).stdout.strip()


def admin(address, path, **request):
    return urlopen(Request(f"http://{address}/admin/v2/persistent/public/default/{path}", **request))


def create(path, body):
    admin(admin_address(), path, method="PUT", data=json.dumps(body).encode(),
          headers={"Content-Type": "application/json"}).close()


def create_topic(config):
    if config["partitions"]:
        create(f"{config['topic']}/partitions", config["partitions"])


def create_subscription(config):
    """At the start of the topic, so that no client has to ask for it."""
    create(f"{config['topic']}/subscription/{config['subscription']}", {"ledgerId": -1, "entryId": -1})


def rates(counts, warmup, total):
    """Messages per second between the counts taken after the warmup and before the last message."""
    measured = [(at, count) for at, count in counts if warmup < count < total]
    return [round((after - before) / (end - start)) for (start, before), (end, after) in pairwise(measured)]


def check_disk(messages, size):
    """At its disk limit, in docker-compose.yml, Pulsar hangs consumers instead of failing them."""
    output = compose("exec", "-T", "pulsar", "df", "-Pk", "/pulsar", stdout=subprocess.PIPE).stdout
    disk, _used, available = (int(kib) * 1024 for kib in output.splitlines()[-1].split()[1:4])
    spare = available - disk * 0.05
    # The key, the properties and what else Pulsar stores add less than 256 bytes.
    needed = messages * (size + 256)
    if spare < needed:
        raise SystemExit(f"Docker needs {(needed - spare) / 1e9:.1f} GB more free disk")


def percentile(samples, percent):
    """The smallest sample that at least this share of the samples do not exceed."""
    return sorted(samples)[ceil(len(samples) * percent / 100) - 1]


def summarize(raw, messages, cpus=1):
    per_second = raw["per_second"]
    cpu_used = raw["cpu_us"] / raw["duration_us"]
    summary = {
        "version": raw["version"],
        "messages_per_second": round(messages * 1_000_000 / raw["duration_us"]),
        "per_second": per_second,
        "jitter": round(pstdev(per_second) / mean(per_second), 3) if per_second else None,
        "cpu_seconds_per_million": round(raw["cpu_us"] / messages, 3),
        "cpu_used": round(cpu_used, 2),
        "memory_mib": round(raw["memory_peak"] / 1024**2),
    }
    # With more CPUs, a client can be at the limit of one thread while the other CPUs are idle.
    if cpus == 1:
        summary["limited_by"] = "cpu" if cpu_used >= 0.9 else "waiting"
    if raw["latency_us"]:
        summary |= {f"p{p}_ms": percentile(raw["latency_us"], p) / 1000 for p in (50, 99)}
    return summary


def services():
    config = compose("--profile", "client", "config", "--format", "json", stdout=subprocess.PIPE).stdout
    return json.loads(config)["services"]


def setup(pulsar, cases):
    """What has to be the same for two results to be compared."""
    docker = json.loads(subprocess.check_output(["docker", "info", "--format", "{{json .}}"]))
    return {
        "pulsar": pulsar["image"],
        "docker": {key: docker[key] for key in ("ServerVersion", "OperatingSystem", "Architecture", "NCPU", "MemTotal")},
        "settings": SETTINGS,
        "cases": cases,
    }


def runs_to_keep(results, setup, operations, cases, clients, all_clients):
    """The runs in earlier results that a new measurement does not replace."""
    kept = [run for run in results.get("runs", []) if run["client"] in all_clients
            and not (run["operation"] in operations and run["case"] in cases and run["client"] in clients)]
    changed = [key for key in setup if key != "cases" and results.get(key) != setup[key]]
    # A new case does not affect the results of the others.
    changed += sorted(case for case in {run["case"] for run in kept}
                      if results["cases"].get(case) != setup["cases"].get(case))
    if kept and changed:
        raise SystemExit(f"The other results were measured with different {', '.join(changed)}. "
                         "Run everything, or use --output to write to another file.")
    return kept


def source_of(value):
    """A folder or a Git URL, as Docker Compose takes them."""
    if "://" in value:
        return value
    folder = Path(value).expanduser().resolve()
    if not folder.is_dir():
        raise SystemExit(f"{folder} is not a folder. For a branch, use a URL such as https://host/owner/repo.git#branch")
    return str(folder)


def build(clients, version=None, source=None):
    """Build the default version of each client, or another version or the source of one."""
    compose("build", "filler")
    if source:
        compose("--file", "docker-compose.yml", "--file", "docker-compose.source.yml", "build", *clients,
                env=os.environ | {"CLIENT_SOURCE": source})
    else:
        compose("build", *clients, env=os.environ | ({"CLIENT_VERSION": version} if version else {}))


def run_case(operation, case, settings, clients):
    messages = settings[operation]
    config = SETTINGS | {key: value for key, value in settings.items() if key not in ("producer", "consumer")}
    config |= {"operation": operation, "topic": "drain", "messages": messages, "warmup": messages // 5}

    # A new broker each time, so that data does not accumulate from one repetition to the next.
    compose("up", "--detach", "--wait", "pulsar")
    try:
        # Consumers read the same topic, and each producer writes one of its own.
        check_disk((messages + config["warmup"]) * (1 if operation == "consumer" else len(clients)),
                   config["size"])
        if operation == "consumer":
            print(f"{case}: filling the topic", flush=True)
            create_topic(config)
            run_client("filler", config | {"operation": "producer", "workers": 1, "connections": 1,
                                           "senders": SETTINGS["senders"]})
        for client in clients:
            own = config | ({"subscription": client} if operation == "consumer" else {"topic": client})
            if operation == "producer":
                create_topic(own)
            else:
                create_subscription(own)
            result = summarize(run_client(client, own), messages, settings["cpus"])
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
              f"  {'/'.join(sorted({run.get('limited_by', '') for run in group}))}")


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    benchmarks = parser.add_subparsers(dest="benchmark", required=True)
    for name, benchmark in BENCHMARKS.items():
        command = benchmarks.add_parser(name, help=", ".join(benchmark["clients"]))
        command.add_argument("operation", nargs="?", choices=["consumer", "producer"], help="default: both")
        command.add_argument("--clients", nargs="+", choices=benchmark["clients"], default=benchmark["clients"])
        command.add_argument("--cases", nargs="+", choices=benchmark["cases"], default=list(benchmark["cases"]))
        command.add_argument("--repetitions", type=int, default=3)
        command.add_argument("--output", type=Path,
                             help="results to update: what is not measured again stays "
                                  f"(default: {benchmark['results'].relative_to(ROOT)})")
        other = command.add_mutually_exclusive_group()
        other.add_argument("--version", help="measure another released version of one client, without publishing it")
        other.add_argument("--source", help="measure one client from a folder or a Git URL, without publishing it")
    args = parser.parse_args()
    published = BENCHMARKS[args.benchmark]["results"]
    if args.version or args.source:
        if len(args.clients) != 1:
            parser.error("--version and --source need --clients with a single client")
        if args.output and args.output.resolve() == published:
            parser.error("only the default versions are published: use another --output")
    else:
        args.output = args.output or published
    return args


def main():
    args = arguments()
    benchmark = BENCHMARKS[args.benchmark]
    operations = [args.operation] if args.operation else ["consumer", "producer"]
    source = source_of(args.source) if args.source else None

    current = setup(services()["pulsar"], benchmark["cases"])
    previous = json.loads(args.output.read_text()) if args.output and args.output.exists() else {}
    kept = runs_to_keep(previous, current, operations, args.cases, args.clients, benchmark["clients"])
    build(args.clients, args.version, source)
    runs = []
    for operation in operations:
        for case in args.cases:
            for repetition in range(args.repetitions):
                first = repetition % len(args.clients)
                runs += run_case(operation, case, benchmark["cases"][case], args.clients[first:] + args.clients[:first])
    date = datetime.now(timezone.utc).date().isoformat()
    for run in runs:
        run["date"] = date
        if source:
            run["version"] = args.source
    if args.output:
        args.output.write_text(json.dumps(current | {"runs": kept + runs}, indent=1) + "\n")
    report(runs)


if __name__ == "__main__":
    main()
