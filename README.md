# Pulsar clients benchmark

Compares the throughput, CPU cost and memory use of Apache Pulsar clients:
[pulsar-elixir](https://github.com/efcasado/pulsar-elixir),
[pulsar_ex](https://hex.pm/packages/pulsar_ex),
[pulsar-client-erl](https://github.com/emqx/pulsar-client-erl) (`erlang` below),
[Go](https://github.com/apache/pulsar-client-go) and
[Java](https://github.com/apache/pulsar/tree/master/pulsar-client).

## Run

You need Docker with at least 8 CPUs, 8 GiB of memory and 13 GB of free disk below 95% use, and Python or [mise](https://mise.jdx.dev).

```sh
python3 run.py                                        # everything, into docs/results.json
python3 run.py consumer --clients elixir java         # part of it
python3 run.py consumer --cases batched --repetitions 1 --output /tmp/results.json
```

pulsar-elixir is built from the commit in `docker-compose.yml`. `PULSAR_ELIXIR` selects another one,
either a checkout or a Git reference:

```sh
PULSAR_ELIXIR=../pulsar-elixir python3 run.py --clients elixir
PULSAR_ELIXIR=https://github.com/efcasado/pulsar-elixir.git#v4.0.0 python3 run.py --clients elixir
```

The run stops at the first failure and writes results only when it completes.

GitHub Pages publishes the `docs` folder of `main` at
[efcasado.github.io/pulsar-clients-benchmarks](https://efcasado.github.io/pulsar-clients-benchmarks/).
To see your own results on the same page:

```sh
python3 -m http.server --directory docs
```

The page reads its figures and their date from `results.json`. Its text describes the settings and
the machine, so change `docs/index.html` when those change.

## How it works

`run.py` starts a new standalone Pulsar for each repetition of a case, runs the clients one at a
time, and removes it. Pulsar's admin API is published on a free port of localhost, to read its
stats. Each client is a small program in a container, which takes its settings as JSON and prints its
measurements as JSON.

`docker-compose.yml` sets the versions and resources. Pulsar has 4 CPUs and 6 GiB. A client has 2 GiB
and one CPU of its own, or four in the scaling cases.

- **Consumer:** the Go client fills a topic. Each client then drains it from the start
  through a new shared subscription, with one consumer that acknowledges every message.
- **Producer:** concurrent senders publish through one producer, to a topic of the client's own.
  Each waits for its message to be acknowledged before it sends the next. There are 100 senders, or
  1,000 with batching, so that several batches of 100 messages can be in flight.
- **Scaling:** both of the above with four CPUs for the client and 2,000 senders, in batches. The
  cases are one worker (a producer or a consumer), two that share a connection, two with a connection
  each, and one on a topic with two partitions. A client opens one connection, so two connections
  take two clients. The exception is `erlang`, where every producer and consumer opens its own.

A client's own measurements take some of the CPU time being measured, and more in some languages than
in others, so a producer does little of it. Pulsar counts its messages, which `run.py` reads every
second, and each sender times one message in 100. It counts a consumer's too, but only for the jitter:
it counts messages when it delivers them, so a consumer reports when it has handled the last.

Messages are JSON events of 1 KiB, which `run.py` generates and hands to the producers. In batches of
100, zstd makes them about 4.6 times smaller with each client.

Each run first handles a fifth as many messages, unmeasured, as a warmup. The cases, message counts
and client settings are at the top of `run.py`, with the cases that a client does not support. To add a
client, add its program, its service in `docker-compose.yml`, and its name in `run.py`. The Elixir
and Erlang clients share `elixir/benchmark.exs`, and each has a directory with its own part.

## Reading the results

`run.py` records these for each run. The page leaves out jitter and marks a client that was waiting
with a striped bar.

| Column | Meaning |
|---|---|
| Messages/s | Measured messages over the time taken to handle them |
| Jitter | How much throughput varies from second to second: standard deviation over mean |
| CPU s per 1M | CPU time the client's container used per million messages |
| CPU used | Average number of CPUs that the client kept busy, as a percentage of one |
| Peak MiB | Most memory the container used, including startup, warmup and file cache |
| p50, p99 ms | Time from sending a message to its acknowledgement, for one in 100 of a producer's messages |
| Limited by | `waiting` if the client's CPU was idle for more than 10% of the run, otherwise `cpu`. Not given for the scaling cases, where one thread can be the limit while other CPUs are idle |

**Compare throughput only between runs limited by the CPU.** A client that was waiting, usually for
messages or acknowledgements, might go faster with a faster broker. Its CPU cost is still comparable.

Keep in mind that:

- Clients share the receiver queue, batching and concurrency settings. Everything else is each
  client's default, including how it groups acknowledgements.
- `pulsar_ex` cannot wait less than 10 ms to fill a batch, and the others wait 5 ms. Its consumer
  takes messages from its queue at intervals, which limits its throughput. They are set to 10 ms, the
  shortest it allows, because it is less than half as fast with the default of 50 ms.
- `erlang` has no such delay: it sends the messages that are waiting, up to a full batch.
- With one CPU, the JVM chooses its serial garbage collector.
- Pulsar does not write messages to its journal, so producers see lower latency than they would
  with a durable setup.
- Docker Desktop pins containers to its virtual machine's CPUs, not to the host's.
- Three repetitions on one machine show large differences, not small ones.
