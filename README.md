# Pulsar clients benchmarks

[![Benchmarks | results](https://img.shields.io/badge/Benchmarks-results-2f6f8f)](https://efcasado.github.io/pulsar-clients-benchmarks/)
![Last updated](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults.json&query=%24.runs%5B-1%3A%5D.date&label=Last%20updated&color=2f6f8f)
[![Java Client](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults.json&search=.%2A%22client%22%3A%20%22java%22%2C%5Cs%2A%22version%22%3A%20%22%28%5B%5E%22%5D%2B%29%22&replace=%241&flags=s&label=Java%20Client&logo=openjdk&color=b07219)](https://github.com/apache/pulsar/tree/master/pulsar-client)
[![Go Client](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults.json&search=.%2A%22client%22%3A%20%22go%22%2C%5Cs%2A%22version%22%3A%20%22%28%5B%5E%22%5D%2B%29%22&replace=%241&flags=s&label=Go%20Client&logo=go&color=00add8)](https://github.com/apache/pulsar-client-go)
[![Elixir Client](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults.json&search=.%2A%22client%22%3A%20%22elixir%22%2C%5Cs%2A%22version%22%3A%20%22%28%5B%5E%22%5D%2B%29%22&replace=%241&flags=s&label=Elixir%20Client&logo=elixir&color=8847b9)](https://github.com/efcasado/pulsar-elixir)

Measures the throughput, CPU cost, memory use and latency of [Apache Pulsar](https://pulsar.apache.org/)
clients, side by side and with the same settings.

| Client | Language |
| --- | --- |
| [pulsar-elixir](https://github.com/efcasado/pulsar-elixir) | Elixir |
| [pulsar-client-go](https://github.com/apache/pulsar-client-go) | Go |
| [pulsar-client](https://github.com/apache/pulsar/tree/master/pulsar-client) | Java |

Other Elixir and Erlang clients don't support everything that these scenarios need. They are compared with
pulsar-elixir in simpler ones, whose names start with `beam-`:

| Client | Language |
| --- | --- |
| [pulsar_ex](https://github.com/blueshift-labs/pulsar_ex) | Elixir |
| [pulsar-client-erl](https://github.com/emqx/pulsar-client-erl) | Erlang |
| [stargate](https://github.com/jeffgrunewald/stargate) | Elixir |

## Requirements

- [mise](https://mise.jdx.dev/)
- Running [Docker Engine](https://docs.docker.com/engine/install/) with Compose
- At least 8 CPUs, 8 GiB RAM and 16 GB free disk

## Usage

```sh
mise install
mise run benchmark
```

Full runs take about two and a half hours and update `docs/results.json`. The benchmark starts and stops the project's
Docker environment and removes its volumes and data; use `mise run clean` for cleanup alone.

To measure a subset while preserving other results:

```sh
mise run benchmark -- --clients elixir
mise run benchmark -- consumer --clients elixir java --cases batched
```

| Option | Default | Description |
| --- | --- | --- |
| `consumer` or `producer` | both | The operation to measure |
| `--clients` | all | `elixir`, `go`, `java`, `pulsar_ex`, `erlang` or `stargate` |
| `--cases` | all | The scenarios, such as `unbatched`, `batched`, `batched-zstd` or `beam-batched` |
| `--repetitions` | `3` | Runs of each scenario |
| `--output` | `docs/results.json` | The results to update |

### Comparing two versions of a client

```sh
mise run compare-versions elixir 4.1.2 4.1.3 producer --cases batched --repetitions 1
```

The command measures both versions into temporary files, leaving the published results untouched, and compares
them. The arguments are the client (`elixir`, `go` or `java`), the version to compare with and the version to
compare; anything else goes to the benchmark. It prints the medians of both versions and the change between them,
and says when their runs overlap:

```text
producer batched elixir: 4.1.2 (1 runs) -> 4.1.3 (1 runs)
  msg/s         218,843     210,292    -3.9%
  CPU s/1M        4.531       4.712    +4.0%
  MiB               118         111    -5.9%
  p99 ms          4.529       5.057   +11.7%
```

Results drift with the state of the machine: run the command again before you trust a difference of a few percent.
The programs use the current API of each client, so much older versions may not build; for pulsar-elixir, any before
4.1.0. `mise run compare <base> <new>` compares results files that you already have.

## Client settings

In scenarios with a separate connection per partition, Go sets `MaxConnectionsPerBroker` to 100
and Java sets `connectionsPerBroker` to 0 (no sharing). With a limit of two, both partitions
could use the same connection.

In the `beam-` scenarios, pulsar_ex uses its minimum batch delay and polling interval of 10 ms.
With batching enabled, pulsar-client-erl sends up to 100 queued messages without waiting for more.
Its consumer acknowledges each batch immediately. With full batches, it requests 700 more messages when 300 remain.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)
