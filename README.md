# Pulsar clients benchmarks

[![Benchmarks | results](https://img.shields.io/badge/Benchmarks-results-2f6f8f)](https://efcasado.github.io/pulsar-clients-benchmarks/)
![Last updated](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults-main.json&query=%24.runs%5B-1%3A%5D.date&label=Last%20updated&color=2f6f8f)
[![Java Client](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults-main.json&search=.%2A%22client%22%3A%20%22java%22%2C%5Cs%2A%22version%22%3A%20%22%28%5B%5E%22%5D%2B%29%22&replace=%241&flags=s&label=Java%20Client&logo=openjdk&color=b07219)](https://github.com/apache/pulsar/tree/master/pulsar-client)
[![Go Client](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults-main.json&search=.%2A%22client%22%3A%20%22go%22%2C%5Cs%2A%22version%22%3A%20%22%28%5B%5E%22%5D%2B%29%22&replace=%241&flags=s&label=Go%20Client&logo=go&color=00add8)](https://github.com/apache/pulsar-client-go)
[![Elixir Client](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Fefcasado%2Fpulsar-clients-benchmarks%2Fmain%2Fdocs%2Fresults-main.json&search=.%2A%22client%22%3A%20%22elixir%22%2C%5Cs%2A%22version%22%3A%20%22%28%5B%5E%22%5D%2B%29%22&replace=%241&flags=s&label=Elixir%20Client&logo=elixir&color=8847b9)](https://github.com/efcasado/pulsar-elixir)

Measures the throughput, CPU cost, memory use and latency of [Apache Pulsar](https://pulsar.apache.org/)
clients, side by side and with the same settings.

There are two benchmarks, each with its own clients, scenarios and results. `main` compares:

| Client | Language |
| --- | --- |
| [pulsar-elixir](https://github.com/efcasado/pulsar-elixir) | Elixir |
| [pulsar-client-go](https://github.com/apache/pulsar-client-go) | Go |
| [pulsar-client](https://github.com/apache/pulsar/tree/master/pulsar-client) | Java |

`beam` compares pulsar-elixir with the other Elixir and Erlang clients, in simpler scenarios that all of them support:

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
mise run benchmark main
mise run benchmark beam
```

Full runs take about an hour and 40 minutes for `main` and 50 minutes for `beam`. They update
`docs/results-main.json` and `docs/results-beam.json`. The benchmark starts and stops the project's Docker
environment and removes its volumes and data; use `mise run clean` for cleanup alone.

To measure a subset while preserving other results:

```sh
mise run benchmark -- main --clients elixir
mise run benchmark -- main consumer --clients elixir java --cases batched
```

| Option | Default | Description |
| --- | --- | --- |
| `main` or `beam` | required | The benchmark to run |
| `consumer` or `producer` | both | The operation to measure |
| `--clients` | all | `elixir`, `go` or `java` in `main`; `elixir`, `pulsar_ex`, `erlang` or `stargate` in `beam` |
| `--cases` | all | The scenarios, such as `unbatched`, `batched` or `batched-zstd` |
| `--repetitions` | `3` | Runs of each scenario |
| `--output` | `docs/results-main.json` or `docs/results-beam.json` | The results to update |
| `--version` | the one in its Dockerfile | Another released version of a client |
| `--source` | none | A folder or a Git URL with the source of a client |

### Measuring a branch or a local version

`--source` builds a client from its source, in a folder or on a branch:

```sh
mise run benchmark -- main --clients elixir --source ../pulsar-elixir
mise run benchmark -- main --clients go --source https://github.com/apache/pulsar-client-go.git#master
mise run benchmark -- main --clients java --source https://github.com/apache/pulsar.git#master
```

It works for every client, one at a time. Folders are relative to this repository and include uncommitted changes. URLs
take a branch, a tag or a full commit after the `#`. With `--source` or `--version`, the benchmark only prints the
results, unless `--output` names a file to save them in. It never updates the published ones.

Java needs a version of Pulsar that builds with Gradle. Its first build takes several minutes.

### Comparing two versions of a client

```sh
mise run compare-versions main elixir 4.1.2 4.1.3 producer --cases batched --repetitions 1
mise run compare-versions main elixir 4.1.3 ../pulsar-elixir producer --cases batched --repetitions 1
```

The command measures both versions into temporary files, leaving the published results untouched, and compares
them. The arguments are the benchmark, the client, the version to compare with and the version to compare; anything
else goes to the benchmark. A version is a released one, or a folder or URL as for `--source`. It prints the
medians of both versions and the change between them, and says when their runs overlap:

```text
producer batched elixir: 4.1.2 (1 runs) -> 4.1.3 (1 runs)
  msg/s         218,843     210,292    -3.9%
  CPU s/1M        4.531       4.712    +4.0%
  MiB               118         111    -5.9%
  p99 ms          4.529       5.057   +11.7%
```

Results drift with the state of the machine: run the command again before you trust a difference of a few percent.
The programs use the current API of each client, so much older versions may not build; for pulsar-elixir, any before
3.0.0. Its versions before 3.2.0 cannot run the scenarios of `main` with a connection per partition, and those before
4.1.0 send each acknowledgement on its own, because they cannot group them.

`mise run compare <base> <new>` compares results files that you already have.

## Client settings

In scenarios with a separate connection per partition, Go sets `MaxConnectionsPerBroker` to 100
and Java sets `connectionsPerBroker` to 0 (no sharing). With a limit of two, both partitions
could use the same connection.

In the `beam` benchmark, pulsar_ex uses its minimum batch delay and polling interval of 10 ms.
With batching enabled, pulsar-client-erl sends up to 100 queued messages without waiting for more.
Its consumer acknowledges each batch immediately. With full batches, it requests 700 more messages when 300 remain.

## Contributing

Corrections are welcome, above all from people who know one of the clients well. See [CONTRIBUTING.md](CONTRIBUTING.md).

### Adding a client

A client is a small program in a container of its own, which reads its settings and prints its measurements as JSON.

1. Choose the benchmark: `main` for a client that supports all of its scenarios, or `beam` for an Elixir or Erlang one.
2. Add a directory there with the program and its Dockerfiles. [main/go](main/go) is a good example to follow.
3. Use the same settings as the other clients, and describe any exception on the results page.

[Adding a client](CONTRIBUTING.md#adding-a-client) in the contributing guide has the details.

## License

[MIT](LICENSE)
