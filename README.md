# Pulsar clients benchmarks

[![Benchmarks | results](https://img.shields.io/badge/Benchmarks-results-2f6f8f)](https://efcasado.github.io/pulsar-clients-benchmarks/)

Measures the throughput, CPU cost, memory use and latency of [Apache Pulsar](https://pulsar.apache.org/)
clients, side by side and with the same settings.

| Client | Language |
| --- | --- |
| [pulsar-elixir](https://github.com/efcasado/pulsar-elixir) | Elixir |
| [pulsar_ex](https://hex.pm/packages/pulsar_ex) | Elixir |
| [pulsar-client-erl](https://github.com/emqx/pulsar-client-erl) | Erlang |
| [pulsar-client-go](https://github.com/apache/pulsar-client-go) | Go |
| [pulsar-client](https://github.com/apache/pulsar/tree/master/pulsar-client) | Java |

## Usage

You need [mise](https://mise.jdx.dev/) and a running [Docker Engine](https://docs.docker.com/engine/install/)
with Compose. The machine needs at least 8 CPUs, 8 GiB of memory and about 16 GB of free disk.
Measuring one client takes about half of that disk space. `mise install` installs the Python version in
[mise.toml](mise.toml).

The benchmark task starts and stops the project's Docker environment and removes its volumes and data.
Run `mise run clean` to do only the cleanup.

```sh
mise install
mise run benchmark
```

This measures every client in every scenario, which takes over an hour, and updates `docs/results.json`.
To measure part of it, name the clients, the scenarios or the operation. The other results stay as they are:

```sh
mise run benchmark -- --clients elixir
mise run benchmark -- consumer --clients elixir java --cases batched
```

| Option | Default | Description |
| --- | --- | --- |
| `consumer` or `producer` | both | The operation to measure |
| `--clients` | all | `elixir`, `pulsar_ex`, `erlang`, `go` or `java` |
| `--cases` | all | The scenarios, such as `unbatched`, `batched` or `batched-zstd` |
| `--repetitions` | `3` | Runs of each scenario |
| `--output` | `docs/results.json` | The results to update |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)
