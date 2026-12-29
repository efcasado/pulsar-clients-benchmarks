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

## Requirements

- [mise](https://mise.jdx.dev/)
- Running [Docker Engine](https://docs.docker.com/engine/install/) with Compose
- At least 8 CPUs, 8 GiB RAM and 16 GB free disk; one client uses about half the disk

## Usage

```sh
mise install
mise run benchmark
```

Full runs take over an hour and update `docs/results.json`. The benchmark starts and stops the project's
Docker environment and removes its volumes and data; use `mise run clean` for cleanup alone.

To measure a subset while preserving other results:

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
