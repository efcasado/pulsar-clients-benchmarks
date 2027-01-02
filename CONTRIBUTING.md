# Contributing

Corrections are especially welcome: if a program does not do its client justice, open an issue or a
pull request.

## Development setup

You need [mise](https://mise.jdx.dev/) and a running [Docker Engine](https://docs.docker.com/engine/install/)
with Compose. `mise install` installs the Python version in [mise.toml](mise.toml).

| Command | Description |
| --- | --- |
| `mise run test` | Tests `run.py` |
| `mise run benchmark main`, `mise run benchmark beam` | Runs a benchmark |
| `mise run compare <base> <new>` | Compares two results files |
| `mise run compare-versions <main\|beam> <client> <base> <new>` | Measures two versions of a client and compares them |
| `mise run clean` | Removes the project's Docker containers, volumes and data |
| `mise run page` | Serves the page at http://localhost:8000 |

The benchmark task starts and stops the project's Docker environment and removes its volumes and data,
including after a failure.

To try a change, run one scenario once and keep the published results as they are:

```sh
mise run benchmark -- main consumer --clients go --cases batched --repetitions 1 --output /tmp/results.json
```

## How it works

[run.py](run.py) starts a new Pulsar for each repetition of a scenario, runs the clients one at a time,
and removes it. A client is a small program in a container. It takes its settings as JSON and prints
its measurements as JSON.

- **CPUs.** [docker-compose.yml](docker-compose.yml) gives Pulsar and the client CPUs of their own. A client
  has one, so any time that it is idle was spent waiting. The scaling scenarios give it four.
- **Producers.** Senders share the producers. Each sends its share of the messages in flight, waits until all
  of them are acknowledged, and starts over. Messages have one of many keys, and all have the same properties.
- **Consumers.** The default version of the Go client fills a topic. Each client then reads it from the start
  through a subscription of its own, reads the payload and properties of every message, and acknowledges it.
- **Other Elixir and Erlang clients.** They only run in the `beam` benchmark, whose scenarios need nothing that
  one of them lacks. The results page lists what each supports.
- **Measuring.** A client does as little of it as possible, because that takes CPU time too. Pulsar counts a
  producer's messages, and each sender times about one in 100. A consumer reports when it has handled the last.

## Client versions

Clients are released versions from Hex, the Go module proxy and Maven Central, or a Git tag for pulsar-client-erl,
with the dependencies that each version asks for. Each client has an image of its own, based on the newest one that it
builds on. The default version is in its Dockerfile, and the README shows how to
[compare it with another](README.md#comparing-two-versions-of-a-client).

`Dockerfile.source` builds a client from
[a folder or a branch](README.md#measuring-a-branch-or-a-local-version) instead. Change its base image if the source
needs another.

To publish a new version, change the default and measure only that client. pulsar-elixir is in both benchmarks:

```sh
mise run benchmark -- main --clients elixir
mise run benchmark -- beam --clients elixir
```

## Updating the results

The page shows [docs/results-main.json](docs/results-main.json) and [docs/results-beam.json](docs/results-beam.json),
and when each client was measured. Do not edit those files by hand.

- After changing one client, measure that client.
- After adding a scenario, measure that scenario with `--cases`.
- After changing the settings, a scenario, the machine, or the version of Pulsar or Docker, measure
  everything. `run.py` refuses to mix results of different setups.
- When a scenario or setting changes, update the text of [docs/index.html](docs/index.html) too.

## Adding a client

1. Add a directory with its program in `main` or `beam`, a `Dockerfile` with a default `CLIENT_VERSION`, and a
   `Dockerfile.source` that builds the client from its source. Follow [main/go](main/go), or
   [beam/stargate](beam/stargate) for Elixir and Erlang.
2. Use the same queue sizes, batching and acknowledgement settings as the others, and leave everything else at
   its default. Say so on the page when a client needs an exception.
3. Add it to `docker-compose.yml` and `docker-compose.source.yml`, to `BENCHMARKS` in `run.py`, and to
   `docs/index.html`: the list of clients, `names`, a color, and an icon from [Simple Icons](https://simpleicons.org).

## Pull requests

Keep each pull request to one contribution. Run the tests, and look at the page on a wide and a narrow
screen if you change it. Say which results you measured again and on what machine.
