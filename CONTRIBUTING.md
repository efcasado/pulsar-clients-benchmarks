# Contributing

Corrections are especially welcome: if a program does not do its client justice, open an issue or a
pull request.

## Development setup

You need Docker and Python 3. [mise](https://mise.jdx.dev/) is optional, and installs the Python
version in [mise.toml](mise.toml).

| Command | With mise | Description |
| --- | --- | --- |
| `python3 -m unittest` | `mise run test` | Tests `run.py` |
| `python3 run.py` | `mise run benchmark` | Runs the benchmarks |
| `python3 -m http.server -d docs` | `mise run page` | Serves the page at http://localhost:8000 |

To try a change, run one scenario once and keep the published results as they are:

```sh
python3 run.py consumer --clients go --cases batched --repetitions 1 --output /tmp/results.json
```

## How it works

[run.py](run.py) starts a new Pulsar for each repetition of a scenario, runs the clients one at a time,
and removes it. A client is a small program in a container. It takes its settings as JSON and prints
its measurements as JSON.

- **CPUs.** [docker-compose.yml](docker-compose.yml) gives Pulsar and the client CPUs of their own. A client
  has one, so any time that it is idle was spent waiting. The scaling scenarios give it four.
- **Producers.** Senders share a producer, and each waits for its message to be acknowledged before it
  sends the next.
- **Consumers.** The Go client fills a topic. Each client then reads it from the start through a
  subscription of its own, and acknowledges every message.
- **Measuring.** A client does as little of it as possible, because that takes CPU time too. Pulsar counts a
  producer's messages, and each sender times one in 100. A consumer reports when it has handled the last.

## Working on pulsar-elixir

Its version is the commit in [docker-compose.yml](docker-compose.yml). `PULSAR_ELIXIR` selects another, either a
checkout or a Git reference. Compare a branch with the version it starts from:

```sh
PULSAR_ELIXIR=../pulsar-elixir python3 run.py --clients elixir --output /tmp/branch.json
PULSAR_ELIXIR=https://github.com/efcasado/pulsar-elixir.git#main python3 run.py --clients elixir --output /tmp/main.json
```

Results drift with the state of the machine, so measure both on the same day, and alternate between them
before you trust a difference of a few percent.

To publish a new version, change the commit in `docker-compose.yml` and measure only pulsar-elixir:

```sh
python3 run.py --clients elixir
```

## Updating the results

The page shows [docs/results.json](docs/results.json), and when each client was measured. Do not edit that file
by hand.

- After changing one client, measure that client.
- After changing the settings, a scenario, the machine, or the version of Pulsar or Docker, measure
  everything. `run.py` refuses to mix results of different setups.
- When a scenario or setting changes, update the text of [docs/index.html](docs/index.html) too.

## Adding a client

1. Add its program and Dockerfile in a directory of its own, with its versions pinned. Follow
   [go/main.go](go/main.go), or [elixir/pulsar_ex](elixir/pulsar_ex) for Elixir and Erlang.
2. Use the same queue sizes and batching as the others, and leave everything else at its default. Say so on
   the page when a client needs an exception.
3. Add it to `docker-compose.yml`, to `CLIENTS` in `run.py`, and to `names` and a section in `docs/index.html`.
   List the scenarios that it cannot run in `UNSUPPORTED`.

## Pull requests

Keep each pull request to one contribution. Run the tests, and look at the page on a wide and a narrow
screen if you change it. Say which results you measured again and on what machine.
