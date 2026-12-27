# AGENTS.md

Guidance for AI coding agents working on these benchmarks. Read [CONTRIBUTING.md](CONTRIBUTING.md) first: it
explains how the measurements work and when to repeat them.

## Commands

```sh
python3 -m unittest                  # test run.py, before every commit
python3 run.py --clients elixir      # measure one client and update its published results
python3 run.py --help
```

A full run takes over an hour. Run it in the background, one run at a time, and leave the machine
alone until it ends. When only one client changed, measure only that client.

## Layout

| Path | Role |
| --- | --- |
| `run.py` | Scenarios, settings, and the run itself |
| `docker-compose.yml` | Versions, CPUs and memory of Pulsar and the clients |
| `elixir/benchmark.exs` | What the Elixir and Erlang clients share |
| `elixir/*/client.exs`, `go/main.go`, `java/Benchmark.java` | One program for each client |
| `docs/index.html`, `docs/results.json` | The page, published by GitHub Pages from `main` |

## Rules

- **Be fair.** Every client does the same work with the same settings. Disclose on the page anything that
  helps or limits one of them. The maintainer also wrote pulsar-elixir, so hold it to the same standard.
- **Do not edit `docs/results.json` by hand**, and do not publish results of a run that was disturbed.
- **Check claims in the code.** Read a client's source before you write that it supports something.
- **Do not measure at the client's expense.** Counting and timing in the client take the CPU time being
  measured.
- **Keep it small.** `run.py` uses only the standard library, and the page has no dependencies or build.
- **Protect the machine.** Pulsar shares Docker's disk with other containers. Keep the check for free disk
  space, and remove only the containers and images of this project.
