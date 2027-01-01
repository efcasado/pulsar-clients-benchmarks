# AGENTS.md

Guidance for AI coding agents working on these benchmarks. Read [CONTRIBUTING.md](CONTRIBUTING.md) first: it
explains how the measurements work and when to repeat them.

## Commands

Run `mise install` once after checkout.

```sh
mise run test                          # test run.py, before every commit
mise run benchmark -- --clients elixir # measure one client and update its published results
mise run benchmark -- --help
mise run compare -- <base> <new>       # compare two results files, such as two versions of a client
mise run compare-versions <client> <base> <new> # measure two versions of a client and compare them
mise run clean                         # remove the project's Docker containers, volumes and data
```

The benchmark task starts and stops the project's Docker environment and removes its volumes and data,
including after a failure.

A full run takes about two and a half hours. Run it in the background, one run at a time, and leave the machine
alone until it ends. When only one client changed, measure only that client.

## Layout

| Path | Role |
| --- | --- |
| `run.py` | Scenarios, settings, and the run itself |
| `docker-compose.yml` | Version of Pulsar, and the CPUs and memory of Pulsar and the clients |
| `elixir/*/client.exs`, `go/main.go`, `java/Benchmark.java` | One program for each client |
| `elixir/benchmark.exs` | The part of the Elixir and Erlang programs that does not depend on the client |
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
