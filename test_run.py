from io import StringIO
import json
import unittest
from unittest.mock import patch

import run


class SummarizeTest(unittest.TestCase):
    RAW = {"version": "1", "duration_us": 2_500_000, "cpu_us": 2_000_000, "memory_peak": 3 * 1024**2,
           "per_second": [300, 500], "latency_us": []}

    def test_jitter_is_relative_to_the_mean(self):
        self.assertEqual(run.summarize(self.RAW, 1000)["jitter"], 0.25)

    def test_normalizes_throughput_and_cpu(self):
        summary = run.summarize(self.RAW, 1000)
        self.assertEqual(summary["messages_per_second"], 400)
        self.assertEqual(summary["cpu_seconds_per_million"], 2000)
        self.assertEqual(summary["cpu_used"], 0.8)

    def test_a_client_with_idle_cpu_was_waiting(self):
        self.assertEqual(run.summarize(self.RAW, 1000)["limited_by"], "waiting")
        self.assertEqual(run.summarize(self.RAW | {"cpu_us": 2_400_000}, 1000)["limited_by"], "cpu")

    def test_a_client_with_several_cpus_can_be_limited_by_one_thread(self):
        self.assertNotIn("limited_by", run.summarize(self.RAW, 1000, cpus=4))

    def test_latency_percentiles_do_not_depend_on_the_order_of_samples(self):
        summary = run.summarize(self.RAW | {"latency_us": [20_000] + [9000] * 9 + [1000] * 90}, 100)
        self.assertEqual((summary["p50_ms"], summary["p99_ms"]), (1, 9))


class EventsTest(unittest.TestCase):
    def test_every_event_has_the_size_of_the_scenario(self):
        cases = [case for benchmark in run.BENCHMARKS.values() for case in benchmark["cases"].values()]
        for size in {(run.SETTINGS | case)["size"] for case in cases}:
            events = list(run.events(1000, size))
            self.assertEqual({len(event) for event in events}, {size})
            self.assertEqual(len({json.loads(event)["id"] for event in events}), 1000)


class PerSecondTest(unittest.TestCase):
    def test_leaves_out_the_warmup_and_what_follows_the_last_message(self):
        counts = [(0, 0), (1, 90), (2, 200), (3, 500), (5, 900), (6, 1100), (7, 1100)]
        self.assertEqual(run.rates(counts, 100, 1100), [300, 200])


class ArgumentsTest(unittest.TestCase):
    def parse(self, *args):
        with patch("sys.argv", ["run.py", *args]), patch("sys.stderr", StringIO()):
            return run.arguments()

    def test_each_benchmark_has_clients_and_results_of_its_own(self):
        main, beam = self.parse("main"), self.parse("beam")
        self.assertEqual(main.clients, ["elixir", "go", "java"])
        self.assertEqual(beam.clients, ["elixir", "pulsar_ex", "erlang", "stargate"])
        self.assertNotEqual(main.output, beam.output)
        with self.assertRaises(SystemExit):
            self.parse("main", "--clients", "stargate")

    def test_another_version_or_source_is_not_published(self):
        for option in ("--version", "--source"):
            self.assertIsNone(self.parse("main", "--clients", "go", option, "1").output)
            with self.assertRaises(SystemExit):
                self.parse("main", "--clients", "go", option, "1", "--output", str(run.BENCHMARKS["main"]["results"]))

    def test_another_version_or_source_is_of_a_single_client(self):
        for option in ("--version", "--source"):
            with self.assertRaises(SystemExit):
                self.parse("main", option, "1")


class SourceTest(unittest.TestCase):
    def test_takes_a_folder_or_a_git_url(self):
        url = "https://github.com/apache/pulsar-client-go.git#master"
        self.assertEqual(run.source_of(url), url)
        self.assertEqual(run.source_of(str(run.ROOT)), str(run.ROOT.resolve()))
        with self.assertRaisesRegex(SystemExit, "not a folder"):
            run.source_of("missing")


class RunsToKeepTest(unittest.TestCase):
    CLIENTS = ["elixir", "go", "java"]
    SETUP = {"pulsar": "5.0.2", "cases": {"batched": {"cpus": 1}}}
    RESULTS = SETUP | {"runs": [{"operation": "consumer", "case": "batched", "client": client}
                                for client in ("elixir", "go")]}

    def keep(self, clients, setup=SETUP):
        return [run["client"] for run in run.runs_to_keep(self.RESULTS, setup, ["consumer"], ["batched"], clients,
                                                            self.CLIENTS)]

    def test_replaces_only_what_is_measured_again(self):
        self.assertEqual(self.keep(["elixir"]), ["go"])

    def test_does_not_mix_results_of_different_setups(self):
        with self.assertRaisesRegex(SystemExit, "different pulsar"):
            self.keep(["elixir"], self.SETUP | {"pulsar": "5.1.0"})

    def test_does_not_mix_results_of_a_case_that_changed(self):
        with self.assertRaisesRegex(SystemExit, "different batched"):
            self.keep(["elixir"], self.SETUP | {"cases": {"batched": {"cpus": 4}}})

    def test_a_new_case_can_be_measured_on_its_own(self):
        setup = self.SETUP | {"cases": self.SETUP["cases"] | {"new": {"cpus": 4}}}
        kept = run.runs_to_keep(self.RESULTS, setup, ["consumer"], ["new"], ["elixir", "go"], self.CLIENTS)
        self.assertEqual([run["client"] for run in kept], ["elixir", "go"])

    def test_a_new_client_can_be_measured_on_its_own(self):
        self.assertEqual(self.keep(["java"]), ["elixir", "go"])

    def test_drops_clients_that_are_no_longer_measured(self):
        removed = [{"operation": "consumer", "case": "batched", "client": "removed"}]
        results = self.RESULTS | {"runs": self.RESULTS["runs"] + removed}
        kept = run.runs_to_keep(results, self.SETUP, ["consumer"], ["batched"], ["elixir"], self.CLIENTS)
        self.assertEqual([run["client"] for run in kept], ["go"])

    def test_everything_can_be_measured_in_a_new_setup(self):
        self.assertEqual(self.keep(["elixir", "go"], self.SETUP | {"pulsar": "5.1.0"}), [])


if __name__ == "__main__":
    unittest.main()
