import unittest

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

    def test_a_client_with_idle_cpu_is_limited_by_the_broker(self):
        self.assertEqual(run.summarize(self.RAW, 1000)["limited_by"], "broker")
        self.assertEqual(run.summarize(self.RAW | {"cpu_us": 2_400_000}, 1000)["limited_by"], "client")

    def test_latency_percentiles_do_not_depend_on_the_order_of_samples(self):
        summary = run.summarize(self.RAW | {"latency_us": [20_000] + [9000] * 9 + [1000] * 90}, 100)
        self.assertEqual((summary["p50_ms"], summary["p99_ms"]), (1, 9))


class PerSecondTest(unittest.TestCase):
    def test_a_consumer_leaves_out_the_incomplete_last_second(self):
        raw = {"duration_us": 2_500_000, "per_second": {"0": 300, "1": 500, "2": 200}}
        self.assertEqual(run.complete_seconds(raw), [300, 500])

    def test_a_consumer_counts_a_second_without_messages(self):
        self.assertEqual(run.complete_seconds({"duration_us": 2_500_000, "per_second": {"1": 1000}}), [0, 1000])

    def test_a_producer_leaves_out_the_warmup_and_what_follows_the_last_message(self):
        counts = [(0, 0), (1, 90), (2, 200), (3, 500), (5, 900), (6, 1100), (7, 1100)]
        self.assertEqual(run.rates(counts, 100, 1100), [300, 200])


if __name__ == "__main__":
    unittest.main()
