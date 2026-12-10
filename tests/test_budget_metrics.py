import unittest

from block_io_tag_validator.budget import BoundedLruTable, BoundedRing
from block_io_tag_validator.metrics import latency_summary, percentile, ratio, throughput_iops
from block_io_tag_validator.model import DeviceSpec


class BoundedStoreTests(unittest.TestCase):
    def test_ring_retains_latest_and_counts_evictions(self) -> None:
        ring = BoundedRing(2)
        for value in range(5):
            ring.append(value)
        self.assertEqual(ring.list(), [3, 4])
        self.assertEqual(len(ring), 2)
        self.assertEqual(ring.total_appended, 5)
        self.assertEqual(ring.evicted, 3)
        snapshot = ring.snapshot()
        self.assertEqual(snapshot["capacity"], 2)
        self.assertLessEqual(snapshot["current"], snapshot["capacity"])

    def test_lru_table_has_hard_capacity(self) -> None:
        table = BoundedLruTable(2)
        table.put("a", 1)
        table.put("b", 2)
        table.put("c", 3)
        self.assertNotIn("a", table)
        self.assertIn("b", table)
        self.assertIn("c", table)
        table.put("b", 22)
        table.put("d", 4)
        self.assertEqual(table.keys(), ["b", "d"])
        self.assertEqual(table.get("b"), 22)
        self.assertEqual(table.evicted, 2)

    def test_invalid_capacity_fails_fast(self) -> None:
        with self.assertRaises(ValueError):
            BoundedRing(0)
        with self.assertRaises(ValueError):
            BoundedLruTable(-1)


class MetricsTests(unittest.TestCase):
    def test_percentile_linear_interpolation(self) -> None:
        values = [1, 2, 3, 4]
        self.assertEqual(percentile(values, 0.0), 1.0)
        self.assertEqual(percentile(values, 1.0), 4.0)
        self.assertAlmostEqual(percentile(values, 0.5), 2.5)

    def test_latency_summary_empty(self) -> None:
        summary = latency_summary([])
        self.assertEqual(summary["count"], 0)
        self.assertIsNone(summary["p99Ms"])

    def test_throughput_and_ratio(self) -> None:
        self.assertEqual(throughput_iops(100, 1000), 100.0)
        self.assertIsNone(ratio(1.0, 0.0))
        self.assertEqual(ratio(0.8, 1.0), 0.8)

    def test_device_spec_rejects_bad_reservation(self) -> None:
        with self.assertRaises(ValueError):
            DeviceSpec("bad", queue_count=1, tags_per_queue=4, reserved_tags_per_queue=5)
