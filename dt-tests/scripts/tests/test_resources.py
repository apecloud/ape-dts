import csv
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from integration.reporting import resources, summary


class ResourceTests(unittest.TestCase):
    def test_time_weighted_percentiles(self):
        samples = [{"seconds": 5, "cpu": n} for n in range(1, 21)]
        self.assertEqual(resources.statistics(samples, "cpu"), {
            "average": 10.5, "p80": 16, "p95": 19, "peak": 20, "final": 20,
        })
        samples.append({"seconds": 0.2, "cpu": 99})
        self.assertEqual(resources.statistics(samples, "cpu"), {
            "average": 10.68, "p80": 17, "p95": 20, "peak": 99, "final": 99,
        })

    def test_monitor_samples_until_cleanup_and_discards_cpu_baseline(self):
        monitor = resources.ResourceMonitor()
        counters = [{"read_bytes": 300, "write_bytes": 10}, {"read_bytes": 50, "write_bytes": 30}]
        with patch.object(monitor.done, "wait", side_effect=[False, False, True]) as wait, \
             patch.object(resources, "counters", side_effect=counters), \
             patch.object(resources.psutil, "cpu_percent", side_effect=[0, 32, 60, 10]):
            monitor.start()
            report = monitor.finish()
        self.assertFalse(monitor.thread.is_alive())
        self.assertEqual([call.args for call in wait.call_args_list], [(5,)] * 3)
        self.assertEqual(report["samples"], 3)
        self.assertEqual([s["cpu_percent"] for s in monitor.samples], [32, 60, 10])
        self.assertEqual(report["io"], {"write_bytes": 20})
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            monitor.save(directory)
            self.assertEqual(json.loads((directory / "resources.json").read_text()), report)
            with (directory / "resources.csv").open() as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual([row["cpu_percent"] for row in rows], ["32", "60", "10"])

    def test_short_run_and_unavailable_io(self):
        monitor = resources.ResourceMonitor()
        with patch.object(resources.psutil, "disk_io_counters", side_effect=OSError), \
             patch.object(resources.psutil, "net_io_counters", return_value=None):
            monitor.start()
            report = monitor.finish()
        self.assertEqual(report["io"], {})
        self.assertEqual(report["samples"], 1)
        for usage in report["usage"].values():
            self.assertEqual(len(set(usage.values())), 1)

    def test_unavailable_monitor_clears_stale_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for suffix in ("csv", "json"):
                (directory / f"resources.{suffix}").write_text("old")
            monitor = resources.ResourceMonitor()
            with patch.object(resources.psutil, "virtual_memory", side_effect=OSError):
                monitor.start()
                self.assertIsNone(monitor.finish())
            monitor.save(directory)
            self.assertEqual(list(directory.iterdir()), [])

    def test_incomplete_artifact_is_nonfatal(self):
        with tempfile.TemporaryDirectory() as tmp, patch("sys.stdout", new_callable=io.StringIO) as out:
            (Path(tmp) / "resources.json").write_text("{")
            summary.saved_resources(Path(tmp))
            self.assertIn("unavailable", out.getvalue())
