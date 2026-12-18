"""Sample host resources once per invocation, across all suites and cleanup."""

import csv
import json
import tempfile
import time
from pathlib import Path
from threading import Event, Thread

import psutil

from integration import paths
from integration.reporting import console

INTERVAL = 5
METRICS = ("cpu_percent", "memory_percent", "swap_percent", "disk_percent")


def statistics(samples, metric):
    """Weight by interval length so a short final interval has proportional influence."""
    values = sorted((sample[metric], sample["seconds"]) for sample in samples)
    duration = sum(seconds for _, seconds in values)

    def percentile(fraction):
        elapsed = 0
        for value, seconds in values:
            elapsed += seconds
            if elapsed >= duration * fraction:
                return value

    return {
        "average": round(sum(value * seconds for value, seconds in values) / duration, 2),
        "p80": percentile(0.80),
        "p95": percentile(0.95),
        "peak": values[-1][0],
        "final": samples[-1][metric],
    }


def counters():
    # Some hosts expose filesystem usage but no device counters.
    totals = {}
    for read, fields in (
        (psutil.disk_io_counters, ("read_bytes", "write_bytes")),
        (psutil.net_io_counters, ("bytes_recv", "bytes_sent")),
    ):
        try:
            values = read()
            if values:
                totals.update({key: getattr(values, key) for key in fields})
        except (OSError, psutil.Error, NotImplementedError):
            continue
    return totals


class ResourceMonitor:
    def __init__(self):
        self.done = Event()
        self.thread = Thread(target=self._collect, daemon=True)
        self.samples = []
        self.report = None

    def start(self):
        try:
            self.thread.start()
        except RuntimeError:
            # Test execution can still proceed if the host cannot start a sampler.
            self.thread = None

    def _collect(self):
        try:
            self.report = self._measure()
        except (OSError, psutil.Error, RuntimeError, ArithmeticError, ValueError):
            # Monitoring is best-effort. Report unavailability outside the suite log.
            self.report = None

    def _measure(self):
        before = counters()
        initial_disk = psutil.disk_usage(paths.DT_TESTS)
        # cpu_percent measures from the last call in this thread. Discard the baseline.
        psutil.cpu_percent()
        start = previous = time.monotonic()
        while True:
            stopped = self.done.wait(INTERVAL)
            now = time.monotonic()
            memory = psutil.virtual_memory()
            swap = psutil.swap_memory()
            disk = psutil.disk_usage(paths.DT_TESTS)
            self.samples.append({
                "elapsed_seconds": now - start,
                "seconds": now - previous,
                "cpu_percent": psutil.cpu_percent(),
                "memory_percent": memory.percent,
                "swap_percent": swap.percent,
                "disk_percent": disk.percent,
                "memory_available_bytes": memory.available,
                "disk_free_bytes": disk.free,
            })
            previous = now
            if stopped:
                break

        after = counters()
        return {
            "interval_seconds": INTERVAL,
            "duration_seconds": now - start,
            "samples": len(self.samples),
            "cpus": psutil.cpu_count(),
            "memory_bytes": memory.total,
            "swap_bytes": swap.total,
            "disk_bytes": disk.total,
            "min_memory_available_bytes": min(s["memory_available_bytes"] for s in self.samples),
            "min_disk_free_bytes": min(s["disk_free_bytes"] for s in self.samples),
            "disk_growth_bytes": disk.used - initial_disk.used,
            "io": {key: after[key] - value for key, value in before.items()
                   if key in after and after[key] >= value},
            "usage": {key: statistics(self.samples, key) for key in METRICS},
        }

    def finish(self):
        self.done.set()
        if self.thread:
            self.thread.join()
        return self.report

    def save(self, directory):
        try:
            summary = directory / "resources.json"
            raw = directory / "resources.csv"
            if self.report is None:
                summary.unlink(missing_ok=True)
                raw.unlink(missing_ok=True)
                return
            with tempfile.TemporaryDirectory(dir=directory) as tmp:
                with (Path(tmp) / raw.name).open("w", encoding="utf-8", newline="") as stream:
                    writer = csv.DictWriter(stream, fieldnames=self.samples[0].keys())
                    writer.writeheader()
                    writer.writerows(self.samples)
                (Path(tmp) / summary.name).write_text(json.dumps(self.report, indent=2) + "\n", encoding="utf-8")
                (Path(tmp) / raw.name).replace(raw)
                (Path(tmp) / summary.name).replace(summary)
        except OSError:
            console.status("⚠️  Could not save machine resource statistics", console.YELLOW)
