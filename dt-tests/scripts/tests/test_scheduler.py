import io
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from threading import Barrier, Event
from unittest.mock import patch

import yaml

from integration import cli, paths
from integration.config import load_runners
from integration.scheduler import host_ports
from integration.suites import Suite
from tests.support import CatalogTestCase, run_cli


class SchedulerTests(CatalogTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = self.root / "suites.yaml"
        self.args = ["run", "demo", "--config", str(self.config), "--run-dir", "test"]
        self.runner = self.root / "test/demo"
        self.first = dict(self.suite_lists["redis_to_redis"][0], name="first")
        self.second = dict(self.first, name="second")
        self.other = dict(self.first, name="other", overrides={
            "src": {"ports": {"client": 16380}}, "dst": {"ports": {"client": 16390}},
        })

    def configure(self, **settings):
        items = [self.first, self.second, self.other]
        self.config.write_text(yaml.safe_dump({"demo": dict(settings, suites=items)}))

    def test_limits_are_opt_in(self):
        for settings, expected in [({}, 1), ({"concurrency": 4}, 1), ({"parallel": True}, 2),
                                   ({"parallel": True, "concurrency": 3}, 3)]:
            self.configure(**settings)
            self.assertEqual(load_runners(self.config).concurrency["demo"], expected)
        for settings in [{"parallel": 1}, {"parallel": "false"}, {"concurrency": True},
                         {"concurrency": 0}, {"concurrency": 2.5}]:
            self.configure(**settings)
            with self.assertRaisesRegex(ValueError, "parallel|concurrency"):
                load_runners(self.config)

    def test_cluster_bus_ports_are_reserved(self):
        item = next(i for i in self.suite_lists["redis_to_redis"] if i["topology"] == "redis_cluster_to_cluster")
        ports = host_ports(Suite("demo", "cluster", item), self.topologies)
        self.assertTrue({26361, 16361, 26373, 16373} <= ports)

    @patch.dict(os.environ, GITHUB_ACTIONS="true")
    @patch("integration.runner.run_nextest")
    @patch("integration.docker.manage")
    def test_overlapping_ports_wait_and_logs_stay_separate(self, manage, nextest):
        self.configure(parallel=True, concurrency=2)
        pair = Barrier(2, timeout=10)
        cleaned = Event()

        def docker(action, path, *_):
            name = path.parent.name
            if (action, name) == ("down", "first"):
                cleaned.set()
            if (action, name) == ("up", "second"):
                self.assertTrue(cleaned.is_set())

        def test(directory, *_):
            print("out-" + directory.name)
            if directory.name != "second":
                pair.wait()
            print("err-" + directory.name, file=sys.stderr)
            if directory.name == "other":
                raise subprocess.CalledProcessError(1, "nextest")

        manage.side_effect = docker
        nextest.side_effect = test
        with patch.object(paths, "RUNS", self.root), patch("sys.stdout", new_callable=io.StringIO) as out:
            with self.assertRaisesRegex(ValueError, "failed suites: other"):
                cli.main([*self.args, "--keep-going"])
        self.assertEqual(nextest.call_count, 3)
        groups = out.getvalue().split("::endgroup::")
        self.assertEqual(len(groups), 4)
        self.assertIn("Suite summary · 2/3 passed", groups[-1])
        self.assertLess(groups[-1].index("second"), groups[-1].index("other"))
        for name in ("first", "second", "other"):
            log = (self.runner / name / "logs/suite.log").read_text()
            self.assertEqual(log.count("out-"), 1)
            self.assertIn("err-" + name, log)
            group, = [g for g in groups[:-1] if "out-" + name in g]
            self.assertEqual(group.count("::group::"), 1)
            self.assertIn("err-" + name, group)
            doc = yaml.safe_load((self.runner / name / "docker-compose.yml").read_text())
            self.assertNotIn("container_name", doc["services"]["redis-src"])

    @patch("integration.runner.run_nextest")
    @patch("integration.docker.manage")
    def test_cleanup_failure_stops_waiting_suite(self, manage, nextest):
        self.configure(parallel=True)
        pair = Barrier(2, timeout=10)
        nextest.side_effect = lambda *_: pair.wait()

        def docker(action, path, *_):
            if action == "down" and path.parent.name == "first":
                raise ValueError("cleanup failed")

        manage.side_effect = docker
        with patch.object(paths, "RUNS", self.root), self.assertRaisesRegex(ValueError, "failed to stop"):
            run_cli(*self.args, "--keep-going")
        self.assertEqual(nextest.call_count, 2)
        self.assertEqual({c.args[1].parent.name for c in manage.call_args_list if c.args[0] == "down"},
                         {"first", "other"})
        skipped = json.loads((self.runner / "second/results/summary.json").read_text())
        self.assertEqual(skipped["reason"], "Cleanup failed")
