import io
import json
import os
import subprocess
import sys
from threading import Barrier, Event
from unittest.mock import patch

import yaml

from integration import cli, paths
from integration.config.catalog import load_runners
from integration.config.suites import Suite
from integration.execution.scheduler import host_ports
from tests.support import WorkspaceTestCase, run_cli


class SchedulerTests(WorkspaceTestCase):
    def setUp(self):
        super().setUp()
        self.args = ["run", "demo", "--config", str(self.config), "--run-dir", "test"]
        self.runner = paths.RUNS / "test/demo"
        self.first = dict(self.runners["redis_to_redis"].suites[0], name="first")
        self.second = dict(self.first, name="second")
        self.other = dict(self.first, name="other", overrides={
            "src": {"ports": {"client": 16380}}, "dst": {"ports": {"client": 16390}},
        })

    def configure_demo(self, **settings):
        items = [self.first, self.second, self.other]
        self.configure({"demo": dict(settings, suites=items)})

    def test_limits_are_opt_in(self):
        for settings, expected in [({}, 1), ({"concurrency": 4}, 1), ({"parallel": True}, 2),
                                   ({"parallel": True, "concurrency": 3}, 3)]:
            self.configure_demo(**settings)
            self.assertEqual(load_runners(self.config)["demo"].concurrency, expected)
        for settings in [{"parallel": 1}, {"parallel": "false"}, {"concurrency": True},
                         {"concurrency": 0}, {"concurrency": 2.5}]:
            self.configure_demo(**settings)
            with self.assertRaisesRegex(ValueError, "parallel|concurrency"):
                load_runners(self.config)

    def test_cluster_bus_ports_are_reserved(self):
        item = next(i for i in self.runners["redis_to_redis"].suites if i["topology"] == "redis_cluster_to_cluster")
        ports = host_ports(Suite("demo", "cluster", item), self.topologies)
        self.assertTrue({26361, 16361, 26373, 16373} <= ports)

    @patch.dict(os.environ, GITHUB_ACTIONS="true")
    @patch("integration.execution.nextest.run_nextest")
    @patch("integration.execution.docker.manage")
    def test_overlapping_ports_wait_and_logs_stay_separate(self, manage, nextest):
        self.configure_demo(parallel=True, concurrency=2)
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
        with patch("sys.stdout", new_callable=io.StringIO) as out, self.assertRaisesRegex(ValueError, "failed suites: other"):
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

    @patch("integration.execution.nextest.run_nextest")
    @patch("integration.execution.docker.manage")
    def test_cleanup_failure_stops_waiting_suite(self, manage, nextest):
        self.configure_demo(parallel=True)
        pair = Barrier(2, timeout=10)
        nextest.side_effect = lambda *_: pair.wait()

        def docker(action, path, *_):
            if action == "down" and path.parent.name == "first":
                raise ValueError("cleanup failed")

        manage.side_effect = docker
        with self.assertRaisesRegex(ValueError, "failed to stop"):
            run_cli(*self.args, "--keep-going")
        self.assertEqual(nextest.call_count, 2)
        self.assertEqual({c.args[1].parent.name for c in manage.call_args_list if c.args[0] == "down"},
                         {"first", "other"})
        skipped = json.loads((self.runner / "second/results/summary.json").read_text())
        self.assertEqual(skipped["reason"], "Cleanup failed")
