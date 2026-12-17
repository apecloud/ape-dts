import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from integration import cli, paths, runner
from integration.config import load_mapping
from tests.support import run_cli


class RunnerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.enter_patch("integration.paths.RUNS", self.root / "runs")
        self.manage = self.enter_patch("integration.docker.manage")
        self.nextest = self.enter_patch("integration.runner.run_nextest")
        self.batch = "redis_to_redis"
        self.suite = "redis_7_0_to_redis_7_0"
        self.args = [self.batch, "--suite", self.suite, "--run-dir", "example"]
        self.directory = paths.RUNS / "example" / self.batch / self.suite

    def enter_patch(self, *args):
        patcher = patch(*args)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_discovery(self):
        batches = json.loads(run_cli("list-batches", "--json"))
        self.assertEqual(batches, json.loads(run_cli("--list-batches-json")))
        self.assertIn("nextest filter:", run_cli("--list-batches", "--batch", self.batch))
        self.assertIn("no_services", batches)
        self.assertNotIn("netshoot", batches)
        self.assertNotIn("mysql_to_doris", batches)
        self.assertNotIn("redis_to_redis_redisearch", batches)
        suites = json.loads(run_cli("--list-suites-json", "--batch", self.batch))
        self.assertIn(self.suite, suites)
        mysql = json.loads(run_cli("list-suites", "mysql_to_mysql", "--json"))
        self.assertNotIn("mysql_5_7_to_mysql_5_7_with_meta", mysql)
        self.assertNotIn("mysql_8_0_to_mysql_8_0_with_meta", mysql)
        self.assertNotIn("mysql_8_0_to_mysql_8_0_star", mysql)
        self.assertIn("mysql_8_0_to_mysql_8_0_mesh", mysql)
        self.assertFalse(paths.RUNS.exists())
        self.nextest.assert_not_called()
        self.manage.assert_not_called()

    def test_shell_action_aliases(self):
        args = cli.parse_args(["--batch", *self.args, "--up", "--wait", "--test"])
        self.assertEqual((args.action, args.batch_names, args.suite), ("run", [self.batch], self.suite))

    def test_run_and_reuse(self):
        run_cli("run", *self.args, "--keep-docker")
        path = self.directory / "docker-compose.yml"
        self.manage.assert_called_once_with("up", path, 120)
        directory, expression, _ = self.nextest.call_args.args
        self.assertEqual(directory, self.directory)
        self.assertIn("snapshot_7_0_tests", expression)
        self.assertIn("!test(/_cycle_", expression)
        ini = directory / "tasks/redis_to_redis/cdc/7_0/basic_test/task_config.ini"
        self.assertTrue(ini.is_file())
        ini.write_text("saved")
        run_cli("--batch", *self.args, "--test", "--keep-docker")
        self.assertEqual(ini.read_text(), "saved")
        self.assertEqual(self.nextest.call_count, 2)
        self.assertEqual(self.manage.call_count, 1)
        run_cli("wait", *self.args)
        self.manage.assert_called_with("wait", path, 120)
        run_cli("logs", *self.args, "--log-tail", "10")
        self.manage.assert_called_with("logs", path, 120, 10)
        run_cli("down", *self.args)
        self.manage.assert_called_with("down", path, 120)

    def test_no_services_and_empty_selection(self):
        run_cli("run", "no_services")
        run_cli("down", "no_services", "--suite", "no_services")
        self.manage.assert_not_called()
        self.nextest.assert_called_once()
        for selection in [("minio",), ("mysql_to_doris",), (self.batch, "--keep-docker")]:
            with self.assertRaises(ValueError):
                run_cli("run", *selection)
        self.nextest.assert_called_once()

    def test_sequential_cleanup_and_keep_going(self):
        config = self.root / "suites.yaml"
        item = next(i for i in load_mapping(paths.SCRIPTS / "test_suites.yaml")[self.batch]
                    if i["name"] == self.suite)
        config.write_text(yaml.safe_dump({"example": [item, dict(item, name="second")]}))
        order = []
        self.manage.side_effect = lambda action, path, *_: order.append((path.parent.name, action))

        def fake_test(directory, *_):
            order.append((directory.name, "test"))
            if directory.name == self.suite:
                raise subprocess.CalledProcessError(1, "nextest")

        self.nextest.side_effect = fake_test
        with patch("sys.stderr", new_callable=io.StringIO), self.assertRaisesRegex(ValueError, "failed suites"):
            run_cli("run", "example", "--config", str(config), "--run-dir", "local", "--keep-going")
        self.assertEqual(order, [(self.suite, action) for action in ("up", "test", "logs", "down")]
                         + [("second", action) for action in ("up", "test", "down")])
        for name, expected in [(self.suite, "failed"), ("second", "passed")]:
            summary = paths.RUNS / "local/example" / name / "results/summary.json"
            self.assertEqual(json.loads(summary.read_text())["status"], expected)

    def test_failed_cleanup_stops_even_with_keep_going(self):
        self.manage.side_effect = [None, subprocess.CalledProcessError(1, "docker compose down")]
        with self.assertRaisesRegex(ValueError, "failed to stop services"):
            run_cli("run", self.batch, "--run-dir", "cleanup", "--keep-going")
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "down"])
        self.nextest.assert_called_once()
        result, = paths.RUNS.glob("cleanup/*/*/results/summary.json")
        self.assertEqual(json.loads(result.read_text())["stage"], "down")

    def test_legacy_selection(self):
        old = run_cli("filter", "--suite", self.batch, "--item", self.suite)
        self.assertEqual(old, run_cli("filter", self.batch, "--suite", self.suite))
        self.assertEqual(run_cli("list-items", self.batch), run_cli("list-suites", self.batch))

    def test_start_failure_and_interrupt(self):
        self.manage.side_effect = [ValueError("start failed"), OSError("logs unavailable"), None]
        with patch("sys.stderr", new_callable=io.StringIO), self.assertRaisesRegex(ValueError, "start failed"):
            run_cli("run", *self.args)
        self.nextest.assert_not_called()
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "logs", "down"])
        self.manage.reset_mock(side_effect=True)
        self.nextest.side_effect = KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            run_cli("run", *self.args)
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "logs", "down"])


class NextestTests(unittest.TestCase):
    @patch("integration.runner.subprocess.Popen")
    def test_command_environment_and_output(self, popen):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "logs").mkdir()
            process = popen.return_value.__enter__.return_value
            process.stdout = ["test output\n"]
            process.wait.return_value = 0
            args = cli.parse_args(["run", "example", "--no-fail-fast", "--show-test-output"])
            with patch("sys.stdout", new_callable=io.StringIO):
                runner.run_nextest(path, "test(=one)", args)
            command = popen.call_args.args[0]
            self.assertEqual(command[command.index("-E") + 1], "test(=one)")
            self.assertEqual(command[command.index("--test-threads") + 1], "1")
            self.assertIn("--no-fail-fast", command)
            self.assertIn("immediate-final", command)
            self.assertEqual(popen.call_args.kwargs["env"][runner.RUN_DIR], str(path))
            self.assertEqual((path / "logs/nextest.log").read_text(), "test output\n")
