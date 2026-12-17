import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from integration import cli, console, paths, runner
from integration.config import load_runners
from tests.support import run_cli


class RunnerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.enter_patch("integration.paths.RUNS", self.root / "runs")
        self.manage = self.enter_patch("integration.docker.manage")
        self.nextest = self.enter_patch("integration.runner.run_nextest")
        self.runner = "redis_to_redis"
        self.suite = "redis_7_0_to_redis_7_0"
        self.args = [self.runner, "--suite", self.suite, "--run-dir", "example"]
        self.directory = paths.RUNS / "example" / self.runner / self.suite

    def enter_patch(self, *args):
        patcher = patch(*args)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_discovery(self):
        runners = json.loads(run_cli("list-runners", "--json"))
        self.assertEqual(runners, json.loads(run_cli("--list-runners-json")))
        self.assertIn("nextest filter:", run_cli("--list-runners", "--runner", self.runner))
        self.assertIn("no_services", json.loads(run_cli("list-suites", "redis_to_redis_check_tls", "--json")))
        self.assertNotIn("netshoot", runners)
        self.assertNotIn("mysql_to_doris", runners)
        self.assertNotIn("redis_to_redis_redisearch", runners)
        suites = json.loads(run_cli("--list-suites-json", "--runner", self.runner))
        self.assertIn(self.suite, suites)
        mysql = json.loads(run_cli("list-suites", "mysql_to_mysql", "--json"))
        self.assertNotIn("mysql_5_7_to_mysql_5_7_with_meta", mysql)
        self.assertNotIn("mysql_8_0_to_mysql_8_0_with_meta", mysql)
        self.assertNotIn("mysql_8_0_to_mysql_8_0_star", mysql)
        variants = json.loads(run_cli("list-suites", "mysql_to_mysql_variants", "--json"))
        self.assertNotIn("mysql_8_0_to_mysql_8_0_star", variants)
        self.assertIn("mysql_8_0_to_mysql_8_0_mesh", variants)
        self.assertFalse(paths.RUNS.exists())
        self.nextest.assert_not_called()
        self.manage.assert_not_called()

    @patch.dict(os.environ, {"GITHUB_ACTIONS": "true", "NO_COLOR": "", "CARGO_TERM_COLOR": "auto"})
    def test_ci_keeps_suite_visible_and_json_clean(self):
        output = run_cli("run", *self.args)
        self.assertIn(f"🧪 runs/example/{self.runner}/{self.suite}", output)
        self.assertIn("\x1b[", output)
        self.assertNotIn("Wrote ", output)
        self.assertNotIn("::group::", output)
        self.assertIn("include", json.loads(run_cli("ci-matrix", self.runner)))

    def test_descriptions_in_text_output_only(self):
        config = self.root / "suites.yaml"
        title = "Redis 7.0 & 8.0"
        detail = "Redis 7.0 日志读取"
        config.write_text(yaml.safe_dump({"example": {
            "description": title,
            "suites": [
                {"name": "first", "description": detail, "cases": ["test(=one)"]},
                {"name": "second", "cases": ["test(=two)"]},
            ],
        }}))
        args = ["example", "--config", str(config)]
        for command in ("list", "list-suites", "list-runners", "run"):
            with self.subTest(command=command):
                output = run_cli(command, *args)
                self.assertEqual(output.count(title), 1)
                self.assertIn(detail, output)
                self.assertIn("second", output)
        self.assertIn(title, run_cli("list", "--config", str(config)))
        report = run_cli("ci-summary", *args, "--run-dir", "demo")
        self.assertIn("Redis 7.0 &amp; 8.0", report)
        self.assertIn(detail, report)
        self.assertEqual(json.loads(run_cli("list-suites", *args, "--json")), ["first", "second"])
        self.assertEqual(json.loads(run_cli("list-runners", *args, "--json")), ["example"])
        self.assertNotIn("Redis", run_cli("ci-matrix", *args))
        self.assertEqual(run_cli("filter", *args).strip(), "(test(=one)) | (test(=two))")

    def test_invalid_descriptions(self):
        config = self.root / "invalid.yaml"
        for level in ("runner", "suite"):
            for value in (None, True, "  ", "two\nlines"):
                with self.subTest(level=level, value=value):
                    item = {"name": "first", "cases": ["test(=one)"]}
                    spec = {"suites": [item]}
                    target = spec if level == "runner" else item
                    target["description"] = value
                    config.write_text(yaml.safe_dump({"example": spec}))
                    with self.assertRaisesRegex(ValueError, "description"):
                        run_cli("validate", "--config", str(config))

    def test_shell_action_aliases(self):
        args = cli.parse_args(["--runner", *self.args, "--up", "--wait", "--test"])
        self.assertEqual((args.action, args.runner_names, args.suite), ("run", [self.runner], self.suite))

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
        run_cli("--runner", *self.args, "--test", "--keep-docker")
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
        selection = ["redis_to_redis_check_tls", "--suite", "no_services"]
        run_cli("run", *selection)
        run_cli("down", *selection)
        self.manage.assert_not_called()
        self.nextest.assert_called_once()
        for selection in [("minio",), ("mysql_to_doris",), (self.runner, "--keep-docker")]:
            with self.assertRaises(ValueError):
                run_cli("run", *selection)
        self.nextest.assert_called_once()

    def test_sequential_cleanup_and_keep_going(self):
        config = self.root / "suites.yaml"
        item = next(i for i in load_runners(paths.SCRIPTS / "test_suites.yaml").suites[self.runner]
                    if i["name"] == self.suite)
        config.write_text(yaml.safe_dump({"example": {"suites": [item, dict(item, name="second")]}}))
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
            run_cli("run", self.runner, "--run-dir", "cleanup", "--keep-going")
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "down"])
        self.nextest.assert_called_once()
        result, = paths.RUNS.glob("cleanup/*/*/results/summary.json")
        self.assertEqual(json.loads(result.read_text())["stage"], "down")

    def test_cleanup_error_preserves_startup_failure(self):
        self.manage.side_effect = [ValueError("db exited"), None, ValueError("network busy")]
        with patch("sys.stderr", new_callable=io.StringIO), self.assertRaises(ValueError) as error:
            run_cli("run", *self.args, "--keep-going")
        self.assertIn("db exited", str(error.exception))
        self.assertIn("failed to stop services: network busy", str(error.exception))
        self.nextest.assert_not_called()

    def test_legacy_selection(self):
        self.assertEqual(run_cli("list-batches", "--json"), run_cli("list-runners", "--json"))
        old = run_cli("filter", "--suite", self.runner, "--item", self.suite)
        self.assertEqual(old, run_cli("filter", self.runner, "--suite", self.suite, "--runner", "nextest"))
        self.assertEqual(old, run_cli("filter", self.runner, "--suite", self.suite))
        self.assertEqual(run_cli("list-items", self.runner), run_cli("list-suites", self.runner))

    def test_start_failure_and_interrupt(self):
        self.manage.side_effect = [ValueError("start failed"), OSError("logs unavailable"), None]
        with patch("sys.stderr", new_callable=io.StringIO), self.assertRaisesRegex(ValueError, "start failed"):
            run_cli("run", *self.args)
        self.nextest.assert_not_called()
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "logs", "down"])
        self.manage.reset_mock(side_effect=True)
        self.nextest.side_effect = KeyboardInterrupt
        with patch("sys.stderr", new_callable=io.StringIO), self.assertRaises(KeyboardInterrupt):
            run_cli("run", *self.args)
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "logs", "down"])


class NextestTests(unittest.TestCase):
    def test_color_selection(self):
        for env, expected in [
            ({}, False),
            ({"CARGO_TERM_COLOR": "always"}, True),
            ({"NO_COLOR": "1", "CARGO_TERM_COLOR": "always"}, False),
            ({"GITHUB_ACTIONS": "true", "CARGO_TERM_COLOR": "never"}, False),
        ]:
            with self.subTest(env=env), patch.dict(os.environ, env, clear=True):
                self.assertEqual(console.use_color(io.StringIO()), expected)

    @patch.dict(os.environ, {"NO_COLOR": "", "CARGO_TERM_COLOR": "always"})
    @patch("integration.runner.subprocess.Popen")
    def test_failure_keeps_test_details_and_plain_text_log(self, popen):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "logs").mkdir()
            process = popen.return_value.__enter__.return_value
            process.stdout = ["\x1b[32;1m        PASS\x1b[0m [1s] first\n",
                              "        FAIL [2s] second\n", "  assertion failed\n"]
            process.wait.return_value = process.returncode = 1
            with patch("sys.stdout", new_callable=io.StringIO) as out, self.assertRaises(subprocess.CalledProcessError):
                runner.run_nextest(path, "test(one)", cli.parse_args(["run", "example"]))
            popen.assert_called_once()
            command = popen.call_args.args[0]
            self.assertEqual(command[command.index("--color") + 1], "always")
            self.assertIn("✅ \x1b[32;1mPASS", out.getvalue())
            self.assertIn("❌ FAIL [2s] second\n  assertion failed", out.getvalue())
            self.assertEqual((path / "logs/nextest.log").read_text(),
                             "        PASS [1s] first\n        FAIL [2s] second\n  assertion failed\n")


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
