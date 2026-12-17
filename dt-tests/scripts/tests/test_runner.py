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
    def test_ci_groups_suite_and_keeps_summary_and_json_outside(self):
        output = run_cli("run", *self.args)
        self.assertIn(f"🧪 runs/example/{self.runner}/{self.suite}", output)
        self.assertIn("\x1b[", output)
        self.assertNotIn("Wrote ", output)
        self.assertRegex(output, r"::group::✅ Redis 7\.0 standalone .* \(\d+\.\ds\)")
        self.assertLess(output.index("::endgroup::"), output.index("Suite summary"))
        self.assertLess(output.index("Suite summary"), output.index("Machine resources"))
        report = run_cli("ci-summary", *self.args)
        self.assertIn("| Resource | Capacity | Average | P80 | P95 | Peak | Final |", report)
        self.assertLess(report.index(self.suite), report.index("Machine resources"))
        self.assertLess(report.index("Machine resources"), report.index("</details>"))
        self.assertTrue((self.directory.parent / "resources.csv").is_file())
        log = (self.directory / "logs/suite.log").read_text()
        self.assertIn(self.suite, log)
        self.assertNotIn("::group::", log)
        self.assertNotIn("Machine resources", log)
        self.assertNotIn("\x1b", log)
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

    @patch.dict(os.environ, {"GITHUB_ACTIONS": "true"})
    def test_sequential_cleanup_and_keep_going(self):
        config = self.root / "suites.yaml"
        item = next(i for i in load_runners(paths.SCRIPTS / "test_suites.yaml").suites[self.runner]
                    if i["name"] == self.suite)
        config.write_text(yaml.safe_dump({"example": {"suites": [item, dict(item, name="second")]}}))
        order = []
        self.manage.side_effect = lambda action, path, *_: order.append((path.parent.name, action))

        def fake_test(directory, *_):
            order.append((directory.name, "test"))
            print(f"running case in {directory.name}")
            if directory.name == self.suite:
                raise subprocess.CalledProcessError(1, "nextest")

        self.nextest.side_effect = fake_test
        with patch("sys.stdout", new_callable=io.StringIO) as out, self.assertRaisesRegex(ValueError, "failed suites"):
            cli.main(["run", "example", "--config", str(config), "--run-dir", "local", "--keep-going"])
        first, second, table = out.getvalue().split("::endgroup::")
        self.assertIn("::group::❌", first)
        self.assertIn("Tests: nextest exited with code 1", first)
        self.assertIn(f"running case in {self.suite}", first)
        self.assertNotIn("running case in second", first)
        self.assertIn("::group::✅", second)
        self.assertIn("running case in second", second)
        self.assertIn("Suite summary · 1/2 passed", table)
        self.assertEqual(table.count("Machine resources"), 1)
        self.assertTrue((paths.RUNS / "local/example/resources.json").is_file())
        self.assertEqual(order, [(self.suite, action) for action in ("up", "test", "logs", "down")]
                         + [("second", action) for action in ("up", "test", "down")])
        for name, expected in [(self.suite, "failed"), ("second", "passed")]:
            summary = paths.RUNS / "local/example" / name / "results/summary.json"
            self.assertEqual(json.loads(summary.read_text())["status"], expected)

    def test_failed_cleanup_stops_even_with_keep_going(self):
        config = self.root / "serial.yaml"
        items = load_runners(paths.SCRIPTS / "test_suites.yaml").suites[self.runner]
        config.write_text(yaml.safe_dump({self.runner: {"suites": items}}))
        self.manage.side_effect = [None, subprocess.CalledProcessError(1, "docker compose down")]
        with self.assertRaisesRegex(ValueError, "failed to stop services"):
            run_cli("run", self.runner, "--config", str(config), "--run-dir", "cleanup", "--keep-going")
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "down"])
        self.nextest.assert_called_once()
        directory = paths.RUNS / "cleanup" / self.runner
        result = json.loads((directory / self.suite / "results/summary.json").read_text())
        self.assertEqual(result["stage"], "down")
        self.assertIn("Container cleanup", result["reason"])
        skipped = json.loads((directory / (self.suite + "_two_way") / "results/summary.json").read_text())
        self.assertEqual(skipped["status"], "skipped")
        self.assertEqual(skipped["reason"], "Cleanup failed")

    def test_multiple_runners_share_one_host_report(self):
        config = self.root / "suites.yaml"
        config.write_text(yaml.safe_dump({
            name: {"suites": [{"name": name, "cases": ["test(=one)"]}]} for name in ("one", "two")
        }))
        args = ["one", "two", "--config", str(config), "--run-dir", "local"]
        self.assertEqual(run_cli("run", *args).count("Machine resources"), 1)
        directory = paths.RUNS / "local"
        self.assertEqual(list(directory.rglob("resources.json")), [directory / "resources.json"])
        self.assertEqual(run_cli("ci-summary", *args).count("Machine resources"), 1)

    @patch("integration.resources.psutil.virtual_memory", side_effect=OSError)
    def test_monitor_failure_preserves_results(self, _):
        with patch("sys.stderr", new_callable=io.StringIO) as err:
            self.assertIn("1/1 passed", run_cli("run", *self.args))
            self.assertIn("Machine resource statistics unavailable", err.getvalue())
            self.nextest.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                run_cli("run", *self.args)
        result = json.loads((self.directory / "results/summary.json").read_text())
        self.assertEqual(result["reason"], "Tests: Interrupted")

    def test_cleanup_error_preserves_startup_failure(self):
        self.manage.side_effect = [ValueError("db exited"), None, ValueError("network busy")]
        with patch("sys.stderr", new_callable=io.StringIO), self.assertRaises(ValueError) as error:
            run_cli("run", *self.args, "--keep-going")
        self.assertIn("db exited", str(error.exception))
        self.assertIn("failed to stop services: network busy", str(error.exception))
        self.nextest.assert_not_called()

    def test_failure_summary_and_skipped_suites_replace_previous_results(self):
        config = self.root / "summary.yaml"
        suite = load_runners(paths.SCRIPTS / "test_suites.yaml").suites[self.runner][0]
        config.write_text(yaml.safe_dump({"example": {"suites": [
            dict(suite, name="first", description="Redis 7.0 | CDC"),
            dict(suite, name="second"),
        ]}}))
        args = ["example", "--config", str(config), "--run-dir", "demo"]
        self.assertIn("2/2 passed", run_cli("run", *args))
        self.manage.side_effect = [ValueError("timed out waiting for redis-src"), None, None]
        with patch("sys.stdout", new_callable=io.StringIO) as out, patch("sys.stderr", new_callable=io.StringIO):
            with self.assertRaisesRegex(ValueError, "timed out"):
                cli.main(["run", *args])
        table = out.getvalue().split("Suite summary")[-1]
        self.assertIn("0/2 passed", table)
        self.assertIn("Redis 7.0 | CDC", table)
        self.assertIn("Container startup: timed out waiting for redis-src", table)
        self.assertIn("Skipped", table)
        report = run_cli("ci-summary", *args)
        self.assertIn("Redis 7.0 &#124; CDC", report)
        self.assertIn("Container startup: timed out waiting for redis-src", report)
        self.assertIn("second | ⏭ Skipped", report)

    def test_summary_when_tests_and_cleanup_both_fail(self):
        self.nextest.side_effect = subprocess.CalledProcessError(100, "nextest", output="FAIL cdc_basic_test")
        self.manage.side_effect = [None, None, ValueError("network busy")]
        with patch("sys.stdout", new_callable=io.StringIO) as out, patch("sys.stderr", new_callable=io.StringIO):
            with self.assertRaisesRegex(ValueError, "failed to stop services"):
                cli.main(["run", *self.args])
        result = json.loads((self.directory / "results/summary.json").read_text())
        self.assertIn("Redis 7.0", result["description"])
        self.assertIn("Tests: FAIL cdc_basic_test", result["reason"])
        self.assertIn("Container cleanup: network busy", result["reason"])
        self.assertIn(result["reason"], out.getvalue())
        self.assertIn(result["reason"], run_cli("ci-summary", *self.args))

    def test_shared_setup_failure_is_reported_without_config_values(self):
        with patch("integration.task_config.task_catalog", side_effect=ValueError("private input")):
            with patch("sys.stdout", new_callable=io.StringIO) as out, self.assertRaisesRegex(ValueError, "private"):
                cli.main(["run", *self.args])
        self.assertIn("Suite setup: Could not prepare configuration", out.getvalue())
        result = (self.directory / "results/summary.json").read_text()
        self.assertNotIn("private input", result)
        self.assertEqual(json.loads(result)["status"], "failed")
        self.manage.assert_not_called()
        self.nextest.assert_not_called()

    def test_summary_when_environment_is_missing(self):
        with patch("sys.stdout", new_callable=io.StringIO) as out:
            with self.assertRaisesRegex(ValueError, "missing saved environment"):
                cli.main(["test", *self.args])
        self.assertIn("Suite setup: Saved environment not found", out.getvalue())
        self.assertFalse(self.directory.exists())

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
        with patch("sys.stdout", new_callable=io.StringIO) as out, patch("sys.stderr", new_callable=io.StringIO):
            with self.assertRaises(KeyboardInterrupt):
                cli.main(["run", *self.args])
        self.assertIn("Tests: Interrupted", out.getvalue())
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
            with patch("sys.stdout", new_callable=io.StringIO) as out, self.assertRaises(subprocess.CalledProcessError) as error:
                runner.run_nextest(path, "test(one)", cli.parse_args(["run", "example"]))
            self.assertEqual(error.exception.output, "FAIL second")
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
