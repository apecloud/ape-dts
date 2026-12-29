import io
import json
import os
import subprocess
from unittest.mock import patch

from integration import cli, paths
from tests.support import WorkspaceTestCase, run_cli


class RunnerTests(WorkspaceTestCase):
    def setUp(self):
        super().setUp()
        self.manage = self.mock("integration.execution.docker.manage")
        self.nextest = self.mock("integration.execution.nextest.run_nextest")
        suite = self.runners["redis_to_redis"].suites[0]
        options = self.configure({"demo": {"suites": [
            dict(suite, name="first", description="Redis 7.0 | CDC"),
            dict(suite, name="second"),
        ]}})
        self.args = ["demo", *options, "--run-dir", "local"]
        self.single = [*self.args, "--suite", "first"]
        self.directory = paths.RUNS / "local/demo"

    def result(self, name):
        return json.loads((self.directory / name / "results/summary.json").read_text())

    def test_keep_and_reuse_saved_tasks(self):
        run_cli("run", *self.single, "--keep-docker")
        path = self.directory / "first/docker-compose.yml"
        self.manage.assert_called_once_with("up", path, 120)
        directory, expression, _ = self.nextest.call_args.args
        self.assertEqual(directory, path.parent)
        self.assertIn("snapshot_7_0_tests", expression)
        ini = directory / "tasks/redis_to_redis/cdc/7_0/basic_test/task_config.ini"
        self.assertTrue(ini.is_file())
        ini.write_text("saved")
        run_cli("test", *self.single)
        self.assertEqual(ini.read_text(), "saved")
        self.assertEqual(self.nextest.call_count, 2)
        self.manage.assert_called_once()
        run_cli("logs", *self.single, "--log-tail", "10")
        self.manage.assert_called_with("logs", path, 120, 10)

    def test_no_services_and_empty_selection(self):
        selection = ["redis_to_redis_check_tls", "--suite", "no_services"]
        run_cli("run", *selection)
        run_cli("down", *selection)
        for selection in [("minio",), ("mysql_to_doris",), (*self.args, "--keep-docker")]:
            with self.assertRaises(ValueError):
                run_cli("run", *selection)
        self.manage.assert_not_called()
        self.nextest.assert_called_once()

    @patch.dict(os.environ, GITHUB_ACTIONS="true")
    def test_keep_going_finishes_cleanup_before_next_suite(self):
        order = []
        self.manage.side_effect = lambda action, path, *_: order.append((path.parent.name, action))

        def test(directory, *_):
            order.append((directory.name, "test"))
            if directory.name == "first":
                raise subprocess.CalledProcessError(1, "nextest")

        self.nextest.side_effect = test
        with patch("sys.stdout", new_callable=io.StringIO) as out, self.assertRaisesRegex(ValueError, "failed suites"):
            cli.main(["run", *self.args, "--keep-going"])
        self.assertEqual(order, [("first", action) for action in ("up", "test", "logs", "down")]
                         + [("second", action) for action in ("up", "test", "down")])
        first, second, table = out.getvalue().split("::endgroup::")
        self.assertIn("Tests: nextest exited with code 1", first)
        self.assertIn("::group::✅", second)
        self.assertIn("Suite summary · 1/2 passed", table)
        self.assertEqual(table.count("Machine resources"), 1)
        self.assertIn("Machine resources", run_cli("ci-summary", *self.args))

    def test_cleanup_failure_preserves_test_error_and_stops_runner(self):
        self.nextest.side_effect = subprocess.CalledProcessError(100, "nextest", output="FAIL cdc_basic_test")
        self.manage.side_effect = [None, None, ValueError("network busy")]
        with self.assertRaisesRegex(ValueError, "failed to stop services"):
            run_cli("run", *self.args, "--keep-going")
        self.nextest.assert_called_once()
        result = self.result("first")
        self.assertIn("Tests: FAIL cdc_basic_test", result["reason"])
        self.assertIn("Container cleanup: network busy", result["reason"])
        self.assertEqual(self.result("second")["reason"], "Cleanup failed")
        self.assertIn(result["reason"], run_cli("ci-summary", *self.args))

    def test_failed_start_replaces_stale_results_even_when_logs_fail(self):
        run_cli("run", *self.args)
        self.manage.side_effect = [ValueError("db exited"), OSError("logs unavailable"), None]
        with self.assertRaisesRegex(ValueError, "db exited"):
            run_cli("run", *self.args)
        self.manage.assert_called_with("down", self.directory / "first/docker-compose.yml", 120)
        report = run_cli("ci-summary", *self.args)
        self.assertIn("Redis 7.0 &#124; CDC", report)
        self.assertIn("Container startup: db exited", report)
        self.assertIn("second | ⏭ Skipped", report)

    def test_setup_failure_redacts_config_values(self):
        self.mock("integration.render.task_config.task_catalog").side_effect = ValueError("private input")
        with self.assertRaisesRegex(ValueError, "private"):
            run_cli("run", *self.args)
        for name in ("first", "second"):
            self.assertEqual(self.result(name)["reason"], "Suite setup: Could not prepare configuration")
        self.manage.assert_not_called()

    def test_missing_environment_is_not_created(self):
        with self.assertRaisesRegex(ValueError, "missing saved environment"):
            run_cli("test", *self.single)
        self.assertFalse(self.directory.exists())

    def test_interrupt_still_cleans_up(self):
        self.nextest.side_effect = KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            run_cli("run", *self.single)
        self.assertEqual(self.result("first")["reason"], "Tests: Interrupted")
        self.assertEqual([call.args[0] for call in self.manage.call_args_list], ["up", "logs", "down"])

    def test_multiple_runners_share_one_host_report(self):
        options = self.configure({name: {"suites": [{"cases": ["test(=one)"]}]} for name in ("one", "two")})
        args = ["one", "two", *options, "--run-dir", "local"]
        run_cli("run", *args)
        self.assertEqual(list(paths.RUNS.rglob("resources.json")), [paths.RUNS / "local/resources.json"])
        self.assertEqual(run_cli("ci-summary", *args).count("Machine resources"), 1)
