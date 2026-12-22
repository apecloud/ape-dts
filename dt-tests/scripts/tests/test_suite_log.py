import io
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from integration import paths
from integration.config.suites import Suite
from integration.reporting import console, suite_log
from integration.reporting.summary import Result


class SuiteLogTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = patch.object(paths, "RUNS", Path(tmp.name))
        root.start()
        self.addCleanup(root.stop)
        self.directory = paths.RUNS / "example" / "runner" / "suite"
        self.log = self.directory / "logs/suite.log"
        self.entry = Suite("runner", "suite", {"description": "Redis 7.0"})
        self.result = Result(stage="test")

    @patch.dict(os.environ, {"GITHUB_ACTIONS": "false", "CARGO_TERM_COLOR": "always", "NO_COLOR": ""})
    def test_local_streams_and_log_are_live(self):
        with patch("sys.stdout", new_callable=io.StringIO) as out, patch("sys.stderr", new_callable=io.StringIO) as err:
            with suite_log.record(self.directory, self.entry, self.result):
                console.status("ready", console.GREEN)
                console.status("retry", console.YELLOW)
                self.assertIn("\x1b[", out.getvalue())
                self.assertIn("retry", err.getvalue())
                self.assertIn("ready\nretry\n", self.log.read_text())
                self.result.status = "passed"
            self.assertNotIn("::group::", out.getvalue())
            self.assertNotIn("\x1b", self.log.read_text())

    @patch.dict(os.environ, {"GITHUB_ACTIONS": "true"})
    def test_ci_replays_after_completion_and_protects_workflow_commands(self):
        with (
            patch("sys.stdout", new_callable=io.StringIO) as out,
            suite_log.record(self.directory, self.entry, self.result),
        ):
            print("case one")
            print("::warning::test output", file=sys.stderr)
            self.assertIn("Running suite", out.getvalue())
            self.assertNotIn("case one", out.getvalue())
            self.assertIn("case one", self.log.read_text())
            self.result.status = "passed"
        output = out.getvalue()
        self.assertEqual(output.count("case one"), 1)
        self.assertRegex(output, r"::group::✅ Redis 7\.0 \(\d+\.\ds\)")
        self.assertRegex(output, r"(?s)::stop-commands::(\w+)\n.*::warning::test output.*::\1::\n::endgroup::")
        self.assertNotIn("::stop-commands::", self.log.read_text())

    @patch.dict(os.environ, {"GITHUB_ACTIONS": "true"})
    def test_failure_and_interrupt_close_group_and_keep_partial_output(self):
        for exc in (KeyboardInterrupt(), subprocess.CalledProcessError(100, "nextest", output="FAIL my_test")):
            with self.subTest(exc=exc), patch("sys.stdout", new_callable=io.StringIO) as out:
                result = Result(stage="test")
                with self.assertRaises(type(exc)), suite_log.record(self.directory, self.entry, result):
                    print("partial output")
                    raise exc
                self.assertIn("::group::❌ Redis 7.0", out.getvalue())
                self.assertIn(result.reason, out.getvalue().split("::group::")[1].splitlines()[0])
                self.assertEqual(out.getvalue().count("::endgroup::"), 1)
                self.assertEqual(self.log.read_text().count("partial output"), 1)
                self.assertIn(result.reason, self.log.read_text())
