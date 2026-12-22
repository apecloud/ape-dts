import io
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from integration import cli
from integration.execution import nextest


class NextestTests(unittest.TestCase):
    @patch("integration.execution.process.subprocess.Popen")
    def test_command_environment_and_failure_log(self, popen):
        args = cli.parse_args(["run", "example", "--no-fail-fast", "--show-test-output"])
        process = popen.return_value.__enter__.return_value
        process.stdout = ["\x1b[32mPASS\x1b[0m [1s] first\n", "FAIL [2s] second\n", "assertion failed\n"]
        process.wait.return_value = process.returncode = 1
        with tempfile.TemporaryDirectory() as tmp, patch("sys.stdout", new_callable=io.StringIO) as out:
            directory = Path(tmp)
            (directory / "logs").mkdir()
            with self.assertRaises(subprocess.CalledProcessError) as error:
                nextest.run_nextest(directory, "test(=one)", args)
            self.assertEqual(error.exception.output, "FAIL second")
            self.assertIn("assertion failed", out.getvalue())
            self.assertEqual((directory / "logs/nextest.log").read_text(),
                             "PASS [1s] first\nFAIL [2s] second\nassertion failed\n")
        command = popen.call_args.args[0]
        self.assertEqual(command[command.index("-E") + 1], "test(=one)")
        self.assertEqual(command[command.index("--test-threads") + 1], "1")
        self.assertIn("--no-fail-fast", command)
        self.assertIn("immediate-final", command)
        self.assertEqual(popen.call_args.kwargs["env"][nextest.RUN_DIR], str(directory))
