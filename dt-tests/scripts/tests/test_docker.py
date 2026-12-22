import io
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from integration import paths
from integration.execution import docker
from integration.render import compose


class DockerTests(unittest.TestCase):
    def test_readiness(self):
        services = {"db": {"healthcheck": {}}, "db-init": {}, "proxy": {}}
        db = {"Service": "db", "State": "running", "Health": "starting"}
        init = {"Service": "db-init", "State": "running"}
        self.assertEqual(docker.pending_services(services, [db, init]), set(services))
        db.update(Health="healthy")
        init.update(State="exited", ExitCode=0)
        self.assertEqual(docker.pending_services(services, [db, init]), {"proxy"})
        init.update(ExitCode=1)
        with self.assertRaisesRegex(ValueError, "db-init exited"):
            docker.pending_services(services, [init])
        db.update(State="exited", ExitCode=0)
        with self.assertRaisesRegex(ValueError, "db exited"):
            docker.pending_services(services, [db])

    @patch("integration.execution.docker.subprocess.run")
    def test_compose_lifecycle(self, run):
        path = self.project()
        run.side_effect = [
            subprocess.CompletedProcess("up", 0, "", "Creating containers\n"),
            subprocess.CompletedProcess("ps", 0, '{"Service":"db","State":"running"}', ""),
            subprocess.CompletedProcess("down", 0, "Removing network\n", ""),
        ]
        with patch("sys.stdout", new_callable=io.StringIO) as out:
            docker.manage("up", path, 1)
            docker.manage("down", path, 1)
        log = (path.parent / "logs/compose.log").read_text()
        for detail in ("Creating containers", "Removing network"):
            self.assertNotIn(detail, out.getvalue())
            self.assertIn(detail, log)
        up, ps, down = run.call_args_list
        self.assertIn("--all", ps.args[0])
        self.assertIn(str(paths.FIXTURES / ".env"), up.args[0])
        self.assertEqual(down.args[0][-2:], ["down", "-v"])

    def project(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "docker-compose.yml"
        compose.write_compose({"name": "example", "services": {"db": {}}}, path)
        return path

    @patch("integration.execution.docker.time.sleep")
    @patch("integration.execution.docker.subprocess.run")
    def test_up_recovers_on_last_retry(self, run, sleep):
        path = self.project()
        up = subprocess.CompletedProcess("up", 0, "", "Starting db\n")
        failed = subprocess.CompletedProcess("ps", 0, '[{"Service":"db","State":"exited","ExitCode":1}]', "")
        ready = subprocess.CompletedProcess("ps", 0, '[{"Service":"db","State":"running"}]', "")
        run.side_effect = [
            subprocess.CalledProcessError(1, "up", stderr="network unavailable"),
            up, failed, up, failed, up, ready,
        ]
        with patch("sys.stderr", new_callable=io.StringIO) as err, patch("sys.stdout", new_callable=io.StringIO) as out:
            docker.manage("up", path, 1)
        self.assertEqual(sleep.call_count, 3)
        self.assertEqual(sum("up" in call.args[0] for call in run.call_args_list), 4)
        self.assertIn("Ready", out.getvalue())
        self.assertIn("retry 3/3", err.getvalue())
        self.assertNotIn("network unavailable", err.getvalue())
        log = (path.parent / "logs/compose.log").read_text()
        self.assertIn("network unavailable", log)
        self.assertIn("db exited with code 1", log)

    @patch("integration.execution.docker.time.sleep")
    @patch("integration.execution.docker.subprocess.run")
    def test_exhausted_retries_show_diagnostics(self, run, sleep):
        for action in ("up", "down"):
            with self.subTest(action=action), patch("sys.stderr", new_callable=io.StringIO) as err:
                path = self.project()
                run.reset_mock()
                sleep.reset_mock()
                run.side_effect = [subprocess.CalledProcessError(1, action, f"attempt #{n}\n", "daemon error\n")
                                   for n in range(1, 5)]
                with self.assertRaisesRegex(ValueError, "after 3 retries.*compose.log"):
                    docker.manage(action, path, 1)
                self.assertEqual(run.call_count, 4)
                self.assertEqual(sleep.call_count, 3)
                self.assertEqual(err.getvalue().count("retry "), 3)
                self.assertIn("attempt #4", err.getvalue())
                self.assertIn("daemon error", err.getvalue())
                self.assertEqual((path.parent / "logs/compose.log").read_text().count("daemon error"), 4)

    @patch("integration.execution.docker.subprocess.run")
    def test_interrupt_and_standalone_wait_do_not_retry(self, run):
        path = self.project()
        run.side_effect = KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            docker.manage("up", path, 1)
        run.assert_called_once()
        run.side_effect = subprocess.CalledProcessError(1, "ps", output="private command", stderr="daemon busy")
        with self.assertRaisesRegex(ValueError, "daemon busy") as error:
            docker.manage("wait", path, 1)
        self.assertNotIn("private command", str(error.exception))
        run.reset_mock(side_effect=True)
        run.return_value.stdout = "[]"
        with self.assertRaisesRegex(ValueError, "timed out waiting for db"):
            docker.manage("wait", path, 0)
        run.assert_called_once()
