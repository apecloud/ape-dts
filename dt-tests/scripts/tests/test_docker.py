import json
import tempfile
from pathlib import Path
from unittest.mock import patch

from integration import compose, docker, paths
from tests.support import CatalogTestCase


class DockerTests(CatalogTestCase):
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

    @patch("integration.docker.subprocess.run")
    def test_compose_lifecycle(self, run):
        services = self.render("redis_to_redis", "redis_6_2_to_redis_6_2")
        run.return_value.stdout = "\n".join(
            json.dumps({"Service": name, "State": "running", "Health": "healthy"})
            for name in services
        )
        document = {"name": "test-project", "services": services, "networks": {"default": {"name": "test-net"}}}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "docker-compose.yml"
            compose.write_compose(document, path)
            docker.manage("up", path, 1)
            docker.manage("down", path, 1)
            self.assertTrue(path.is_file())
        up, ps, down = run.call_args_list
        self.assertIn("up", up.args[0])
        self.assertIn("--all", ps.args[0])
        self.assertIn("down", down.args[0])
        for call in (up, ps, down):
            self.assertEqual(call.kwargs["cwd"], path.parent)
            self.assertIn("docker-compose.yml", call.args[0])
            self.assertIn(str(paths.DT_TESTS / "tests/.env"), call.args[0])
            self.assertIn("test-project", call.args[0])
            self.assertTrue(call.kwargs["check"])
