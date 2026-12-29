import io
import subprocess
import sys
from unittest.mock import patch

import yaml

from integration import cli, paths
from tests.support import WorkspaceTestCase, run_cli


class CliTests(WorkspaceTestCase):
    def test_help_without_dependencies(self):
        command = [sys.executable, "-S", paths.SCRIPTS / "integration_test.py"]
        help_text = subprocess.check_output([*command, "help", "run"], cwd=self.root, text=True)
        self.assertIn("--keep-docker", help_text)
        self.assertEqual(help_text, subprocess.check_output([*command, "run", "-h"], text=True))

    def test_legacy_selection(self):
        runner, suite = "redis_to_redis", "redis_7_0_to_redis_7_0"
        args = cli.parse_args(["--runner", runner, "--suite", suite, "--up", "--wait", "--test"])
        self.assertEqual((args.action, args.runner_names, args.suite), ("run", [runner], suite))
        self.assertEqual(run_cli("filter", "--suite", runner, "--item", suite),
                         run_cli("filter", runner, "--suite", suite))

    def test_filter_deduplicates_versions(self):
        self.assertEqual(run_cli("filter", "pg_to_pg_check", "mysql_to_mysql_check").strip(),
                         "(test(/^mysql_to_mysql::check_tests::/)) | (test(/^pg_to_pg::check_tests::/))")

    def test_render_selection(self):
        name = "redis_4_0_to_redis_7_0"
        for args in [[name], ["--topo", "redis_to_redis", "--suite", name], ["redis_to_redis_versions", "--suite", name]]:
            services = yaml.safe_load(run_cli("render", *args))["services"]
            self.assertEqual(services["redis-src"]["image"], "redis:4.0")
            self.assertEqual(services["redis-dst"]["image"], "redis:7.0")
        for args in [["--topo", "pg_to_pg"], ["redis_to_redis_versions"], ["pg_to_pg", "--suite", "missing"]]:
            with self.subTest(args=args), self.assertRaisesRegex(ValueError, "--suite|unknown suite"):
                run_cli("render", *args)
        self.assertFalse(paths.RUNS.exists())

    def test_custom_catalog_and_legacy_image_override(self):
        path = self.root / "topologies.yaml"
        topologies = {"redis_to_redis": self.topologies["redis_to_redis"]}
        images = {"redis": {"7.0": "example/redis:7.0"}}
        args = ["render", "redis_to_redis", "--suite", "redis_7_0_to_redis_7_0", "--topologies", str(path)]
        path.write_text(yaml.safe_dump({"images": images, "topologies": topologies}))
        expected = yaml.safe_load(run_cli(*args))["services"]
        self.assertEqual(expected["redis-src"]["image"], "example/redis:7.0")
        path.write_text(yaml.safe_dump(topologies))
        override = self.root / "images.yaml"
        override.write_text(yaml.safe_dump(images))
        self.assertEqual(yaml.safe_load(run_cli(*args, "--images", str(override)))["services"], expected)

    def test_generate_preserves_project_and_resolves_mounts(self):
        options = ["--run-dir", "demo"]
        rendered = yaml.safe_load(run_cli("render", "--topo", "pg_star", *options))
        self.assertFalse(paths.RUNS.exists())
        run_cli("generate", "pg_to_pg_variants", "--suite", "pg_13_to_pg_13_star", *options)
        path = paths.RUNS / "demo/pg_to_pg_variants/pg_13_to_pg_13_star/docker-compose.yml"
        document = yaml.safe_load(path.read_text())
        self.assertEqual(rendered["networks"], document["networks"])
        self.assertEqual(rendered["name"], document["name"])
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        source = document["services"]["postgres-src"]["volumes"][0].split(":")[0]
        self.assertEqual((path.parent / source).resolve(), paths.DT_TESTS / "docker/postgres/initdb.d")

    def test_compose_output_is_confined(self):
        paths.RUNS.mkdir()
        (paths.RUNS / "linked").symlink_to(self.root, target_is_directory=True)
        for args in [("", "r", "s"), ("..", "r", "s"), ("linked", "r", "s"), ("run", "../out", "s"), ("run", "r", "/tmp")]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                paths.compose_path(*args)
        with patch("sys.stderr", new_callable=io.StringIO), self.assertRaises(SystemExit):
            run_cli("render", "pg_star", "--run-dir", "")

    @patch("integration.execution.docker.manage")
    def test_saved_project_selection(self, manage):
        args = ["redis_to_redis_versions", "--suite", "redis_4_0_to_redis_7_0"]
        run_cli("up", *args)
        first = manage.call_args.args[1]
        self.assertRegex(first.relative_to(paths.RUNS).parts[0], r"^\d{8}-\d{6}-\d{6}$")
        run_cli("down", *args, "--config", "missing.yaml")
        manage.assert_called_with("down", first, 120)
        run_cli("up", *args, "--run-dir", "other")
        second = manage.call_args.args[1]
        a, b = yaml.safe_load(first.read_text()), yaml.safe_load(second.read_text())
        self.assertNotEqual(a["name"], b["name"])
        self.assertNotEqual(a["networks"], b["networks"])
        with self.assertRaisesRegex(ValueError, "--run-dir"):
            run_cli("down", *args)
