import io
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

import yaml

from integration import cli, compose, paths, suites
from tests.support import CatalogTestCase, run_cli


class CliTests(CatalogTestCase):
    def test_help_without_installed_dependencies(self):
        command = [sys.executable, "-S", paths.SCRIPTS / "integration_test.py"]
        with tempfile.TemporaryDirectory() as tmp:
            def output(*args):
                return subprocess.check_output([*command, *args], cwd=tmp, text=True)

            overview = output("help")
            self.assertEqual(overview, output("--help"))
            self.assertIn("dt-tests/runs/<run-id>/<runner>/<suite>/", overview)
            self.assertEqual(output("help", "run"), output("run", "--help"))
            self.assertIn("--keep-docker", output("run", "-h"))
            invalid = subprocess.run([*command, "help", "unknown"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(invalid.returncode, 2)
            self.assertIn("unknown command", invalid.stderr)
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_command_help_and_examples(self):
        for name, command in cli.COMMANDS.items():
            with self.subTest(name=name), patch("sys.stdout", new_callable=io.StringIO) as out:
                with self.assertRaises(SystemExit) as exit_info:
                    cli.main(["help", name])
                self.assertEqual(exit_info.exception.code, 0)
                self.assertIn(command.summary, out.getvalue())
                self.assertIn("Examples", out.getvalue())
                for example in command.examples:
                    self.assertIn(f"python integration_test.py {example}", out.getvalue())
                    if name != "help":
                        self.assertEqual(cli.parse_args(shlex.split(example)).action, name)

    def test_render_from_another_directory(self):
        suite, item = "redis_to_redis", "redis_7_0_to_redis_7_0"
        with tempfile.TemporaryDirectory() as tmp:
            output = subprocess.check_output(
                [sys.executable, paths.SCRIPTS / "integration_test.py", "render", suite, "--suite", item],
                cwd=tmp,
                text=True,
            )
            self.assertEqual(yaml.safe_load(output)["services"], self.render(suite, item))
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_list_runner(self):
        output = subprocess.check_output(
            [sys.executable, paths.SCRIPTS / "integration_test.py", "list", "pg_to_pg_variants"], text=True
        )
        self.assertIn("pg_to_pg_variants / pg_13_to_pg_13_star", output)
        self.assertIn("node3 = postgres-node3 (13)", output)
        self.assertIn("postgres-node3 -> postgres-src", output)
        self.assertIn("case: test(=pg_to_pg::cdc_tests::test::cycle_star_test)", output)

    def test_nextest_filter(self):
        output = subprocess.check_output(
            [sys.executable, paths.SCRIPTS / "integration_test.py", "filter", "pg_to_pg_check", "mysql_to_mysql_check"],
            text=True,
        )
        self.assertEqual(
            output.strip(), "(test(/^mysql_to_mysql::check_tests::/)) | (test(/^pg_to_pg::check_tests::/))"
        )
        with self.assertRaisesRegex(ValueError, "no test cases"):
            suites.nextest_filter(self.suite_lists["minio"])

    def test_item_selection(self):
        runner = "redis_to_redis_versions"
        name = "redis_4_0_to_redis_7_0"
        cli = [sys.executable, paths.SCRIPTS / "integration_test.py"]
        for args in [
            ["render", runner], ["up", runner], ["down", runner],
            ["render", "pg_to_pg_check", "redis_to_redis"],
            ["render", runner, "--suite", "missing"],
        ]:
            with self.subTest(args=args):
                result = subprocess.run(cli + args, check=False, capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertRegex(result.stderr, "--suite|unknown suite")
        expression = subprocess.check_output(cli + ["filter", runner, "--suite", name], text=True)
        item = next(i for i in self.suite_lists[runner] if i["name"] == name)
        self.assertEqual(expression.strip(), "(" + item["cases"][0] + ")")
        result = subprocess.check_output(cli + ["render", runner, "--suite", name], text=True)
        services = yaml.safe_load(result)["services"]
        self.assertEqual(set(services), {"redis-src", "redis-dst"})
        self.assertEqual(services["redis-src"]["image"], "redis:4.0")
        self.assertEqual(services["redis-src"]["ports"], ["6384:6379"])
        self.assertEqual(services["redis-dst"]["image"], "redis:7.0")

    def test_custom_topologies_and_images(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(paths, "RUNS", Path(tmp) / "runs"):
            path = Path(tmp) / "custom.yaml"
            topologies = {"redis_to_redis": self.topologies["redis_to_redis"]}
            images = {"redis": {"7.0": "example/redis:7.0"}}
            path.write_text(yaml.safe_dump({"images": images, "topologies": topologies}))
            args = ["redis_to_redis", "--suite", "redis_7_0_to_redis_7_0", "--topologies", str(path)]
            doc = yaml.safe_load(run_cli("render", *args))
            self.assertEqual(doc["services"]["redis-src"]["image"], "example/redis:7.0")
            run_cli("generate", *args, "--run-dir", "demo")
            directory = paths.RUNS / "demo/redis_to_redis/redis_7_0_to_redis_7_0"
            saved = yaml.safe_load((directory / "docker-compose.yml").read_text())
            self.assertEqual(saved["services"]["redis-dst"]["image"], "example/redis:7.0")
            self.assertTrue((directory / "tasks/redis_to_redis/cdc/7_0/basic_test/task_config.ini").is_file())

    def test_legacy_separate_topologies_and_images(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "legacy.yaml"
            path.write_text(yaml.safe_dump({"redis_to_redis": self.topologies["redis_to_redis"]}))
            args = ["render", "redis_to_redis", "--suite", "redis_7_0_to_redis_7_0", "--topologies", str(path)]
            doc = yaml.safe_load(run_cli(*args))
            self.assertEqual(doc["services"]["redis-src"]["image"], "redis:7.0")
            images = Path(tmp) / "override.yaml"
            images.write_text(yaml.safe_dump({"redis": {"7.0": "custom/redis:7.0"}}))
            doc = yaml.safe_load(run_cli(*args, "--images", str(images)))
            self.assertEqual(doc["services"]["redis-src"]["image"], "custom/redis:7.0")

    def test_invalid_topology_catalog_sections(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "custom.yaml"
            valid = {"images": self.images, "topologies": {"redis_to_redis": self.topologies["redis_to_redis"]}}
            for key in valid:
                for value in (None, {}, [], {1: "invalid"}):
                    path.write_text(yaml.safe_dump({**valid, key: value}))
                    with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, key):
                        run_cli("validate", "--topologies", str(path))
                path.write_text(yaml.safe_dump({key: valid[key]}))
                with self.assertRaisesRegex(ValueError, "topologies and images"):
                    run_cli("validate", "--topologies", str(path))

    def test_render_topology_stdout(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(paths, "RUNS", Path(tmp) / "runs"):
            options = ["--run-dir", "test-001"]
            rendered = yaml.safe_load(run_cli("render", "--topo", "pg_star", *options))
            self.assertFalse(paths.RUNS.exists())
            with self.assertRaisesRegex(ValueError, "pg_to_pg_check --suite pg_13_to_pg_13_check"):
                run_cli("render", "--topo", "pg_to_pg")
            run_cli("generate", "pg_to_pg_variants", "--suite", "pg_13_to_pg_13_star", *options)
            output = paths.RUNS / "test-001/pg_to_pg_variants/pg_13_to_pg_13_star/docker-compose.yml"
            document = yaml.safe_load(output.read_text())
            self.assertEqual(rendered["networks"], document["networks"])
            self.assertEqual(rendered["name"], document["name"])
            self.assertIn("pg_star", document["networks"]["default"]["name"])
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            services = document["services"]
            source = services["postgres-src"]["volumes"][0].split(":")[0]
            self.assertEqual((output.parent / source).resolve(), paths.DT_TESTS / "docker/postgres/initdb.d")
            self.assertEqual(set(services), {"postgres-src", "postgres-dst", "postgres-node3"})

    def test_compose_output_is_confined(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(paths, "RUNS", Path(tmp) / "runs"):
            paths.RUNS.mkdir()
            (paths.RUNS / "linked").symlink_to(tmp, target_is_directory=True)
            for args in [("", "suite", "item"), ("..", "suite", "item"), (tmp, "suite", "item"),
                         ("linked", "suite", "item"), ("run", "../outside", "item"), ("run", "suite", "/tmp")]:
                with self.subTest(args=args), self.assertRaises(ValueError):
                    paths.compose_path(*args)
            for args in [["--run-dir", ""], ["-o", "test.yml"]]:
                with self.subTest(args=args), patch("sys.stderr", new_callable=io.StringIO), self.assertRaises(SystemExit):
                    run_cli("render", "pg_star", *args)

    def test_generate_suite_items(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(paths, "RUNS", Path(tmp) / "runs"):
            config = Path(tmp) / "suites.yaml"
            items = self.suite_lists["redis_to_redis_versions"][:2]
            config.write_text(yaml.safe_dump({
                "upgrade": {"suites": items},
                "empty": {"suites": [{"name": "no_services", "cases": ["test(/^log_reader::/)"]}]},
            }))
            cli = ["generate", "--config", str(config)]
            run_cli(*cli)
            run, = paths.RUNS.iterdir()
            self.assertRegex(run.name, r"^\d{8}-\d{6}-\d{6}$")
            first, second = [run / "upgrade" / item["name"] / "docker-compose.yml" for item in items]
            self.assertCountEqual(paths.RUNS.rglob("*.yml"), [first, second])
            documents = [yaml.safe_load(path.read_text()) for path in (first, second)]
            self.assertEqual(len({doc["name"] for doc in documents}), 2)
            self.assertEqual(len({doc["networks"]["default"]["name"] for doc in documents}), 2)
            for item, doc in zip(items, documents):
                self.assertEqual(doc["services"], compose.render_suite(item, self.topologies, self.images))
            run_cli(*cli, "upgrade", "--suite", items[0]["name"])
            self.assertEqual(len(list(paths.RUNS.iterdir())), 2)
            self.assertEqual(len(list(paths.RUNS.rglob("docker-compose.yml"))), 3)

    def test_render_by_versioned_name(self):
        cli = [sys.executable, paths.SCRIPTS / "integration_test.py", "render"]
        name = "redis_4_0_to_redis_7_0"
        expected = self.render("redis_to_redis_versions", name)
        for args in [[name], ["--topo", "redis_to_redis", "--suite", name]]:
            with self.subTest(args=args):
                data = subprocess.check_output(cli + args, text=True)
                self.assertEqual(yaml.safe_load(data)["services"], expected)
        with self.assertRaisesRegex(ValueError, "unknown suite"):
            suites.select_render_suite("pg_star", self.suite_lists, self.topologies, name)
        duplicate = {"a": [{"name": name}], "b": [{"name": name}]}
        with self.assertRaisesRegex(ValueError, "multiple suites"):
            suites.select_render_suite(name, duplicate, {})

    @patch("integration.docker.manage")
    def test_project_identity(self, manage):
        with tempfile.TemporaryDirectory() as tmp, patch.object(paths, "RUNS", Path(tmp) / "runs"):
            args = ["redis_to_redis_versions", "--suite", "redis_4_0_to_redis_7_0"]
            with self.assertRaisesRegex(ValueError, "no saved Compose file"):
                run_cli("down", *args)
            self.assertFalse(paths.RUNS.exists())
            run_cli("up", *args)
            first = manage.call_args.args[1]
            original = first.read_bytes()
            for name in ("logs", "tasks", "results"):
                self.assertTrue((first.parent / name).is_dir())
            log = first.parent / "logs/tests.log"
            log.write_text("keep me")
            run_cli("generate", *args, "--run-dir", first.relative_to(paths.RUNS).parts[0])
            self.assertEqual(first.read_bytes(), original)
            run_cli("down", *args, "--config", "missing.yaml")
            manage.assert_called_with("down", first, 120)
            self.assertEqual(first.read_bytes(), original)
            self.assertEqual(log.read_text(), "keep me")

            run_cli("up", *args, "--run-dir", "ci-123")
            other = manage.call_args.args[1]
            self.assertNotEqual(first, other)
            a, b = yaml.safe_load(original), yaml.safe_load(other.read_text())
            self.assertEqual(a["services"], b["services"])
            self.assertNotEqual(a["name"], b["name"])
            self.assertNotEqual(a["networks"], b["networks"])
            with self.assertRaisesRegex(ValueError, "--run-dir"):
                run_cli("down", *args)
            run_cli("down", *args, "--run-dir", "ci-123")
            manage.assert_called_with("down", other, 120)
            self.assertEqual(manage.call_count, 4)
