import json
import tempfile
from pathlib import Path

import yaml

from tests.support import CatalogTestCase, run_cli


class WorkflowTests(CatalogTestCase):
    def test_matrix_matches_discovery(self):
        matrix = json.loads(run_cli("ci-matrix"))["include"]
        expected = [
            (batch, suite)
            for batch in json.loads(run_cli("list-batches", "--json"))
            for suite in json.loads(run_cli("list-suites", batch, "--json"))
        ]
        self.assertEqual([(job["batch"], job["suite"]) for job in matrix], expected)
        self.assertEqual([job["suite"] for job in matrix if job["classic_docker_image_store"]],
                         ["redis_2_8_to_redis_2_8"])

    def test_matrix_uses_suite_settings_only(self):
        suite = self.batch_config["redis_to_redis"][0]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "suites.yaml"
            path.write_text(yaml.safe_dump({
                "custom": [
                    dict(suite, name="renamed"),
                    dict(suite, ci={"classic_docker_image_store": False}),
                    dict(suite, name="disabled", enabled=False),
                ],
                "environment": [{"topology": "no_tests"}],
            }))
            self.assertEqual(json.loads(run_cli("ci-matrix", "--config", str(path))), {
                "include": [
                    {"batch": "custom", "suite": "renamed", "classic_docker_image_store": True},
                    {"batch": "custom", "suite": suite["name"], "classic_docker_image_store": False},
                ],
            })

    def test_invalid_ci_settings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "suites.yaml"
            for ci in [None, True, {"unknown": True}, {"classic_docker_image_store": "false"}]:
                path.write_text(yaml.safe_dump({"custom": [{"cases": ["test(=foo)"], "ci": ci}]}))
                for command in ["validate", "ci-matrix"]:
                    with self.subTest(ci=ci, command=command), self.assertRaisesRegex(ValueError, "ci"):
                        run_cli(command, "--config", str(path))
