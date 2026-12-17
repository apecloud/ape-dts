import json
import tempfile
from pathlib import Path

import yaml

from tests.support import CatalogTestCase, run_cli


class WorkflowTests(CatalogTestCase):
    def test_each_suite_has_a_runner_and_only_depends_on_its_batch(self):
        jobs = yaml.safe_load(run_cli("workflow"))["jobs"]
        batches = json.loads(run_cli("list-batches", "--json"))
        parents = {key: job["name"] for key, job in jobs.items() if "needs" not in job}
        self.assertCountEqual(parents.values(), batches)
        expected = {
            (batch, suite)
            for batch in batches
            for suite in json.loads(run_cli("list-suites", batch, "--json"))
        }
        actual = []
        for key, job in jobs.items():
            if key in parents:
                continue
            self.assertEqual(job["runs-on"], "ubuntu-latest")
            action = job["steps"][-1]
            self.assertEqual(action["uses"], "./.github/actions/integration-suite")
            batch, suite = action["with"]["batch"], action["with"]["suite"]
            self.assertEqual(job["name"], f"{batch} / {suite}")
            self.assertEqual(parents[job["needs"]], batch)
            actual.append((batch, suite))
        self.assertCountEqual(actual, expected)

    def test_job_ids_are_unique_after_normalization(self):
        suite = self.batch_config["no_services"][0]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "suites.yaml"
            path.write_text(yaml.safe_dump({"one": [dict(suite, name="v1.0"), dict(suite, name="v1_0")]}))
            with self.assertRaisesRegex(ValueError, "duplicate GitHub Actions job ID"):
                run_cli("workflow", "--config", str(path))
