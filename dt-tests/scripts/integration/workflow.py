"""Render GitHub Actions jobs with an explicit dependency for each suite in its batch."""

from jinja2 import Environment, FileSystemLoader, StrictUndefined

from .paths import SCRIPTS


def render_workflow(grouped):
    # GitHub job IDs cannot contain dots and are case-insensitive.
    used = set()

    def job_id(name):
        key = name.replace(".", "_")
        if key.lower() in used:
            raise ValueError(f"duplicate GitHub Actions job ID: {key}")
        used.add(key.lower())
        return key

    env = Environment(
        loader=FileSystemLoader(SCRIPTS / "templates"),
        undefined=StrictUndefined,
        trim_blocks=True,
        lstrip_blocks=True,
        keep_trailing_newline=True,
        variable_start_string="[[",
        variable_end_string="]]",
    )
    template = env.get_template("integration-tests.yml.j2")
    return template.render(batches=grouped, job_id=job_id)
