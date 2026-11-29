"""Run the dbt project (transform/) against a warehouse."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

DEFAULT_PROJECT_DIR = "transform"


def run_dbt(
    database: str, project_dir: Path, command: str = "build", *, reprocess_all: bool = False
) -> int:
    """Run `dbt <command>` and return its exit code (0 only if every model and test passed)."""
    if not (project_dir / "dbt_project.yml").exists():
        print(f"error: no dbt project at {project_dir}", file=sys.stderr)
        return 2
    # dbt is installed into the same environment as this package.
    dbt = Path(sys.executable).with_name("dbt")
    environment = dict(os.environ)
    # dbt resolves a relative path against its own working directory, so pass an absolute one.
    is_file = not database.startswith(("md:", ":memory:"))
    environment["GHAW_DATABASE"] = str(Path(database).resolve()) if is_file else database
    environment.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    completed = subprocess.run(  # noqa: S603
        [
            str(dbt),
            command,
            "--project-dir",
            str(project_dir),
            "--profiles-dir",
            str(project_dir),
            *(["--vars", "{reprocess_all: true}"] if reprocess_all else []),
        ],
        env=environment,
        check=False,
    )
    return completed.returncode
