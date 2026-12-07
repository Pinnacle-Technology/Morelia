"""Install the dashboard in the virtual environment selected by the OS launcher."""

import os
import shutil
import subprocess
import sys
from pathlib import Path


def main() -> None:
    """Build the dashboard and apply its database migrations from the same checkout."""
    if sys.prefix == sys.base_prefix or sys.version_info < (3, 11):
        sys.exit(
            "Run the installer with a project virtual environment using Python 3.11 or later."
        )

    dashboard = Path(__file__).resolve().parent
    backend = dashboard / "backend"
    frontend = dashboard / "frontend"
    npm = shutil.which("npm.cmd" if os.name == "nt" else "npm")
    if not npm:
        sys.exit("Install Node.js with npm, then rerun setup.")

    python = sys.executable
    subprocess.run([python, "-m", "pip", "install", "--upgrade", "pip"], check=True)
    subprocess.run(
        [
            python,
            "-m",
            "pip",
            "install",
            "-e",
            ".[d2xx]",
            "-e",
            "./vue-dashboard/backend[dev,hardware,all-sinks]",
        ],
        cwd=dashboard.parent,
        check=True,
    )
    subprocess.run([python, "-m", "pip", "check"], check=True)
    subprocess.run([npm, "ci", "--include=dev"], cwd=frontend, check=True)
    subprocess.run([npm, "run", "build"], cwd=frontend, check=True)
    subprocess.run(
        [python, "-m", "flask", "--app", "app", "db", "upgrade"],
        cwd=backend,
        check=True,
    )


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode)
