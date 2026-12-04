"""Run the same authorization assertions against two local, standalone model files."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
IMAGE = "openfga/cli:v0.7.17"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--baseline", type=Path, default=ROOT / "model.fga")
    parser.add_argument("--docker", action="store_true", help="use the pinned Docker CLI")
    args = parser.parse_args()
    statuses = []
    for label, model in (("baseline", args.baseline), ("candidate", args.candidate)):
        print(f"Testing {label} {model}", flush=True)
        with tempfile.TemporaryDirectory(prefix="watch-tower-fga-") as path:
            fixtures = Path(path)
            shutil.copyfile(ROOT / "watch-tower.fga.yaml", fixtures / "watch-tower.fga.yaml")
            shutil.copyfile(model, fixtures / "model.fga")
            command = ["fga"]
            if args.docker:
                command = [
                    "docker", "run", "--rm", "--network", "none",
                    "--mount", f"type=bind,source={fixtures},target=/fixtures,readonly",
                    "--workdir", "/fixtures", IMAGE,
                ]
            statuses.append(subprocess.run(
                [*command, "model", "test", "--tests", "watch-tower.fga.yaml"],
                cwd=fixtures, check=False, timeout=60,
                env={key: value for key, value in os.environ.items() if not key.upper().startswith("FGA_")},
            ).returncode)
    return 1 if any(statuses) else 0


if __name__ == "__main__":
    raise SystemExit(main())
