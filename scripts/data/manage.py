"""Data commands after merging Platform Core; compatible with Windows and Linux."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

from data_env import ensure_data_env

ROOT = Path(__file__).resolve().parents[2]


def read_env(path):
    if not path.exists():
        return {}
    return dict(
        line.split("=", 1)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#") and "=" in line
    )


def compose(*args):
    files = [str(ROOT / "docker-compose.yml"), str(ROOT / "compose.data.yml")]
    if read_env(ROOT / ".env").get("DATA_EMBEDDING_BACKEND") == "tei":
        files.append(str(ROOT / "compose.embedding-cpu.yml"))
    return [
        "docker",
        "compose",
        "--env-file",
        str(ROOT / ".env"),
        "--env-file",
        str(ROOT / ".llm.env"),
        *[part for file in files for part in ("-f", file)],
        "--profile",
        "core",
        "--profile",
        "data",
        *args,
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=["up", "status", "stop", "verify", "bootstrap"]
    )
    args = parser.parse_args()
    if not (ROOT / "docker-compose.yml").exists():
        parser.error(
            "Merge Platform Core (PR #2) first: docker-compose.yml and scripts/init_env.py are required. See docs/DATA-HANDOFF.md."
        )
    environment = os.environ.copy()
    env = read_env(ROOT / ".env")
    vkeys = read_env(ROOT / ".virtual_keys.env")
    if not env.get("LITELLM_KEY_PIPELINE") and vkeys.get("PIPELINE_LITELLM_KEY"):
        environment["LITELLM_KEY_PIPELINE"] = vkeys["PIPELINE_LITELLM_KEY"]
    if args.action == "up":
        # Validate or generate encryption BEFORE Compose parses its required env var.
        subprocess.run(
            [sys.executable, "-X", "utf8", "scripts/init_env.py"],
            cwd=ROOT,
            env=environment,
            check=True,
        )
        environment["AIRFLOW_FERNET_KEY"] = ensure_data_env(ROOT)
        env = read_env(ROOT / ".env")
        if env.get("DATA_EMBEDDING_BACKEND") == "tei":
            environment["COMPOSE_FILE"] = os.pathsep.join(
                str(ROOT / file)
                for file in (
                    "docker-compose.yml",
                    "compose.data.yml",
                    "compose.embedding-cpu.yml",
                )
            )
        subprocess.run(
            [sys.executable, "-X", "utf8", "scripts/up.py", "--profile", "core"],
            cwd=ROOT,
            env=environment,
            check=True,
        )
        environment.update(
            {
                "LITELLM_KEY_PIPELINE": read_env(ROOT / ".virtual_keys.env").get(
                    "PIPELINE_LITELLM_KEY", env.get("LITELLM_KEY_PIPELINE", "")
                )
            }
        )
        subprocess.run(
            compose(
                "up",
                "-d",
                "--build",
                "kafka",
                "connect",
                "pipeline",
                "airflow",
                "airflow-scheduler",
            ),
            cwd=ROOT,
            env=environment,
            check=True,
        )
    elif args.action == "bootstrap":
        subprocess.run(
            [
                sys.executable,
                "-X",
                "utf8",
                str(Path(__file__).with_name("verify.py")),
                "--bootstrap-only",
            ],
            cwd=ROOT,
            env=environment,
            check=True,
        )
    elif args.action == "verify":
        subprocess.run(
            [sys.executable, "-X", "utf8", str(Path(__file__).with_name("verify.py"))],
            cwd=ROOT,
            env=environment,
            check=True,
        )
    elif args.action == "status":
        subprocess.run(compose("ps", "-a"), cwd=ROOT, env=environment, check=True)
    else:
        subprocess.run(
            compose(
                "stop", "airflow", "airflow-scheduler", "pipeline", "connect", "kafka"
            ),
            cwd=ROOT,
            env=environment,
            check=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
