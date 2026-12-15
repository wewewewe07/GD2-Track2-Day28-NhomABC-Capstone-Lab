"""Persist Airflow encryption keys without rotating existing credentials or editing Core."""

from __future__ import annotations

import base64
import binascii
import os
import stat
from pathlib import Path


def validate_fernet_key(value: str) -> None:
    # Airflow supports comma-separated keys during an explicit key rotation.
    try:
        for key in value.split(","):
            if (
                len(
                    base64.b64decode(key.encode("ascii"), altchars=b"-_", validate=True)
                )
                != 32
            ):
                raise ValueError
    except (ValueError, UnicodeError, binascii.Error):
        raise ValueError(
            "AIRFLOW_FERNET_KEY must contain valid Fernet key(s); existing values were preserved"
        ) from None


def ensure_data_env(root: Path) -> str:
    path = root / ".env"
    if not path.exists():
        raise FileNotFoundError(
            "Run scripts/init_env.py from Platform Core before scripts/data/init_env.py"
        )
    text = path.read_text(encoding="utf-8")
    lines = text.splitlines()
    indices = [
        i
        for i, line in enumerate(lines)
        if line.strip().startswith("AIRFLOW_FERNET_KEY=")
    ]
    existing = (
        lines[indices[-1]].strip().split("=", 1)[1].strip().strip("\"'")
        if indices
        else ""
    )
    override = os.environ.get("AIRFLOW_FERNET_KEY", "")
    value = (
        override or existing or base64.urlsafe_b64encode(os.urandom(32)).decode("ascii")
    )
    validate_fernet_key(value)
    if existing:
        # Never auto-rotate a stored key, including when the caller supplies an override.
        validate_fernet_key(existing)
        return value
    if indices:
        for index in indices:
            lines[index] = f"AIRFLOW_FERNET_KEY={value}"
    else:
        lines.append(f"AIRFLOW_FERNET_KEY={value}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    try:
        path.chmod(stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass
    return value
