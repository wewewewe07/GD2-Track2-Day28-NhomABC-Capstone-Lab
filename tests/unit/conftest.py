import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "services"
for sub in ("shared", "mcp", "agent-api"):
    sys.path.insert(0, str(ROOT / sub))

os.environ.setdefault("JWT_SECRET", "unit-test-secret-0123456789abcdef")
