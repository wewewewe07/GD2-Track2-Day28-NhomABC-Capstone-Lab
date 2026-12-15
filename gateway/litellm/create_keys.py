"""Tạo virtual key LiteLLM có ngân sách cho từng service. Idempotent: key đã có thì cập nhật cho khớp cấu hình.

Giá trị key do init-env sinh sẵn trong .env (dạng sk-...), nên service đọc key từ env mà không cần chờ script này.
Chạy sau khi litellm healthy:  python gateway/litellm/create_keys.py
"""
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

# (alias, biến env chứa key, ngân sách USD, model được dùng, MCP server được dùng)
# Virtual key mặc định KHÔNG thấy MCP server nào: phải cấp qua object_permission.mcp_servers.
KEYS = [
    ("agent-api", "LITELLM_KEY_AGENT", 1.0, ["llm"], ["mcp_data", "mcp_knowledge", "mcp_actions"]),
    ("research-agent", "LITELLM_KEY_RESEARCH", 0.5, ["llm"], ["mcp_knowledge"]),
    ("mcp-knowledge", "LITELLM_KEY_KNOWLEDGE", 0.1, ["embed"], []),
    ("pipeline", "LITELLM_KEY_PIPELINE", 0.1, ["embed"], []),
]


def load_env(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        key, sep, value = line.strip().partition("=")
        if sep and key and not key.startswith("#"):
            os.environ.setdefault(key, value)


def call(method: str, path: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(
        os.environ.get("LITELLM_URL", "http://127.0.0.1:28108") + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {os.environ['LITELLM_MASTER_KEY']}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read() or b"{}")


def main() -> None:
    load_env(Path(__file__).resolve().parents[2] / ".env")
    for alias, env, budget, models, mcp_servers in KEYS:
        key = os.environ.get(env, "")
        if not key.startswith("sk-"):
            sys.exit(f"{env} thiếu hoặc không bắt đầu bằng sk-")
        settings = {"key": key, "key_alias": alias, "max_budget": budget, "models": models}
        settings["object_permission"] = {"mcp_servers": mcp_servers}
        try:
            call("GET", f"/key/info?key={key}")
            exists = True
        except urllib.error.HTTPError as e:
            if e.code not in (400, 404):
                sys.exit(f"{alias}: /key/info lỗi {e.code}")
            exists = False
        call("POST", "/key/update" if exists else "/key/generate", settings)
        print(f"{'cập nhật' if exists else 'đã tạo  '} {alias}: ngân sách {budget} USD, model {models}, MCP {mcp_servers}")


if __name__ == "__main__":
    main()
