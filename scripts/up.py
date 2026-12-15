#!/usr/bin/env python3
"""Idempotent orchestrator for bringing up services across Core, Data, Agents, and Observability profiles."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from download_models import is_model_ready, main as download_models_main, resolve_target_dir
from init_env import ENV_PATH, LLM_ENV_PATH, chmod_600, ensure_env, parse_env_file

ROOT = Path(__file__).resolve().parent.parent
VKEYS_PATH = ROOT / ".virtual_keys.env"

# Đồng bộ cả tên biến trong .env (của nhánh gateway-agent) lẫn .virtual_keys.env (của verify_core.py)
VIRTUAL_KEY_SPECS = [
    ("AGENT_LITELLM_KEY", "LITELLM_KEY_AGENT", "agent-api", 1.0, ["llm", "embed"]),
    ("RESEARCH_LITELLM_KEY", "LITELLM_KEY_RESEARCH", "research-agent", 0.5, ["llm", "embed"]),
    ("KNOWLEDGE_LITELLM_KEY", "LITELLM_KEY_KNOWLEDGE", "mcp-knowledge", 0.1, ["embed"]),
    ("PIPELINE_LITELLM_KEY", "LITELLM_KEY_PIPELINE", "pipeline-embed", 0.2, ["embed"]),
]


def compose_cmd(*args: str, profiles: list[str] | None = None) -> list[str]:
    cmd = ["docker", "compose", "--env-file", str(ENV_PATH), "--env-file", str(LLM_ENV_PATH)]
    if profiles:
        for p in profiles:
            cmd.extend(["--profile", p])
    cmd.extend(args)
    return cmd


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=ROOT, text=True, check=check)


def run_with_retry(cmd: list[str], retries: int = 3) -> None:
    for attempt in range(1, retries + 1):
        res = run(cmd, check=False)
        if res.returncode == 0:
            return
        if attempt == retries:
            raise subprocess.CalledProcessError(res.returncode, cmd)
        print(f"[up] Lệnh thất bại tạm thời (lần {attempt}/{retries}), thử lại sau 3s ...")
        time.sleep(3)


def defined_services(profiles: list[str]) -> set[str]:
    res = subprocess.run(
        compose_cmd("config", "--services", profiles=profiles),
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    if res.returncode != 0:
        return set()
    return {ln.strip() for ln in res.stdout.splitlines() if ln.strip()}


def get_container_health(service: str) -> str:
    res = subprocess.run(
        compose_cmd("ps", "--format", "json", service),
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return "missing"
    raw = res.stdout.strip()
    try:
        obj = json.loads(raw) if raw.startswith("[") else json.loads(raw.splitlines()[0])
        if isinstance(obj, list):
            if not obj:
                return "missing"
            obj = obj[0]
        health = (obj.get("Health") or "").lower()
        state = (obj.get("State") or "").lower()
        return health if health else state
    except json.JSONDecodeError:
        return "unknown"


def wait_for_service_healthy(service: str, timeout_sec: int = 240) -> None:
    print(f"[up] Đang chờ '{service}' sẵn sàng ...", end="", flush=True)
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        status = get_container_health(service)
        if status == "healthy":
            print(" OK (healthy)")
            return
        if status in ("exited", "dead"):
            print(f" LỖI ({status})")
            run(compose_cmd("logs", "--tail", "50", service), check=False)
            raise RuntimeError(f"Service '{service}' bị thoát bất thường ({status}).")
        print(".", end="", flush=True)
        time.sleep(3)
    print(" TIMEOUT")
    run(compose_cmd("logs", "--tail", "50", service), check=False)
    raise TimeoutError(f"Quá thời gian chờ '{service}' healthy ({timeout_sec}s).")


def wait_for_qdrant(api_key: str, timeout_sec: int = 90) -> None:
    print("[up] Đang chờ 'qdrant' (external HTTP check) ...", end="", flush=True)
    deadline = time.time() + timeout_sec
    url = "http://127.0.0.1:28107/collections"
    while time.time() < deadline:
        req = urllib.request.Request(url, headers={"api-key": api_key})
        try:
            with urllib.request.urlopen(req, timeout=4) as resp:
                if resp.status == 200:
                    print(" OK (200)")
                    return
        except Exception:
            pass
        print(".", end="", flush=True)
        time.sleep(2)
    print(" TIMEOUT")
    raise TimeoutError("Quá thời gian chờ Qdrant phản hồi trên 127.0.0.1:28107.")


def key_is_valid(base_url: str, master_key: str, vkey: str) -> bool:
    if not vkey:
        return False
    url = f"{base_url}/key/info?key={vkey}"
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {master_key}"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status == 200
    except urllib.error.HTTPError:
        return False
    except Exception:
        return False


def delete_key_by_alias(base_url: str, master_key: str, alias: str) -> None:
    req = urllib.request.Request(
        f"{base_url}/key/delete",
        data=json.dumps({"key_aliases": [alias]}).encode("utf-8"),
        method="POST",
        headers={
            "Authorization": f"Bearer {master_key}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15):
            pass
    except urllib.error.HTTPError:
        pass


def upsert_virtual_key(
    base_url: str,
    master_key: str,
    desired_key: str,
    alias: str,
    budget: float,
    models: list[str],
) -> str:
    exists = key_is_valid(base_url, master_key, desired_key)
    if not exists and desired_key.startswith("sk-"):
        # Nếu alias đã tồn tại từ lần chạy CP1 trước khi có LITELLM_KEY_* trong .env -> xóa alias cũ rồi tạo lại đúng key chuẩn
        delete_key_by_alias(base_url, master_key, alias)

    payload_dict: dict = {
        "key_alias": alias,
        "max_budget": budget,
        "models": models,
        "metadata": {"project": "vin-day28", "service": alias},
    }
    if desired_key.startswith("sk-"):
        payload_dict["key"] = desired_key

    endpoint = "/key/update" if exists else "/key/generate"
    req = urllib.request.Request(
        f"{base_url}{endpoint}",
        data=json.dumps(payload_dict).encode("utf-8"),
        method="POST",
        headers={
            "Authorization": f"Bearer {master_key}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    return body.get("key") or desired_key


def ensure_litellm_virtual_keys(env: dict[str, str]) -> None:
    master_key = env["LITELLM_MASTER_KEY"]
    base_url = "http://127.0.0.1:28108"
    existing = parse_env_file(VKEYS_PATH)
    updated = False

    for vkey_var, env_key_var, alias, budget, models in VIRTUAL_KEY_SPECS:
        desired = env.get(env_key_var) or existing.get(vkey_var) or ""
        if key_is_valid(base_url, master_key, desired) and existing.get(vkey_var) == desired:
            continue
        token = upsert_virtual_key(base_url, master_key, desired, alias, budget, models)
        existing[vkey_var] = token
        updated = True
        print(f"[up] Đã đồng bộ LiteLLM virtual key cho '{alias}' (max_budget=${budget:.2f}).")

    if updated or not VKEYS_PATH.exists():
        lines = ["# Auto-generated LiteLLM virtual keys (DO NOT COMMIT)"]
        for k, v in existing.items():
            lines.append(f"{k}={v}")
        VKEYS_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
        chmod_600(VKEYS_PATH)
    else:
        print("[up] Các LiteLLM virtual keys hiện có đều hợp lệ (idempotent).")

    # Nếu nhánh gateway-agent có gateway/litellm/create_keys.py (cấp thêm object_permission.mcp_servers), chạy bổ sung
    create_keys_script = ROOT / "gateway" / "litellm" / "create_keys.py"
    if create_keys_script.is_file():
        subprocess.run([sys.executable, str(create_keys_script)], cwd=ROOT, check=False)


def ensure_minio_buckets(profiles: list[str]) -> None:
    print("[up] Đảm bảo 3 bucket MinIO (lake, artifacts, langfuse) tồn tại ...")
    mc_cmd = compose_cmd(
        "exec",
        "-T",
        "minio",
        "/bin/sh",
        "-c",
        'mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null '
        "&& mc mb --ignore-existing local/lake "
        "&& mc mb --ignore-existing local/artifacts "
        "&& mc mb --ignore-existing local/langfuse",
    )
    for attempt in range(1, 7):
        res = run(mc_cmd, check=False)
        if res.returncode == 0:
            return
        time.sleep(2)
    raise RuntimeError("Không thể khởi tạo bucket MinIO sau 6 lần thử.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Bring up vin-day28 stack idempotently.")
    parser.add_argument(
        "--profile",
        action="append",
        dest="profiles",
        help="Docker Compose profile(s) to start (default: COMPOSE_PROFILES from .env).",
    )
    args = parser.parse_args()

    ensure_env()
    env = parse_env_file(ENV_PATH)

    profiles = args.profiles or [p.strip() for p in env.get("COMPOSE_PROFILES", "core").split(",") if p.strip()]
    # Mọi profile phụ (observability, data, agents) đều cần nền tảng core (postgres/minio/qdrant)
    if "core" not in profiles:
        profiles = ["core", *profiles]

    svcs = defined_services(profiles)
    print(f"[up] Khởi động Docker Compose project 'vin-day28' (profiles: {', '.join(profiles)}) ...")

    if "vllm-embedding" in svcs:
        target_model_dir = resolve_target_dir(env)
        if not is_model_ready(target_model_dir):
            rc = download_models_main()
            if rc != 0:
                return rc

    if "sandbox-runner" in svcs:
        print("[up] Đảm bảo image 'python:3.12-slim' cho sandbox-runner đã có sẵn ...")
        run_with_retry(["docker", "pull", "python:3.12-slim"])

    # Bước 1: Hạ tầng lưu trữ cơ sở
    base_targets = [s for s in ("postgres", "minio", "qdrant", "vllm-embedding", "clickhouse", "redis") if s in svcs]
    if base_targets:
        run_with_retry(compose_cmd("up", "-d", *base_targets, profiles=profiles))

    if "postgres" in svcs:
        wait_for_service_healthy("postgres", timeout_sec=120)
    if "minio" in svcs:
        wait_for_service_healthy("minio", timeout_sec=90)
        ensure_minio_buckets(profiles)
    if "qdrant" in svcs:
        wait_for_qdrant(env["QDRANT_API_KEY"], timeout_sec=90)
    if "clickhouse" in svcs:
        wait_for_service_healthy("clickhouse", timeout_sec=150)
    if "redis" in svcs:
        wait_for_service_healthy("redis", timeout_sec=60)
    if "vllm-embedding" in svcs:
        wait_for_service_healthy("vllm-embedding", timeout_sec=300)

    # Bước 2: Bật toàn bộ các service còn lại thuộc profiles được chọn
    run_with_retry(compose_cmd("up", "-d", profiles=profiles))

    for ordered_svc, wait_sec in (
        ("langfuse-worker", 180),
        ("langfuse-web", 240),
        ("litellm", 180),
        ("prometheus", 120),
        ("grafana", 120),
        ("pipeline", 180),
        ("mcp-data", 120),
        ("mcp-knowledge", 120),
        ("mcp-actions", 120),
        ("research-agent", 120),
        ("sandbox-runner", 120),
        ("agent-api", 180),
    ):
        if ordered_svc in svcs:
            wait_for_service_healthy(ordered_svc, timeout_sec=wait_sec)

    if "litellm" in svcs:
        ensure_litellm_virtual_keys(env)

    print("[up] Hoàn tất! Hệ thống đã sẵn sàng.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
