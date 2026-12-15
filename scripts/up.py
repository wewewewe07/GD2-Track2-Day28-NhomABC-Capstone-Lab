#!/usr/bin/env python3
"""Idempotent orchestrator for bringing up services, initializing MinIO buckets & LiteLLM virtual keys."""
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

VIRTUAL_KEY_SPECS = [
    ("AGENT_LITELLM_KEY", "agent-api", 1.0, ["llm", "embed"]),
    ("RESEARCH_LITELLM_KEY", "research-agent", 0.5, ["llm", "embed"]),
    ("PIPELINE_LITELLM_KEY", "pipeline-embed", 0.2, ["embed"]),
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


def get_container_health(service: str) -> str:
    res = subprocess.run(
        compose_cmd("ps", "--format", "json", service),
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return "missing"
    # docker compose ps --format json outputs one JSON object per line (or JSON array on older versions)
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


def generate_virtual_key(base_url: str, master_key: str, alias: str, budget: float, models: list[str]) -> str:
    payload = json.dumps(
        {
            "key_alias": alias,
            "max_budget": budget,
            "models": models,
            "metadata": {"project": "vin-day28", "service": alias},
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        f"{base_url}/key/generate",
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {master_key}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    token = body.get("key")
    if not token:
        raise RuntimeError(f"LiteLLM không trả về trường 'key' cho {alias}: {body}")
    return token


def ensure_litellm_virtual_keys(master_key: str) -> None:
    base_url = "http://127.0.0.1:28108"
    existing = parse_env_file(VKEYS_PATH)
    updated = False

    for env_var, alias, budget, models in VIRTUAL_KEY_SPECS:
        cur = existing.get(env_var, "")
        if key_is_valid(base_url, master_key, cur):
            continue
        token = generate_virtual_key(base_url, master_key, alias, budget, models)
        existing[env_var] = token
        updated = True
        print(f"[up] Đã cấp LiteLLM virtual key cho '{alias}' (max_budget=${budget:.2f}).")

    if updated or not VKEYS_PATH.exists():
        lines = ["# Auto-generated LiteLLM virtual keys (DO NOT COMMIT)"]
        for k, v in existing.items():
            lines.append(f"{k}={v}")
        VKEYS_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
        chmod_600(VKEYS_PATH)
    else:
        print("[up] Các LiteLLM virtual keys hiện có đều hợp lệ (idempotent).")


def main() -> int:
    parser = argparse.ArgumentParser(description="Bring up vin-day28 stack idempotently.")
    parser.add_argument(
        "--profile",
        action="append",
        dest="profiles",
        help="Docker Compose profile(s) to start (default: core,data,agents,observability).",
    )
    args = parser.parse_args()

    ensure_env()
    env = parse_env_file(ENV_PATH)

    target_model_dir = resolve_target_dir(env)
    if not is_model_ready(target_model_dir):
        rc = download_models_main()
        if rc != 0:
            return rc

    profiles = args.profiles or [p.strip() for p in env.get("COMPOSE_PROFILES", "core").split(",") if p.strip()]
    print(f"[up] Khởi động Docker Compose project 'vin-day28' (profiles: {', '.join(profiles)}) ...")

    # Bước 1: Hạ tầng lưu trữ & embedding cơ sở
    run_with_retry(compose_cmd("up", "-d", "postgres", "minio", "qdrant", "vllm-embedding", profiles=profiles))
    wait_for_service_healthy("postgres", timeout_sec=120)
    wait_for_service_healthy("minio", timeout_sec=90)
    wait_for_qdrant(env["QDRANT_API_KEY"], timeout_sec=90)

    # Khởi tạo 3 bucket MinIO idempotent ngay bằng mc tích hợp sẵn trong container minio (có retry chống race lúc Bitnami khởi động lại daemon)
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
            break
        if attempt == 6:
            raise RuntimeError("Không thể khởi tạo bucket MinIO sau 6 lần thử.")
        time.sleep(2)

    # Chờ vllm-embedding sẵn sàng trước khi LiteLLM kết nối
    wait_for_service_healthy("vllm-embedding", timeout_sec=300)

    # Bước 2: Khởi động LiteLLM và toàn bộ các service còn lại thuộc profiles được chọn
    run_with_retry(compose_cmd("up", "-d", profiles=profiles))
    wait_for_service_healthy("litellm", timeout_sec=180)

    # Cấp virtual keys có ngân sách trên LiteLLM
    ensure_litellm_virtual_keys(env["LITELLM_MASTER_KEY"])

    print("[up] Hoàn tất! Hệ thống đã sẵn sàng.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
