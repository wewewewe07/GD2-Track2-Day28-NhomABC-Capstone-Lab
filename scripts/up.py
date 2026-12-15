#!/usr/bin/env python3
"""Idempotent orchestrator for bringing up services across Core, Data, Agents, and Observability profiles."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from download_models import is_model_ready, main as download_models_main, resolve_target_dir
from init_env import ENV_PATH, LLM_ENV_PATH, chmod_600, ensure_env, parse_env_file

ROOT = Path(__file__).resolve().parent.parent
VKEYS_PATH = ROOT / ".virtual_keys.env"

VIRTUAL_KEY_SPECS = [
    ("AGENT_LITELLM_KEY", "LITELLM_KEY_AGENT", "agent-api", 1.0, ["llm", "embed"], ["mcp_data", "mcp_knowledge", "mcp_actions"]),
    ("RESEARCH_LITELLM_KEY", "LITELLM_KEY_RESEARCH", "research-agent", 0.5, ["llm", "embed"], ["mcp_knowledge"]),
    ("KNOWLEDGE_LITELLM_KEY", "LITELLM_KEY_KNOWLEDGE", "mcp-knowledge", 0.1, ["embed"], []),
    ("PIPELINE_LITELLM_KEY", "LITELLM_KEY_PIPELINE", "pipeline-embed", 0.2, ["embed"], []),
]


def compose_cmd(*args: str, profiles: list[str] | None = None) -> list[str]:
    cmd = ["docker", "compose", "--env-file", str(ENV_PATH), "--env-file", str(LLM_ENV_PATH)]
    if parse_env_file(ENV_PATH).get("DATA_EMBEDDING_BACKEND") == "tei":
        cmd.extend(["-f", str(ROOT / "docker-compose.yml"), "-f", str(ROOT / "compose.embedding-cpu.yml")])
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


def litellm_api(base_url: str, master_key: str, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": f"Bearer {master_key}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(f"{base_url}{path}", data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        try:
            parsed = json.loads(raw) if raw else {"error": str(exc)}
        except json.JSONDecodeError:
            parsed = {"error": raw}
        return exc.code, parsed


def find_keys_by_alias(base_url: str, master_key: str, alias: str) -> list[dict]:
    encoded = urllib.parse.quote(alias, safe="")
    code, body = litellm_api(base_url, master_key, "GET", f"/key/list?key_alias={encoded}&return_full_object=true")
    if code != 200:
        raise RuntimeError(f"LiteLLM /key/list cho '{alias}' trả về HTTP {code}: {body}")
    return body.get("keys", [])


def upsert_virtual_key(
    base_url: str,
    master_key: str,
    desired_key: str,
    alias: str,
    budget: float,
    models: list[str],
    mcp_servers: list[str],
) -> tuple[str, bool]:
    payload: dict = {
        "key_alias": alias,
        "max_budget": budget,
        "models": models,
        "object_permission": {"mcp_servers": mcp_servers},
        "metadata": {"project": "vin-day28", "service": alias},
    }

    if desired_key:
        code, body = litellm_api(base_url, master_key, "GET", f"/key/info?key={urllib.parse.quote(desired_key, safe='')}")
        if code == 200:
            u_code, u_body = litellm_api(base_url, master_key, "POST", "/key/update", {"key": desired_key, **payload})
            if u_code != 200:
                raise RuntimeError(f"LiteLLM /key/update cho '{alias}' thất bại (HTTP {u_code}): {u_body}")
            return desired_key, False
        if code != 404:
            raise RuntimeError(f"LiteLLM /key/info cho '{alias}' lỗi bất thường (HTTP {code}): {body}")

    existing_by_alias = find_keys_by_alias(base_url, master_key, alias)
    if existing_by_alias and not desired_key.startswith("sk-"):
        existing_token = existing_by_alias[0]["token"]
        u_code, u_body = litellm_api(base_url, master_key, "POST", "/key/update", {"key": existing_token, **payload})
        if u_code != 200:
            raise RuntimeError(f"LiteLLM /key/update theo alias '{alias}' thất bại (HTTP {u_code}): {u_body}")
        return existing_token, False

    if existing_by_alias:
        old_tokens = [k["token"] for k in existing_by_alias if k.get("token")]
        if old_tokens:
            d_code, d_body = litellm_api(base_url, master_key, "POST", "/key/delete", {"keys": old_tokens})
            if d_code != 200:
                raise RuntimeError(f"Không thể xóa key cũ cho alias '{alias}' (HTTP {d_code}): {d_body}")

    if desired_key.startswith("sk-"):
        payload["key"] = desired_key

    g_code, g_body = litellm_api(base_url, master_key, "POST", "/key/generate", payload)
    if g_code != 200:
        raise RuntimeError(f"LiteLLM /key/generate cho '{alias}' thất bại (HTTP {g_code}): {g_body}")
    token = g_body.get("key") or desired_key
    if not token:
        raise RuntimeError(f"LiteLLM không trả về trường 'key' cho {alias}: {g_body}")
    return token, True


def ensure_litellm_virtual_keys(env: dict[str, str]) -> None:
    master_key = env["LITELLM_MASTER_KEY"]
    base_url = "http://127.0.0.1:28108"
    existing = parse_env_file(VKEYS_PATH)
    updated = False

    for legacy_var, env_var, alias, budget, models, mcp_servers in VIRTUAL_KEY_SPECS:
        desired = env.get(env_var) or existing.get(legacy_var) or ""
        token, created = upsert_virtual_key(base_url, master_key, desired, alias, budget, models, mcp_servers)
        if existing.get(legacy_var) != token or existing.get(env_var) != token:
            existing[legacy_var] = token
            existing[env_var] = token
            updated = True
        action = "đã tạo" if created else "đã đồng bộ"
        print(f"[up] LiteLLM virtual key '{alias}' {action} (max_budget=${budget:.2f}, mcp={mcp_servers}).")

    if updated or not VKEYS_PATH.exists():
        lines = ["# Auto-generated LiteLLM virtual keys (DO NOT COMMIT)"]
        for k, v in existing.items():
            lines.append(f"{k}={v}")
        VKEYS_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
        chmod_600(VKEYS_PATH)


def ensure_minio_buckets() -> None:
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


def http_json(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    body: dict | None = None,
    timeout: int = 120,
) -> tuple[int, dict]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req_headers = dict(headers or {})
    if data is not None:
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, method=method, headers=req_headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        try:
            parsed = json.loads(raw) if raw else {"error": str(exc)}
        except json.JSONDecodeError:
            parsed = {"error": raw}
        return exc.code, parsed


def ensure_data_bootstrapped(env: dict[str, str]) -> None:
    """Idempotently publish initial Gold lakehouse & Qdrant docs on a fresh stack."""
    pipe_base = "http://127.0.0.1:28116"
    pipe_headers = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    qdrant_headers = {"api-key": env["QDRANT_API_KEY"]}

    pub_code, _ = http_json("GET", f"{pipe_base}/publication", headers=pipe_headers, timeout=15)
    q_code, q_body = http_json(
        "POST",
        "http://127.0.0.1:28107/collections/docs/points/count",
        headers=qdrant_headers,
        body={"exact": True},
        timeout=15,
    )
    docs_count = (q_body.get("result") or {}).get("count", 0) if q_code == 200 else 0

    if pub_code == 200 and docs_count > 0:
        print(f"[up] Gold lakehouse đã publish và Qdrant 'docs' đã có {docs_count} tài liệu.")
        return

    run_id = f"up-bootstrap-{int(time.time())}"
    if pub_code != 200:
        print("[up] Khởi tạo dữ liệu lần đầu: chờ Debezium snapshot -> Bronze -> Gold ...", flush=True)
        deadline = time.time() + 150
        rows = 0
        while time.time() < deadline:
            b_code, _ = http_json("POST", f"{pipe_base}/steps/bronze", headers=pipe_headers, body={"airflow_run_id": run_id}, timeout=60)
            if b_code == 200:
                t_code, t_body = http_json("GET", f"{pipe_base}/tables", headers=pipe_headers, timeout=15)
                rows = ((t_body.get("bronze/cdc") or {}).get("rows", 0)) if t_code == 200 else 0
                if rows >= 2500:
                    break
            time.sleep(2)
        if rows < 2500:
            raise TimeoutError(f"Snapshot CDC ban đầu chưa đủ 2500 dòng trong Bronze (hiện có {rows}).")
        for step_name in ("silver", "contract", "gold", "publish"):
            code, body = http_json(
                "POST",
                f"{pipe_base}/steps/{step_name}",
                headers=pipe_headers,
                body={"airflow_run_id": run_id},
                timeout=180,
            )
            if code != 200:
                raise RuntimeError(f"Pipeline step '{step_name}' thất bại khi bootstrap (HTTP {code}): {body}")
        print(f"[up] Đã publish Gold lakehouse + serving Postgres từ {rows} dòng Bronze.")

    if docs_count == 0:
        print("[up] Khởi tạo chỉ mục tài liệu: docs_bronze -> embed (LiteLLM) -> Qdrant ...", flush=True)
        last_rows = 0
        for step_name in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
            code, body = http_json(
                "POST",
                f"{pipe_base}/steps/{step_name}",
                headers=pipe_headers,
                body={"airflow_run_id": run_id},
                timeout=240,
            )
            if code != 200:
                raise RuntimeError(f"Pipeline step '{step_name}' thất bại khi bootstrap (HTTP {code}): {body}")
            last_rows = body.get("rows", last_rows)
        print(f"[up] Đã nạp {last_rows} tài liệu vào Qdrant collection 'docs'.")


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

    base_targets = [s for s in ("postgres", "minio", "qdrant", "vllm-embedding", "clickhouse", "redis") if s in svcs]
    if base_targets:
        run_with_retry(compose_cmd("up", "-d", *base_targets, profiles=profiles))

    if "postgres" in svcs:
        wait_for_service_healthy("postgres", timeout_sec=120)
    if "minio" in svcs:
        wait_for_service_healthy("minio", timeout_sec=90)
        ensure_minio_buckets()
    if "qdrant" in svcs:
        wait_for_qdrant(env["QDRANT_API_KEY"], timeout_sec=90)
    if "clickhouse" in svcs:
        wait_for_service_healthy("clickhouse", timeout_sec=150)
    if "redis" in svcs:
        wait_for_service_healthy("redis", timeout_sec=60)
    if "vllm-embedding" in svcs:
        wait_for_service_healthy("vllm-embedding", timeout_sec=300)

    # Khởi động Langfuse, LiteLLM (gateway) và Kafka/Connect trước khi cấp virtual key và bật pipeline/agents
    phase2_targets = [s for s in ("langfuse-worker", "langfuse-web", "litellm", "kafka", "connect") if s in svcs]
    if phase2_targets:
        run_with_retry(compose_cmd("up", "-d", *phase2_targets, profiles=profiles))
    for svc_name, wait_sec in (("langfuse-worker", 180), ("langfuse-web", 240), ("litellm", 180), ("kafka", 180), ("connect", 180)):
        if svc_name in svcs:
            wait_for_service_healthy(svc_name, timeout_sec=wait_sec)

    if "litellm" in svcs:
        ensure_litellm_virtual_keys(env)

    # Bật pipeline (cùng seed-data & register-cdc) và bootstrap Gold/Qdrant trước khi bật Airflow scheduler & agents
    if "pipeline" in svcs:
        run_with_retry(compose_cmd("up", "-d", "pipeline", profiles=profiles))
        wait_for_service_healthy("pipeline", timeout_sec=240)
        ensure_data_bootstrapped(env)

    run_with_retry(compose_cmd("up", "-d", profiles=profiles))

    for ordered_svc, wait_sec in (
        ("airflow", 240),
        ("airflow-scheduler", 240),
        ("prometheus", 120),
        ("grafana", 120),
        ("mcp-data", 120),
        ("mcp-knowledge", 120),
        ("mcp-actions", 120),
        ("research-agent", 120),
        ("sandbox-runner", 120),
        ("agent-api", 180),
    ):
        if ordered_svc in svcs:
            wait_for_service_healthy(ordered_svc, timeout_sec=wait_sec)

    print("[up] Hoàn tất! Hệ thống đã sẵn sàng.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
