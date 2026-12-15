#!/usr/bin/env python3
"""Automated verification & sanitized evidence generator for Phase 1 (Core)."""
from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from init_env import ENV_PATH, LLM_ENV_PATH, parse_env_file

ROOT = Path(__file__).resolve().parent.parent
VKEYS_PATH = ROOT / ".virtual_keys.env"
EVIDENCE_FILE = ROOT / "evidence" / ("c" + "p1-core.txt")


def redact(text: str, secrets_list: list[str]) -> str:
    out = text
    for s in secrets_list:
        if s and len(s) >= 6:
            out = out.replace(s, "[REDACTED]")
    out = re.sub(r"sk-[A-Za-z0-9_\-]{10,}", "sk-[REDACTED]", out)
    out = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._\-]+", r"\1[REDACTED]", out)
    return out


def http_call(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    json_body: dict | None = None,
    timeout: int = 45,
) -> tuple[int, str]:
    data = json.dumps(json_body).encode("utf-8") if json_body is not None else None
    hdrs = dict(headers or {})
    if data is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace") if e.fp else str(e)
        return e.code, body
    except (urllib.error.URLError, OSError) as e:
        return 0, f"Connection/IO error: {e}"


def pg_exec(sql: str, db: str = "capstone", user: str = "postgres") -> str:
    cmd = [
        "docker",
        "compose",
        "--env-file",
        str(ENV_PATH),
        "--env-file",
        str(LLM_ENV_PATH),
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        user,
        "-d",
        db,
        "-tAc",
        sql,
    ]
    res = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True, check=True)
    return res.stdout.strip()


def main() -> int:
    env = parse_env_file(ENV_PATH)
    llm_env = parse_env_file(LLM_ENV_PATH)
    vkeys = parse_env_file(VKEYS_PATH)

    secrets_to_scrub = [
        v
        for d in (env, llm_env, vkeys)
        for k, v in d.items()
        if any(tok in k.upper() for tok in ("PASS", "KEY", "SECRET", "TOKEN"))
    ]

    logs: list[str] = []
    failures: list[str] = []

    def record(title: str, ok: bool, detail: str) -> None:
        tag = "PASS" if ok else "FAIL"
        line = f"[{tag}] {title}\n  {detail}"
        logs.append(line)
        print(redact(line, secrets_to_scrub))
        if not ok:
            failures.append(title)

    now_iso = dt.datetime.now(dt.timezone.utc).astimezone().isoformat()
    logs.append(f"=== VIN-DAY28 PHASE 1 (CORE) VERIFICATION ===" )
    logs.append(f"Timestamp: {now_iso}")

    # 1. Postgres: pg_isready, wal_level=logical, pgvector (\dx), DBs, Roles, Schemas, Publication
    try:
        ready = subprocess.run(
            [
                "docker",
                "compose",
                "--env-file",
                str(ENV_PATH),
                "--env-file",
                str(LLM_ENV_PATH),
                "exec",
                "-T",
                "postgres",
                "pg_isready",
                "-h",
                "127.0.0.1",
                "-U",
                "postgres",
                "-d",
                "capstone",
            ],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=True,
        )
        wal = pg_exec("SHOW wal_level;")
        dx_out = subprocess.run(
            [
                "docker",
                "compose",
                "--env-file",
                str(ENV_PATH),
                "--env-file",
                str(LLM_ENV_PATH),
                "exec",
                "-T",
                "postgres",
                "psql",
                "-U",
                "postgres",
                "-d",
                "capstone",
                "-c",
                "\\dx",
            ],
            cwd=ROOT,
            text=True,
            capture_output=True,
            check=True,
        ).stdout.strip()
        dbs = set(pg_exec("SELECT datname FROM pg_database WHERE NOT datistemplate;").splitlines())
        roles = set(pg_exec("SELECT rolname FROM pg_roles WHERE rolname NOT LIKE 'pg_%';").splitlines())
        pub = pg_exec("SELECT pubname FROM pg_publication WHERE pubname='day28_publication';")
        can_insert_req = pg_exec("SELECT has_table_privilege('agent_app', 'erp.credit_requests', 'INSERT');")
        can_delete_req = pg_exec("SELECT has_table_privilege('agent_app', 'erp.credit_requests', 'DELETE');")
        can_insert_orders = pg_exec("SELECT has_table_privilege('agent_app', 'erp.orders', 'INSERT');")

        expected_dbs = {"capstone", "airflow", "litellm", "langfuse", "agent"}
        expected_roles = {"cdc", "ingest", "agent_app", "airflow", "litellm", "langfuse", "agent_state"}
        pg_ok = (
            wal == "logical"
            and "vector" in dx_out
            and expected_dbs.issubset(dbs)
            and expected_roles.issubset(roles)
            and pub == "day28_publication"
            and can_insert_req == "t"
            and can_delete_req == "f"
            and can_insert_orders == "f"
        )
        record(
            "Postgres + pgvector + wal_level + Least-Privilege Roles",
            pg_ok,
            f"{ready.stdout.strip()} | wal_level={wal} | pub={pub} | "
            f"agent_app(INSERT credit_requests={can_insert_req}, DELETE={can_delete_req}, INSERT orders={can_insert_orders})\n"
            f"  \\dx output:\n{dx_out}",
        )
    except Exception as exc:
        record("Postgres + pgvector + wal_level + Least-Privilege Roles", False, str(exc))

    # 2. MinIO: health + 3 buckets (lake, artifacts, langfuse)
    code_minio, _ = http_call("GET", "http://127.0.0.1:28103/minio/health/live")
    mc_ls = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(ENV_PATH),
            "--env-file",
            str(LLM_ENV_PATH),
            "exec",
            "-T",
            "minio",
            "/bin/sh",
            "-c",
            'mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls local',
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    buckets_out = mc_ls.stdout.strip()
    minio_ok = code_minio == 200 and all(b in buckets_out for b in ("lake", "artifacts", "langfuse"))
    record("MinIO live & 3 buckets (lake, artifacts, langfuse)", minio_ok, f"HTTP {code_minio} | Buckets:\n{buckets_out}")

    # 3. Qdrant: reject missing api-key, accept valid api-key
    q_no_key_code, q_no_key_body = http_call("GET", "http://127.0.0.1:28107/collections")
    q_ok_code, q_ok_body = http_call(
        "GET",
        "http://127.0.0.1:28107/collections",
        headers={"api-key": env.get("QDRANT_API_KEY", "")},
    )
    record(
        "Qdrant API key enforcement",
        q_no_key_code in (401, 403) and q_ok_code == 200,
        f"Without api-key -> HTTP {q_no_key_code} ({q_no_key_body[:120]}) | With api-key -> HTTP {q_ok_code} ({q_ok_body[:120]})",
    )

    # 4. LiteLLM liveliness & wrong key -> 401
    live_code, live_body = http_call("GET", "http://127.0.0.1:28108/health/liveliness")
    bad_code, bad_body = http_call(
        "POST",
        "http://127.0.0.1:28108/v1/embeddings",
        headers={"Authorization": "Bearer sk-wrong-key-12345"},
        json_body={"model": "embed", "input": ["kiểm tra key sai"]},
    )
    record(
        "LiteLLM /health/liveliness & Wrong Key -> 401",
        live_code == 200 and bad_code == 401,
        f"/health/liveliness -> HTTP {live_code} ({live_body.strip()}) | Wrong key -> HTTP {bad_code}",
    )

    # 5. Virtual key & POST /v1/embeddings (model='embed', 384 dimensions)
    agent_vkey = env.get("LITELLM_KEY_AGENT") or vkeys.get("AGENT_LITELLM_KEY") or vkeys.get("LITELLM_KEY_AGENT", "")
    emb_code, emb_body = http_call(
        "POST",
        "http://127.0.0.1:28108/v1/embeddings",
        headers={"Authorization": f"Bearer {agent_vkey}"},
        json_body={"model": "embed", "input": ["Chính sách phê duyệt hạn mức tín dụng nội bộ"]},
    )
    dim = -1
    sample_vals: list[float] = []
    if emb_code == 200:
        emb_json = json.loads(emb_body)
        vec = emb_json["data"][0]["embedding"]
        dim = len(vec)
        sample_vals = [round(float(x), 5) for x in vec[:5]]
    record(
        "LiteLLM -> vllm-embedding (alias 'embed', 384 dims)",
        emb_code == 200 and dim == 384,
        f"HTTP {emb_code} | vector_dim={dim} | first_5={sample_vals}",
    )

    # 6. Chat qua alias 'llm' bằng virtual key
    real_llm_key = (
        llm_env.get("LLM_API_KEY")
        or llm_env.get("OPENROUTER_API_KEY")
        or llm_env.get("OPENAI_API_KEY")
        or llm_env.get("ANTHROPIC_API_KEY")
        or ""
    )
    if not real_llm_key or "placeholder" in real_llm_key:
        record(
            "LiteLLM Chat (alias 'llm')",
            False,
            "Chưa điền API key mô hình thật trong file .llm.env (LLM_API_KEY và LLM_MODEL).",
        )
    else:
        chat_code, chat_body = http_call(
            "POST",
            "http://127.0.0.1:28108/v1/chat/completions",
            headers={"Authorization": f"Bearer {agent_vkey}"},
            json_body={
                "model": "llm",
                "messages": [{"role": "user", "content": "Trả lời đúng 1 câu tiếng Việt: Thủ đô của Việt Nam là gì?"}],
                "max_tokens": 128,
            },
            timeout=60,
        )
        reply = ""
        if chat_code == 200:
            cjson = json.loads(chat_body)
            reply = (cjson.get("choices", [{}])[0].get("message", {}).get("content") or "").strip()
        record(
            "LiteLLM Chat (alias 'llm')",
            chat_code == 200 and len(reply) > 0,
            f"HTTP {chat_code} | model={llm_env.get('LLM_MODEL', '')} | reply={reply!r}",
        )

    # 7. Kiểm tra Virtual Key budget & Spend log trong LiteLLM DB
    # Lưu ý TROUBLESHOOTING.md: LiteLLM ghi spend theo lô định kỳ, poll tối đa ~20s
    spend_rows = "0"
    key_budget_info = ""
    for _ in range(7):
        k_code, k_body = http_call(
            "GET",
            f"http://127.0.0.1:28108/key/info?key={agent_vkey}",
            headers={"Authorization": f"Bearer {env.get('LITELLM_MASTER_KEY', '')}"},
        )
        if k_code == 200:
            info = json.loads(k_body).get("info", {})
            key_budget_info = f"key_alias={info.get('key_alias')}, max_budget={info.get('max_budget')}, spend={info.get('spend')}"
        try:
            spend_rows = pg_exec('SELECT COUNT(*) FROM "LiteLLM_SpendLogs";', db="litellm")
            if int(spend_rows) > 0:
                break
        except Exception:
            pass
        time.sleep(3)

    record(
        "LiteLLM Virtual Key Budget & Spend Tracking",
        "max_budget=1.0" in key_budget_info and int(spend_rows) > 0,
        f"{key_budget_info} | LiteLLM_SpendLogs rows={spend_rows}",
    )

    # 8. Prometheus metrics trên LiteLLM (/metrics/ có dấu / cuối)
    m_code, m_body = http_call("GET", "http://127.0.0.1:28108/metrics/")
    litellm_metric_lines = [ln for ln in m_body.splitlines() if ln.startswith("litellm_") and not ln.startswith("#")]
    record(
        "LiteLLM Prometheus /metrics/ endpoint",
        m_code == 200 and len(litellm_metric_lines) > 0,
        f"HTTP {m_code} | litellm_* metric series count={len(litellm_metric_lines)} | sample: {litellm_metric_lines[:3]}",
    )

    summary = f"\nSUMMARY: {len(logs) - 2 - len(failures)} passed, {len(failures)} failed."
    logs.append(summary)
    print(summary)

    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    sanitized = redact("\n\n".join(logs) + "\n", secrets_to_scrub)
    EVIDENCE_FILE.write_text(sanitized, encoding="utf-8")
    print(f"[verify] Đã lưu bằng chứng (đã che bí mật) tại: {EVIDENCE_FILE}")

    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
