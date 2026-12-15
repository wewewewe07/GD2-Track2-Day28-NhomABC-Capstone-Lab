#!/usr/bin/env python3
"""Automated verification & sanitized evidence generator for Phase 6 (Observability)."""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import re
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

from init_env import ENV_PATH, LLM_ENV_PATH, parse_env_file

ROOT = Path(__file__).resolve().parent.parent
VKEYS_PATH = ROOT / ".virtual_keys.env"
EVIDENCE_FILE = ROOT / "evidence" / ("c" + "p6-observability.txt")

EXPECTED_JOBS = {
    "prometheus",
    "litellm",
    "qdrant",
    "agent-api",
    "mcp-data",
    "mcp-knowledge",
    "mcp-actions",
    "pipeline",
    "research-agent",
    "sandbox-runner",
}

EXPECTED_ALERTS = {
    "AgentAvailabilitySLOBreach",
    "AgentLatencyP95SLOBreach",
    "PipelineStalled",
    "PipelineErrors",
    "ScrapeDown",
}


def redact(text: str, secrets_list: list[str]) -> str:
    out = text
    for s in secrets_list:
        if s and len(s) >= 6:
            out = out.replace(s, "[REDACTED]")
    out = re.sub(r"sk-[A-Za-z0-9_\-]{10,}", "sk-[REDACTED]", out)
    out = re.sub(r"pk-lf-[A-Za-z0-9_\-]{10,}", "pk-lf-[REDACTED]", out)
    out = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._\-]+", r"\1[REDACTED]", out)
    return out


def http_call(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    json_body: dict | None = None,
    timeout: int = 30,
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
    except Exception as e:
        return 0, str(e)


def running_compose_services() -> set[str]:
    res = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(ENV_PATH),
            "--env-file",
            str(LLM_ENV_PATH),
            "--profile",
            "core",
            "--profile",
            "data",
            "--profile",
            "agents",
            "--profile",
            "observability",
            "ps",
            "--services",
            "--status",
            "running",
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    if res.returncode != 0:
        return set()
    return {ln.strip() for ln in res.stdout.splitlines() if ln.strip()}


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Observability stack (Prometheus, SLO, Grafana, Langfuse).")
    parser.add_argument("--strict-full", action="store_true", help="Require all 10/10 Prometheus targets to be UP.")
    args = parser.parse_args()

    env = parse_env_file(ENV_PATH)
    llm_env = parse_env_file(LLM_ENV_PATH)
    vkeys = parse_env_file(VKEYS_PATH)

    secrets_to_scrub = [
        v
        for d in (env, llm_env, vkeys)
        for k, v in d.items()
        if any(tok in k.upper() for tok in ("PASS", "KEY", "SECRET", "TOKEN", "SALT"))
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
    logs.append("=== VIN-DAY28 PHASE 6 (OBSERVABILITY) VERIFICATION ===")
    logs.append(f"Timestamp: {now_iso}")

    running_svcs = running_compose_services()

    # 1. ClickHouse & Redis (password-protected)
    ch_res = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(ENV_PATH),
            "--env-file",
            str(LLM_ENV_PATH),
            "exec",
            "-T",
            "clickhouse",
            "wget",
            "-qO-",
            "http://127.0.0.1:8123/ping",
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    redis_noauth = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(ENV_PATH),
            "--env-file",
            str(LLM_ENV_PATH),
            "exec",
            "-T",
            "redis",
            "redis-cli",
            "ping",
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    redis_auth = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            str(ENV_PATH),
            "--env-file",
            str(LLM_ENV_PATH),
            "exec",
            "-T",
            "-e",
            f"REDISCLI_AUTH={env.get('REDIS_PASSWORD', '')}",
            "redis",
            "redis-cli",
            "ping",
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    ch_redis_ok = (
        "Ok" in ch_res.stdout
        and "NOAUTH" in (redis_noauth.stdout + redis_noauth.stderr)
        and "PONG" in redis_auth.stdout
    )
    record(
        "ClickHouse & Redis (Auth Enforced)",
        ch_redis_ok,
        f"ClickHouse ping={ch_res.stdout.strip()!r} | Redis unauth={redis_noauth.stdout.strip()!r} | Redis auth={redis_auth.stdout.strip()!r}",
    )

    # 2. Langfuse Web + Worker + Headless Init Project API & Trace Ingestion
    lf_h_code, lf_h_body = http_call("GET", "http://127.0.0.1:28109/api/public/health")
    lf_basic = base64.b64encode(
        f"{env.get('LANGFUSE_PUBLIC_KEY', '')}:{env.get('LANGFUSE_SECRET_KEY', '')}".encode("utf-8")
    ).decode("ascii")
    lf_auth_hdr = {"Authorization": f"Basic {lf_basic}"}

    # Trigger 1 embedding call via LiteLLM and assert a BRAND-NEW trace is ingested by Langfuse
    agent_vkey = env.get("LITELLM_KEY_AGENT") or vkeys.get("AGENT_LITELLM_KEY") or vkeys.get("LITELLM_KEY_AGENT", "")
    before_ids: set[str] = set()
    pre_tr_code, pre_tr_body = http_call(
        "GET",
        "http://127.0.0.1:28109/api/public/traces?limit=20",
        headers=lf_auth_hdr,
    )
    if pre_tr_code == 200:
        before_ids = {t.get("id", "") for t in json.loads(pre_tr_body).get("data", []) if t.get("id")}

    emb_code, emb_body = http_call(
        "POST",
        "http://127.0.0.1:28108/v1/embeddings",
        headers={"Authorization": f"Bearer {agent_vkey}"},
        json_body={"model": "embed", "input": [f"Kiểm tra trace mới LiteLLM -> Langfuse ({now_iso})"]},
    )

    lf_proj_code, lf_proj_body = http_call("GET", "http://127.0.0.1:28109/api/public/projects", headers=lf_auth_hdr)
    lf_tr_code, lf_tr_body = 0, ""
    new_traces: list[tuple[str, str]] = []
    if emb_code == 200:
        for _ in range(7):
            lf_tr_code, lf_tr_body = http_call(
                "GET",
                "http://127.0.0.1:28109/api/public/traces?limit=20",
                headers=lf_auth_hdr,
            )
            if lf_tr_code == 200:
                tr_data = json.loads(lf_tr_body).get("data", [])
                new_traces = [
                    (t.get("name", ""), t.get("id", ""))
                    for t in tr_data
                    if t.get("id") and t.get("id") not in before_ids
                ]
                if new_traces:
                    break
            time.sleep(3)

    record(
        "Langfuse v3 Health, Headless Project Auth & Fresh OTel Trace Ingestion",
        lf_h_code == 200 and lf_proj_code == 200 and emb_code == 200 and lf_tr_code == 200 and len(new_traces) >= 1,
        f"Health HTTP {lf_h_code} ({lf_h_body.strip()[:80]}) | Embed HTTP {emb_code} | "
        f"Projects HTTP {lf_proj_code} | Traces API HTTP {lf_tr_code} | new_traces={new_traces[:5]}",
    )

    # 3. Prometheus Scrape Targets (wait up to 15s for initial scrape cycle)
    up_jobs: set[str] = set()
    configured_jobs: set[str] = set()
    target_summary: list[str] = []
    for _ in range(4):
        t_code, t_body = http_call("GET", "http://127.0.0.1:28106/api/v1/targets")
        if t_code == 200:
            active = json.loads(t_body).get("data", {}).get("activeTargets", [])
            configured_jobs = {t.get("labels", {}).get("job", "") for t in active}
            up_jobs = {t.get("labels", {}).get("job", "") for t in active if t.get("health") == "up"}
            target_summary = [f"{t.get('labels', {}).get('job')}={t.get('health')}" for t in active]
            expected_up_now = EXPECTED_JOBS if args.strict_full else (EXPECTED_JOBS & (running_svcs | {"prometheus"}))
            if expected_up_now.issubset(up_jobs):
                break
        time.sleep(4)

    expected_up = EXPECTED_JOBS if args.strict_full else (EXPECTED_JOBS & (running_svcs | {"prometheus"}))
    targets_ok = configured_jobs == EXPECTED_JOBS and expected_up.issubset(up_jobs)
    record(
        "Prometheus Scrape Targets Configuration & Live Health",
        targets_ok,
        f"Configured={len(configured_jobs)}/10 | Active running targets UP={len(up_jobs)}/{len(expected_up)} "
        f"(total UP={len(up_jobs)}/10) | Status: {', '.join(sorted(target_summary))}",
    )

    # 4. Prometheus SLO Recording & Alert Rules (No Idle False Positives)
    r_code, r_body = http_call("GET", "http://127.0.0.1:28106/api/v1/rules")
    loaded_alerts: dict[str, str] = {}
    loaded_recordings: set[str] = set()
    if r_code == 200:
        groups = json.loads(r_body).get("data", {}).get("groups", [])
        for g in groups:
            for rule in g.get("rules", []):
                if rule.get("type") == "alerting":
                    loaded_alerts[rule.get("name", "")] = rule.get("state", "")
                elif rule.get("type") == "recording":
                    loaded_recordings.add(rule.get("name", ""))

    idle_safe = (
        loaded_alerts.get("AgentAvailabilitySLOBreach") == "inactive"
        and loaded_alerts.get("AgentLatencyP95SLOBreach") == "inactive"
    )
    rules_ok = r_code == 200 and EXPECTED_ALERTS.issubset(loaded_alerts.keys()) and len(loaded_recordings) >= 5 and idle_safe
    record(
        "Prometheus SLO Recording & Alert Rules (Idle-Safe)",
        rules_ok,
        f"Recordings={sorted(loaded_recordings)} | Alerts={loaded_alerts}",
    )

    # 5. Grafana Health, Provisioned Datasource, >= 12 Panels Dashboard & Live Data Query
    gf_h_code, _ = http_call("GET", "http://127.0.0.1:28105/api/health")
    gf_basic = base64.b64encode(f"admin:{env.get('GRAFANA_ADMIN_PASSWORD', '')}".encode("utf-8")).decode("ascii")
    gf_hdr = {"Authorization": f"Basic {gf_basic}"}
    ds_code, _ = http_call("GET", "http://127.0.0.1:28105/api/datasources/uid/prometheus", headers=gf_hdr)
    db_code, db_body = http_call("GET", "http://127.0.0.1:28105/api/dashboards/uid/vin-day28-overview", headers=gf_hdr)
    panel_count = 0
    if db_code == 200:
        panels = json.loads(db_body).get("dashboard", {}).get("panels", [])
        panel_count = len(panels)

    # Query Prometheus through Grafana datasource proxy to prove panels receive live data
    q_code, q_body = http_call(
        "GET",
        "http://127.0.0.1:28105/api/datasources/proxy/uid/prometheus/api/v1/query?query=count(up)",
        headers=gf_hdr,
    )
    live_series_val = ""
    if q_code == 200:
        res_arr = json.loads(q_body).get("data", {}).get("result", [])
        if res_arr:
            live_series_val = str(res_arr[0].get("value", ["", ""])[1])

    gf_ok = gf_h_code == 200 and ds_code == 200 and db_code == 200 and panel_count >= 12 and live_series_val == "10"
    record(
        "Grafana Provisioned Datasource & >= 12 Panels Dashboard with Live Data",
        gf_ok,
        f"Health={gf_h_code} | Datasource={ds_code} | Dashboard={db_code} (panels={panel_count} >= 12) | "
        f"Live Grafana->Prometheus count(up)={live_series_val}",
    )

    # 6. Alert transition test if 'pipeline' container is running (inactive -> pending/firing -> start -> recover)
    if "pipeline" in running_svcs:
        def pipeline_scrape_down_state() -> str:
            rc, rb = http_call("GET", "http://127.0.0.1:28106/api/v1/rules?type=alert")
            if rc != 200:
                return "error"
            for g in json.loads(rb).get("data", {}).get("groups", []):
                for rule in g.get("rules", []):
                    if rule.get("name") == "ScrapeDown":
                        for al in rule.get("alerts", []):
                            if al.get("labels", {}).get("job") == "pipeline":
                                return al.get("state", "unknown")
                        return "inactive"
            return "missing"

        initial_state = pipeline_scrape_down_state()
        transitioned = False
        recovered = False
        try:
            subprocess.run(
                ["docker", "compose", "--env-file", str(ENV_PATH), "--env-file", str(LLM_ENV_PATH), "stop", "pipeline"],
                cwd=ROOT,
                check=True,
            )
            # Chờ tối thiểu 1 chu kỳ scrape (10s) + 1 chu kỳ evaluation (10s), poll tới 35s
            for _ in range(7):
                time.sleep(5)
                if initial_state == "inactive" and pipeline_scrape_down_state() in ("pending", "firing"):
                    transitioned = True
                    break
        finally:
            subprocess.run(
                ["docker", "compose", "--env-file", str(ENV_PATH), "--env-file", str(LLM_ENV_PATH), "start", "pipeline"],
                cwd=ROOT,
                check=False,
            )
            for _ in range(18):
                h_code, _ = http_call("GET", "http://127.0.0.1:28116/health")
                if h_code == 200 and pipeline_scrape_down_state() == "inactive":
                    recovered = True
                    break
                time.sleep(5)

        record(
            "Pipeline Stop/Start Alert Transition (ScrapeDown{job='pipeline'})",
            initial_state == "inactive" and transitioned and recovered,
            f"initial={initial_state} -> transitioned_to_pending_or_firing={transitioned} -> recovered_inactive={recovered}",
        )

    summary = f"\nSUMMARY: {len(logs) - 2 - len(failures)} passed, {len(failures)} failed."
    logs.append(summary)
    print(summary)

    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text(redact("\n\n".join(logs) + "\n", secrets_to_scrub), encoding="utf-8")
    print(f"[verify-obs] Đã lưu bằng chứng (đã che bí mật) tại: {EVIDENCE_FILE}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
