"""sandbox-runner (nội bộ, không publish cổng): chạy Python lạ trong container tạm, cứng hóa, không mạng.

Người gọi chỉ gửi mã nguồn: KHÔNG chọn được image, mount, mạng hay runtime.
Rủi ro đã biết: runner mount docker.sock, ai chiếm được runner là điều khiển được Docker host (ghi vào báo cáo).
"""
import hmac
import os
import time

import docker
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

RUNS = Counter("day28_sandbox_runs_total", "Lượt chạy sandbox", ["outcome"])
IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
TIMEOUT = int(os.environ.get("SANDBOX_TIMEOUT", "10"))

app = FastAPI(title="sandbox-runner")
client = docker.from_env()
# gVisor nếu Docker host có (Linux); Docker Desktop macOS/Windows không có -> runc + đủ cờ cứng hóa bên dưới
RUNTIME = "runsc" if "runsc" in client.info().get("Runtimes", {}) else "runc"


class RunIn(BaseModel):
    code: str = Field(min_length=1, max_length=8000)


def require_token(authorization: str | None = Header(default=None)) -> None:
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not hmac.compare_digest(token.encode(), os.environ["SANDBOX_TOKEN"].encode()):
        raise HTTPException(401, "cần bearer SANDBOX_TOKEN")


def run(code: str) -> dict:
    try:
        client.images.get(IMAGE)
    except docker.errors.ImageNotFound:
        client.images.pull(IMAGE)
    started = time.perf_counter()
    container = client.containers.create(
        IMAGE,
        ["python", "-I", "-c", code],
        runtime=RUNTIME,
        network_mode="none",
        read_only=True,
        cap_drop=["ALL"],
        security_opt=["no-new-privileges"],
        user="65534:65534",
        pids_limit=64,
        mem_limit="128m",
        memswap_limit="128m",
        nano_cpus=500_000_000,
        tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m"},
        labels={"vin-day28": "sandbox"},
    )
    timed_out = False
    try:
        container.start()
        try:
            exit_code = container.wait(timeout=TIMEOUT)["StatusCode"]
        except Exception:  # quá hạn (requests ReadTimeout/ConnectionError)
            timed_out = True
            container.kill()
            container.wait(timeout=10)
            exit_code = 137
        container.reload()
        result = {
            "exit_code": exit_code,
            "timed_out": timed_out,
            "stdout": container.logs(stdout=True, stderr=False).decode(errors="replace")[:4000],
            "stderr": container.logs(stdout=False, stderr=True).decode(errors="replace")[:2000],
            "oom_killed": bool(container.attrs["State"].get("OOMKilled")),
            "runtime": container.attrs["HostConfig"].get("Runtime") or RUNTIME,
            "seconds": round(time.perf_counter() - started, 3),
        }
    finally:
        container.remove(force=True)
    RUNS.labels("timeout" if timed_out else "ok" if exit_code == 0 else "error").inc()
    return result


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/run", dependencies=[Depends(require_token)])
def run_code(body: RunIn):
    return run(body.code)


@app.get("/probe", dependencies=[Depends(require_token)])
def probe():
    result = run("import platform; print(platform.release())")
    return {"kernel": result["stdout"].strip(), "runtime": result["runtime"]}
