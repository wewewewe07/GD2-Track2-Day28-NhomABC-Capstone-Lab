"""sandbox-runner với Docker giả: cờ cứng hóa, timeout, luôn xóa container, giới hạn đồng thời, /probe không đếm metric."""
import importlib.util
import os
from pathlib import Path

import pytest
from fastapi import HTTPException

os.environ.setdefault("SANDBOX_TOKEN", "sandbox-test-token-012345")
_path = Path(__file__).resolve().parents[2] / "services" / "sandbox-runner" / "app.py"
_spec = importlib.util.spec_from_file_location("sandbox_app", _path)
sb = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sb)  # import không cần Docker daemon


class FakeContainer:
    def __init__(self, hang=False, fail_start=False):
        self.hang, self.fail_start, self.removed, self.killed = hang, fail_start, False, False
        self.attrs = {"State": {"OOMKilled": False}, "HostConfig": {"Runtime": "runc"}}

    def start(self):
        if self.fail_start:
            raise RuntimeError("start lỗi")

    def wait(self, timeout):
        if self.hang and not self.killed:
            raise TimeoutError("quá hạn")
        return {"StatusCode": 0}

    def kill(self):
        self.killed = True

    def reload(self):
        pass

    def logs(self, stdout, stderr):
        return b"ok\n" if stdout else b""

    def remove(self, force):
        self.removed = True


class FakeClient:
    def __init__(self, **container_kwargs):
        self.container = FakeContainer(**container_kwargs)
        self.create_kwargs = None
        self.containers = self

    def create(self, image, command, **kwargs):
        self.image, self.command, self.create_kwargs = image, command, kwargs
        return self.container


def _use(fake):
    sb.docker_state.update(client=fake, runtime="runc")
    return fake


def _count(outcome):
    return sb.RUNS.labels(outcome)._value.get()


def test_hardening_flags_and_cleanup():
    fake = _use(FakeClient())
    result = sb.run("print(1)")
    k = fake.create_kwargs
    assert fake.image == sb.IMAGE and fake.command == ["python", "-I", "-c", "print(1)"]
    assert k["network_mode"] == "none" and k["read_only"] and k["cap_drop"] == ["ALL"]
    assert k["security_opt"] == ["no-new-privileges"] and k["user"] == "65534:65534"
    assert k["mem_limit"] == k["memswap_limit"] and k["pids_limit"] > 0 and "noexec" in k["tmpfs"]["/tmp"]
    assert result["exit_code"] == 0 and result["stdout"] == "ok\n" and fake.container.removed


def test_timeout_kills_and_removes():
    fake = _use(FakeClient(hang=True))
    result = sb.run("while True: pass")
    assert result["timed_out"] and result["exit_code"] == 137
    assert fake.container.killed and fake.container.removed


def test_container_removed_even_when_start_fails():
    fake = _use(FakeClient(fail_start=True))
    with pytest.raises(RuntimeError):
        sb.run("print(1)")
    assert fake.container.removed


def test_busy_returns_429(monkeypatch):
    _use(FakeClient())
    monkeypatch.setattr(sb, "TIMEOUT", 0)
    for _ in range(4):
        sb.SLOTS.acquire()
    try:
        with pytest.raises(HTTPException) as e:
            sb.run("print(1)")
        assert e.value.status_code == 429
    finally:
        for _ in range(4):
            sb.SLOTS.release()


def test_probe_not_counted():
    _use(FakeClient())
    before = _count("ok")
    assert sb.probe()["runtime"] == "runc"
    assert _count("ok") == before
    sb.run("print(1)")
    assert _count("ok") == before + 1
