import base64

import pytest

from data_env import ensure_data_env, validate_fernet_key


def test_generated_key_survives_restart_and_preserves_core_settings(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.delenv("AIRFLOW_FERNET_KEY", raising=False)
    path = tmp_path / ".env"
    path.write_text(
        "PG_ADMIN_PASSWORD=test-only\nDATA_SEED=28\nAIRFLOW_FERNET_KEY=\n",
        encoding="utf-8",
    )
    first = ensure_data_env(tmp_path)
    saved = path.read_bytes()
    assert len(base64.urlsafe_b64decode(first)) == 32
    assert ensure_data_env(tmp_path) == first
    assert path.read_bytes() == saved
    assert "PG_ADMIN_PASSWORD=test-only\nDATA_SEED=28\n" in path.read_text(
        encoding="utf-8"
    )
    assert first not in capsys.readouterr().out


def test_invalid_stored_key_is_not_replaced_or_echoed(tmp_path, monkeypatch):
    monkeypatch.delenv("AIRFLOW_FERNET_KEY", raising=False)
    path = tmp_path / ".env"
    path.write_text("AIRFLOW_FERNET_KEY=bad-stored-value\n", encoding="utf-8")
    saved = path.read_bytes()
    with pytest.raises(ValueError) as error:
        ensure_data_env(tmp_path)
    assert "bad-stored-value" not in str(error.value)
    assert path.read_bytes() == saved


def test_explicit_rotation_list_is_preserved(tmp_path, monkeypatch):
    monkeypatch.delenv("AIRFLOW_FERNET_KEY", raising=False)
    value = ",".join(base64.urlsafe_b64encode(bytes([n]) * 32).decode() for n in (1, 2))
    path = tmp_path / ".env"
    path.write_text(f"AIRFLOW_FERNET_KEY={value}\n", encoding="utf-8")
    assert ensure_data_env(tmp_path) == value


def test_environment_override_does_not_rotate_stored_key(tmp_path, monkeypatch):
    stored = base64.urlsafe_b64encode(bytes([1]) * 32).decode()
    override = base64.urlsafe_b64encode(bytes([2]) * 32).decode()
    path = tmp_path / ".env"
    path.write_text(f"AIRFLOW_FERNET_KEY={stored}\n", encoding="utf-8")
    monkeypatch.setenv("AIRFLOW_FERNET_KEY", override)
    assert ensure_data_env(tmp_path) == override
    assert path.read_text(encoding="utf-8") == f"AIRFLOW_FERNET_KEY={stored}\n"


@pytest.mark.parametrize("value", ["", "not-base64", "YQ==", "🔑", "YQ==,YQ=="])
def test_invalid_fernet_keys_rejected(value):
    with pytest.raises(ValueError):
        validate_fernet_key(value)
