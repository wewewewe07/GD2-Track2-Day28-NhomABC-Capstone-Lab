import time

import jwt
import pytest

from actions import request_id, validate
from agent import idempotency_key, short_name, validate_credit
from auth import ISSUER, AuthError, allowed, bearer, issue, verify


def test_issue_verify_roundtrip():
    claims = verify(issue("analyst", "analyst"))
    assert claims["sub"] == "analyst" and claims["role"] == "analyst" and claims["iss"] == ISSUER


@pytest.mark.parametrize(
    "claims,algorithm",
    [
        ({"iss": ISSUER, "sub": "x", "role": "admin"}, "none"),  # alg none
        ({"iss": "other", "sub": "x", "role": "admin", "iat": 0, "exp": 2**40}, "HS256"),  # sai issuer
        ({"iss": ISSUER, "sub": "x", "role": "admin", "iat": 0}, "HS256"),  # thiếu exp
        ({"iss": ISSUER, "sub": "x", "role": "admin", "iat": 0, "exp": 1}, "HS256"),  # hết hạn
    ],
)
def test_verify_rejects_bad_tokens(claims, algorithm):
    import os

    key = None if algorithm == "none" else os.environ["JWT_SECRET"]
    with pytest.raises(AuthError):
        verify(jwt.encode(claims, key, algorithm=algorithm))


def test_unknown_role_forbidden():
    import os

    token = jwt.encode(
        {"iss": ISSUER, "sub": "x", "role": "root", "iat": int(time.time()), "exp": int(time.time()) + 60},
        os.environ["JWT_SECRET"],
        algorithm="HS256",
    )
    with pytest.raises(AuthError) as e:
        verify(token)
    assert e.value.status == 403


def test_bearer_header():
    assert bearer("Bearer abc") == "abc"
    with pytest.raises(AuthError):
        bearer(None)


def test_permission_matrix():
    assert not allowed("read_erp", "viewer")
    assert not allowed("create_credit_request", "viewer")
    assert not allowed("ask_research_agent", "viewer")
    assert allowed("read_crm", "viewer") and allowed("run_python", "viewer")
    assert allowed("create_credit_request", "analyst")
    assert allowed("search_documents", "research") and not allowed("read_crm", "research")


def test_request_id_deterministic():
    a = request_id("ck-abcdef12")
    assert a == request_id("ck-abcdef12") and a != request_id("ck-abcdef13")
    assert a.startswith("R-") and len(a) == 12 and a[2:].isdigit()


@pytest.mark.parametrize(
    "args",
    [
        ("1001", 100, "lý do", "key-12345"),
        ("C-1001", 0, "lý do", "key-12345"),
        ("C-1001", 5_000_000_001, "lý do", "key-12345"),
        ("C-1001", 100, "  ", "key-12345"),
        ("C-1001", 100, "lý do", "short"),
    ],
)
def test_actions_validate_rejects(args):
    with pytest.raises(ValueError):
        validate(*args)


def test_idempotency_key_stable_by_intent():
    k = idempotency_key("analyst:t1", "C-1001", 100_000_000, "Mở rộng  đơn hàng")
    assert k == idempotency_key("analyst:t1", "C-1001", 100_000_000, " mở rộng đơn hàng ")
    assert k != idempotency_key("analyst:t2", "C-1001", 100_000_000, "Mở rộng đơn hàng")
    assert 8 <= len(k) <= 80


def test_validate_credit_and_short_name():
    assert validate_credit("N/A", 0, "x")
    assert validate_credit("C-1001", 100, "N/A")
    assert validate_credit("C-1001", 100, "tăng trưởng") is None
    assert short_name("mcp_data-read_crm") == "read_crm" and short_name("read_crm") == "read_crm"
