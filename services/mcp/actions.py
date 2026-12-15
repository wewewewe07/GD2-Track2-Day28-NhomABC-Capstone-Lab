"""mcp-actions: tool GHI duy nhất, idempotent theo idempotency_key."""
import hashlib
import re

from mcp.server.fastmcp import Context

from common import authorize, make_server, sql

SERVER = "mcp-actions"
mcp = make_server(SERVER)
ACCOUNT_RE = re.compile(r"^C-\d+$")
MAX_VND = 5_000_000_000


def request_id(idempotency_key: str) -> str:
    """R-<10 chữ số> suy ra từ key: cùng key -> cùng mã; không đụng dải mã nhỏ của dữ liệu mẫu."""
    n = int(hashlib.sha256(idempotency_key.encode()).hexdigest()[:12], 16)
    return f"R-{1_000_000_000 + n % 9_000_000_000}"


def validate(account_id: str, requested_vnd: int, reason: str, idempotency_key: str) -> None:
    if not ACCOUNT_RE.match(account_id or ""):
        raise ValueError("account_id phải có dạng C-<số>")
    if isinstance(requested_vnd, bool) or not isinstance(requested_vnd, int) or not 0 < requested_vnd <= MAX_VND:
        raise ValueError("requested_vnd phải là số nguyên trong (0, 5.000.000.000]")
    if not reason or not reason.strip() or len(reason) > 500:
        raise ValueError("reason bắt buộc, tối đa 500 ký tự")
    if not 8 <= len(idempotency_key or "") <= 80:
        raise ValueError("idempotency_key phải dài 8-80 ký tự")


@mcp.tool()
async def create_credit_request(
    ctx: Context, account_id: str, requested_vnd: int, reason: str, idempotency_key: str
) -> dict:
    """Tạo yêu cầu nâng hạn mức (trạng thái submitted) trong ERP. Idempotent: cùng idempotency_key -> cùng request_id, không tạo dòng mới.
    account_id dạng C-<số> phải tồn tại; 0 < requested_vnd <= 5.000.000.000; reason bắt buộc; idempotency_key 8-80 ký tự.
    Quyền: analyst, admin. Chỉ được gọi sau khi người có quyền đã duyệt."""
    authorize(ctx, SERVER, "create_credit_request")
    validate(account_id, requested_vnd, reason, idempotency_key)
    if not await sql("SELECT 1 FROM crm.accounts WHERE id = %s", (account_id,)):
        raise ValueError(f"khách hàng {account_id} không tồn tại")
    rid = request_id(idempotency_key)
    inserted = await sql(
        """INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
           VALUES (%s, %s, %s, %s, 'submitted', %s, now())
           ON CONFLICT DO NOTHING RETURNING id, status""",
        (rid, account_id, requested_vnd, reason.strip(), idempotency_key),
    )
    if inserted:
        return {"request_id": rid, "status": "submitted", "created": True, "idempotent_replay": False}
    existing = await sql(
        "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s", (idempotency_key,)
    )
    if not existing:
        raise RuntimeError("trùng mã yêu cầu với key khác; thử lại với idempotency_key khác")
    return {"request_id": existing[0]["id"], "status": existing[0]["status"], "created": False, "idempotent_replay": True}


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
