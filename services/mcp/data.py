"""mcp-data: 5 tool CHỈ ĐỌC. CRM/ERP đọc Postgres, Gold/lineage đọc qua API pipeline."""
import os
import re

import httpx
from mcp.server.fastmcp import Context

from common import authorize, make_server, sql

SERVER = "mcp-data"
mcp = make_server(SERVER)
ACCOUNT_RE = re.compile(r"^C-\d+$")

DATASETS = {
    "crm.accounts": "Khách hàng: id (C-xxxx), display_name, region, segment (sme|mid|enterprise), status, credit_vnd (hạn mức), updated_at.",
    "erp.orders": "Đơn hàng: id (O-...), account_id, amount_vnd, status (draft|confirmed|paid), updated_at.",
    "erp.credit_requests": "Yêu cầu nâng hạn mức: id (R-...), account_id, requested_vnd, reason, status (submitted|approved|rejected).",
    "gold.account_facts": "Gold mỗi khách: hạn mức, số đơn xác nhận, tổng giá trị xác nhận, số yêu cầu mở; kèm gold_version.",
    "gold.region_summary": "Gold tổng hợp theo vùng; kèm gold_version.",
}


def _limit(value: int | None, default: int, cap: int) -> int:
    return max(1, min(int(value or default), cap))


def _check_account(account_id: str | None) -> None:
    if account_id is not None and not ACCOUNT_RE.match(account_id):
        raise ValueError("account_id phải có dạng C-<số>, ví dụ C-1001")


async def _pipeline(path: str, **params) -> dict | list:
    async with httpx.AsyncClient(
        base_url=os.environ.get("PIPELINE_URL", "http://pipeline:8000"),
        headers={"Authorization": f"Bearer {os.environ['PIPELINE_TOKEN']}"},
        timeout=15,
    ) as client:
        r = await client.get(path, params={k: v for k, v in params.items() if v is not None})
        r.raise_for_status()
        return r.json()


async def _select(table: str, filters: dict, limit: int) -> dict:
    # tên cột là hằng trong code, giá trị luôn đi qua tham số
    where = [f"{col} = %s" for col, v in filters.items() if v is not None]
    params = tuple(v for v in filters.values() if v is not None)
    q = f"SELECT * FROM {table}" + (f" WHERE {' AND '.join(where)}" if where else "") + " ORDER BY id LIMIT %s"
    rows = await sql(q, params + (limit,))
    return {"table": table, "count": len(rows), "rows": rows}


@mcp.tool()
async def describe_dataset(ctx: Context, name: str | None = None) -> dict:
    """Mô tả các bộ dữ liệu có thể hỏi (cột, ý nghĩa) và version/số dòng các bảng Delta.
    Dùng khi cần biết dữ liệu nào tồn tại trước khi truy vấn. name: tên dataset (vd. "crm.accounts"), bỏ trống = tất cả.
    Quyền: mọi vai trò."""
    authorize(ctx, SERVER, "describe_dataset")
    if name and name not in DATASETS:
        raise ValueError(f"dataset lạ: {name}. Có: {', '.join(DATASETS)}")
    datasets = {k: v for k, v in DATASETS.items() if not name or k == name}
    try:
        tables = await _pipeline("/tables")
    except httpx.HTTPError as e:  # pipeline chưa lên: vẫn trả mô tả tĩnh
        tables = {"error": f"pipeline chưa sẵn sàng: {type(e).__name__}"}
    return {"datasets": datasets, "delta_tables": tables}


@mcp.tool()
async def read_crm(
    ctx: Context,
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int | None = 20,
) -> dict:
    """Đọc khách hàng trong CRM (nguồn sống, không phải Gold): tên, vùng, phân khúc, trạng thái, hạn mức credit_vnd.
    Dùng khi hỏi hạn mức hoặc thông tin một khách. account_id dạng C-<số>; region/segment để lọc; limit 1..200.
    Quyền: viewer, analyst, admin."""
    authorize(ctx, SERVER, "read_crm")
    _check_account(account_id)
    return await _select(
        "crm.accounts", {"id": account_id, "region": region, "segment": segment}, _limit(limit, 20, 200)
    )


@mcp.tool()
async def read_erp(
    ctx: Context,
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int | None = 20,
) -> dict:
    """Đọc ERP: đơn hàng (kind="orders") hoặc yêu cầu nâng hạn mức (kind="credit_requests") của khách.
    account_id dạng C-<số>; status để lọc; limit 1..200. KHÔNG dùng để kiểm tra trước khi tạo lại yêu cầu hạn mức.
    Quyền: analyst, admin (viewer bị từ chối)."""
    authorize(ctx, SERVER, "read_erp")
    _check_account(account_id)
    tables = {"orders": "erp.orders", "credit_requests": "erp.credit_requests"}
    if kind not in tables:
        raise ValueError("kind phải là orders hoặc credit_requests")
    return await _select(tables[kind], {"account_id": account_id, "status": status}, _limit(limit, 20, 200))


@mcp.tool()
async def query_gold(ctx: Context, view: str = "account_facts", account_id: str | None = None) -> dict:
    """Đọc lakehouse Gold đã công bố: view="account_facts" (cần account_id: hạn mức, số đơn xác nhận, doanh thu xác nhận, yêu cầu mở)
    hoặc view="region_summary" (theo vùng). Luôn kèm gold_version: phải nêu gold_version khi trích số.
    Quyền: viewer, analyst, admin."""
    authorize(ctx, SERVER, "query_gold")
    _check_account(account_id)
    if view == "account_facts":
        if not account_id:
            raise ValueError("account_facts cần account_id")
        result = await _pipeline(f"/facts/{account_id}")
    elif view == "region_summary":
        result = await _pipeline("/gold/region_summary")
    else:
        raise ValueError("view phải là account_facts hoặc region_summary")
    if isinstance(result, dict) and "gold_version" in result:
        return result
    publication = await _pipeline("/publication")
    return {"gold_version": publication.get("gold_version"), "data": result}


@mcp.tool()
async def get_lineage(ctx: Context, limit: int = 20) -> dict:
    """Xem lineage (OpenLineage) các bước pipeline gần nhất: bước, trạng thái, rowCount, thời điểm.
    Dùng khi hỏi dữ liệu lấy từ đâu/phiên bản nào. limit 1..100. Quyền: viewer, analyst, admin."""
    authorize(ctx, SERVER, "get_lineage")
    return {"events": await _pipeline("/lineage/events", limit=_limit(limit, 20, 100))}


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
