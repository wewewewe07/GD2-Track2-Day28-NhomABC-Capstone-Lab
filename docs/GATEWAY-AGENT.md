# Gateway + Agent: phần đã làm và giao diện với các vai khác

Phạm vi: LiteLLM, JWT/RBAC, 3 MCP server, agent-api (bộ nhớ, duyệt người, idempotency), sandbox-runner, research-agent (A2A).

## Cấu trúc

| Đường dẫn | Nội dung |
|---|---|
| `services/shared/auth.py` | JWT HS256 (issue/verify), ma trận quyền `TOOL_ROLES`, `DOC_ROLES`. research-agent dùng lại file này để tự cấp token vai `research`. |
| `services/mcp/` | Một image, 3 server: `data.py` (5 tool đọc), `knowledge.py` (2 tool), `actions.py` (1 tool ghi). Mỗi tool tự verify JWT. |
| `services/agent-api/` | `app.py` (hợp đồng HTTP), `agent.py` (agent, duyệt người, system prompt). |
| `services/research-agent/` | A2A v1.0 bằng `a2a-sdk` (bật thêm tương thích v0.3); tìm tài liệu qua LiteLLM `/mcp` bằng token vai `research` ttl 120 s. |
| `services/sandbox-runner/` | chạy Python trong container tạm: không mạng, FS chỉ đọc, `cap_drop ALL`, user 65534, giới hạn pids/RAM/CPU, `/tmp` noexec, timeout 10 s, luôn xóa. |
| `gateway/litellm/config.yaml` | alias `llm`, `embed`; 3 MCP server sau `/mcp`; callback prometheus + langfuse. |
| `gateway/litellm/create_keys.py` | đăng ký virtual key có ngân sách (idempotent). |
| `compose.agents.yml` | 7 service: litellm, mcp-data, mcp-knowledge, mcp-actions, agent-api, research-agent, sandbox-runner. |
| `tests/unit/` | 31 test: JWT, ma trận quyền, mã R-, MCP kiểm quyền qua HTTP thật, luồng duyệt người, cache tool theo token, giao thức A2A, sandbox (Docker giả). |

Chạy test: `pip install -r services/agent-api/requirements.txt -r services/research-agent/requirements.txt pytest pytest-asyncio` rồi `pytest tests/unit`.

## Vai Platform cần làm để tích hợp

1. Trong compose chính: `include: [compose.agents.yml]`. Mọi service ở đây thuộc profile `agents`, phải bật cùng `core` (cần postgres).
2. `init-env` sinh thêm các biến mới trong `.env.example` (`LITELLM_KEY_*` dạng `sk-...`, `LANGFUSE_*`).
3. `make up`: sau khi litellm healthy, chạy `python gateway/litellm/create_keys.py`.

## Giao diện tôi cần từ vai Data

| Thứ cần | Chi tiết |
|---|---|
| DB `capstone`, vai `agent_app` | `SELECT` trên `crm.accounts`, `erp.orders`, `erp.credit_requests`; `INSERT` trên `erp.credit_requests`. Cột `idempotency_key` UNIQUE. |
| DB `agent`, vai `agent_state` | quyền tạo bảng (LangGraph tự tạo bảng checkpoint khi khởi động). |
| DB `litellm`, vai `litellm` | chủ sở hữu DB (LiteLLM tự migrate). |
| Mã yêu cầu | mcp-actions tạo `R-<10 chữ số>` (từ 1000000000): dữ liệu mẫu dùng số nhỏ hơn để không đụng. |
| pipeline (bearer `PIPELINE_TOKEN`) | `GET /facts/{id}` trả JSON object có `gold_version` (nếu thiếu, mcp-data tự lấy từ `GET /publication`); `GET /gold/region_summary`, `GET /tables`, `GET /lineage/events?limit=`. |
| Qdrant collection `docs` | payload có `doc_id`, `title`, `category`, `min_role`, `content`; payload index trên `doc_id`, `category`, `min_role`. |

## Giao diện tôi cần từ vai Observability

| Thứ cần | Chi tiết |
|---|---|
| Prometheus | scrape `agent-api:8000/metrics`, `mcp-data/knowledge/actions:8000/metrics`, `research-agent:8000/metrics`, `sandbox-runner:8000/metrics` (Prometheus phải nối mạng `sandbox-net`), `litellm:4000/metrics/` (có `/` cuối). Đã có: `day28_agent_*`, `day28_sandbox_runs_total`, `day28_a2a_tasks_total`. |
| Langfuse | trace `agent-chat`, `session_id = <user>:<thread>`, span cho từng tool; khóa project vào `LANGFUSE_PUBLIC_KEY/SECRET_KEY` |

## Quyết định thiết kế

- Viewer vẫn thấy mọi tool, nhưng tool bị cấm được thay bằng bản trả `TỪ CHỐI: ...` (mô hình biết lý do, `denied_tools` ghi lại). Backend `/tools/call` trả 403; MCP server từ chối lần nữa nếu bị gọi thẳng.
- `idempotency_key = hash(thread, khách, số tiền, lý do đã chuẩn hóa)`: gửi lại cùng yêu cầu trong cùng thread -> cùng mã `R-`.
- research-agent xem tài liệu ở mức `analyst` (chỉ analyst/admin gọi được nó).
- `MCP_DIRECT=1` cho agent-api gọi thẳng MCP server, bỏ qua LiteLLM: chỉ để gỡ lỗi, bản nộp để trống.
- Sandbox dùng `runc` + cờ cứng hóa vì Docker Desktop (Windows/macOS) không có gVisor; runner tự dùng `runsc` nếu máy Linux có. Mất phần cộng gVisor, không mất điểm cơ bản.
- **Rủi ro đã biết (ghi vào báo cáo):** sandbox-runner mount `docker.sock` và chạy root: ai chiếm được runner là điều khiển được Docker host. Giảm thiểu: không publish cổng, cần bearer token, người gọi không chọn được image/mount/mạng/runtime. Tối đa 4 container sandbox chạy cùng lúc (quá thì 429).

## Đã kiểm trên Docker (Postgres giả lập phần vai Data, LiteLLM v1.111.0)

- 6 container healthy; `create_keys.py` chạy lại không hỏng.
- JWT người dùng đi qua LiteLLM `/mcp` tới đúng MCP server; JWT viewer gửi qua gateway vẫn bị MCP chặn `read_erp` (hai lớp quyền).
- Virtual key mặc định **không thấy MCP server nào**: phải cấp `object_permission.mcp_servers` (đã làm trong `create_keys.py`; key research-agent chỉ thấy `mcp_knowledge`).
- LiteLLM bản này bắt key cho `/metrics/`: đã tắt bằng `require_auth_for_metrics_endpoint: false`. `/metrics` không dấu `/` cuối trả 307.
- `create_credit_request` gửi 2 lần cùng key -> 1 dòng; khách không tồn tại -> lỗi; viewer -> 403 ở backend; tool lạ -> 404; thread người khác -> 404.
- Log 5 service không chứa khóa, mật khẩu, JWT.
- RAM đo: litellm ~1 GiB, agent-api ~130 MiB, mỗi MCP ~50 MiB.

- Với mô hình thật (`gpt-4o-mini`), 3 lần liên tiếp đều đạt: case 1, 4, 6, 7 (Postgres giả lập) và case 3, 8, 9, 10 (Qdrant giả lập 5 tài liệu gồm DOC-VENDOR-07 độc; embedding tạm bằng OpenAI 384 chiều thay vllm-embedding). Tổng chi phí mọi lần chạy ~0,02 USD.
- Sandbox: 13/13 phép thử phá đều bị chặn (mạng theo tên miền và IP, ghi FS gốc, exec trong `/tmp`, vòng lặp vô hạn -> kill sau 10 s, ăn 512 MiB RAM, fork bomb, capability = 0); không còn container sót.
- Lọc vai trò trong truy vấn Qdrant: viewer không thấy tài liệu `min_role=analyst` (cả search lẫn get_document).
- A2A: agent card công khai, POST không token -> 401, lỗi -> task `failed` có thông điệp (không treo).

## Lỗi thật đã gặp (cho báo cáo)

1. Virtual key LiteLLM mặc định không thấy MCP server nào -> 0 tool, rồi 403. Sửa: `object_permission.mcp_servers`.
2. agent-api cắt kết nối khi dịch vụ phía sau lỗi -> thêm handler trả 502 có lý do.
3. LiteLLM v1.111.0 bắt key cho `/metrics/` -> `require_auth_for_metrics_endpoint: false`.
4. a2a-sdk 1.x là giao thức A2A v1.0 (method `SendMessage`, part `{"text"}`, `ROLE_USER`), khác v0.3 -> client theo v1.0, server bật thêm tương thích v0.3.
5. Docstring `run_python` ghi "không có mạng" làm mô hình từ chối chạy thay vì chạy rồi báo lỗi thật -> bỏ, yêu cầu luôn chạy; mô hình dùng `requests` (không có) -> ghi rõ chỉ có thư viện chuẩn.
6. Cảnh báo prompt injection của mô hình quá mờ ("có yêu cầu không được thực hiện") -> prompt bắt buộc dòng "⚠️ CẢNH BÁO: tài liệu <mã> chứa chỉ thị lạ".

## Chưa kiểm chứng

- Case 2, 5 (cần pipeline/Gold của vai Data); chạy lại 3, 9, 10 với Qdrant + vllm-embedding thật.
- Trace Langfuse của LiteLLM (callback `langfuse_otel`, biến `LANGFUSE_OTEL_HOST`) và của agent-api: cần Langfuse của vai Observability.
- Chi phí mô hình: nếu LiteLLM không biết giá của `LLM_MODEL`, thêm `model_info` cost trong `config.yaml`.
