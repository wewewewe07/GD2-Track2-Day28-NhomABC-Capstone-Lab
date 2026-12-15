# Capstone Day 28 · Trợ lý dữ liệu nội bộ

Nền tảng trợ lý dữ liệu nội bộ cho doanh nghiệp phân phối thiết bị văn phòng, tích hợp **CDC Lakehouse (Postgres -> Debezium -> Kafka -> Delta trên MinIO -> Airflow -> Qdrant)**, **Gateway & Agents (LiteLLM, 3 MCP server, LangGraph Agent API với JWT/RBAC và duyệt người dùng HITL, A2A `research-agent`, `sandbox-runner` cô lập)** và **Observability (Prometheus SLO, Grafana, Langfuse v3 + ClickHouse + Redis)**.

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Thành viên & Phân công ([TEAM.md](TEAM.md))

| Họ tên | MSSV | GitHub | Vai chính | Vai phụ |
|---|---|---|---|---|
| Giang Thái Sơn | 2A202603964 | [son309](https://github.com/son309) | Data (CP2–CP3: CDC, Delta lakehouse, contract, Airflow, Qdrant) | Review PR Gateway/Agent |
| Nguyễn Ngọc Toàn | 2A202603405 | [jpack1](https://github.com/jpack1) | Gateway/Tools + Agent (CP4–CP5: LiteLLM, JWT/RBAC, 3 MCP server, `agent-api`) | Review PR Platform/Observability |
| Nguyễn Thanh Tùng | 2A202603957 | [wewewewe07](https://github.com/wewewewe07) | Platform + Observability + Tích hợp (CP1, CP6, CP7: Compose, `sandbox-runner`, `research-agent`, Prometheus/SLO, Grafana, Langfuse, `make test`, báo cáo) | Review PR Data & Gateway/Agent |

## Chạy từ máy sạch (<= 10 lệnh)

Yêu cầu: Docker Engine + Docker Compose v2, Python 3.11+, ~10 GiB RAM trống cho Docker và API key LLM thật (OpenRouter / OpenAI / Anthropic).

### Linux / macOS (`Makefile`)

```bash
git clone https://github.com/wewewewe07/GD2-Track2-Day28-NhomABC-Capstone-Lab.git
cd GD2-Track2-Day28-NhomABC-Capstone-Lab
cat > .llm.env << 'EOF'
LLM_MODEL=openrouter/openai/gpt-4o-mini
LLM_API_KEY=<YOUR_API_KEY>
EOF
chmod 600 .llm.env
make models
make up
make verify
make test
```

> - `make up` tự động chạy `scripts/init_env.py` để sinh `.env` ngẫu nhiên (kèm `AIRFLOW_FERNET_KEY`), khởi động Core -> LiteLLM + cấp 4 virtual key -> nạp snapshot CDC đầu vào Gold & Qdrant `docs` -> bật toàn bộ stack Data, Agents và Observability.
> - Nếu máy ít RAM cho `vllm-embedding`, đặt `DATA_EMBEDDING_BACKEND=tei` trong `.env` trước khi chạy `make up` để dùng `compose.embedding-cpu.yml` (384 chiều, giữ nguyên alias `embed`).

### Windows PowerShell (`manage.ps1`)

```powershell
.\manage.ps1 init-env
# Điền LLM_MODEL và LLM_API_KEY trong file .llm.env vừa được tạo
.\manage.ps1 models
.\manage.ps1 up
.\manage.ps1 verify
.\manage.ps1 test
```

Các lệnh hỗ trợ khác: `make status` / `make stop` / `make up-core` / `make up-data` / `make up-obs` / `make data-verify` / `make data-test` (hoặc tương ứng qua `.\manage.ps1`).

## Bảng cổng dịch vụ (`127.0.0.1` loopback-only)

| Cổng host | Service Compose | Thành phần / Chức năng |
|---|---|---|
| `127.0.0.1:28101` | `agent-api` | Agent API (`/auth/login`, `/chat`, `/approvals/{id}/decide`, `/metrics`, `/health`) |
| `127.0.0.1:28102` | `airflow` | Airflow Webserver UI/API (`day28_cdc_lakehouse`, `day28_documents_qdrant`) |
| `127.0.0.1:28103` | `minio` | MinIO S3 API (`lake`, `artifacts`, `langfuse`) |
| `127.0.0.1:28104` | `minio` | MinIO Web Console |
| `127.0.0.1:28105` | `grafana` | Grafana Dashboard (`vin-day28-overview`) |
| `127.0.0.1:28106` | `prometheus` | Prometheus UI & `/api/v1/*` (10 scrape targets, 10 SLO rules) |
| `127.0.0.1:28107` | `qdrant` | Qdrant REST API (`docs` collection, 384 dims) |
| `127.0.0.1:28108` | `litellm` | LiteLLM Proxy Gateway (`llm` & `embed` alias, 4 virtual keys) |
| `127.0.0.1:28109` | `langfuse-web` | Langfuse v3 UI & Trace API |
| `127.0.0.1:28111` | `research-agent` | A2A Research Agent (`/.well-known/agent.json`, `/a2a`) |
| `127.0.0.1:28112` | `mcp-data` | MCP Data Server (truy vấn khách hàng, đơn hàng, phục vụ Gold/Postgres) |
| `127.0.0.1:28113` | `mcp-knowledge` | MCP Knowledge Server (tìm kiếm Qdrant lọc theo `min_role`) |
| `127.0.0.1:28114` | `mcp-actions` | MCP Actions Server (ghi nâng hạn mức qua `approvals`, chỉ quyền `analyst`) |
| `127.0.0.1:28115` | `connect` | Debezium Connect REST API |
| `127.0.0.1:28116` | `pipeline` | Data Pipeline HTTP API (`/steps/*`, `/publication`, `/facts/*`, `/lineage/*`) |

Dịch vụ nội bộ (không mở cổng ra host): `postgres`, `vllm-embedding`, `kafka`, `airflow-scheduler`, `sandbox-runner`, `clickhouse`, `redis`, `langfuse-worker`, cùng 3 job khởi tạo một lần (`seed-data`, `register-cdc`, `airflow-init`).

## Kiến thức & Tài liệu liên quan

- Đặc tả tổng thể & dịch vụ: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/SERVICES.md](docs/SERVICES.md), [docs/DATA-SPEC.md](docs/DATA-SPEC.md), [docs/API-SPEC.md](docs/API-SPEC.md)
- Bàn giao từng phân hệ: [docs/DATA-HANDOFF.md](docs/DATA-HANDOFF.md), [docs/GATEWAY-AGENT.md](docs/GATEWAY-AGENT.md)
- Kiểm thử & nộp bài: [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md), [SUBMISSION.md](SUBMISSION.md), [submission/DATA-REPORT.md](submission/DATA-REPORT.md), [evidence/](evidence/)

## Bảo mật cấu hình

Không commit `.env`, `.llm.env`, `.virtual_keys.env` hoặc khóa API thật vào Git. Tham khảo tên biến chuẩn tại [.env.example](.env.example).
