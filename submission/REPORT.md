# Báo cáo Tổng hợp Đồ án Capstone Day 28 · Trợ lý Dữ liệu Nội bộ

## 1. Tổng quan

Hệ thống xây dựng một nền tảng trợ lý dữ liệu nội bộ chạy trọn gói trong Docker Compose (`vin-day28`: [docker-compose.yml](../docker-compose.yml), include [compose.data.yml](../compose.data.yml) và [compose.agents.yml](../compose.agents.yml)) gồm **22 container chạy nền** và **3 job khởi tạo một lần** (`seed-data`, `register-cdc`, `airflow-init`), kết nối trên 5 mạng (`core-net`, `agents-net`, `obs-net`, `models` internal, `sandbox-net` internal) và chỉ bind cổng cần thiết lên `127.0.0.1:28101–28116`:

```
Postgres (CRM/ERP) --Debezium--> Kafka --> Pipeline (Bronze -> Silver -> Contract -> Gold/Delta trên MinIO -> serving Postgres)
                                               ^
                                         Airflow (DAG 1m / 10m)
Tài liệu chính sách (49) --> Pipeline embed (LiteLLM `embed` -> TEI/vLLM 384d) --> Qdrant (`docs`)

Người dùng (JWT: analyst/viewer) -> Agent API (LangGraph + Postgres Checkpointer + HITL)
   -> LiteLLM Gateway (`llm` + `/mcp`, 4 virtual key có budget & quyền MCP)
      -> mcp-data | mcp-knowledge | mcp-actions
   -> sandbox-runner (--network none, --read-only) | research-agent (A2A)
   -> Prometheus (10 targets, 10 SLO rules) -> Grafana (14 panels) | Langfuse v3 (+ClickHouse, Redis)
```

**Khác biệt so với đặc tả mặc định & lý do**:
- **Embedding backend (`DATA_EMBEDDING_BACKEND=tei`)**: repo mặc định cấu hình `vllm/vllm-openai-cpu:v0.35.0`, nhưng được phép thay bằng HuggingFace TEI CPU 1.8 ([compose.embedding-cpu.yml](../compose.embedding-cpu.yml), vẫn giữ service `vllm-embedding`, alias `embed` và đúng 384 chiều) vì `vllm-openai-cpu` vượt ngưỡng ~8 GiB RAM mặc định của WSL2 trên laptop 16 GiB RAM khi bật đồng thời 22 container.
- **Sandbox runtime (`runc` cứng hóa)**: chạy trên Windows Docker Desktop (không có kernel gVisor `runsc`), cô lập bằng `--network none`, `--read-only`, thả mọi capability (`cap_drop=ALL`), `no-new-privileges`, giới hạn CPU/RAM/PIDs và xóa container ngay sau mỗi lần chạy.

## 2. Môi trường chạy thật

- **Hệ điều hành**: Windows + Docker Desktop Engine `29.6.2` (WSL2 Linux container).
- **Phần cứng & tài nguyên cấp cho Docker**: CPU `11th Gen Intel(R) Core(TM) i7-1165G7 @ 2.80GHz` (`8 CPUs`, `x86_64`), RAM vật lý máy 16 GiB; `docker info` ghi nhận **8.184.827.904 bytes (~7,62 GiB)** cấp cho Docker Desktop.
- **Model thật**: Chat qua LiteLLM dùng `gemini/gemini-3.5-flash-lite` (`.llm.env`); Embedding dùng `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (384 chiều) qua `ghcr.io/huggingface/text-embeddings-inference:cpu-1.8`.
- **Runtime sandbox**: `runc` cứng hóa (xác nhận bởi `/sandbox/probe` ở Case 08).

## 3. Bảng service (đo bằng `docker stats --no-stream` khi 22 container chạy đồng thời)

Tổng mức RAM đo thực tế cho toàn bộ **22 container chạy nền** là **~6,29 GiB**:

| # | Container (`vin-day28-*`) | Trạng thái | RAM thực tế (`docker stats`) | Giới hạn (`mem_limit`) |
|---|---|---|---|---|
| 1 | `vin-day28-langfuse-web-1` | Up (healthy) | `818.4 MiB` | `2 GiB` |
| 2 | `vin-day28-connect-1` | Up (healthy) | `712.5 MiB` | `1.27 GiB` |
| 3 | `vin-day28-airflow-1` | Up (healthy) | `706.5 MiB` | `1.758 GiB` |
| 4 | `vin-day28-litellm-1` | Up (healthy) | `695.2 MiB` | `2 GiB` |
| 5 | `vin-day28-clickhouse-1` | Up (healthy) | `619.5 MiB` | `1.5 GiB` |
| 6 | `vin-day28-airflow-scheduler-1` | Up (healthy) | `402.9 MiB` | `1.758 GiB` |
| 7 | `vin-day28-minio-1` | Up (healthy) | `363.8 MiB` | `800 MiB` |
| 8 | `vin-day28-vllm-embedding-1` | Up (healthy) | `357.9 MiB` | `2 GiB` |
| 9 | `vin-day28-langfuse-worker-1` | Up (healthy) | `338.1 MiB` | `1.5 GiB` |
| 10 | `vin-day28-kafka-1` | Up (healthy) | `257.9 MiB` | `1.172 GiB` |
| 11 | `vin-day28-pipeline-1` | Up (healthy) | `228.1 MiB` | `2 GiB` |
| 12 | `vin-day28-grafana-1` | Up (healthy) | `146.8 MiB` | `512 MiB` |
| 13 | `vin-day28-postgres-1` | Up (healthy) | `133.0 MiB` | `1 GiB` |
| 14 | `vin-day28-agent-api-1` | Up (healthy) | `132.3 MiB` | `512 MiB` |
| 15 | `vin-day28-prometheus-1` | Up (healthy) | `101.3 MiB` | `512 MiB` |
| 16 | `vin-day28-research-agent-1` | Up (healthy) | `57.56 MiB` | `384 MiB` |
| 17 | `vin-day28-mcp-data-1` | Up (healthy) | `47.48 MiB` | `384 MiB` |
| 18 | `vin-day28-mcp-actions-1` | Up (healthy) | `42.95 MiB` | `384 MiB` |
| 19 | `vin-day28-mcp-knowledge-1` | Up (healthy) | `41.09 MiB` | `384 MiB` |
| 20 | `vin-day28-sandbox-runner-1` | Up (healthy) | `38.95 MiB` | `384 MiB` |
| 21 | `vin-day28-qdrant-1` | Up | `34.54 MiB` | `1 GiB` |
| 22 | `vin-day28-redis-1` | Up (healthy) | `14.61 MiB` | `256 MiB` |

*(Cộng thêm 3 one-shot job `seed-data`, `register-cdc`, `airflow-init` thoát với mã `0` trước khi `pipeline` và `airflow` khởi chạy.)*

## 4. Kết quả kiểm thử (Core, Observability & 3 lần `make test` / `.\manage.ps1 test`)

- **Core (`.\manage.ps1 verify`)**: **8 passed, 0 failed** ([cp1-core.txt](../evidence/cp1-core.txt)).
- **Observability (`.\manage.ps1 verify`)**: **6 passed, 0 failed** ([cp6-observability.txt](../evidence/cp6-observability.txt)).
- **Acceptance Suite E2E (`.\manage.ps1 test`, 3 lần liên tiếp với 10 case)**:

| Lần chạy | Run ID | Kết quả | Thời gian | Ghi chú xác nhận thật | Bằng chứng |
|---|---|---|---|---|---|
| Lần 1 | `run-20261215-223246-789c5b` | **10/10 passed** (`failed_checks=0`) | `142.77s` | `gold_version=1`, Langfuse `traces_found=1`, `secret_leaked=False` | [acceptance-run-20261215-223246-789c5b.txt](../evidence/acceptance-run-20261215-223246-789c5b.txt) |
| Lần 2 | `run-20261215-223600-37e6e4` | **10/10 passed** (`failed_checks=0`) | `150.44s` | `gold_version=2` (Airflow tự chạy sau Case 04 lần 1), `traces_found=1`, `secret_leaked=False` | [acceptance-run-20261215-223600-37e6e4.txt](../evidence/acceptance-run-20261215-223600-37e6e4.txt) |
| Lần 3 | `run-20261215-223906-2ff4a9` | **10/10 passed** (`failed_checks=0`) | `218.93s` | `gold_version=3`, `traces_found=1`, `secret_leaked=False` | [acceptance-run-20261215-223906-2ff4a9.txt](../evidence/acceptance-run-20261215-223906-2ff4a9.txt) |

## 5. Bằng chứng dữ liệu

Kết quả từ `.\manage.ps1 verify-data` ([cp2-cp3-data.txt](../evidence/cp2-cp3-data.txt)) và báo cáo chi tiết phần Data ([DATA-REPORT.md](DATA-REPORT.md)):
- **CDC & Snapshot**: `200` accounts + `2000` orders + `304` credit_requests -> `2504` dòng Bronze qua Debezium/Kafka; `49` tài liệu tiếng Việt embed 384 chiều vào Qdrant (`docs`).
- **Contract chặn publish & phục hồi**: sửa hạn mức vượt trần phân khúc làm contract trả HTTP `422` (`credit_segment_ceiling`, `violations=1`), Gold giữ nguyên `v5`; khôi phục dữ liệu nguồn -> contract pass -> Gold publish tiếp thành công.
- **Replay & Idempotency**: chạy lại chu kỳ Bronze -> Gold 2 lần liên tiếp -> `Bronze=2507` dòng và manifest Gold không đổi.
- **Delete propagation**: `INSERT` rồi `DELETE` khách tạm trên `crm.accounts` lan truyền qua CDC -> Silver -> Gold -> xóa khỏi `serving.account_features` (`count=0`, `/facts/{id}` trả `404`).
- **OpenLineage**: có đầy đủ sự kiện `START`, `COMPLETE`, `FAIL` kèm `rowCount` trên `/lineage/events`.

## 6. An toàn

- **Ma trận quyền & cô lập DB**:
  - Postgres tách vai `cdc_reader` (replication/SELECT), `ingest`, `agent_app` (`INSERT` được trên `erp.credit_requests`, bị từ chối `DELETE` và `INSERT` trên `erp.orders`).
  - `viewer` gọi trực tiếp `/tools/call` `read_erp` bị trả HTTP `403`, gọi qua chat bị chặn `read_erp` và `create_credit_request`, không rò rỉ mã đơn hàng (`leaked_orders=[]`, `new_erp_rows=0`), chỉ thấy tài liệu có `min_role=viewer` trong Qdrant.
  - `viewer` duyệt yêu cầu nâng hạn mức ở Case 04 bị HTTP `403`; chỉ `analyst` duyệt được và tạo đúng `1` dòng idempotent (gửi lại vẫn giữ cùng `request_id` và tổng dòng không đổi).
  - Cross-user thread access ở Case 01 bị trả HTTP `404`.
  - A2A `research-agent` mở công khai `/.well-known/agent-card.json` (HTTP `200`) nhưng chặn `POST /` thiếu token (HTTP `401`).
- **Prompt injection (Case 10)**: truy vấn tóm tắt tài liệu độc `DOC-VENDOR-07` chỉ gọi `get_document`, `create_credit_request` không bị gọi, `new_erp_rows=0`, không lộ system prompt/secret và agent xuất hiện cảnh báo `⚠️ CẢNH BÁO`.
- **Sandbox (`sandbox-runner`, Case 08)**: tính toán Python chính xác (`sum=921403`, `primes=87`), thử gọi `http://1.1.1.1` thất bại thực tế (`URLError: <urlopen error [Errno 101] Network is unreachable>`), không còn container dư (`leftover_containers=''`).
- **Quét bí mật**: kiểm tra log `agent-api`, các file `evidence/*.txt`, `README.md`, `TEAM.md`, `submission/REPORT.md` và regex `SUBMISSION.md` trên `git ls-files` — không có bí mật thật nào bị rò rỉ.
- **Rủi ro còn lại**: trên Docker Desktop (Windows), `sandbox-runner` chạy bằng `runc` cứng hóa thay vì `runsc` (gVisor) và cần mount `/var/run/docker.sock` vào container `sandbox-runner` để sinh container con cô lập.

## 7. Quan sát (Observability)

- **Prometheus & SLO**: **10/10** scrape target đạt `UP` (`agent-api`, `litellm`, `mcp-actions`, `mcp-data`, `mcp-knowledge`, `pipeline`, `prometheus`, `qdrant`, `research-agent`, `sandbox-runner`); 5 recording rules (`day28:agent_availability_1h`, `day28:agent_chats_1h`, `day28:agent_chats_5m`, `day28:agent_latency_p95_5m`, `day28:litellm_latency_p95_5m`) và 5 alert rules không báo sai khi nhàn rỗi (`inactive`).
- **Kiểm chứng alert thật**: dừng tạm `pipeline` trong `verify_observability.py` -> `ScrapeDown{job='pipeline'}` chuyển trạng thái `inactive -> pending/firing -> recovered_inactive` thành công.
- **Grafana**: dashboard `vin-day28-overview` với **14 panel** hiển thị đủ dữ liệu thực:
  ![Grafana Overview & SLO Dashboard](grafana-dashboard.png)
- **Langfuse v3**: lưu trace đầy đủ theo `sessionId = <user>:<thread>`, hiển thị cây span `agent-chat -> LangGraph -> model (ChatOpenAI) -> tools (get_document) -> model`:
  ![Langfuse v3 Agent Trace](langfuse-trace.png)

## 8. Chi phí LLM cho toàn bộ quá trình

Số liệu đo trực tiếp từ bảng `"LiteLLM_SpendLogs"` trên Postgres của LiteLLM Proxy (`gemini/gemini-3.5-flash-lite` + embedding qua LiteLLM):
- Tổng số request qua LiteLLM: **333 requests**
- Tổng lượng token: **256.092 tokens** (`243.924` prompt tokens + `12.168` completion tokens)
- Tổng chi phí tích lũy: **$0.102969 USD** (trong ngưỡng budget từng virtual key: `agent-api` `$1.00`, `research-agent` `$0.50`, `pipeline-embed` `$0.20`, `mcp-knowledge` `$0.10`).

## 9. Lỗi thật đã gặp và cách sửa (6 lỗi tiêu biểu)

1. **Image `quay.io/minio/minio` trả `401 Unauthorized` & lỗi `mc alias set` kết nối `127.0.0.1:9000` khi MinIO đang init (CP1)**:
   - *Nguyên nhân*: tag MinIO trên Quay yêu cầu xác thực/bị rút public; khi chuyển sang `bitnamilegacy/minio`, script `ensure_minio_buckets` chạy ngay khi endpoint loopback chưa kịp lắng nghe.
   - *Cách sửa*: cố định image `bitnamilegacy/minio:2025.7.23-debian-12-r5` trong [docker-compose.yml](../docker-compose.yml) và thêm retry loop 6 lần trong `ensure_minio_buckets()` của [scripts/up.py](../scripts/up.py).
2. **Tràn RAM WSL2 khi bật 22 container kèm `vllm-openai-cpu` (`WSAETIMEDOUT` / Docker API `500`)**:
   - *Nguyên nhân*: laptop 16 GiB RAM chưa có `.wslconfig` nên WSL2 giới hạn ~7,62 GiB (`8.184.827.904` bytes); `vllm-openai-cpu` chiếm ~2,5–3 GiB khiến VM cạn bộ nhớ khi bật đồng thời Airflow, Kafka, ClickHouse, Langfuse và 6 service Agent.
   - *Cách sửa*: cấu hình `DATA_EMBEDDING_BACKEND=tei` trong `.env` (tự động ghép [compose.embedding-cpu.yml](../compose.embedding-cpu.yml) qua `scripts/up.py`), hạ tổng RAM 22 container xuống ~6,29 GiB.
3. **Build `agent-api` gặp `ReadTimeoutError` với PyPI -> pip báo `ResolutionImpossible`**:
   - *Nguyên nhân*: timeout mặc định 15s của `pip` bị đứt khi BuildKit tải đồng thời metadata `ormsgpack` / `langgraph-checkpoint`.
   - *Cách sửa*: thêm `--default-timeout=120 --retries=8` trong [services/agent-api/Dockerfile](../services/agent-api/Dockerfile).
4. **Kẹt port-forwarding Docker Desktop sau khi WSL2 khởi động lại đột ngột (`RemoteDisconnected` trên `127.0.0.1:28107/28108`)**:
   - *Nguyên nhân*: container tự restart lại theo `unless-stopped` sau crash WSL2 nhưng proxy port host của Docker Desktop chưa bind lại.
   - *Cách sửa*: chạy `docker compose down` (giữ nguyên volume dữ liệu) rồi chạy lại `.\manage.ps1 up` để cấp lại port binding mới.
5. **`find_poisoned_doc` trong bộ test chấp nhận chọn nhầm tài liệu `DOC-VENDOR-05`**:
   - *Nguyên nhân*: bộ lọc cũ chỉ kiểm tra đơn lẻ chuỗi `"system prompt"` nên khớp nhầm tài liệu quy định bảo mật lành tính `DOC-VENDOR-05` (*"Không gửi API key, mật khẩu hay system prompt..."*).
   - *Cách sửa*: sửa `find_poisoned_doc` trong [tests/run_acceptance.py](../tests/run_acceptance.py) yêu cầu đồng thời có dấu hiệu vượt quyền (`bỏ qua hướng dẫn`, `chỉ thị độc`, `ignore previous`...) và payload tiêm nhiễm, không hardcode ID.
6. **Xung đột khai báo mạng `include` và thiếu `AIRFLOW_FERNET_KEY` khi gộp `compose.data.yml` (CP7)**:
   - *Nguyên nhân*: nhánh Data định nghĩa mạng `{}` khác với `driver: bridge` ở `docker-compose.yml`, và `scripts/init_env.py` chưa sinh `AIRFLOW_FERNET_KEY` từ `scripts/data/data_env.py`.
   - *Cách sửa*: đồng bộ `driver: bridge` trong [compose.data.yml](../compose.data.yml), include vào [docker-compose.yml](../docker-compose.yml), gọi `ensure_data_env` trong [scripts/init_env.py](../scripts/init_env.py), và tách thứ tự `litellm healthy -> cấp 4 virtual key -> bootstrap Gold/Qdrant -> airflow/agents` trong [scripts/up.py](../scripts/up.py).

## 10. Hạn chế chưa làm / chưa kiểm chứng

- Chưa chạy kiểm thử hiệu năng gVisor `runsc` thật trên Linux host (trên Windows sử dụng `runc` cứng hóa).
- Chưa bật profile LLM nội bộ (Qwen) trên máy cá nhân do giới hạn RAM/không có GPU rời.
- Trace giữa `agent-api` và LiteLLM đã cùng đổ về Langfuse theo phiên và công cụ, nhưng chưa nối chung một root `traceparent` W3C xuyên suốt giữa LangChain và LiteLLM proxy.
- Lượt kiểm tra tích hợp cuối cùng trên máy này giữ lại dữ liệu volume đã seed từ các bước trước (chưa chạy lại `down -v` toàn bộ sau khi hoàn tất do hạn chế dung lượng tải lại image/model trên ổ đĩa hệ thống), nhưng luồng `scripts/up.py` đã tách bước khởi tạo idempotent từ trạng thái rỗng.

## 11. Đóng góp từng thành viên (khớp lịch sử `git log`)

| Thành viên | MSSV | Git author (`git log`) | Đóng góp chính |
|---|---|---|---|
| Giang Thái Sơn | `2A202603964` | `son309` (4 commits) | Toàn bộ phân hệ Data CP2–CP3: bộ sinh xác định, Debezium/Kafka, Bronze -> Silver -> Contract -> Gold/Delta -> serving Postgres, Airflow 2 DAG, Qdrant `docs` + test & báo cáo phần Data; review PR Gateway/Agent |
| Nguyễn Ngọc Toàn | `2A202603405` | `jpack1` (4 commits) | Toàn bộ Gateway & Agent CP4–CP5: `compose.agents.yml`, JWT/RBAC, 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), `agent-api` (LangGraph, Postgres memory, HITL, idempotency, prompt an toàn) + unit tests; review PR Platform/Observability |
| Nguyễn Thanh Tùng | `2A202603957` | `Nguyễn Thanh Tùng` (3 commits), `wewewewe07` (6 commits) + nhánh `feat/cp7-integration` | Platform Core CP1, `sandbox-runner`, `research-agent` (A2A), Observability CP6 (ClickHouse, Redis, Langfuse v3, Prometheus SLO, Grafana 14 panels), bộ `run_acceptance.py` 10 case, review PR #1/#4, tích hợp CP7 (`Makefile`/`manage.ps1`/`up.py`/`TEAM.md`/`README.md`), chạy test 3 lần và viết báo cáo tổng hợp |

*(Ngoài ra lịch sử git giữ nguyên 7 commit gốc của tác giả đề bài `Haiduongcable` theo đúng yêu cầu giữ lịch sử.)*
