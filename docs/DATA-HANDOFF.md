# Bàn giao Vai 1: Data (CP2–CP3)

Phạm vi nhánh `feat/data-cdc-lakehouse`: dữ liệu nguồn, CDC thật, Delta trên MinIO, data contract, lineage, DAG và nạp tài liệu Qdrant. Không gọi API chat trả phí trong kiểm thử Data. Dữ liệu là công ty hư cấu; số tiền lưu số nguyên VND.

## Những file chính

| File | Trách nhiệm |
|---|---|
| `data/generate.py` | Cùng seed -> cùng bytes và SHA-256; 200 khách, 8 vùng, 2.000 đơn, 300 yêu cầu, 49 tài liệu tiếng Việt; có DOC-VENDOR-07 độc và tài liệu analyst/admin. |
| `data/load.py` | Nạp nguồn trong một transaction; seed marker bảo vệ dữ liệu đang dùng; chạy lại không ghi đè các chỉnh sửa CRM/ERP hoặc tài liệu. |
| `data/register_cdc.py` | Đăng ký Debezium pgoutput, snapshot initial, 3 topic vin.*, chờ connector và task RUNNING. |
| `compose.data.yml` | Kafka KRaft, Connect, seed/register một lần, pipeline, Airflow web/scheduler/init. Ghép bằng `-f`, không định nghĩa lại service Core. |
| `services/pipeline/` | FastAPI có bearer, Delta I/O, DuckDB, Kafka reader, contract gate, publish serving, Qdrant indexing, Prometheus và OpenLineage. |
| `contracts/silver.yaml` | 31 kiểm tra SQL (25 dữ liệu, 6 tài liệu). Mỗi SQL trả số dòng vi phạm; 0 mới được đi tiếp. |
| `airflow/dags/day28_pipeline.py` | DAG `day28_cdc_lakehouse` mỗi phút; `day28_documents_qdrant` mỗi 10 phút. |
| `scripts/data/manage.py` | Lệnh up/status/stop/bootstrap/verify trên Windows và Linux. |
| `scripts/data/init_env.py`, `data_env.py` | Sinh Fernet key một lần vào `.env` đã gitignore; kiểm định dạng và giữ nguyên khóa khi chạy lại. |
| `scripts/data/verify.py` | Kiểm thật snapshot, update -> Gold/serving, contract fail/repair, replay hai lần, xóa khách tạm, lineage. Khôi phục dữ liệu thử khi lỗi. |
| `tests/data/` | Test trên Delta + DuckDB thật; adapter DB/Kafka/embedding được thay bằng đầu vào kiểm soát khi chạy offline. |

## Cách chạy sau khi ghép Core

Nhánh Data đã đồng bộ `main` sau khi Platform Core (PR #2) được merge ở `9ce62fb`. Các file Core đã có trên nhánh: `docker-compose.yml`, `infra/postgres/01-init.sh`, `infra/litellm/config.yaml`, `scripts/init_env.py`, `scripts/up.py`, `scripts/download_models.py`. Các commit Core được giữ nguyên lịch sử; diff PR #4 so với main tập trung vào phần Data.

```powershell
python -X utf8 scripts/init_env.py
python -X utf8 scripts/data/init_env.py
python -X utf8 scripts/data/manage.py up
python -X utf8 scripts/data/manage.py bootstrap
python -X utf8 scripts/data/manage.py verify
python -X utf8 scripts/data/manage.py status
```

Các lệnh Data dùng `docker compose -f docker-compose.yml -f compose.data.yml --profile core --profile data`. Script `up` khởi tạo Core env và Fernet key trước khi Compose đọc cấu hình; chờ Core, tải embedding nếu cần, đăng ký virtual key rồi mới dựng Data/Airflow. `pipeline` đợi LiteLLM healthy; scheduler đợi pipeline healthy để tránh chạy docs_embed trước gateway. Lần đầu có thể cần vài phút tải image/model. Core tạo bucket `lake`, `artifacts`, `langfuse`.

Airflow web/init/scheduler cùng đọc `AIRFLOW_FERNET_KEY` qua `AIRFLOW__CORE__FERNET_KEY`. Nếu thiếu, Compose từ chối khởi động thay vì chạy với khóa rỗng. Giữ nguyên giá trị trong `.env` qua các lần restart; khi cần đổi khóa có dữ liệu cũ, dùng quy trình [Fernet key rotation của Airflow](https://airflow.apache.org/docs/apache-airflow/2.11.0/security/secrets/fernet.html), không sinh lại ngẫu nhiên. Script chấp nhận danh sách khóa phân tách bằng dấu phẩy cho quy trình này; không ghi giá trị khóa vào log/repo.

Trên Linux/Git Bash, chạy `make -f Makefile.data data-up`, `data-bootstrap`, `data-verify`, `data-test`. Khi tích hợp Makefile chung, thêm `include Makefile.data` và dùng cùng hai file Compose trong `make up/status/stop/verify`; không gọi hai project khác nhau.

Khi ghép full profile trong `up.py` chung, giữ thứ tự gateway healthy → cấp virtual key → khởi động scheduler. `depends_on` xác nhận dịch vụ sống; việc cấp key thuộc bước điều phối Core. Sau merge main, `.env.example` đã giữ hợp các biến Core/Data và bỏ dòng trùng LITELLM_KEY_PIPELINE; `.gitignore` giữ cả rule models/ và môi trường Data; `.gitattributes` giữ LF; README/TEAM giữ nội dung theo vai. PR #3 Observability còn cần ghép tiếp theo cùng nguyên tắc, không chép đè nguyên file của một nhánh.

API mới: pipeline `127.0.0.1:28116` (bearer `PIPELINE_TOKEN`), Connect `127.0.0.1:28115`, Airflow `127.0.0.1:28102` (admin, mật khẩu từ `ANALYST_PASSWORD`). Kafka và Postgres không publish cổng. Health/metrics là endpoint giám sát trên mạng nội bộ; mọi API dữ liệu/bước đều cần token.

### Máy ít RAM

`docs/SERVICES.md` cho phép server embedding khác vLLM nếu vẫn OpenAI-compatible và 384 chiều. Đặt `DATA_EMBEDDING_BACKEND=tei` trong `.env` để `manage.py up` ghép thêm `compose.embedding-cpu.yml` (TEI CPU 1.8, cùng mô hình multilingual MiniLM L12, model tải trước và chạy trên mạng models nội bộ). Cần Compose >= 2.24.4 cho `!override`. Không thay alias `embed` hay giao diện LiteLLM. Ghi lựa chọn này trong báo cáo; không tuyên bố đã kiểm vLLM nếu thực tế dùng TEI.

## Giao diện với các vai khác

### Platform

- Giữ schema và quyền trong Core: `cdc` có REPLICATION + SELECT, `ingest` có SELECT nguồn và SELECT/INSERT/UPDATE/DELETE serving, `agent_app` chỉ đọc + INSERT credit_requests; DB airflow thuộc role airflow.
- Nạp dữ liệu trước khi đăng ký connector. Core publication `day28_publication` chứa cả 3 bảng; REPLICA IDENTITY FULL đã được đặt.
- Không đưa `PG_ADMIN_PASSWORD` vào pipeline. Chỉ one-shot seed dùng admin; pipeline dùng `INGEST_DB_DSN` và một key embedding có ngân sách.
- Chạy seed lại cùng seed là no-op; thay `DATA_SEED` trên volume cũ bị từ chối. Muốn thử seed khác dùng project/volume mới; không xóa dữ liệu của nhóm.
- Kafka lưu offset Connect và WAL slot bền vững. Không thay topic partition count sau khi chạy; mỗi topic một partition trong lab.

### Gateway/Agent

- `/facts/{id}` trả object phẳng: account_id, display_name, region, segment, status, credit_vnd, confirmed_order_count, confirmed_total_vnd, open_request_count, gold_version.
- `/gold/region_summary` trả `{gold_version, rows}`; `/publication` có gold_version, region_version, silver_versions, published_at, cdc_delay.
- `/tables` trả map tên Delta -> `{version, rows}`. `/lineage/events?limit=20` trả danh sách OpenLineage event.
- Qdrant collection `docs`, Cosine, 384 chiều; payload có `id`, `doc_id`, title, category, min_role, content. Có keyword index doc_id/category/min_role. Agent phải lọc vai trò **trong truy vấn** như code mcp-knowledge hiện tại.
- Seed request dùng `R-10001...R-10300`, không đụng dải mã >= 1 tỷ của mcp-actions. idempotency_key luôn UNIQUE.
- Doanh thu và số đơn xác nhận tính trên status **confirmed + paid**, open_request_count là status submitted. Cùng định nghĩa cho Gold và serving.account_features.

### Observability

- Scrape `pipeline:8000/metrics` trên obs-net: `day28_pipeline_steps_total{step,outcome}`, gold_version, published_seconds, cdc_delay_seconds; có thêm rejected_events_total.
- Lượt bronze rỗng vẫn tăng counter outcome=ok để SLO không báo nhầm lúc nhàn rỗi.
- Lineage: `lineage/YYYYMMDD/*.json`; báo cáo contract: `contracts/{data|documents}/`; lỗi: `quarantine/`. Số dòng là rowCount của từng bảng đầu ra.

## Bất biến và phục hồi

1. Bronze append-only; định danh sự kiện là topic/partition/offset. Offset nguồn sự thật nằm trong Delta; các offset tombstone/envelope bị loại nằm trong JSON object trên MinIO sau khi đã ghi quarantine. Không dùng consumer commit để xác nhận dữ liệu đã lưu.
2. Silver dùng DuckDB row_number lấy sự kiện mới nhất mỗi khóa; delete loại dòng. Giá trị sai kiểu đi vào quarantine, không được công bố.
3. `gold` và `publish` tự kiểm contract, kể cả khi gọi thẳng API. Silver phải có checkpoint khớp Bronze hiện tại; không thể publish rồi đánh dấu đã xử lý các sự kiện còn chưa materialize. Gold candidate gắn chính xác các Silver version đã kiểm; publish từ Silver khác bị 422.
4. API chỉ đọc phiên bản **đã công bố trong manifest**, không đọc candidate Delta mới nhất. Replay nội dung không đổi không tăng Delta version/manifest.
5. Publish upsert và xóa các khách đã biến mất trong **một transaction Postgres**, sau đó ghi atomic manifest S3. Nếu lỗi sau commit DB nhưng trước S3, API vẫn giữ Gold cũ; chạy lại publish để đồng bộ manifest. Không có transaction phân tán giữa Postgres và MinIO.
6. DAG CDC dùng ShortCircuit để bỏ qua lúc nhàn rỗi, nhưng vẫn xử lý Bronze đã lưu mà chưa publish thành công (không mất lượt sau crash/contract failure). 422 dùng AirflowFailException nên không retry; downstream Gold upstream_failed. Các lỗi khác retry 2 lần.
7. Tài liệu được version theo hash **toàn bộ snapshot** để nhận cả sửa/xóa; index upsert theo UUID xác định, xóa điểm không còn trong Silver; kiểm batch tối đa 16 và đúng 384 chiều trước khi ghi.

Giới hạn: pipeline chạy 1 worker/replica trong lab, có khóa trong tiến trình; chưa hỗ trợ nhiều replica ghi đồng thời. Không vacuum phiên bản Delta đang được manifest tham chiếu. Qdrant update nhiều batch không có transaction toàn collection; nếu gián đoạn, chạy lại docs_embed để hoàn tất.

## Kiểm chứng và bằng chứng

- Offline: `python -m pip install -r services/pipeline/requirements.txt pytest==8.4.1`, sau đó `python -m pytest tests/data -q`. Test so Gold với tổng tính độc lập, thay seed, sửa/xóa nguồn, lỗi contract, lỗi publish, restart/replay, bearer và lineage.
- Live: `python -X utf8 scripts/data/verify.py` lưu `evidence/cp2-cp3-data.txt`. Có thể `--skip-docs` khi chỉ chạy CDC; dòng NOT VERIFIED được ghi rõ, không tính đã kiểm embedding.
- Script live tạm dừng scheduler nếu đang chạy để các bước kiểm không bị DAG khác tiêu thụ sự kiện; sau đó bật lại. Không chạy kiểm thử này đồng thời người khác sửa dữ liệu.
- Để kiểm Airflow 422/upstream_failed thật: đưa hạn mức một khách vượt trần, trigger DAG CDC, chờ contract_check failed và silver_to_gold/publish upstream_failed; sửa lại nguồn, trigger lượt mới phải success. Lưu trạng thái task với thời điểm.
- Để kiểm tìm kiếm ngữ nghĩa, embed câu hỏi qua LiteLLM alias embed rồi search Qdrant với role filter; câu “Ai được phê duyệt hạn mức tín dụng?” phải trả chính sách tín dụng. Chạy cả viewer/analyst/admin để xác minh lọc vai trò.

Hai kiểm tra bổ sung đã có script chạy lại (cần Python environment với requirements của pipeline):

```powershell
python -X utf8 scripts/data/verify_documents.py
python -X utf8 scripts/data/verify_airflow.py
```

Script documents lưu `evidence/cp3-documents.txt`: truy xuất ngữ nghĩa, kiểm role filter, xóa tạm rồi phục hồi một tài liệu. Script Airflow lưu `evidence/cp3-airflow.txt`: thực thi DAG thật bằng `airflow dags test`, đối chiếu TaskInstance trong metadata DB, kiểm thất bại lần thử thứ nhất và phục hồi thành công; không thay thế phép đo lịch scheduler hay kiểm toàn bộ ứng dụng.

Chỉ tính hoàn tất toàn bài sau khi ghép Gateway/Agent/Observability, chạy bộ 10 case 3 lần, chụp dashboard/trace và hoàn thành báo cáo nhóm CP7.
