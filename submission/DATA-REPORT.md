# Báo cáo phần Data — CP2/CP3

Nhánh: `feat/data-cdc-lakehouse`. Phạm vi: Vai 1 theo cách chia nhóm. Tài liệu tích hợp: [DATA-HANDOFF](../docs/DATA-HANDOFF.md).

## Đã triển khai

- Bộ sinh xác định: 200 khách ở 8 vùng, 2.000 đơn, 300 yêu cầu tín dụng, 49 tài liệu tiếng Việt, có tài liệu độc và tài liệu phân quyền. Cùng seed có cùng bytes/SHA-256; test có đổi seed.
- Nạp nguồn có transaction/seed marker, không ghi đè nguồn đang sử dụng khi khởi động lại.
- Debezium pgoutput snapshot + WAL thật, Kafka KRaft, 3 topic vin.crm.accounts / vin.erp.orders / vin.erp.credit_requests.
- Bronze append-only theo topic/partition/offset; Silver mới nhất/xử lý delete; Gold tính bằng DuckDB và lưu Delta trên MinIO.
- 31 kiểm tra SQL trong contract (25 dữ liệu + 6 tài liệu), quarantine, OpenLineage START/COMPLETE/FAIL với rowCount.
- Gold candidate và manifest phiên bản đã công bố tách biệt; contract chặn cả gọi trực tiếp gold/publish; serving.account_features cập nhật trong transaction và xóa khách đã mất.
- Hai DAG Airflow đúng lịch; contract HTTP 422 không retry, downstream upstream_failed, lượt sau sửa nguồn thì phục hồi.
- Embed qua LiteLLM alias embed, kiểm 384 chiều, Qdrant payload/index đúng giao diện Agent, upsert xác định, xóa tài liệu đã mất.

Doanh thu xác nhận = tổng amount_vnd của đơn **confirmed hoặc paid**; số đơn dùng cùng tập trạng thái; yêu cầu mở = submitted. Quy tắc thống nhất giữa Gold, serving và API.

## Môi trường và kết quả thật

Kiểm tra ngày 15/12/2026 trên Windows/PowerShell, Docker Linux. Python 3.11 cho test ngoài container, Python 3.12 cho pipeline, Airflow 2.11.1. Docker chỉ được cấp khoảng 5,8 GiB RAM. Dùng **TEI CPU 1.8** thay vLLM theo lựa chọn được đặc tả cho phép, vẫn mô hình multilingual MiniLM L12, alias embed và 384 chiều. Không gọi chat/API LLM trả phí.

| Kiểm chứng | Kết quả | Bằng chứng |
|---|---|---|
| Offline regression, Delta/DuckDB thật | 18 passed, 0 failed; gồm đổi seed, đối chiếu độc lập, replay/restart, contract, xóa, lỗi publish, checkpoint Bronze/Silver, bearer, lineage và adapter embedding | [JUnit](../evidence/data-unit-tests.xml), [tóm tắt](../evidence/data-unit-tests.txt) |
| Nguồn -> CDC -> Kafka -> Delta -> serving | Snapshot đủ 200/2.000/300, đổi hạn mức làm Gold tăng version, doanh thu khớp SQL; dữ liệu vượt trần bị 422, Gold giữ nguyên; sửa lại thành công; replay hai lần không tăng dòng/manifest; insert/delete khách tạm truyền tới serving | [CP2/CP3](../evidence/cp2-cp3-data.txt) |
| Tài liệu và tìm kiếm thật | 49 tài liệu, 384 chiều; câu hỏi người duyệt trả DOC-CREDIT-03 trong top 5; viewer thấy 35 tài liệu, analyst 46, admin 49; xóa rồi phục hồi tài liệu thành công | [Qdrant](../evidence/cp3-documents.txt) |
| DAG thật / metadata Airflow | contract_check failed ở try_number=1; silver_to_gold/publish upstream_failed; Gold không đổi; sửa nguồn -> cả 5 task success | [Airflow](../evidence/cp3-airflow.txt) |
| Khởi động lại | Lệnh manage.py up chạy lại exit 0; seed/khóa không bị đổi; bộ Data đầy đủ chạy lại đạt | [Runtime](../evidence/cp2-cp3-runtime.txt) |

Bronze trong log cuối lớn hơn 2.500 vì đã giữ các sự kiện update/delete từ những lượt kiểm trước; đây là dữ liệu append-only, không phải thêm dòng nguồn trùng. Script kiểm chỉ tạo/xóa khách tạm và khôi phục hạn mức gốc.

## Các lỗi thật đã gặp và cách sửa

1. Kafka không ghi được bootstrap.checkpoint vào volume mới do quyền root: mount thư mục /var/lib/kafka vốn thuộc appuser, log data trong thư mục con; volume thử cũ được sửa owner một lần.
2. pg_isready báo sẵn sàng ở temporary server lúc init nhưng TCP Postgres chưa mở: seed chờ kết nối TCP trước transaction, Airflow init đợi seed hoàn tất.
3. Connect nhận config rồi status còn 404 trong lúc worker assignment: chờ các trạng thái tạm 404/409/503, chỉ kết thúc khi connector và mọi task RUNNING.
4. Console Windows dùng cp1252 gây UnicodeEncodeError ở script Core có tiếng Việt: gọi các script con bằng python -X utf8.
5. TEI restart khi limit 1.200 MiB và dùng nhiều tokenizer worker: đặt 2 GiB, 2 worker và batch token 1.024; sau đó healthy và kiểm semantic/index đạt.

## Giới hạn và phần tích hợp còn lại

Sau review PR #4: pipeline chờ LiteLLM healthy, các service Airflow đọc Fernet key bắt buộc từ env, key được sinh một lần và giữ qua restart. TEAM đã có thông tin vai Data và tài liệu `docs/PR4-REVIEW.md` đối chiếu từng góp ý. Regression sau sửa đạt **27 test**, gồm 9 ca bổ sung về sinh/giữ/kiểm định Fernet key. Bằng chứng mới được lưu riêng ở `evidence/pr4-review-tests.xml` và `evidence/pr4-review-validation.txt`; các log 18 test/CDC trước đó giữ nguyên theo thời điểm chạy.

- Nhánh Data đã đồng bộ main 9ce62fb (Core PR #2) bằng merge giữ lịch sử. Có thể chạy Core + Data bằng scripts/data/manage.py ngay trên nhánh; kiểm thử thật đã chạy trên project/volume riêng với bản ghép Core/Observability và Data. Gateway/Agent/Observability đầy đủ tiếp tục thuộc vòng CP7.
- Pipeline là một worker/replica, chưa hỗ trợ nhiều writer đồng thời. Kafka có một partition mỗi topic; không tăng partition khi đang dùng dữ liệu lab.
- Postgres và MinIO không có transaction phân tán: nếu lỗi sau commit serving nhưng trước manifest, API vẫn đọc Gold cũ; retry publish để đồng bộ. Không vacuum version đang được manifest tham chiếu.
- Qdrant cập nhật theo batch, không atomic toàn collection; retry khi gián đoạn. TEI tự cắt input theo giới hạn 128 token của mô hình, payload vẫn giữ toàn văn; truy xuất chính sách bắt buộc đã kiểm đạt.
- Chưa chạy 10 case Agent ba lần, trace Agent/Langfuse hoặc demo toàn bộ 22 service: đó là bước tích hợp CP4–CP7 cùng các vai khác. Không coi log phần Data là bằng chứng hoàn tất toàn bài.
