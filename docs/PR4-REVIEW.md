# Phản hồi review PR #4

Review: [6351829387](https://github.com/wewewewe07/GD2-Track2-Day28-NhomABC-Capstone-Lab/pull/4#pullrequestreview-6351829387).

| Góp ý | Thay đổi / trách nhiệm tích hợp |
|---|---|
| DAG tài liệu chạy trước LiteLLM sẵn sàng | `pipeline.depends_on.litellm` yêu cầu service_healthy. Scheduler đã phụ thuộc pipeline healthy. Lệnh Data `up` hoàn tất Core/virtual key trước khi dựng Data. Điều phối full profile của nhóm cần giữ cùng thứ tự cấp key trước scheduler. |
| Airflow đang dùng Fernet key rỗng | Cả ba service Airflow dùng AIRFLOW_FERNET_KEY từ env, bắt buộc không rỗng. Thêm init idempotent, kiểm định dạng, giữ khóa qua restart; không log hay commit khóa. |
| File chung có thể xung đột khi ghép PR #2/#3 | `main` vẫn ở f76d319 lúc kiểm nên chưa có conflict thực tế. Đã ghi hướng dẫn ghép theo hợp các biến/rule và rebase sau khi Core/Observability vào main; giữ nhánh Data riêng. |
| Thông tin thành viên / bằng chứng cộng tác | TEAM.md có Giang Thái Sơn, 2A202603964, son309 và vai Data. Phân công review được ghi riêng với review thực tế; không đánh dấu đã review PR của người khác khi chưa thực hiện. |
| TEI CPU và CP7 | Giữ tùy chọn TEI 384 chiều. Báo cáo Data và log riêng tiếp tục là đầu vào cho báo cáo nhóm; 22 service/10 case × 3/Grafana/trace thuộc vòng tích hợp của nhóm. |

Bằng chứng sau sửa: `evidence/pr4-review-tests.xml`, `evidence/pr4-review-validation.txt`. Các log CP2/CP3 trước đó được giữ nguyên theo thời điểm thực thi.
