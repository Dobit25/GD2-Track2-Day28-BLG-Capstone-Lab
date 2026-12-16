# Hướng dẫn chia việc & hoàn thiện cho nhóm 4 người

Nhánh `feat/capstone-foundation` đã dựng toàn bộ khung kiến trúc 22 container, script bootstrap, service lõi và bộ test chấp nhận khung. Để đảm bảo **điểm cộng tác (Phần G – 8đ)** và mỗi thành viên nắm chắc phần mình để vấn đáp, nhóm tách 4 nhánh tiếp theo từ `main` (sau khi merge PR khung này) theo phân công sau:

## Phân công 4 thành viên & PR kế tiếp

| Thành viên | Vai trò chính | Nhánh đề xuất | Việc cần hoàn thiện, kiểm thử & chụp bằng chứng |
|---|---|---|---|
| **Thành viên 1** (Bạn) | **Platform & Lead** | `feat/capstone-foundation` -> PR #1 | Review & hoàn thiện `docker-compose.yml`, `Makefile`, `scripts/bootstrap.py`, `scripts/init_env.py`; đảm bảo `make up` chạy sạch từ máy trống (`volumes` mới); merge PR sau khi cả nhóm review. |
| **Thành viên 2** | **Data & Lakehouse** | `feat/data-verification` -> PR #2 | Rà soát `scripts/generate_data.py`, `contracts/*.yaml`, `services/pipeline/app.py`, `dags/*.py`. Chạy test CP2–CP3: sửa CRM -> thấy `gold_version` tăng, test xóa khách -> biến mất khỏi Gold, test vượt trần -> HTTP 422 + quarantine + Gold giữ nguyên; lưu log vào `evidence/cp2-cp3.txt`. |
| **Thành viên 3** | **Gateway, MCP, A2A & Agent** | `feat/agent-security-tuning` -> PR #3 | Rà soát `services/common/auth.py`, 3 MCP servers, `research-agent`, `sandbox-runner`, `agent-api`, system prompt tiếng Việt. Chạy CP4–CP5: kiểm chứng ma trận quyền 2 lớp, test idempotency, memory sau restart, prompt injection, tinh chỉnh `max_tokens` / prompt cho model thật của nhóm; lưu `evidence/cp4-cp5.txt`. |
| **Thành viên 4** | **Observability, Tests & Report** | `feat/obs-acceptance-report` -> PR #4 | Hoàn thiện `infra/prometheus/slo.yaml`, `infra/grafana/provisioning/dashboards/day28-overview.json`, Langfuse trace check, chạy `make verify` và **3 lần `make test` liên tiếp** (kèm timestamp vào `evidence/`), chụp ảnh Grafana & Langfuse, tổng hợp `submission/REPORT.md` theo [REPORT_TEMPLATE.md](../REPORT_TEMPLATE.md). |

## Quy tắc Git / PR bắt buộc
1. Mọi thành viên tạo nhánh riêng, mở Pull Request vào `main`, có ít nhất 1 thành viên khác review & approve trước khi merge.
2. Không squash commit để giữ nguyên lịch sử đóng góp (`git log --format='%an'`).
3. Không bao giờ commit `.env`, `.llm.env`, `*.key`, hoặc dán API key vào log trong `evidence/`.
4. Điền đầy đủ thông tin nhóm vào [TEAM.md](../TEAM.md).

