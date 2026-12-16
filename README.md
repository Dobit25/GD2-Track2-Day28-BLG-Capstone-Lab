# Capstone Day 28 · Trợ lý dữ liệu nội bộ

Nền tảng trợ lý dữ liệu nội bộ chạy trọn gói bằng Docker Compose (`vin-day28`, **22 container**), tích hợp luồng dữ liệu **Postgres WAL (Debezium CDC) -> Kafka -> Delta Lake trên MinIO (Bronze / Silver / Contract YAML / Gold / Publish) -> Airflow**, tìm kiếm ngữ nghĩa tài liệu chính sách phân quyền **Qdrant** (embedding 384 chiều qua LiteLLM), **Agent API** (FastAPI + LangGraph `AsyncPostgresSaver` + Human-in-the-Loop), **3 MCP server** (`mcp-data`, `mcp-knowledge`, `mcp-actions`), **A2A `research-agent`**, **`sandbox-runner`**, và quan sát **Prometheus + Grafana + Langfuse**.

## Thành viên thực hiện

| Họ tên | MSSV | GitHub | Vai trò |
|---|---|---|---|
| Trương Hoàng Tùng | 2A202603651 | `Dobit25` | Toàn bộ hệ thống (Platform, Data/CDC/Lakehouse, Gateway/MCP/A2A, Agent/HITL/Sandbox, Observability, Kiểm thử & Báo cáo) |
| Nguyễn Hoàng | 2A202603447 | gauronaldo | QA / Kiểm thử Chấp nhận, An toàn & PR Reviewer |
| Nguyễn Phú Nam | 2A202603501 | Manny402 | Biên soạn Tri thức & Dữ liệu Nghiệp vụ (Knowledge / Domain Content) |
| Trần Tuấn Anh | 2A202603909 | Tanh0406 | Prompt & Evaluation Analyst (Thiết kế Prompt & Đánh giá chất lượng) |

Xem thêm: [Báo cáo tổng kết (submission/REPORT.md)](submission/REPORT.md) · [Bằng chứng CP1–CP7 (evidence/)](evidence/) · [Định nghĩa tầng Gold (docs/GOLD-DEFINITION.md)](docs/GOLD-DEFINITION.md).

---

## Hướng dẫn chạy từ máy trống (<= 10 lệnh)

**Yêu cầu:** Docker Desktop / Docker Engine (`docker compose` v2), Python 3.11+ (cài sẵn `httpx`), `make`, >= 10 GiB RAM cấp cho Docker, ~25 GiB đĩa trống.

```bash
# 1. Clone repo
git clone https://github.com/Dobit25/GD2-Track2-Day28-BLG-Capstone-Lab.git
cd GD2-Track2-Day28-BLG-Capstone-Lab

# 2. Tạo file .llm.env (CHỈ chứa API key mô hình của bạn, không commit)
cat << 'EOF' > .llm.env
LLM_API_KEY=<YOUR_API_KEY>
LLM_MODEL=openai/gpt-5.4-mini-2026-03-17
EOF
chmod 600 .llm.env

# 3. Cài thư viện chạy script/test phía host (nếu máy chưa có)
pip install httpx

# 4. Tải mô hình embedding 384 chiều vào ./models (chỉ 1 lần)
make models

# 5. Khởi chạy toàn bộ 22 container, sinh dữ liệu xác định, seed Postgres,
#    cấp virtual key LiteLLM và chạy lượt pipeline CDC + Qdrant đầu tiên
make up

# 6. Kiểm tra các checkpoint CP1–CP6
make verify

# 7. Chạy bộ test chấp nhận 10 case (tests/ACCEPTANCE.md)
make test
```

Các lệnh vận hành khác:
- `make status`: xem trạng thái toàn bộ container.
- `make stop`: dừng stack (giữ volume).
- `make clean`: dừng và xóa toàn bộ volume (`docker compose down -v`).

---

## Bảng cổng dịch vụ (`127.0.0.1`)

| Dịch vụ | Cổng host | Ghi chú |
|---|---|---|
| `agent-api` | `http://127.0.0.1:28101` | API chính (`/auth/login`, `/chat`, `/chat/resume`, `/tools/call`, `/sandbox/probe`) |
| `airflow-webserver` | `http://127.0.0.1:28102` | Giao diện Airflow (`admin` / mật khẩu trong `.env`) |
| `minio` (API / Console) | `127.0.0.1:28103` / `28104` | S3 API và MinIO Console (buckets `lake`, `artifacts`, `langfuse`) |
| `grafana` | `http://127.0.0.1:28105` | Dashboard `Capstone Day 28` (14 panel) |
| `prometheus` | `http://127.0.0.1:28106` | Metrics & SLO Alerts (10/10 targets up) |
| `qdrant` | `http://127.0.0.1:28107` | Vector DB collection `docs` (384 chiều, bảo vệ bằng `api-key`) |
| `litellm` | `http://127.0.0.1:28108` | LLM & Embedding gateway (alias `llm`, `embed`) |
| `langfuse-web` | `http://127.0.0.1:28109` | Trace & span (`agent-chat`, `litellm-acompletion`) |
| `research-agent` | `http://127.0.0.1:28111` | A2A agent (`/.well-known/agent-card.json` công khai, `POST /` cần `A2A_TOKEN`) |
| `mcp-data` | `http://127.0.0.1:28112/mcp` | MCP CRM / ERP / Gold / Lineage |
| `mcp-knowledge` | `http://127.0.0.1:28113/mcp` | MCP tìm kiếm tài liệu Qdrant lọc theo `min_role` |
| `mcp-actions` | `http://127.0.0.1:28114/mcp` | MCP tạo yêu cầu hạn mức idempotent |
| `connect` | `http://127.0.0.1:28115` | Debezium Connect REST API |
| `pipeline` | `http://127.0.0.1:28116` | Lakehouse & Docs pipeline API (FastAPI + DuckDB + Delta Lake) |

---

## Kết quả đạt được

- **22/22 container** khởi động lặp lại được bằng `make up`, bind cổng chỉ trên `127.0.0.1`.
- **10/10 case chấp nhận** đạt **3 lần liên tiếp** (`make test`), gồm đủ 3 case an toàn (HITL + idempotency, phân quyền 2 lớp `viewer` bị 403, chống prompt injection `DOC-VENDOR-07`).
- **Prometheus 10/10 targets UP**, alert `ScrapeDown` đã thử tắt/bật thực tế, **Grafana 14/14 panel** có dữ liệu, **Langfuse** ghi nhận trace `agent-chat` kèm span tool.
