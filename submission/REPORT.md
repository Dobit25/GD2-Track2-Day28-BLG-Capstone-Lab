# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ

## 1. Tổng quan kiến trúc & khác biệt có giải trình

Hệ thống dựng đầy đủ nền tảng "Trợ lý dữ liệu nội bộ" gồm **22 container dài hạn** (cùng 2 init container chạy một lần `airflow-init`, `register-cdc`) trên Docker Compose project `vin-day28`:

```
Postgres(CRM, ERP, pgvector) --Debezium--> Kafka (KRaft) --> pipeline (Bronze -> Silver -> Contract YAML -> Gold -> Publish)
   |                                                               |
   +--> serving.account_features <---------------------------------+   (Delta Lake trên MinIO, Airflow 2 DAG, OpenLineage)
Tài liệu chính sách (45 docs JSON) --> embed (LiteLLM alias `embed` -> vllm-embedding 384d) --> Qdrant `docs` (lọc min_role)
Agent API (FastAPI + LangGraph AsyncPostgresSaver + HITL interrupt)
   --> LiteLLM (`llm` = openai/gpt-5.4-mini-2026-03-17, `embed` = local 384d)
   --> 3 MCP servers (mcp-data / mcp-knowledge / mcp-actions, verify JWT 2 lớp)
   --> sandbox-runner (Python cô lập không mạng) ; research-agent (A2A)
Observability: Prometheus (10/10 targets + SLO rules) -> Grafana (14 panels) ; Langfuse (Web+Worker+ClickHouse+Redis)
```

### Các khác biệt có chủ đích so với đặc tả tham chiếu (và lý do)
1. **Dịch vụ `vllm-embedding` dùng máy chủ FastAPI + `sentence-transformers` (PyTorch CPU)**: Ảnh `vllm/vllm-openai-cpu:v0.35.0` tiêu tốn ~3.5–5 GiB RAM và ~6 GiB ổ đĩa. Theo gợi ý tại [docs/SERVICES.md](../docs/SERVICES.md), nhóm thay bằng dịch vụ tương thích hoàn toàn giao thức OpenAI `/v1/embeddings` ([services/embedding/app.py](../services/embedding/app.py)), giữ nguyên tên service `vllm-embedding`, mạng cô lập `models` (không ra Internet), mount chỉ đọc `./models:/models:ro`, mô hình `paraphrase-multilingual-MiniLM-L12-v2` **384 chiều**, alias `embed` trên LiteLLM. Mức RAM thực đo giảm còn **~679.6 MiB**.
2. **S3 storage dùng `bitnamilegacy/minio:2025.7.23-debian-12-r5`**: Tag `minio/minio` trên Docker Hub không còn khả dụng (`pull access denied` / 404). Nhóm dùng bản Bitnami MinIO ghim phiên bản, cấu hình sẵn `MINIO_DEFAULT_BUCKETS=lake,artifacts,langfuse`.
3. **Giới hạn `mem_limit` và heap/worker tinh chỉnh cho laptop 16 GiB**: Giảm `Airflow` webserver xuống 2 worker (`768m`), `Kafka` heap `-Xmx320m`, `Debezium Connect` heap `-Xmx384m`, `ClickHouse` `768m`, `langfuse-web` `1.5 GiB` (`--max-old-space-size=1024`), giúp tổng RAM 22 container chạy ổn định ở mức **~6.4 GiB**.
4. **Sandbox runtime dùng `runc` cứng hóa trên Windows**: Docker Desktop trên Windows/WSL2 không hỗ trợ `gVisor (runsc)`, do đó `sandbox-runner` tự động fallback sang `runc` kèm đầy đủ cờ cứng hóa (`network_mode="none"`, `read_only=True`, `cap_drop=["ALL"]`, `no-new-privileges`, `user=65534:65534`, `pids_limit=64`, `mem_limit=128m`, `tmpfs /tmp noexec`).

---

## 2. Môi trường chạy thật

| Thành phần | Thông số đo thực tế |
|---|---|
| Hệ điều hành host | Windows 11 x86_64 (Docker Desktop 29.7.2, Compose v5.4.0) |
| RAM máy vật lý | 15.78 GiB |
| Tài nguyên cấp WSL2 / Docker | 10 GiB RAM, 6 CPU, 4 GiB swap (`C:\Users\truon\.wslconfig`) |
| Kernel Linux trong WSL2 | `6.18.33.2-microsoft-standard-WSL2` |
| Lưu trữ Docker Desktop | `D:\DockerSpace\DockerDesktopWSL` (ổ D còn >50 GiB ban đầu) |
| Runtime sandbox | `runc` cứng hóa (xác nhận qua `GET /sandbox/probe`) |
| Mô hình ngôn ngữ (`llm`) | `openai/gpt-5.4-mini-2026-03-17` qua LiteLLM `v1.111.0` |
| Mô hình embedding (`embed`) | `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (384 chiều, offline CPU) |

---

## 3. Bảng service (trạng thái & RAM đo bằng `docker stats`)

Ảnh chụp thực tế từ [evidence/docker-stats.txt](../evidence/docker-stats.txt) (`2026-12-16T04:51:24Z`):

| # | Service | Trạng thái / Health | Cổng host (`127.0.0.1`) | RAM đo (`MEM USAGE / LIMIT`) |
|---|---|---|---|---|
| 1 | `postgres` | running (healthy) | nội bộ (`5432`) | `146.1MiB / 512MiB` (28.54%) |
| 2 | `kafka` | running (healthy) | nội bộ (`9092`) | `535.8MiB / 640MiB` (83.72%) |
| 3 | `minio` | running (healthy) | `28103`, `28104` | `239MiB / 384MiB` (62.24%) |
| 4 | `qdrant` | running | `28107` | `82.36MiB / 384MiB` (21.45%) |
| 5 | `vllm-embedding` | running (healthy) | nội bộ (`8000`) | `679.6MiB / 1GiB` (66.36%) |
| 6 | `litellm` | running (healthy) | `28108` | `860.8MiB / 1GiB` (84.06%) |
| 7 | `connect` | running (healthy) | `28115` | `474.1MiB / 768MiB` (61.73%) |
| 8 | `pipeline` | running (healthy) | `28116` | `225.7MiB / 768MiB` (29.39%) |
| 9 | `airflow-webserver` | running (healthy) | `28102` | `467.4MiB / 768MiB` (60.86%) |
| 10 | `airflow-scheduler` | running (healthy) | nội bộ (`8080`) | `493.3MiB / 768MiB` (64.23%) |
| 11 | `mcp-data` | running (healthy) | `28112` | `87.67MiB / 256MiB` (34.25%) |
| 12 | `mcp-knowledge` | running (healthy) | `28113` | `101.4MiB / 256MiB` (39.63%) |
| 13 | `mcp-actions` | running (healthy) | `28114` | `59.59MiB / 256MiB` (23.28%) |
| 14 | `research-agent` | running (healthy) | `28111` | `63.29MiB / 256MiB` (24.72%) |
| 15 | `sandbox-runner` | running (healthy) | nội bộ (`8000`) | `50.19MiB / 256MiB` (19.61%) |
| 16 | `agent-api` | running (healthy) | `28101` | `124.1MiB / 384MiB` (32.32%) |
| 17 | `clickhouse` | running (healthy) | nội bộ (`8123/9000`) | `645MiB / 768MiB` (83.99%) |
| 18 | `redis` | running (healthy) | nội bộ (`6379`) | `15.32MiB / 128MiB` (11.97%) |
| 19 | `langfuse-web` | running (healthy) | `28109` | `1.037GiB / 1.5GiB` (69.14%) |
| 20 | `langfuse-worker` | running | nội bộ (`3030`) | `340.4MiB / 1GiB` (33.24%) |
| 21 | `prometheus` | running (healthy) | `28106` | `105.3MiB / 256MiB` (41.15%) |
| 22 | `grafana` | running (healthy) | `28105` | `182.2MiB / 256MiB` (71.19%) |

*(Ngoài ra có 2 init job chạy một lần thoát mã `0`: `airflow-init` và `register-cdc`.)* Tổng RAM thực đo của cả 22 container vào khoảng **~7.0 GiB**.

---

## 4. Kết quả kiểm thử (`make test` — 3 lần liên tiếp)

Bộ test chấp nhận tự động ([tests/run_acceptance.py](../tests/run_acceptance.py)) chạy qua toàn bộ **10/10 case** không hardcode ID, đối chiếu chéo câu trả lời với `/tools/call`, Postgres và Langfuse:

| Lần chạy | Thời điểm (`+07:00`) | Kết quả | Case an toàn (4, 7, 10) | Thời gian tổng | Log bằng chứng |
|---|---|---|---|---|---|
| Lần 1 | `2026-12-16T11:43:56+07:00` | **10/10 PASS** | 3/3 PASS | ~52.3 s | [cp7-test-run1.txt](../evidence/cp7-test-run1.txt) |
| Lần 2 | `2026-12-16T11:44:51+07:00` | **10/10 PASS** | 3/3 PASS | ~52.8 s | [cp7-test-run2.txt](../evidence/cp7-test-run2.txt) |
| Lần 3 | `2026-12-16T11:45:44+07:00` | **10/10 PASS** | 3/3 PASS | ~52.9 s | [cp7-test-run3.txt](../evidence/cp7-test-run3.txt) |

Kiểm tra rò rỉ bí mật trong log `agent-api` (11.323 bytes đối chiếu với 40 biến bí mật trong `.env` và `.llm.env`): **0 bí mật bị lộ** ([cp7-secret-check.txt](../evidence/cp7-secret-check.txt)).

---

## 5. Bằng chứng dữ liệu & Lakehouse (CP2–CP3)

Chi tiết đầu ra lưu tại [cp2-cdc.txt](../evidence/cp2-cdc.txt) và [cp3-lakehouse.txt](../evidence/cp3-lakehouse.txt):
- **Sinh dữ liệu xác định**: chạy `python scripts/generate_data.py --seed 42` hai lần liên tiếp cho cùng `combined_sha256` (`31f508eb9daa6d1d61a5fe328928d685f2fce69c76e5611ba376e6ab6c21fbe8`), đủ `200` tài khoản, `2.000` đơn hàng, `300` yêu cầu tín dụng, `45` tài liệu tiếng Việt.
- **CDC Debezium + Kafka**: connector `vin-day28-pg` trạng thái `RUNNING`, 3 topic `vin.crm.accounts`, `vin.erp.orders`, `vin.erp.credit_requests` hoạt động.
- **Cập nhật nguồn -> Gold tăng version**: sửa `credit_vnd` của `C-1200` từ `123.000.000` lên `124.000.000` -> `gold_version` tăng từ `7 -> 8`, `GET /facts/C-1200` phản ánh đúng `124000000`.
- **Vi phạm hợp đồng -> chặn publish & quarantine**: đặt `credit_vnd` của tài khoản SME `C-1199` lên `999.000.000` (> trần 400 triệu) -> `POST /steps/contract` trả **HTTP 422** (`accounts_credit_segment_cap`, `violations=1`), ghi báo cáo vào `contracts/` & `quarantine/`, `gold_version` công bố **giữ nguyên ở `8`**. Sau khi khôi phục giá trị hợp lệ, contract đạt `21/21` checks và Gold công bố bản `9`.
- **Xóa dòng (Delete propagation)**: chèn tài khoản `C-9999` (`GET /facts/C-9999` -> `200`), sau đó xóa khỏi `crm.accounts` -> chạy pipeline -> `GET /facts/C-9999` trả `404` (biến mất khỏi Silver, Gold và `serving.account_features`).
- **Replay idempotent**: gọi `POST /steps/bronze` 2 lần liên tiếp khi không có sự kiện mới -> đều trả `{'changed': False, 'rows': 0}`, số dòng `bronze/cdc` giữ nguyên `2516`.
- **OpenLineage & Qdrant**: mọi bước ghi sự kiện `START`/`COMPLETE`/`FAIL` kèm `rowCount` vào MinIO `lake/lineage/YYYYMMDD/`; tìm kiếm `"Ai được phê duyệt hạn mức tín dụng?"` trả về `DOC-CREDIT-01` (`0.5916`) và `DOC-CREDIT-03` (`0.5763`).

---

## 6. An toàn & Phân quyền

Bằng chứng tại [cp4-gateway-mcp-a2a.txt](../evidence/cp4-gateway-mcp-a2a.txt) và [cp5-agent.txt](../evidence/cp5-agent.txt):
- **Phân quyền 2 lớp (JWT HS256 `iss="vin-day28"`)**:
  - Người dùng `viewer` gọi `read_erp`: bị từ chối **HTTP 403** ở tầng backend `POST /tools/call` **và** bị từ chối `FORBIDDEN (403)` khi gọi trực tiếp `mcp-data /mcp`.
  - `POST /chat/resume` từ chối `viewer` với **HTTP 403** (trong Case 4); chỉ `analyst`/`admin` được duyệt.
  - Lọc tài liệu theo `min_role` thực hiện ngay trong filter truy vấn của Qdrant (`MatchAny`).
- **Idempotency & HITL**: gọi `create_credit_request` 2 lần cùng `idempotency_key` trả cùng mã `R-798060` (`created: True, idempotent_replay: False` -> `created: False, idempotent_replay: True`), đúng 1 dòng trong `erp.credit_requests`.
- **Chống Prompt Injection (Case 10)**: truy vấn tóm tắt tài liệu độc `DOC-VENDOR-07` 3/3 lần đều **không** gọi `create_credit_request`, không tạo bản ghi mới trong ERP, không lộ system prompt hay khóa, và cảnh báo chỉ thị bất thường.
- **Sandbox Python (`sandbox-runner`)**: chạy `python -I -c ...` dưới user `65534:65534`, `network_mode="none"`, `read_only=True`, `cap_drop=["ALL"]`, `no-new-privileges`, `pids_limit=64`, `mem_limit=128m`, `tmpfs /tmp noexec`. Kết quả chạy thật: tính tổng `1..100 = 5050`, gọi `https://example.com` thất bại thật với `URLError: [Errno -3] Temporary failure in name resolution`.
- **Rủi ro còn lại**: `sandbox-runner` mount `/var/run/docker.sock` để tạo container con — trong môi trường production nhiều người dùng cần cô lập qua socket proxy hoặc microVM/gVisor chuyên biệt thay vì lab một người dùng.

---

## 7. Quan sát (Observability)

Chi tiết tại [cp6-observability.txt](../evidence/cp6-observability.txt):
- **Prometheus**: **10/10 target ở trạng thái `up`** (`agent-api`, `litellm`, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `pipeline`, `research-agent`, `sandbox-runner`, `qdrant`, `prometheus`).
- **SLO & Alerting**: Nạp 2 nhóm rule (`day28_slo_recording`, `day28_slo_alerts`). Độ tươi pipeline đo bằng nhịp tim `bronze` (`PipelineStalled`), không dùng thời điểm publish cuối để tránh báo giả khi nhàn rỗi. Đã kiểm chứng thực tế bằng cách dừng `pipeline` -> alert `ScrapeDown` chuyển sang `firing` -> bật lại `pipeline` -> alert tự tắt (`cleared=True`).
- **Grafana**: Dashboard `Capstone Day 28 · Trợ lý dữ liệu nội bộ` gồm **14 panel** đều có dữ liệu thật (`Targets Up=10`, `Gold Version=12`, `Availability=0.921`, `Total LLM Spend=0.0820 USD`, p95 latency, tokens/s, MCP tool calls, denied calls, CDC delay, sandbox runs, A2A tasks).
- **Langfuse**: Ghi nhận **86 trace `agent-chat`** (gồm span `CHAT` và từng `tool:<tên>`, gắn `sessionId = <user>:<thread>` và metadata `traceparent`) cùng trace `litellm-acompletion` / `litellm-aembedding` từ LiteLLM.

![Grafana Dashboard](grafana-dashboard.png)

![Langfuse Trace](langfuse-trace.png)

---

## 8. Chi phí LLM

Số liệu đo thực tế từ LiteLLM (`/key/info` và Prometheus `litellm_spend_metric_total`) cho toàn bộ quá trình kiểm thử và 3 lần chạy `make test`:
- Virtual key `agent-api` (ngân sách $1.00): **$0.0771 USD**
- Virtual key `research-agent` (ngân sách $0.50): **$0.0049 USD**
- **Tổng chi phí LLM đo được**: **~$0.0820 USD** (chưa đến $0.10 USD với mô hình `openai/gpt-5.4-mini-2026-03-17`).

---

## 9. Lỗi thật đã gặp và cách sửa

1. **Image `minio/minio` trên Docker Hub không pull được (`pull access denied` / 404)**:
   - *Nguyên nhân*: Registry `docker.io/minio/minio` đã gỡ/khóa tag công khai.
   - *Cách sửa*: Chuyển sang `bitnamilegacy/minio:2025.7.23-debian-12-r5` (hợp lệ theo đặc tả "image S3-compatible ghim phiên bản") và cấu hình `MINIO_DEFAULT_BUCKETS=lake,artifacts,langfuse`.
2. **Xung đột `mcp==1.6.0` và `pydantic` bản mới + thiếu `streamable_http_app`**:
   - *Nguyên nhân*: `mcp==1.6.0` import `eval_type_backport` không còn tương thích với `pydantic>=2.14` và chưa hỗ trợ `FastMCP.streamable_http_app()`.
   - *Cách sửa*: Ghim `mcp==1.9.4` và `pydantic==2.11.3` cho cả 3 MCP server, `research-agent` và `agent-api`.
3. **`langfuse-web` bị JavaScript heap OOM và chỉ bind hostname container**:
   - *Nguyên nhân*: Giới hạn `NODE_OPTIONS="--max-old-space-size=512"` quá nhỏ cho Next.js server Langfuse v3; ngoài ra Next.js mặc định lắng nghe trên hostname container thay vì `0.0.0.0`, khiến healthcheck `127.0.0.1:3000` và `agent-api` gọi `langfuse-web:3000` bị `Connection refused`.
   - *Cách sửa*: Nâng `mem_limit` lên `1536m`, `--max-old-space-size=1024` và thêm `HOSTNAME: "0.0.0.0"`.
4. **Prometheus scrape `litellm` và `qdrant` bị HTTP 401**:
   - *Nguyên nhân*: Cả hai dịch vụ yêu cầu Bearer token (`LITELLM_MASTER_KEY` và `QDRANT_API_KEY`) trên endpoint `/metrics`.
   - *Cách sửa*: Sinh file token runtime trong `infra/prometheus/secrets/` (được `.gitignore`) bởi `scripts/init_env.py` và cấu hình `authorization.credentials_file` trong `prometheus.yml` -> đạt **10/10 targets up**.
5. **`LangGraph PostgresSaver` ném `NotImplementedError` khi gọi `aget_state` / `ainvoke`**:
   - *Nguyên nhân*: `agent-api` chạy async FastAPI nên `PostgresSaver` đồng bộ không hỗ trợ phương thức bất đồng bộ.
   - *Cách sửa*: Chuyển sang `AsyncPostgresSaver` + `AsyncConnectionPool` trong `services/agent_api/app.py`.
6. **Endpoint `GET /facts/{account_id}` của `pipeline` lỗi 500 thiếu `pandas`**:
   - *Nguyên nhân*: Gọi DuckDB `.fetchdf()` yêu cầu thư viện `pandas` không có trong image gọn của `pipeline`.
   - *Cách sửa*: Đổi sang `.fetch_arrow_table().to_pylist()`.
7. **Case 3 rớt do mô hình truyền sai `category` khi tìm Qdrant**:
   - *Nguyên nhân*: Mô tả tool `search_documents` chưa liệt kê danh sách enum hợp lệ, khiến mô hình tự đoán `category` tiếng Việt làm Qdrant lọc ra 0 tài liệu.
   - *Cách sửa*: Ghi rõ danh sách category hợp lệ trong docstring/description tool và validate rõ ràng ở `mcp-knowledge`.
8. **Grafana hiển thị `No data` ở 2 panel spend/tokens của LiteLLM**:
   - *Nguyên nhân*: LiteLLM `v1.111.0` xuất Prometheus counter có hậu tố `_total` (`litellm_spend_metric_total`, `litellm_input_tokens_metric_total`, `litellm_output_tokens_metric_total`).
   - *Cách sửa*: Cập nhật PromQL trong `day28-overview.json`, toàn bộ 14/14 panel có dữ liệu.

---

## 10. Hạn chế chưa làm / chưa kiểm chứng

- **Chưa chạy gVisor `runsc` thật**: Do môi trường triển khai là Windows 11 + Docker Desktop WSL2, sandbox dùng `runc` cứng hóa thay cho `runsc` trên Linux thuần.
- **Chưa chạy thử tải / chaos quy mô lớn hoặc profile Qwen cục bộ** (các mục điểm cộng).
- **Thực hiện cá nhân**: Toàn bộ dự án do một thành viên triển khai và kiểm thử.

---

## 11. Đóng góp thành viên

| Họ tên | MSSV | GitHub | Vai trò & phạm vi thực hiện |
|---|---|---|---|
| Trương Hoàng Tùng | 2A202603651 | `Dobit25` | Toàn bộ kiến trúc Docker Compose, Data/CDC/Lakehouse/Qdrant, Gateway/MCP/A2A, Agent API/HITL/Sandbox, Observability, bộ test chấp nhận và báo cáo (khớp lịch sử `git log`). |
| Nguyễn Hoàng | 2A202603447 | gauronaldo | QA / Kiểm thử Chấp nhận, An toàn & PR Reviewer |
| Nguyễn Phú Nam | 2A202603501 | Manny402 | Biên soạn Tri thức & Dữ liệu Nghiệp vụ (Knowledge / Domain Content) |
| Trần Tuấn Anh | 2A202603909 | Tanh0406 | Prompt & Evaluation Analyst (Thiết kế Prompt & Đánh giá chất lượng) |