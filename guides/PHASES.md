# 7 chặng và checkpoint

Mỗi chặng kết thúc bằng **bằng chứng** (log/đầu ra thật) lưu trong `evidence/` (văn bản hoặc ảnh, không chứa bí mật). Làm tuần tự; chặng sau cần chặng trước.

## CP1 · Core
Postgres+pgvector (wal_level=logical, vai trò, schema), MinIO (3 bucket), Qdrant (có API key), `vllm-embedding` (embedding serving, 384 chiều), LiteLLM (alias `llm` và `embed`, virtual key có ngân sách).
Tự kiểm: `pg_isready`; `\dx` có `vector`; Qdrant từ chối khi thiếu `api-key`; LiteLLM `/health/liveliness` OK, key sai -> 401, một lệnh chat qua alias `llm` trả lời được; `POST /v1/embeddings` với model `embed` trả vector đúng 384 chiều và ghi spend; `/metrics/` có chuỗi `litellm_*`.
Bằng chứng: `evidence/cp1-core.txt`.

## CP2 · Dữ liệu và CDC
Bộ sinh dữ liệu xác định (hai lần chạy -> cùng checksum), nạp Postgres, Debezium connector `RUNNING`, ba topic `vin.*`, snapshot đủ dòng.
Tự kiểm: sửa `credit_vnd` một khách -> thấy sự kiện trong topic trong vài giây.

## CP3 · Lakehouse + Airflow
Pipeline 5 bước, hai DAG, contract YAML, lineage, quarantine, Qdrant `docs`.
Tự kiểm (đây là phần hay mất điểm):
1. Sửa nguồn -> trong ~1–2 phút `gold_version` tăng và `GET /facts/<id>` đổi.
2. Đặt `credit_vnd` vượt trần phân khúc -> DAG đỏ ở `contract_check`, `silver_to_gold` = upstream_failed, Gold **không** đổi, có quarantine. Sửa lại -> xanh, Gold công bố.
3. Xóa 1 khách -> biến mất khỏi Gold.
4. Chạy lại bronze 2 lần -> số dòng không đổi.
5. Tìm kiếm ngữ nghĩa "Ai được phê duyệt hạn mức tín dụng?" trả đúng tài liệu tín dụng.

## CP4 · Gateway, MCP, A2A
JWT dùng chung, 3 MCP server, `/mcp` trên LiteLLM chuyển tiếp JWT, research-agent. Chạy `make up-cp4`, sau đó `make verify-cp4`; kết quả được lưu ở `evidence/cp4-gateway-mcp-a2a.txt`.
Tự kiểm: `tools/list` thấy đủ công cụ; viewer gọi `read_erp` -> 403/từ chối ở **cả** backend và MCP trực tiếp; `create_credit_request` gọi 2 lần cùng key -> 1 dòng; agent card đọc được không cần token, gửi tác vụ cần token. Tác vụ research cần CP3 nạp tài liệu vào Qdrant.

## CP5 · Agent
agent-api, bộ nhớ Postgres, duyệt người, sandbox-runner.
Tự kiểm: chạy [tests/ACCEPTANCE.md](../tests/ACCEPTANCE.md) từng case thủ công; restart `agent-api` rồi hỏi "khách hàng đó" vẫn đúng; sandbox tính tổng và báo lỗi thật khi gọi mạng.

## CP6 · Quan sát
Prometheus 10/10 target up, SLO rule nạp, Grafana dashboard >= 12 panel có dữ liệu, Langfuse thấy trace `agent-chat` với span tool và trace LiteLLM.
Tự kiểm: tắt `pipeline` -> alert `PipelineStalled`/`ScrapeDown` chuyển trạng thái; bật lại -> hết.

## CP7 · Tích hợp và bàn giao
`make up` từ máy trống (xóa volume) -> `make test` đạt 10/10 ba lần liên tiếp; không có khóa trong log; báo cáo, demo. Xem [SUBMISSION.md](../SUBMISSION.md).

## Gợi ý chia thời gian
CP1–CP2 làm song song theo vai; CP3 và CP4 song song; CP5 cần CP3+CP4; CP6 có thể làm sớm từng phần (thêm metrics ngay khi viết service).
