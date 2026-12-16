# Capstone Day 28 · Trợ lý dữ liệu nội bộ (repo học viên)

Nhóm 3–6 người dựng lại **toàn bộ** một nền tảng "trợ lý dữ liệu nội bộ" chạy bằng Docker Compose trên laptop, rồi nộp **link repo công khai** lên LMS.

Stack gồm hạ tầng lõi CP1, dữ liệu và CDC của CP2, Lakehouse và Airflow của CP3, gateway/MCP/A2A của CP4 và hội thoại có bộ nhớ, bước duyệt và sandbox của CP5.

## Chạy checkpoint CP1

Mở Docker Desktop. Để kiểm thử chat qua alias `llm`, tạo `.llm.env` trong thư mục repo với quyền `600` và đặt `LLM_API_KEY` của nhà cung cấp bạn dùng. Mặc định LiteLLM gọi DeepSeek API với `LLM_MODEL=deepseek/deepseek-flash`, hiện trỏ đến DeepSeek V4.1 Flash 1214. Nếu dùng key OpenRouter, đặt thêm `LLM_MODEL=openrouter/deepseek/deepseek-v4.1-flash-1214` trong cùng file. Giữ file trên máy.

```bash
make up-cp3
make verify
```

`make up-cp3` tự sinh bí mật nội bộ trong `.env`, tải mô hình embedding vào `models/` trong lần đầu và chờ các dịch vụ sẵn sàng. `make verify` chạy kiểm tra CP1, tạo một virtual key tạm có ngân sách 0,50 USD, thu hồi key sau khi kiểm tra và ghi kết quả đạt vào [evidence/cp1-core.txt](evidence/cp1-core.txt).

| Dịch vụ | Địa chỉ từ máy |
|---|---|
| MinIO S3 / Console | `127.0.0.1:28103` / `127.0.0.1:28104` |
| Qdrant | `127.0.0.1:28107` |
| LiteLLM | `127.0.0.1:28108` |
| Debezium Connect (CP2) | `127.0.0.1:28115` |
| Airflow Webserver (CP3) | `127.0.0.1:28102` |
| Pipeline API (CP3) | `127.0.0.1:28116` |

`make up-core` và `make verify-core` kiểm tra Postgres, MinIO và Qdrant. Khi chưa có khóa mô hình chat, dùng `make verify-embedding` sau `make up` để kiểm thử đường embedding nội bộ. Dùng `make status` để xem trạng thái và `make stop` để dừng các dịch vụ, giữ nguyên dữ liệu.

## Chạy checkpoint CP2

```bash
make up-cp2
make verify-cp2
```

`make up-cp2` sinh dữ liệu với seed mặc định `28`, nạp CRM/ERP vào Postgres trước khi đăng ký Debezium, và khởi động Kafka Connect. Kafka dùng địa chỉ `kafka:9092` trong mạng Docker. Tài liệu chính sách đã sinh nằm ở `.work/cp2-data/28/documents.json` để CP3 nạp vào Qdrant.

Để thử seed khác, dùng Postgres và Kafka mới rồi đặt cùng giá trị `DATA_SEED` khi chạy hai lệnh. Seed được nạp một lần để các lần khởi động tiếp theo giữ được những thay đổi nguồn. Lệnh kiểm thử đối chiếu checksum, kiểm tra đủ ba snapshot, đo lúc một cập nhật hạn mức xuất hiện trên Kafka, rồi khôi phục hạn mức nguồn. Kết quả đạt được lưu vào [evidence/cp2-cdc.txt](evidence/cp2-cdc.txt).

## Chạy checkpoint CP3

```bash
make up-cp3
make verify-cp3
```

`make up-cp3` khởi động `vllm-embedding` và `litellm`, cấp phát virtual key `pipeline-embed` qua `litellm-keys-init`, build và chạy dịch vụ `pipeline` (`127.0.0.1:28116`), khởi tạo metadata Airflow rồi chạy `airflow-webserver` (`127.0.0.1:28102`) và `airflow-scheduler`.

`make verify-cp3` kiểm chứng luồng CDC Lakehouse (`vin_cdc_lakehouse`), chặn vi phạm contract (HTTP 422 không retry và ghi quarantine), lan truyền xóa khách hàng, tính idempotent khi chạy lại Bronze, lập chỉ mục & lọc vai trò trên Qdrant (`vin_documents_qdrant`), cùng OpenLineage và Prometheus metrics. Kết quả đạt được lưu vào [evidence/cp3-lakehouse.txt](evidence/cp3-lakehouse.txt).

## Chạy checkpoint CP4

```bash
make up-cp4
make test-cp4
make verify-cp4
```

`make up-cp4` khởi động stack đến CP3, cấp hai virtual key LiteLLM có ngân sách riêng cho agent-api và research-agent, rồi chạy `agent-api`, ba MCP server và `research-agent`. Các key nằm trong `.work/cp4-secrets/` với quyền hạn chế. Các cổng MCP, A2A và backend chỉ bind vào `127.0.0.1`.

`make verify-cp4` kiểm tra việc chuyển JWT qua LiteLLM, phân quyền ở backend lẫn MCP, truy vấn Gold đã công bố, tra tài liệu Qdrant, tính idempotent và một tác vụ research hoàn tất có trích nguồn. Tác vụ research cần mô hình chat theo hướng dẫn CP1. Kết quả đạt được ghi vào [evidence/cp4-gateway-mcp-a2a.txt](evidence/cp4-gateway-mcp-a2a.txt).

## Chạy checkpoint CP5

```bash
make up-cp5
```

Agent API ở `127.0.0.1:28101`. Đăng nhập với tài khoản `analyst` hoặc `viewer` và mật khẩu tương ứng trong `.env`. Dùng `POST /chat` với JWT và giữ `thread_id` để tiếp tục hội thoại. Khi nhận `approval_required`, tài khoản analyst đã mở yêu cầu gửi quyết định qua `POST /chat/resume`. Ở chế độ CP5, MCP actions yêu cầu xác nhận có chữ ký từ Agent API cho mọi lệnh ghi.

Sandbox chạy một container tạm cho mỗi lần tính toán. `GET /sandbox/probe` cho biết kernel và runtime thực tế. Xem yêu cầu và các ca kiểm tra ở [hợp đồng API](docs/API-SPEC.md) và [bộ chấp nhận](tests/ACCEPTANCE.md).

## Chạy checkpoint CP6

```bash
make up
```

`make up` chạy đến CP6 và đợi Gold cùng tài liệu chính sách sẵn sàng. Grafana ở cổng `28105`, Prometheus ở `28106`, Langfuse ở `28109`. Các cổng bind vào `127.0.0.1`. Xem [cấu hình quan sát](infra/observability/README.md) để mở dashboard và xem trace.

## Chạy checkpoint CP7 (Tích hợp & Kiểm thử chấp nhận)

```bash
make up
make test
```

`make test` chạy [tests/acceptance.py](tests/acceptance.py) cho toàn bộ 10 ca chấp nhận, đối chiếu sự thật qua `/tools/call` và PostgreSQL, kiểm tra Langfuse trace theo `sessionId` và quét log `agent-api` để đảm bảo không lộ bí mật.

## Mở rộng (Điểm cộng)

- **Thử tải & Chaos**: chạy `make load-chaos` ([scripts/load_chaos.py](scripts/load_chaos.py)) để đo p50/p95 và thời gian phục hồi khi restart `mcp-data`.
- **Profile Qwen cục bộ**: dùng [compose.qwen.yaml](compose.qwen.yaml) (`--profile qwen`) cùng [infra/litellm/config.qwen.yaml](infra/litellm/config.qwen.yaml) để chạy `ollama/qwen2.5:3b` không cần API key ngoài.

## Bài toán

Một nhà phân phối thiết bị văn phòng cần trợ lý trả lời bằng tiếng Việt về khách hàng, đơn hàng, hạn mức tín dụng và chính sách nội bộ; được phép đề xuất **nâng hạn mức** nhưng chỉ ghi vào ERP sau khi người có quyền duyệt. Mọi câu trả lời phải đi qua dữ liệu thật của hệ thống (CRM/ERP -> CDC -> lakehouse Gold), có phân quyền, có vết (trace) và đo được (metrics).

## Hệ thống cần dựng (22 container, ~9 GiB RAM đo thực tế)

```
Postgres(CRM,ERP) --Debezium--> Kafka --> Bronze -> Silver -> [contract] -> Gold -> publish   (Delta trên MinIO, Airflow điều phối)
Tài liệu chính sách --> embed (LiteLLM -> vLLM embedding) --> Qdrant (lọc theo vai trò)
Agent API (FastAPI + LangChain/LangGraph, nhớ hội thoại trong Postgres, duyệt người trước khi ghi)
   -> LiteLLM gateway (alias `llm` -> nhà cung cấp mô hình của nhóm: OpenRouter, OpenAI, Anthropic...) -> 3 MCP server (data / knowledge / actions) -> Postgres, Gold, Qdrant
   -> sandbox-runner (chạy Python lạ, không mạng) ; research-agent (A2A)
Prometheus + Grafana (SLO) ; Langfuse (+ClickHouse, Redis) trace
```

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Đọc theo thứ tự

1. [guides/00-SETUP-LAPTOP.md](guides/00-SETUP-LAPTOP.md) : máy, Docker, API key mô hình của nhóm, chia vai
2. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/SERVICES.md](docs/SERVICES.md) : kiến trúc, danh sách service, cổng, phiên bản
3. [docs/DATA-SPEC.md](docs/DATA-SPEC.md), [docs/API-SPEC.md](docs/API-SPEC.md) : dữ liệu và hợp đồng API
4. [guides/PHASES.md](guides/PHASES.md) : 7 chặng với checkpoint tự kiểm
5. [pseudocode/](pseudocode/) : thuật toán từng thành phần (không phải code để chép)
6. [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md) : 10 case chấp nhận + cách giảng viên chấm
7. [RUBRIC.md](RUBRIC.md), [SUBMISSION.md](SUBMISSION.md), [TROUBLESHOOTING.md](TROUBLESHOOTING.md)

## Quy trình làm việc

Một người tạo repo công khai của nhóm từ repo này (Use this template / fork), mời các bạn còn lại. Mỗi vai một nhánh, hợp nhất bằng Pull Request có review chéo (lịch sử commit là bằng chứng đóng góp). Điền [TEAM.md](TEAM.md). Không commit bí mật (`.env`, khóa mô hình): repo công khai, lộ khóa là bị trừ điểm nặng và khóa bị thu hồi.
