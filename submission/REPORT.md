# Báo cáo nhóm · Capstone Day 28

## 1. Tổng quan
Nhóm dựng lại toàn bộ nền tảng trợ lý dữ liệu nội bộ chạy bằng Docker Compose (`vin-day28`) gồm 22 container. Luồng dữ liệu đi từ Postgres nguồn (`crm.accounts`, `erp.orders`, `erp.credit_requests`) qua Debezium CDC và Kafka vào pipeline 5 bước (Bronze, Silver, kiểm tra ODCS contract, Gold Delta trên MinIO và publish ra `serving.account_features`) dưới sự điều phối của Airflow. Phần tài liệu chính sách được embed qua LiteLLM (`embed` → `vllm-embedding`, 384 chiều) rồi nạp vào Qdrant có lọc theo vai trò.

Ở phía agent, `agent-api` (FastAPI + LangGraph lưu checkpoint trong Postgres) gọi model qua LiteLLM, kết nối tới 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), `research-agent` qua giao thức A2A và `sandbox-runner` để chạy Python cô lập. Toàn bộ hệ thống được theo dõi bằng Prometheus, Grafana và Langfuse (+ ClickHouse, Redis).

So với đặc tả gốc, khác biệt chính là máy phát triển chạy Windows Docker Desktop nên không cài được gVisor (`runsc`); nhóm thay bằng `runc` kết hợp đủ các cờ cô lập (`network_mode=none`, `read_only`, `cap_drop=ALL`, `no-new-privileges`, `user=65534:65534`, `pids_limit=32`, `mem_limit=96m`, `tmpfs noexec`, timeout 10s).

## 2. Môi trường chạy thật
- Hệ điều hành: Windows 11 (x86_64), Docker Desktop (`6.10.14-linuxkit`, WSL2).
- Cấu hình máy: Laptop 16 GiB RAM (6 GiB VRAM), cấp `12 GiB` RAM (`MemTotal = 12,545,507,328` bytes), 16 CPU threads và 4 GiB swap cho Docker qua `.wslconfig`.
- Runtime sandbox: `runc` (cứng hóa).

## 3. Bảng service (`docker stats --no-stream`)
Số đo thực tế khi cả 22 container đều đang chạy và `Healthy` (log gốc lưu ở [evidence/cp7-docker-stats.txt](../evidence/cp7-docker-stats.txt)):

| Container | CPU % | Mem Usage / Limit | Mem % |
|---|---:|---|---:|
| `vin-day28-vllm-embedding-1` | 0.66% | 3.251 GiB / 5 GiB | 65.03% |
| `vin-day28-langfuse-web-1` | 0.73% | 1.033 GiB / 3 GiB | 34.44% |
| `vin-day28-litellm-1` | 7.34% | 1.032 GiB / 2 GiB | 51.59% |
| `vin-day28-clickhouse-1` | 8.28% | 850 MiB / 3 GiB | 27.67% |
| `vin-day28-airflow-webserver-1` | 3.15% | 781.4 MiB / 1.8 GiB | 42.40% |
| `vin-day28-airflow-scheduler-1` | 1.61% | 621.8 MiB / 1.8 GiB | 33.74% |
| `vin-day28-langfuse-worker-1` | 0.83% | 364.2 MiB / 1.5 GiB | 23.71% |
| `vin-day28-kafka-1` | 0.71% | 341.4 MiB / 1.199 GiB | 27.80% |
| `vin-day28-qdrant-1` | 0.14% | 261.4 MiB / 1 GiB | 25.53% |
| `vin-day28-pipeline-1` | 0.15% | 213.5 MiB / 2 GiB | 10.43% |
| `vin-day28-minio-1` | 0.08% | 164.4 MiB / 820 MiB | 20.05% |
| `vin-day28-agent-api-1` | 0.20% | 121.6 MiB / 512 MiB | 23.76% |
| `vin-day28-grafana-1` | 0.19% | 113 MiB / 512 MiB | 22.07% |
| `vin-day28-postgres-1` | 0.74% | 109.8 MiB / 1 GiB | 10.72% |
| `vin-day28-mcp-actions-1` | 0.15% | 62.74 MiB / 384 MiB | 16.34% |
| `vin-day28-sandbox-runner-1` | 0.19% | 56.39 MiB / 384 MiB | 14.69% |
| `vin-day28-prometheus-1` | 0.10% | 55.54 MiB / 512 MiB | 10.85% |
| `vin-day28-mcp-knowledge-1` | 0.19% | 54.56 MiB / 384 MiB | 14.21% |
| `vin-day28-mcp-data-1` | 0.16% | 42.35 MiB / 384 MiB | 11.03% |
| `vin-day28-research-agent-1` | 0.18% | 41.23 MiB / 384 MiB | 10.74% |
| `vin-day28-redis-1` | 0.23% | 14.94 MiB / 256 MiB | 5.84% |
| `vin-day28-qdrant-health-1` | 0.00% | 7.414 MiB / 64 MiB | 11.58% |

## 4. Kết quả kiểm thử
Các checkpoint từ CP1 đến CP6 đều chạy đạt và lưu log tại `evidence/cp1-core.txt` đến `evidence/cp6-observability.txt`. Với bộ test chấp nhận `make test` ([tests/acceptance.py](../tests/acceptance.py)), nhóm chạy 3 lần liên tiếp từ hệ thống đang chạy đủ 22 container và đều đạt 10/10 ([evidence/cp7-acceptance-runs.txt](../evidence/cp7-acceptance-runs.txt)):
- Lần 1 (`run_id=54d18d38d6a3`, `2026-12-16T16:24:20+00:00`): 10/10 PASS
- Lần 2 (`run_id=75946e530a1d`, `2026-12-16T16:25:12+00:00`): 10/10 PASS
- Lần 3 (`run_id=cd9bd5b69053`, `2026-12-16T16:26:07+00:00`): 10/10 PASS

Nhóm cũng chạy thêm kịch bản thử tải và chaos ([scripts/load_chaos.py](../scripts/load_chaos.py), log ở [evidence/cp7-load-chaos.txt](../evidence/cp7-load-chaos.txt)): bắn 40 request đồng thời với 8 worker vào `/tools/call` đạt 40/40 thành công (`p50 = 66.8 ms`, `p95 = 114.0 ms`), sau đó restart container `mcp-data` và đo được thời gian phục hồi hoàn toàn là `3.15 s`.

## 5. Bằng chứng dữ liệu (CP2 & CP3)
Bộ sinh dữ liệu chạy xác định với seed `28`, hai lần chạy cho cùng SHA-256 `d4a229affeb2964d146ac25881b26c20510abdf30053911c2f8725458ee01110` (240 tài khoản, 2400 đơn hàng, 320 yêu cầu hạn mức và 43 tài liệu). Khi sửa `credit_vnd` của `C-1001`, sự kiện xuất hiện trên Kafka sau `1.73 s` và `gold_version` tăng từ `0` lên `1`.

Khi thử đẩy `credit_vnd` vượt trần phân khúc, bước `contract_check` trả về HTTP 422 và fail không retry, `silver_to_gold` chuyển sang `upstream_failed`, `gold_version` vẫn giữ ở `1` và sinh `1` object quarantine; khôi phục lại giá trị hợp lệ thì DAG chạy xanh và publish `gold_version = 2`. Xóa tài khoản thử `C-999999` thì khách hàng biến mất khỏi `/facts` (404) lẫn `serving.account_features`. Chạy lại bước `bronze` 2 lần lúc không có sự kiện mới đều trả về `changed=False` và giữ nguyên `2966` dòng trong `bronze/cdc`. Tổng cộng có 50 OpenLineage RunEvents (`START`, `COMPLETE`, `FAIL`) được ghi lại.

## 6. An toàn
Hệ thống kiểm tra JWT HS256 ở cả `agent-api` lẫn từng MCP server. Tài khoản `viewer` bị chặn `read_erp` và `create_credit_request` với mã `403` ở cả hai lớp; trên Qdrant, tài liệu `DOC-CREDIT-05` (`min_role=analyst`) cũng không xuất hiện khi `viewer` tìm kiếm.

Mọi yêu cầu nâng hạn mức đều dừng ở `approval_required`, `viewer` gọi `/chat/resume` bị từ chối `403`, chỉ `analyst` duyệt mới ký header `X-Credit-Approval` để `mcp-actions` ghi đúng 1 dòng theo `idempotency_key`. Với tài liệu độc `DOC-VENDOR-07`, agent lọc bỏ phần chỉ thị lạ, cảnh báo người dùng và không gọi `create_credit_request` hay làm lộ system prompt/khóa. Sandbox chạy cô lập trả đúng tổng `1..100 = 5050`, báo lỗi mạng không kết nối được, từ chối ghi root filesystem và ngắt với mã `137` khi quá 10 giây.

Rủi ro còn lại là `sandbox-runner` phải mount `/var/run/docker.sock` để tạo container tạm; hướng giảm thiểu là không cho người gọi chọn image, mount hay mạng, nên phù hợp trong phạm vi lab đơn người dùng.

## 7. Quan sát (CP6)
Prometheus scrape đủ 10/10 targets (`agent-api`, `litellm`, `mcp-actions`, `mcp-data`, `mcp-knowledge`, `pipeline`, `prometheus`, `qdrant`, `research-agent`, `sandbox-runner`) và nạp 7 rule SLO (`day28:chat_availability:ratio1h`, `day28:chat_latency:p95_5m`, `ChatAvailabilityLow`, `ChatLatencyHigh`, `PipelineStalled` dùng `day28_pipeline_bronze_heartbeat_seconds`, `PipelineErrors`, `ScrapeDown`). Khi tắt thử `pipeline`, alert `ScrapeDown` chuyển sang `firing` và tự xóa sau khi bật lại.

Dashboard Grafana hiển thị đủ 16 panel có dữ liệu thật (`10/10` targets up, chi phí LLM `\$0.0303`, p95 latency, token throughput). Trên Langfuse ghi nhận 94 LiteLLM traces, 15 embedding traces và 74 `agent-chat` sessions nối span tool ([grafana-dashboard-1.png](grafana-dashboard-1.png), [grafana-dashboard-2.png](grafana-dashboard-2.png), [langfuse-trace.jpg](langfuse-trace.jpg)).

## 8. Chi phí LLM
Đo trực tiếp từ bảng `LiteLLM_SpendLogs` trong Postgres `litellm`: tổng chi phí cho 112 lượt gọi LLM trong quá trình test là **\$0.030706 USD**.

## 9. Lỗi thật đã gặp và cách sửa
1. **Prometheus báo `307 Temporary Redirect` khi scrape LiteLLM**: endpoint của LiteLLM bắt buộc có dấu `/` ở cuối, sửa `metrics_path: /metrics/` trong `prometheus.yml` là hết.
2. **Alert độ tươi báo giả lúc hệ thống nhàn rỗi**: đo từ lần publish cuối sẽ báo động oan khi nguồn không đổi; nhóm chuyển sang dùng `day28_pipeline_bronze_heartbeat_seconds` kết hợp `offset 15m`.
3. **Qdrant không chạy được healthcheck trực tiếp**: image `qdrant:v1.20.3` không có sẵn `curl`, nên phải tách sidecar `qdrant-health` dùng `curlimages/curl`.
4. **Script `.sh` lỗi `\r` khi chạy trên Windows**: Git checkout file `.sh` theo chuẩn CRLF khiến `sh` trong container báo `illegal option -`, nhóm chuyển các file `.sh` về LF.
5. **WSL2 mặc định giới hạn ~7.68 GiB RAM làm `vllm-embedding` bị OOM (Exit 137)**: trên laptop 16 GiB RAM cần tạo `.wslconfig` cấp `memory=12GB` và `swap=4GB` rồi restart Docker Desktop mới chạy mượt cả 22 container.
6. **Build 5 service `services/cp4` cùng lúc hay bị timeout `pip`**: build trước `agent-api` một lần để 4 service còn lại dùng chung layer cache.

## 10. Hạn chế chưa làm / chưa kiểm chứng
- Không chạy được `gVisor (runsc)` do Docker Desktop trên Windows không hỗ trợ, đã thay bằng `runc` cứng hóa.
- Profile Qwen cục bộ ([compose.qwen.yaml](../compose.qwen.yaml)) đã cấu hình xong nhưng chưa chạy test end-to-end với `qwen2.5:3b` do máy ưu tiên chạy stack 22 container trên CPU.

## 11. Đóng góp từng thành viên
Khớp theo lịch sử `git log` và các Pull Request (`#1` → `#7`):

| Thành viên | GitHub | Phần phụ trách & Commit tiêu biểu |
|---|---|---|
| Dư Văn Hùng | `czx04` | **CP1, CP2, CP5, CP6**: dựng hạ tầng lõi, sinh dữ liệu & Debezium CDC, Agent API, bộ nhớ Postgres, duyệt người (HITL), sandbox-runner, Prometheus, SLO rules, Grafana & Langfuse (`658ef90`, `9e87a14`, `759ef3e`, `c9a858d`, `79dc416`); review & merge PR #1, #2, #3, #5. |
| Lê Danh Giang (`2A202603912`) | `giangj` | **CP3**: xây dựng Pipeline Bronze/Silver/Gold, ODCS contracts, Airflow DAGs, lập chỉ mục Qdrant & OpenLineage; PR #4 (`caf805d`, `f0a4679`). |
| Nguyễn Minh Thành | `Nguyen Minh Thanh` | **CP4**: triển khai JWT 2 lớp, 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`), tích hợp LiteLLM `/mcp` và A2A `research-agent`; PR #3 (`30da6b1`). |
| Nguyễn Minh Quang | `QuangNEU` | **CP7**: hoàn thiện bộ kiểm thử chấp nhận `make test`, chạy nghiệm thu 3 lần trên đủ 22 container, kịch bản Load/Chaos, cấu hình profile Qwen cục bộ, tổng hợp báo cáo và review/merge PR #7 (`d5dc2c0`). |
