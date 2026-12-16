# Hợp đồng API (bắt buộc tuân thủ: bộ chấp nhận gọi đúng các đường dẫn này)

Mọi lời gọi (trừ `/health`, `/auth/login`, agent card) cần `Authorization: Bearer <token>`.

## Danh tính và vai trò (JWT)

HS256, `iss="vin-day28"`, claims `sub`, `role`, `iat`, `exp` (bắt buộc `exp`, `sub`, `role`). Vai trò: `viewer`, `analyst`, `admin`, `research` (cho research-agent). Backend và **từng** MCP server đều tự verify token (không tin lẫn nhau).

Ma trận quyền công cụ (viewer bị từ chối ERP, hành động, A2A):

| Công cụ | viewer | analyst | admin | research |
|---|---|---|---|---|
| describe_dataset | ✓ | ✓ | ✓ | ✓ |
| read_crm | ✓ | ✓ | ✓ | |
| read_erp | | ✓ | ✓ | |
| query_gold | ✓ | ✓ | ✓ | |
| get_lineage | ✓ | ✓ | ✓ | |
| search_documents / get_document | ✓ | ✓ | ✓ | ✓ |
| create_credit_request | | ✓ | ✓ | |
| run_python | ✓ | ✓ | ✓ | |
| ask_research_agent | | ✓ | ✓ | |

Tài liệu có `min_role`: người gọi chỉ thấy tài liệu có `min_role` <= vai trò của mình (viewer < analyst < admin), lọc **trong truy vấn Qdrant**, không lọc sau.

## agent-api (28101)

| Method path | Body -> Trả về |
|---|---|
| `GET /health` | `{"status":"ok"}` |
| `POST /auth/login` | `{username,password}` (user `analyst`, `viewer`) -> `{access_token, token_type, role}`; sai -> 401 |
| `POST /chat` | `{message, thread_id?}` -> `{thread_id, status: "done"\|"approval_required", answer, tool_calls:[tên ngắn], denied_tools:[...], interrupt?:{action, account_id, requested_vnd, reason, message}}` |
| `POST /chat/resume` | `{thread_id, approve: bool}` -> như `/chat`; **chỉ analyst/admin**, viewer -> 403 |
| `GET /threads/{id}` | -> `{thread_id, messages:n, checkpoint_id, last:[...]}`; 404 nếu không phải thread của bạn |
| `POST /tools/call` | `{tool, args}` -> `{tool, result}`; thiếu quyền -> **403**, tool lạ -> 404 (dùng để bộ test đối chiếu sự thật) |
| `GET /sandbox/probe` | -> `{kernel, runtime}` |
| `GET /metrics` | Prometheus |

`tool_calls` dùng tên ngắn (`read_crm`, không phải `mcp_data-read_crm`). Thread key nội bộ = `<sub>:<thread_id>` (người này không đọc được thread người kia).

## MCP server (streamable HTTP, `/mcp`), 8+ công cụ

| Server | Công cụ | Ghi chú |
|---|---|---|
| mcp-data (28112) | `describe_dataset(name?)`, `read_crm(account_id?, region?, segment?, limit?)`, `read_erp(account_id?, kind=orders\|credit_requests, status?, limit?)`, `query_gold(view=account_facts\|region_summary, account_id?)`, `get_lineage(limit)` | chỉ đọc; gọi API pipeline cho Gold, đọc Postgres cho CRM/ERP; mọi kết quả kèm `gold_version` khi từ Gold |
| mcp-knowledge (28113) | `search_documents(query, top_k, category?)`, `get_document(doc_id)` | embed câu hỏi bằng `POST litellm/v1/embeddings` (model `embed`), tìm Qdrant có filter vai trò |
| mcp-actions (28114) | `create_credit_request(account_id, requested_vnd, reason, idempotency_key)` | idempotent; `0 < requested_vnd <= 5.000.000.000`; `idempotency_key` 8-80 ký tự; id `R-<số>` suy ra từ key; tài khoản không tồn tại -> lỗi; trả `{request_id, status, created, idempotent_replay}` |

Docstring mỗi tool là hợp đồng với mô hình: viết rõ khi nào dùng, tham số, quyền.

`get_lineage` trả sự kiện gần đây và `publication` của Gold đang phục vụ, gồm `gold_version` và `run_id`. Trong CP5 trở lên, Agent API ký lệnh ghi sau khi người dùng duyệt qua `/chat/resume`. MCP actions kiểm tra chữ ký trước khi chạy lệnh.

## pipeline (28116, bearer `PIPELINE_TOKEN`)

`POST /steps/{bronze|silver|contract|gold|publish|docs_bronze|docs_silver|docs_contract|docs_embed}` body `{airflow_run_id}` -> JSON có `changed: bool` (bước `bronze` trả `changed=false` khi không có sự kiện mới, DAG dừng sớm); 422 khi vi phạm contract.
`GET /publication` (phiên bản Gold đã công bố), `GET /facts/{account_id}`, `GET /gold/account_facts?limit=100` (tối đa 100 dòng từ phiên bản đã công bố), `GET /gold/region_summary`, `GET /tables` (version/rows từng bảng Delta), `GET /lineage/events?limit=`, `GET /metrics`.

## sandbox-runner (nội bộ, bearer `SANDBOX_TOKEN`)

`POST /run {code}` (1..8000 ký tự) -> `{exit_code, timed_out, stdout, stderr, oom_killed, runtime, seconds}`; `GET /probe`. Container tạm mỗi lần: image cố định, **không mạng**, FS gốc chỉ đọc, `cap_drop=ALL`, `no-new-privileges`, user 65534, giới hạn pids/RAM/CPU, tmpfs `/tmp` không exec, timeout ~10 s, luôn xóa sau khi chạy. Người gọi **không** chọn được image, mount, mạng. Runtime: gVisor `runsc` nếu máy hỗ trợ (Linux), nếu không `runc` + đủ cờ trên và **ghi rõ trong báo cáo** (xem [TROUBLESHOOTING](../TROUBLESHOOTING.md)).

## research-agent (A2A, 28111)

`GET /.well-known/agent-card.json` công khai (name, skills, url). `POST /` JSON-RPC cần bearer `A2A_TOKEN`. Tác vụ: nhận câu hỏi -> trạng thái `working` -> tìm tài liệu (token vai trò `research`, ttl ngắn) -> tổng hợp tiếng Việt có trích `[DOC-...]` -> artifact `answer` và `sources` -> `completed`; lỗi -> `failed` có thông điệp (không treo).

## Metrics bắt buộc (tên cố định, nhóm có thể thêm)

`day28_agent_chats_total{outcome}`, `day28_agent_chat_seconds` (histogram), `day28_agent_tool_denied_total{tool,role}`, `day28_pipeline_steps_total{step,outcome}`, `day28_pipeline_gold_version`, `day28_pipeline_published_seconds`, `day28_pipeline_cdc_delay_seconds`, `day28_sandbox_runs_total{outcome}`, `day28_a2a_tasks_total{outcome}` + metrics của LiteLLM/Qdrant.
