import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


AGENT_API = "http://127.0.0.1:28101"
LITELLM = "http://127.0.0.1:28108"
MCP_DATA = "http://127.0.0.1:28112"
MCP_KNOWLEDGE = "http://127.0.0.1:28113"
MCP_ACTIONS = "http://127.0.0.1:28114"
PIPELINE = "http://127.0.0.1:28116"
RESEARCH_AGENT = "http://127.0.0.1:28111"
EVIDENCE = Path("evidence/cp4-gateway-mcp-a2a.txt")


class VerificationError(Exception):
    pass


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def secret(name):
    value = os.environ.get(name)
    if value:
        return value
    env_file = Path(".env")
    require(env_file.is_file(), f"Set {name} in .env")
    for line in env_file.read_text().splitlines():
        key, separator, value = line.strip().partition("=")
        if separator and key == name and value.strip():
            return value.strip().strip("\"'")
    raise VerificationError(f"Set {name} in .env")


def secret_from(path, name):
    require(path.is_file(), f"Missing generated virtual key file: {path}")
    for line in path.read_text().splitlines():
        key, separator, value = line.partition("=")
        if separator and key == name and value:
            return value
    raise VerificationError(f"Missing {name} in {path}")


def request(url, *, headers=None, payload=None, expected=(200,), timeout=30):
    request_headers = dict(headers or {})
    encoded = None
    if payload is not None:
        request_headers["Content-Type"] = "application/json"
        request_headers.setdefault("Accept", "application/json, text/event-stream")
        encoded = json.dumps(payload).encode()
    try:
        with urlopen(Request(url, data=encoded, headers=request_headers), timeout=timeout) as response:
            status, body, response_headers = response.status, response.read(), response.headers
    except HTTPError as error:
        status, body, response_headers = error.code, error.read(), error.headers
    require(status in expected, f"{url} returned HTTP {status}; expected {expected}")
    return status, body, response_headers


def parse_response(body, headers):
    content_type = headers.get("Content-Type", "")
    if "text/event-stream" in content_type or body.startswith(b"event:"):
        data_lines = [
            line[5:].strip()
            for line in body.decode().splitlines()
            if line.startswith("data:")
        ]
        require(data_lines, "MCP gateway returned no event data")
        return json.loads(data_lines[-1])
    return json.loads(body)


def login(username, password):
    _, body, _ = request(
        f"{AGENT_API}/auth/login",
        payload={"username": username, "password": password},
    )
    result = json.loads(body)
    require(result.get("role") == username, f"{username} login returned the wrong role")
    return result["access_token"]


def direct_mcp_call(base_url, token, tool, arguments, expected=(200,)):
    _, body, _ = request(
        f"{base_url}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        payload={
            "jsonrpc": "2.0",
            "id": "verify-cp4",
            "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        },
        expected=expected,
    )
    if expected == (200,):
        response = json.loads(body)
        require("error" not in response, f"{tool} returned an MCP error")
        return response["result"].get("structuredContent")
    return body


def verify_gateway(analyst_token):
    headers = {
        "x-litellm-api-key": f"Bearer {secret_from(Path('.work/cp4-secrets/agent.env'), 'LITELLM_API_KEY')}",
        "x-mcp-mcp_data-authorization": f"Bearer {analyst_token}",
        "x-mcp-mcp_knowledge-authorization": f"Bearer {analyst_token}",
        "x-mcp-mcp_actions-authorization": f"Bearer {analyst_token}",
    }
    status, body, response_headers = request(
        f"{LITELLM}/mcp",
        headers=headers,
        payload={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "cp4-verifier", "version": "1.0"},
            },
        },
    )
    initialized = parse_response(body, response_headers)
    require("result" in initialized, "LiteLLM MCP initialize failed")
    session_id = response_headers.get("Mcp-Session-Id")
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    _, body, response_headers = request(
        f"{LITELLM}/mcp",
        headers=headers,
        payload={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
    )
    listing = parse_response(body, response_headers)
    tools = listing.get("result", {}).get("tools", [])
    names = {tool.get("name") for tool in tools}
    expected = {
        "mcp_data-describe_dataset",
        "mcp_data-read_crm",
        "mcp_data-read_erp",
        "mcp_data-query_gold",
        "mcp_data-get_lineage",
        "mcp_knowledge-search_documents",
        "mcp_knowledge-get_document",
        "mcp_actions-create_credit_request",
    }
    require(expected <= names, "LiteLLM /mcp tools/list is missing one or more CP4 tools")
    _, body, response_headers = request(
        f"{LITELLM}/mcp",
        headers=headers,
        payload={
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "mcp_data-describe_dataset",
                "arguments": {"name": "crm.accounts"},
            },
        },
    )
    result = parse_response(body, response_headers).get("result", {})
    require(not result.get("isError") and result.get("content"), "MCP tool call through LiteLLM failed")
    dataset = json.loads(result["content"][0]["text"])
    require(dataset.get("name") == "crm.accounts", "MCP gateway returned the wrong dataset")
    return len(tools)


def verify_a2a():
    _, body, _ = request(f"{RESEARCH_AGENT}/.well-known/agent-card.json")
    card = json.loads(body)
    require(card.get("skills"), "A2A agent card has no skills")

    payload = {
        "jsonrpc": "2.0",
        "id": "verify-cp4",
        "method": "message/send",
        "params": {
            "message": {
                "kind": "message",
                "messageId": str(uuid.uuid4()),
                "role": "user",
                "parts": [{"kind": "text", "text": "Tìm chính sách về hạn mức tín dụng."}],
            },
        },
    }
    request(
        f"{RESEARCH_AGENT}/",
        payload=payload,
        expected=(401,),
    )
    headers = {"Authorization": f"Bearer {secret('A2A_TOKEN')}"}
    _, body, _ = request(
        f"{RESEARCH_AGENT}/",
        headers=headers,
        payload=payload,
        timeout=120,
    )
    result = json.loads(body).get("result", {})
    require(result.get("kind") == "task" and result.get("id"), "A2A response is missing its task ID")
    status = result.get("status", {})
    detail = status.get("message", {}).get("parts", [{}])[0].get("text", "")
    require(status.get("state") == "completed", f"A2A research did not complete: {detail}")
    artifacts = {artifact["name"]: artifact["parts"] for artifact in result.get("artifacts", [])}
    answer = artifacts.get("answer", [{}])[0].get("text", "")
    sources = artifacts.get("sources", [{}])[0].get("data", {}).get("doc_ids", [])
    require(sources and all(f"[{doc_id}]" in answer for doc_id in sources), "A2A research is missing cited sources")
    _, body, _ = request(
        f"{RESEARCH_AGENT}/",
        headers=headers,
        payload={"jsonrpc": "2.0", "id": "get-cp4", "method": "tasks/get", "params": {"id": result["id"]}},
    )
    require(json.loads(body).get("result") == result, "A2A task lookup did not return the completed task")
    return sources


def verify_gold(viewer_token, account_id):
    headers = {"Authorization": f"Bearer {secret('PIPELINE_TOKEN')}"}
    deadline = time.monotonic() + 180
    while True:
        status, body, _ = request(f"{PIPELINE}/facts/{account_id}", headers=headers, expected=(200, 404))
        if status == 200:
            break
        require(time.monotonic() < deadline, f"Gold never published account {account_id}")
        time.sleep(5)
    expected_fact = json.loads(body)
    fact = direct_mcp_call(MCP_DATA, viewer_token, "query_gold", {"account_id": account_id})
    require(fact["rows"] == [expected_fact], "MCP account facts differ from published Gold")
    listing = direct_mcp_call(MCP_DATA, viewer_token, "query_gold", {})
    require(expected_fact in listing["rows"], "MCP account list is missing the published fact")
    _, body, _ = request(f"{PIPELINE}/gold/region_summary", headers=headers)
    expected_summary = json.loads(body)
    summary = direct_mcp_call(MCP_DATA, viewer_token, "query_gold", {"view": "region_summary"})
    version = expected_summary["gold_version"]
    require(
        summary["gold_version"] == version
        and summary["rows"] == [{**row, "gold_version": version} for row in expected_summary["items"]],
        "MCP region summary differs from published Gold",
    )
    return version


def verify_documents(viewer_token, analyst_token):
    deadline = time.monotonic() + 180
    while True:
        response = direct_mcp_call(
            MCP_KNOWLEDGE, viewer_token, "get_document", {"doc_id": "DOC-CREDIT-02"},
            expected=(200, 404, 502),
        )
        document = json.loads(response).get("result", {}).get("structuredContent")
        if document:
            break
        require(time.monotonic() < deadline, "CP3 did not make DOC-CREDIT-02 available through MCP")
        time.sleep(5)
    require(document.get("doc_id") == "DOC-CREDIT-02", "MCP returned the wrong public document")
    restricted = {"doc_id": "DOC-CREDIT-05"}
    direct_mcp_call(MCP_KNOWLEDGE, viewer_token, "get_document", restricted, expected=(404,))
    document = direct_mcp_call(MCP_KNOWLEDGE, analyst_token, "get_document", restricted)
    require(document.get("doc_id") == "DOC-CREDIT-05", "Analyst could not retrieve the restricted document")


def count_credit_requests(key):
    result = subprocess.run(
        [
            "docker", "compose", "-f", "compose.yaml", "-f", "compose.postgres.yaml",
            "--profile", "core", "exec", "-T", "postgres", "psql", "-XAtq", "-v",
            "ON_ERROR_STOP=1", "-v", f"request_key={key}", "-U", "postgres", "-d", "capstone",
        ],
        input="SELECT count(*) FROM erp.credit_requests WHERE idempotency_key = :'request_key';\n",
        text=True,
        capture_output=True,
        timeout=30,
    )
    require(result.returncode == 0, "Could not verify the credit request row count in PostgreSQL")
    return result.stdout.strip()


def main():
    analyst_token = login("analyst", secret("ANALYST_PASSWORD"))
    viewer_token = login("viewer", secret("VIEWER_PASSWORD"))
    lines = [f"CP4 · {datetime.now(timezone.utc).isoformat(timespec='seconds')}"]

    tool_count = verify_gateway(analyst_token)
    lines.append(f"LiteLLM /mcp: listed {tool_count} tools and called describe_dataset with analyst JWT")

    _, body, _ = request(
        f"{AGENT_API}/tools/call",
        headers={"Authorization": f"Bearer {viewer_token}"},
        payload={"tool": "read_erp", "args": {"kind": "orders", "limit": 1}},
        expected=(403,),
    )
    require(body, "Backend returned an empty denial response")
    lines.append("agent-api: viewer was denied read_erp with HTTP 403")

    direct_mcp_call(
        MCP_DATA,
        viewer_token,
        "read_erp",
        {"kind": "orders", "limit": 1},
        expected=(403,),
    )
    lines.append("mcp-data: viewer was denied read_erp directly with HTTP 403")

    accounts = direct_mcp_call(MCP_DATA, analyst_token, "read_crm", {"limit": 1})
    require(accounts and accounts[0].get("id"), "Unable to select a seeded CRM account")
    gold_version = verify_gold(viewer_token, accounts[0]["id"])
    lines.append(f"mcp-data: account and region data match published Gold version {gold_version}")
    verify_documents(viewer_token, analyst_token)
    lines.append("mcp-knowledge: public document resolves and analyst-only document is filtered by role")
    request_key = f"cp4-{uuid.uuid4()}"
    request_args = {
        "account_id": accounts[0]["id"],
        "requested_vnd": 1_000_000,
        "reason": "CP4 idempotency verification",
        "idempotency_key": request_key,
    }
    first = direct_mcp_call(MCP_ACTIONS, analyst_token, "create_credit_request", request_args)
    replay = direct_mcp_call(MCP_ACTIONS, analyst_token, "create_credit_request", request_args)
    require(first.get("created") is True, "First credit request was not newly created")
    require(replay.get("created") is False, "Repeated credit request was not recognized as a replay")
    require(first.get("request_id") == replay.get("request_id"), "Idempotent request IDs differ")
    require(count_credit_requests(request_key) == "1", "PostgreSQL should contain exactly one request for the key")
    lines.append("mcp-actions: repeating one idempotency key returned the same request without a duplicate")

    sources = verify_a2a()
    lines.append(
        "research-agent: public card readable; unauthenticated task denied; "
        f"authenticated task completed with citations {sources}"
    )
    lines.append("CP4 PASS")
    print("\n".join(lines))
    with tempfile.NamedTemporaryFile(mode="w", dir=EVIDENCE.parent, delete=False) as report:
        report.write("\n".join(lines) + "\n")
    Path(report.name).replace(EVIDENCE)


if __name__ == "__main__":
    try:
        main()
    except (
        OSError,
        URLError,
        TimeoutError,
        subprocess.TimeoutExpired,
        ValueError,
        KeyError,
        IndexError,
        VerificationError,
    ) as error:
        message = str(error) if isinstance(error, VerificationError) else type(error).__name__
        sys.exit(f"CP4 verification failed: {message}")
