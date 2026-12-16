import os
import uuid
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from auth import decode_token, issue_token, require_tool_role, verify_secret

SERVER_URLS = {
    "describe_dataset": os.getenv("MCP_DATA_URL", "http://mcp-data:8000"),
    "read_crm": os.getenv("MCP_DATA_URL", "http://mcp-data:8000"),
    "read_erp": os.getenv("MCP_DATA_URL", "http://mcp-data:8000"),
    "query_gold": os.getenv("MCP_DATA_URL", "http://mcp-data:8000"),
    "get_lineage": os.getenv("MCP_DATA_URL", "http://mcp-data:8000"),
    "search_documents": os.getenv("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000"),
    "get_document": os.getenv("MCP_KNOWLEDGE_URL", "http://mcp-knowledge:8000"),
    "create_credit_request": os.getenv("MCP_ACTIONS_URL", "http://mcp-actions:8000"),
}
class LoginRequest(BaseModel):
    username: str
    password: str


class ToolCallRequest(BaseModel):
    tool: str
    args: dict[str, Any] = Field(default_factory=dict)


app = FastAPI(title="agent-api")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/auth/login")
def login(body: LoginRequest) -> dict[str, str]:
    if body.username not in {"analyst", "viewer"}:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    expected = os.getenv(f"{body.username.upper()}_PASSWORD")
    if not verify_secret(body.password, expected):
        raise HTTPException(status_code=401, detail="Invalid username or password")
    token = issue_token(body.username, body.username)
    return {"access_token": token, "token_type": "bearer", "role": body.username}


async def _call_tool(tool: str, args: dict[str, Any], bearer: str) -> Any:
    if tool == "ask_research_agent":
        url = os.getenv("RESEARCH_AGENT_URL", "http://research-agent:8000")
        payload = {
            "jsonrpc": "2.0",
            "id": "backend-research",
            "method": "message/send",
            "params": {
                "message": {
                    "kind": "message",
                    "messageId": str(uuid.uuid4()),
                    "role": "user",
                    "parts": [{"kind": "text", "text": args.get("question", "")}],
                },
            },
        }
        headers = {"Authorization": f"Bearer {os.environ['A2A_TOKEN']}"}
    else:
        url = SERVER_URLS[tool]
        payload = {
            "jsonrpc": "2.0",
            "id": "backend-tool-call",
            "method": "tools/call",
            "params": {"name": tool, "arguments": args},
        }
        headers = {"Authorization": bearer}

    try:
        endpoint = "/" if tool == "ask_research_agent" else "/mcp"
        timeout = 120 if tool == "ask_research_agent" else 30
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(
                f"{url.rstrip('/')}{endpoint}",
                headers=headers,
                json=payload,
            )
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=exc.response.status_code,
            detail=exc.response.text[:1000],
        ) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="Tool service request failed") from exc
    body = response.json()
    if "error" in body:
        raise HTTPException(status_code=502, detail=body["error"].get("message", "Tool call failed"))
    result = body.get("result")
    if tool != "ask_research_agent":
        return result.get("structuredContent", result)
    return result


@app.post("/tools/call")
async def tools_call(body: ToolCallRequest, request: Request) -> dict[str, Any]:
    authorization = request.headers.get("authorization", "")
    if not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Bearer token required")
    claims = decode_token(authorization[7:])
    require_tool_role(body.tool, claims["role"])
    result = await _call_tool(body.tool, body.args, authorization)
    return {"tool": body.tool, "result": result}
