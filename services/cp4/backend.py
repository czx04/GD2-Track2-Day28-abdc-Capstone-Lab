import os
import uuid
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from auth import (
    approval_required,
    authenticate_header,
    credit_approval_signature,
    issue_token,
    require_tool_role,
    verify_secret,
)
from telemetry import chat_trace, tool_span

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


class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=16000)
    thread_id: str | None = Field(default=None, min_length=1, max_length=128, pattern=r"^[\w.-]+$")


class ResumeRequest(BaseModel):
    thread_id: str = Field(min_length=1, max_length=128, pattern=r"^[\w.-]+$")
    approve: bool = Field(strict=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    dsn = os.getenv("AGENT_DATABASE_URL")
    app.state.agent = None
    if not dsn:
        yield
        return

    from chat_agent import ChatAgent

    agent = ChatAgent(call_tool=_call_agent_tool, postgres_dsn=dsn)
    try:
        await agent.start()
        app.state.agent = agent
        yield
    finally:
        await agent.close()


app = FastAPI(title="agent-api", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.post("/auth/login")
def login(body: LoginRequest) -> dict[str, str]:
    if body.username not in {"analyst", "viewer"}:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    expected = os.getenv(f"{body.username.upper()}_PASSWORD")
    if not verify_secret(body.password, expected):
        raise HTTPException(status_code=401, detail="Invalid username or password")
    token = issue_token(body.username, body.username)
    return {"access_token": token, "token_type": "bearer", "role": body.username}


async def _sandbox_request(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> Any:
    url = os.getenv("SANDBOX_URL", "http://sandbox-runner:8000").rstrip("/")
    token = os.getenv("SANDBOX_TOKEN")
    if not token:
        raise HTTPException(status_code=503, detail="Sandbox unavailable")
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            response = await client.request(
                method, f"{url}{endpoint}", headers={"Authorization": f"Bearer {token}"}, json=payload
            )
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 422:
            raise HTTPException(status_code=422, detail="Invalid sandbox input") from exc
        raise HTTPException(status_code=502, detail="Sandbox request failed") from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="Sandbox unavailable") from exc
    return response.json()


async def _call_tool(tool: str, args: dict[str, Any], bearer: str, *, approved: bool = False) -> Any:
    if tool == "run_python":
        return await _sandbox_request("POST", "/run", args)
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
        if tool == "create_credit_request" and approval_required():
            if not approved:
                raise HTTPException(status_code=403, detail="Use chat and approve the pending credit request")
            headers["X-Credit-Approval"] = credit_approval_signature(bearer, args)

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


async def _call_agent_tool(tool: str, args: dict[str, Any], bearer: str, *, approved: bool = False) -> Any:
    claims = authenticate_header(bearer)
    with tool_span(tool, claims["role"]) as span:
        require_tool_role(tool, claims["role"])
        result = await _call_tool(tool, args, bearer, approved=approved)
        if isinstance(result, dict) and (
            result.get("isError")
            or tool == "run_python" and result.get("exit_code") != 0
            or tool == "ask_research_agent" and (result.get("status") or {}).get("state") == "failed"
        ):
            span.fail()
        return result


def _agent(request: Request):
    agent = request.app.state.agent
    if agent is None:
        raise HTTPException(status_code=503, detail="Chat unavailable in this checkpoint")
    return agent


@app.post("/chat")
async def chat(body: ChatRequest, request: Request) -> dict[str, Any]:
    authorization = request.headers.get("authorization")
    claims = authenticate_header(authorization)
    if not body.message.strip():
        raise HTTPException(status_code=422, detail="Message must not be blank")
    thread_id = body.thread_id or str(uuid.uuid4())
    async with chat_trace(claims["sub"], thread_id):
        return await _agent(request).chat(body.message, thread_id, claims, authorization)


@app.post("/chat/resume")
async def resume(body: ResumeRequest, request: Request) -> dict[str, Any]:
    authorization = request.headers.get("authorization")
    claims = authenticate_header(authorization)
    async with chat_trace(claims["sub"], body.thread_id):
        require_tool_role("create_credit_request", claims["role"])
        return await _agent(request).resume(body.thread_id, body.approve, claims, authorization)


@app.get("/threads/{thread_id}")
async def get_thread(thread_id: str, request: Request) -> dict[str, Any]:
    claims = authenticate_header(request.headers.get("authorization"))
    return await _agent(request).get_thread(thread_id, claims)


@app.post("/tools/call")
async def tools_call(body: ToolCallRequest, request: Request) -> dict[str, Any]:
    authorization = request.headers.get("authorization")
    claims = authenticate_header(authorization)
    require_tool_role(body.tool, claims["role"])
    result = await _call_tool(body.tool, body.args, authorization)
    return {"tool": body.tool, "result": result}


@app.get("/sandbox/probe")
async def sandbox_probe(request: Request) -> dict[str, Any]:
    claims = authenticate_header(request.headers.get("authorization"))
    require_tool_role("run_python", claims["role"])
    return await _sandbox_request("GET", "/probe")
