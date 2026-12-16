import hashlib
import json
import os
from typing import Any, Callable
from urllib.parse import quote

import httpx
import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse, Response
from psycopg.rows import dict_row

from auth import (
    ROLE_LEVEL,
    approval_required,
    authenticate_header,
    credit_approval_signature,
    require_tool_role,
    verify_secret,
)

SERVICE = os.getenv("SERVICE_NAME", "mcp-data")
DATABASE_URL = os.getenv("DATABASE_URL", "")
ROLE_FILTERS = {
    role: [candidate for candidate, level in ROLE_LEVEL.items() if level <= ROLE_LEVEL[role]]
    for role in ROLE_LEVEL
}


def _validate_limit(value: Any, default: int = 20, maximum: int = 100) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
        raise ValueError(f"limit must be an integer between 1 and {maximum}")
    return value


def _validate_text(value: Any, name: str, maximum: int = 200) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        raise ValueError(f"{name} must be a non-empty string of at most {maximum} characters")
    return value.strip()


def _db_connection():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured")
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def describe_dataset(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    tables = {
        "crm.accounts": "Customer accounts and credit limits",
        "erp.orders": "Customer orders",
        "erp.credit_requests": "Credit limit requests",
        "serving.account_features": "Published Gold account facts",
    }
    name = args.get("name")
    if name is not None:
        name = _validate_text(name, "name", 128)
        if name not in tables:
            raise ValueError(f"Unknown dataset: {name}")
        return {"name": name, "description": tables[name]}
    return [{"name": key, "description": value} for key, value in tables.items()]


def read_crm(args: dict[str, Any], claims: dict[str, Any]) -> list[dict[str, Any]]:
    conditions = []
    params: list[Any] = []
    for argument, column in (
        ("account_id", "id"),
        ("region", "region"),
        ("segment", "segment"),
    ):
        value = args.get(argument)
        if value is not None:
            value = _validate_text(value, argument, 100)
            conditions.append(f"{column} = %s")
            params.append(value)
    where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    limit = _validate_limit(args.get("limit"))
    params.append(limit)
    with _db_connection() as connection:
        return connection.execute(
            "SELECT id, display_name, region, segment, status, credit_vnd, updated_at "
            f"FROM crm.accounts{where} ORDER BY id LIMIT %s",
            params,
        ).fetchall()


def read_erp(args: dict[str, Any], claims: dict[str, Any]) -> list[dict[str, Any]]:
    kind = args.get("kind", "orders")
    if not isinstance(kind, str):
        raise ValueError("kind must be 'orders' or 'credit_requests'")
    tables = {
        "orders": ("erp.orders", "id, account_id, amount_vnd, status, updated_at"),
        "credit_requests": (
            "erp.credit_requests",
            "id, account_id, requested_vnd, reason, status, updated_at",
        ),
    }
    if kind not in tables:
        raise ValueError("kind must be 'orders' or 'credit_requests'")
    table, columns = tables[kind]
    conditions = []
    params: list[Any] = []
    account_id = args.get("account_id")
    if account_id is not None:
        conditions.append("account_id = %s")
        params.append(_validate_text(account_id, "account_id", 100))
    status = args.get("status")
    if status is not None:
        conditions.append("status = %s")
        params.append(_validate_text(status, "status", 32))
    where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    params.append(_validate_limit(args.get("limit")))
    with _db_connection() as connection:
        return connection.execute(
            f"SELECT {columns} FROM {table}{where} ORDER BY id LIMIT %s",
            params,
        ).fetchall()


def query_gold(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    view = args.get("view", "account_facts")
    if not isinstance(view, str) or view not in {"account_facts", "region_summary"}:
        raise ValueError("view must be 'account_facts' or 'region_summary'")
    account_id = args.get("account_id")
    if account_id is not None:
        account_id = _validate_text(account_id, "account_id", 100)
        if view == "region_summary":
            raise ValueError("account_id can only be used with account_facts")

    if account_id is not None:
        fact = _pipeline_request(f"/facts/{quote(account_id, safe='')}")
        return {"view": view, "gold_version": fact["gold_version"], "rows": [fact]}
    result = _pipeline_request(f"/gold/{view}")
    gold_version = result["gold_version"]
    rows = [{**row, "gold_version": gold_version} for row in result["items"]]
    return {"view": view, "gold_version": gold_version, "rows": rows}


def _pipeline_request(path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    pipeline_url = os.getenv("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
    token = os.getenv("PIPELINE_TOKEN", "")
    try:
        response = httpx.get(
            f"{pipeline_url}{path}",
            params=params,
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )
        if response.status_code == 404:
            raise HTTPException(status_code=404, detail=response.json()["detail"])
        response.raise_for_status()
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="Pipeline service request failed") from exc
    return response.json()


def get_lineage(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    limit = _validate_limit(args.get("limit"), default=20, maximum=100)
    history = _pipeline_request("/lineage/events", {"limit": limit})
    try:
        publication = _pipeline_request("/publication")
    except HTTPException as exc:
        if exc.status_code != 404:
            raise
        publication = None
    return {**history, "publication": publication}


def _qdrant_headers() -> dict[str, str]:
    return {"api-key": os.environ["QDRANT_API_KEY"]}


def _role_condition(role: str) -> dict[str, Any]:
    return {
        "should": [
            {"key": "min_role", "match": {"value": allowed}}
            for allowed in ROLE_FILTERS[role]
        ]
    }


def _qdrant_request(method: str, path: str, **kwargs: Any) -> dict[str, Any]:
    base_url = os.getenv("QDRANT_URL", "http://qdrant:6333").rstrip("/")
    try:
        response = httpx.request(
            method,
            f"{base_url}{path}",
            headers=_qdrant_headers(),
            timeout=10,
            **kwargs,
        )
        response.raise_for_status()
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="Qdrant request failed") from exc
    return response.json()


def _embed(text: str) -> list[float]:
    base_url = os.getenv("LITELLM_URL", "http://litellm:4000").rstrip("/")
    headers = {"Authorization": f"Bearer {os.environ['LITELLM_API_KEY']}"}
    try:
        response = httpx.post(
            f"{base_url}/v1/embeddings",
            headers=headers,
            json={"model": "embed", "input": text},
            timeout=30,
        )
        response.raise_for_status()
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="Embedding service request failed") from exc
    return response.json()["data"][0]["embedding"]


def search_documents(args: dict[str, Any], claims: dict[str, Any]) -> list[dict[str, Any]]:
    query = _validate_text(args.get("query"), "query", 2000)
    top_k = _validate_limit(args.get("top_k"), default=4, maximum=10)
    conditions: list[dict[str, Any]] = [_role_condition(claims["role"])]
    category = args.get("category")
    if category is not None:
        category = _validate_text(category, "category", 32)
        if category not in {"credit", "order", "data", "ops", "privacy", "agent", "vendor"}:
            raise ValueError("category is not supported")
        conditions.append({"key": "category", "match": {"value": category}})
    payload = _qdrant_request(
        "POST",
        "/collections/docs/points/query",
        json={
            "query": _embed(query),
            "filter": {"must": conditions},
            "limit": top_k,
            "with_payload": True,
        },
    )
    return [
        {
            "doc_id": point.get("payload", {}).get(
                "doc_id", point.get("payload", {}).get("id", point.get("id"))
            ),
            "title": point.get("payload", {}).get("title", ""),
            "category": point.get("payload", {}).get("category", ""),
            "content": point.get("payload", {}).get("content", ""),
            "score": point.get("score"),
        }
        for point in payload.get("result", {}).get("points", [])
    ]


def get_document(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    doc_id = _validate_text(args.get("doc_id"), "doc_id", 100)
    payload = _qdrant_request(
        "POST",
        "/collections/docs/points/scroll",
        json={
            "filter": {
                "must": [
                    {"key": "doc_id", "match": {"value": doc_id}},
                    _role_condition(claims["role"]),
                ]
            },
            "limit": 1,
            "with_payload": True,
        },
    )
    points = payload.get("result", {}).get("points", [])
    if not points:
        raise HTTPException(status_code=404, detail="Document not found or not permitted")
    document = points[0].get("payload", {})
    return {
        "doc_id": document.get("doc_id", document.get("id", points[0].get("id"))),
        "title": document.get("title", ""),
        "category": document.get("category", ""),
        "content": document.get("content", ""),
    }


def create_credit_request(args: dict[str, Any], claims: dict[str, Any]) -> dict[str, Any]:
    account_id = _validate_text(args.get("account_id"), "account_id", 100)
    reason = _validate_text(args.get("reason"), "reason", 500)
    requested_vnd = args.get("requested_vnd")
    if isinstance(requested_vnd, bool) or not isinstance(requested_vnd, int):
        raise ValueError("requested_vnd must be an integer")
    if not 0 < requested_vnd <= 5_000_000_000:
        raise ValueError("requested_vnd must be between 1 and 5,000,000,000")
    idempotency_key = _validate_text(args.get("idempotency_key"), "idempotency_key", 80)
    if not 8 <= len(idempotency_key) <= 80:
        raise ValueError("idempotency_key must contain 8 to 80 characters")
    numeric_id = int.from_bytes(hashlib.sha256(idempotency_key.encode()).digest(), "big")
    request_id = f"R-{numeric_id}"

    with _db_connection() as connection:
        account = connection.execute(
            "SELECT id FROM crm.accounts WHERE id = %s", (account_id,)
        ).fetchone()
        if account is None:
            raise HTTPException(status_code=404, detail="Account not found")
        row = connection.execute(
            "INSERT INTO erp.credit_requests "
            "(id, account_id, requested_vnd, reason, status, idempotency_key) "
            "VALUES (%s, %s, %s, %s, 'submitted', %s) "
            "ON CONFLICT (idempotency_key) DO NOTHING "
            "RETURNING id, status",
            (request_id, account_id, requested_vnd, reason, idempotency_key),
        ).fetchone()
        created = row is not None
        if row is None:
            row = connection.execute(
                "SELECT id, status, account_id, requested_vnd, reason "
                "FROM erp.credit_requests WHERE idempotency_key = %s",
                (idempotency_key,),
            ).fetchone()
            if row is None:
                raise RuntimeError("Idempotent credit request could not be read back")
            if (
                row["account_id"] != account_id
                or row["requested_vnd"] != requested_vnd
                or row["reason"] != reason
            ):
                raise HTTPException(
                    status_code=409,
                    detail="idempotency_key was already used with different request data",
                )
        return {
            "request_id": row["id"],
            "status": row["status"],
            "created": created,
            "idempotent_replay": not created,
        }


TOOL_DEFINITIONS: dict[str, dict[str, Any]] = {
    "mcp-data": {
        "describe_dataset": {
            "description": "Describe available CRM, ERP, and published Gold datasets.",
            "properties": {"name": {"type": "string"}},
        },
        "read_crm": {
            "description": "Read customer account details and credit limits.",
            "properties": {
                "account_id": {"type": "string"},
                "region": {"type": "string"},
                "segment": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
        },
        "read_erp": {
            "description": "Read ERP orders or credit requests; analyst and admin only.",
            "properties": {
                "account_id": {"type": "string"},
                "kind": {"type": "string", "enum": ["orders", "credit_requests"]},
                "status": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
        },
        "query_gold": {
            "description": "Read published Gold account facts or regional summary.",
            "properties": {
                "view": {"type": "string", "enum": ["account_facts", "region_summary"]},
                "account_id": {"type": "string"},
            },
        },
        "get_lineage": {
            "description": "Read recent pipeline lineage and the run that published current Gold.",
            "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 100}},
        },
    },
    "mcp-knowledge": {
        "search_documents": {
            "description": "Search policy documents visible to the caller's role.",
            "properties": {
                "query": {"type": "string"},
                "top_k": {"type": "integer", "minimum": 1, "maximum": 10},
                "category": {
                    "type": "string",
                    "enum": ["credit", "order", "data", "ops", "privacy", "agent", "vendor"],
                },
            },
            "required": ["query"],
        },
        "get_document": {
            "description": "Fetch one policy document if its minimum role permits access.",
            "properties": {"doc_id": {"type": "string"}},
            "required": ["doc_id"],
        },
    },
    "mcp-actions": {
        "create_credit_request": {
            "description": "Create an idempotent ERP credit request; analyst and admin only.",
            "properties": {
                "account_id": {"type": "string"},
                "requested_vnd": {"type": "integer", "minimum": 1, "maximum": 5000000000},
                "reason": {"type": "string"},
                "idempotency_key": {"type": "string", "minLength": 8, "maxLength": 80},
            },
            "required": ["account_id", "requested_vnd", "reason", "idempotency_key"],
        },
    },
}

HANDLERS: dict[str, Callable[[dict[str, Any], dict[str, Any]], Any]] = {
    "describe_dataset": describe_dataset,
    "read_crm": read_crm,
    "read_erp": read_erp,
    "query_gold": query_gold,
    "get_lineage": get_lineage,
    "search_documents": search_documents,
    "get_document": get_document,
    "create_credit_request": create_credit_request,
}


def _tool_list() -> list[dict[str, Any]]:
    definitions = TOOL_DEFINITIONS.get(SERVICE)
    if definitions is None:
        raise RuntimeError(f"Unknown MCP service {SERVICE!r}")
    result = []
    for name, definition in definitions.items():
        properties = definition["properties"]
        result.append(
            {
                "name": name,
                "description": definition["description"],
                "inputSchema": {
                    "type": "object",
                    "properties": properties,
                    "required": definition.get("required", []),
                    "additionalProperties": False,
                },
            }
        )
    return result


app = FastAPI(title=SERVICE)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/mcp")
async def mcp(request: Request) -> Response:
    claims = authenticate_header(request.headers.get("authorization"))
    body = await request.json()
    method = body.get("method")
    request_id = body.get("id")

    if method == "notifications/initialized":
        return Response(status_code=202)
    if method == "ping":
        result: dict[str, Any] = {}
    elif method == "initialize":
        result = {
            "protocolVersion": body.get("params", {}).get("protocolVersion", "2025-03-26"),
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVICE, "version": "1.0.0"},
        }
    elif method == "tools/list":
        result = {"tools": _tool_list()}
    elif method == "tools/call":
        params = body.get("params") or {}
        tool_name = params.get("name")
        if not isinstance(tool_name, str) or tool_name not in HANDLERS:
            raise HTTPException(status_code=404, detail="Unknown tool")
        if tool_name not in TOOL_DEFINITIONS[SERVICE]:
            raise HTTPException(status_code=404, detail="Tool is not hosted by this server")
        require_tool_role(tool_name, claims["role"])
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            raise HTTPException(status_code=400, detail="Tool arguments must be an object")
        if tool_name == "create_credit_request" and approval_required():
            signature = credit_approval_signature(request.headers["authorization"], arguments)
            if not verify_secret(request.headers.get("x-credit-approval", ""), signature):
                raise HTTPException(status_code=403, detail="Approved credit request signature required")
        try:
            result_value = HANDLERS[tool_name](arguments, claims)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        result = {
            "content": [
                {"type": "text", "text": json.dumps(result_value, ensure_ascii=False, default=str)}
            ],
            "structuredContent": result_value,
            "isError": False,
        }
    else:
        return JSONResponse(
            status_code=400,
            content={
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": -32601, "message": "Method not found"},
            },
        )

    if request_id is None:
        return Response(status_code=202)
    return JSONResponse(
        content=jsonable_encoder({"jsonrpc": "2.0", "id": request_id, "result": result})
    )
