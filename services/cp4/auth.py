import hashlib
import hmac
import json
import os
import secrets
import time
from typing import Any

import jwt
from fastapi import HTTPException

ISSUER = "vin-day28"
ROLE_LEVEL = {"viewer": 0, "analyst": 1, "admin": 2, "research": 0}

TOOL_ROLES = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
}


def issue_token(subject: str, role: str, ttl_seconds: int = 3600) -> str:
    if role not in ROLE_LEVEL:
        raise ValueError(f"Unknown role: {role}")
    now = int(time.time())
    return jwt.encode(
        {
            "iss": ISSUER,
            "sub": subject,
            "role": role,
            "iat": now,
            "exp": now + ttl_seconds,
        },
        os.environ["JWT_SECRET"],
        algorithm="HS256",
    )


def decode_token(token: str) -> dict[str, Any]:
    try:
        claims = jwt.decode(
            token,
            os.environ["JWT_SECRET"],
            algorithms=["HS256"],
            issuer=ISSUER,
            options={"require": ["exp", "sub", "role"]},
        )
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status_code=401, detail="Invalid or expired bearer token") from exc

    role = claims.get("role")
    if role not in ROLE_LEVEL:
        raise HTTPException(status_code=403, detail="Unknown role")
    return claims


def authenticate_header(authorization: str | None) -> dict[str, Any]:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Bearer token required")
    return decode_token(authorization[7:])


def require_tool_role(tool: str, role: str) -> None:
    allowed = TOOL_ROLES.get(tool)
    if allowed is None:
        raise HTTPException(status_code=404, detail=f"Unknown tool: {tool}")
    if role not in allowed:
        raise HTTPException(status_code=403, detail=f"Role '{role}' may not call {tool}")


def verify_secret(candidate: str, expected: str | None) -> bool:
    return bool(expected) and secrets.compare_digest(candidate.encode(), expected.encode())


def approval_required() -> bool:
    return os.getenv("CREDIT_APPROVAL_REQUIRED") == "1"


def credit_approval_signature(authorization: str, arguments: dict[str, Any]) -> str:
    message = json.dumps(
        ["credit-request-approval", authorization, arguments],
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    return hmac.new(os.environ["JWT_SECRET"].encode(), message, hashlib.sha256).hexdigest()
