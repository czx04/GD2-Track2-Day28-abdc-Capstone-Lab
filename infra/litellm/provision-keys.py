#!/usr/bin/env python3
"""Idempotently provision the LiteLLM virtual key used by the pipeline service."""

import json
import os
import sys
import tempfile
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def _post_json(url: str, payload: dict, token: str, timeout: int = 30) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8")
    req = Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, json.loads(raw) if raw else {}
    except HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw else {}
        except ValueError:
            body = {"raw_error": raw[:200]}
        return err.code, body


def _verify_existing_key(litellm_url: str, key_path: Path) -> bool:
    if not key_path.is_file():
        return False
    existing = key_path.read_text(encoding="utf-8").strip()
    if not existing:
        return False
    status, _ = _post_json(
        f"{litellm_url}/v1/embeddings",
        {"model": "embed", "input": ["ping"]},
        existing,
        timeout=60,
    )
    return status == 200


def _write_key_atomic(key_path: Path, key_value: str) -> None:
    key_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            dir=str(key_path.parent),
            prefix=".key.",
            delete=False,
            encoding="utf-8",
            newline="\n",
        ) as handle:
            tmp_path = handle.name
            handle.write(f"{key_value}\n")
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, key_path)
    except Exception:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def main() -> int:
    litellm_url = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
    master_key = os.environ.get("LITELLM_MASTER_KEY", "").strip()
    key_file = os.environ.get("KEY_FILE", "/run/secrets/pipeline-embed.key")
    key_alias = os.environ.get("KEY_ALIAS", "pipeline-embed")

    if not master_key:
        print("LITELLM_MASTER_KEY is required", file=sys.stderr)
        return 1

    key_path = Path(key_file)
    if _verify_existing_key(litellm_url, key_path):
        print(f"Existing LiteLLM key for alias '{key_alias}' is valid.")
        return 0

    generate_payload = {
        "key_alias": key_alias,
        "models": ["embed"],
        "max_budget": 0.5,
    }
    status, body = _post_json(f"{litellm_url}/key/generate", generate_payload, master_key)
    if status == 400 and "alias" in json.dumps(body).lower():
        del_status, _ = _post_json(
            f"{litellm_url}/key/delete",
            {"key_aliases": [key_alias]},
            master_key,
        )
        if del_status not in (200, 204):
            print(f"Failed to delete existing alias '{key_alias}' (HTTP {del_status})", file=sys.stderr)
            return 1
        status, body = _post_json(f"{litellm_url}/key/generate", generate_payload, master_key)

    if status != 200 or not isinstance(body.get("key"), str) or not body["key"].strip():
        print(f"Failed to generate LiteLLM key for alias '{key_alias}' (HTTP {status})", file=sys.stderr)
        return 1

    _write_key_atomic(key_path, body["key"].strip())
    print(f"Provisioned LiteLLM key for alias '{key_alias}'.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, URLError, TimeoutError, ValueError) as exc:
        print(f"Key provisioning error: {type(exc).__name__}", file=sys.stderr)
        sys.exit(1)
