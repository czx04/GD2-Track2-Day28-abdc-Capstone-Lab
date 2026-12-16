import json
import os
import tempfile
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


LITELLM = "http://127.0.0.1:28108"
KEYS = Path(".work/cp4-secrets")
MCP_SERVERS = ["mcp_data", "mcp_knowledge", "mcp_actions"]


def read_key(path):
    if path.parent.is_symlink() or path.is_symlink():
        raise RuntimeError(f"Refusing to use a symlink for {path}")
    if not path.is_file():
        return None
    os.chmod(path.parent, 0o700)
    os.chmod(path, 0o600)
    for line in path.read_text().splitlines():
        name, separator, value = line.partition("=")
        if separator and name == "LITELLM_API_KEY" and value:
            return value
    return None


def secret(name):
    env_value = os.environ.get(name)
    if env_value:
        return env_value
    env_file = Path(".env")
    if not env_file.is_file():
        raise RuntimeError(f"Set {name} in .env")
    for line in env_file.read_text().splitlines():
        key, separator, value = line.strip().partition("=")
        if separator and key == name and value.strip():
            return value.strip().strip("\"'")
    raise RuntimeError(f"Set {name} in .env")


def key_request(endpoint, payload):
    request = Request(
        f"{LITELLM}/key/{endpoint}",
        data=json.dumps(payload).encode(),
        headers={
            "Authorization": f"Bearer {secret('LITELLM_MASTER_KEY')}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urlopen(request, timeout=30) as response:
            return json.load(response)
    except (HTTPError, URLError, TimeoutError) as exc:
        raise RuntimeError(f"LiteLLM key/{endpoint} failed: {exc}") from exc


def create_key(alias, budget, models, mcp_servers):
    result = key_request(
        "generate",
        {
            "models": models,
            "max_budget": budget,
            "duration": "365d",
            "key_alias": alias,
            "object_permission": {"mcp_servers": mcp_servers},
        },
    )
    key = result.get("key")
    if not isinstance(key, str) or not key:
        raise RuntimeError(f"LiteLLM did not return the {alias} virtual key")
    return key


def save_key(path, key):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", dir=path.parent, prefix=".cp4-key-", delete=False
        ) as target:
            temporary = Path(target.name)
            os.chmod(temporary, 0o600)
            target.write(f"LITELLM_API_KEY={key}\n")
        temporary.replace(path)
        os.chmod(path, 0o600)
    finally:
        if temporary and temporary.exists():
            temporary.unlink()


def main():
    keys = (
        (KEYS / "agent.env", "cp4-agent-api", 1.0, MCP_SERVERS),
        (KEYS / "research.env", "cp4-research-agent", 0.5, []),
    )
    for path, alias, budget, mcp_servers in keys:
        key = read_key(path)
        if key is None:
            save_key(path, create_key(alias, budget, ["llm", "embed"], mcp_servers))
        else:
            key_request("update", {"key": key, "object_permission": {"mcp_servers": mcp_servers}})


if __name__ == "__main__":
    main()
