#!/bin/sh
set -eu

exec python3 - <<'PY'
import fcntl
import os
import secrets
import tempfile
from pathlib import Path


prefixes = {
    "LITELLM_MASTER_KEY": "sk-",
    "LANGFUSE_PUBLIC_KEY": "pk-lf-",
    "LANGFUSE_SECRET_KEY": "sk-lf-",
}
template = Path(".env.example")
env = Path(".env")
work = Path(".work")
work.mkdir(exist_ok=True)
with (work / "init-env.lock").open("a") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    current = env.read_text() if env.exists() else ""
    present = {
        line.split("=", 1)[0].strip().removeprefix("export ")
        for line in current.splitlines()
        if "=" in line and not line.lstrip().startswith("#")
    }
    additions = []
    for line in template.read_text().splitlines():
        if not line or line.startswith(("#", "LLM_")):
            continue
        name = line.split("=", 1)[0]
        if name in present:
            continue
        size = 32 if name == "LANGFUSE_ENCRYPTION_KEY" else 24
        additions.append(f"{name}={prefixes.get(name, '')}{secrets.token_hex(size)}\n")
    if additions:
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", prefix=".env.tmp.", dir=".", delete=False) as output:
                temporary = Path(output.name)
                output.write(current)
                if current and not current.endswith("\n"):
                    output.write("\n")
                output.writelines(additions)
            os.replace(temporary, env)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
PY
