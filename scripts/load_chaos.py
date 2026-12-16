"""Load and chaos test script for Vin Day28 (bonus)."""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import Request, urlopen

AGENT_API = "http://127.0.0.1:28101"


def secret(name: str) -> str:
    if os.environ.get(name):
        return os.environ[name]
    for line in Path(".env").read_text(encoding="utf-8").splitlines():
        k, sep, v = line.strip().partition("=")
        if sep and k == name and v.strip():
            return v.strip().strip("\"'")
    raise RuntimeError(f"Missing {name}")


def login(username: str, password: str) -> str:
    req = Request(
        f"{AGENT_API}/auth/login",
        data=json.dumps({"username": username, "password": password}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode())["access_token"]


def one_tool_call(token: str) -> tuple[bool, float]:
    t0 = time.perf_counter()
    try:
        req = Request(
            f"{AGENT_API}/tools/call",
            data=json.dumps({"tool": "read_crm", "args": {"limit": 1}}).encode(),
            headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
            method="POST",
        )
        with urlopen(req, timeout=15) as resp:
            ok = resp.status == 200
    except Exception:
        ok = False
    return ok, (time.perf_counter() - t0) * 1000.0


def main() -> None:
    token = login("analyst", secret("ANALYST_PASSWORD"))
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: one_tool_call(token), range(40)))

    latencies = sorted(lat for _, lat in results)
    ok_count = sum(1 for ok, _ in results if ok)
    p50 = statistics.median(latencies)
    p95 = latencies[int(0.95 * len(latencies)) - 1]
    print(f"Load test (40 req, 8 workers): {ok_count}/40 ok, p50={p50:.1f}ms, p95={p95:.1f}ms")

    t_chaos = time.perf_counter()
    subprocess.run(
        [
            "docker", "compose", "--profile", "core", "--profile", "data", "--profile", "cp4",
            "-f", "compose.yaml", "-f", "compose.postgres.yaml", "-f", "compose.storage.yaml",
            "-f", "compose.models.yaml", "-f", "compose.cdc.yaml", "-f", "compose.lakehouse.yaml",
            "-f", "compose.cp4.yaml", "restart", "mcp-data",
        ],
        check=True,
        timeout=60,
    )
    recovered = False
    while time.perf_counter() - t_chaos < 60:
        ok, _ = one_tool_call(token)
        if ok:
            recovered = True
            break
        time.sleep(1)
    recovery_s = time.perf_counter() - t_chaos
    print(f"Chaos test (restart mcp-data): recovered={recovered} in {recovery_s:.2f}s")


if __name__ == "__main__":
    main()
