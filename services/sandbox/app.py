import logging
import os
import secrets
import threading
import time
from contextlib import closing
from typing import Annotated

import docker
from docker.types import LogConfig
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, ConfigDict, Field
from requests.exceptions import RequestException

logger = logging.getLogger(__name__)
app = FastAPI(title="sandbox-runner")
IMAGE = "python:3.12-alpine"
TIMEOUT = 10
SLOTS = threading.BoundedSemaphore(2)
RUNS = Counter("day28_sandbox_runs_total", "Completed sandbox executions", ["outcome"])
for outcome in ("ok", "error", "timeout"):
    RUNS.labels(outcome)


class RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    code: str = Field(min_length=1, max_length=8000)


def authenticate(authorization: Annotated[str | None, Header()] = None) -> None:
    token = os.environ["SANDBOX_TOKEN"]
    if not token or not secrets.compare_digest((authorization or "").encode(), f"Bearer {token}".encode()):
        raise HTTPException(status_code=401, detail="Invalid sandbox bearer token")


def runtime_info(client: docker.DockerClient) -> tuple[str, str]:
    info = client.info()
    runtime = "runsc" if "runsc" in info.get("Runtimes", {}) else "runc"
    return info["KernelVersion"], runtime


@app.get("/health")
def health() -> dict[str, str]:
    try:
        with closing(docker.from_env(timeout=3)) as client:
            client.ping()
            client.images.get(IMAGE)
    except (docker.errors.DockerException, RequestException) as exc:
        raise HTTPException(status_code=503, detail="Sandbox runtime unavailable") from exc
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/probe", dependencies=[Depends(authenticate)])
def probe() -> dict[str, str]:
    try:
        with closing(docker.from_env(timeout=3)) as client:
            kernel, runtime = runtime_info(client)
    except (docker.errors.DockerException, RequestException) as exc:
        raise HTTPException(status_code=503, detail="Sandbox runtime unavailable") from exc
    return {"kernel": kernel, "runtime": runtime}


def execute(client: docker.DockerClient, code: str) -> dict:
    _, runtime = runtime_info(client)
    started = time.monotonic()
    container = client.containers.create(
        IMAGE,
        entrypoint=["python", "-I", "-B", "-u", "-c"],
        command=[code],
        network_mode="none",
        read_only=True,
        cap_drop=["ALL"],
        security_opt=["no-new-privileges"],
        pids_limit=32,
        mem_limit="96m",
        memswap_limit="96m",
        nano_cpus=500_000_000,
        user="65534:65534",
        tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m,mode=1777"},
        runtime=runtime,
        log_config=LogConfig(type="json-file", config={"max-size": "16k", "max-file": "1"}),
        labels={"io.vin-day28.component": "sandbox-job"},
    )
    try:
        container.start()
        deadline = time.monotonic() + TIMEOUT
        container.reload()
        while container.attrs["State"]["Running"] and time.monotonic() < deadline:
            time.sleep(0.2)
            container.reload()
        timed_out = container.attrs["State"]["Running"]
        if timed_out:
            try:
                container.kill()
            except docker.errors.APIError as kill_error:
                if kill_error.status_code != 409:
                    raise
            container.reload()
        state = container.attrs["State"]
        return {
            "exit_code": 137 if timed_out else state["ExitCode"],
            "timed_out": timed_out,
            "stdout": container.logs(stdout=True, stderr=False).decode(errors="replace")[:4000],
            "stderr": container.logs(stdout=False, stderr=True).decode(errors="replace")[:2000],
            "oom_killed": bool(state.get("OOMKilled")),
            "runtime": container.attrs["HostConfig"]["Runtime"],
            "seconds": round(time.monotonic() - started, 3),
        }
    finally:
        container.remove(force=True)


@app.post("/run", dependencies=[Depends(authenticate)])
def run(body: RunRequest) -> dict:
    if not SLOTS.acquire(blocking=False):
        raise HTTPException(status_code=429, detail="Sandbox busy")
    try:
        with closing(docker.from_env(timeout=5)) as client:
            result = execute(client, body.code)
    except (docker.errors.DockerException, RequestException):
        RUNS.labels("error").inc()
        logger.error("Sandbox execution could not complete")
        raise HTTPException(status_code=503, detail="Sandbox execution unavailable") from None
    finally:
        SLOTS.release()
    outcome = "timeout" if result["timed_out"] else "ok" if result["exit_code"] == 0 else "error"
    RUNS.labels(outcome).inc()
    return result
