"""Runtime configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    pipeline_token: str
    kafka_bootstrap_servers: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    lake_bucket: str
    postgres_dsn: str
    qdrant_url: str
    qdrant_api_key: str
    litellm_url: str
    litellm_embed_key_file: str
    litellm_embed_key: str
    documents_path: str
    contracts_path: str
    local_lake_dir: str | None = None

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            pipeline_token=os.environ.get("PIPELINE_TOKEN", ""),
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            minio_endpoint=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            minio_access_key=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
            minio_secret_key=os.environ.get("MINIO_SECRET_KEY", ""),
            lake_bucket=os.environ.get("LAKE_BUCKET", "lake"),
            postgres_dsn=os.environ.get("POSTGRES_DSN", ""),
            qdrant_url=os.environ.get("QDRANT_URL", "http://qdrant:6333"),
            qdrant_api_key=os.environ.get("QDRANT_API_KEY", ""),
            litellm_url=os.environ.get("LITELLM_URL", "http://litellm:4000"),
            litellm_embed_key_file=os.environ.get(
                "LITELLM_EMBED_KEY_FILE", "/run/secrets/pipeline-embed.key"
            ),
            litellm_embed_key=os.environ.get("LITELLM_EMBED_KEY", ""),
            documents_path=os.environ.get("DOCUMENTS_PATH", "/data/documents.json"),
            contracts_path=os.environ.get(
                "CONTRACTS_PATH", "/app/contracts/silver-contract.yaml"
            ),
            local_lake_dir=os.environ.get("LOCAL_LAKE_DIR") or None,
        )

    def resolve_embed_key(self) -> str:
        """Read LiteLLM embed key dynamically from file, falling back to env var."""
        key_path = Path(self.litellm_embed_key_file)
        if self.litellm_embed_key_file and key_path.is_file():
            content = key_path.read_text(encoding="utf-8").strip()
            if content:
                return content
        if self.litellm_embed_key:
            return self.litellm_embed_key.strip()
        raise RuntimeError("LiteLLM embed key not available in key file or env")
