.DEFAULT_GOAL := up

COMPOSE = docker compose --profile core --profile data -f compose.yaml -f compose.postgres.yaml -f compose.storage.yaml -f compose.models.yaml -f compose.cdc.yaml -f compose.lakehouse.yaml -f compose.cp4.yaml
DATA_SEED ?= 28
export DATA_SEED
DATA_DIR = .work/cp2-data/$(DATA_SEED)

.PHONY: init-env models up up-core up-cp2 up-cp3 up-cp4 verify verify-core verify-embedding verify-cp2 verify-cp3 verify-cp4 test-cp4 status stop

init-env:
	sh scripts/init-env.sh

models:
	sh infra/models/download.sh

up-core: init-env
	$(COMPOSE) up -d --wait --wait-timeout 180 postgres minio qdrant qdrant-health
	$(COMPOSE) run --rm --no-deps minio-init

up-cp2: up-core
	python3 data/generate.py --seed "$(DATA_SEED)" --output "$(DATA_DIR)"
	$(COMPOSE) exec -T postgres psql -Xq -v ON_ERROR_STOP=1 -U postgres -d capstone < "$(DATA_DIR)/seed.sql"
	$(COMPOSE) up -d --wait --wait-timeout 240 kafka connect
	$(COMPOSE) run --rm --no-deps register-cdc

up-cp3: up-cp2 models
	$(COMPOSE) up -d --wait --wait-timeout 900 vllm-embedding litellm
	$(COMPOSE) run --rm --no-deps litellm-keys-init
	$(COMPOSE) up -d --build --wait --wait-timeout 300 pipeline
	$(COMPOSE) run --rm --no-deps airflow-init
	$(COMPOSE) up -d --wait --wait-timeout 300 airflow-webserver airflow-scheduler

up: up-cp3

up-cp4: up-cp3
	$(COMPOSE) up -d --force-recreate --no-deps --wait --wait-timeout 300 litellm
	python3 scripts/init-cp4-keys.py
	$(COMPOSE) --profile cp4 up -d --build --wait --wait-timeout 300 mcp-data mcp-knowledge mcp-actions research-agent agent-api

verify:
	python3 scripts/verify-cp1.py

verify-core:
	python3 scripts/verify-cp1.py --core

verify-embedding:
	python3 scripts/verify-cp1.py --skip-chat

verify-cp2:
	python3 scripts/verify-cp2.py --seed "$(DATA_SEED)"

verify-cp3:
	python3 scripts/verify-cp3.py --seed "$(DATA_SEED)"

verify-cp4:
	python3 scripts/verify-cp4.py

test-cp4:
	$(COMPOSE) --profile cp4 run --build --rm --no-deps mcp-data python -m unittest -v test_auth

status:
	$(COMPOSE) --profile cp4 ps -a

stop:
	$(COMPOSE) --profile cp4 stop
