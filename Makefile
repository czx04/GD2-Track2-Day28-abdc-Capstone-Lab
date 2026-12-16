.DEFAULT_GOAL := up

COMPOSE_BASE = docker compose --profile core --profile data -f compose.yaml -f compose.postgres.yaml -f compose.storage.yaml -f compose.models.yaml -f compose.cdc.yaml -f compose.lakehouse.yaml -f compose.cp4.yaml
COMPOSE = $(COMPOSE_BASE)
COMPOSE_CP5 = $(COMPOSE_BASE) -f compose.cp5.yaml --profile cp4 --profile cp5
COMPOSE_CP6 = $(COMPOSE_CP5) -f compose.cp6.yaml --profile cp6
GATEWAY_SERVICES = mcp-data mcp-knowledge mcp-actions research-agent agent-api
OBSERVABILITY_SERVICES = clickhouse redis langfuse-web langfuse-worker prometheus grafana
DATA_SEED ?= 28
export DATA_SEED
DATA_DIR = .work/cp2-data/$(DATA_SEED)

.PHONY: init-env models up up-core up-cp2 up-cp3 up-cp4 up-cp5 up-cp6 gateway-keys sandbox-image verify verify-core verify-embedding verify-cp2 verify-cp3 verify-cp4 test test-cp4 load-chaos status stop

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

up: up-cp6

gateway-keys: up-cp3
	python3 scripts/init-cp4-keys.py

up-cp4: gateway-keys
	$(COMPOSE) --profile cp4 up -d --build --wait --wait-timeout 300 $(GATEWAY_SERVICES)

sandbox-image:
	docker image inspect python:3.12-alpine >/dev/null 2>&1 || docker pull python:3.12-alpine

up-cp5: COMPOSE = $(COMPOSE_CP5)
up-cp5: gateway-keys sandbox-image
	python3 scripts/verify-cp3.py --ready-only
	$(COMPOSE_CP5) up -d --build --wait --wait-timeout 300 sandbox-runner $(GATEWAY_SERVICES)

up-cp6: COMPOSE = $(COMPOSE_CP6)
up-cp6: gateway-keys sandbox-image
	python3 scripts/verify-cp3.py --ready-only
	$(COMPOSE_CP6) up -d --build --wait --wait-timeout 420 sandbox-runner $(GATEWAY_SERVICES) $(OBSERVABILITY_SERVICES)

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

test:
	python3 tests/acceptance.py

load-chaos:
	python3 scripts/load_chaos.py

test-cp4:
	$(COMPOSE) --profile cp4 run --build --rm --no-deps mcp-data python -m unittest -v test_auth

status:
	$(COMPOSE_CP6) ps -a

stop:
	$(COMPOSE_CP6) stop
