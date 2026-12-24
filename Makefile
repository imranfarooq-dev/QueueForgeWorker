COMPOSE ?= docker compose
IMAGE ?= ghcr.io/imranfarooq-dev/queueforgeworker
TAG ?= latest
SERVICE ?= worker

.PHONY: help build up down restart logs ps config deploy test

help:
	@echo "QueueForgeWorker — infrastructure targets"
	@echo "  make build    Build the worker image via docker compose"
	@echo "  make up       Start the full stack (worker + redis + kafka + zookeeper)"
	@echo "  make down     Stop the stack and remove containers"
	@echo "  make restart  Recreate the stack"
	@echo "  make logs     Follow logs for SERVICE (default: worker)"
	@echo "  make ps       Show stack status"
	@echo "  make config   Validate and render the compose file"
	@echo "  make deploy   Run scripts/deploy.sh (remote pull + up)"
	@echo "  make test     Run the Python test suite"

build:
	./scripts/build.sh

up:
	./scripts/up.sh

down:
	./scripts/down.sh

restart: down up

logs:
	./scripts/logs.sh $(SERVICE)

ps:
	$(COMPOSE) ps

config:
	$(COMPOSE) config

deploy:
	./scripts/deploy.sh

test:
	pytest
