PYTHON ?= $(shell command -v python3 2>/dev/null || echo python)
COMPOSE = docker compose --env-file .env --env-file .llm.env

.PHONY: init-env models up up-core verify test stop status

init-env:
	$(PYTHON) scripts/init_env.py

models: init-env
	$(PYTHON) scripts/download_models.py

up: init-env
	$(PYTHON) scripts/up.py

up-core: init-env
	$(PYTHON) scripts/up.py --profile core

verify: init-env
	$(PYTHON) scripts/verify_core.py

test: init-env
	@if [ -f tests/run_acceptance.py ]; then \
		$(PYTHON) tests/run_acceptance.py; \
	else \
		echo "[test] Bộ acceptance test 10 cases sẽ được hoàn thiện ở chặng Agent; hiện chạy verify hạ tầng Core..."; \
		$(PYTHON) scripts/verify_core.py; \
	fi

stop:
	@if [ -f .env ] && [ -f .llm.env ]; then \
		$(COMPOSE) --profile core --profile data --profile agents --profile observability stop; \
	else \
		docker compose stop; \
	fi

status:
	@if [ -f .env ] && [ -f .llm.env ]; then \
		$(COMPOSE) --profile core --profile data --profile agents --profile observability ps; \
	else \
		docker compose ps; \
	fi
