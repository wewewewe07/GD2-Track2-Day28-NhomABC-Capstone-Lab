PYTHON ?= $(shell command -v python3 2>/dev/null || echo python)
COMPOSE = docker compose --env-file .env --env-file .llm.env

.PHONY: init-env models up up-core up-data up-obs verify verify-core verify-obs test stop status

init-env:
	$(PYTHON) scripts/init_env.py

models: init-env
	$(PYTHON) scripts/download_models.py

up: init-env
	$(PYTHON) scripts/up.py

up-core: init-env
	$(PYTHON) scripts/up.py --profile core

up-data: init-env
	$(PYTHON) scripts/up.py --profile core --profile data

up-obs: init-env
	$(PYTHON) scripts/up.py --profile core --profile observability

verify-core: init-env
	$(PYTHON) scripts/verify_core.py

verify-obs: init-env
	$(PYTHON) scripts/verify_observability.py

verify: init-env
	$(PYTHON) scripts/verify_core.py
	@if $(COMPOSE) --profile core --profile observability ps --status running --services 2>/dev/null | grep -q prometheus; then \
		$(PYTHON) scripts/verify_observability.py; \
	fi

test: init-env
	$(PYTHON) tests/run_acceptance.py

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

include Makefile.data
