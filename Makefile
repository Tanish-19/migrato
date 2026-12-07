.PHONY: install up demo-seed demo-workload test services-test fault-test bench compose-check
PYTHON ?= python3.12
install:
	$(PYTHON) -m pip install -e '.[test]'
up:
	docker compose up -d --wait mysql postgres kafka connect
demo-seed:
	$(PYTHON) -m workloads.shop seed --rows 10000
demo-workload:
	$(PYTHON) -m workloads.shop run
test:
	$(PYTHON) -m pytest -q
services-test:
	$(PYTHON) -m pytest -q --services
fault-test:
	$(PYTHON) -m pytest -q --services --faults
bench:
	migrato benchmark --rows 10000 --recovery
compose-check:
	docker compose --profile workload --profile observability config -q
