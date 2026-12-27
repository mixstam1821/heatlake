.PHONY: setup demo run test lint up down
UV := uv run --extra dev

setup:   ## Install everything into .venv
	uv sync --extra dev

demo:    ## Whole pipeline on synthetic data, offline, about a minute
	$(UV) python tests/make_sample.py lake-demo/source
	HEATLAKE_SOURCE=lake-demo/source HEATLAKE_LAKE=lake-demo HEATLAKE_LAST_YEAR=2025 $(UV) heatlake run --full

run:     ## Whole pipeline on real NOAA data, without Airflow
	$(UV) heatlake run

test:
	$(UV) pytest -q

lint:
	$(UV) ruff check .
	$(UV) ruff format --check .

up:      ## Airflow at http://localhost:8087
	mkdir -p lake site .aws-empty
	AIRFLOW_UID=$$(id -u) docker compose up --build -d

down:
	docker compose down
