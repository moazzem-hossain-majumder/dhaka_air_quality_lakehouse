.PHONY: install setup up down logs test lint diagrams benchmark streaming_up

install:
	pip install -r requirements.txt -r requirements_dev.txt

setup:
	cp -n .env.example .env || true
	mkdir -p secrets

up: setup
	docker compose up -d --build

streaming_up: setup
	docker compose --profile streaming up -d --build

down:
	docker compose down

logs:
	docker compose logs -f airflow

test:
	python -m pytest -q

lint:
	ruff check .

diagrams:
	python scripts/make_diagrams.py

benchmark:
	python scripts/benchmark.py
