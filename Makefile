.PHONY: up down run test lint

up:
	docker compose up -d

down:
	docker compose down

run:
	uvicorn app.main:app --host 0.0.0.0 --port 9090

test:
	pytest -v

lint:
	ruff check .
