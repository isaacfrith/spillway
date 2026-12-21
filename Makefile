.PHONY: setup check format lint typecheck test up down status logs data-tiny data-small data-standard
setup:
	uv sync --locked
check: lint typecheck test
format:
	uv run --locked ruff format .
lint:
	uv run --locked ruff check .
	uv run --locked ruff format --check .
typecheck:
	uv run --locked pyright
test:
	uv run --locked pytest -q
up:
	docker compose up -d
down:
	docker compose stop
status:
	docker compose ps
logs:
	docker compose logs --tail 100
data-tiny data-small data-standard:
	uv run --locked spillway data generate --profile $(@:data-%=%)
