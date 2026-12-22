.DEFAULT_GOAL := db
.PHONY: dashboard desktop
desktop: export SPILLWAY_DESKTOP=1
desktop: dashboard

dashboard:
	npm --prefix web ci
	npm --prefix web run build
	uv run --locked uvicorn spillway.api:app --host 127.0.0.1 --port 8766

.PHONY: setup check format lint typecheck test up down status logs data-tiny data-small data-standard db api test-integration
db:
	docker compose up -d --wait postgres
	uv run --locked alembic upgrade head
api:
	uv run --locked uvicorn spillway.api:app --host 127.0.0.1 --port "$${SPILLWAY_API_PORT:-8765}"
test-integration: db
	SPILLWAY_INTEGRATION=1 uv run --locked pytest -q tests/integration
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
