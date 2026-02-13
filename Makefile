.PHONY: help install install-dev test test-cov test-fast lint format clean docker-up docker-down db-init db-migrate db-downgrade

help:
	@echo "FlowForge - Distributed Task Orchestration System"
	@echo ""
	@echo "Available targets:"
	@echo "  install         - Install production dependencies"
	@echo "  install-dev     - Install development dependencies"
	@echo "  test            - Run all tests"
	@echo "  test-fast       - Run fast tests (unit only)"
	@echo "  test-cov        - Run tests with coverage report"
	@echo "  lint            - Lint code with ruff"
	@echo "  format          - Format code with black"
	@echo "  type-check      - Type check with mypy"
	@echo "  clean           - Clean up Python cache files"
	@echo "  docker-up       - Start Docker containers (PostgreSQL, Redis)"
	@echo "  docker-down     - Stop Docker containers"
	@echo "  db-init         - Initialize database (create tables)"
	@echo "  db-migrate      - Run Alembic migrations"
	@echo "  db-downgrade    - Downgrade database schema"

install:
	pip install -e .

install-dev:
	pip install -e ".[dev]"

test:
	pytest tests/ -v

test-fast:
	pytest tests/unit/ -v --tb=short

test-cov:
	pytest tests/ --cov=src/flowforge --cov-report=term-missing --cov-report=html -v

lint:
	ruff check src/ tests/

format:
	black src/ tests/
	ruff check --fix src/ tests/

type-check:
	mypy src/flowforge

clean:
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
	find . -type d -name ".pytest_cache" -exec rm -rf {} +
	find . -type d -name ".mypy_cache" -exec rm -rf {} +
	rm -rf htmlcov/
	rm -rf .coverage

docker-up:
	docker-compose up -d

docker-down:
	docker-compose down

db-init:
	python -c "from flowforge.infrastructure.database.session import init_db; init_db()"

db-migrate:
	alembic upgrade head

db-downgrade:
	alembic downgrade -1

db-status:
	alembic current
	alembic history
