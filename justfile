default:
    @just --list --unsorted

# First-time bootstrap: dependencies and git hooks
[group('setup')]
setup: install
    uv run pre-commit install

# Install dependencies from the lockfile
[group('setup')]
install:
    uv sync

# Build the wheel and sdist into dist/
[group('dev')]
build:
    uv build

# Run the test suite
[group('quality')]
[positional-arguments]
test *args:
    uv run pytest "$@"

# Run the end-to-end tests against a Docker Compose stack
[group('quality')]
[positional-arguments]
test-e2e *args:
    uv run pytest -o testpaths=e2e "$@"

# Run the test suite with a coverage report
[group('quality')]
[positional-arguments]
coverage *args:
    uv run pytest --cov "$@"

# Run every linter
[group('quality')]
[positional-arguments]
lint *args:
    uv run pre-commit run --all-files "$@"

# Format in place
[group('quality')]
format:
    uv run ruff format
    uv run ruff check --fix

# Verify formatting
[group('quality')]
format-check:
    uv run ruff format --check

# Static type checks
[group('quality')]
typecheck:
    uv run mypy

# The CI gate
[group('quality')]
check: format-check lint typecheck test test-e2e

# Remove caches and the local env
[group('quality')]
clean:
    rm -rf .venv .mypy_cache .pytest_cache .ruff_cache dist .coverage
    find . -name __pycache__ -type d -prune -exec rm -rf {} +

# Add Python dependencies
[group('deps')]
[positional-arguments]
add +pkgs:
    uv add "$@"

# Remove Python dependencies
[group('deps')]
[positional-arguments]
remove +pkgs:
    uv remove "$@"

# Refresh the lockfile
[group('deps')]
lock:
    uv lock
