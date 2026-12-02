FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /bin/uv

WORKDIR /src
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN uv pip install --system . "celery[redis]"

WORKDIR /app
COPY e2e/app.py .
