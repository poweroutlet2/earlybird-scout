FROM python:3.11-slim-bookworm

WORKDIR /app

RUN pip install --no-cache-dir uv

COPY pyproject.toml README.md alembic.ini ./
COPY migrations ./migrations
COPY src ./src

RUN uv sync --extra ui

ENV PATH="/app/.venv/bin:$PATH"
ENV PYTHONUNBUFFERED=1
