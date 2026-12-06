# syntax=docker/dockerfile:1.7
# Multi-arch (works on Apple Silicon locally and Graviton t4g EC2).
FROM ghcr.io/astral-sh/uv:0.12.0 AS uv

FROM python:3.12-slim-bookworm AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev

FROM python:3.12-slim-bookworm
RUN groupadd --gid 10001 jarvis && useradd --uid 10001 --gid jarvis --no-create-home --shell /usr/sbin/nologin jarvis
WORKDIR /app
COPY --from=build --chown=root:root /app /app
RUN install -d -o 10001 -g 10001 -m 0700 /app/models
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001:10001
CMD ["jarvis", "--help"]
