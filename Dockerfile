# One image for the Dagster webserver, daemon and init step.
FROM python:3.12-slim

# uv, the same tool used on the laptop.
COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /bin/uv

# The virtualenv lives outside /app: the repo is mounted at /app at runtime,
# and the laptop's .venv (macOS binaries) must not be used inside Linux.
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/home

WORKDIR /app

# Dependencies first: this layer is cached until pyproject.toml or uv.lock change.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY orchestration/dagster.yaml /opt/dagster/home/dagster.yaml
RUN mkdir -p /opt/dagster/logs
