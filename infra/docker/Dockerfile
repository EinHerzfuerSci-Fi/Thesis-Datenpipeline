ARG PYTHON_VERSION=3.14


FROM python:${PYTHON_VERSION}-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /bin/

RUN apt-get update \
    && apt-get install --yes --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

WORKDIR /app

RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    --mount=type=bind,source=simulator/pyproject.toml,target=simulator/pyproject.toml \
    --mount=type=secret,id=github_token,env=GITHUB_TOKEN \
    if [ -n "${GITHUB_TOKEN}" ]; then \
        export GIT_CONFIG_COUNT=1 \
               GIT_CONFIG_KEY_0="url.https://x-access-token:${GITHUB_TOKEN}@github.com/.insteadOf" \
               GIT_CONFIG_VALUE_0="https://github.com/"; \
    fi \
    && uv sync --locked --no-install-project --no-editable --no-default-groups

COPY pyproject.toml uv.lock README.md ./
# Workspace-Mitglied picosim: uv braucht nur seine Metadaten, installiert wird es nicht.
COPY simulator/pyproject.toml simulator/
COPY src/ src/
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=secret,id=github_token,env=GITHUB_TOKEN \
    if [ -n "${GITHUB_TOKEN}" ]; then \
        export GIT_CONFIG_COUNT=1 \
               GIT_CONFIG_KEY_0="url.https://x-access-token:${GITHUB_TOKEN}@github.com/.insteadOf" \
               GIT_CONFIG_VALUE_0="https://github.com/"; \
    fi \
    && uv sync --locked --no-editable --no-default-groups

FROM python:${PYTHON_VERSION}-slim

RUN useradd --system --user-group --uid 10001 --no-create-home pipeline

COPY --from=builder /app/.venv /app/.venv
# SQL-Migrationen für pipeline.migrate (MIGRATIONS_DIR=/app/db)
COPY db/ /app/db/

ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1

WORKDIR /app
USER pipeline

# Git-Stand für pipeline_version(), z. B. GIT_COMMIT=$(git describe --always --dirty);
# steht am Ende, damit ein neuer Commit nur diese Schicht neu baut.
ARG GIT_COMMIT=unknown
ENV PIPELINE_GIT_COMMIT=${GIT_COMMIT}
