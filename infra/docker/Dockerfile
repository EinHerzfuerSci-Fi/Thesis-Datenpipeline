ARG PYTHON_VERSION=3.14


FROM python:${PYTHON_VERSION}-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

WORKDIR /app

# datenspec ist eine Pfadquelle (Submodul external/Thesis-Datenspec, siehe pyproject.toml).
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    --mount=type=bind,source=simulator/pyproject.toml,target=simulator/pyproject.toml \
    --mount=type=bind,source=external/Thesis-Datenspec,target=external/Thesis-Datenspec \
    uv sync --locked --no-install-project --no-editable --no-default-groups

COPY pyproject.toml uv.lock README.md ./
# Workspace-Mitglied picosim: uv braucht nur seine Metadaten, installiert wird es nicht.
COPY simulator/pyproject.toml simulator/
COPY src/ src/
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=external/Thesis-Datenspec,target=external/Thesis-Datenspec \
    uv sync --locked --no-editable --no-default-groups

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
