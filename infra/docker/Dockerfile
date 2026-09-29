# syntax=docker/dockerfile:1

# Ein Image für alle Pipeline-Services (Ingestor, SD-Importer, Auswertung);
# welcher Service läuft, legt compose.yaml über `command` fest.
#
# Build-Kontext ist die Projektwurzel:
#   docker compose build
# datenspec liegt in einem privaten GitHub-Repo. Der Token wird als Build-
# Secret übergeben (siehe compose.yaml) und landet in keiner Image-Schicht.

ARG PYTHON_VERSION=3.14

# --- Build: virtuelle Umgebung mit allen Laufzeitabhängigkeiten --------------
FROM python:${PYTHON_VERSION}-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /bin/

# git wird nur für die Git-Abhängigkeit datenspec gebraucht und bleibt in
# dieser Stufe.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

WORKDIR /app

# Erst nur die Abhängigkeiten: Diese Schicht bleibt im Cache, solange sich
# pyproject.toml und uv.lock nicht ändern.
# GIT_CONFIG_* gilt nur für diesen RUN-Befehl und schreibt nichts in die
# git-Konfiguration des Images.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    --mount=type=secret,id=github_token,env=GITHUB_TOKEN \
    if [ -n "${GITHUB_TOKEN}" ]; then \
        export GIT_CONFIG_COUNT=1 \
               GIT_CONFIG_KEY_0="url.https://x-access-token:${GITHUB_TOKEN}@github.com/.insteadOf" \
               GIT_CONFIG_VALUE_0="https://github.com/"; \
    fi \
    && uv sync --locked --no-install-project --no-editable --no-default-groups

# Dann das eigene Paket.
COPY pyproject.toml uv.lock README.md ./
COPY src/ src/
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=secret,id=github_token,env=GITHUB_TOKEN \
    if [ -n "${GITHUB_TOKEN}" ]; then \
        export GIT_CONFIG_COUNT=1 \
               GIT_CONFIG_KEY_0="url.https://x-access-token:${GITHUB_TOKEN}@github.com/.insteadOf" \
               GIT_CONFIG_VALUE_0="https://github.com/"; \
    fi \
    && uv sync --locked --no-editable --no-default-groups

# --- Laufzeit: nur Python und die fertige Umgebung, kein Quellcode, kein git --
FROM python:${PYTHON_VERSION}-slim

RUN useradd --system --user-group --uid 10001 --no-create-home pipeline

COPY --from=builder /app/.venv /app/.venv

ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1

WORKDIR /app
USER pipeline
