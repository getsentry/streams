# syntax=docker/dockerfile:1

FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Create non-root user and group
RUN set -ex; \
    groupadd -r streaming-operator --gid 1000; \
    useradd -r -m -g streaming-operator --uid 1000 streaming-operator

# Install minimal OS deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install uv
COPY --from=ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f /uv /uvx /usr/local/bin/
# Install into the image's Python instead of a .venv
ENV UV_PROJECT_ENVIRONMENT=/usr/local

# Install Python dependencies from uv.lock, including the
# operator extra (kopf and kubernetes).
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --extra operator

# Copy application source (owned by non-root user)
COPY --chown=streaming-operator:streaming-operator README.md README.md
COPY --chown=streaming-operator:streaming-operator sentry_streams_k8s/ sentry_streams_k8s/

# Install the package
RUN uv sync --locked --no-dev --no-editable --extra operator

# Ensure workspace ownership
RUN chown -R streaming-operator:streaming-operator /app

# Switch to non-root user
USER streaming-operator

ENTRYPOINT ["streams-k8s-operator"]
