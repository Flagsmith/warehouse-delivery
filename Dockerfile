# syntax=docker/dockerfile:1.7

FROM cgr.dev/chainguard/wolfi-base:latest AS builder

RUN apk add --no-cache python-3.14

COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /usr/local/bin/uv

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never

# Dependencies first, so the layer is reused while the source changes.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY warehouse_delivery ./warehouse_delivery
RUN uv sync --frozen --no-dev --no-editable

# Runtime stage. confluent-kafka wheels bundle librdkafka with SSL and SCRAM,
# so only the interpreter and the C++ runtime are needed.
FROM cgr.dev/chainguard/wolfi-base:latest

RUN apk add --no-cache ca-certificates-bundle libgcc libstdc++ python-3.14 \
  && adduser -D -u 10001 app
WORKDIR /app

COPY --from=builder /app/.venv /app/.venv

ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
USER 10001:10001

ENTRYPOINT ["warehouse-delivery"]
