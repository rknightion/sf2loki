# syntax=docker/dockerfile:1

# --- Builder: resolve deps + install the project with uv ----------------------
# Digest-pinned (tag kept alongside for readability): reproducible builds +
# Renovate proposes bumps to the digest as new 3.15-slim images publish
# (":latest" or a bare tag defeats both).
# renovate: datasource=docker depName=python versioning=docker
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a AS builder

# Pinned minor tag + digest: reproducible builds + Renovate can propose bumps
# (":latest" defeats both).
# renovate: datasource=docker depName=ghcr.io/astral-sh/uv versioning=docker
COPY --from=ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Install dependencies first (cached layer keyed on the lockfile only).
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-install-project --no-dev --all-extras

# Then the project itself (committed proto stubs ship in the tree; no codegen).
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --all-extras

# --- Runtime: slim, non-root --------------------------------------------------
# renovate: datasource=docker depName=python versioning=docker
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a AS runtime

# Runtime dependencies are installed by uv in the builder; omit the unused
# installer and its independently vendored dependency copies from the image.
RUN python -m pip uninstall --yes pip

# Pick up Debian security fixes not in the pinned base: zlib1g (CVE-2026-85091),
# libzstd1 (CVE-2026-124851), OpenSSL (CVE-2026-107494, CVE-2026-124709) and
# shadow-utils (CVE-2026-150246). Require the fixed versions or newer.
# Drop this once a newer base digest carries all of these fixes.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends --only-upgrade zlib1g libzstd1 \
       openssl libssl3t64 openssl-provider-legacy login.defs passwd \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libzstd1)" ge 1.5.7+dfsg-1+deb13u1 \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libssl3t64)" ge 3.5.10-1~deb13u1 \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' login.defs)" ge 1:4.17.5-0+deb13u1 \
    && dpkg --compare-versions "$(dpkg-query -W -f='${Version}' passwd)" ge 1:4.17.5-0+deb13u1 \
    && rm -rf /var/lib/apt/lists/*

# Injected by the shared container-publish pipeline (release tag or short SHA).
ARG VERSION=dev
LABEL org.opencontainers.image.version="${VERSION}"

RUN groupadd --system --gid 10001 sf2loki \
    && useradd --system --uid 10001 --gid sf2loki --no-create-home sf2loki

WORKDIR /app
# Keep code and dependencies root-owned even when the container root is writable.
COPY --from=builder /app /app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1

USER sf2loki

# health endpoints (/healthz, /readyz); metrics are OTLP push — no scrape port
EXPOSE 8080

# Use /readyz (readiness), not /healthz (liveness): Docker/ECS collapse health
# into a single signal, and for that signal we want "actually serving" — i.e.
# Salesforce auth resolved and the pipeline running. start-period covers the
# normal startup window during which /readyz is legitimately 503.
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
    CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8080/readyz', timeout=2).status==200 else 1)"]

ENTRYPOINT ["python", "-m", "sf2loki"]
CMD ["--config", "/etc/sf2loki/config.yaml"]
