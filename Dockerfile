# syntax=docker/dockerfile:1

# --------------------------------------------------------------------------- #
# builder: turn the checkout into a wheel. This stage has the source tree and
# build tooling; the runtime stage only ever sees the built wheel.
# --------------------------------------------------------------------------- #
FROM python:3.12-slim AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /build

RUN pip install --no-cache-dir "build>=1.2"

# Only what the wheel build needs (see .dockerignore): metadata + sources.
COPY pyproject.toml README.md LICENSE ./
COPY src ./src

RUN python -m build --wheel --outdir /dist


# --------------------------------------------------------------------------- #
# runtime: slim base, the wheel + the chosen extras, no compilers or source.
# --------------------------------------------------------------------------- #
FROM python:3.12-slim AS runtime

# Extras baked into the image. `web` is everything the console needs; workers
# that talk to Redis/PostgreSQL build with e.g.
#   --build-arg TASKFLOW_EXTRAS=web,redis,postgres
ARG TASKFLOW_EXTRAS=web

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    TASKFLOW_WEBADMIN_HOST=0.0.0.0 \
    TASKFLOW_WEBADMIN_PORT=8000 \
    TASKFLOW_WEBADMIN_DATA_DIR=/data

LABEL org.opencontainers.image.title="taskflow" \
      org.opencontainers.image.description="Backend-agnostic, async-first task scheduling and execution framework" \
      org.opencontainers.image.source="https://github.com/jymchng/taskflow" \
      org.opencontainers.image.licenses="MIT"

# Unprivileged runtime user; /data holds the console's SQLite database.
RUN groupadd --gid 10001 taskflow \
    && useradd --uid 10001 --gid 10001 --no-create-home \
        --shell /usr/sbin/nologin taskflow \
    && install -d -o taskflow -g taskflow /data

WORKDIR /app

COPY --from=builder /dist /tmp/dist
RUN pip install --no-cache-dir "$(ls /tmp/dist/*.whl)[${TASKFLOW_EXTRAS}]" \
    && rm -rf /tmp/dist

USER taskflow

EXPOSE 8000
VOLUME ["/data"]

# Liveness/readiness probe against the console's own JSON health endpoint.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:%s/api/health' % os.environ.get('TASKFLOW_WEBADMIN_PORT', '8000'), timeout=3)"

# Default process: the web console (equivalent to `taskflow web serve`).
# Override it to use the CLI or a worker, for example:
#   docker run ... taskflow --help
#   docker run ... taskflow --config /app/taskflow.toml worker start --app myapp.tasks
CMD ["python", "-m", "taskflow.webadmin"]
