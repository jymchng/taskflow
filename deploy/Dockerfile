# taskflow production image: zero-dependency core + chosen extras.
# Build from the repository root:  docker build -f deploy/Dockerfile -t taskflow .
FROM python:3.12-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install the package first (better layer caching), then the application.
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir ".[redis,postgres,cron]" \
    && useradd --create-home --uid 10001 taskflow \
    && install -d -o taskflow -g taskflow /data

# Application code and configuration (mount or COPY in downstream images).
COPY examples ./examples

USER taskflow

# Workers/schedulers are long-running processes; SIGTERM triggers graceful
# drain (see docs/deployment/docker.md for stop_grace_period alignment).
CMD ["taskflow", "--help"]
