# syntax=docker/dockerfile:1
# check=skip=JSONArgsRecommended
# ^ CMD below is shell-form on purpose, to expand $PORT — but it uses `exec`,
# which replaces the shell as PID 1, so signal handling is fine despite the lint.
# Pinned by digest: Renovate also picks up rebuilds of the same tag (Debian security fixes), each an automatic patch release
FROM python:3.15.3-slim@sha256:3d798c82cc312c95993cb79b1b22b02c838fc5fa6f43beb5cffe75d067cadc4e

WORKDIR /app

# Install dependencies from app folder
COPY app/requirements.txt .
# pip itself is not needed at runtime: it vendors an old setuptools (pip/_vendor, 70.3.0) that Trivy reports and
# Renovate can't see (it comes with the base image, not from requirements.txt)
RUN pip install --no-cache-dir -r requirements.txt && pip uninstall -y pip

# Copy only the app code (not everything)
COPY app/ .

# Persistent data volume
VOLUME ["/data"]

ENV DATA_DIR=/data
ENV PORT=5000
ENV PYTHONUNBUFFERED=1

EXPOSE 5000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import os, urllib.request; urllib.request.urlopen(f'http://localhost:{os.environ.get(\"PORT\", \"5000\")}/health')" || exit 1

# Run with gunicorn (1 worker — APScheduler runs in-process and must be single-worker).
# Shell form (not exec-form JSON array) so $PORT actually gets substituted; `exec` keeps
# gunicorn as PID 1 so it receives SIGTERM directly for a clean shutdown.
CMD exec gunicorn --bind 0.0.0.0:${PORT:-5000} --workers 1 --threads 4 --timeout 120 --access-logfile - --error-logfile - app:app
