# Sluice task environment: Python 3.12 + pytest + ruff, no network at run time.
# The starter workspace is copied to /app; the verifier (tests/) runs inside a
# fresh copy of this image in shared mode and only needs pytest + the stdlib.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN pip install --no-cache-dir pytest==9.2.0 ruff==0.17.6

WORKDIR /app

COPY workspace/ /app/
