FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# py-spy needs to be able to read /proc and attach to the sample process.
# The image keeps yama ptrace_scope at 1; both the sample and py-spy run as
# the same uid inside the container and the sample calls PR_SET_PTRACER_ANY.
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app.py ops_controller.py sample_worker.py /app/
COPY templates /app/templates

EXPOSE 8000

# Single worker with threads: the in-memory supervisor state is per-process.
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "1", "--threads", "8", "--timeout", "120", "app:app"]
