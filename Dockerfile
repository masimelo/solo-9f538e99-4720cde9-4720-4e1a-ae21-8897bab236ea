FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY gunicorn.conf.py ./

EXPOSE 8080

# Single worker: warm-up runs in a background thread and the UI reads
# per-run state from Redis itself, so one worker keeps the status page
# deterministic. Threads handle concurrent requests.
CMD ["gunicorn", "--config", "gunicorn.conf.py", "app.wsgi:app"]
