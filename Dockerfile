FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT_RANGE=19000-19003 \
    BIND_HOST=127.0.0.1

WORKDIR /srv

COPY requirements.txt ./
# curl + jq let the executable API walkthroughs under /srv/scripts run inside
# the container (`docker compose exec allocator /srv/scripts/...`).
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl jq \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts
COPY tests ./tests
RUN chmod +x /srv/scripts/*.sh

EXPOSE 8000

# --loop asyncio is the default; a single uvicorn worker keeps the in-memory
# port pool, job state machine and shared log store coherent.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
