# Build from the project root:
#   docker build -f infra/Dockerfile -t dashboard .

# ---- React UI ----
FROM node:26-alpine AS web
WORKDIR /web
COPY dashboard/web/package.json dashboard/web/package-lock.json ./
RUN npm ci
COPY dashboard/web/ ./
RUN npm run build

# ---- Runtime ----
FROM python:3.13-slim-trixie

ARG KAFKA_VERSION=4.4.0
ARG SCALA_VERSION=2.13

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    KAFKA_HOME=/opt/kafka \
    PATH=/opt/kafka/bin:$PATH

# Java runs both Spark and Kafka (found via PATH); Spark also needs procps.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Kafka
RUN mkdir -p /opt/kafka \
    && curl -fSL --retry 3 "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz" \
       | tar -xz -C /opt/kafka --strip-components=1 \
    && sed -i 's|^log.dirs=.*|log.dirs=/var/lib/kafka/data|' /opt/kafka/config/server.properties

WORKDIR /app

COPY prod/requirements.txt prod/requirements.txt
COPY prod/constraints.txt prod/constraints.txt
RUN pip install -r prod/requirements.txt -c prod/constraints.txt

# server.py expects prod/ and dashboard/ side by side.
COPY prod/ prod/
COPY dashboard/ dashboard/
COPY --from=web /web/dist dashboard/web/dist

# Start Kafka, wait until it answers, then run the dashboard.
COPY --chmod=755 <<'EOF' /usr/local/bin/entrypoint.sh
#!/bin/bash
set -e
config="$KAFKA_HOME/config/server.properties"

if [ ! -f /var/lib/kafka/data/meta.properties ]; then
    kafka-storage.sh format --standalone -t "$(kafka-storage.sh random-uuid)" -c "$config"
fi
kafka-server-start.sh -daemon "$config"

for attempt in $(seq 1 30); do
    if kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1; then
        exec "$@"
    fi
    sleep 2
done
echo "Kafka did not start; see $KAFKA_HOME/logs/server.log" >&2
exit 1
EOF

RUN useradd --create-home app \
    && mkdir -p /app/prod/data /var/lib/kafka/data /opt/kafka/logs \
    && chown -R app:app /app /var/lib/kafka /opt/kafka/logs
USER app

VOLUME ["/app/prod/data", "/var/lib/kafka/data"]
EXPOSE 8050

ENTRYPOINT ["entrypoint.sh"]
# 0.0.0.0 is required for Docker port publishing to reach the server.
CMD ["python", "dashboard/server.py", "--host", "0.0.0.0", "--port", "8050"]
