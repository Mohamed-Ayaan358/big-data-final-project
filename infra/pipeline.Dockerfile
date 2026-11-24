FROM python:3.11.13-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir torch==2.8.0 --index-url https://download.pytorch.org/whl/cpu
RUN pip install --no-cache-dir pyspark==4.0.1 sentence-transformers==5.1.0 \
    confluent-kafka==2.11.1 requests==2.32.5 websockets==15.0.1 pyarrow==21.0.0
RUN useradd -m app && mkdir -p /home/app/.cache /home/app/.ivy2 && chown -R app /home/app
USER app
ENV HOME=/home/app
WORKDIR /app
