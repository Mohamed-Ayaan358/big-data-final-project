# Docker setup

Runs the dashboard (`dashboard/server.py`) together with a local Kafka broker in a single container.

## What's in the image

| Part | Details |
| --- | --- |
| Base | `python:3.13-slim-trixie` |
| Web UI | React app built in a separate Node 26 (Alpine) stage; only the built `dist` is copied into the final image |
| Java | OpenJDK 21 (headless), used by both Spark and Kafka |
| Kafka | Apache Kafka 4.4.0 (Scala 2.13) in KRaft mode, no ZooKeeper |
| Python deps | `prod/requirements.txt`, pinned with `prod/constraints.txt` |
| User | Runs as non-root user `app` |

Kafka data is stored in `/var/lib/kafka/data` and pipeline output in `/app/prod/data`. Both are declared as volumes.

## Build

Run from the **project root** (not from `infra/`):

```bash
docker build -f infra/Dockerfile -t dashboard .
```

To use a different Kafka version:

```bash
docker build -f infra/Dockerfile -t dashboard --build-arg KAFKA_VERSION=4.4.0 .
```

`infra/Dockerfile.dockerignore` is picked up automatically. It keeps `.git`, `node_modules`, local `dist`, `prod/data`, `.env*`, `*.pem` and `*.key` out of the image.

## Run

```bash
docker run --init -p 127.0.0.1:8050:8050 \
  -v dashboard-data:/app/prod/data \
  -v kafka-data:/var/lib/kafka/data \
  -v "$PWD/.secrets/kalshi-key.txt:/app/.secrets/kalshi-key.txt:ro" \
  dashboard
```

Then open <http://localhost:8050>.

| Flag | Why |
| --- | --- |
| `--init` | Runs a small init process as PID 1 so Kafka and Spark child processes are reaped and `docker stop` shuts down cleanly |
| `-p 127.0.0.1:8050:8050` | Publishes the port on this machine only. The dashboard has **no login**, so don't expose it publicly. Keep 8050 on both sides: the server rejects requests whose `Host` header doesn't match its own port |
| `-v dashboard-data:...` | Keeps pipeline output (matched pairs, parquet snapshots) across container replacements |
| `-v kafka-data:...` | Keeps Kafka topics and messages across container replacements |
| `-v ...kalshi-key.txt:...:ro` | Mounts the Kalshi key from the host, read-only. The key is never baked into the image |

Add `-d` to run in the background, and `--env-file .env` if the pipeline needs environment variables.

### Kalshi key

The code looks for the key at `DEFAULT_KEY_FILE`, which is `<parent of the defining file's folder>/.secrets/kalshi-key.txt`. Mount the host file at the path that resolves to inside the container:

- Defined in `prod/settings.py`: `/app/.secrets/kalshi-key.txt` (as in the command above)

Requirements:
- The host file must exist before you start the container, otherwise Docker creates a directory with that name.
- The container user `app` must be able to read it (for example `chmod 644`).
- Don't store the key inside `prod/` or `dashboard/` without ignoring it, or `COPY` will put it in the image. Add `**/.secrets` to `Dockerfile.dockerignore`.

## Startup sequence

`ENTRYPOINT` is a small script (`/usr/local/bin/entrypoint.sh`, created in the Dockerfile) that:

1. Formats Kafka storage on first start (skipped if `meta.properties` already exists).
2. Starts the Kafka broker in the background.
3. Waits (up to about 60 seconds) until `kafka-broker-api-versions.sh` succeeds against `localhost:9092`.
4. Replaces itself with the container command (`python dashboard/server.py --host 0.0.0.0 --port 8050`).

If Kafka doesn't come up, the container exits with an error. See `/opt/kafka/logs/server.log` inside the container.

Docker only supervises the dashboard process. If Kafka crashes later, the container keeps running.

## Data and persistence

- Without the two `-v` volume flags, Docker creates anonymous volumes. Data survives `docker stop` / `docker start` of the same container, but is lost once the container is removed (and deleted immediately with `--rm`).
- To start fresh, remove the named volumes:

  ```bash
  docker volume rm dashboard-data kafka-data
  ```

## Useful commands

```bash
docker ps                       # container status
docker logs -f <container>      # follow logs
docker exec -it <container> bash
docker stop <container>
```

## Troubleshooting

| Symptom | Cause / fix |
| --- | --- |
| `WARN NativeCodeLoader: Unable to load native-hadoop library` | Harmless. Spark falls back to built-in Java classes |
| Dashboard shows "web UI is not built" | The frontend build stage didn't produce `dist`; check the `npm run build` output |
| `host not allowed` (HTTP 400) | The `Host` header doesn't match `localhost:8050`, `127.0.0.1:8050` or `[::1]:8050`. Publish the port as 8050 and use one of those addresses |
| `Kafka did not start` | Check `/opt/kafka/logs/server.log`; a corrupted or mismatched `kafka-data` volume can cause this, so try removing it |
| `JAVA_GATEWAY_EXITED` | Java is missing or failed to start. It should be on the `PATH` in this image |
| Key file permission denied | Make the mounted file readable by the `app` user |
| Build fails compiling a package | The slim image has no compiler. Prefer a version that ships a wheel for your platform |
