# wiki-stream

Live Wikipedia edits: Wikimedia SSE -> Python -> Kafka -> Spark Structured Streaming -> Delta.

## Need

- Docker Desktop (WSL 2 backend), with about 6 GB memory available to it
- Git

No local Python, Java or Spark needed. Everything runs in containers.

## Setup (PowerShell)

```powershell
copy .env.example .env      # then fill in WIKI_CONTACT
git init
docker compose build producer   # one image, shared with bronze
docker compose run --rm --no-deps producer pytest -q tests
```

## Phase 1: peek

```powershell
docker compose run --rm --no-deps producer python src/peek.py
```

## Phase 2: into Kafka

```powershell
docker compose up -d producer
docker compose logs -f producer
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic wiki.recentchange --max-messages 3
```

## Phase 3: bronze

```powershell
docker compose up -d bronze
docker compose logs -f bronze      # first start downloads the Spark connectors
```

Spark UI: http://localhost:4040

Check the table (stop the stream first to save memory):

```powershell
docker compose stop bronze
docker compose run --rm --no-deps bronze python src/check_bronze.py
```

Crash test:

```powershell
docker compose up -d bronze
docker compose kill bronze
docker compose up -d bronze
```

Give it a minute, then run the check again. Expect `duplicates=0`.

## Stop / reset

```powershell
docker compose down       # keeps data
docker compose down -v    # deletes Kafka data, Delta tables and checkpoints together
```
