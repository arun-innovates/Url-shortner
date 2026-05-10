# Running the URL Shortener

Operational runbook — how to start, stop, inspect, and troubleshoot the
stack. Read [README.md](README.md) for the design and
[WALKTHROUGH.md](WALKTHROUGH.md) for the code tour.

---

## Table of contents

1. [Prerequisites](#prerequisites)
2. [Quickstart (Docker Compose)](#quickstart-docker-compose)
3. [What `make up` actually does](#what-make-up-actually-does)
4. [Per-service start / stop / restart](#per-service-start--stop--restart)
5. [Verifying it works](#verifying-it-works)
6. [Inspecting state](#inspecting-state)
7. [Logs & live debugging](#logs--live-debugging)
8. [Stopping & cleaning up](#stopping--cleaning-up)
9. [Running natively (no Docker)](#running-natively-no-docker)
10. [Environment variables](#environment-variables)
11. [Ports cheatsheet](#ports-cheatsheet)
12. [Troubleshooting](#troubleshooting)

---

## Prerequisites

| Tool           | Min version | Used for                                 |
|----------------|-------------|------------------------------------------|
| Docker Desktop | 4.30+       | Runs all 6 containers                    |
| Docker Compose | v2.x        | Bundled with Docker Desktop              |
| `curl`         | any         | Smoke testing the API                    |
| `make`         | any         | Convenience wrapper (optional)           |
| Go             | 1.24+       | Only if you want to build natively       |

Check before starting:

```bash
docker --version           # Docker version 28.x
docker compose version     # Docker Compose version v2.x
docker info                # must succeed → daemon is running
```

If `docker info` fails on macOS, start Docker Desktop:

```bash
open -a Docker
# wait until docker info succeeds
until docker info >/dev/null 2>&1; do sleep 2; done
echo "docker ready"
```

Make sure these host ports are free: **8080, 5432, 6379, 9092**. Check with:

```bash
lsof -iTCP:8080 -iTCP:5432 -iTCP:6379 -iTCP:9092 -sTCP:LISTEN
```

If any are taken (e.g. you already have a local Postgres on 5432), either
stop that service or remap the port in [docker-compose.yml](docker-compose.yml).

---

## Quickstart (Docker Compose)

From the repo root:

```bash
make up
```

That's it. Wait ~30-60 seconds the first time (image builds + KGS seeds
the pool), then:

```bash
make smoke
```

Expected output:

```
shorten -> abc1234
HTTP/1.1 302 Found
Location: https://example.com/some/long/path
...
```

If you see a `302` with the `Location` header pointing back to your
original URL, the entire flow works: HTTP layer → KGS pool claim →
Postgres insert → Redis cache → 302 redirect.

---

## What `make up` actually does

```bash
make up
# is equivalent to:
docker compose up --build -d
```

Compose starts services in a specific order driven by `depends_on` +
healthchecks (see [docker-compose.yml](docker-compose.yml)):

```
postgres ─┐
redis ────┼──► (all healthy?)
kafka ────┘            │
                       ▼
                       ├──► api
                       ├──► kgs
                       └──► click-consumer
```

So infra waits for `pg_isready`, `redis-cli ping`, and `kafka-topics --list`
before any Go service starts. No flaky startup races.

On first run only:

1. Postgres applies [migrations/001_init.sql](migrations/001_init.sql)
   from `/docker-entrypoint-initdb.d` (mounted via compose).
2. Kafka creates the `url.clicks` topic on first publish (auto-create
   enabled in [docker-compose.yml](docker-compose.yml)).
3. KGS seeds 20,000 codes into `available_keys` (between
   `POOL_LOW_WATERMARK` and `POOL_HIGH_WATERMARK`).

Subsequent `make up` calls just start the existing containers — no
re-init. Use `make clean` to wipe volumes and force a fresh init.

---

## Per-service start / stop / restart

Compose treats each service independently. To target one:

```bash
# start just the infra (skip Go services)
docker compose up -d postgres redis kafka

# rebuild + restart only the api
docker compose up --build -d api

# restart click-consumer (no rebuild)
docker compose restart click-consumer

# stop one service, leave others running
docker compose stop kgs

# start a stopped one
docker compose start kgs

# remove + recreate (e.g. after env var change)
docker compose up -d --force-recreate api
```

Useful when you change code in one binary and want to redeploy just that
one:

```bash
# edited cmd/api/main.go → rebuild + restart only api
docker compose up --build -d api
```

---

## Verifying it works

### Quick smoke (the `make smoke` flow expanded)

```bash
# 1. Healthcheck
curl -s http://localhost:8080/healthz -w "status=%{http_code}\n"
# expect: status=200

# 2. Shorten with auto-generated code
curl -s -X POST http://localhost:8080/api/shorten \
  -H 'Content-Type: application/json' \
  -d '{"long_url":"https://example.com/test"}'
# expect: {"short_url":"http://localhost:8080/XYZ1234","short_code":"XYZ1234"}

# 3. Shorten with custom alias
curl -s -X POST http://localhost:8080/api/shorten \
  -H 'Content-Type: application/json' \
  -d '{"long_url":"https://anthropic.com","custom_alias":"mylink"}'
# expect: {"short_url":"http://localhost:8080/mylink","short_code":"mylink"}

# 4. Custom alias collision
curl -s -X POST http://localhost:8080/api/shorten \
  -H 'Content-Type: application/json' \
  -d '{"long_url":"https://example.com","custom_alias":"mylink"}' \
  -w "\nstatus=%{http_code}\n"
# expect: status=409

# 5. Redirect (use the code from step 2)
curl -is http://localhost:8080/mylink | head -3
# expect: HTTP/1.1 302 Found ; Location: https://anthropic.com

# 6. 404 path
curl -s -o /dev/null -w "status=%{http_code}\n" http://localhost:8080/nope999
# expect: status=404

# 7. TTL test
curl -s -X POST http://localhost:8080/api/shorten \
  -H 'Content-Type: application/json' \
  -d '{"long_url":"https://example.com","custom_alias":"ttl3","ttl_seconds":2}'
sleep 3
curl -s -o /dev/null -w "status=%{http_code}\n" http://localhost:8080/ttl3
# expect: status=404 (after 2s TTL)
```

### Verify the click pipeline

```bash
# Generate traffic
for i in $(seq 1 25); do curl -s -o /dev/null http://localhost:8080/mylink; done

# Wait for the consumer to flush (default 2s window)
sleep 4

# Confirm click_count was bumped
docker compose exec postgres psql -U shortener -d shortener \
  -c "SELECT short_code, click_count FROM urls;"
# expect: mylink with click_count = 25
```

If the count is 0, see [troubleshooting](#troubleshooting).

---

## Inspecting state

### Postgres

```bash
# Open an interactive psql shell
docker compose exec postgres psql -U shortener -d shortener

# Or one-shot queries:
docker compose exec postgres psql -U shortener -d shortener \
  -c "SELECT COUNT(*) FROM available_keys;"          # KGS pool depth

docker compose exec postgres psql -U shortener -d shortener \
  -c "SELECT short_code, click_count, expires_at FROM urls ORDER BY created_at;"

docker compose exec postgres psql -U shortener -d shortener \
  -c "SELECT short_code FROM available_keys ORDER BY short_code LIMIT 5;"
```

Connect from the host (with any psql client) using:

```
host=localhost port=5432 user=shortener password=shortener dbname=shortener
```

### Redis

```bash
# Interactive
docker compose exec redis redis-cli

# What keys are cached
docker compose exec redis redis-cli KEYS 'u:*'

# Inspect one
docker compose exec redis redis-cli GET u:mylink
docker compose exec redis redis-cli TTL u:mylink

# How many cache entries
docker compose exec redis redis-cli DBSIZE
```

### Kafka

```bash
# List topics
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Topic details (partitions, ISR, etc.)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic url.clicks

# Tail recent click events
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic url.clicks \
  --from-beginning --max-messages 10

# Consumer group lag (CURRENT-OFFSET vs LOG-END-OFFSET)
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group click-consumer
```

A non-zero `LAG` means the click-consumer is falling behind. See
[troubleshooting](#troubleshooting).

---

## Logs & live debugging

```bash
# All services, last 100 lines + follow
make logs

# Equivalent
docker compose logs -f --tail=100

# One service
docker compose logs -f api
docker compose logs -f click-consumer
docker compose logs -f kgs

# Only since 5 minutes ago
docker compose logs --since=5m api

# Just the last 20 lines, no follow
docker compose logs --tail=20 api
```

What healthy logs look like:

```text
api-1             | 2026/05/10 06:21:41 api listening on :8080
kgs-1             | 2026/05/10 06:21:37 kgs running: low=10000 high=20000 interval=5s
kgs-1             | 2026/05/10 06:21:38 kgs inserted 20000 new codes (depth now ~20000)
click-consumer-1  | 2026/05/10 06:21:41 click-consumer running: topic=url.clicks flush=2s/500
click-consumer-1  | 2026/05/10 06:31:40 flushed 20 clicks across 2 codes
```

`flushed N clicks across M codes` is the click-consumer telling you a
batch hit Postgres. Watch this when verifying the pipeline.

---

## Stopping & cleaning up

```bash
# Stop containers (volumes preserved → next start has the same data)
make down
# = docker compose down

# Stop + delete volumes (fresh DB / pool / Kafka log on next start)
make clean
# = docker compose down -v

# Remove built images too (forces full rebuild)
docker compose down -v --rmi local

# Just stop without removing containers
docker compose stop
```

`make clean` is the "I want a clean slate" command. Use it when:

- You changed [migrations/001_init.sql](migrations/001_init.sql) — Postgres
  only runs migrations on first boot of an empty volume, so you must wipe.
- The KGS pool is in an inconsistent state.
- Kafka offsets are confusing the consumer.

---

## Running natively (no Docker)

Useful for fast iteration on a single binary while keeping infra
containerised.

### Step 1 — start only the infra in Docker

```bash
docker compose up -d postgres redis kafka
```

### Step 2 — set env vars to point at localhost

The defaults baked into [internal/config/config.go](internal/config/config.go)
target Docker network names (`postgres`, `redis`, `kafka`). Override them:

```bash
export POSTGRES_DSN="postgres://shortener:shortener@localhost:5432/shortener?sslmode=disable"
export REDIS_ADDR="localhost:6379"
export KAFKA_BROKER="localhost:9092"   # PLAINTEXT host listener
export HTTP_ADDR=":8080"
export BASE_URL="http://localhost:8080"
```

Note: from the host you connect via `localhost:9092`, *not* `kafka:29092`
— that's the docker-network listener. See the two-listener explanation in
[WALKTHROUGH.md](WALKTHROUGH.md#system-at-a-glance).

### Step 3 — run a binary

```bash
go run ./cmd/api
# in another terminal:
go run ./cmd/kgs
# in a third:
go run ./cmd/click-consumer
```

Or build all three:

```bash
make build
./bin/api &
./bin/kgs &
./bin/click-consumer &
```

(Add a `bin/` build step to the Makefile if you want — currently `make
build` just runs `go build ./...` for compilation checks.)

### Step 4 — apply migrations manually if needed

If you wiped Postgres' volume (or are pointing at a fresh local DB), apply
the migration yourself:

```bash
psql "postgres://shortener:shortener@localhost:5432/shortener?sslmode=disable" \
  -f migrations/001_init.sql
```

---

## Environment variables

All services read the same `Config` ([internal/config/config.go](internal/config/config.go)).
Defaults work for `make up`; override per-service in
[docker-compose.yml](docker-compose.yml) or via `export`.

| Variable               | Default                                   | Used by              | What it controls                                        |
|------------------------|-------------------------------------------|----------------------|---------------------------------------------------------|
| `HTTP_ADDR`            | `:8080`                                   | api                  | HTTP listen address                                     |
| `BASE_URL`             | `http://localhost:8080`                   | api                  | Prefix in `short_url` response field                    |
| `POSTGRES_DSN`         | `postgres://...@postgres:5432/shortener`  | api, kgs, consumer   | Postgres connection string                              |
| `REDIS_ADDR`           | `redis:6379`                              | api                  | Redis host:port                                         |
| `KAFKA_BROKER`         | `kafka:9092`                              | api, consumer        | Kafka bootstrap broker                                  |
| `KAFKA_CLICK_TOPIC`    | `url.clicks`                              | api, consumer        | Topic name for click events                             |
| `POOL_BATCH_SIZE`      | `1000`                                    | api                  | How many codes the api claims at once                   |
| `POOL_LOW_WATERMARK`   | `50000`                                   | kgs                  | Refill triggered when depth < this                      |
| `POOL_HIGH_WATERMARK`  | `100000`                                  | kgs                  | Refill stops at this                                    |
| `POOL_CHECK_INTERVAL`  | `5s`                                      | kgs                  | How often kgs polls pool depth                          |
| `CACHE_TTL`            | `24h`                                     | api                  | Default Redis TTL for short_code → long_url             |
| `CLICK_FLUSH_INTERVAL` | `2s`                                      | click-consumer       | Max time between flushes                                |
| `CLICK_FLUSH_SIZE`     | `500`                                     | click-consumer       | Flush when this many events buffered                    |

The compose file overrides `POOL_LOW_WATERMARK=10000` and
`POOL_HIGH_WATERMARK=20000` for development — smaller pool fills faster on
first boot.

---

## Ports cheatsheet

| Service    | Host port → container | Used by                                |
|------------|----------------------|-----------------------------------------|
| api        | 8080 → 8080          | Your browser / curl                     |
| postgres   | 5432 → 5432          | psql from host, debugging               |
| redis      | 6379 → 6379          | redis-cli from host                     |
| kafka      | 9092 → 9092          | Kafka clients on the host (PLAINTEXT)   |
| kafka      | (internal only)      | `kafka:29092` — used by api/consumer    |

If a port collides, change the **left** side in
[docker-compose.yml](docker-compose.yml). The right side (container port) is
fixed by the application.

---

## Troubleshooting

### `Cannot connect to the Docker daemon`

Docker Desktop isn't running. On macOS:

```bash
open -a Docker
until docker info >/dev/null 2>&1; do sleep 2; done
```

### `port is already allocated` on `make up`

Something on the host already has the port. Find it:

```bash
lsof -iTCP:8080 -sTCP:LISTEN     # or 5432, 6379, 9092
```

Either stop that process or remap the port in
[docker-compose.yml](docker-compose.yml).

### `pool.Next: KGS pool empty` in api logs

KGS hasn't seeded yet, or its watermarks are misconfigured. Check:

```bash
docker compose logs kgs --tail=20
docker compose exec postgres psql -U shortener -d shortener \
  -c "SELECT COUNT(*) FROM available_keys;"
```

If pool is 0 and KGS is silent, KGS may have crashed:

```bash
docker compose ps kgs
docker compose restart kgs
```

### Click count stays 0 after redirects

Three places to check:

1. **Did the api publish?** Look at api logs for `publish click %s: %v`
   errors. None = publish succeeded (async writer).
2. **Did the message reach Kafka?**
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 --topic url.clicks \
     --from-beginning --max-messages 5
   ```
3. **Did the consumer flush?** Look for
   `flushed N clicks across M codes` in click-consumer logs:
   ```bash
   docker compose logs click-consumer --tail=20
   ```

If (2) shows messages but (3) doesn't show flushes, the consumer is
stuck. Check consumer group lag:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group click-consumer
```

### Migrations didn't run

The `postgres` image only runs `/docker-entrypoint-initdb.d/*.sql` on
**first boot of an empty data volume**. If `make up` started Postgres on
an existing volume, migrations don't re-run.

Force a fresh init:

```bash
make clean    # wipes pgdata volume
make up
```

Or apply manually:

```bash
docker compose exec -T postgres psql -U shortener -d shortener \
  < migrations/001_init.sql
```

### `redirect_url` is empty on cache hit

Likely a negative-cache hit (we recently 404'd this code). Check:

```bash
docker compose exec redis redis-cli GET u:<your_code>
# Empty string ("") = negative cache. Wait 1 minute or DEL the key:
docker compose exec redis redis-cli DEL u:<your_code>
```

### Kafka container restarts in a loop

Usually a `CLUSTER_ID` mismatch when the volume has stale data from a
prior config. Wipe it:

```bash
docker compose down -v
make up
```

### "The file `internal/.../...go` has BrokenImport diagnostics"

Stale IDE language-server cache. The actual `go build ./...` succeeds.
Reload the VS Code window (`Cmd+Shift+P → Developer: Reload Window`) or
run `go mod tidy && go build ./...` from a terminal to refresh.
