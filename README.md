
# 1. URL Shortener

## Functional requirements

- Shorten a long URL → return a short code (e.g. short.ly/abc123)
- Redirect short URL → original long URL
- (Optional, ask interviewer) Custom alias (short.ly/my-link)
- (Optional, ask interviewer) Expiry / TTL on short URLs
- (Optional, ask interviewer) Click analytics




## Non-functional requirements

- Availability:  Availability: 99.9% — every shared link depends on this; brief outages acceptable, prolonged not.

Notation	% up	Downtime per year
99% ("two nines")	99.0	~3.65 days
99.9% ("three nines")	99.9	~8.7 hours
99.99% ("four nines")	99.99	~52 minutes
99.999% ("five nines")	99.999	~5 minutes

- Latency: Latency: redirect <100ms p99; create can be slower (~500ms OK).

- Consistency: Consistency: eventual is fine — a 1-2s delay between creation and global redirect is acceptable.

- Durability: very high — must not silently lose URLs (replicate DB).

## Capacity estimation

- DAU: 100Million
- QPS (read / write): 100:1
- Storage / 5 yrs: 999 GB
- Bandwidth: Read:  3,000/sec × ~500 bytes = ~1.5 MB/s outbound (tiny — easy)
Write: 30/sec × ~500 bytes = ~15 KB/s (negligible)


## API design

```
POST /...
GET /...
```

POST /api/shorten
  Body:    { "long_url": string, "custom_alias"?: string, "ttl_seconds"?: int }
  Returns: 201 { "short_url": "https://short.ly/abc123" }

GET /:short_code
  Returns: 302 redirect → Location: <long_url>
  404 if code not found or expired


## Data model

(tables / collections / partitions)

Table: urls
─────────────────────────────────────
short_code     VARCHAR(7)   PRIMARY KEY     -- "abc123" — lookup happens on this
long_url       TEXT         NOT NULL        -- the actual destination
created_at     TIMESTAMP    NOT NULL
expires_at     TIMESTAMP    NULL            -- nullable: NULL = never expires
user_id        BIGINT       NULL            -- nullable: anonymous users allowed
click_count    BIGINT       DEFAULT 0       -- updated async on redirect


## High-level architecture

                          ┌─────────────┐
                          │   Client    │
                          │ (browser)   │
                          └──────┬──────┘
                                 │
                                 ▼
                          ┌─────────────┐
                          │  DNS / CDN  │   ← short.ly resolves here
                          └──────┬──────┘
                                 │
                                 ▼
                          ┌─────────────┐
                          │    Load     │   ← distributes traffic
                          │  Balancer   │     across app servers
                          └──────┬──────┘
                                 │
                  ┌──────────────┼──────────────┐
                  ▼              ▼              ▼
            ┌─────────┐    ┌─────────┐    ┌─────────┐
            │  App    │    │  App    │    │  App    │   ← stateless
            │ server  │    │ server  │    │ server  │     (horizontal scale)
            └────┬────┘    └────┬────┘    └────┬────┘
                 │              │              │
                 └──────────────┼──────────────┘
                                │
                  ┌─────────────┼─────────────┐
                  ▼             ▼             ▼
           ┌──────────┐   ┌──────────┐   ┌──────────┐
           │  Redis   │   │   KGS    │   │ Kafka    │
           │  cache   │   │ (key gen │   │ (click   │
           │          │   │ service) │   │  events) │
           └────┬─────┘   └────┬─────┘   └────┬─────┘
                │              │              │
                ▼              ▼              ▼
           ┌────────────────────────────────────────┐
           │           Postgres                     │
           │  - urls table (primary)                │
           │  - available_keys table (KGS pool)     │
           │  - read replicas for redirect lookup   │
           └────────────────────────────────────────┘
                                │
                                ▼
                       ┌────────────────┐
                       │  Analytics DW  │   ← async pipeline
                       │ (BigQuery etc.)│     for click counts
                       └────────────────┘



## Deep dive: short code generation

Goal: generate unique 7-char base62 code per URL.
Capacity: 62^7 = 3.5T codes. Plenty for projected 2B over 5yr.

Options considered:
1. Hash URL (MD5 truncated): collision-heavy at scale, forces same-URL=same-code.
2. Random + collision check: extra DB round-trip, degrades as pool fills.
3. Counter + base62: collision-free but coordination bottleneck + guessable codes (privacy).
4. Key Generation Service (KGS): pre-generate batches into a pool, app servers
   claim 1000 at a time and serve in-memory. No collisions, no hot-path
   coordination, codes are unguessable.

Choice: KGS. This is what bit.ly does in production.

Edge cases:
- App server crash → claimed batch leaks. Acceptable at our keyspace size.
- Pool refill: background job monitors pool depth, generates more before exhausted.
- Custom aliases: handled separately — write directly with user-supplied code,
  reject if collides with existing or pool entry.


(ASCII or describe boxes & arrows)

            ┌────────────────┐
            │  KGS service   │
            │  (background)  │
            │                │
            │  - generates    │
            │    7-char codes │
            │    in batches   │
            │  - inserts into │
            │    "available"  │
            │    pool table   │
            └────────────────┘
                    │
                    ▼
            ┌──────────────────┐
            │  available_keys  │  ← pre-generated, unused codes
            │  (DB table)      │
            └──────────────────┘
                    │
       ┌────────────┼────────────┐
       ▼            ▼            ▼
   App server   App server   App server
   - claims     - claims     - claims
     batch of     batch of     batch of
     1000 keys    1000 keys    1000 keys
   - serves       (in memory)
     from cache

## Trade-offs

- Postgres + Redis vs DynamoDB:
  Chose Postgres for durability + analytics ergonomics, Redis to absorb 100:1
  read skew. Would migrate to NoSQL only when single-primary writes saturate.

- 302 redirect vs 301:
  Chose 302 to preserve click analytics. Accept extra QPS, absorbed by Redis cache.

- Eventual consistency vs strong:
  Eventual is fine — newly-created URLs aren't shared instantly, so the
  replication-lag window is invisible. Strong consistency would cost latency
  and availability for no user-visible benefit.

- Indexed (short_code, user_id, expires_at) only — not long_url:
  We never query by long_url, and indexing TEXT is expensive. Accept slow
  "find URL by destination" (rare admin query) for fast hot-path reads.



## Bottlenecks & scaling next steps

At 100× traffic (300K read QPS, 3K write QPS):

1. Redis (single instance):
   → Redis Cluster, sharded by short_code, with replication per shard.
   → Multi-region clusters as we expand geographically.

2. Postgres write primary:
   → Shard urls table by hash(short_code), 16 shards.
   → KGS already shard-aware — routes new codes to correct shard at generation.

3. KGS pool depletion under spikes:
   → Monitor pool depth; auto-scale generators.
   → Pre-generate weeks of codes, not minutes.

4. Click analytics pipeline backpressure:
   → Increase Kafka partitions, scale consumers, pre-aggregate before DW write.

5. Hot keys (viral URLs):
   → Local in-process cache (top-N keys) on each app server.
   → Promotion based on per-key QPS at app layer.

Order of operations: cache scaling → DB sharding → click pipeline → hot key handling.
We'd hit (1) and (4) first as traffic grows, the others come later.


---


# Running it locally

```bash
make up        # docker compose up --build -d
make logs      # tail all services
make smoke     # shorten + redirect end-to-end
make down      # stop
make clean     # stop + wipe volumes
```

Services started by `docker compose up`:

| Service          | Port  | Role                                                  |
|------------------|-------|-------------------------------------------------------|
| `api`            | 8080  | HTTP — POST /api/shorten, GET /:code, GET /healthz    |
| `kgs`            | —     | Background — fills `available_keys` between watermarks |
| `click-consumer` | —     | Reads `url.clicks` Kafka topic, batch-updates counts   |
| `postgres`       | 5432  | `urls` table + `available_keys` pool                   |
| `redis`          | 6379  | short_code → long_url cache                            |
| `kafka`          | 9092  | `url.clicks` topic (KRaft mode, single broker)         |

Layout:

```
cmd/                    one binary per service (built from the same image)
  api/                  HTTP server
  kgs/                  key generation service
  click-consumer/       Kafka -> Postgres click aggregator
internal/
  config/               env-driven configuration
  db/                   pgxpool with retry-on-startup
  cache/                Redis wrapper (positive + negative + bounded-TTL set)
  keys/                 base62 random + claim pool
  store/                urls table queries
  kafka/                producer + consumer
  api/                  HTTP handlers + router
migrations/             SQL applied on first Postgres start
```

API examples:

```bash
# Shorten (auto code)
curl -X POST http://localhost:8080/api/shorten \
    -H 'Content-Type: application/json' \
    -d '{"long_url":"https://example.com/some/long/path"}'

# Custom alias + TTL
curl -X POST http://localhost:8080/api/shorten \
    -H 'Content-Type: application/json' \
    -d '{"long_url":"https://example.com","custom_alias":"hello","ttl_seconds":3600}'

# Redirect
curl -i http://localhost:8080/hello
```

Inspect state:

```bash
# Available codes in the KGS pool
docker compose exec postgres \
    psql -U shortener -d shortener -c "SELECT COUNT(*) FROM available_keys;"

# URLs + click counts
docker compose exec postgres \
    psql -U shortener -d shortener -c "SELECT short_code, click_count FROM urls;"

# Click events on Kafka
docker compose exec kafka \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic url.clicks --from-beginning --max-messages 10
```
