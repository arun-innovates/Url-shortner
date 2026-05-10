# URL Shortener — Code Walkthrough

A line-by-line tour of how the design in [README.md](README.md) actually
becomes running Go code. Read it alongside the source — every claim links
back to a file and line so you can verify what the code does, not just
what the prose says.

---

## Table of contents

1. [System at a glance](#system-at-a-glance)
2. [Data model](#data-model)
3. [Service layout & shared internals](#service-layout--shared-internals)
4. [Flow: shorten a URL](#flow-shorten-a-url)
5. [Flow: redirect a short code](#flow-redirect-a-short-code)
6. [Flow: KGS pool refill](#flow-kgs-pool-refill)
7. [Flow: click pipeline](#flow-click-pipeline)
8. [Cache state machine](#cache-state-machine)
9. [Concurrency & correctness notes](#concurrency--correctness-notes)
10. [Where each design decision lives](#where-each-design-decision-lives)
11. [Extension points](#extension-points)

---

## System at a glance

```
                              ┌──────────────┐
                              │   Browser    │
                              │   / curl     │
                              └──────┬───────┘
                                     │ HTTP
                                     ▼
                              ┌──────────────┐
                              │     api      │     stateless Go binary
                              │  (port 8080) │     POST /api/shorten
                              └─┬──────┬───┬─┘     GET  /:code
                                │      │   │
                  ┌─────────────┘      │   └─────────────┐
                  ▼                    ▼                 ▼
         ┌────────────────┐   ┌────────────────┐   ┌────────────┐
         │     redis      │   │   postgres     │   │   kafka    │
         │ short -> long  │   │  urls          │   │ url.clicks │
         │ + neg cache    │   │  available_keys│   │ (1 part.)  │
         └────────────────┘   └───────┬────────┘   └─────┬──────┘
                                      │                  │
                                      │                  ▼
                                      │          ┌────────────────┐
                                      │          │ click-consumer │
                                      │          │ aggregates &   │
                                      │          │ batch-updates  │
                                      │          │ click_count    │
                                      │          └────────┬───────┘
                                      │                   │
                                      │  ◄────────────────┘
                                      │  (UPDATE click_count)
                                      ▲
                              ┌───────┴────────┐
                              │      kgs       │
                              │ tops up        │
                              │ available_keys │
                              │ between        │
                              │ low/high marks │
                              └────────────────┘
```

| Container        | Port | Built from                                     | Role                                                    |
|------------------|------|------------------------------------------------|---------------------------------------------------------|
| `api`            | 8080 | [cmd/api/main.go](cmd/api/main.go)             | HTTP — shorten + redirect + healthz                     |
| `kgs`            | —    | [cmd/kgs/main.go](cmd/kgs/main.go)             | Background — generates short codes, fills pool         |
| `click-consumer` | —    | [cmd/click-consumer/main.go](cmd/click-consumer/main.go) | Reads Kafka, batch-updates `urls.click_count` |
| `postgres`       | 5432 | `postgres:16-alpine`                           | Source of truth (urls + KGS pool)                       |
| `redis`          | 6379 | `redis:7-alpine`                               | Hot path read cache                                     |
| `kafka`          | 9092 | `apache/kafka:3.7.1` (KRaft, no zookeeper)     | Click event bus                                         |

All three Go binaries are built from one [Dockerfile](Dockerfile) by passing
a `SERVICE` build arg (`api`, `kgs`, or `click-consumer`). Same image, same
codebase, different entrypoint.

---

## Data model

Defined in [migrations/001_init.sql](migrations/001_init.sql), applied by
Postgres on first boot via `/docker-entrypoint-initdb.d`.

```
┌─────────────────────────── urls ────────────────────────────┐
│ short_code   VARCHAR(7)  PK    -- every redirect lookups   │
│ long_url     TEXT       NOT NULL                            │
│ created_at   TIMESTAMPTZ DEFAULT NOW()                      │
│ expires_at   TIMESTAMPTZ NULL  -- NULL = never expires      │
│ user_id      BIGINT      NULL  -- NULL = anonymous          │
│ click_count  BIGINT      DEFAULT 0  -- updated async        │
└─────────────────────────────────────────────────────────────┘
        │
        │  partial indexes (only on non-null rows, keeps idx tiny)
        ├─ idx_urls_expires_at  WHERE expires_at IS NOT NULL
        └─ idx_urls_user_id     WHERE user_id    IS NOT NULL


┌────────────────── available_keys ───────────────────────────┐
│ short_code  VARCHAR(7)  PK   -- pre-generated, unused codes │
└─────────────────────────────────────────────────────────────┘
```

Two tables, two purposes:

- **`urls`** is the source of truth. `short_code` is the PK because every
  redirect query keys on it; PK = clustered B-tree = O(log N) point lookup.
- **`available_keys`** is a pool. KGS inserts. The api `DELETE...RETURNING`s
  a batch out. Empty rows = no schema overhead, no sweeper job needed.

Why no `claimed_by` / `claimed_at` columns on `available_keys`? Because we
**delete** on claim. If an app server crashes mid-batch the unused codes
leak — but the keyspace is `62^7 ≈ 3.5T` so leaking a few thousand is fine,
and we get one less moving part (no sweeper to reclaim stale claims).

---

## Service layout & shared internals

```
cmd/                              entrypoints — one binary each
├── api/main.go                   wires deps, runs HTTP server
├── kgs/main.go                   ticker-driven pool refill
└── click-consumer/main.go        Kafka fetch → aggregate → flush

internal/                         libraries (private to this module)
├── config/config.go              env-driven Config struct
├── db/db.go                      pgxpool with retry-on-startup
├── cache/redis.go                Cache with Get/Set/SetWithExpiry/SetNegative
├── keys/
│   ├── base62.go                 crypto/rand 7-char code generator
│   └── pool.go                   in-memory claim cache + DB refill
├── store/urls.go                 urls table queries (Insert, Lookup, IncrementClicks)
├── kafka/
│   ├── producer.go               async writer (Hash balancer on short_code)
│   └── consumer.go               reader with consumer group
└── api/server.go                 HTTP handlers + router

migrations/001_init.sql           DDL applied by Postgres on first boot
```

Configuration is centralised — every tunable from the design lives in
[`Config`](internal/config/config.go#L9-L29) and is overridable via env in
[docker-compose.yml](docker-compose.yml).

---

## Flow: shorten a URL

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as api (handleShorten)
    participant P as keys.Pool (in-memory)
    participant DB as Postgres (urls + available_keys)
    participant R as Redis

    C->>A: POST /api/shorten {long_url, custom_alias?, ttl_seconds?}
    A->>A: validate URL (http/https, ≤2048 chars)
    alt custom_alias provided
        A->>A: regex check ^[0-9A-Za-z]{1,7}$
    else auto-generate
        A->>P: Next(ctx)
        opt in-memory batch empty
            P->>DB: DELETE...RETURNING up to N codes (FOR UPDATE SKIP LOCKED)
            DB-->>P: batch of short_codes
        end
        P-->>A: one short_code
    end
    A->>DB: INSERT INTO urls(...)
    alt unique violation (custom alias collision)
        DB-->>A: error 23505
        A-->>C: 409 Conflict
    else success
        DB-->>A: ok
        A->>R: SET u:<code> = long_url (TTL ≤ expires_at if set)
        A-->>C: 201 Created {short_url, short_code}
    end
```

### Code walkthrough

[`handleShorten`](internal/api/server.go#L59-L127):

| Lines | What | Why |
|------:|------|-----|
| [60-64](internal/api/server.go#L60-L64) | Decode JSON body | Reject malformed input early — `400` not `500` |
| [65-68](internal/api/server.go#L65-L68) | `validURL(req.LongURL)` | Reject non-http(s) and empty/oversized URLs at boundary; called helper at [L171-185](internal/api/server.go#L171-L185) |
| [73-78](internal/api/server.go#L73-L78) | Custom alias path | `aliasRe` ([L57](internal/api/server.go#L57)) restricts to base62 — same charset as KGS-generated codes so they share keyspace cleanly |
| [79-87](internal/api/server.go#L79-L87) | Auto-generate path | `s.pool.Next(ctx)` pops a code; refills from DB on demand |
| [94-97](internal/api/server.go#L94-L97) | Optional TTL | Convert `ttl_seconds` → absolute `expires_at` |
| [99-107](internal/api/server.go#L99-L107) | Insert into `urls` | Postgres unique-violation `23505` → `ErrAliasTaken` → HTTP 409 (see [store/urls.go:43-50](internal/store/urls.go#L43-L50)) |
| [113-121](internal/api/server.go#L113-L121) | Warm cache | If TTL set, use [`SetWithExpiry`](internal/cache/redis.go#L47-L56) so Redis TTL ≤ DB expiry — otherwise a 60s short link could keep serving from a 24h cache entry |

### The pool claim — why it's safe under concurrency

[`keys.Pool.refillLocked`](internal/keys/pool.go#L46-L82) is the single most
interesting query in the codebase:

```sql
WITH claimed AS (
    SELECT short_code FROM available_keys
    ORDER BY short_code
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
DELETE FROM available_keys
WHERE short_code IN (SELECT short_code FROM claimed)
RETURNING short_code
```

Two app servers refilling concurrently:

```
           t=0                 t=1                t=2
api-A      SELECT...LOCK 1k    DELETE 1k          (returns codes A..A+999)
api-B          SELECT...SKIP_LOCKED 1k      DELETE 1k   (returns A+1000..A+1999)
```

`FOR UPDATE` would have made api-B *wait* for api-A's transaction to commit.
`SKIP LOCKED` instead says "those rows are someone else's, give me the
next available ones." Result: linear scaling under concurrent refills, no
contention spike at the DB.

`DELETE...RETURNING` does the claim and the read in a single statement, so
rows can never be claimed-but-not-removed (no need for a sweeper).

---

## Flow: redirect a short code

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as api (handleRedirect)
    participant R as Redis
    participant DB as Postgres
    participant K as Kafka (url.clicks)

    C->>A: GET /:code
    A->>R: GET u:<code>
    alt cache hit (long_url present)
        R-->>A: long_url
    else negative cache hit (empty string)
        R-->>A: ""
        A-->>C: 404
    else cache miss
        R-->>A: nil
        A->>DB: SELECT long_url, expires_at WHERE short_code = $1
        alt not found OR expired
            DB-->>A: ErrNotFound / ErrExpired
            A->>R: SET u:<code> = "" (TTL 1m, negative cache)
            A-->>C: 404
        else found
            DB-->>A: long_url, expires_at
            A->>R: SET u:<code> = long_url (TTL ≤ expires_at)
        end
    end
    A-->>C: 302 Location: <long_url>
    par async (does not block redirect)
        A->>K: produce ClickEvent (key = short_code)
    end
```

### Code walkthrough

[`handleRedirect`](internal/api/server.go#L129-L188):

| Lines | What | Why |
|------:|------|-----|
| [130-131](internal/api/server.go#L130-L131) | `r.PathValue("code")` | Go 1.22+ pattern routing — no third-party router needed |
| [133-138](internal/api/server.go#L133-L138) | Negative cache check | `Get` returned `("", nil)` → we recently 404'd this code; skip DB |
| [139-156](internal/api/server.go#L139-L156) | Cache miss → DB → cache fill | If found, populate cache (bounded TTL); if not, write a 1-minute negative entry |
| [157-168](internal/api/server.go#L157-L168) | Redis error path | Don't 500 on Redis failure — fall through to DB. Cache is a perf optimisation, not a dependency |
| [171-184](internal/api/server.go#L171-L184) | Async click event | Goroutine + detached `context.Background()` so a slow Kafka write never blocks the user-facing redirect |
| [187](internal/api/server.go#L187) | `http.Redirect(..., StatusFound)` | **302**, not 301. Browsers cache 301s aggressively, which would hide subsequent clicks from analytics |

### Why detach the click goroutine

The handler's `r.Context()` is cancelled when the response is fully sent.
If we passed it to `producer.PublishClick`, every redirect would race
against context cancellation and most clicks would be dropped. The fix is
[L174](internal/api/server.go#L174):

```go
bg, cancel := context.WithTimeout(context.Background(), 5*time.Second)
```

`Background()` is detached from the request, so the goroutine can finish
its publish even after the user's redirect has been sent. The 5-second
timeout still prevents leaks if Kafka is unreachable.

---

## Flow: KGS pool refill

```mermaid
flowchart TD
    A[ticker fires every PoolCheckInterval] --> B[SELECT COUNT* FROM available_keys]
    B --> C{depth < low_watermark?}
    C -- no --> Z[return, wait next tick]
    C -- yes --> D[generate target = high - depth codes in chunks of 500]
    D --> E[crypto/rand → 7-char base62, dedupe in memory]
    E --> F[INSERT ... ON CONFLICT short_code DO NOTHING]
    F --> G{inserted == target?}
    G -- no --> D
    G -- yes --> H[log success, wait next tick]
```

### Code walkthrough

[`cmd/kgs/main.go`](cmd/kgs/main.go):

| Lines | What |
|------:|------|
| [36-50](cmd/kgs/main.go#L36-L50) | Ticker-driven main loop. Immediate refill on startup so a fresh DB doesn't wait one interval |
| [53-81](cmd/kgs/main.go#L53-L81) | Watermark check + chunked generation. Two thresholds (low/high) avoid thrash: we only refill when below low, and refill all the way back to high |
| [83-107](cmd/kgs/main.go#L83-L107) | `generateAndInsert` — random codes via [`keys.Random`](internal/keys/base62.go#L17-L29), in-memory dedupe, single bulk INSERT with `unnest()` |

### Two design choices visible here

**Random, not counter.** `crypto/rand`-based codes are unguessable. A
counter would be guessable, leaking volume info and letting attackers
enumerate other users' links.

**`ON CONFLICT DO NOTHING`** on insert. At 7 chars × 62 alphabet there's
a tiny but non-zero chance of collision against codes already issued in
`urls`. Without `ON CONFLICT`, one rare collision would abort an entire
500-row batch. With it, the conflicting row is silently dropped and the
batch keeps going — the `target - inserted` loop in [L68-78](cmd/kgs/main.go#L68-L78)
just generates a few extras to make up the shortfall.

> Sharp edge: the unique-constraint check is against `available_keys` only.
> A KGS code could collide with a code already in `urls` (from a custom
> alias). To handle that, the api's INSERT into `urls` is what actually
> catches the collision (see [store/urls.go:43-50](internal/store/urls.go#L43-L50))
> — and the wasted code is acceptable.

---

## Flow: click pipeline

```
api (POST /:code, async goroutine)
  └─> kafka.producer.PublishClick
       └─> kafka-go async writer (Hash balancer keyed on short_code)
            └─> partition N of url.clicks topic
                  │
                  ▼
       click-consumer (consumer group "click-consumer")
         └─> FetchMessage (with flush-interval timeout)
              ├─> decode JSON event
              ├─> counts[short_code]++          (in-memory aggregate)
              └─> pending = append(pending, msg) (raw msgs for commit)
                   │
                   │  flush trigger:
                   │    len(pending) >= ClickFlushSize (500)
                   │    OR timer hits ClickFlushInterval (2s)
                   ▼
                  flush()
                    1. UPDATE urls SET click_count += delta (one stmt, parallel arrays)
                    2. CommitMessages — only after UPDATE succeeds
                    3. reset counts + pending
```

### Code walkthrough

**Producer side** — [internal/kafka/producer.go](internal/kafka/producer.go):

```go
Balancer:    &kafkago.Hash{}     // partition by message key
Async:       true                 // WriteMessages returns immediately
RequiredAcks: kafkago.RequireOne  // leader ack is enough for clicks
```

`Hash` keyed on `short_code` ([producer.go:46](internal/kafka/producer.go#L46))
means **all clicks for one URL land on the same partition**. That guarantees
in-order processing per code, which matters if you ever add per-click
analytics (e.g. timestamp-ordered).

**Consumer side** — [cmd/click-consumer/main.go](cmd/click-consumer/main.go):

| Lines | Role |
|------:|------|
| [46-47](cmd/click-consumer/main.go#L46-L47) | Two parallel structures: `counts` (aggregated deltas), `pending` (raw Kafka messages, kept so we can commit offsets atomically) |
| [52-68](cmd/click-consumer/main.go#L52-L68) | `flush()` — the critical section. Order: **UPDATE first, commit second**. If UPDATE fails, return without committing → Kafka redelivers on restart |
| [73-94](cmd/click-consumer/main.go#L73-L94) | Fetch with deadline = flush interval. On timeout, flush whatever's pending. This bounds latency: a click is durable in Postgres within `~ClickFlushInterval` (default 2s) of arriving in Kafka |
| [105-107](cmd/click-consumer/main.go#L105-L107) | Size-triggered flush — short-circuits the timer when traffic is heavy enough to fill a batch quickly |
| [98-100](cmd/click-consumer/main.go#L98-L100) | Bad event handling: log and *commit* the offset. Never replay malformed messages — they'd loop forever |

### The bulk UPDATE — [store/urls.go:78-95](internal/store/urls.go#L78-L95)

```sql
UPDATE urls
SET click_count = click_count + data.delta
FROM (SELECT unnest($1::text[]) AS short_code,
             unnest($2::bigint[]) AS delta) AS data
WHERE urls.short_code = data.short_code
```

`unnest` turns parallel arrays into a virtual table. One UPDATE handles N
codes, rather than N separate UPDATEs. At 500 events per flush across,
say, 20 distinct codes, the DB sees exactly **one** statement that
modifies 20 rows.

### At-least-once, not exactly-once

Because we UPDATE before committing offsets, a crash *between* UPDATE and
`CommitMessages` causes those messages to replay on restart, and we'd
double-count. For click analytics that's fine — it's a small inflation.
If you needed exactness, you'd add a `processed_offsets(partition, offset)`
table and skip already-seen offsets, or use Kafka transactions.

---

## Cache state machine

```
                          ┌─────────────────────────────────────┐
                          │            cache.Get(code)          │
                          └────────────────┬────────────────────┘
                                           │
            ┌──────────────────┬───────────┴────────────┬──────────────────┐
            ▼                  ▼                        ▼                  ▼
      ("longURL", nil)    ("", nil)              ("", ErrMiss)      ("", err≠nil)
      cache HIT           negative HIT           MISS                Redis FAILURE
      → 302 redirect      → 404                  → DB lookup         → log, fall through to DB
      → publish click     (no DB hit)            → if found, fill    → never 500 on Redis errors
                                                   cache + 302
                                                 → if not found,
                                                   write neg cache
                                                   + 404
```

Implemented across:

- Read path — [api/server.go:133-169](internal/api/server.go#L133-L169)
- Positive set with bounded TTL — [cache/redis.go:47-56](internal/cache/redis.go#L47-L56)
- Negative set (1-minute TTL, empty value) — [cache/redis.go:59-61](internal/cache/redis.go#L59-L61)

### Why an empty string for negative cache?

Redis only stores values; there's no native "this key means not-found"
flag. We use empty string as the sentinel (a valid `long_url` is always
non-empty), then check `longURL == ""` before deciding it's a real hit.
Keeps the data model trivially small (1 byte payload) without needing
sets or hashes.

### Why a 1-minute negative TTL specifically?

Long enough to absorb a 404 storm (someone scraping random codes), short
enough that a *legitimate* URL created shortly after isn't masked by the
negative entry. If you find this is too short under attack, raise it; if
it's too long for your create-then-share latency, lower it.

---

## Concurrency & correctness notes

### `keys.Pool` thread safety

[`Pool`](internal/keys/pool.go#L17-L23) is shared across HTTP handlers
(many goroutines). The `sync.Mutex` at [L21](internal/keys/pool.go#L21)
serialises both `Next` calls and the DB refill. That's a bit pessimistic
— two goroutines could in principle both refill in parallel — but at the
target QPS (~30 writes/sec) one DB roundtrip per 1000 requests is
negligible.

A more sophisticated variant would refill in the background when the
batch crosses some threshold, so callers never block on refill. Worth
implementing if writes ever become bursty enough to empty the batch
mid-flight.

### Postgres unique-violation as control flow

[store/urls.go:43-48](internal/store/urls.go#L43-L48) catches PG error
code `23505` and converts it to `ErrAliasTaken`. This is intentional:
checking "does this alias already exist?" before INSERT is a TOCTOU race
(another request could insert between the check and your insert). The
unique constraint is the *only* race-free arbiter, so we let it fire and
catch the resulting error.

### Kafka producer `Async: true`

Errors don't return from `WriteMessages`. They flow to the `Completion`
callback at [producer.go:35-39](internal/kafka/producer.go#L35-L39).
Currently we just log them — for production you'd want metrics
(`kafka_producer_errors_total`) and possibly a circuit breaker that
falls back to direct Postgres updates if the bus is wedged.

### Graceful shutdown

[cmd/api/main.go:53-62](cmd/api/main.go#L53-L62) demonstrates the
pattern: `signal.NotifyContext` → `httpSrv.Shutdown(timeoutCtx)` →
in-flight requests finish → process exits. KGS and click-consumer
follow the same shape via `ctx.Done()` selects.

---

## Where each design decision lives

| README design decision                                     | Code location |
|------------------------------------------------------------|---------------|
| 7-char base62 codes (62^7 ≈ 3.5T keyspace)                 | [keys/base62.go:8-11](internal/keys/base62.go#L8-L11) |
| Random codes via crypto/rand (unguessable)                 | [keys/base62.go:17-29](internal/keys/base62.go#L17-L29) |
| KGS pool, batch claim, delete-on-claim                     | [keys/pool.go:46-82](internal/keys/pool.go#L46-L82) |
| `FOR UPDATE SKIP LOCKED` for safe concurrent claims        | [keys/pool.go:54](internal/keys/pool.go#L54) |
| Two-watermark refill (avoids thrash)                       | [cmd/kgs/main.go:53-81](cmd/kgs/main.go#L53-L81) |
| Custom alias = direct write, collision = 409               | [api/server.go:73-87](internal/api/server.go#L73-L87) + [store/urls.go:43-48](internal/store/urls.go#L43-L48) |
| Redis absorbs 100:1 read skew                              | [cache/redis.go](internal/cache/redis.go) + warm-on-create at [api/server.go:113-121](internal/api/server.go#L113-L121) |
| Cache bounded by `expires_at` (so TTL'd URLs really expire)| [cache/redis.go:44-56](internal/cache/redis.go#L44-L56) |
| Negative cache for 404 storms                              | [cache/redis.go:58-61](internal/cache/redis.go#L58-L61) + [api/server.go:142-145](internal/api/server.go#L142-L145) |
| Redis failure ≠ 500 (falls through to DB)                  | [api/server.go:157-168](internal/api/server.go#L157-L168) |
| 302 not 301 (preserve analytics)                           | [api/server.go:187](internal/api/server.go#L187) |
| Click pipeline: Kafka → consumer → bulk UPDATE             | [api/server.go:171-184](internal/api/server.go#L171-L184) → [click-consumer/main.go:46-107](cmd/click-consumer/main.go#L46-L107) |
| Pre-aggregation collapses N clicks → 1 UPDATE              | [click-consumer/main.go:52-68](cmd/click-consumer/main.go#L52-L68) + [store/urls.go:78-95](internal/store/urls.go#L78-L95) |
| Per-key partition ordering (Hash balancer)                 | [kafka/producer.go:46](internal/kafka/producer.go#L46) |
| At-least-once delivery (commit *after* UPDATE)             | [click-consumer/main.go:56-65](cmd/click-consumer/main.go#L56-L65) |
| Eventual consistency: cache TTL means few-ms write→read OK | implicit across cache + DB layers |
| Detached click publish (don't block redirect)              | [api/server.go:171-184](internal/api/server.go#L171-L184) |

---

## Extension points

The README's "Bottlenecks & scaling next steps" maps onto natural seams in
this code. Where you'd plug in for each:

### 1. Redis Cluster (sharded cache)

`cache.Cache` ([cache/redis.go:13-16](internal/cache/redis.go#L13-L16))
holds a single `*redis.Client`. Swap to `redis.NewClusterClient` and the
key namespace (`u:<code>`) is already cluster-friendly because hash slots
are derived from the key. No call-site changes — every caller goes
through the same `Cache` methods.

### 2. Postgres sharding by `hash(short_code)`

`store.URLs` ([store/urls.go:27-33](internal/store/urls.go#L27-L33)) takes
a single `*pgxpool.Pool`. Replace with a router struct holding `[N]*pgxpool.Pool`
and a `pickShard(short_code)` method. KGS becomes shard-aware: generate
codes whose `hash(code) % N == shardID` for the shard you're filling.
The api keeps using `keys.Pool.Next` unchanged.

### 3. Hot-key in-process cache

Add an `lru.Cache[string, string]` (or `sync.Map` with a size cap) inside
`api.Server`. In `handleRedirect`, check it before Redis. Promote to it on
Redis hit. Tunable promotion policy (per-key QPS, sliding window) lives
entirely inside the `Server` struct — no other component needs to know.

### 4. Kafka partitions for parallelism

Currently `url.clicks` is 1 partition (1 consumer). To scale clicks, raise
partitions:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --alter --topic url.clicks --partitions 8
```

Then run multiple `click-consumer` replicas in the same consumer group —
Kafka's group coordinator assigns one partition per replica. The
`Hash{short_code}` balancer ensures per-code ordering is preserved across
the partition increase.

### 5. Per-click analytics (not just counts)

Right now click events are aggregated and discarded. To keep raw events,
add a second consumer in a *different* consumer group on the same
`url.clicks` topic, writing each event to a `clicks` table or BigQuery.
Two consumer groups = two independent reads; neither blocks the other.

---

## Running the system

```bash
make up          # docker compose up --build -d
make smoke       # shorten + redirect end-to-end check
make logs        # tail all services
make down        # stop containers (volumes preserved)
make clean       # stop + wipe volumes (fresh DB on next up)
```

For deeper debugging:

```bash
# KGS pool depth
docker compose exec postgres \
  psql -U shortener -d shortener -c "SELECT COUNT(*) FROM available_keys;"

# all URLs + click counts
docker compose exec postgres \
  psql -U shortener -d shortener -c "SELECT short_code, click_count, expires_at FROM urls;"

# raw Kafka click events
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic url.clicks \
  --from-beginning --max-messages 10

# consumer group lag
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group click-consumer
```
