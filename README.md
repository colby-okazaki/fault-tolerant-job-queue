# Fault-Tolerant Job Queue

A distributed background job processing system built on **Redis Streams** and **PostgreSQL**. An HTTP API accepts jobs, and a pool of worker processes runs them with automatic retries, exponential backoff, a dead-letter queue, crash recovery, and idempotent processing.

**Stack:** TypeScript · Node.js · Express · Redis 7 (Streams, consumer groups, Lua) · PostgreSQL 17 · Prometheus · Grafana · Docker Compose · Vitest · GitHub Actions

```
                    POST /jobs
  client ──────────────► API ──── 1. INSERT job row ────────────► PostgreSQL
                          │                                       (job state + event history)
                          └────── 2. XADD / ZADD ──┐                   ▲
                                                   ▼                   │ state transitions
                 ┌──────────── Redis ───────────────────────┐          │
                 │  jq:stream   ready jobs (consumer group) │◄──┐      │
                 │  jq:delayed  retries + scheduled (ZSET)  │───┘ promote (Lua, Redis clock)
                 │  jq:dlq      dead-lettered jobs          │          │
                 │  jq:done:*   idempotency markers (TTL)   │          │
                 │  jq:lock:*   execution leases (TTL)      │          │
                 └──────────────────────────────────────────┘          │
                        │ XREADGROUP / XAUTOCLAIM                      │
                        ▼                                              │
              worker 1 · worker 2 · worker N  ─────────────────────────┘

  Prometheus scrapes /metrics from the API and from every worker → Grafana dashboard
```

## Quick start

```bash
docker compose up --build --scale worker=3
```

That brings up Redis, Postgres, the API on `:3000`, three workers, a deliberately flaky webhook receiver on `:4000` that fails 30% of requests, **Prometheus** on `:9090` and a **Grafana** dashboard on [`localhost:3001`](http://localhost:3001) (no login needed).

```bash
# A synthetic job that fails its first two attempts, then succeeds
curl -s -XPOST localhost:3000/jobs -H 'content-type: application/json' \
  -d '{"type":"sleep","payload":{"ms":50,"failTimes":2}}'

# A real job: deliver a webhook notification, 10 seconds from now
curl -s -XPOST localhost:3000/jobs -H 'content-type: application/json' \
  -d '{"type":"webhook.deliver","delayMs":10000,
       "payload":{"url":"http://sink:4000/hook","event":"order.shipped","data":{"orderId":42}}}'

curl -s localhost:3000/jobs/<id>     # status + full event history
curl -s localhost:3000/stats         # queue depth, in-flight, delayed, DLQ, counters
curl -s localhost:3000/dlq           # inspect dead-lettered jobs
curl -s -XPOST localhost:3000/dlq/<id>/replay
```

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/jobs` | Enqueue `{ type, payload, maxAttempts?, delayMs? }`. Optional `Idempotency-Key` and `X-Client-Id` headers. Returns `202` with the job ID, or `429` with `Retry-After` when the client is over its rate limit. |
| `GET` | `/jobs/:id` | Job row plus every state transition (which worker, which attempt, what error). |
| `GET` | `/jobs?status=&type=&limit=` | Query job history. |
| `GET` | `/stats` | Ready / in-flight / delayed / dead-lettered counts and processing counters. |
| `GET` | `/dlq` | List dead-lettered jobs with their last error. |
| `POST` | `/dlq/:id/replay` | Move a job out of the DLQ and back onto the queue with a fresh attempt budget. |
| `GET` | `/metrics` | Prometheus metrics (workers serve their own on `METRICS_PORT`). |
| `GET` | `/health` | Checks Redis and Postgres. |
| `GET` | `/health` | Checks Redis and Postgres. |

Job types live in [`src/jobs/handlers.ts`](src/jobs/handlers.ts). Each one is a zod schema plus a `run` function. The API validates payloads against the schema before accepting a job, so bad input returns a `400` instead of burning through retries.

- **`sleep`**: synthetic job for exercising the plumbing (`ms`, `failRate`, `failTimes`).
- **`webhook.deliver`**: POSTs a notification to a URL. 5xx, 408, 429 and network errors are retried. Other 4xx responses are permanent and go straight to the DLQ. Combined with `delayMs`, this works as a scheduled notification service.

## How it works

### Job lifecycle

```
scheduled ─┐
           ▼
pending ──► processing ──► succeeded
              │    ▲
              ▼    │ backoff elapsed
           retrying ┘
              │ attempts exhausted, or non-retryable error
              ▼
            failed (in DLQ) ── replay ──► pending
```

Every transition is written to `job_events` in the same SQL statement that updates `jobs`, so `GET /jobs/:id` shows the full history.

### Why Redis Streams

A plain list (`LPUSH`/`BRPOP`) removes a message the moment a worker takes it. If that worker dies mid-job, the job is gone. Streams with a consumer group keep every delivered message in a **pending entries list** until the worker explicitly `XACK`s it. That gives at-least-once delivery, and makes crash recovery possible: `XAUTOCLAIM` lets a healthy worker take over messages that have sat unacknowledged for too long.

Acked messages are also `XDEL`ed, so `XLEN` of the stream is the real backlog.

### Retries with exponential backoff

A retryable failure doesn't requeue immediately. The next attempt goes into a sorted set (`jq:delayed`) scored by the time it should run. Each worker promotes due entries back onto the stream every 250 ms.

- **Delay:** `base × 2^(attempt−1)`, capped (1s, 2s, 4s, 8s ... up to 60s by default).
- **Jitter:** "equal jitter": half the delay is fixed and half is random. When a downstream service has an outage, every job that failed in the same second would otherwise retry in the same second and hit it again together.
- **Atomic hand-off:** scheduling the retry and acking the failed delivery happen in one Lua script. A crash can't leave the job both pending and scheduled, or lose it in between.
- **Atomic promotion:** the promote step is also a Lua script, so two workers promoting at the same moment can't both enqueue the same job.
- **Single clock:** both scheduling and promotion read time from Redis `TIME` inside the script, never from the worker's `Date.now()`. With multiple hosts, clocks drift, and if the process that schedules a retry and the one that promotes it disagree by minutes, the retry fires minutes late. This happened during development: the Docker VM clock drifted 15 minutes from the host and retries stalled for exactly 15 minutes. A test now skews the process clock by an hour and checks that retries still fire on time.
- **Permanent vs. transient errors:** handlers throw `NonRetryableError` for failures that will never succeed (invalid payload, HTTP 422). Those skip retries entirely.

### Dead-letter queue

After `maxAttempts` (default 5), or on a non-retryable error, the job moves to the `jq:dlq` stream with its last error and is marked `failed` in Postgres. `GET /dlq` lists them. `POST /dlq/:id/replay` removes the entry and re-enqueues it with `attempt = 1`, so after fixing whatever broke you can push the jobs through again.

A **poison pill** is a message that crashes the worker every time, so it never gets acked and never reaches the retry logic. It would bounce between workers forever. Reclaim checks the delivery count from `XPENDING`, and anything delivered more than `MAX_DELIVERIES` times goes to the DLQ.

### Idempotency: why it's needed

At-least-once delivery means **some jobs will be delivered more than once**. That's a consequence of the design, not a bug. The common causes:

1. A worker finishes a job, then crashes before `XACK`. The message is still pending, gets reclaimed, and is delivered again.
2. A worker is slow (GC pause, network stall) and exceeds the claim timeout. Another worker reclaims the message while the first one is **still running it**.
3. A client times out on `POST /jobs` and retries, creating a second copy of the same job.
4. An operator replays a job from the DLQ that actually succeeded on a side channel.

The defenses, in layers:

| Layer | Mechanism | Covers |
|---|---|---|
| Producer | `Idempotency-Key` header, enforced by a unique index in Postgres. A repeated POST returns the original job. | Client retries (3) |
| Completion marker | After success the worker saves `status = 'succeeded'` and the result in Postgres, then sets `jq:done:<id>` in Redis, and only then acks. Every delivery checks the marker first, and acks and skips if it's there. Postgres is the source of truth: it covers an expired marker, and a crash before the marker was set. | Crash between finish and ack (1), replays (4) |
| Execution lease | `SET jq:lock:<id> <owner> NX PX <ttl>` before running. If another live worker holds it, leave the message alone. Released with a compare-and-delete Lua script so a worker can't delete a lease it already lost. | Concurrent execution by a slow worker (2) |
| Check, lock, check | The marker and Postgres are both checked **after** taking the lease. Without that second check, worker B could check, then A finishes and releases, then B takes the lease and runs the job again. | Race between the first two layers |
| Downstream | `webhook.deliver` sends the job ID as an `Idempotency-Key` header, and the sink dedupes on it. | Crash *after* the side effect but *before* success is recorded |

That last row is the honest limit: a worker can't atomically "do the side effect" and "record that it did it" unless both live in the same transactional system. Exactly-once *effects* across a network boundary need the receiver's cooperation. Inside this system the guarantee is at-least-once delivery with effectively-once processing.

### Crash recovery and heartbeats

Every worker runs `XAUTOCLAIM` on startup and every 5 seconds, claiming messages that have been pending longer than `CLAIM_IDLE_MS`. Those messages go through the same idempotency checks, so a job that actually finished is just acked.

"Pending for a long time" has to mean "the worker is dead", not "the job is slow". So while a job runs, its worker sends a **heartbeat** every `LOCK_TTL_MS / 3`. One Lua script extends the lease and resets the message's idle time with `XCLAIM … JUSTID`, which doesn't bump the delivery counter. As a result:

- A slow job on a live worker is never reclaimed, however long it runs (up to `JOB_TIMEOUT_MS`).
- A dead worker stops heartbeating. Its lease expires within `LOCK_TTL_MS` (15s) and its messages become claimable after `CLAIM_IDLE_MS` (30s). Config validation requires `CLAIM_IDLE_MS > LOCK_TTL_MS`, so by the time a message is reclaimed, the dead worker's lease is already gone.

An earlier version used a fixed 60-second lease with no heartbeat. The chaos benchmark caught the problem: when a worker crashed, its *other* in-flight jobs were reclaimed every few seconds, found the dead worker's lease still held, and each attempt counted as another delivery. After 10 of those the poison-pill check dead-lettered perfectly healthy jobs.

A later version had a smaller hole, which took 50,000 jobs to show up. It set the Redis marker *before* saving the result in Postgres. A worker killed between those two writes left a job that every later delivery skipped as done, while its row said `processing` forever. Writing to Postgres first fixes it: 21 stuck jobs before, 0 after, in the same test.

On `SIGTERM` a worker stops reading new messages, finishes in-flight jobs, and then exits (graceful shutdown).

**Known limitation: timed-out handlers.** When a handler exceeds `JOB_TIMEOUT_MS`, the worker aborts it through its `AbortSignal`, schedules a retry and releases the lease. A handler that ignores the signal keeps running in the background, so for a while it can overlap with its own retry. Both built-in job types honour the signal (`fetch` and the sleep timer are cancelled), so this only affects custom handlers that don't. Fixing it fully would mean running handlers in a separate process that can be killed.

### Rate limiting

`POST /jobs` is limited per client, so one runaway producer can't flood the queue and starve everyone else. Reads (`GET /jobs`, `/stats`) aren't limited.

- **Algorithm: token bucket.** Each client has a bucket of `RATE_LIMIT_BURST` tokens (default 200) that refills at `RATE_LIMIT_PER_SEC` (default 100). Each request spends one token. This allows short bursts while holding the long-run average to the rate. A fixed window ("100 per minute") lets a client send 200 requests in two seconds by straddling the window boundary. A sliding log is exact but stores every timestamp. The bucket stores two numbers per client.
- **Shared across API instances.** The bucket lives in Redis and is updated by one Lua script, so read, refill, spend and write happen atomically. Two API replicas behind a load balancer enforce one combined limit, not one each. A test checks that with two connections racing.
- **One clock.** Refill uses Redis `TIME`, for the same reason retries do: instances with drifting clocks would otherwise mint extra tokens.
- **Bounded memory.** A bucket that's been idle long enough to refill completely is identical to a missing key, so it's given a TTL and Redis drops it.
- **Client feedback.** Responses carry `RateLimit-Limit`, `RateLimit-Remaining` and `RateLimit-Reset`. A rejection is a `429` with `Retry-After`, so well-behaved clients (like `scripts/bench.ts`) back off for exactly as long as needed.
- **Fails open.** If Redis can't be reached, the limiter allows the request and logs. The enqueue fails anyway in that case, with a clearer error.
- **Client identity.** The `X-Client-Id` header, falling back to source IP. In production this would come from an authenticated API key, because a client choosing its own ID could rotate it to dodge the limit.

### Observability

![Grafana dashboard during a load test and a chaos run](docs/grafana-dashboard.png)

The API and every worker expose Prometheus metrics. Prometheus scrapes them every 5 seconds, and Grafana loads a ready-made dashboard from files in `monitoring/`, so `docker compose up` needs no manual setup.

| Metric | Type | From | What it answers |
|---|---|---|---|
| `jq_jobs_processed_total{type, outcome}` | counter | workers | Throughput and success rate. `outcome` is `succeeded`, `retrying`, `failed`, `duplicate` (redelivery skipped), `locked` or `crashed` |
| `jq_job_duration_seconds{type}` | histogram | workers | How long handlers take (p50 / p95 / p99) |
| `jq_job_queue_wait_seconds{type}` | histogram | workers | How long a ready job waits before a worker picks it up |
| `jq_reclaimed_messages_total` | counter | workers | How often a dead worker's jobs are taken over |
| `jq_queue_depth{state}` | gauge | API | Ready, in-flight, delayed and dead-lettered jobs, read live from Redis on each scrape |
| `jq_jobs_enqueued_total{type}` | counter | API | Intake rate |
| `jq_rate_limited_total` | counter | API | Requests rejected with `429` |
| `jq_http_requests_total{method, route, status}` | counter | API | Traffic and error rates per endpoint |

Design choices worth knowing:

- **Workers are found automatically.** Prometheus uses Docker's DNS, which returns one address per worker replica, so `--scale worker=10` is picked up without changing any config.
- **Queue depth comes from the API only.** It describes shared Redis state, so if every worker reported it, the dashboard would show the same backlog N times.
- **Requests are labelled by route pattern** (`/jobs/:id`), never the raw URL. Putting job IDs in labels would create a new time series for every job and eventually overwhelm Prometheus. A test checks that no job ID leaks into the labels.
- **Queue wait uses the Redis clock**, like the scheduler does. A stream entry's ID is the Redis timestamp of when it became ready, and each worker measures its offset from Redis time once a minute, so clock drift between machines doesn't distort the number. Jobs taken over from a dead worker are left out, because their wait mostly reflects the crash.
- **Each process has its own metrics registry**, not prom-client's global one, so tests can run several workers in one process without their counters mixing.

Alert rules (`monitoring/prometheus/alerts.yml`, visible at `localhost:9090/alerts`):

| Alert | Fires when |
|---|---|
| `DeadLetterQueueGrowing` | The dead-letter queue grew in the last 10 minutes |
| `BacklogNotDraining` | More than 1,000 ready jobs and the backlog isn't shrinking for 5 minutes |
| `NoWorkersUp` | Prometheus can't reach any worker for 1 minute |

### Persistence

Redis holds the queue. Postgres holds the system of record: `jobs` (current state, attempts, result, last error, timings) and `job_events` (append-only history). Migrations run on boot behind a Postgres advisory lock, so the API and N workers starting together don't race.

**Known gap: the dual write.** `POST /jobs` inserts the row and then `XADD`s. If Redis is down between the two, the API marks the job `failed` and returns `503`, so it doesn't silently sit in `pending`. The complete fix is a transactional outbox: write the job and an outbox row in one Postgres transaction, and have a relay publish to Redis.

## Benchmarks

Local runs on a laptop (Apple M3, Docker Desktop), so treat these as relative rather than absolute. Jobs sleep for 20 ms.

**Scaling:** 4 consumers per worker, no failures. Each figure is the median of 4 runs, on a machine that was also doing other work.

| Workers | Throughput | Speedup |
|---|---|---|
| 1 (4,000 jobs) | 158 jobs/s | 1x |
| 8 (15,000 jobs) | **947 jobs/s** | **6.0x** |

**Failures and retries:** 2,000 jobs with a 20% random failure rate, 3 workers.

| Metric | Result |
|---|---|
| Jobs that needed at least one retry | 412 |
| Of those, succeeded / dead-lettered after 5 attempts | 410 / 2 |
| p95 handler duration | 23 ms |
| Wall time | 17.2 s, including the backoff waits of the last retries |

**Chaos run:** 50,000 jobs on 8 workers. Throughout the run, a script sends `SIGKILL` to random workers and restarts them. On top of that, each job has a 0.1% chance of crashing its worker after it completes but before the ACK.

| Metric | Run 1 | Run 2 |
|---|---|---|
| Worker crashes (`SIGKILL` + before ACK) | 159 (104 + 55) | 127 (99 + 28) |
| Messages reclaimed from dead workers | 524 | 423 |
| Redeliveries of completed jobs caught by idempotency | **189** | **119** |
| Jobs completed more than once | **0** | **0** |
| Jobs lost or stuck | **0** | **0** |
| Jobs re-run because their worker died mid-execution | 269 | 242 |
| Throughput | 490 jobs/s | 547 jobs/s |

The re-runs are expected: if a worker dies halfway through a job, running it again is the only way to finish it.

**Rate-limit fairness:** one noisy client sends `POST /jobs` as fast as it can (25 parallel loops) for 10 seconds. At the same time, four normal clients each send a steady 20 requests/s. The limit is 100/s per client with a burst of 200.

| Client | Sent | Accepted | Rejected (429) | Accepted/s | p95 latency (accepted) |
|---|---|---|---|---|---|
| Noisy | 116,478 | 1,194 | 115,284 (99.0%) | **119.4** | 33.5 ms |
| Normal ×4 (each) | 200 | **200** | 0 | 20 | ~14.5 ms |

The noisy client's accepted count matches the bucket math exactly: 200 burst + 100/s × 10 s = 1,200 over 10 s. The API rejected about 11,500 requests/s from it while the normal clients got every request through.

Throughput is measured with the benchmark's monotonic clock. Completions, re-runs and stuck jobs are counted from each job's event history in Postgres.

Reproduce:

```bash
export RATE_LIMIT_PER_SEC=0   # measure the workers, not the rate limiter

# Scaling: repeat with worker=1 and worker=8
docker compose up -d --build --scale worker=8
npm run bench -- --jobs 15000 --ms 20 --fail-rate 0

# Failures and retries
docker compose up -d --scale worker=3
npm run bench -- --jobs 2000 --ms 20 --fail-rate 0.2

# Chaos: run the bench while a second terminal kills workers
CHAOS_CRASH_RATE=0.001 LOCK_TTL_MS=2000 CLAIM_IDLE_MS=3000 docker compose up -d --scale worker=8
npm run bench -- --jobs 50000 --ms 20 --fail-rate 0
./scripts/kill-workers.sh 0.3

# Rate-limit fairness: one noisy client vs. four normal ones
unset RATE_LIMIT_PER_SEC && docker compose up -d api
npm run bench:ratelimit -- --seconds 10
```

With rate limiting on, `bench.ts` backs off on `429` and reports how many requests were throttled.

## Tests

```bash
docker compose up -d redis postgres
npm test                   # everything
npm run test:unit          # no Docker needed, under a second
npm run test:api
npm run test:integration
```

| Group | Tests | What it checks |
|---|---|---|
| `test/unit` | 23 | Backoff math, config parsing, client identification for rate limiting, webhook error classification. No Redis or Postgres. |
| `test/api` | 29 | Status codes, response bodies and headers for each endpoint, over HTTP. |
| `test/integration` | 25 | Workers running against real Redis and Postgres: retries, crash recovery, duplicate delivery. |

API and integration tests use real Redis and Postgres, and each test has its own key prefix. Together the suite covers:

- end-to-end success with a full event history
- producer idempotency (`Idempotency-Key`)
- delayed and scheduled jobs
- retry-then-succeed with the exact transition sequence
- **retries firing on time even when the worker's clock is skewed by an hour**
- DLQ after `maxAttempts`, then replay after a fix
- non-retryable errors skipping retries
- **duplicate delivery of a completed job is skipped** (handler runs once)
- **crash after completion but before ACK** is reclaimed by another worker and not re-run
- **a crash between saving success in Postgres and in Redis** doesn't leave the job stuck
- **a slow job on a live, heartbeating worker is never reclaimed**
- orphaned messages from a dead consumer get reclaimed and processed
- poison-pill detection via delivery count
- **3 workers × 3 consumers on 150 jobs: every job runs exactly once**
- rate limiting: burst then `429` with `Retry-After`, refill over time, per-client isolation, reads not limited
- **two API instances racing on one client share a single limit**
- a client hammering the limiter is held to the sustained rate, and idle buckets expire
- the rate limiter lets requests through if Redis is unreachable (fails open)
- metrics: outcomes, handler duration and queue wait are recorded; duplicates and reclaims are counted; `/metrics` reports live queue depth; **job IDs never become metric labels**
- the real `webhook.deliver` job: 5xx and 429 are retried with the job ID as `Idempotency-Key`; other 4xx go straight to the DLQ
- a handler that exceeds the timeout is aborted and retried
- graceful shutdown finishes the in-flight job before returning
- API error paths: broken JSON (`400`), oversized body (`413`), out-of-range fields, bad or unknown job ID, replaying a job that isn't dead-lettered, Redis failing mid-enqueue (`503`)
- a webhook job always sends its job ID as the `Idempotency-Key`, even if the caller supplies a different one
- config validation

77 tests in total.

CI runs typecheck, tests (with Redis and Postgres service containers), and a Docker build on every push.

## Configuration

| Env var | Default | |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379` | |
| `DATABASE_URL` | `postgres://jobs:jobs@localhost:5432/jobs` | |
| `WORKER_CONCURRENCY` | `4` | Consumer loops per worker process |
| `DEFAULT_MAX_ATTEMPTS` | `5` | |
| `BACKOFF_BASE_MS` / `BACKOFF_MAX_MS` | `1000` / `60000` | |
| `JOB_TIMEOUT_MS` | `30000` | Handler is aborted after this |
| `LOCK_TTL_MS` | `15000` | Execution lease, renewed by heartbeat every TTL/3 |
| `CLAIM_IDLE_MS` | `30000` | No heartbeat for this long means orphaned. Must exceed `LOCK_TTL_MS` |
| `MAX_DELIVERIES` | `10` | Poison-pill threshold |
| `DONE_TTL_SEC` | `86400` | Redis idempotency marker lifetime |
| `RATE_LIMIT_PER_SEC` | `100` | Sustained `POST /jobs` rate per client. `0` disables the limit |
| `RATE_LIMIT_BURST` | `200` | Burst size (token bucket capacity) |
| `CLAIM_INTERVAL_MS` | `5000` | How often each worker looks for orphaned messages |
| `METRICS_PORT` | `9100` | Worker `/metrics` port (the API serves `/metrics` on `PORT`) |
| `CHAOS_CRASH_RATE` | `0` | Demo only: crash after done, before ACK |

## Project layout

```
src/
  api.ts          Express routes
  worker.ts       consume loop, idempotency, retries, DLQ, reclaim
  queue.ts        Redis Streams / ZSET / Lua operations
  db.ts           Postgres schema, state transitions, history
  backoff.ts      exponential backoff with jitter
  rateLimit.ts    Redis token-bucket rate limiter + Express middleware
  metrics.ts      Prometheus metrics for the API and workers
  jobs/handlers.ts  job type definitions
  sink.ts         flaky webhook receiver for demos
scripts/bench.ts  load test + metrics
scripts/kill-workers.sh  kills random workers during a load test
test/             unit, API and integration tests
monitoring/       Prometheus config and alert rules, Grafana provisioning and dashboard
docs/             screenshots
```
