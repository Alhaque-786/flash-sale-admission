# Flash Sale Ticketing: Phase 1, Admission Queue

10 million users try to buy 50,000 concert tickets the moment a sale opens. Phase 1 accepts every request instantly, tells each user their place in line, and decides who gets a ticket at a rate the system can sustain, without ever overselling.

**Stack:** Node.js 20+ · TypeScript · Express · Redis (Lua scripts) · AWS SQS FIFO

**All the core code in one file:** [CORE_CODE.md](CORE_CODE.md)

## Contents

- [The problem](#the-problem)
- [Scope of Phase 1](#scope-of-phase-1)
- [Architecture](#architecture)
- [Main components](#main-components)
- [Request lifecycle](#request-lifecycle)
- [Request states](#request-states)
- [Guarantees and how each one is enforced](#guarantees-and-how-each-one-is-enforced)
- [Failure handling](#failure-handling)
- [Redis data model](#redis-data-model)
- [Lua scripts](#lua-scripts)
- [SQS queue setup](#sqs-queue-setup)
- [API reference](#api-reference)
- [Configuration](#configuration)
- [Running locally](#running-locally)
- [Tests](#tests)
- [Project structure](#project-structure)
- [Capacity and scaling](#capacity-and-scaling)
- [Known limitations](#known-limitations)
- [Roadmap](#roadmap)

## The problem

> Design a system for a flash sale where 10 million users attempt to buy a limited-inventory item (e.g. 50,000 concert tickets) the moment it goes live. Users who don't get a ticket should know their position. Purchases that aren't completed within 10 minutes should release inventory back.

**Functional requirements**

| # | Requirement | Phase |
|---|---|---|
| 1 | Inventory management: never sell more than 50,000 tickets | **1** |
| 2 | Each user can see the exact state of their booking and their position in line | **1** |
| 3 | One booking attempt per user | **1** |
| 4 | Payment must complete within 10 minutes, or the ticket is released back | 2 |
| 5 | User authentication and authorization | 3 |

**Non-functional requirements**

- Handle 10 million users arriving at once.
- p99 latency under 500 ms on the user-facing path, so the sale doesn't feel broken.

## Scope of Phase 1

**Built:** the admission API, the SQS work queue, the workers that decide each request, live position tracking, per-user dedupe, and atomic inventory reservation.

**Not built yet:** the 10-minute payment hold and release (Phase 2), durable bookings in Postgres (Phase 2), and authentication (Phase 3). In Phase 1, `RESERVED` is the final state.

## Architecture

```mermaid
flowchart LR
    U["Users (10M)"] -->|"POST /join, GET /status"| N["Nginx / ALB<br/>rate limiting"]
    N --> A["Admission API<br/>stateless, N instances"]
    A -->|"admit.lua<br/>(1 round trip)"| R[("Redis<br/>dedupe · position<br/>state · inventory")]
    A -->|"SendMessage"| Q[["SQS FIFO<br/>admissions.fifo<br/>64 message groups"]]
    Q -->|"ReceiveMessage<br/>(long poll)"| W["Workers<br/>N processes × 4 poll loops"]
    W -->|"reserveInventory.lua"| R
    W -->|"DeleteMessageBatch"| Q
    Q -.->|"after 20 failed receives"| D[["DLQ<br/>admissions-dlq.fifo"]]
```

The core idea is that **the path all 10M users hit never decides who gets a ticket.** The admission API does two cheap things per request: one atomic Redis call that records the user in line, and one SQS send. It never reads Postgres, never takes a lock, and never touches the inventory counter.

Who gets a ticket is decided separately by workers draining SQS. The incoming spike only sets how long the queue gets. How fast the expensive path runs is set by how many workers you run.

**Why Redis and SQS both?** SQS is the durable work queue: it delivers each message to one consumer at a time, retries on failure, and dead-letters what keeps failing. But SQS can't answer "what's my place in line?", so Redis holds everything users query: their state, their live rank, and the ticket count.

## Main components

| Component | Role | Code | Scales by |
|---|---|---|---|
| Load balancer (Nginx or ALB) | Entry point: TLS, per-IP rate limiting, spreads traffic over API instances | Infrastructure, not in this repo | Managed service or more instances |
| Admission API | Takes joins and status checks, records users in line, enqueues work | `src/server.ts`, `src/routes/`, `src/services/admission.service.ts` | Adding instances (it is stateless) |
| Redis | Holds everything users query plus the ticket counter, and runs the three Lua scripts | `src/redis.ts`, `src/lua/` | A larger primary (see [Capacity](#capacity-and-scaling)) |
| SQS FIFO queue | Buffers the spike between the API and the workers, with one consumer per lane | `src/sqs.ts`, `infra/localstack/init-sqs.sh` | More message groups (`SQS_GROUP_SHARDS`) |
| Workers | Drain the queue and decide each request | `src/worker.ts`, `src/services/worker.service.ts` | More processes, or a higher `WORKER_CONCURRENCY` |
| Dead-letter queue | Catches messages that keep failing, so their lane keeps moving | `infra/localstack/init-sqs.sh` | Not applicable |

### Load balancer (Nginx or ALB)

Not part of this repo, but the design assumes one. It terminates TLS, applies per-IP rate limits so one client can't flood `/join`, and spreads requests across API instances. It routes only to instances whose `/readyz` check passes.

### Admission API

- **Endpoints:** `POST /api/queue/join`, `GET /api/queue/status/:requestId`, `GET /healthz` and `GET /readyz`.
- **On join:** validates `userId`, runs `admit.lua`, sends one SQS message, and returns the user's place in line. If the send fails, it runs `rollbackAdmission.lua` and returns `503`.
- **On status:** makes one pipelined Redis read covering state, live rank and tickets left.
- **Never** reads a database, takes a lock or changes inventory. It keeps no state of its own, so any instance can serve any user.

### Redis

The shared state, and the single place where tickets are decided.

- **Keys per sale:** a dedupe hash, a join counter, the position sorted set, one state hash per request, and the inventory counter. See [Redis data model](#redis-data-model).
- **Three Lua scripts** make each multi-step change atomic. See [Lua scripts](#lua-scripts).
- **Requirements:** must run with `noeviction` and persistence. All of one sale's keys sit in one cluster slot.

### SQS FIFO queue (`admissions.fifo`)

The buffer that separates the 10M-request spike from the rate at which tickets are decided.

- **One message per admitted request**, with body `{ requestId, userId, eventId, joinedAt }`.
- **`MessageGroupId = hash(userId) % 64`** creates 64 lanes. Each lane is delivered in order and held by one consumer at a time.
- **`MessageDeduplicationId = requestId`** makes SQS drop resends of the same request within 5 minutes.
- **Visibility timeout** is 30 seconds. After 20 failed receives, a message moves to the dead-letter queue.

### Workers

- Each process runs `WORKER_CONCURRENCY` poll loops (default 4). Each loop long-polls for up to 10 messages at a time.
- Messages are grouped by lane. Each lane is processed in order through `reserveInventory.lua`, and different lanes run in parallel. A lane stops at its first failure.
- Successfully processed messages are deleted in one `DeleteMessageBatch` call.
- Polling pauses while Redis is unreachable. On first boot, the worker seeds the inventory with `SETNX`.
- On `SIGTERM`, the worker cancels open polls, finishes in-flight batches, then exits.

### Dead-letter queue (`admissions-dlq.fifo`)

Receives a message after 20 failed receives (about 10 minutes of retries), so one bad message can't block its lane. Alert on its depth. Replaying messages from it is safe because processing is idempotent, but replay tooling isn't built yet.

## Request lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant A as Admission API
    participant R as Redis
    participant Q as SQS FIFO
    participant W as Worker

    U->>A: POST /api/queue/join {userId}
    A->>R: admit.lua: dedupe, queue number, state, live rank
    R-->>A: requestId, position, ticketsRemaining
    A->>Q: SendMessage (GroupId = hash(userId) % 64, DedupId = requestId)
    A-->>U: 202 {requestId, position, pollAfterMs}

    loop every pollAfterMs, until status is final
        U->>A: GET /api/queue/status/:requestId
        A->>R: HGETALL state + ZRANK + GET inventory (one pipeline)
        A-->>U: {status, position, ticketsRemaining}
    end

    W->>Q: ReceiveMessage (long poll, up to 10)
    Q-->>W: messages (their groups are now locked to this worker)
    W->>R: reserveInventory.lua (per message, in group order)
    R-->>W: RESERVED or REJECTED
    W->>Q: DeleteMessageBatch (ack)
```

Steps 1 to 5 are the hot path, made of one Redis round trip plus one SQS send. Steps from `ReceiveMessage` onward run independently, at whatever rate the worker fleet sustains.

## Request states

```mermaid
stateDiagram-v2
    [*] --> QUEUED: admit.lua
    QUEUED --> RESERVED: worker, tickets left
    QUEUED --> REJECTED: worker, sold out
    QUEUED --> EXPIRED: state TTL passed before a worker reached it
    QUEUED --> [*]: SQS send failed, rolled back (user retries)
    RESERVED --> [*]: Phase 2 adds the payment hold and release
```

| Status | Meaning | Final? |
|---|---|---|
| `QUEUED` | Waiting in line. `position` counts down as requests ahead are decided. | No |
| `RESERVED` | A ticket is held for this user. | Yes (in Phase 1) |
| `REJECTED` | Sold out by the time this request was reached. `queueNumber` still says where the user was. | Yes |
| `EXPIRED` | The request's state outlived its TTL before a worker reached it. No ticket was spent on it. | Yes |

## Guarantees and how each one is enforced

### 1. No overselling

The inventory counter is changed in exactly one place, `reserveInventory.lua`. Redis runs a Lua script without interleaving any other command, so "check `> 0`, then decrement" is one indivisible step. That holds no matter how many workers run, so there is no race and no distributed lock.

### 2. One message, one consumer

SQS FIFO hands each message group to **one consumer at a time**. While any message from a group is in flight (received but not yet deleted), no other consumer can receive messages from that group. The visibility timeout (30s) gives the same guarantee for the individual message.

A single group for the whole sale would serialize everything through one consumer. Users are therefore hashed into 64 groups (`SQS_GROUP_SHARDS`): 64 independent lanes, each with one consumer at a time, all running in parallel.

### 3. Each request is decided exactly once

SQS delivers **at least once**: a message can come back if a worker crashes or its ack fails. The system doesn't depend on delivery happening only once. Instead, the decision is idempotent. `reserveInventory.lua` reads the request's status first, and if it's already `RESERVED` or `REJECTED` it returns `ALREADY_*` without touching inventory. Redelivery is harmless.

### 4. One live request per user

`admit.lua` checks the dedupe hash (`userId → requestId`) in the same atomic step that adds the user. Five concurrent joins from the same user produce one request and one SQS message. On top of that, `MessageDeduplicationId = requestId` makes SQS itself drop a resend of the same request within its 5-minute window.

### 5. Fair ordering

Each lane is **strictly FIFO**. A worker processes one group's messages in order, and if one fails it stops that group, so nothing behind it in the lane is decided first. **Across lanes, order is approximate.** Lanes drain in parallel at similar but not identical rates, so a user with queue number 1,000 may be decided slightly after one with 1,050 in a faster lane. This trades a little global fairness for parallel throughput. Use fewer groups if you need stricter ordering, or more for higher throughput.

### 6. Users always know where they stand

- `queueNumber` is fixed at join time and kept after the request is decided, so a rejected user still knows they were number 73,412.
- `position` is live: `ZRANK` in a sorted set that holds only undecided requests. It counts down as requests ahead are decided.
- `ticketsRemaining` lets a user far back in line see their odds.

## Failure handling

| What goes wrong | What happens |
|---|---|
| SQS send fails after `admit.lua` succeeds | `rollbackAdmission.lua` undoes the Redis side (dedupe, position, state). The API returns `503` with `Retry-After: 1`, and the user's retry starts clean. |
| SQS send reports an error, but the message actually arrived and a worker already decided it | Rollback refuses, because the status is no longer `QUEUED`. The API returns the real outcome. Rolling back would orphan a ticket. |
| SQS send reports an error, but the message arrived and is not yet processed | Rollback deletes the state. When the worker gets the message it finds no state, returns `EXPIRED`, and spends no ticket. |
| API process crashes between `admit.lua` and the send | The user is `QUEUED` with no message behind them. Their next `/join` sees `QUEUED` and resends. SQS dedupes on `requestId`, and the worker is idempotent, so the resend is safe. |
| Worker crashes mid-batch | Un-acked messages reappear after the visibility timeout. Already-decided ones return `ALREADY_*`. |
| Ack (delete) fails | The message is redelivered and the decision is not repeated. |
| One message fails to process | Its group halts for this batch. That message and everything behind it in the lane come back, in order, after the visibility timeout. |
| Malformed message | Acked and logged, so it can't block its lane. |
| Message fails 20 receives | SQS moves it to the DLQ, which unblocks the lane. Alert on DLQ depth; replaying is safe because processing is idempotent. |
| Redis unreachable | The API fails fast with `503` instead of buffering commands (`enableOfflineQueue: false`). Workers **stop polling** until Redis is back, so an outage doesn't use up receive counts and push the queue into the DLQ. |
| State TTL passes before a worker reaches the request | Treated as abandoned: `EXPIRED`, no ticket spent. Set `STATE_TTL_SECONDS` longer than the sale. |
| `SIGTERM` | The API stops accepting connections and drains. The worker cancels open long polls, finishes and acks in-flight batches, then exits. |

## Redis data model

Every key for one sale carries the hash tag `{eventId}`, so in Redis Cluster they all land in the **same slot**. Multi-key Lua scripts require that; without it they fail with `CROSSSLOT`.

| Key | Type | Holds | Written by | TTL |
|---|---|---|---|---|
| `sale:{eventId}:dedupe` | Hash | `userId → requestId` | `admit`, `rollbackAdmission` | none |
| `sale:{eventId}:seq` | String | Monotonic join counter (source of `queueNumber`) | `admit` | none |
| `sale:{eventId}:position` | Sorted set | `requestId` scored by `seq`, **only undecided requests** | `admit`, `reserveInventory`, `rollbackAdmission` | none |
| `sale:{eventId}:state:{requestId}` | Hash | `requestId`, `userId`, `status`, `joinedAt`, `seq`, `resolvedAt` | `admit`, `reserveInventory`, `rollbackAdmission` | `STATE_TTL_SECONDS` |
| `sale:{eventId}:inventory` | String (int) | Tickets left | worker boot (`SETNX`), `reserveInventory` | none |

**Required Redis settings**

- `maxmemory-policy noeviction`. Evicting the inventory or dedupe key mid-sale would oversell or let users queue twice. Redis must refuse writes rather than drop keys.
- Persistence with `appendonly yes`, plus a replica with automatic failover in production. See [Known limitations](#known-limitations) for the remaining loss window.

## Lua scripts

| Script | Called by | Keys | Does |
|---|---|---|---|
| [`admit.lua`](src/lua/admit.lua) | API, every `/join` | dedupe, position, seq, state, inventory | If the user already has a request, returns it. Otherwise assigns the next `seq`, records dedupe, position and state (with TTL), and returns the live rank and tickets left. |
| [`rollbackAdmission.lua`](src/lua/rollbackAdmission.lua) | API, when the SQS send fails | dedupe, position, state | Undoes `admit`, unless a worker has already decided the request. |
| [`reserveInventory.lua`](src/lua/reserveInventory.lua) | Worker, per message | inventory, state, position | Idempotent decision: `EXPIRED` if the state is gone, `ALREADY_*` if already decided, otherwise decrement and `RESERVED`, or `REJECTED` when sold out. Always removes the request from the position set. |

The scripts are registered with ioredis `defineCommand`, which sends them as `EVALSHA` (falling back to `EVAL` once), so each call costs one round trip.

## SQS queue setup

Main queue `admissions.fifo`:

| Attribute | Value | Why |
|---|---|---|
| `FifoQueue` | `true` | Per-group ordering and one consumer per group in flight. |
| `DeduplicationScope` | `messageGroup` | Required for high-throughput FIFO. A request always maps to the same group, so per-group dedup is enough. |
| `FifoThroughputLimit` | `perMessageGroupId` | Turns on high-throughput mode, where throughput scales with the number of message groups. |
| `VisibilityTimeout` | `30` | How long a received message stays hidden from other consumers. Far above the sub-millisecond processing time. |
| `RedrivePolicy` | DLQ `admissions-dlq.fifo`, `maxReceiveCount: 20` | Moves a message that keeps failing out of its lane. 20 receives × 30s gives about 10 minutes of grace before dead-lettering. |

[`infra/localstack/init-sqs.sh`](infra/localstack/init-sqs.sh) creates both queues. For real AWS, run the same commands with `aws` in place of `awslocal`. SQS FIFO throughput quotas differ by region and change over time, so check the current high-throughput FIFO quotas for your region before a real sale.

## API reference

### `POST /api/queue/join`

Joins the line. Safe to call repeatedly: a user who already joined gets their existing request back.

```bash
curl -X POST localhost:3000/api/queue/join \
  -H 'content-type: application/json' \
  -d '{"userId": "user-123"}'
```

**`202 Accepted`**, a new request:

```json
{
  "requestId": "V1StGXR8_Z5jdHi6B-myT",
  "status": "QUEUED",
  "joinedAt": 1765008000000,
  "queueNumber": 48213,
  "position": 48213,
  "ticketsRemaining": 50000,
  "pollAfterMs": 2000,
  "alreadyQueued": false
}
```

**`200 OK`**: this user already joined. The body has the same shape, holds the request's current state, and has `alreadyQueued: true`.

| Code | When |
|---|---|
| `400` | `userId` missing, not a string, or longer than 128 characters, or the body isn't valid JSON |
| `503` | Redis or SQS unavailable. The join was rolled back. Retry after the `Retry-After` header (1s). |

### `GET /api/queue/status/:requestId`

```bash
curl localhost:3000/api/queue/status/V1StGXR8_Z5jdHi6B-myT
```

**`200 OK`**, still waiting:

```json
{
  "requestId": "V1StGXR8_Z5jdHi6B-myT",
  "status": "QUEUED",
  "joinedAt": 1765008000000,
  "queueNumber": 48213,
  "position": 31877,
  "ticketsRemaining": 33664,
  "pollAfterMs": 2000
}
```

**`200 OK`**, decided (here: missed out):

```json
{
  "requestId": "V1StGXR8_Z5jdHi6B-myT",
  "status": "REJECTED",
  "joinedAt": 1765008000000,
  "queueNumber": 48213,
  "position": null,
  "ticketsRemaining": 0,
  "pollAfterMs": null
}
```

`404` means the `requestId` is unknown or its state has expired.

**Response fields**

| Field | Meaning |
|---|---|
| `queueNumber` | Your number in line at join time. Never changes. |
| `position` | Your live place among requests still waiting (1 = next). `null` once decided. |
| `ticketsRemaining` | Tickets not yet reserved. |
| `pollAfterMs` | When to poll again. `null` once the status is final. |

**Client polling.** Millions of clients polling `/status` are a load source of their own, so the server tells each client how long to wait: about `position / 50` ms, clamped to between 2 and 30 seconds. A user 1,000,000th in line polls every 20 seconds, and one near the front polls every 2. Clients should honor `pollAfterMs` and stop polling when it's `null`.

### Health

| Endpoint | Meaning |
|---|---|
| `GET /healthz` | Liveness: the process is up. |
| `GET /readyz` | Readiness: Redis answers `PING`. Returns `503` otherwise, so the load balancer stops routing to the instance. |

## Configuration

All configuration is through environment variables. [`.env.example`](.env.example) holds working values for local development.

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `REDIS_HOST` | `127.0.0.1` | both | Redis host |
| `REDIS_PORT` | `6379` | both | Redis port |
| `REDIS_PASSWORD` | none | both | Redis password |
| `SQS_QUEUE_URL` | **required** | both | FIFO queue URL (ends in `.fifo`). Startup fails without it. |
| `SQS_ENDPOINT` | none | both | Custom endpoint, e.g. `http://localhost:4566` for LocalStack. Leave unset in AWS. |
| `AWS_REGION` | `us-east-1` | both | SQS region |
| `SQS_VISIBILITY_TIMEOUT` | `30` | worker | Seconds a received message stays hidden from other consumers |
| `SQS_GROUP_SHARDS` | `64` | API | Number of message groups (parallel lanes) |
| `SALE_EVENT_ID` | `concert-2026` | both | The sale this deployment serves |
| `SALE_INVENTORY` | `50000` | worker | Tickets seeded on first worker boot (`SETNX`, so restarts don't reset it) |
| `STATE_TTL_SECONDS` | `7200` | API | Lifetime of each request's state. Keep it longer than the sale. |
| `PORT` | `3000` | API | HTTP port |
| `WORKER_CONCURRENCY` | `4` | worker | Concurrent poll loops per worker process |
| `LOG_LEVEL` | `info` | both | pino log level |

## Running locally

**Prerequisites:** Node.js 20.6 or later, and Docker.

```bash
# 1. Start Redis and LocalStack (SQS). The init script creates both FIFO queues.
docker compose up -d

# 2. Configure and install
cp .env.example .env
npm install

# 3. Run the worker (seeds 50,000 tickets on first boot) and the API, in two terminals
npm run local:worker
npm run local:api
```

Try it:

```bash
# Join
curl -s -X POST localhost:3000/api/queue/join \
  -H 'content-type: application/json' -d '{"userId":"alice"}'

# Check status with the requestId from the response
curl -s localhost:3000/api/queue/status/<requestId>

# Look inside Redis
redis-cli get 'sale:{concert-2026}:inventory'
redis-cli zcard 'sale:{concert-2026}:position'
```

To run a fresh sale, delete the sale's keys (`redis-cli --scan --pattern 'sale:{concert-2026}:*' | xargs redis-cli del`) and restart the worker so it seeds the inventory again.

## Tests

```bash
npm test
```

The integration suite runs against a **real Redis** (from `REDIS_HOST`/`REDIS_PORT`, default `localhost:6379`; `docker compose up -d redis` is enough) and an in-memory fake of SQS FIFO that models what the code relies on: dedup IDs, and one consumer per group in flight. It is non-destructive. Each run works under its own event IDs and deletes only its own keys afterwards.

| Test | Proves |
|---|---|
| 1,000 concurrent joins for 50 tickets | Exactly 50 `RESERVED` and 950 `REJECTED`, inventory ends at 0, every queue number is unique |
| Same user joins 5 times concurrently | One request, one SQS message |
| Rejected user joins again | Gets `REJECTED` back, not a fresh `QUEUED` |
| 10 users, first 3 decided | The 10th user's position goes from 10 to 7, and their `queueNumber` stays 10 |
| Same message processed twice | Second run returns `ALREADY_RESERVED`; inventory drops once |
| SQS send fails | Admission rolled back, `ServiceUnavailableError` raised, the retry succeeds |
| Rollback of an already-decided request | Refused; the reservation survives |
| State deleted before processing | `EXPIRED`, no ticket spent |
| Message lost, user joins again | Message resent, request then decided |
| 10 users in one lane, 1 ticket | The earliest joiner gets it |

## Project structure

```
├── src/
│   ├── server.ts                    # API process: Express app, error handling, graceful shutdown
│   ├── worker.ts                    # Worker process: seeds inventory, runs poll loops
│   ├── config.ts                    # Environment config and Redis key scheme
│   ├── redis.ts                     # ioredis client, Lua scripts registered as typed commands
│   ├── sqs.ts                       # SQS send, receive and batch-delete; userId → group hashing
│   ├── logger.ts                    # Shared pino logger
│   ├── types.ts                     # Request and state types
│   ├── routes/
│   │   └── queue.routes.ts          # POST /join, GET /status/:requestId
│   ├── services/
│   │   ├── admission.service.ts     # Admit, roll back, rejoin self-heal, status lookup
│   │   └── worker.service.ts        # Poll loops, per-group ordered processing, batch acks
│   └── lua/
│       ├── admit.lua
│       ├── rollbackAdmission.lua
│       └── reserveInventory.lua
├── test/
│   ├── integration.test.js          # Runs against real Redis
│   └── fake-sqs.js                  # In-memory SQS FIFO
├── infra/localstack/init-sqs.sh     # Creates admissions.fifo and its DLQ
├── docker-compose.yml               # Redis and LocalStack
└── .env.example
```

## Capacity and scaling

These are back-of-envelope estimates to steer a load test, not measured results.

**Admission API.** Each request costs one Lua call and one SQS send. The API is stateless and scales horizontally behind Nginx or an ALB. Its p99 is dominated by the SQS `SendMessage` round trip, which normally fits well inside the 500 ms budget.

**Redis is the first bottleneck.** All of one sale's keys share a slot, so a single Redis primary does all admission work for that sale, and adding cluster nodes doesn't help one sale. A primary runs scripts this small at tens of thousands per second, so admitting 10M users at full burst takes minutes rather than seconds. Rate limiting at Nginx, or a waiting room in front, smooths the spike.

**Memory.** 10M dedupe entries, 10M sorted-set members and 10M small state hashes come to a few GB on that one primary. Measure with real IDs and leave headroom, since `noeviction` means a full Redis rejects writes.

**SQS.** 10M sends need high-throughput FIFO mode. Throughput grows with the number of active message groups, which is one reason for 64 lanes.

**Workers.** Each decision is one sub-millisecond Lua call, so workers are rarely the limit. Only 50,000 requests can win, but every request is still decided, so the remaining ~9.95M are drained as `REJECTED`.

**When one Redis primary isn't enough**, in order of payoff:

1. **Sold-out short-circuit.** Once inventory is 0 with no payment holds outstanding, `/join` answers `REJECTED` straight away without enqueueing. This needs Phase 2's hold tracking, because released holds can reopen the sale.
2. **Spread per-user keys.** Hash `dedupe` and `state` across slots by `userId`, and keep only `position` and `inventory` on the sale's slot.
3. **Batch SQS sends** from the API with `SendMessageBatch` (up to 10 per call) and a few milliseconds of linger.
4. **Waiting room at the edge**, letting a fixed number of users per second through to `/join`.

## Known limitations

- **Ordering across lanes is approximate.** See [Fair ordering](#5-fair-ordering).
- **`userId` comes from the request body.** Anyone can join on someone else's behalf until authentication (Phase 3) takes the ID from a verified token.
- **Redis is the system of record in Phase 1.** With `appendfsync everysec` or asynchronous replica failover, a Redis crash can lose up to about a second of decisions. Phase 2 makes this durable by writing reservations to Postgres.
- **One attempt per user per sale.** A user whose request expired can't join again.
- **One sale per deployment**, chosen by `SALE_EVENT_ID`.
- **No DLQ replay tooling yet.** Replaying is safe, but it's a manual step.
- **No metrics yet**, only structured logs. Queue depth, DLQ depth, decision rate and Redis latency should become dashboards and alerts.

## Roadmap

**Phase 2, payment window**
- On `RESERVED`, start a 10-minute hold. If payment doesn't complete in time, give the ticket back (`INCR` inventory) so later users in line can get it.
- Persist bookings in Postgres as the durable record.
- Sold-out short-circuit on `/join`.

**Phase 3, hardening**
- JWT authentication and per-user rate limits.
- Metrics, dashboards and alerts (queue depth, DLQ depth, decision rate, p99 latency).
- Waiting room at the edge.
