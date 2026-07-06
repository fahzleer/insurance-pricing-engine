# insurance — pricing dispatcher (Gleam / BEAM / OTP)

A premium calculation system for 3 insurance types (auto / travel / health), designed so
**the large health data payload never contaminates the hot path** and **auto-scales at the
bottleneck** using OTP — full hardening + **real Postgres** (pog) + **`/metrics` endpoint** (wisp/mist)

**pure core fully separated from the OTP layer**: formulas + dispatch are pure functions, effects
(I/O + concurrency + HTTP) all live at the edges

---

## Code map

| Module | Role |
|---|---|
| `types` | Envelope (`QuoteRequest`), `HealthRef` (a reference, not a blob), `QuoteResult`, `Money` (satang/bps), errors |
| `pricing` | **pure** formulas for all three types |
| `dispatch` | `route` — Car/Travel=`Sync`, Health=`Async(ref)` (never touches the payload) |
| `resolver` | **cursor fold** (offset/keyset paging) → small features + breaker + fail-fast; the `Store` seam |
| `store_postgres` | **real Postgres-backed Store** (pog) — queries `health_records` via paging |
| `circuit_breaker` | a breaker per source (EMR/e-Claim) — state shared across workers |
| `metrics` | snapshot + renderer (human/Prometheus) |
| `protocol` | shared messages/config between gate↔worker |
| `health_worker` | one-shot actor: resolve+compute+reply to customer+release slot+die |
| `health_pool` | **gate**: backpressure + concurrency cap + dynamic scaling + monitor + deadline + metrics |
| `web` | **wisp/mist server**: `GET /metrics` (Prometheus), `GET /health` |
| `insurance` | facade: `price` / `price_async` / `await` / `metrics` |
| `insurance/app` | wiring (`start` in-memory, `start_production` + Postgres) + demo |

---

## 4 hardening points + 2 real integrations — which file

1. **Crash-safety (monitor prevents `in_flight` leaks)** → `health_pool`: monitors every worker (Down merged in via `select_monitors`), panic → `WorkerCrashed` + slot released; has a **deadline** (`send_after`→`kill`+`Timeout`) as a second safety net
2. **real resolver (DB cursor + timeout + breaker)** → `resolver` + `circuit_breaker` + **`store_postgres`**: `Store = fn(HealthRef, offset, batch) -> Page`, cursor fold memory O(batch), breaker fail-fast, timeout enforced at the gate
3. **supervise the gate itself** → `app`: breaker/factory/gate (+pog pool) are children of `static_supervisor`, named → the gate keeps the same name after a restart
4. **cluster-level auto-scale metrics** → `metrics` + `health_pool` + **`web`**: in_flight/queue_len gauges + counters feed `GET /metrics` for HPA/KEDA to scrape
5. **real `/metrics` (wisp/mist)** → `web`: Context holds the gate, `/metrics` renders Prometheus from a live snapshot
6. **real Postgres (pog)** → `store_postgres` + `app.start_production`: pog pool in the supervision tree, `named_connection` → Store

---

## build & run

### demo (no DB needed — uses the in-memory store)
```sh
gleam deps download
gleam run
# the demo runs + opens http://localhost:8080/metrics
curl localhost:8080/metrics    # Prometheus text
curl localhost:8080/health     # ok
```
The demo shows: sync car/travel → burst of 30 (backpressure) → crash (panic→WorkerCrashed)
→ deadline (slow resolve→Timeout) → breaker (source down→fail-fast) → metrics

### production (real Postgres)
Prepare the table:
```sql
create table health_records (
  applicant_id text   not null,
  seq          bigint not null,
  kind         text   not null,   -- 'chronic' | 'claim' | 'routine' | ...
  weight       int    not null,
  primary key (applicant_id, seq)
);
```
Then call `app.start_production(db_host, db_name, max_in_flight, max_queue, deadline_ms)`
(instead of `start`) — this binds the pog pool into the tree and the resolver will pull from
Postgres via the cursor. Adjust host/db/credentials in `app.start_production` (or use
`pog.url_config` to read `DATABASE_URL`)

Folder structure:
```
insurance/
├── gleam.toml
└── src/
    ├── insurance.gleam
    └── insurance/
        ├── types.gleam         ├── circuit_breaker.gleam   ├── health_pool.gleam
        ├── pricing.gleam       ├── metrics.gleam           ├── web.gleam
        ├── dispatch.gleam      ├── protocol.gleam          ├── store_postgres.gleam
        ├── resolver.gleam      ├── health_worker.gleam     └── app.gleam
```

---

## The four bottlenecks

| Bottleneck | Mechanism |
|---|---|
| **Memory** | payload never enters the envelope/gate + cursor fold O(batch) + `max_in_flight` cap |
| **CPU** | heavy formulas run at most `max_in_flight` concurrently; car/travel return `Sync` without blocking |
| **I/O** | pog pool_size controls DB connections + breaker cuts off a downed source (prevents cascading stuck I/O) |
| **Throughput** | thin envelope; over queue→`Overloaded`; workers spawn on demand + deadline prevents hangs |

---

## ✅ Compilation status

Builds and runs clean with `gleam_stdlib` 1.0.3, `gleam_otp` 1.2.0, `gleam_erlang` 1.3.0,
`pog` 4.1.0, `wisp` 2.2.2, `mist` 6.0.3, `glisten` 9.0.1 (`gleam.toml` requires
`mist >= 4.0.0 and < 7.0.0` — versions below `mist` 6.x pull in `glisten` 8.0.3, which
has a real upstream bug calling a `gleam/list.range` that no longer exists in current
`gleam_stdlib`; `mist` 6.x + `glisten` 9.x fixed it).

Verified end-to-end in-memory (`gleam run -m insurance/app`): sync car/travel pricing,
the 30-job burst (14 succeed / 16 shed as predicted), crash-safety (`WorkerCrashed`),
deadline (`Timeout`), circuit breaker (fail-fast after 3 failures), the metrics snapshot,
and both `GET /health` and `GET /metrics` over real HTTP.

`start_production` (real Postgres via `pog`) has not been exercised against a live
database in this pass — the `health_records` schema and query are written against the
current `pog`/`gleam/dynamic/decode` API, but you should still verify against your own
Postgres instance before relying on it.

## Remaining tuning (production)
- change offset paging to **keyset** in `store_postgres` (send the last seq instead of offset) — large OFFSETs are slow
- cache/dedup resolve results by `applicant_id`
- adjust `mul_bps` rounding per financial policy + tune the bps table/pool caps against real data
- set `SECRET_KEY_BASE`, credentials via env; enable SSL for pog (`pog.ssl(pog.SslVerified)`)
