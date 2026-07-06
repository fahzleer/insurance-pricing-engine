# Insurance Engine Architecture (pool)

## 1. Problem Statement

Same core problem as the rest of this monorepo: one function prices 3 insurance
types (Auto, Travel, Health), and the large payload behind Health (years of
medical records) must never slow down or leak into the Auto/Travel path.

This version adds a second problem on top of pure dispatch: **the health fold
itself must scale**. A single customer's medical history can be large enough
that folding it inline is undesirable, so the engine needs both a real-time
path (fold on the caller's process) and a parallel path (fan the fold out
across a pool of OTP worker processes and merge the partial results).

## 2. Core Design: Single Entry Point + Tagged Union

```gleam
pub type Insurance {
  Auto(car: Car, class: CoverageClass, discount: Float)
  Travel(zone: Zone, days: Int, tier_factor: Float)
  Health(compute: fn() -> Result(Float, DeclineReason))
}

pub fn price(insurance: Insurance) -> Result(Float, DeclineReason) {
  case insurance {
    Auto(car, class, discount) -> Ok(auto_price(car, class, discount))
    Travel(zone, days, tier) -> Ok(travel_price(zone, days, tier))
    Health(compute) -> compute()
  }
}
```

`price` only ever touches the tag. Auto/Travel carry their (small) inputs
directly and are priced immediately. Health carries no data at all — just a
`thunk` (`fn() -> Result(Float, DeclineReason)`) that was built ahead of time
by `make_health`/`make_health_parallel`. The heavy fold only runs when
`compute()` is actually called, and it can fail with `Error(RiskTooHigh(score))`
instead of returning a price — this is underwriting **decline**, not an
exceptional error.

## 3. Streaming Fold as a Monoid

Medical history is exposed as a `RecordStream` (a pull-based lazy stream, one
`Chunk` at a time) rather than a materialized `List`, so nothing forces the
whole history into memory at once:

```gleam
pub type StreamStep {
  Chunk(records: List(MedicalRecord), rest: RecordStream)
  EndOfStream
}
```

The accumulator used to fold that stream is a **monoid** — an identity value
plus an associative `merge`:

```gleam
pub type Reducer(acc) {
  Reducer(empty: acc, step: fn(acc, List(MedicalRecord)) -> acc, merge: fn(acc, acc) -> acc)
}
```

Because `merge` is associative (and, for `RiskProfile`, commutative — plain
integer addition), the exact same `Reducer` supports two execution strategies
without changing the risk formula at all:

- **Real-time**: `fold_stream` walks the stream on the caller's own process.
- **Parallel (map-reduce)**: `parallel_fold` splits the history into
  partitions, folds each one in its own `task.async`, and combines the
  partial `RiskProfile` values with `reducer.merge`. Order of completion
  doesn't matter — that's exactly what commutativity buys you.

`make_health` wires the reducer + formula into the real-time thunk;
`make_health_parallel` wires the same reducer + formula into the parallel
thunk. Both end up behind the same `Health(compute: ...)` constructor, so
`price` can't tell (and doesn't need to) which strategy produced the result.

## 4. Decline as Data, Not an Exception

```gleam
pub type DeclineReason {
  RiskTooHigh(score: Float)
}
```

`health_premium` computes a `raw_loading` score from the folded
`RiskProfile` (chronic conditions, cumulative severity, recent claims). If
that score exceeds `decline_score`, the function returns
`Error(RiskTooHigh(score))` instead of a price. Otherwise the loading is
capped at `loading_cap` and applied on top of the age/sex/plan-tier base
rate. This keeps "we won't insure this" a normal, typed outcome that callers
must handle via `case`, rather than a crash or a sentinel price.

## 5. OTP Worker Pool (`worker_pool.gleam`)

`insurance.gleam` is pure — it has no idea a process pool exists. The pool is
a separate concern layered on top, built from real OTP primitives
(`gleam_otp`, `gleam_erlang`), and it reuses the exact same `Reducer` from
`insurance.gleam` to fold whichever `RecordStream` jobs it's handed:

- **Persistent workers, not one-process-per-job.** Each worker is a
  long-lived actor that receives `Assign(id, job, coord)` messages and stays
  alive between jobs — this is what makes idle-reaping meaningful.
- **Elastic auto-scaling.** `target_workers` computes a demand figure
  (`queue length + busy count`) and clamps it between `min_workers` and
  `max_workers`, with hysteresis from `high_watermark`/`low_watermark` so the
  pool doesn't thrash at the boundary.
- **Crash-safety via monitor + requeue.** The coordinator monitors every
  worker (`process.selecting_process_down`). If a worker dies mid-job, its
  `WorkerFailed` message triggers `requeue_failed`, which puts the job back
  on the queue and removes the dead worker — no job is silently lost.
  (Part **a** in the source comments.)
- **Idle reaping via tick.** A recurring `Tick` message (rescheduled with
  `process.send_after`) increments an `idle_ticks` counter on every idle
  worker; once a worker has been idle for `idle_reap_ticks` consecutive
  ticks, it's stopped — but never below `min_workers`. This is real
  scale-down, not just scale-up. (Part **b**.)
- **Named registry + supervision.** The coordinator registers itself under a
  fixed name (`insurance_fold_pool`) so it stays discoverable across a
  supervisor restart, and `start_supervised` wraps it in a one-child
  `supervisor` for restart-on-crash.

The pure logic (`target_workers`, `take_idle`, `reap_loop`, `requeue_failed`,
`clamp`) is written and testable independent of any OTP call — the source
comments mark every line that depends on a specific `gleam_otp`/`gleam_erlang`
API version with `[OTP]`, since those primitives are the part most likely to
break across dependency upgrades.

## 6. File Structure

```
pool/
├── gleam.toml
└── src/
    ├── insurance.gleam     # pure core: types, dispatch, formulas, streaming fold, demo
    └── worker_pool.gleam   # OTP layer: coordinator/worker actors, auto-scale, supervisor, demo
```

## 7. Performance Characteristics

| Concern | Mechanism |
|---|---|
| Memory | Health history is a pull-based stream; folded incrementally, never materialized as a full list |
| CPU (single job) | `fold_stream` is a straightforward tail-recursive walk over chunks |
| CPU (many jobs) | Worker pool bounds concurrency at `max_workers`; demand above `high_watermark` scales up, demand at/below `low_watermark` scales back down |
| Fault tolerance | Dead workers are detected via `monitor`/`Down`; in-flight job is requeued, not dropped |
| Idle cost | Workers idle past `idle_reap_ticks` are stopped, down to `min_workers` |
| Underwriting risk | Handled as `Result`/`Error(RiskTooHigh)`, not a crash or an unbounded price |

## 8. Build & Run

Pinned versions (see `gleam.toml`): Gleam compiler 1.4.1, Erlang/OTP 25,
`gleam_otp` 0.13.0 (old `start_spec`/`Spec`/`Ready` actor API — upgrading to
`gleam_otp` 1.0+ changes this to `actor.new`/`on_message` and would require
updating `worker_pool.gleam`).

```sh
gleam run
```

`insurance.gleam`'s `main` demonstrates pricing for Auto/Travel, a real-time
health fold, a parallel health fold, and a high-risk decline case.
`worker_pool.gleam`'s `main` starts a coordinator, submits 6 jobs against a
pool capped at 4 workers, prints the merged `RiskProfile`, then sleeps long
enough to show the pool reaping back down to `min_workers`.
