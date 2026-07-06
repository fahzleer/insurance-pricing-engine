//// insurance/app
////
//// Assembles the hardened supervision tree + web server + a full demo of every mechanism
////
//// Two ways to start:
////   start            : in-memory store (runs immediately, no DB needed) — demo/test
////   start_production : connects a real Postgres (pog pool) into resolver.Store
////
//// Tree (production):
////   main
////     └── static_supervisor (OneForOne)
////           ├── pog pool (named)     ← DB connections (must come before the gate)
////           ├── circuit_breaker (named)
////           ├── factory_supervisor (workers, Temporary, named)
////           └── gate (named)
////   + mist web server (separate process) serving /metrics

import gleam/erlang/process.{type Subject}
import gleam/int
import gleam/io
import gleam/list
import gleam/otp/actor.{type StartError}
import gleam/otp/factory_supervisor as factory
import gleam/otp/static_supervisor as supervisor
import gleam/otp/supervision
import pog
import insurance
import insurance/circuit_breaker
import insurance/health_pool as pool
import insurance/health_worker as worker
import insurance/metrics
import insurance/protocol.{type FactoryName, type GateMsg, GateConfig}
import insurance/resolver
import insurance/store_postgres
import insurance/types.{
  type PriceError, type QuoteResult, Car, CarInput, Class1, Corrupt,
  Emr, Female, Health, HealthRef, HotSummary, Male, NotFound, Overloaded,
  Pending, PerTrip, Ready, ResolveFailed, Schengen, SourceCircuitOpen,
  SourceUnavailable, SpawnFailed, Timeout, Travel, TravelInput, WorkerCrashed,
  baht, money_to_string,
}
import insurance/web

const breaker_config = circuit_breaker.Config(failure_threshold: 3, cooldown_ms: 1000)

// ── in-memory startup (demo/test — no DB needed) ─────────────────────────

pub fn start(
  max_in_flight: Int,
  max_queue: Int,
  deadline_ms: Int,
) -> Result(Subject(GateMsg), StartError) {
  let breaker_name = process.new_name("cb")
  let factory_name: FactoryName = process.new_name("hp_worker_factory")
  let gate_name = process.new_name("hp_gate")

  let resolver_fn =
    resolver.make_resolver(
      process.named_subject(breaker_name),
      resolver.in_memory_store(),
      100,
    )

  let started =
    supervisor.new(supervisor.OneForOne)
    |> supervisor.add(circuit_breaker.supervised(breaker_name, breaker_config))
    |> supervisor.add(worker_factory(factory_name))
    |> supervisor.add(gate_spec(
      gate_name,
      factory_name,
      resolver_fn,
      max_in_flight,
      max_queue,
      deadline_ms,
    ))
    |> supervisor.start

  case started {
    Ok(_) -> Ok(process.named_subject(gate_name))
    Error(e) -> Error(e)
  }
}

// ── production startup (connects a real Postgres via pog) ─────────────────

pub fn start_production(
  db_host: String,
  db_name: String,
  max_in_flight: Int,
  max_queue: Int,
  deadline_ms: Int,
) -> Result(Subject(GateMsg), StartError) {
  let pool_name = process.new_name("db_pool")
  let breaker_name = process.new_name("cb")
  let factory_name: FactoryName = process.new_name("hp_worker_factory")
  let gate_name = process.new_name("hp_gate")

  // pog pool — pool_size ≥ max_in_flight so workers don't fight over connections and bottleneck
  let pool_child =
    pog.default_config(pool_name)
    |> pog.host(db_host)
    |> pog.database(db_name)
    |> pog.pool_size(max_in_flight + 2)
    |> pog.supervised

  // a real Postgres-backed Store → resolver (breaker + cursor fold unchanged)
  let resolver_fn =
    resolver.make_resolver(
      process.named_subject(breaker_name),
      store_postgres.store(pog.named_connection(pool_name)),
      100,
    )

  // the pog pool must come before the gate (a sibling that will use the DB)
  let started =
    supervisor.new(supervisor.OneForOne)
    |> supervisor.add(pool_child)
    |> supervisor.add(circuit_breaker.supervised(breaker_name, breaker_config))
    |> supervisor.add(worker_factory(factory_name))
    |> supervisor.add(gate_spec(
      gate_name,
      factory_name,
      resolver_fn,
      max_in_flight,
      max_queue,
      deadline_ms,
    ))
    |> supervisor.start

  case started {
    Ok(_) -> Ok(process.named_subject(gate_name))
    Error(e) -> Error(e)
  }
}

// child spec for the factory (one-shot worker → Temporary, no respawn)
fn worker_factory(name: FactoryName) {
  factory.worker_child(worker.start)
  |> factory.named(name)
  |> factory.restart_strategy(supervision.Temporary)
  |> factory.supervised
}

// child spec for the gate
fn gate_spec(
  gate_name: process.Name(GateMsg),
  factory_name: FactoryName,
  resolver_fn: resolver.Resolver,
  max_in_flight: Int,
  max_queue: Int,
  deadline_ms: Int,
) {
  pool.supervised(
    gate_name,
    GateConfig(
      factory_name: factory_name,
      resolver: resolver_fn,
      max_in_flight: max_in_flight,
      max_queue: max_queue,
      deadline_ms: deadline_ms,
    ),
  )
}

// ── demo (in-memory) + a live web server ─────────────────────────────────────

pub fn main() {
  let assert Ok(gate) = start(4, 10, 800)

  // expose /metrics so it can really be scraped while the demo runs
  let assert Ok(_) = web.start(gate, 8080)
  io.println("metrics live → http://localhost:8080/metrics  (health → /health)\n")

  io.println("── SYNC (Car/Travel return immediately, never touch the pool) ──")
  io.println(line(
    "Car   ",
    insurance.price(
      gate,
      Car(CarInput("Toyota", "Corolla Altis", 4, baht(600_000), Class1, 2)),
      1000,
    ),
  ))
  io.println(line(
    "Car   ",
    insurance.price(
      gate,
      Car(CarInput("Ferrari", "Roma", 1, baht(15_000_000), Class1, 1)),
      1000,
    ),
  ))
  io.println(line(
    "Travel",
    insurance.price(gate, Travel(TravelInput(Schengen, 10, 2, PerTrip)), 1000),
  ))

  io.println("\n── BURST of 30 health jobs (max_in_flight=4, max_queue=10) ──")
  io.println("Expected: ~14 succeed (4 in-flight + 10 queued), the rest Overloaded")
  burst(gate, 30)

  io.println("\n── CRASH-SAFETY (worker panic → WorkerCrashed, no slot leak) ──")
  io.println(line(
    "Crash ",
    insurance.price(
      gate,
      Health(HealthRef("crashme", Emr("h"), HotSummary(40, Male, 2, []))),
      3000,
    ),
  ))

  io.println("\n── DEADLINE (resolve exceeds 800ms → kill + Timeout) ──")
  io.println(line(
    "Slow  ",
    insurance.price(
      gate,
      Health(HealthRef("slow", Emr("h"), HotSummary(40, Male, 2, []))),
      3000,
    ),
  ))

  io.println("\n── CIRCUIT BREAKER (source down → after 3 fails, circuit opens fail-fast) ──")
  int.range(from: 1, to: 7, with: [], run: list.prepend)
  |> list.reverse
  |> list.each(fn(_) {
    io.println(line(
      "Src   ",
      insurance.price(
        gate,
        Health(HealthRef("unavailable", Emr("down"), HotSummary(40, Male, 2, []))),
        2000,
      ),
    ))
  })

  io.println("\n── METRICS snapshot ──")
  io.println(metrics.render_human(insurance.metrics(gate)))
  io.println("\n(server is still running — try `curl localhost:8080/metrics`)")

  process.sleep_forever()
}

fn burst(gate: Subject(GateMsg), n: Int) -> Nil {
  let handles =
    int.range(from: 1, to: n + 1, with: [], run: list.prepend)
    |> list.reverse
    |> list.map(fn(i) {
      insurance.price_async(
        gate,
        Health(HealthRef(
          "B-" <> int.to_string(i),
          Emr("h" <> int.to_string(i)),
          HotSummary(30 + i % 40, Female, 1 + i % 3, []),
        )),
      )
    })

  let #(ok, shed) =
    list.fold(handles, #(0, 0), fn(acc, a) {
      let #(o, s) = acc
      case a {
        Ready(_) -> #(o + 1, s)
        Pending(p) ->
          case insurance.await(p, 5000) {
            Ok(_) -> #(o + 1, s)
            Error(_) -> #(o, s + 1)
          }
      }
    })

  io.println(
    "Result: succeeded "
    <> int.to_string(ok)
    <> " | Overloaded/failed "
    <> int.to_string(shed),
  )
}

fn line(label: String, r: Result(QuoteResult, PriceError)) -> String {
  case r {
    Ok(q) ->
      label
      <> " → premium "
      <> money_to_string(q.premium)
      <> " | sum insured "
      <> money_to_string(q.sum_insured)
      <> " | "
      <> q.coverage_summary
    Error(e) -> label <> " → ERROR " <> error_to_string(e)
  }
}

fn error_to_string(e: PriceError) -> String {
  case e {
    Overloaded -> "Overloaded (backpressure)"
    SpawnFailed -> "SpawnFailed"
    Timeout -> "Timeout (deadline exceeded)"
    WorkerCrashed -> "WorkerCrashed (monitored → slot freed)"
    ResolveFailed(NotFound) -> "ResolveFailed: NotFound"
    ResolveFailed(SourceUnavailable) -> "ResolveFailed: SourceUnavailable"
    ResolveFailed(Corrupt) -> "ResolveFailed: Corrupt"
    ResolveFailed(SourceCircuitOpen) -> "ResolveFailed: CircuitOpen (fail-fast)"
  }
}
