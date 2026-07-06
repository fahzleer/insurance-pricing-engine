//// insurance/circuit_breaker
////
//// A breaker per "data source" (EMR/e-Claim/insurer) — state shared across every worker
//// If a source goes down (fails past the threshold) → circuit opens → subsequent resolves
//// fail fast immediately, instead of piling up queues/hung I/O that cascades
////
//// Designed to "never be a bottleneck": only a small check/report passes through this actor;
//// the heavy data fetching still happens in parallel in the workers
////
//// Per-source state: Closed(failures) → (enough fails) Open → (past cooldown) HalfOpen
////   → (trial succeeds) Closed / (trial fails) Open ; Testing = a trial is currently in flight
////   (prevents overlapping trials)
//// cooldown uses send_after to send HalfOpenTrial back to itself (doesn't rely on a wall clock)

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Name, type Subject}
import gleam/otp/actor.{type StartError, type Started}
import gleam/otp/supervision.{type ChildSpecification}

pub type Config {
  Config(failure_threshold: Int, cooldown_ms: Int)
}

pub opaque type Msg {
  Check(source: String, reply: Subject(Bool))
  Report(source: String, ok: Bool)
  HalfOpenTrial(source: String)
}

type BreakerState {
  Closed(failures: Int)
  Open
  HalfOpen
  Testing
}

type State {
  State(self: Subject(Msg), config: Config, breakers: Dict(String, BreakerState))
}

// ── public client API (called from the resolver in a worker) ─────────────────

/// Ask permission to call the source: True = allowed (Closed/HalfOpen trial), False = circuit is open
/// fail-open: if the breaker doesn't respond within 100ms → allow (so the breaker itself never becomes a bottleneck)
pub fn check(breaker: Subject(Msg), source: String) -> Bool {
  let reply = process.new_subject()
  process.send(breaker, Check(source, reply))
  case process.receive(reply, 100) {
    Ok(v) -> v
    Error(Nil) -> True
  }
}

/// Reports the call outcome (fire-and-forget, non-blocking)
pub fn report(breaker: Subject(Msg), source: String, ok: Bool) -> Nil {
  process.send(breaker, Report(source, ok))
}

// ── lifecycle ────────────────────────────────────────────────────────────────

pub fn supervised(
  name: Name(Msg),
  config: Config,
) -> ChildSpecification(Subject(Msg)) {
  supervision.worker(fn() { start(name, config) })
}

pub fn start(
  name: Name(Msg),
  config: Config,
) -> Result(Started(Subject(Msg)), StartError) {
  actor.new_with_initialiser(1000, fn(self) {
    Ok(
      actor.initialised(State(self: self, config: config, breakers: dict.new()))
      |> actor.returning(self),
    )
  })
  |> actor.named(name)
  |> actor.on_message(handle)
  |> actor.start
}

// ── state machine ────────────────────────────────────────────────────────────

fn current(state: State, source: String) -> BreakerState {
  case dict.get(state.breakers, source) {
    Ok(s) -> s
    Error(Nil) -> Closed(0)
  }
}

fn set(state: State, source: String, s: BreakerState) -> State {
  State(..state, breakers: dict.insert(state.breakers, source, s))
}

fn open(state: State, source: String) -> State {
  // schedule a return to HalfOpen after the cooldown
  let _ = process.send_after(state.self, state.config.cooldown_ms, HalfOpenTrial(source))
  set(state, source, Open)
}

fn handle(state: State, msg: Msg) -> actor.Next(State, Msg) {
  case msg {
    Check(source, reply) ->
      case current(state, source) {
        Closed(_) -> {
          process.send(reply, True)
          actor.continue(state)
        }
        Open -> {
          process.send(reply, False)
          actor.continue(state)
        }
        HalfOpen -> {
          // allow exactly 1 trial, then lock into Testing to prevent overlapping trials
          process.send(reply, True)
          actor.continue(set(state, source, Testing))
        }
        Testing -> {
          process.send(reply, False)
          actor.continue(state)
        }
      }

    Report(source, ok) ->
      case ok {
        // success → reset to closed circuit (recover)
        True -> actor.continue(set(state, source, Closed(0)))
        False ->
          case current(state, source) {
            Testing -> actor.continue(open(state, source))
            Closed(f) ->
              case f + 1 >= state.config.failure_threshold {
                True -> actor.continue(open(state, source))
                False -> actor.continue(set(state, source, Closed(f + 1)))
              }
            _ -> actor.continue(state)
          }
      }

    HalfOpenTrial(source) ->
      case current(state, source) {
        Open -> actor.continue(set(state, source, HalfOpen))
        _ -> actor.continue(state)
      }
  }
}
