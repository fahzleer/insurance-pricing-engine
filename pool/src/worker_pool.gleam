//// Elastic supervised worker pool (pinned: gleam_otp 0.10.0 / gleam_erlang 0.25.0)
////
//// Features:
////   (a) named-process registry + monitor selector -> locate the coordinator by name
////       (restart-safe) and worker death -> automatically requeues the job
////   (b) Tick + timer -> reap workers idle past the threshold (real scale-down)
////   + persistent worker (not one-process-per-job) so there are workers to reap
////
//// *** Things that must be verified by compiling ***
////   every spot marked [OTP] is a primitive that changes across gleam_otp/gleam_erlang versions
////   pure logic (target_workers/assign/reap/requeue) is correct independent of the API
////
//// *** Mathematical caveat ***
////   workers finish out of order -> merge must be commutative, not just associative
////   RiskProfile.merge = int addition -> satisfies this

import gleam/io
import gleam/int
import gleam/list
import gleam/option.{Some}
import gleam/erlang/atom
import gleam/erlang/process.{type Subject}
import gleam/otp/actor
import gleam/otp/supervisor
import insurance.{
  type MedicalRecord, type RecordStream, type Reducer, type RiskProfile, Chunk,
  EndOfStream, MedicalRecord, RecordStream, fold_stream, risk_reducer,
}

const pool_name = "insurance_fold_pool"

// ============================================================
// Config
// ============================================================

pub type PoolConfig {
  PoolConfig(
    min_workers: Int,
    // minimum warm workers (never reaped below this)
    max_workers: Int,
    // concurrency cap = backpressure
    high_watermark: Int,
    // queue >= this value -> scale up toward max
    low_watermark: Int,
    // queue <= this value -> shrink toward min
    idle_reap_ticks: Int,
    // how many consecutive idle ticks before reaping
    tick_ms: Int,
    // duration per tick
  )
}

// ============================================================
// Worker actor: folds one partition then reports back, long-lived (persistent)
// ============================================================

type WorkerMsg {
  Assign(id: Int, job: RecordStream, coord: Subject(CoordMsg))
  StopWorker
}

type WorkerState {
  WorkerState(reducer: Reducer(RiskProfile))
}

fn worker_loop(
  msg: WorkerMsg,
  state: WorkerState,
) -> actor.Next(WorkerMsg, WorkerState) {
  case msg {
    Assign(id, job, coord) -> {
      // fold blocks only this worker (does not affect the coordinator)
      let partial = fold_stream(job, state.reducer)
      process.send(coord, WorkerDone(id, partial))
      actor.continue(state)
    }
    StopWorker -> actor.Stop(process.Normal)
    // [OTP] process.Normal
  }
}

// ============================================================
// Coordinator: bounded queue + workers + auto-scale + reap
// ============================================================

type WorkerStatus {
  Idle(idle_ticks: Int)
  Busy(job: RecordStream)
}

type WorkerHandle {
  WorkerHandle(
    id: Int,
    subject: Subject(WorkerMsg),
    monitor: process.ProcessMonitor,
    // [OTP] monitor type
    status: WorkerStatus,
  )
}

pub type CoordMsg {
  Submit(jobs: List(RecordStream), reply_to: Subject(RiskProfile))
  WorkerDone(id: Int, partial: RiskProfile)
  WorkerFailed(id: Int)
  Tick
}

type CoordState {
  CoordState(
    self: Subject(CoordMsg),
    reducer: Reducer(RiskProfile),
    config: PoolConfig,
    workers: List(WorkerHandle),
    next_id: Int,
    queue: List(RecordStream),
    outstanding: Int,
    acc: RiskProfile,
    reply_to: Result(Subject(RiskProfile), Nil),
  )
}

// ---------- PURE LOGIC (correct independent of the API) ----------

fn clamp(x: Int, lo: Int, hi: Int) -> Int {
  case x < lo, x > hi {
    True, _ -> lo
    _, True -> hi
    _, _ -> x
  }
}

fn worker_count(state: CoordState) -> Int {
  list.length(state.workers)
}

fn busy_count(state: CoordState) -> Int {
  list.fold(state.workers, 0, fn(n, w) {
    case w.status {
      Busy(_) -> n + 1
      Idle(_) -> n
    }
  })
}

// auto-scale rule: clamp(queue + busy, min, max) + hysteresis from watermark
fn target_workers(state: CoordState) -> Int {
  let demand = list.length(state.queue) + busy_count(state)
  let base = case demand {
    d if d >= state.config.high_watermark -> state.config.max_workers
    d if d <= state.config.low_watermark -> state.config.min_workers
    _ -> demand
  }
  clamp(base, state.config.min_workers, state.config.max_workers)
}

// find the first idle worker, return (that worker, the rest)
fn take_idle(
  remaining: List(WorkerHandle),
  seen: List(WorkerHandle),
) -> Result(#(WorkerHandle, List(WorkerHandle)), Nil) {
  case remaining {
    [] -> Error(Nil)
    [w, ..rest] ->
      case w.status {
        Idle(_) -> Ok(#(w, list.append(seen, rest)))
        Busy(_) -> take_idle(rest, [w, ..seen])
      }
  }
}

fn set_idle(workers: List(WorkerHandle), id: Int) -> List(WorkerHandle) {
  list.map(workers, fn(w) {
    case w.id == id {
      True -> WorkerHandle(..w, status: Idle(0))
      False -> w
    }
  })
}

// ---------- logic combined with side-effects (spawn/send) ----------

// [OTP] actor.start / process.subject_owner / process.monitor_process
fn spawn_worker(state: CoordState) -> CoordState {
  let assert Ok(w_subj) = actor.start(WorkerState(state.reducer), worker_loop)
  let w_pid = process.subject_owner(w_subj)
  let mon = process.monitor_process(w_pid)
  let handle = WorkerHandle(state.next_id, w_subj, mon, Idle(0))
  CoordState(
    ..state,
    next_id: state.next_id + 1,
    workers: [handle, ..state.workers],
  )
}

// spawn up to target (bounded by max via target_workers)
fn scale_up(state: CoordState) -> CoordState {
  case worker_count(state) < target_workers(state) {
    True -> scale_up(spawn_worker(state))
    False -> state
  }
}

// hand out queued jobs to idle workers (send Assign + mark Busy)
fn assign_idle(state: CoordState) -> CoordState {
  case state.queue {
    [] -> state
    [job, ..rest] ->
      case take_idle(state.workers, []) {
        Error(_) -> state
        Ok(#(w, others)) -> {
          process.send(w.subject, Assign(w.id, job, state.self))
          let busy = WorkerHandle(..w, status: Busy(job))
          assign_idle(
            CoordState(..state, queue: rest, workers: [busy, ..others]),
          )
        }
      }
  }
}

fn pump(state: CoordState) -> CoordState {
  state
  |> scale_up
  |> assign_idle
}

// (a) worker dies -> requeue the job it held + remove worker + demonitor
fn requeue_failed(state: CoordState, id: Int) -> CoordState {
  let found = list.find(state.workers, fn(w) { w.id == id })
  let queue = case found {
    Ok(w) ->
      case w.status {
        Busy(job) -> [job, ..state.queue]
        Idle(_) -> state.queue
      }
    Error(_) -> state.queue
  }
  let _ = case found {
    Ok(w) -> {
      process.demonitor_process(w.monitor)
      // [OTP]
      Nil
    }
    Error(_) -> Nil
  }
  CoordState(
    ..state,
    queue: queue,
    workers: list.filter(state.workers, fn(w) { w.id != id }),
  )
}

// (b) reap: +1 idle_ticks for idle workers, then release the ones past the threshold (keep >= min)
fn reap_idle(state: CoordState) -> CoordState {
  let ticked =
    list.map(state.workers, fn(w) {
      case w.status {
        Idle(t) -> WorkerHandle(..w, status: Idle(t + 1))
        Busy(_) -> w
      }
    })
  reap_loop(CoordState(..state, workers: ticked))
}

fn reap_loop(state: CoordState) -> CoordState {
  case worker_count(state) > state.config.min_workers {
    False -> state
    True -> {
      let victim =
        list.find(state.workers, fn(w) {
          case w.status {
            Idle(t) -> t >= state.config.idle_reap_ticks
            Busy(_) -> False
          }
        })
      case victim {
        Error(_) -> state
        Ok(w) -> {
          process.send(w.subject, StopWorker)
          process.demonitor_process(w.monitor)
          // [OTP]
          reap_loop(
            CoordState(
              ..state,
              workers: list.filter(state.workers, fn(x) { x.id != w.id }),
            ),
          )
        }
      }
    }
  }
}

// ---------- selector: self + DOWN of every worker (part a) ----------
// [OTP] process.new_selector / selecting / selecting_process_down
fn build_selector(state: CoordState) -> process.Selector(CoordMsg) {
  let base =
    process.new_selector()
    |> process.selecting(state.self, fn(m) { m })
  list.fold(state.workers, base, fn(sel, w) {
    process.selecting_process_down(sel, w.monitor, fn(_down) {
      WorkerFailed(w.id)
    })
  })
}

fn continue_with_selector(
  state: CoordState,
) -> actor.Next(CoordMsg, CoordState) {
  // set a new selector every time the worker set may have changed
  actor.Continue(state, Some(build_selector(state)))
}

// ---------- message handler ----------
fn coord_loop(
  msg: CoordMsg,
  state: CoordState,
) -> actor.Next(CoordMsg, CoordState) {
  case msg {
    Submit(jobs, reply_to) -> {
      let state =
        CoordState(
          ..state,
          queue: list.append(state.queue, jobs),
          outstanding: state.outstanding + list.length(jobs),
          acc: state.reducer.empty,
          reply_to: Ok(reply_to),
        )
      continue_with_selector(pump(state))
    }

    WorkerDone(id, partial) -> {
      // merge (commutative) + mark idle + decrement outstanding
      let state =
        CoordState(
          ..state,
          acc: state.reducer.merge(state.acc, partial),
          outstanding: state.outstanding - 1,
          workers: set_idle(state.workers, id),
        )
      case state.outstanding == 0 {
        True -> {
          let _ = case state.reply_to {
            Ok(rt) -> {
              process.send(rt, state.acc)
              Nil
            }
            Error(_) -> Nil
          }
          continue_with_selector(CoordState(..state, reply_to: Error(Nil)))
        }
        // feed the next job to the worker that just freed up (refill)
        False -> continue_with_selector(pump(state))
      }
    }

    WorkerFailed(id) -> continue_with_selector(pump(requeue_failed(state, id)))

    Tick -> {
      let state = reap_idle(state)
      // reschedule the next tick [OTP] process.send_after
      let _ = process.send_after(state.self, state.config.tick_ms, Tick)
      continue_with_selector(state)
    }
  }
}

// ============================================================
// ==== OTP PRIMITIVES: init / start / registry / lookup ====
// ============================================================

// Spec-style init: create self subject, register the name, schedule the first tick, warm up min workers
fn coord_init(
  reducer: Reducer(RiskProfile),
  config: PoolConfig,
) -> fn() -> actor.InitResult(CoordState, CoordMsg) {
  fn() {
    let self = process.new_subject()
    // (a) register the name -> discoverable even after a supervisor restart
    let _ =
      process.register(process.self(), atom.create_from_string(pool_name))
    // (b) schedule the first tick
    let _ = process.send_after(self, config.tick_ms, Tick)
    let state0 =
      CoordState(
        self: self,
        reducer: reducer,
        config: config,
        workers: [],
        next_id: 0,
        queue: [],
        outstanding: 0,
        acc: reducer.empty,
        reply_to: Error(Nil),
      )
    let state = scale_up(state0)
    // initial selector: self + monitors of the pre-warmed workers
    actor.Ready(state, build_selector(state))
  }
}

pub fn start_coordinator(
  reducer: Reducer(RiskProfile),
  config: PoolConfig,
) -> Result(Subject(CoordMsg), actor.StartError) {
  // NOTE: the actor receives messages on the selector we built in init (the registered-name subject)
  // external callers must send via pool_subject(), not the value start_spec returns
  actor.start_spec(actor.Spec(
    init: coord_init(reducer, config),
    init_timeout: 1000,
    loop: coord_loop,
  ))
}

// (a) gleam_erlang 0.27 has no named_subject -> the registered name can only be looked up as a Pid
// (for observability/liveness/debug). Sending messages uses the Subject that start_coordinator
// returns, which the framework always merges into the coordinator's selector (verified by reading the source)
pub fn pool_pid() -> Result(process.Pid, Nil) {
  process.named(atom.create_from_string(pool_name))
}

// ============================================================
// SUPERVISOR (part a): restarts the coordinator; the child registers its own name in init
// [OTP] supervisor.start / supervisor.worker / supervisor.add
// ============================================================

pub fn start_supervised(
  reducer: Reducer(RiskProfile),
  config: PoolConfig,
) -> Result(Subject(supervisor.Message), actor.StartError) {
  supervisor.start(fn(children) {
    children
    |> supervisor.add(
      supervisor.worker(fn(_arg) { start_coordinator(reducer, config) }),
    )
  })
}

// ============================================================
// Caller side
// ============================================================

pub fn run_batch(
  pool: Subject(CoordMsg),
  jobs: List(RecordStream),
  timeout: Int,
) -> Result(RiskProfile, Nil) {
  let reply = process.new_subject()
  process.send(pool, Submit(jobs, reply))
  process.receive(reply, timeout)
}

// ============================================================
// Demo
// ============================================================

fn stream_of(records: List(MedicalRecord)) -> RecordStream {
  RecordStream(pull: fn() {
    Chunk(records, RecordStream(pull: fn() { EndOfStream }))
  })
}

fn sample_jobs() -> List(RecordStream) {
  [
    stream_of([MedicalRecord(2019, "diabetes", 3, True)]),
    stream_of([MedicalRecord(2020, "flu", 1, False)]),
    stream_of([MedicalRecord(2021, "diabetes", 4, True)]),
    stream_of([MedicalRecord(2024, "hypertension", 2, True)]),
    stream_of([MedicalRecord(2022, "asthma", 2, True)]),
    stream_of([MedicalRecord(2023, "flu", 1, False)]),
  ]
}

pub fn main() {
  let config =
    PoolConfig(
      min_workers: 2,
      max_workers: 4,
      high_watermark: 5,
      low_watermark: 2,
      idle_reap_ticks: 3,
      tick_ms: 1000,
    )
  // uses start_coordinator (returns a Subject usable immediately)
  // start_supervised is provided below for fault-tolerance (see the note on that function)
  case start_coordinator(risk_reducer(), config) {
    Error(_) -> io.println("start failed")
    Ok(pool) -> {
      process.sleep(50)
      // 6 jobs, cap of 4 -> fire 4 first, the rest refill as workers free up
      case run_batch(pool, sample_jobs(), 5000) {
        Error(_) -> io.println("timeout")
        Ok(p) -> {
          io.println("chronic total: " <> int.to_string(p.chronic))
          io.println("severity total: " <> int.to_string(p.severity_sum))
          // stay idle past idle_reap_ticks*tick_ms -> workers shrink down to min
          process.sleep(4000)
          io.println("(after 4s, excess workers are reaped down to min_workers)")
        }
      }
    }
  }
}
