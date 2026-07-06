//// insurance/health_pool
////
//// gate = the pool manager — fully hardened version:
////  1) BACKPRESSURE  : bounded queue → beyond the queue, reply Overloaded
////  2) concurrency cap: controls Mem/CPU/IO + number of workers alive at once
////  3) DYNAMIC SCALING: one-shot workers spawn on demand (grow/shrink on their own)
////  4) CRASH-SAFE    : monitors every worker → death = slot released + reply WorkerCrashed
////  5) DEADLINE      : each job has a timer → past the time limit, kill + reply Timeout (prevents hangs/leaks)
////  6) METRICS       : counts accepted/completed/crashed/timed_out/shed + gauges
////
//// self-subject comes from the initialiser (no SetSelf needed); the gate itself is supervised by name

import gleam/dict.{type Dict}
import gleam/erlang/process.{
  type Down, type Monitor, type Pid, type Subject, type Timer, ProcessDown,
}
import gleam/int
import gleam/list
import gleam/otp/actor.{type StartError, type Started}
import gleam/otp/factory_supervisor as factory
import gleam/otp/supervision.{type ChildSpecification}
import insurance/metrics.{type Snapshot, Snapshot}
import insurance/protocol.{
  type GateConfig, type GateMsg, GetMetrics, JobTimeout, MonitorDown, Submit,
  WorkerArg, WorkerDone,
}
import insurance/types.{
  type HealthRef, type PriceError, type QuoteResult, Overloaded, SpawnFailed,
  Timeout, WorkerCrashed,
}

type Job {
  Job(ref: HealthRef, reply: Subject(Result(QuoteResult, PriceError)))
}

type InFlight {
  InFlight(
    pid: Pid,
    monitor: Monitor,
    reply: Subject(Result(QuoteResult, PriceError)),
    timer: Timer,
  )
}

type State {
  State(
    config: GateConfig,
    self: Subject(GateMsg),
    jobs: Dict(Int, InFlight),
    queue: List(Job),
    next_id: Int,
    accepted: Int,
    completed: Int,
    crashed: Int,
    timed_out: Int,
    shed: Int,
    peak_in_flight: Int,
    peak_queue: Int,
  )
}

// ── lifecycle ────────────────────────────────────────────────────────────────

pub fn supervised(
  name: process.Name(GateMsg),
  config: GateConfig,
) -> ChildSpecification(Subject(GateMsg)) {
  supervision.worker(fn() { start(name, config) })
}

pub fn start(
  name: process.Name(GateMsg),
  config: GateConfig,
) -> Result(Started(Subject(GateMsg)), StartError) {
  actor.new_with_initialiser(1000, fn(self) {
    // selector: normal gate messages + Down of every worker (set up once)
    let selector =
      process.new_selector()
      |> process.select(self)
      |> process.select_monitors(MonitorDown)
    let state =
      State(
        config: config,
        self: self,
        jobs: dict.new(),
        queue: [],
        next_id: 1,
        accepted: 0,
        completed: 0,
        crashed: 0,
        timed_out: 0,
        shed: 0,
        peak_in_flight: 0,
        peak_queue: 0,
      )
    Ok(
      actor.initialised(state)
      |> actor.selecting(selector)
      |> actor.returning(self),
    )
  })
  |> actor.named(name)
  |> actor.on_message(handle)
  |> actor.start
}

fn handle(state: State, msg: GateMsg) -> actor.Next(State, GateMsg) {
  case msg {
    Submit(ref, reply) -> on_submit(state, ref, reply)
    WorkerDone(id) -> on_worker_done(state, id)
    JobTimeout(id) -> on_job_timeout(state, id)
    MonitorDown(down) -> on_monitor_down(state, down)
    GetMetrics(reply) -> {
      process.send(reply, snapshot(state))
      actor.continue(state)
    }
  }
}

// ── accept a job ──────────────────────────────────────────────────────────────

fn on_submit(
  state: State,
  ref: HealthRef,
  reply: Subject(Result(QuoteResult, PriceError)),
) -> actor.Next(State, GateMsg) {
  case dict.size(state.jobs) < state.config.max_in_flight {
    // slot available → spawn (scale-up)
    True ->
      case try_spawn(state, ref, reply) {
        Ok(next) ->
          actor.continue(bump_peaks(State(..next, accepted: next.accepted + 1)))
        Error(next) -> actor.continue(next)
      }
    // slot full → queue it, or shed
    False ->
      case list.length(state.queue) < state.config.max_queue {
        True ->
          actor.continue(
            bump_peaks(
              State(
                ..state,
                queue: list.append(state.queue, [Job(ref, reply)]),
                accepted: state.accepted + 1,
              ),
            ),
          )
        False -> {
          process.send(reply, Error(Overloaded))
          actor.continue(State(..state, shed: state.shed + 1))
        }
      }
  }
}

// spawn worker + monitor + set the deadline. Ok = added to jobs, Error = spawn failed
fn try_spawn(
  state: State,
  ref: HealthRef,
  reply: Subject(Result(QuoteResult, PriceError)),
) -> Result(State, State) {
  let sup = factory.get_by_name(state.config.factory_name)
  let id = state.next_id
  let arg =
    WorkerArg(
      resolver: state.config.resolver,
      ref: ref,
      reply: reply,
      gate: state.self,
      job_id: id,
    )
  case factory.start_child(sup, arg) {
    Ok(started) -> {
      let mon = process.monitor(started.pid)
      let timer =
        process.send_after(state.self, state.config.deadline_ms, JobTimeout(id))
      let inf =
        InFlight(pid: started.pid, monitor: mon, reply: reply, timer: timer)
      Ok(State(..state, jobs: dict.insert(state.jobs, id, inf), next_id: id + 1))
    }
    Error(_) -> {
      process.send(reply, Error(SpawnFailed))
      Error(state)
    }
  }
}

// ── worker finished normally ──────────────────────────────────────────────────

fn on_worker_done(state: State, id: Int) -> actor.Next(State, GateMsg) {
  case dict.get(state.jobs, id) {
    Ok(inf) -> {
      // release the monitor + cancel the deadline (the worker already replied to the customer)
      process.demonitor_process(inf.monitor)
      let _ = process.cancel_timer(inf.timer)
      let s =
        State(
          ..state,
          jobs: dict.delete(state.jobs, id),
          completed: state.completed + 1,
        )
      actor.continue(dispatch_next(s))
    }
    Error(Nil) -> actor.continue(state)
  }
}

// ── job exceeded the deadline → kill + Timeout ────────────────────────────────

fn on_job_timeout(state: State, id: Int) -> actor.Next(State, GateMsg) {
  case dict.get(state.jobs, id) {
    Ok(inf) -> {
      process.kill(inf.pid)
      process.demonitor_process(inf.monitor)
      process.send(inf.reply, Error(Timeout))
      let s =
        State(
          ..state,
          jobs: dict.delete(state.jobs, id),
          timed_out: state.timed_out + 1,
        )
      actor.continue(dispatch_next(s))
    }
    Error(Nil) -> actor.continue(state)
  }
}

// ── worker died mid-flight (crash) → release the slot + WorkerCrashed ─────────

fn on_monitor_down(state: State, down: Down) -> actor.Next(State, GateMsg) {
  case down {
    // normal exit = the worker finished after already sending WorkerDone → not a crash, ignore
    ProcessDown(_, _, process.Normal) -> actor.continue(state)
    ProcessDown(_, pid, _) ->
      case find_by_pid(state.jobs, pid) {
        Ok(#(id, inf)) -> {
          let _ = process.cancel_timer(inf.timer)
          process.send(inf.reply, Error(WorkerCrashed))
          let s =
            State(
              ..state,
              jobs: dict.delete(state.jobs, id),
              crashed: state.crashed + 1,
            )
          actor.continue(dispatch_next(s))
        }
        // not found = already handled (WorkerDone/JobTimeout) → ignore
        Error(Nil) -> actor.continue(state)
      }
    _ -> actor.continue(state)
  }
}

// ── after releasing a slot: pull the next job from the queue and spawn (drain the queue) ──

fn dispatch_next(state: State) -> State {
  case dict.size(state.jobs) < state.config.max_in_flight, state.queue {
    True, [Job(ref, reply), ..rest] ->
      case try_spawn(State(..state, queue: rest), ref, reply) {
        Ok(s) -> s
        Error(s) -> s
      }
    _, _ -> state
  }
}

// ── utilities ────────────────────────────────────────────────────────────────

fn find_by_pid(
  jobs: Dict(Int, InFlight),
  pid: Pid,
) -> Result(#(Int, InFlight), Nil) {
  dict.to_list(jobs)
  |> list.find(fn(entry) {
    let #(_, inf) = entry
    inf.pid == pid
  })
}

fn bump_peaks(state: State) -> State {
  State(
    ..state,
    peak_in_flight: int.max(state.peak_in_flight, dict.size(state.jobs)),
    peak_queue: int.max(state.peak_queue, list.length(state.queue)),
  )
}

fn snapshot(state: State) -> Snapshot {
  Snapshot(
    accepted: state.accepted,
    completed: state.completed,
    crashed: state.crashed,
    timed_out: state.timed_out,
    shed: state.shed,
    in_flight: dict.size(state.jobs),
    queue_len: list.length(state.queue),
    peak_in_flight: state.peak_in_flight,
    peak_queue: state.peak_queue,
  )
}

/// Fetch a metric snapshot from the gate (for the /metrics endpoint or debugging)
pub fn metrics(gate: Subject(GateMsg)) -> Snapshot {
  let reply = process.new_subject()
  process.send(gate, GetMetrics(reply))
  case process.receive(reply, 1000) {
    Ok(s) -> s
    Error(Nil) -> metrics.zero()
  }
}
