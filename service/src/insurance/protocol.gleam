//// insurance/protocol
////
//// Shared protocol between gate ↔ worker (kept separate to avoid a circular import)
//// Extended for hardening: JobTimeout (deadline), MonitorDown (worker crash),
//// GetMetrics (snapshot)

import gleam/erlang/process.{type Down, type Name, type Subject}
import gleam/otp/factory_supervisor.{type Message}
import insurance/metrics.{type Snapshot}
import insurance/resolver.{type Resolver}
import insurance/types.{type HealthRef, type PriceError, type QuoteResult}

// ── worker (one-shot) ────────────────────────────────────────────────────────
pub type WorkerMsg {
  Go
}

pub type WorkerArg {
  WorkerArg(
    resolver: Resolver,
    ref: HealthRef,
    /// Replies directly to the "customer" (bypassing the gate)
    reply: Subject(Result(QuoteResult, PriceError)),
    /// the gate's subject, to notify WorkerDone
    gate: Subject(GateMsg),
    job_id: Int,
  )
}

// ── gate ─────────────────────────────────────────────────────────────────────
pub type GateMsg {
  Submit(HealthRef, Subject(Result(QuoteResult, PriceError)))
  /// worker finished (whether success or failure) → release the slot
  WorkerDone(Int)
  /// job exceeded the deadline → kill + Timeout (prevents a stuck worker)
  JobTimeout(Int)
  /// worker died mid-flight (from process.monitor) → release the slot + reply WorkerCrashed
  MonitorDown(Down)
  /// request a metric snapshot
  GetMetrics(Subject(Snapshot))
}

pub type GateConfig {
  GateConfig(
    factory_name: FactoryName,
    resolver: Resolver,
    /// cap on concurrent jobs = controls CPU/Mem/IO + number of workers alive at once
    max_in_flight: Int,
    /// max queue length — beyond this is Overloaded (backpressure)
    max_queue: Int,
    /// max time per job before being killed (ms)
    deadline_ms: Int,
  )
}

/// registered name of the worker's factory supervisor
pub type FactoryName =
  Name(Message(WorkerArg, Subject(WorkerMsg)))
