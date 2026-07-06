//// insurance/health_worker
////
//// worker = a one-shot actor (does one piece of work then dies) — the "effect at the edge"
//// The large health data payload is resolved + computed "only inside this worker"
//// The hot path (dispatch/gate) never sees the payload
////
//// Lifecycle:
////   start → kicks itself with Go → resolve(ref) streaming → health_price (pure)
////         → replies directly to the customer → notifies the gate to release the slot → stop (normal, not restarted)

import gleam/erlang/process
import gleam/otp/actor.{type Started, type StartError}
import insurance/pricing
import insurance/protocol.{type WorkerArg, type WorkerMsg, Go, WorkerDone}
import insurance/types.{ResolveFailed}

/// The start function the factory supervisor calls (fn(argument) -> StartResult)
pub fn start(arg: WorkerArg) -> Result(Started(process.Subject(WorkerMsg)), StartError) {
  case actor.new(arg) |> actor.on_message(handle) |> actor.start {
    Ok(started) -> {
      // kick itself to start work immediately (the actor's init shouldn't do heavy work itself)
      process.send(started.data, Go)
      Ok(started)
    }
    Error(e) -> Error(e)
  }
}

fn handle(arg: WorkerArg, _msg: WorkerMsg) -> actor.Next(WorkerArg, WorkerMsg) {
  // resolve the large payload (streaming fold → small features) then feed the pure formula
  let result = case arg.resolver(arg.ref) {
    Ok(profile) -> Ok(pricing.health_price(arg.ref, profile))
    Error(e) -> Error(ResolveFailed(e))
  }

  // reply directly to the "customer" (small result, bypassing the gate → the gate isn't a throughput bottleneck)
  process.send(arg.reply, result)

  // notify the gate to release the slot (whether success or failure), then die
  process.send(arg.gate, WorkerDone(arg.job_id))
  actor.stop()
}
