//// insurance (facade)
////
//// Public API: price / price_async / await + metrics
//// Combines pure dispatch with the pool; avoids process.call (panics on timeout)

import gleam/erlang/process.{type Subject}
import insurance/dispatch
import insurance/health_pool
import insurance/metrics.{type Snapshot}
import insurance/protocol.{type GateMsg, Submit}
import insurance/types.{
  type Awaited, type PriceError, type QuoteRequest, type QuoteResult, Async,
  Pending, Ready, Sync, Timeout,
}

/// Blocks until a result arrives (timeout ms). Car/Travel = immediate; Health = goes through the pool
pub fn price(
  gate: Subject(GateMsg),
  request: QuoteRequest,
  timeout_ms: Int,
) -> Result(QuoteResult, PriceError) {
  case dispatch.route(request) {
    Sync(result) -> Ok(result)
    Async(ref) -> {
      let reply = process.new_subject()
      process.send(gate, Submit(ref, reply))
      case process.receive(reply, timeout_ms) {
        Ok(res) -> res
        Error(Nil) -> Error(Timeout)
      }
    }
  }
}

/// async: returns a handle immediately (Ready/Pending). Must be awaited from the same process that called it
pub fn price_async(gate: Subject(GateMsg), request: QuoteRequest) -> Awaited {
  case dispatch.route(request) {
    Sync(result) -> Ready(result)
    Async(ref) -> {
      let reply = process.new_subject()
      process.send(gate, Submit(ref, reply))
      Pending(reply)
    }
  }
}

/// Waits for the result of a Pending handle (timeout ms)
pub fn await(
  pending: Subject(Result(QuoteResult, PriceError)),
  timeout_ms: Int,
) -> Result(QuoteResult, PriceError) {
  case process.receive(pending, timeout_ms) {
    Ok(res) -> res
    Error(Nil) -> Error(Timeout)
  }
}

/// Metric snapshot of the pool (for observability / auto-scale)
pub fn metrics(gate: Subject(GateMsg)) -> Snapshot {
  health_pool.metrics(gate)
}
