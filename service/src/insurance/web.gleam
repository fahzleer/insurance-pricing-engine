//// insurance/web
////
//// HTTP endpoints for observability — for Prometheus/HPA/KEDA to scrape
////   GET /metrics  → gate numbers in Prometheus text format (cluster-level auto-scale)
////   GET /health   → simple liveness check
////
//// Context holds the gate's subject so the handler can read live metrics

import gleam/erlang/process.{type Subject}
import gleam/http.{Get}
import mist
import wisp.{type Request, type Response}
import wisp/wisp_mist
import insurance
import insurance/metrics
import insurance/protocol.{type GateMsg}

pub type Context {
  Context(gate: Subject(GateMsg))
}

/// Starts the web server (returns mist's result — main uses let assert Ok(_))
pub fn start(gate: Subject(GateMsg), port: Int) {
  wisp.configure_logger()
  let secret = wisp.random_string(64)
  let handler = handle_request(_, Context(gate))

  handler
  |> wisp_mist.handler(secret)
  |> mist.new
  |> mist.port(port)
  |> mist.start
}

pub fn handle_request(req: Request, ctx: Context) -> Response {
  use <- wisp.log_request(req)
  use <- wisp.rescue_crashes

  case wisp.path_segments(req) {
    ["metrics"] -> metrics_endpoint(req, ctx)
    ["health"] -> health_endpoint(req)
    _ -> wisp.not_found()
  }
}

fn metrics_endpoint(req: Request, ctx: Context) -> Response {
  use <- wisp.require_method(req, Get)
  // read a live snapshot from the gate, then render it as Prometheus text
  let snapshot = insurance.metrics(ctx.gate)
  wisp.ok()
  |> wisp.string_body(metrics.render_prometheus(snapshot))
}

fn health_endpoint(req: Request) -> Response {
  use <- wisp.require_method(req, Get)
  wisp.ok()
  |> wisp.string_body("ok")
}
