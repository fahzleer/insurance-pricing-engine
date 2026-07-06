//// insurance/metrics
////
//// Numeric snapshot from the gate for observability + "cluster"-level auto-scale
//// (building on process-level auto-scale within a node): a scaler (e.g. K8s HPA/KEDA)
//// scrapes these gauges to add/remove node count
////
//// Gauges critical to scaling: in_flight, queue_len (how saturated the pool is)
//// Counters: accepted/completed/crashed/timed_out/shed (rejection rate = load signal)

import gleam/int

pub type Snapshot {
  Snapshot(
    accepted: Int,
    completed: Int,
    crashed: Int,
    timed_out: Int,
    shed: Int,
    in_flight: Int,
    queue_len: Int,
    peak_in_flight: Int,
    peak_queue: Int,
  )
}

pub fn zero() -> Snapshot {
  Snapshot(0, 0, 0, 0, 0, 0, 0, 0, 0)
}

pub fn render_human(s: Snapshot) -> String {
  "in_flight="
  <> int.to_string(s.in_flight)
  <> " queue="
  <> int.to_string(s.queue_len)
  <> " | accepted="
  <> int.to_string(s.accepted)
  <> " completed="
  <> int.to_string(s.completed)
  <> " crashed="
  <> int.to_string(s.crashed)
  <> " timed_out="
  <> int.to_string(s.timed_out)
  <> " shed="
  <> int.to_string(s.shed)
  <> " | peak_in_flight="
  <> int.to_string(s.peak_in_flight)
  <> " peak_queue="
  <> int.to_string(s.peak_queue)
}

/// Prometheus text format (exposed by the /metrics endpoint)
pub fn render_prometheus(s: Snapshot) -> String {
  gauge("insurance_health_in_flight", "health jobs currently processing", s.in_flight)
  <> gauge("insurance_health_queue_len", "health jobs waiting in the queue", s.queue_len)
  <> counter("insurance_health_accepted_total", "jobs accepted into the system", s.accepted)
  <> counter("insurance_health_completed_total", "jobs completed", s.completed)
  <> counter("insurance_health_crashed_total", "workers that crashed", s.crashed)
  <> counter("insurance_health_timed_out_total", "jobs that timed out", s.timed_out)
  <> counter("insurance_health_shed_total", "jobs rejected (backpressure)", s.shed)
}

fn gauge(name: String, help: String, v: Int) -> String {
  metric_lines(name, help, "gauge", v)
}

fn counter(name: String, help: String, v: Int) -> String {
  metric_lines(name, help, "counter", v)
}

fn metric_lines(name: String, help: String, kind: String, v: Int) -> String {
  "# HELP "
  <> name
  <> " "
  <> help
  <> "\n# TYPE "
  <> name
  <> " "
  <> kind
  <> "\n"
  <> name
  <> " "
  <> int.to_string(v)
  <> "\n"
}
