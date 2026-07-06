//// insurance/resolver
////
//// Layer 2: capability that fetches the large payload — now through a "real DB cursor"
//// (keyset/offset paging) + circuit breaker + fail-fast when the source is down
////
//// Store = a function that fetches a "page" at an offset → a real driver can be plugged in directly
//// (replace the body with SELECT ... LIMIT batch OFFSET off, or keyset, or an e-Claim API call)
//// Folding uses memory = current page + accumulator only (O(batch), not O(total))
////
//// The resolve timeout is enforced at the "gate level" (a deadline per job → kills the worker),
//// so there's no timer needed here — see health_pool

import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/string
import insurance/circuit_breaker.{type Msg as BreakerMsg}
import insurance/types.{
  type DataSource, type HealthProfile, type HealthRef, type ResolveError,
  type RiskFeatures, EClaim, Emr, HealthProfile, InsurerClaims, RiskFeatures,
  SourceCircuitOpen, SourceUnavailable,
}

// ── Store contract: one history row + one page from the cursor ──────────────

/// One "row" of health data (history/claim/vital sign) — kept small and concrete
pub type Row {
  Row(kind: String, weight: Int)
}

/// Result of fetching one page: a set of rows + whether there's more
pub type Page {
  Page(rows: List(Row), more: Bool)
}

/// Store = fetch the page at (offset, batch_size). The real driver plugs in here
pub type Store =
  fn(HealthRef, Int, Int) -> Result(Page, ResolveError)

/// Resolver contract (unchanged): reference → a small profile
pub type Resolver =
  fn(HealthRef) -> Result(HealthProfile, ResolveError)

// ── Compose the resolver = breaker + cursor-fold + report ─────────────────────

pub fn make_resolver(
  breaker: process.Subject(BreakerMsg),
  store: Store,
  batch_size: Int,
) -> Resolver {
  fn(ref: HealthRef) -> Result(HealthProfile, ResolveError) {
    let key = source_key(ref.source)
    case circuit_breaker.check(breaker, key) {
      // circuit open → fail fast without touching the source
      False -> Error(SourceCircuitOpen)
      True -> {
        let outcome = resolve_via_cursor(store, ref, batch_size)
        // report the outcome to the breaker (success = close circuit, failure = count a fail)
        circuit_breaker.report(breaker, key, is_ok(outcome))
        case outcome {
          Ok(features) -> Ok(HealthProfile(features))
          Error(e) -> Error(e)
        }
      }
    }
  }
}

fn is_ok(r: Result(a, b)) -> Bool {
  case r {
    Ok(_) -> True
    Error(_) -> False
  }
}

fn source_key(source: DataSource) -> String {
  case source {
    Emr(h) -> "emr:" <> h
    EClaim(s) -> "eclaim:" <> s
    InsurerClaims(i) -> "insurer:" <> i
  }
}

// ── cursor fold: walk page by page, collapsing down to RiskFeatures (constant memory) ─────────────

pub fn resolve_via_cursor(
  store: Store,
  ref: HealthRef,
  batch_size: Int,
) -> Result(RiskFeatures, ResolveError) {
  do_fold(store, ref, batch_size, 0, RiskFeatures(0, 0, 0))
}

fn do_fold(
  store: Store,
  ref: HealthRef,
  batch_size: Int,
  offset: Int,
  acc: RiskFeatures,
) -> Result(RiskFeatures, ResolveError) {
  case store(ref, offset, batch_size) {
    Error(e) -> Error(e)
    Ok(Page(rows, more)) -> {
      // ▼ fold this page into the accumulator, then discard the page
      let acc2 = list.fold(rows, acc, fold_row)
      case more {
        True -> do_fold(store, ref, batch_size, offset + list.length(rows), acc2)
        False -> Ok(acc2)
      }
    }
  }
}

fn fold_row(acc: RiskFeatures, row: Row) -> RiskFeatures {
  case row.kind {
    "chronic" ->
      RiskFeatures(
        acc.chronic_conditions + 1,
        acc.recent_claims,
        acc.risk_score + row.weight,
      )
    "claim" ->
      RiskFeatures(
        acc.chronic_conditions,
        acc.recent_claims + 1,
        acc.risk_score + row.weight,
      )
    _ ->
      RiskFeatures(
        acc.chronic_conditions,
        acc.recent_claims,
        acc.risk_score + row.weight,
      )
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// ADAPTER (stub): simulates a large data source via a cursor
//   - replace the body with a real driver (SQL LIMIT/OFFSET or keyset, or an e-Claim API)
//   - special ids to demonstrate hardening: "unavailable" (source down), "slow" (exceeds deadline),
//     "crashme" (panic → tests monitor/crash-safety)
// ─────────────────────────────────────────────────────────────────────────────

pub fn in_memory_store() -> Store {
  fn(ref: HealthRef, offset: Int, batch_size: Int) -> Result(Page, ResolveError) {
    case ref.applicant_id {
      "unavailable" -> Error(SourceUnavailable)
      "crashme" -> panic as "simulated worker crash during resolve"
      "slow" -> {
        process.sleep(2000)
        page(ref, offset, batch_size)
      }
      _ -> {
        // simulate per-page I/O latency (in reality, time spent going to the DB/network)
        process.sleep(5)
        page(ref, offset, batch_size)
      }
    }
  }
}

fn total_rows(ref: HealthRef) -> Int {
  case ref.source {
    Emr(_) -> 600
    EClaim(_) -> 400
    InsurerClaims(_) -> 250
  }
}

fn page(ref: HealthRef, offset: Int, batch_size: Int) -> Result(Page, ResolveError) {
  let total = total_rows(ref)
  case offset >= total {
    True -> Ok(Page([], False))
    False -> {
      let end = int.min(offset + batch_size, total)
      let rows =
        int.range(from: offset, to: end, with: [], run: list.prepend)
        |> list.reverse
        |> list.map(fn(i) { make_row(ref, i) })
      Ok(Page(rows, end < total))
    }
  }
}

fn make_row(ref: HealthRef, i: Int) -> Row {
  let seed = string.length(ref.applicant_id) + i
  case i % 137 == 0 {
    True -> Row("chronic", 2)
    False ->
      case i % 89 == 0 {
        True -> Row("claim", 1)
        False -> Row("routine", seed % 2)
      }
  }
}
