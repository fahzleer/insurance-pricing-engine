//// insurance/types
////
//// 3-layer data structure by design:
////  - Layer 1 Envelope (thin): `QuoteRequest` = tagged union. Car/Travel hold "values"
////    (small), while Health holds only `HealthRef` = reference + a tiny hot-summary
////    → the large health data payload is structurally "unreachable" from the hot path
////  - Layer 3 Result: `QuoteResult` = shared envelope (premium+sum insured) + type-specific `Detail`
////
//// Money is stored as an integer of "satang" (minor units) to avoid float in a financial system
//// Rates are basis points (bps, parts per 10,000) → pure integer math, deterministic

import gleam/int
import gleam/erlang/process.{type Subject}

// ── Money ─────────────────────────────────────────────────────────────────────

pub type Currency {
  Thb
}

/// minor = satang (1 baht = 100 satang)
pub type Money {
  Money(minor: Int, currency: Currency)
}

pub fn baht(n: Int) -> Money {
  Money(minor: n * 100, currency: Thb)
}

/// Multiplies by a bps rate (10,000 bps = 1.0x). Truncates — production should round per policy
pub fn mul_bps(m: Money, bps: Int) -> Money {
  Money(minor: m.minor * bps / 10_000, currency: m.currency)
}

pub fn add_money(a: Money, b: Money) -> Money {
  Money(minor: a.minor + b.minor, currency: a.currency)
}

pub fn money_to_string(m: Money) -> String {
  let baht_part = m.minor / 100
  let satang = m.minor % 100
  let satang_str = case satang < 10 {
    True -> "0" <> int.to_string(satang)
    False -> int.to_string(satang)
  }
  "THB " <> int.to_string(baht_part) <> "." <> satang_str
}

// ── Auto insurance (small input, self-contained) ─────────────────────────────
// Thai market reference: cars are fixed into "groups 1-5" by model + sum insured from market price (depreciates with age)

pub type CoverageClass {
  Class1
  Class2Plus
  Class3Plus
  Class2
  Class3
}

pub type CarInput {
  CarInput(
    brand: String,
    model: String,
    /// Car group 1..5 (resolved from brand/model at the source — a small hot field)
    car_group: Int,
    sum_insured: Money,
    class: CoverageClass,
    vehicle_age_years: Int,
  )
}

// ── Travel insurance (small input) ───────────────────────────────────────────
// Thai market reference: destination zone (Asia/Worldwide/Schengen) + number of days (1..180) + plan

pub type Zone {
  AsiaZone
  Worldwide
  Schengen
}

pub type TripKind {
  PerTrip
  AnnualMulti
}

pub type TravelInput {
  TravelInput(zone: Zone, days: Int, plan_tier: Int, trip: TripKind)
}

// ── Health insurance: envelope holds a "reference", not the data payload ───────────────────
// Thai market reference: medical records (EMR) / e-Claim stored in a DB, referenced by key (SEQ/AN/policy id)

pub type Sex {
  Male
  Female
}

/// Locator of the large data source (not the data itself)
pub type DataSource {
  Emr(hospital_id: String)
  EClaim(scheme: String)
  InsurerClaims(insurer_id: String)
}

/// A tiny hot-summary that "fits in the envelope" — used for routing + composing the formula
pub type HotSummary {
  HotSummary(age: Int, sex: Sex, plan_tier: Int, declared_flags: List(String))
}

/// Layer 1: reference to the cold data + hot-summary. The full payload sits behind `source`
pub type HealthRef {
  HealthRef(applicant_id: String, source: DataSource, hot: HotSummary)
}

/// Result of resolving (streamed/folded down to small features)
pub type RiskFeatures {
  RiskFeatures(chronic_conditions: Int, recent_claims: Int, risk_score: Int)
}

pub type HealthProfile {
  HealthProfile(features: RiskFeatures)
}

// ── Request (Layer 1 Envelope) ───────────────────────────────────────────────

pub type QuoteRequest {
  Car(CarInput)
  Travel(TravelInput)
  Health(HealthRef)
}

// ── Result (Layer 3: shared envelope + type-specific detail) ─────────────────────────

pub type Detail {
  CarDetail(car_group: Int, class: CoverageClass, vehicle_age_years: Int)
  TravelDetail(zone: Zone, days: Int, trip: TripKind, plan_tier: Int)
  HealthDetail(age_band: String, plan_tier: Int, risk_score: Int)
}

pub type QuoteResult {
  QuoteResult(
    premium: Money,
    sum_insured: Money,
    currency: Currency,
    coverage_summary: String,
    detail: Detail,
  )
}

// ── Errors ───────────────────────────────────────────────────────────────────

pub type ResolveError {
  NotFound
  SourceUnavailable
  Corrupt
  /// Circuit is open (circuit breaker) → fail fast without touching the data source
  SourceCircuitOpen
}

pub type PriceError {
  /// Queue/slot full = a backpressure signal the caller must handle (back off/retry)
  Overloaded
  SpawnFailed
  Timeout
  /// worker died mid-flight (caught by monitor) → the slot is released, no leak
  WorkerCrashed
  ResolveFailed(ResolveError)
}

// ── Result of pure dispatch ──────────────────────────────────────────────────
// Car/Travel get a result immediately (Sync); Health must go through the pool asynchronously (Async holds only the ref)

pub type Route {
  Sync(QuoteResult)
  Async(HealthRef)
}

// ── Handle for the async result (Pending → Ready) per the Layer 3 design ───────────────────

pub type Awaited {
  Ready(QuoteResult)
  Pending(Subject(Result(QuoteResult, PriceError)))
}
