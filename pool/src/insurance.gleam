//// 3 insurance types — formulas based on real Thai market structure + parallel + decline (Result)
////
//// Architecture:
////   1. single entry (price) dispatches by tag; heavy payloads never enter the hot path
////   2. Health holds a thunk returning Result -> computed only when needed + can decline coverage
////   3. accumulator is a monoid -> real-time (fold) and batch (parallel map-reduce)
////
//// (c) decline: if risk score exceeds the cap -> price returns Error(RiskTooHigh)

import gleam/io
import gleam/int
import gleam/float
import gleam/list
import gleam/otp/task

// ============================================================
// Core domain
// ============================================================

pub type Sex {
  Male
  Female
}

pub type CoverageClass {
  Class1
  Class2Plus
  Class3Plus
  Class3
}

pub type Car {
  Car(sum_insured: Int, group_factor: Float)
}

pub type Zone {
  Asia
  Worldwide
  Schengen
  Americas
}

pub type HealthContext {
  HealthContext(age: Int, sex: Sex, sum_insured: Int)
}

// (c) reason for declining coverage
pub type DeclineReason {
  RiskTooHigh(score: Float)
}

// Tagged union: dispatch only touches the tag
// Health holds a thunk returning Result -> heavy payload never enters the entry point + can decline
pub type Insurance {
  Auto(car: Car, class: CoverageClass, discount: Float)
  Travel(zone: Zone, days: Int, tier_factor: Float)
  Health(compute: fn() -> Result(Float, DeclineReason))
}

// ============================================================
// Medical history data (large payload) — streamed, never materialized in full
// ============================================================

pub type MedicalRecord {
  MedicalRecord(year: Int, diagnosis: String, severity: Int, is_chronic: Bool)
}

pub type RecordStream {
  RecordStream(pull: fn() -> StreamStep)
}

pub type StreamStep {
  Chunk(records: List(MedicalRecord), rest: RecordStream)
  EndOfStream
}

pub type HealthReference {
  HealthReference(
    customer_id: String,
    stream: fn() -> RecordStream,
    partitions: fn() -> List(RecordStream),
  )
}

// ============================================================
// Monoid reducer
// ============================================================

pub type Reducer(acc) {
  Reducer(
    empty: acc,
    step: fn(acc, List(MedicalRecord)) -> acc,
    merge: fn(acc, acc) -> acc,
  )
}

pub type HealthStrategy(acc) {
  HealthStrategy(
    reducer: Reducer(acc),
    formula: fn(acc) -> Result(Float, DeclineReason),
  )
}

// ============================================================
// Core flow A -> B
// ============================================================

pub fn fold_stream(stream: RecordStream, reducer: Reducer(acc)) -> acc {
  fold_loop(stream, reducer, reducer.empty)
}

fn fold_loop(stream: RecordStream, reducer: Reducer(acc), acc: acc) -> acc {
  case stream.pull() {
    EndOfStream -> acc
    Chunk(records, rest) -> fold_loop(rest, reducer, reducer.step(acc, records))
  }
}

// single entry: dispatch by tag (O(1)); Auto/Travel wrap Ok, Health may Error
pub fn price(insurance: Insurance) -> Result(Float, DeclineReason) {
  case insurance {
    Auto(car, class, discount) -> Ok(auto_price(car, class, discount))
    Travel(zone, days, tier) -> Ok(travel_price(zone, days, tier))
    Health(compute) -> compute()
  }
}

pub fn make_health(
  reference: HealthReference,
  strategy: HealthStrategy(acc),
) -> Insurance {
  Health(compute: fn() {
    reference.stream()
    |> fold_stream(strategy.reducer)
    |> strategy.formula
  })
}

pub fn make_health_parallel(
  reference: HealthReference,
  strategy: HealthStrategy(acc),
  timeout: Int,
) -> Insurance {
  Health(compute: fn() {
    reference.partitions()
    |> parallel_fold(strategy.reducer, timeout)
    |> strategy.formula
  })
}

// ============================================================
// Parallel map-reduce (task) — merge must be associative (+ commutative if arrival order isn't guaranteed)
// ============================================================

pub fn combine_partials(partials: List(acc), reducer: Reducer(acc)) -> acc {
  list.fold(partials, reducer.empty, reducer.merge)
}

pub fn parallel_fold(
  sources: List(RecordStream),
  reducer: Reducer(acc),
  timeout: Int,
) -> acc {
  let tasks =
    list.map(sources, fn(src) { task.async(fn() { fold_stream(src, reducer) }) })
  let partials = list.map(tasks, fn(t) { task.await(t, timeout) })
  combine_partials(partials, reducer)
}

// ============================================================
// Auto formula — compulsory (CTPL, fixed) + voluntary (sum insured + car group + class)
// ============================================================

const compulsory_private_car = 645.21

fn auto_price(car: Car, class: CoverageClass, discount: Float) -> Float {
  compulsory_private_car +. voluntary_premium(car, class, discount)
}

fn voluntary_premium(car: Car, class: CoverageClass, discount: Float) -> Float {
  let liability_base = case class {
    Class1 -> 4000.0
    Class2Plus -> 3200.0
    Class3Plus -> 2400.0
    Class3 -> 1800.0
  }
  let own_damage_rate = case class {
    Class1 -> 0.017
    Class2Plus -> 0.010
    Class3Plus -> 0.007
    Class3 -> 0.0
  }
  let sum = int.to_float(car.sum_insured)
  let own_damage = own_damage_rate *. sum *. car.group_factor
  { liability_base +. own_damage } *. { 1.0 -. discount }
}

pub fn ferrari() -> Car {
  Car(sum_insured: 8_000_000, group_factor: 1.5)
}

pub fn toyota() -> Car {
  Car(sum_insured: 700_000, group_factor: 1.0)
}

pub fn honda() -> Car {
  Car(sum_insured: 750_000, group_factor: 1.0)
}

// ============================================================
// Travel formula — destination zone × days × coverage tier
// ============================================================

fn travel_price(zone: Zone, days: Int, tier_factor: Float) -> Float {
  let base_per_day = case zone {
    Asia -> 25.0
    Worldwide -> 55.0
    Schengen -> 70.0
    Americas -> 90.0
  }
  { 100.0 +. base_per_day *. int.to_float(days) } *. tier_factor
}

// ============================================================
// Health formula — age+sex+plan table × (1 + loading) with decline (c)
// ============================================================

pub type RiskProfile {
  RiskProfile(chronic: Int, severity_sum: Int, recent_claims: Int)
}

pub fn risk_reducer() -> Reducer(RiskProfile) {
  Reducer(
    empty: RiskProfile(0, 0, 0),
    step: fn(acc, records) {
      list.fold(records, acc, fn(a, r) {
        let chronic_delta = case r.is_chronic {
          True -> 1
          False -> 0
        }
        let recent_delta = case r.year >= 2023 {
          True -> 1
          False -> 0
        }
        RiskProfile(
          chronic: a.chronic + chronic_delta,
          severity_sum: a.severity_sum + r.severity,
          recent_claims: a.recent_claims + recent_delta,
        )
      })
    },
    merge: fn(a, b) {
      RiskProfile(
        chronic: a.chronic + b.chronic,
        severity_sum: a.severity_sum + b.severity_sum,
        recent_claims: a.recent_claims + b.recent_claims,
      )
    },
  )
}

fn age_band_base(age: Int) -> Float {
  case age {
    a if a <= 20 -> 12_000.0
    a if a <= 25 -> 13_000.0
    a if a <= 30 -> 14_000.0
    a if a <= 35 -> 15_100.0
    a if a <= 40 -> 17_000.0
    a if a <= 45 -> 20_000.0
    a if a <= 50 -> 24_000.0
    a if a <= 55 -> 30_000.0
    a if a <= 60 -> 40_000.0
    a if a <= 65 -> 55_000.0
    a if a <= 70 -> 75_000.0
    _ -> 100_000.0
  }
}

fn sex_factor(sex: Sex) -> Float {
  case sex {
    Male -> 1.0
    Female -> 1.05
  }
}

fn plan_multiplier(sum_insured: Int) -> Float {
  case sum_insured {
    s if s >= 25_000_000 -> 1.65
    s if s >= 15_000_000 -> 1.45
    s if s >= 5_000_000 -> 1.25
    _ -> 1.0
  }
}

// normal loading cap / decline threshold
const loading_cap = 1.0

const decline_score = 2.0

fn raw_loading(risk: RiskProfile) -> Float {
  0.15
  *. int.to_float(risk.chronic)
  +. 0.02
  *. int.to_float(risk.severity_sum)
  +. 0.10
  *. int.to_float(risk.recent_claims)
}

// (c) returns Result: risk exceeds decline_score -> decline; otherwise price the premium (loading is capped)
fn health_premium(
  ctx: HealthContext,
  risk: RiskProfile,
) -> Result(Float, DeclineReason) {
  let score = raw_loading(risk)
  case score >. decline_score {
    True -> Error(RiskTooHigh(score))
    False -> {
      let loading = case score >. loading_cap {
        True -> loading_cap
        False -> score
      }
      let standard =
        age_band_base(ctx.age)
        *. sex_factor(ctx.sex)
        *. plan_multiplier(ctx.sum_insured)
      Ok(standard *. { 1.0 +. loading })
    }
  }
}

pub fn health_strategy(context: HealthContext) -> HealthStrategy(RiskProfile) {
  HealthStrategy(
    reducer: risk_reducer(),
    formula: fn(risk) { health_premium(context, risk) },
  )
}

// ============================================================
// Demo
// ============================================================

fn sample_chunks() -> List(List(MedicalRecord)) {
  [
    [
      MedicalRecord(2019, "diabetes", 3, True),
      MedicalRecord(2020, "flu", 1, False),
    ],
    [
      MedicalRecord(2021, "diabetes", 4, True),
      MedicalRecord(2024, "hypertension", 2, True),
    ],
  ]
}

fn stream_from_chunks(chunks: List(List(MedicalRecord))) -> RecordStream {
  case chunks {
    [] -> RecordStream(pull: fn() { EndOfStream })
    [first, ..rest] ->
      RecordStream(pull: fn() { Chunk(first, stream_from_chunks(rest)) })
  }
}

fn sample_partitions() -> List(RecordStream) {
  list.map(sample_chunks(), fn(chunk) { stream_from_chunks([chunk]) })
}

fn show(r: Result(Float, DeclineReason)) -> String {
  case r {
    Ok(p) -> float.to_string(p) <> " baht"
    Error(RiskTooHigh(s)) -> "Coverage declined (risk=" <> float.to_string(s) <> ")"
  }
}

pub fn main() {
  let reference =
    HealthReference(
      customer_id: "C001",
      stream: fn() { stream_from_chunks(sample_chunks()) },
      partitions: sample_partitions,
    )
  let ctx = HealthContext(age: 35, sex: Male, sum_insured: 1_000_000)

  io.println("Ferrari Class1:          " <> show(price(Auto(ferrari(), Class1, 0.0))))
  io.println("Toyota Class1 (40% off): " <> show(price(Auto(toyota(), Class1, 0.4))))
  io.println("China (Asia, 5 days):    " <> show(price(Travel(Asia, 5, 1.0))))
  io.println("France (Schengen):       " <> show(price(Travel(Schengen, 5, 1.0))))

  let health = make_health(reference, health_strategy(ctx))
  io.println("Health (real-time):      " <> show(price(health)))

  let health_par = make_health_parallel(reference, health_strategy(ctx), 5000)
  io.println("Health (parallel):       " <> show(price(health_par)))

  // (c) decline case: very high risk
  let bad_ctx = HealthContext(age: 35, sex: Male, sum_insured: 1_000_000)
  let bad_records =
    stream_from_chunks([
      [
        MedicalRecord(2024, "cancer", 10, True),
        MedicalRecord(2024, "heart", 9, True),
        MedicalRecord(2024, "kidney", 8, True),
        MedicalRecord(2023, "stroke", 9, True),
        MedicalRecord(2023, "liver", 8, True),
        MedicalRecord(2024, "lung", 9, True),
      ],
    ])
  let bad_profile = fold_stream(bad_records, risk_reducer())
  io.println("High-risk case:          " <> show(health_premium(bad_ctx, bad_profile)))
}
