import gleeunit
import insurance.{
  type RecordStream, Asia, Auto, Chunk, Class1, EndOfStream, HealthContext,
  HealthReference, Male, MedicalRecord, RecordStream, RiskProfile,
  RiskTooHigh, Schengen, Travel, combine_partials, ferrari, health_strategy,
  make_health, make_health_parallel, price, risk_reducer, toyota,
}

pub fn main() {
  gleeunit.main()
}

// ---- auto / travel (Sync formulas) ----
// values cross-checked against insurance.main()'s own printed demo output

pub fn auto_ferrari_class1_no_discount_test() {
  let assert Ok(premium) = price(Auto(ferrari(), Class1, 0.0))
  assert premium == 208_645.21
}

pub fn auto_toyota_class1_with_discount_test() {
  let assert Ok(premium) = price(Auto(toyota(), Class1, 0.4))
  assert premium == 10_185.21
}

pub fn travel_asia_5_days_test() {
  let assert Ok(premium) = price(Travel(Asia, 5, 1.0))
  assert premium == 225.0
}

pub fn travel_schengen_5_days_test() {
  let assert Ok(premium) = price(Travel(Schengen, 5, 1.0))
  assert premium == 450.0
}

// ---- health (streaming monoid fold) ----

fn sample_stream() -> RecordStream {
  RecordStream(pull: fn() {
    Chunk(
      [
        MedicalRecord(2019, "diabetes", 3, True),
        MedicalRecord(2020, "flu", 1, False),
      ],
      RecordStream(pull: fn() {
        Chunk(
          [
            MedicalRecord(2021, "diabetes", 4, True),
            MedicalRecord(2024, "hypertension", 2, True),
          ],
          RecordStream(pull: fn() { EndOfStream }),
        )
      }),
    )
  })
}

pub fn health_real_time_fold_test() {
  let stream = sample_stream()
  let reference =
    HealthReference(
      customer_id: "C001",
      stream: fn() { stream },
      partitions: fn() { [stream] },
    )
  let ctx = HealthContext(age: 35, sex: Male, sum_insured: 1_000_000)
  let health = make_health(reference, health_strategy(ctx))
  let assert Ok(premium) = price(health)
  assert premium == 26_425.0
}

pub fn health_parallel_fold_matches_real_time_test() {
  let stream = sample_stream()
  let reference =
    HealthReference(
      customer_id: "C001",
      stream: fn() { stream },
      partitions: fn() { [stream] },
    )
  let ctx = HealthContext(age: 35, sex: Male, sum_insured: 1_000_000)
  let health_par = make_health_parallel(reference, health_strategy(ctx), 5000)
  let assert Ok(premium) = price(health_par)
  assert premium == 26_425.0
}

pub fn health_declines_when_risk_exceeds_cap_test() {
  let bad_stream =
    RecordStream(pull: fn() {
      Chunk(
        [
          MedicalRecord(2024, "cancer", 10, True),
          MedicalRecord(2024, "heart", 9, True),
          MedicalRecord(2024, "kidney", 8, True),
          MedicalRecord(2023, "stroke", 9, True),
          MedicalRecord(2023, "liver", 8, True),
          MedicalRecord(2024, "lung", 9, True),
        ],
        RecordStream(pull: fn() { EndOfStream }),
      )
    })
  let reference =
    HealthReference(
      customer_id: "bad",
      stream: fn() { bad_stream },
      partitions: fn() { [bad_stream] },
    )
  let ctx = HealthContext(age: 35, sex: Male, sum_insured: 1_000_000)
  let health = make_health(reference, health_strategy(ctx))
  let assert Error(RiskTooHigh(score)) = price(health)
  assert score == 2.56
}

// ---- risk_reducer / combine_partials (the monoid itself) ----

pub fn risk_reducer_merge_is_commutative_test() {
  let reducer = risk_reducer()
  let a = RiskProfile(chronic: 2, severity_sum: 5, recent_claims: 1)
  let b = RiskProfile(chronic: 1, severity_sum: 3, recent_claims: 0)
  assert reducer.merge(a, b) == reducer.merge(b, a)
}

pub fn combine_partials_sums_across_partitions_test() {
  let reducer = risk_reducer()
  let partials = [
    RiskProfile(chronic: 1, severity_sum: 2, recent_claims: 0),
    RiskProfile(chronic: 0, severity_sum: 3, recent_claims: 1),
  ]
  let combined = combine_partials(partials, reducer)
  assert combined == RiskProfile(chronic: 1, severity_sum: 5, recent_claims: 1)
}
