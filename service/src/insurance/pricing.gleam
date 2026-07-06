//// insurance/pricing
////
//// "Pure" pricing formulas for all three types — no effects, no IO, no actor
//// All are pure functions from an already-prepared input → QuoteResult
//// All rates are basis points (bps) of integer satang (see types.mul_bps)
////
//// Reference figures are based on research into Thai insurers (car groups 1-5,
//// travel zones, age/health brackets for health insurance) — these are demo
//// numbers that can be tuned later

import gleam/int
import insurance/types.{
  type CarInput, type CoverageClass, type HealthProfile, type HealthRef,
  type QuoteResult, type RiskFeatures, type TravelInput, AsiaZone, CarDetail,
  Class1, Class2, Class2Plus, Class3, Class3Plus, HealthDetail, HealthRef,
  HotSummary, QuoteResult, RiskFeatures, Schengen, TravelDetail,
  Worldwide, add_money, baht, mul_bps,
}

// ── Auto ────────────────────────────────────────────────────────────────────
// Premium ≈ sum insured × rate by car group × class multiplier
// (sum insured already reflects age-based depreciation, so age isn't multiplied again)

fn car_group_bps(group: Int) -> Int {
  case group {
    1 -> 350
    // supercar / imported CBU: expensive parts, highest premium
    2 -> 300
    3 -> 250
    4 -> 220
    5 -> 190
    // small Asian brands: cheapest
    _ -> 300
  }
}

fn class_bps(class: CoverageClass) -> Int {
  case class {
    Class1 -> 10_000
    Class2Plus -> 7000
    Class3Plus -> 5500
    Class2 -> 4500
    Class3 -> 3000
  }
}

pub fn car_price(input: CarInput) -> QuoteResult {
  let premium =
    input.sum_insured
    |> mul_bps(car_group_bps(input.car_group))
    |> mul_bps(class_bps(input.class))

  QuoteResult(
    premium: premium,
    sum_insured: input.sum_insured,
    currency: types.Thb,
    coverage_summary: "Motor · "
      <> input.brand
      <> " "
      <> input.model
      <> " · group "
      <> int.to_string(input.car_group),
    detail: CarDetail(
      car_group: input.car_group,
      class: input.class,
      vehicle_age_years: input.vehicle_age_years,
    ),
  )
}

// ── Travel ────────────────────────────────────────────────────────────────────
// Premium = (per-day rate by zone) × number of days × plan multiplier

fn zone_per_day(zone: types.Zone) -> types.Money {
  case zone {
    AsiaZone -> baht(25)
    Worldwide -> baht(45)
    Schengen -> baht(60)
    // Schengen requires high medical coverage
  }
}

fn plan_bps(plan_tier: Int) -> Int {
  case plan_tier {
    1 -> 10_000
    2 -> 13_000
    3 -> 16_000
    _ -> 10_000
  }
}

fn travel_sum_insured(zone: types.Zone, plan_tier: Int) -> types.Money {
  let base = case plan_tier {
    1 -> baht(1_000_000)
    2 -> baht(3_000_000)
    3 -> baht(5_000_000)
    _ -> baht(1_000_000)
  }
  // enforced Schengen minimum ≈ 1.5 million baht (30,000 EUR)
  case zone {
    Schengen ->
      case base.minor < baht(1_500_000).minor {
        True -> baht(1_500_000)
        False -> base
      }
    _ -> base
  }
}

pub fn travel_price(input: TravelInput) -> QuoteResult {
  // per-trip is charged by actual days; annual is capped at 90 days/trip (per Thai market terms)
  let days_charged = case input.trip {
    types.PerTrip -> input.days
    types.AnnualMulti -> 90
  }
  let per_day = zone_per_day(input.zone)
  let premium_before_plan =
    types.Money(minor: per_day.minor * days_charged, currency: types.Thb)
  let premium = mul_bps(premium_before_plan, plan_bps(input.plan_tier))

  QuoteResult(
    premium: premium,
    sum_insured: travel_sum_insured(input.zone, input.plan_tier),
    currency: types.Thb,
    coverage_summary: "Travel · "
      <> zone_label(input.zone)
      <> " · "
      <> int.to_string(input.days)
      <> " day(s)",
    detail: TravelDetail(
      zone: input.zone,
      days: input.days,
      trip: input.trip,
      plan_tier: input.plan_tier,
    ),
  )
}

fn zone_label(zone: types.Zone) -> String {
  case zone {
    AsiaZone -> "Asia"
    Worldwide -> "Worldwide"
    Schengen -> "Schengen"
  }
}

// ── Health (pure — takes an already-resolved HealthRef + HealthProfile) ────────────
// Premium = plan base × age-bracket multiplier × risk loading × copay discount

fn health_base(plan_tier: Int) -> types.Money {
  case plan_tier {
    1 -> baht(12_000)
    2 -> baht(22_000)
    3 -> baht(40_000)
    _ -> baht(12_000)
  }
}

fn age_bps(age: Int) -> Int {
  case age {
    a if a <= 30 -> 9000
    a if a <= 45 -> 11_000
    a if a <= 60 -> 16_000
    a if a <= 70 -> 24_000
    _ -> 34_000
  }
}

pub fn age_band_label(age: Int) -> String {
  case age {
    a if a <= 30 -> "≤30"
    a if a <= 45 -> "31–45"
    a if a <= 60 -> "46–60"
    a if a <= 70 -> "61–70"
    _ -> "70+"
  }
}

fn risk_bps(f: RiskFeatures) -> Int {
  // base 1.0x + loading by chronic condition count/recent claims
  10_000 + f.chronic_conditions * 1500 + f.recent_claims * 800
}

fn copay_bps(declared_flags: List(String)) -> Int {
  case has_flag(declared_flags, "copay") {
    True -> 9000
    // opting into copay → ~10% discount
    False -> 10_000
  }
}

fn has_flag(flags: List(String), target: String) -> Bool {
  case flags {
    [] -> False
    [first, ..rest] ->
      case first == target {
        True -> True
        False -> has_flag(rest, target)
      }
  }
}

fn health_sum_insured(plan_tier: Int) -> types.Money {
  case plan_tier {
    1 -> baht(1_000_000)
    2 -> baht(5_000_000)
    3 -> baht(30_000_000)
    _ -> baht(1_000_000)
  }
}

pub fn health_price(ref: HealthRef, profile: HealthProfile) -> QuoteResult {
  let HealthRef(_, _, HotSummary(age, _, plan_tier, flags)) = ref
  let RiskFeatures(_, _, risk_score) = profile.features

  let premium =
    health_base(plan_tier)
    |> mul_bps(age_bps(age))
    |> mul_bps(risk_bps(profile.features))
    |> mul_bps(copay_bps(flags))

  QuoteResult(
    premium: premium,
    sum_insured: health_sum_insured(plan_tier),
    currency: types.Thb,
    coverage_summary: "Health · plan tier "
      <> int.to_string(plan_tier)
      <> " · age "
      <> age_band_label(age),
    detail: HealthDetail(
      age_band: age_band_label(age),
      plan_tier: plan_tier,
      risk_score: risk_score,
    ),
  )
}

// helper so types.add_money is referenced (avoids 'unused import' and allows future combined formulas)
pub fn combine(a: types.Money, b: types.Money) -> types.Money {
  add_money(a, b)
}
