import gleeunit
import insurance/dispatch
import insurance/pricing
import insurance/types.{
  type HealthProfile, type HealthRef, Async, Car, CarInput, Class1, Emr,
  HealthProfile, HealthRef, HotSummary, Male, PerTrip, RiskFeatures, Schengen,
  Sync, Thb, Travel, TravelInput, add_money, baht, money_to_string, mul_bps,
}

pub fn main() {
  gleeunit.main()
}

// ---- Money (integer satang, no float in the ledger) ----

pub fn baht_converts_to_satang_test() {
  assert baht(100).minor == 10_000
}

pub fn mul_bps_applies_rate_test() {
  assert mul_bps(baht(100), 5000) == baht(50)
}

pub fn add_money_sums_minor_units_test() {
  assert add_money(baht(100), baht(50)) == baht(150)
}

pub fn money_to_string_formats_whole_baht_test() {
  assert money_to_string(baht(1234)) == "THB 1234.00"
}

pub fn money_to_string_pads_single_digit_satang_test() {
  let five_satang = types.Money(minor: 100_005, currency: Thb)
  assert money_to_string(five_satang) == "THB 1000.05"
}

// ---- car / travel pricing ----

pub fn car_price_ferrari_group1_class1_test() {
  let input = CarInput("Ferrari", "Roma", 1, baht(15_000_000), Class1, 1)
  let result = pricing.car_price(input)
  // group 1 = 350 bps, Class1 = 10,000 bps (matches app.gleam's own demo: THB 525000.00)
  assert result.premium.minor == 52_500_000
}

pub fn travel_price_enforces_schengen_minimum_sum_insured_test() {
  // plan tier 1 base sum insured (1,000,000) is below the Schengen floor
  let input = TravelInput(Schengen, 5, 1, PerTrip)
  let result = pricing.travel_price(input)
  assert result.sum_insured == baht(1_500_000)
}

pub fn travel_price_uses_plan_tier_sum_insured_when_above_minimum_test() {
  let input = TravelInput(Schengen, 10, 2, PerTrip)
  let result = pricing.travel_price(input)
  assert result.sum_insured == baht(3_000_000)
}

// ---- health pricing (pure — takes an already-resolved profile) ----

fn health_ref(age: Int, plan_tier: Int) -> HealthRef {
  HealthRef("A1", Emr("h1"), HotSummary(age, Male, plan_tier, []))
}

fn risk_profile(chronic: Int, claims: Int) -> HealthProfile {
  HealthProfile(RiskFeatures(chronic, claims, 0))
}

pub fn health_price_sum_insured_matches_plan_tier_test() {
  let result = pricing.health_price(health_ref(40, 2), risk_profile(0, 0))
  assert result.sum_insured == baht(5_000_000)
}

pub fn health_price_increases_with_chronic_conditions_and_claims_test() {
  let ref = health_ref(40, 1)
  let low_risk = pricing.health_price(ref, risk_profile(0, 0))
  let high_risk = pricing.health_price(ref, risk_profile(3, 2))
  assert high_risk.premium.minor > low_risk.premium.minor
}

pub fn age_band_label_test() {
  assert pricing.age_band_label(25) == "≤30"
  assert pricing.age_band_label(50) == "46–60"
  assert pricing.age_band_label(80) == "70+"
}

// ---- dispatch (the A→B proof: Health never carries the payload past this point) ----

pub fn dispatch_routes_car_and_travel_synchronously_test() {
  let car_route =
    dispatch.route(Car(CarInput("Toyota", "Altis", 4, baht(600_000), Class1, 2)))
  let assert Sync(_) = car_route

  let travel_route = dispatch.route(Travel(TravelInput(Schengen, 10, 2, PerTrip)))
  let assert Sync(_) = travel_route
}

pub fn dispatch_routes_health_as_async_reference_only_test() {
  let ref = health_ref(40, 1)
  let route = dispatch.route(types.Health(ref))
  assert route == Async(ref)
}
