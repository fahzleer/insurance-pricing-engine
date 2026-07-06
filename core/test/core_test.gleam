import gleeunit
import car
import travel
import health
import stream
import engine
import types.{
  type HealthInput, CarInput, CarRequest, CarRule, Critical, HealthInput,
  HealthRuleShard, High, Male, MedicalRecord, Safe, TravelInput,
  TravelRequest, TravelRule, WarZone, YoungAdult,
}

pub fn main() {
  gleeunit.main()
}

// ---- car ----

pub fn car_known_brand_test() {
  let calc = car.build_car_calculator([CarRule("Toyota", 1.0, 1.0, 1.0)])
  let premium = calc(CarInput("Toyota", 2024, 1200, False))
  assert premium == 1200.0
}

pub fn car_unknown_brand_defaults_to_base_multiplier_1_test() {
  let calc = car.build_car_calculator([CarRule("Toyota", 1.0, 1.0, 1.0)])
  let premium = calc(CarInput("Suzuki", 2024, 1200, False))
  assert premium == 1200.0
}

pub fn car_gps_discount_lowers_premium_test() {
  let calc = car.build_car_calculator([CarRule("Toyota", 1.0, 1.0, 1.0)])
  let with_gps = calc(CarInput("Toyota", 2024, 1200, True))
  let without_gps = calc(CarInput("Toyota", 2024, 1200, False))
  assert with_gps <. without_gps
}

// ---- travel ----

pub fn travel_known_country_test() {
  let calc = travel.build_travel_calculator([TravelRule("China", 30.0, Safe, 1.0)])
  let premium = calc(TravelInput("China", 5, False, 1))
  assert premium == 150.0
}

pub fn travel_war_zone_is_more_expensive_than_safe_test() {
  let rules = [
    TravelRule("China", 30.0, Safe, 1.0),
    TravelRule("Syria", 30.0, WarZone, 1.0),
  ]
  let calc = travel.build_travel_calculator(rules)
  let safe = calc(TravelInput("China", 5, False, 1))
  let war = calc(TravelInput("Syria", 5, False, 1))
  assert war >. safe
}

// ---- stream (lazy stream core) ----

pub fn stream_roundtrip_test() {
  let items = [1, 2, 3]
  assert stream.from_list(items) |> stream.to_list == items
}

pub fn stream_filter_test() {
  let result =
    [1, 2, 3, 4, 5]
    |> stream.from_list
    |> stream.filter(fn(x) { x % 2 == 0 })
    |> stream.to_list
  assert result == [2, 4]
}

pub fn stream_fold_test() {
  let total =
    [1, 2, 3, 4]
    |> stream.from_list
    |> stream.fold(0, fn(acc, x) { acc + x })
  assert total == 10
}

pub fn stream_fold_until_stops_early_test() {
  // if fold_until didn't stop early, the 100s would push the total to 206
  let result =
    [1, 2, 3, 100, 100]
    |> stream.from_list
    |> stream.fold_until(0, fn(acc, x) {
      let new_acc = acc + x
      case new_acc >= 6 {
        True -> #(new_acc, True)
        False -> #(new_acc, False)
      }
    })
  assert result == 6
}

pub fn stream_find_first_test() {
  let found =
    [1, 2, 3, 4]
    |> stream.from_list
    |> stream.find_first(fn(x) { x > 2 })
  assert found == Ok(3)
}

// ---- engine (single entry point dispatch) ----

pub fn engine_routes_car_request_test() {
  let car_calc = car.build_car_calculator([CarRule("Toyota", 1.0, 1.0, 1.0)])
  let travel_calc = travel.build_travel_calculator([])
  let health_calc = fn(_input: HealthInput) { 0.0 }
  let eng = engine.build_engine(car_calc, travel_calc, health_calc)
  let premium =
    engine.calculate_premium(
      eng,
      CarRequest(CarInput("Toyota", 2024, 1200, False)),
    )
  assert premium == 1200.0
}

pub fn engine_calculate_batch_preserves_order_test() {
  let car_calc = car.build_car_calculator([CarRule("Toyota", 1.0, 1.0, 1.0)])
  let travel_calc =
    travel.build_travel_calculator([TravelRule("China", 30.0, Safe, 1.0)])
  let health_calc = fn(_input: HealthInput) { 999.0 }
  let eng = engine.build_engine(car_calc, travel_calc, health_calc)
  let requests = [
    CarRequest(CarInput("Toyota", 2024, 1200, False)),
    TravelRequest(TravelInput("China", 5, False, 1)),
  ]
  assert engine.calculate_batch(eng, requests) == [1200.0, 150.0]
}

pub fn engine_calculate_stream_matches_batch_test() {
  let car_calc = car.build_car_calculator([CarRule("Toyota", 1.0, 1.0, 1.0)])
  let travel_calc =
    travel.build_travel_calculator([TravelRule("China", 30.0, Safe, 1.0)])
  let health_calc = fn(_input: HealthInput) { 999.0 }
  let eng = engine.build_engine(car_calc, travel_calc, health_calc)
  let requests = [
    CarRequest(CarInput("Toyota", 2024, 1200, False)),
    TravelRequest(TravelInput("China", 5, False, 1)),
  ]
  assert engine.calculate_stream(eng, requests, [])
    == engine.calculate_batch(eng, requests)
}

// ---- health (streaming risk scoring) ----

fn empty_shard_loader() {
  fn(_bracket) {
    HealthRuleShard(YoungAdult, 800.0, stream.from_list([]), stream.from_list([]))
  }
}

pub fn health_no_history_floors_to_minimum_risk_test() {
  let calc = health.build_health_calculator(empty_shard_loader())
  let input =
    HealthInput(25, Male, stream.from_list([]), stream.from_list([]), stream.from_list([]))
  // no history/conditions/family => risk normalizes to the 0.5 floor
  assert calc(input) == 800.0 *. 1.0 *. 0.5
}

pub fn health_more_chronic_history_increases_premium_test() {
  let calc = health.build_health_calculator(empty_shard_loader())
  let no_history =
    HealthInput(25, Male, stream.from_list([]), stream.from_list([]), stream.from_list([]))
  let with_history =
    HealthInput(
      25,
      Male,
      stream.from_list([MedicalRecord(2024, "FLU", High, True)]),
      stream.from_list([]),
      stream.from_list([]),
    )
  assert calc(with_history) >. calc(no_history)
}

pub fn health_early_exit_caps_premium_at_max_multiplier_test() {
  let calc =
    health.build_health_calculator_with_early_exit(empty_shard_loader(), 1.0)
  let severe_history =
    HealthInput(
      25,
      Male,
      stream.from_list([MedicalRecord(2024, "FLU", Critical, True)]),
      stream.from_list([]),
      stream.from_list([]),
    )
  // Critical (1.0) alone reaches the threshold => early exit => base * age_factor * 5.0
  assert calc(severe_history) == 800.0 *. 1.0 *. 5.0
}
