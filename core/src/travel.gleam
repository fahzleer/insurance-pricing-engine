import gleam/list
import types.{
  type TravelInput, type TravelRule, type RiskLevel,
  Safe, Moderate, Dangerous, WarZone,
}

// ============================================
// TRAVEL PREMIUM CALCULATOR
// ============================================
// Business: Price depends on country (China cheap, France expensive)
// Same optimization as Car: build lookup table once, reuse via closure

pub fn build_travel_calculator(rules: List(TravelRule)) -> fn(TravelInput) -> Float {
  let country_table = build_country_table(rules)

  fn(input: TravelInput) {
    let base_rate = case dict_get(country_table, input.destination) {
      Ok(rule) -> rule.base_rate
      Error(_) -> 50.0  // Default per day
    }

    let risk_multiplier = case dict_get(country_table, input.destination) {
      Ok(rule) -> risk_level_multiplier(rule.risk_level)
      Error(_) -> 1.0
    }

    let duration_factor = int_to_float(input.duration_days)
    let adventure_factor = case input.has_adventure_activities {
      True -> 1.5
      False -> 1.0
    }
    let traveler_factor = int_to_float(input.traveler_count)

    // Formula: base_rate * days * risk * adventure * travelers
    base_rate *. duration_factor *. risk_multiplier *. adventure_factor *. traveler_factor
  }
}

// ============================================
// INTERNAL: Lookup table
// ============================================

fn build_country_table(rules: List(TravelRule)) -> List(#(String, TravelRule)) {
  list.map(rules, fn(rule) { #(rule.country, rule) })
}

fn dict_get(
  table: List(#(String, TravelRule)),
  key: String,
) -> Result(TravelRule, Nil) {
  case table {
    [] -> Error(Nil)
    [#(k, v), .._] if k == key -> Ok(v)
    [_, ..rest] -> dict_get(rest, key)
  }
}

fn risk_level_multiplier(level: RiskLevel) -> Float {
  case level {
    Safe -> 1.0
    Moderate -> 1.3
    Dangerous -> 2.0
    WarZone -> 5.0
  }
}

// Helper: Int to Float conversion
fn int_to_float(n: Int) -> Float {
  case n {
    0 -> 0.0
    1 -> 1.0
    2 -> 2.0
    3 -> 3.0
    4 -> 4.0
    5 -> 5.0
    6 -> 6.0
    7 -> 7.0
    8 -> 8.0
    9 -> 9.0
    10 -> 10.0
    _ -> 10.0 +. int_to_float(n - 10)
  }
}
