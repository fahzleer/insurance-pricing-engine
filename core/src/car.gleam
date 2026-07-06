import gleam/list
import types.{type CarInput, type CarRule}

// ============================================
// CAR PREMIUM CALCULATOR
// ============================================
// Business: Price depends on brand (Ferrari expensive, Toyota cheap)
// Optimization: Rules are small, so we build a lookup table once
// and reuse via partial application (closure)

/// Build a car calculator by pre-loading rules into a lookup table
/// This is O(n) once at startup, then O(1) per customer
pub fn build_car_calculator(rules: List(CarRule)) -> fn(CarInput) -> Float {
  let brand_table = build_brand_table(rules)

  // Return a closure that captures the lookup table
  // This is PARTIAL APPLICATION - the rules are "baked in"
  fn(input: CarInput) {
    let base = case dict_get(brand_table, input.brand) {
      Ok(rule) -> rule.base_multiplier
      Error(_) -> 1.0  // Default for unknown brand
    }

    let year_factor = calculate_year_factor(input.model_year)
    let cc_factor = calculate_cc_factor(input.engine_cc)
    let gps_discount = case input.has_gps {
      True -> 0.95  // 5% discount
      False -> 1.0
    }

    // Base premium formula: 1000 * brand * year * cc * gps
    1000.0 *. base *. year_factor *. cc_factor *. gps_discount
  }
}

// ============================================
// INTERNAL: Lookup table (simple association list)
// ============================================

fn build_brand_table(rules: List(CarRule)) -> List(#(String, CarRule)) {
  list.map(rules, fn(rule) { #(rule.brand, rule) })
}

fn dict_get(
  table: List(#(String, CarRule)),
  key: String,
) -> Result(CarRule, Nil) {
  case table {
    [] -> Error(Nil)
    [#(k, v), .._] if k == key -> Ok(v)
    [_, ..rest] -> dict_get(rest, key)
  }
}

// ============================================
// INTERNAL: Pure calculation functions
// ============================================

fn calculate_year_factor(year: Int) -> Float {
  let current_year = 2026
  case current_year - year {
    age if age < 0 -> 1.5   // Future car? Expensive
    age if age < 3 -> 1.2   // New car
    age if age < 7 -> 1.0   // Normal
    age if age < 12 -> 0.9  // Old car, cheaper
    _ -> 0.8                // Very old
  }
}

fn calculate_cc_factor(cc: Int) -> Float {
  case cc {
    c if c < 1000 -> 0.8   // Small engine
    c if c < 1500 -> 1.0   // Standard
    c if c < 2000 -> 1.3   // Medium
    c if c < 3000 -> 1.8   // Large
    _ -> 2.5               // Supercar
  }
}
