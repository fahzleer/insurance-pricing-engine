import stream
import types.{
  type HealthInput, type HealthRuleShard,
  type MedicalRecord, type Condition, type FamilyCondition, type Severity,
  type AgeBracket, type ShardLoader,
  Low, Medium, High, Critical,
  Child, YoungAdult, Adult, Mature, Senior,
}

// ============================================
// HEALTH PREMIUM CALCULATOR
// ============================================
// Business: Price depends on age + current health + medical history + family history
// Problem: Health data is HUGE (years of medical records)
// Solution: Lazy Stream + Shard Loading + Early Termination
//
// KEY DESIGN DECISIONS:
// 1. Rules are NOT loaded all at once - only the relevant age bracket shard
// 2. Medical history is processed as a Stream - never fully materialized
// 3. Early termination stops processing if risk exceeds threshold
// 4. All calculations are pure functions - no side effects

// ============================================
// SHARD LOADING (Lazy Loading)
// ============================================

/// Convert age to bracket for shard selection
fn age_to_bracket(age: Int) -> AgeBracket {
  case age {
    a if a < 18 -> Child
    a if a < 31 -> YoungAdult
    a if a < 51 -> Adult
    a if a < 66 -> Mature
    _ -> Senior
  }
}

/// Load only the relevant shard based on customer's age
/// This is the CRITICAL optimization: instead of loading ALL health rules
/// (which could be massive), we load only the shard for this age bracket
fn load_shard(age: Int, loader: ShardLoader) -> HealthRuleShard {
  let bracket = age_to_bracket(age)
  loader(bracket)
}

// ============================================
// BUILD CALCULATOR (Partial Application)
// ============================================

/// Build a health calculator that captures the shard loader
/// The shard loader is a function that knows how to fetch rules from DB/Cache
/// When called with a customer, it loads ONLY the relevant shard
pub fn build_health_calculator(loader: ShardLoader) -> fn(HealthInput) -> Float {
  fn(input: HealthInput) {
    // 1. Load only the shard for this customer's age bracket
    //    This is O(1) per request, not O(n) for all rules
    let shard = load_shard(input.age, loader)

    // 2. Calculate age factor (constant time)
    let age_factor = calculate_age_factor(input.age)

    // 3. Process medical history as STREAM
    //    Only relevant records are evaluated (chronic + recent)
    //    Records are processed one at a time, never stored as a list
    let history_score = input.medical_history
      |> stream.filter(fn(record) { is_relevant_record(record, input.age) })
      |> stream.map(fn(record) { record_to_risk_score(record, shard) })
      |> stream.fold(0.0, fn(acc, score) { acc +. score })

    // 4. Process current conditions as STREAM
    //    Only active conditions matter
    let condition_score = input.current_conditions
      |> stream.filter(fn(condition) { condition.is_active })
      |> stream.map(fn(condition) { condition_to_risk_score(condition, shard) })
      |> stream.fold(0.0, fn(acc, score) { acc +. score })

    // 5. Process family history as STREAM
    let family_score = input.family_history
      |> stream.map(fn(family) { family_to_risk_score(family, shard) })
      |> stream.fold(0.0, fn(acc, score) { acc +. score })

    // 6. Combine scores and normalize
    let total_risk = history_score +. condition_score +. family_score
    let normalized_risk = normalize_risk(total_risk)

    // Final formula
    shard.base_premium *. age_factor *. normalized_risk
  }
}

// ============================================
// OPTIMIZED VERSION: Early Termination
// ============================================
/// If the risk score exceeds a threshold, we can stop processing early
/// This saves massive CPU when a customer has many records but is already high-risk
pub fn build_health_calculator_with_early_exit(
  loader: ShardLoader,
  risk_threshold: Float,
) -> fn(HealthInput) -> Float {
  fn(input: HealthInput) {
    let shard = load_shard(input.age, loader)
    let age_factor = calculate_age_factor(input.age)

    // Use fold_until instead of fold - stops when threshold is reached
    let history_score = stream.fold_until(
      input.medical_history,
      0.0,
      fn(acc, record) {
        case is_relevant_record(record, input.age) {
          True -> {
            let score = record_to_risk_score(record, shard)
            let new_acc = acc +. score
            // Early termination check
            case new_acc >=. risk_threshold {
              True -> #(new_acc, True)   // Stop! We have enough info
              False -> #(new_acc, False) // Continue
            }
          }
          False -> #(acc, False)
        }
      },
    )

    // If early terminated, return max premium immediately
    // No need to process current_conditions or family_history
    case history_score >=. risk_threshold {
      True -> shard.base_premium *. age_factor *. 5.0  // Max multiplier
      False -> {
        let condition_score = input.current_conditions
          |> stream.filter(fn(c) { c.is_active })
          |> stream.map(fn(c) { condition_to_risk_score(c, shard) })
          |> stream.fold(0.0, fn(a, b) { a +. b })

        let family_score = input.family_history
          |> stream.map(fn(f) { family_to_risk_score(f, shard) })
          |> stream.fold(0.0, fn(a, b) { a +. b })

        let total = history_score +. condition_score +. family_score
        let normalized = normalize_risk(total)
        shard.base_premium *. age_factor *. normalized
      }
    }
  }
}

// ============================================
// PURE CALCULATION FUNCTIONS
// ============================================

/// Determine if a medical record is relevant for pricing
/// Old records (>5 years) that are not chronic are ignored
fn is_relevant_record(record: MedicalRecord, _current_age: Int) -> Bool {
  let current_year = 2026
  let years_ago = current_year - record.year
  case record.is_chronic {
    True -> True   // Chronic conditions always matter
    False -> years_ago <= 5  // Non-chronic only last 5 years
  }
}

/// Convert a medical record to a risk score
/// Looks up matching rules from the shard's condition_rules stream
fn record_to_risk_score(record: MedicalRecord, shard: HealthRuleShard) -> Float {
  let base = severity_to_base_score(record.severity)

  // Try to find a matching rule in the shard
  // Since condition_rules is a Stream, we only evaluate until we find a match
  let rule_multiplier = case stream.find_first(shard.condition_rules, fn(rule) {
    matches_pattern(record.diagnosis_code, rule.code_pattern)
  }) {
    Ok(rule) -> rule.severity_multiplier *. rule.chronic_bonus
    Error(_) -> 1.0  // No specific rule, use base score
  }

  base *. rule_multiplier
}

/// Active conditions have higher weight than historical records
fn condition_to_risk_score(condition: Condition, _shard: HealthRuleShard) -> Float {
  let base = severity_to_base_score(condition.severity)
  // Active conditions are weighted 2x
  base *. 2.0
}

/// Family history contributes smaller risk scores
fn family_to_risk_score(family: FamilyCondition, shard: HealthRuleShard) -> Float {
  // Relation determines multiplier
  let relation_multiplier = case family.relation {
    "parent" -> 0.3
    "sibling" -> 0.2
    "grandparent" -> 0.15
    _ -> 0.1
  }

  // Check if this condition has a specific rule
  let condition_multiplier = case stream.find_first(shard.family_risk_rules, fn(rule) {
    rule.condition_code == family.condition_code
  }) {
    Ok(rule) -> rule.relation_multiplier
    Error(_) -> 1.0
  }

  relation_multiplier *. condition_multiplier
}

fn severity_to_base_score(severity: Severity) -> Float {
  case severity {
    Low -> 0.1
    Medium -> 0.3
    High -> 0.7
    Critical -> 1.0
  }
}

fn calculate_age_factor(age: Int) -> Float {
  case age {
    a if a < 18 -> 0.8
    a if a < 31 -> 1.0
    a if a < 51 -> 1.3
    a if a < 66 -> 1.8
    _ -> 2.5
  }
}

/// Normalize risk to prevent extreme values
fn normalize_risk(risk: Float) -> Float {
  case risk {
    r if r <. 0.5 -> 0.5
    r if r >. 5.0 -> 5.0
    _ -> risk
  }
}

/// Simple pattern matching (in production, use regex or prefix matching)
fn matches_pattern(code: String, pattern: String) -> Bool {
  code == pattern
}
