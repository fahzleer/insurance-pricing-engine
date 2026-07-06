import stream.{type Stream}

// ============================================
// INSURANCE INPUT TYPES
// ============================================

/// Tagged Union - Single entry point can receive any of these
/// but compiler knows exactly which type it is
pub type InsuranceRequest {
  CarRequest(CarInput)
  TravelRequest(TravelInput)
  HealthRequest(HealthInput)
}

/// Car: Lightweight input - just a few fields
pub type CarInput {
  CarInput(
    brand: String,
    model_year: Int,
    engine_cc: Int,
    has_gps: Bool,
  )
}

/// Travel: Lightweight input - just a few fields
pub type TravelInput {
  TravelInput(
    destination: String,
    duration_days: Int,
    has_adventure_activities: Bool,
    traveler_count: Int,
  )
}

/// Health: Heavy input - but structured as Stream to avoid memory spike
/// The medical_history could be thousands of records, but we only evaluate lazily
pub type HealthInput {
  HealthInput(
    age: Int,
    gender: Gender,
    medical_history: Stream(MedicalRecord),
    current_conditions: Stream(Condition),
    family_history: Stream(FamilyCondition),
  )
}

pub type Gender {
  Male
  Female
  Other
}

// ============================================
// HEALTH DATA TYPES (Stream-based)
// ============================================

pub type MedicalRecord {
  MedicalRecord(
    year: Int,
    diagnosis_code: String,
    severity: Severity,
    is_chronic: Bool,
  )
}

pub type Condition {
  Condition(
    condition_code: String,
    diagnosed_year: Int,
    severity: Severity,
    is_active: Bool,
  )
}

pub type FamilyCondition {
  FamilyCondition(
    relation: String,
    condition_code: String,
    age_of_onset: Int,
  )
}

pub type Severity {
  Low
  Medium
  High
  Critical
}

// ============================================
// RULE TYPES (Loaded once, reused via Partial Application)
// ============================================

/// Car rules: Small dataset, loaded fully into memory
pub type CarRule {
  CarRule(
    brand: String,
    base_multiplier: Float,
    year_factor: Float,
    cc_factor: Float,
  )
}

/// Travel rules: Small dataset, loaded fully into memory
pub type TravelRule {
  TravelRule(
    country: String,
    base_rate: Float,
    risk_level: RiskLevel,
    duration_multiplier: Float,
  )
}

pub type RiskLevel {
  Safe
  Moderate
  Dangerous
  WarZone
}

/// Health rules: LARGE dataset, but loaded as SHARDS
/// Only the relevant shard is loaded based on customer's age bracket
/// This is the KEY optimization for algorithmic scaling
pub type HealthRuleShard {
  HealthRuleShard(
    age_bracket: AgeBracket,
    base_premium: Float,
    condition_rules: Stream(ConditionRule),
    family_risk_rules: Stream(FamilyRiskRule),
  )
}

pub type AgeBracket {
  Child      // 0-17
  YoungAdult // 18-30
  Adult      // 31-50
  Mature     // 51-65
  Senior     // 65+
}

pub type ConditionRule {
  ConditionRule(
    code_pattern: String,
    severity_multiplier: Float,
    chronic_bonus: Float,
    age_decay: Float,  // How much relevance decreases with age of record
  )
}

pub type FamilyRiskRule {
  FamilyRiskRule(
    condition_code: String,
    relation_multiplier: Float,
  )
}

// ============================================
// CALCULATOR TYPES (Higher-Order Functions)
// ============================================
/// Each calculator is a function that has already captured its rules
/// via partial application. This makes the engine completely stateless.

pub type CarCalculator =
  fn(CarInput) -> Float

pub type TravelCalculator =
  fn(TravelInput) -> Float

pub type HealthCalculator =
  fn(HealthInput) -> Float

// ============================================
// ENGINE TYPE
// ============================================

pub type InsuranceEngine {
  InsuranceEngine(
    car_calc: CarCalculator,
    travel_calc: TravelCalculator,
    health_calc: HealthCalculator,
  )
}

// ============================================
// SHARD LOADER TYPE (Lazy loading abstraction)
// ============================================

/// Function type for loading health rule shards on-demand
/// Instead of loading ALL health rules (which could be huge),
/// we only load the shard matching the customer's age bracket
pub type ShardLoader =
  fn(AgeBracket) -> HealthRuleShard
