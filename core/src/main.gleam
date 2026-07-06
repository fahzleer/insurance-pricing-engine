import types.{
  CarInput, TravelInput, HealthInput, MedicalRecord, Condition, FamilyCondition,
  CarRule, TravelRule, HealthRuleShard, ConditionRule, FamilyRiskRule,
  CarRequest, TravelRequest, HealthRequest,
  Low, Medium, Safe, Moderate, Dangerous,
  Male, YoungAdult, Adult,
  type InsuranceEngine,
}
import stream
import car
import travel
import health
import engine
import gleam/io
import gleam/float
import gleam/list
import gleam/string

// ============================================
// DEMO: How to use the Insurance Engine
// ============================================

pub fn main() {
  // Step 1: Build calculators with their rules (partial application)
  let insurance_engine = build_demo_engine()

  // Step 2: Create sample requests
  let car_request = create_car_request()
  let travel_request = create_travel_request()
  let health_request = create_health_request()

  // Step 3: Calculate premiums through the single entry point
  let car_premium = engine.calculate_premium(insurance_engine, car_request)
  let travel_premium = engine.calculate_premium(insurance_engine, travel_request)
  let health_premium = engine.calculate_premium(insurance_engine, health_request)

  // Step 4: Batch processing demo
  let batch_requests = [car_request, travel_request, health_request]
  let batch_results = engine.calculate_batch(insurance_engine, batch_requests)

  io.println("Car premium (Ferrari, 2023, 4000cc):    " <> float.to_string(car_premium))
  io.println("Travel premium (France, 7 days):        " <> float.to_string(travel_premium))
  io.println("Health premium (age 35, medical history): " <> float.to_string(health_premium))
  io.println(
    "Batch results:                          ["
    <> string.join(list.map(batch_results, float.to_string), ", ")
    <> "]",
  )

  // Return results for inspection
  #(
    car_premium,
    travel_premium,
    health_premium,
    batch_results,
  )
}

// ============================================
// SETUP: Build Engine with Partial Application
// ============================================

fn build_demo_engine() -> InsuranceEngine {
  // --- Car Rules (Small, in-memory) ---
  let car_rules = [
    CarRule("Toyota", 1.0, 1.0, 1.0),
    CarRule("Ferrari", 5.0, 1.2, 2.0),
    CarRule("Honda", 0.9, 1.0, 0.9),
    CarRule("BMW", 1.8, 1.1, 1.5),
  ]

  // --- Travel Rules (Small, in-memory) ---
  let travel_rules = [
    TravelRule("China", 30.0, Safe, 1.0),
    TravelRule("France", 80.0, Moderate, 1.2),
    TravelRule("Thailand", 40.0, Safe, 1.0),
    TravelRule("Syria", 200.0, Dangerous, 3.0),
  ]

  // --- Health Shard Loader (Lazy, on-demand) ---
  // In production, this would fetch from Redis/Database
  // Only the relevant shard is loaded per request
  let health_shard_loader = fn(bracket) {
    case bracket {
      YoungAdult -> HealthRuleShard(
        YoungAdult,
        800.0,  // Base premium for young adults
        stream.from_list([
          ConditionRule("DIABETES", 2.0, 1.5, 0.9),
          ConditionRule("HYPERTENSION", 1.5, 1.2, 0.95),
          ConditionRule("ASTHMA", 1.3, 1.0, 0.95),
        ]),
        stream.from_list([
          FamilyRiskRule("HEART_DISEASE", 0.5),
          FamilyRiskRule("DIABETES", 0.4),
        ]),
      )
      Adult -> HealthRuleShard(
        Adult,
        1200.0,  // Base premium for adults
        stream.from_list([
          ConditionRule("DIABETES", 2.5, 1.8, 0.85),
          ConditionRule("HYPERTENSION", 2.0, 1.5, 0.9),
          ConditionRule("CANCER", 5.0, 2.0, 0.8),
        ]),
        stream.from_list([
          FamilyRiskRule("HEART_DISEASE", 0.6),
          FamilyRiskRule("CANCER", 0.7),
        ]),
      )
      _ -> HealthRuleShard(
        bracket,
        1000.0,
        stream.from_list([]),
        stream.from_list([]),
      )
    }
  }

  // Build calculators via partial application
  // Rules are "baked in" - the calculators are now pure functions
  let car_calc = car.build_car_calculator(car_rules)
  let travel_calc = travel.build_travel_calculator(travel_rules)
  let health_calc = health.build_health_calculator(health_shard_loader)

  // Build the engine
  engine.build_engine(car_calc, travel_calc, health_calc)
}

// ============================================
// SAMPLE REQUESTS
// ============================================

fn create_car_request() {
  let car_input = CarInput("Ferrari", 2023, 4000, True)
  CarRequest(car_input)
}

fn create_travel_request() {
  let travel_input = TravelInput("France", 7, False, 2)
  TravelRequest(travel_input)
}

fn create_health_request() {
  // Simulate a customer with extensive medical history
  // In production, this would be parsed from JSON as a Stream
  // Here we simulate with a list converted to Stream

  let medical_history = stream.from_list([
    // Recent records (relevant)
    MedicalRecord(2024, "FLU", Low, False),
    MedicalRecord(2023, "HYPERTENSION", Medium, True),
    MedicalRecord(2023, "COVID19", Low, False),

    // Older records (some relevant if chronic)
    MedicalRecord(2021, "BROKEN_ARM", Low, False),
    MedicalRecord(2020, "ALLERGY", Low, False),
    MedicalRecord(2019, "APPENDICITIS", Medium, False),

    // Very old (should be filtered out by is_relevant_record)
    MedicalRecord(2015, "CHICKENPOX", Low, False),
    MedicalRecord(2012, "FLU", Low, False),
  ])

  let current_conditions = stream.from_list([
    Condition("HYPERTENSION", 2023, Medium, True),
  ])

  let family_history = stream.from_list([
    FamilyCondition("father", "HEART_DISEASE", 55),
    FamilyCondition("mother", "DIABETES", 60),
  ])

  let health_input = HealthInput(35, Male, medical_history, current_conditions, family_history)
  HealthRequest(health_input)
}
