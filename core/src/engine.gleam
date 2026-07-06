import types.{
  type InsuranceRequest, type InsuranceEngine,
  type CarCalculator, type TravelCalculator, type HealthCalculator,
  CarRequest, TravelRequest, HealthRequest,
  InsuranceEngine,
}

// ============================================
// INSURANCE ENGINE - SINGLE ENTRY POINT
// ============================================
// This is the ONLY function that "sees" all 3 insurance types
// It does NOT process data itself - it dispatches to specialized calculators
// 
// KEY DESIGN: The engine is a PURE FUNCTION with no side effects
// All heavy lifting is delegated to the calculators which are injected
// via dependency injection (Higher-Order Functions)

/// Build the engine by injecting pre-configured calculators
/// Each calculator has already captured its rules via partial application
pub fn build_engine(
  car_calc: CarCalculator,
  travel_calc: TravelCalculator,
  health_calc: HealthCalculator,
) -> InsuranceEngine {
  InsuranceEngine(car_calc, travel_calc, health_calc)
}

/// SINGLE ENTRY POINT: calculate_premium
/// 
/// This function receives ANY insurance request and routes it to the correct calculator.
/// 
/// CRITICAL: The Health data NEVER touches the Car or Travel path.
/// The pattern matching ensures that HealthInput (which contains massive Streams)
/// only flows to the health calculator. Car and Travel inputs remain lightweight.
///
/// Performance guarantee:
/// - Car: O(1) lookup + O(1) calculation
/// - Travel: O(1) lookup + O(1) calculation  
/// - Health: O(1) shard load + O(k) stream processing where k = relevant records
///   (NOT O(n) where n = total records)
pub fn calculate_premium(
  engine: InsuranceEngine,
  request: InsuranceRequest,
) -> Float {
  case request {
    // Car path: lightweight, direct calculation
    CarRequest(input) -> engine.car_calc(input)

    // Travel path: lightweight, direct calculation
    TravelRequest(input) -> engine.travel_calc(input)

    // Health path: heavy data, but calculator handles streaming internally
    // The engine doesn't know HOW health is calculated - it just delegates
    HealthRequest(input) -> engine.health_calc(input)
  }
}

// ============================================
// BATCH PROCESSING (Algorithmic Scaling)
// ============================================
/// Process multiple requests sequentially
/// In production, this can be parallelized because each request is independent
/// (pure functions, no shared state)
pub fn calculate_batch(
  engine: InsuranceEngine,
  requests: List(InsuranceRequest),
) -> List(Float) {
  case requests {
    [] -> []
    [req, ..rest] -> [
      calculate_premium(engine, req),
      ..calculate_batch(engine, rest)
    ]
  }
}

// ============================================
// STREAM PROCESSING (For massive throughput)
// ============================================
/// Process a stream of requests - designed for message queues (Kafka, etc.)
/// Each request is processed independently, results are accumulated
/// This is tail-recursive and stack-safe for large batches
pub fn calculate_stream(
  engine: InsuranceEngine,
  requests: List(InsuranceRequest),
  acc: List(Float),
) -> List(Float) {
  case requests {
    [] -> reverse_list(acc)
    [req, ..rest] -> {
      let result = calculate_premium(engine, req)
      calculate_stream(engine, rest, [result, ..acc])
    }
  }
}

fn reverse_list(list: List(a)) -> List(a) {
  do_reverse(list, [])
}

fn do_reverse(list: List(a), acc: List(a)) -> List(a) {
  case list {
    [] -> acc
    [head, ..tail] -> do_reverse(tail, [head, ..acc])
  }
}
