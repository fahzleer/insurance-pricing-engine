# Insurance Engine Architecture

## 1. Problem Statement

Design a single function that accepts 3 insurance types (Car, Travel, Health) and routes to the correct calculator. The critical constraint: **Health data is massive** (years of medical records, potentially 10MB+ JSON) while Car/Travel are lightweight (a few strings/numbers).

If we throw all data into a generic function, Health's massive payload will:
- **Spike memory** by parsing the entire JSON into a struct
- **Increase latency** by validating irrelevant fields
- **Couple** the simple Car/Travel logic to Health complexity
- **Kill throughput** under concurrent load

## 2. The Gap: Point A → Point B

### Point A (Input)
- Customer sends JSON: `{"type": "health", "medical_history": [1000 records...]}`
- 10MB of data including: old flu records, childhood diseases, routine checkups

### Point B (Calculation)
- Formula: `base_premium × age_factor × risk_score`
- Risk score needs: age (1 int) + active chronic conditions (few records) + recent relevant history (5 years) + family history (few records)

### The Gap (What's Wrong with Naive Approach)
1. **Noise**: 90% of the 10MB data is irrelevant (old flu, childhood diseases)
2. **Memory**: Parsing all 10MB into a struct before filtering wastes RAM
3. **Coupling**: A generic function must understand ALL health fields, polluting Car/Travel paths
4. **Latency**: Must validate all 1000 records before starting calculation

## 3. Solution: Functional Architecture with 4 Pillars

### Pillar 1: Algebraic Data Types (ADT) — Type Safety at Compile Time

```gleam
type InsuranceRequest = Car(CarInput) | Travel(TravelInput) | Health(HealthInput)
```

Instead of `calculate(json: any)`, we use a **Tagged Union**. The compiler knows exactly which type each request is. Health's massive Stream NEVER leaks into Car/Travel paths.

### Pillar 2: Lazy Streams — Memory Optimization

```gleam
type HealthInput {
  medical_history: Stream(MedicalRecord),  // NOT List!
}
```

Health data is wrapped in a **Lazy Stream**:
- Records are parsed **one at a time** from JSON
- Filtered **immediately** (only chronic + recent records pass through)
- Folded with **running total** — no intermediate list is ever created
- Memory usage stays **O(1)** regardless of input size

### Pillar 3: Partial Application — CPU Optimization

```gleam
// Startup: Load rules once
let car_calc = build_car_calculator(rules)  // Rules captured in closure

// Per request: Only customer data
let premium = car_calc(customer_input)        // O(1) lookup
```

**Car/Travel**: Small rules loaded fully into memory at startup. Calculator is a closure that captured the lookup table.

**Health**: Rules are **sharded by age bracket**. Only the relevant shard is loaded per request. A 35-year-old customer only triggers loading of the "Adult" shard, not all age brackets.

### Pillar 4: Early Termination — Latency Optimization

```gleam
stream.fold_until(history, 0.0, fn(acc, record) {
  let new_acc = acc + risk_score(record)
  case new_acc >= threshold {
    True  -> #(new_acc, True)   // STOP! Already high risk
    False -> #(new_acc, False)  // Continue
  }
})
```

If a customer's risk score exceeds the threshold mid-calculation, we **stop immediately**. No need to process the remaining 900 records.

## 4. Algorithmic Scaling — How It Handles the Bottleneck

### Bottleneck 1: Memory (Health payload too large)
**Fix**: Stream processing — only 1 record in memory at a time

### Bottleneck 2: CPU (Too many records to process)
**Fix**: Early termination + relevance filtering — skip 80% of records instantly

### Bottleneck 3: I/O (Loading all health rules)
**Fix**: Shard loading — only load 1/5th of rules (by age bracket)

### Bottleneck 4: Throughput (Concurrent requests)
**Fix**: Stateless pure functions — Kubernetes can auto-scale pods horizontally

### Bottleneck 5: Algorithmic (Single-threaded processing)
**Fix**: Chunking — medical history can be split into chunks and processed in parallel (Map-Reduce), then combined

## 5. File Structure

```
src/
  stream.gleam      # Lazy stream implementation (core optimization)
  types.gleam       # ADT definitions (domain model)
  car.gleam         # Lightweight calculator (O(1) lookup)
  travel.gleam      # Lightweight calculator (O(1) lookup)
  health.gleam      # Heavy calculator with streaming + early exit
  engine.gleam      # Single entry point (dispatcher)
  main.gleam        # Demo
```

## 6. Performance Characteristics

| Metric | Car | Travel | Health |
|--------|-----|--------|--------|
| Input Size | ~50 bytes | ~50 bytes | ~10MB |
| Memory Usage | O(1) | O(1) | O(1) (stream) |
| Rule Loading | O(1) at startup | O(1) at startup | O(1) per request (shard) |
| Calculation | O(1) | O(1) | O(k) where k = relevant records |
| Early Termination | N/A | N/A | Yes (stops at threshold) |
| Parallelizable | Yes | Yes | Yes (chunking) |

## 7. How to Scale Automatically

### Horizontal Scaling (Stateless)
- All calculators are pure functions: `input -> output`
- No shared state, no global variables
- Deploy behind load balancer → auto-scale pods

### Algorithmic Scaling (Sharding)
- Health rules are pre-sharded by age bracket
- Each shard can be cached independently in Redis
- Medical history can be chunked and processed in parallel
- Results are combined via Map-Reduce pattern

## 8. Why Gleam?

Gleam enforces:
- **Immutability**: No accidental mutation of shared state
- **Exhaustive pattern matching**: Compiler ensures all insurance types are handled
- **Type safety**: HealthInput cannot accidentally flow to Car calculator
- **Tail-call optimization**: Stream processing is stack-safe for large inputs
