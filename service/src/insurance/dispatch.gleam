//// insurance/dispatch
////
//// The heart of dispatch: exhaustive pattern matching (compiler checks every variant)
//// — entirely pure, no effects
////
//// Car/Travel: small input → price computed immediately, returns `Sync(result)`
//// Health: returns `Async(ref)` — holds only a reference, "never touches" the large data payload
////         (resolving + computing happens in the OTP layer outside the hot path)
////
//// This is the point that proves A→B at the type level: the large payload is
//// structurally unreachable from here

import insurance/pricing
import insurance/types.{type QuoteRequest, type Route, Async, Car, Health, Sync, Travel}

pub fn route(request: QuoteRequest) -> Route {
  case request {
    Car(input) -> Sync(pricing.car_price(input))
    Travel(input) -> Sync(pricing.travel_price(input))
    Health(ref) -> Async(ref)
  }
}
