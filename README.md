# insurance-pricing-engine

Three independent Gleam implementations of the same problem: price 3 insurance
types (car, travel, health) through a single entry point, without letting the
large payload behind health (years of medical records) leak into the
car/travel hot path. Each project answers that problem at a different level
of production-readiness — they are not competing alternatives, they are a
progression.

| Project | What it demonstrates |
|---|---|
| [`core/`](core/README.md) | Pure functional core — no OTP, no concurrency. Tagged-union dispatch, a lazy stream for medical history, rule sharding by age bracket, and early-termination risk scoring. |
| [`pool/`](pool/README.md) | Adds a real OTP layer on top of the same idea — an elastic, supervised worker pool that folds health data in parallel, with crash-safe requeueing and idle-based scale-down. Also introduces underwriting decline as a typed `Result`. |
| [`service/`](service/README.md) | Production-hardened service — backpressure, per-job deadlines, a circuit breaker per data source, a Postgres-backed resolver, and a `/metrics` + `/health` HTTP endpoint for Prometheus/HPA. |

## Clone & run

```sh
git clone https://github.com/fahzleer/insurance-pricing-engine.git
cd insurance-pricing-engine
```

Each project is its own Gleam package (own `gleam.toml`, own dependencies) —
`cd` into one and run it from there. Gleam has no monorepo/workspace concept,
so there's no single root-level command that builds or runs all three.

None of the three projects has a source file named after its package, so
`gleam run` with no arguments won't find an entry point on its own — pass the
module explicitly with `-m`:

```sh
cd core    && gleam run -m main             # pure functional demo
cd pool    && gleam run -m insurance        # pure pricing + decline demo
cd pool    && gleam run -m worker_pool      # OTP worker-pool demo
cd service && gleam run -m insurance/app    # hardened service demo (serves :8080/metrics + /health)
```

Tests run normally with no extra flags, since each project's test module is
named after its package:

```sh
cd core    && gleam test
cd pool    && gleam test
cd service && gleam test
```

## Requirements

Gleam 1.4.1+ and Erlang/OTP 25+ (targets `erlang`). `service` additionally
needs network access to Hex to resolve `mist`/`pog`/`wisp` and, for
`start_production`, a reachable Postgres instance.

## License

[MIT](LICENSE)
