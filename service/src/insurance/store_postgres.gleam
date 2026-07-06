//// insurance/store_postgres
////
//// A real Store backed by Postgres (EMR/e-Claim) via pog — plugs into the
//// `resolver.Store` seam without touching the pool/gate/formulas at all
//// (the Store contract stays the same → the hot path still never sees the payload)
////
//// Uses offset paging for the demo; production should use "keyset" (send the
//// last seq instead of offset) because large OFFSETs are slow in Postgres —
//// only the SQL + parameters change, nothing else is affected
////
//// example schema:
////   create table health_records (
////     applicant_id text not null,
////     seq          bigint not null,
////     kind         text not null,   -- 'chronic' | 'claim' | 'routine' | ...
////     weight       int  not null,
////     primary key (applicant_id, seq)
////   );

import gleam/dynamic/decode
import gleam/list
import pog
import insurance/resolver.{type Page, type Row, type Store, Page, Row}
import insurance/types.{type HealthRef, type ResolveError, SourceUnavailable}

/// Build a Store from a pog connection (obtained via pog.named_connection bound to the pool)
pub fn store(conn: pog.Connection) -> Store {
  fn(ref: HealthRef, offset: Int, batch: Int) -> Result(Page, ResolveError) {
    let sql =
      "select kind, weight
         from health_records
        where applicant_id = $1
        order by seq
        limit $2 offset $3"

    let query =
      pog.query(sql)
      |> pog.parameter(pog.text(ref.applicant_id))
      |> pog.parameter(pog.int(batch))
      |> pog.parameter(pog.int(offset))
      |> pog.returning(row_decoder())

    case pog.execute(query, conn) {
      Ok(returned) ->
        // got a full batch = we can infer there's another page → cursor keeps going
        Ok(Page(rows: returned.rows, more: list.length(returned.rows) >= batch))

      // any error (e.g. ConnectionUnavailable) → let the resolver report a fail to the breaker
      // production should split out pog.QueryError:
      //   ConnectionUnavailable → SourceUnavailable (retry/breaker)
      //   PostgresqlError(sqlstate ...) → Corrupt/NotFound based on the code
      Error(_) -> Error(SourceUnavailable)
    }
  }
}

/// decode a row (kind, weight) → resolver.Row  (pog's positional tuple)
fn row_decoder() -> decode.Decoder(Row) {
  use kind <- decode.field(0, decode.string)
  use weight <- decode.field(1, decode.int)
  decode.success(Row(kind: kind, weight: weight))
}
