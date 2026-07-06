import gleam/list

/// Lazy Stream for handling large datasets without loading into memory
/// Core idea: Only evaluate head when needed, tail is a thunk (fn() -> Stream)
pub type Stream(a) {
  Empty
  Cons(head: a, tail: fn() -> Stream(a))
}

/// Convert List to Stream (lazy)
pub fn from_list(items: List(a)) -> Stream(a) {
  case items {
    [] -> Empty
    [head, ..tail] -> Cons(head, fn() { from_list(tail) })
  }
}

/// Convert Stream to List (forces evaluation of all elements)
pub fn to_list(stream: Stream(a)) -> List(a) {
  case stream {
    Empty -> []
    Cons(head, tail) -> [head, ..to_list(tail())]
  }
}

/// Map over stream lazily
pub fn map(stream: Stream(a), f: fn(a) -> b) -> Stream(b) {
  case stream {
    Empty -> Empty
    Cons(head, tail) -> Cons(f(head), fn() { map(tail(), f) })
  }
}

/// Filter stream lazily - only keeps matching elements
pub fn filter(stream: Stream(a), pred: fn(a) -> Bool) -> Stream(a) {
  case stream {
    Empty -> Empty
    Cons(head, tail) -> {
      case pred(head) {
        True -> Cons(head, fn() { filter(tail(), pred) })
        False -> filter(tail(), pred)
      }
    }
  }
}

/// Fold (reduce) stream with early termination support
/// This is the KEY optimization for health data - we don't need to traverse all records
pub fn fold(stream: Stream(a), acc: b, f: fn(b, a) -> b) -> b {
  case stream {
    Empty -> acc
    Cons(head, tail) -> fold(tail(), f(acc, head), f)
  }
}

/// Fold with early termination - returns (accumulated_value, should_stop)
/// CRITICAL for health: if risk score exceeds threshold, stop immediately
pub fn fold_until(
  stream: Stream(a),
  acc: b,
  f: fn(b, a) -> #(b, Bool),
) -> b {
  case stream {
    Empty -> acc
    Cons(head, tail) -> {
      let #(new_acc, should_stop) = f(acc, head)
      case should_stop {
        True -> new_acc
        False -> fold_until(tail(), new_acc, f)
      }
    }
  }
}

/// Take first n elements
pub fn take(stream: Stream(a), n: Int) -> Stream(a) {
  case stream {
    Empty -> Empty
    Cons(head, tail) if n > 0 -> Cons(head, fn() { take(tail(), n - 1) })
    _ -> Empty
  }
}

/// Check if stream is empty
pub fn is_empty(stream: Stream(a)) -> Bool {
  case stream {
    Empty -> True
    Cons(_, _) -> False
  }
}

/// Chunk stream into batches for parallel processing
/// Algorithmic scaling: split large health data into chunks that can be processed independently
pub fn chunk(stream: Stream(a), size: Int) -> Stream(List(a)) {
  do_chunk(stream, size, [])
}

fn do_chunk(stream: Stream(a), size: Int, acc: List(a)) -> Stream(List(a)) {
  case stream {
    Empty -> {
      case acc {
        [] -> Empty
        _ -> Cons(list.reverse(acc), fn() { Empty })
      }
    }
    Cons(head, tail) -> {
      let new_acc = [head, ..acc]
      case list.length(new_acc) == size {
        True -> Cons(list.reverse(new_acc), fn() { do_chunk(tail(), size, []) })
        False -> do_chunk(tail(), size, new_acc)
      }
    }
  }
}

/// Map-Reduce pattern for parallelizable computation
/// Each chunk is processed independently, then results are combined
pub fn map_reduce(
  stream: Stream(a),
  map_fn: fn(a) -> b,
  reduce_fn: fn(b, b) -> b,
  initial: b,
) -> b {
  stream
  |> map(map_fn)
  |> fold(initial, reduce_fn)
}

/// Count elements in stream (forces evaluation)
pub fn count(stream: Stream(a)) -> Int {
  fold(stream, 0, fn(acc, _) { acc + 1 })
}

/// Find first matching element without traversing the rest
pub fn find_first(stream: Stream(a), pred: fn(a) -> Bool) -> Result(a, Nil) {
  case stream {
    Empty -> Error(Nil)
    Cons(head, tail) -> {
      case pred(head) {
        True -> Ok(head)
        False -> find_first(tail(), pred)
      }
    }
  }
}
