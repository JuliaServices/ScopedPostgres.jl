# ScopedPostgres.jl

Run [Postgres.jl](https://github.com/JuliaDatabases/Postgres.jl) queries on pooled
connections that a scope carries. `with_db_pool` sets the pool for a block of code, and
`query`, `queryall`, `execute`, and `transaction` inside it check a connection out, use
it, and give it back. No connection object is passed around.

- A bounded pool: callers past the limit wait for a connection. Idle connections older
  than a set age are closed instead of reused.
- Typed rows: ask for a `NamedTuple` (or any struct Postgres.jl can decode into).
- Transactions on one connection, nested ones joining the outer one, and repeatable-read
  snapshots for reads that must agree with each other.
- Work that waits for the commit (`after_commit`), such as sending an email the
  transaction recorded. It never happens when the transaction rolls back.
- A new `SELECT` and every statement in a transaction prepare and run in one round
  trip. Other statements prepare separately on first use so the pool can replace
  a dead connection before sending the write. Repeated statements take one trip.
- The pool retries a statement once on a fresh connection when preparation loses
  the connection or the server rejects a stale prepared statement. Retrying after
  a lost reply is opt-in.
- Reads that don't wait for each other: `spawn_query` and `spawn_queryall` run side by
  side on a few connections, or go out in one round trip inside a transaction or snapshot.
- Counters for the statements and round trips a request makes.
- Written to compile with `juliac --trim`. CI builds a trimmed program and runs it.

## Install

```julia
using Pkg
Pkg.add(url = "https://github.com/JuliaServices/ScopedPostgres.jl")
```

When installing from Git on Julia 1.12, add the Postgres.jl revision listed in
[`Project.toml`](Project.toml) to your environment first. On upgrade, check that
your manifest also picked up the new driver revision. Older Postgres.jl builds
can have the same version number and lack `Postgres.Batch`, which this package needs.

## Example

```julia
using ScopedPostgres

const Item = @NamedTuple{id::String, name::String, size::Union{Int,Nothing}}

ScopedPostgres.with_db_pool("localhost", "app", ENV["PGPASSWORD"], "appdb"; limit = 10) do
    ScopedPostgres.execute("CREATE TABLE IF NOT EXISTS items (id TEXT PRIMARY KEY, name TEXT NOT NULL, size INT)")
    ScopedPostgres.execute("INSERT INTO items VALUES (\$1, \$2, \$3)", ("a", "Alpha", 3))

    # One row as a NamedTuple, or `nothing` when there is none.
    item = ScopedPostgres.query(Item, "SELECT id, name, size FROM items WHERE id = \$1", ("a",))

    # Commits when the block returns, rolls back when it throws.
    ScopedPostgres.transaction() do
        ScopedPostgres.execute("UPDATE items SET size = size + 1 WHERE id = \$1", ("a",))
        ScopedPostgres.execute("INSERT INTO items VALUES (\$1, \$2, \$3)", ("b", "Bravo", nothing))
        # Runs once the block's changes are saved, and not at all if they roll back.
        ScopedPostgres.after_commit(() -> println("saved"))
    end

    ScopedPostgres.queryall(Item, "SELECT id, name, size FROM items ORDER BY id")
end
```

Parameters are a tuple or a `Vector{Any}` of `String`, `Int`,
`Int32`, `Float64`, `Bool`, `Date`, `DateTime`, bytes (`Vector{UInt8}`), `Vector`s of
`String`, `Int`, or `Float64`, and `nothing` or `missing` for NULL. Other types throw an
`ArgumentError`.

A task started inside `with_db_connection` or `transaction` inherits its connection.
Finish it before the block ends.

## Several reads at once

`spawn_query` and `spawn_queryall` start a read without waiting for it, and `fetch` returns
its rows. Spawn every read a result needs before you fetch the first:

```julia
ScopedPostgres.read_snapshot() do
    item = ScopedPostgres.spawn_query(Item, "SELECT id, name, size FROM items WHERE id = \$1", ("a",))
    others = ScopedPostgres.spawn_queryall(Item, "SELECT id, name, size FROM items WHERE id <> \$1", ("a",))
    (item = fetch(item), others = fetch(others))
end
```

In a `transaction` or `read_snapshot`, the first `fetch`, the next statement or a normal
return sends the queued reads together, in order. Only the owning transaction can send
them. A block that throws drops unsent reads. A database error in the batch reaches
the call that sent it and every `fetch` of a read in it. A row decoding error affects only
that read. Outside a transaction, reads can use separate connections up to half the
pool's limit. A `with_db_connection` block runs them in turn on its own connection.

`spawn_read(f, T)` starts any function that reads and returns a `T`. Only the rows
queried inside `f` need database decoders. Even in a trimmed program, `T` can be a
page assembled from several queries or a dictionary. In a `read_snapshot`, readers
ready at the same time send their next queries together. Ten functions with two
small queries each can take two trips instead of twenty:

```julia
ScopedPostgres.read_snapshot() do
    item = ScopedPostgres.spawn_read(() -> load_item(id), ItemPage)
    related = ScopedPostgres.spawn_read(() -> load_related(id), Vector{Item})
    (item = fetch(item), related = fetch(related))
end
```

If you store these handles in typed fields, use `ScopedPostgres.SpawnedRead{T}` for
`spawn_read(f, T)`, `ScopedPostgres.SpawnedRow{T}` for `spawn_query(T, …)`, and
`ScopedPostgres.SpawnedRows{T}` for `spawn_queryall(T, …)`. Fetching the last one
returns a `Vector{T}`.

A snapshot waits for its readers before it returns, even if the block throws. Once
the block ends, a reader cannot start another reader or issue another query. Unblock
readers before leaving the block. In a read-write `transaction`, `spawn_read` runs the
function before it returns.

Inside `with_query_counter`, `query_count()` counts individual statements and
`round_trip_count()` counts a batch as one trip, plus one each to begin and end a
transaction. The latter excludes connection setup, separate write preparation and any
extra trips Postgres.jl needs to send a large batch.

## After a commit

`ScopedPostgres.after_commit(f)` runs `f()` after PostgreSQL confirms the outermost
`transaction` or `read_snapshot` committed, before the call returns. Callbacks run in
registration order. Outside a transaction, `f()` runs immediately. In both cases a
callback failure goes to Julia's `@error` logger and later callbacks still run.
Builds that disable logging, including some trimmed builds, omit the message.

Start a task in the callback if it should outlive the transaction. An enclosing
`with_db_connection` still holds its connection, so finish the task before that block
ends. Registering from a task after its transaction block ends throws `ArgumentError`.

If the commit reply is lost, the write may be saved but the callback won't run.
For work that must survive a disconnect or a crash, record it in the transaction
and use the callback to wake a worker that also checks for pending work.

## Retries

If the connection drops after PostgreSQL commits, the client may never see the
reply. By default the pool returns the error. For a `SELECT` you know is safe to
repeat, pass `retry_on_disconnect = true` to `query`, `queryall`, `execute`, `spawn_query`, or
`spawn_queryall` to allow one retry on a fresh connection.

```julia
ScopedPostgres.query(Item, "SELECT id, name, size FROM items WHERE id = \$1", ("a",);
    retry_on_disconnect = true)
```

Only statements starting with `SELECT` (ignoring case and leading whitespace)
qualify. Leave this option off for calls such as `nextval`, `pg_advisory_lock`,
or a function that writes. A statement starting with `WITH` can write, even
when its final clause is a `SELECT`. A pinned connection (`with_db_connection`,
`transaction`, or `read_snapshot`) never retries a statement.

## Limits

- One connection runs one statement at a time. Tasks that share a connection (started
  inside `with_db_connection` or `transaction`) must not run statements or transactions
  at the same moment. Use `spawn_read` for reads that overlap.
- The server can close an idle connection without the pool knowing. If a statement
  needs no separate prepare, the first sign may be a lost reply. The retry rules
  above apply even if the session was already dead.
- On a first run that combines preparation and execution, PostgreSQL checks the
  parameter count. A mismatch aborts the transaction. Let the error propagate
  out of the block so the driver rolls it back.
- A session setting changed with `SET` stays on the connection for whoever uses it next.
  Use `SET LOCAL` inside `transaction` instead.
- A `DateTime` parameter is read in the session's time zone (`time_zone`, UTC by
  default), while Postgres.jl decodes a `timestamptz` to UTC. With another `time_zone`,
  pass instants as text with an offset.
- `read_snapshot` inside a `transaction` runs in that transaction, at its isolation level.
- Let ScopedPostgres open and finish the outer transaction. `after_commit` throws
  `ArgumentError` if raw SQL or the driver owns it. Rolling back to a savepoint
  leaves registered callbacks in place.
- After `invalidate_schema!`, and while a broken connection is closing, the pool can have
  a few more than `limit` sessions open for a moment.

## Pool settings

`with_db_pool(f, host, user, password, dbname, port = 5432; kwargs...)` takes:

| Keyword | Default | Meaning |
|---|---|---|
| `limit` | `100` | Most connections open at once. |
| `idle_evict_seconds` | `300` | Close a connection unused this long instead of reusing it (`0`: never). |
| `application_name` | `"ScopedPostgres"` | Shown in `pg_stat_activity`. |
| `statement_cache_maxsize` | `1024` | Prepared statements each connection keeps. |
| `prefer_ipv4` | `false` | Connect to the host's IPv4 address, keeping the name for TLS (SNI). |
| `time_zone` | `"UTC"` | Session time zone (`nothing`: the server's). |
| `statement_timeout_ms` | `nothing` | Abort statements running longer than this many milliseconds. |
| `lock_timeout_ms` | `nothing` | Abort statements waiting longer than this many milliseconds for a lock. |
| `idle_in_transaction_session_timeout_ms` | `nothing` | Close sessions idle in a transaction for this many milliseconds. |
| `connect_timeout_seconds` | `0` | Whole seconds per driver connection attempt, including authentication. |
| `read_timeout_seconds` | `0` | Whole seconds to wait for each new chunk of reply data. |
| `timestamps_as_text` | `false` | Decode TIMESTAMP and TIMESTAMPTZ as `String`. |
| `persist` | `false` | Keep the pool open after `f` returns, until `drain!()`. |

The `_ms` timeouts default to the server settings. Pass `0` to turn one off. The pool
sets the requested server timeouts and time zone together when opening a session,
before the first transaction. A session keeps its settings between checkouts.
Use `SET LOCAL` for changes that should last only for one transaction.

The `_seconds` limits run on the client. Both default to `0` (no driver limit).
Neither bounds the wait for a pool slot. With `prefer_ipv4`, the pool resolves
the host before the connection timer starts. The read limit applies after sign-in,
including while the pool configures the session. Each new chunk resets the wait.

A long query can be silent until it finishes. For example, pair
`statement_timeout_ms = 30_000` with `read_timeout_seconds = 40` to give the
server time to report cancellation. Reads that go out in one round trip can stay
silent until the last one finishes, so they share one `read_timeout_seconds` while each
has its own `statement_timeout_ms`. If the reply never arrives, the driver closes
the connection and reports SQLSTATE `08006`. A write may already have committed.
Check its outcome before repeating it. See [Retries](#retries).

## Trimming

The package's own code passes `juliac --trim=safe`. Two paths in Postgres.jl's
dependencies do not on stock Julia yet: Base64's pipes, used by SCRAM password sign-in
(SASLAuth), and Dates' `CompoundPeriod`, used to parse INTERVAL values. CI builds the
trimmed program with `--trim=unsafe-warn`, checks that those are the only verifier
errors, and runs it against a database that signs in without SCRAM.

## Tests

`julia --project -e 'using Pkg; Pkg.test()'`. The tests that need a database run when
`PGHOST` is set (with `PGPORT`, `PGUSER`, `PGPASSWORD`, and `PGDATABASE` as needed).
