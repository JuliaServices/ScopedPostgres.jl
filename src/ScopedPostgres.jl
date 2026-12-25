"""
    ScopedPostgres

Run [Postgres.jl](https://github.com/JuliaDatabases/Postgres.jl) queries on pooled
connections that a scope carries: [`with_db_pool`](@ref) sets the pool for a block of
code, and [`query`](@ref), [`queryall`](@ref), [`execute`](@ref), [`transaction`](@ref),
and [`read_snapshot`](@ref) inside it check a connection out, use it, and give it back.
A stale session or a connection lost during preparation can be retried once on a
fresh connection. Retrying a `SELECT` after a lost reply requires `retry_on_disconnect = true`.
The code is written to compile with `juliac --trim=safe`.
"""
module ScopedPostgres

using Dates, Postgres, DBInterface, Sockets
using Durations: Timestamp
using Base.ScopedValues: ScopedValue, @with

# The concrete connection type, so pool code stays statically typed.
const PgConnection = Postgres.Connection{Postgres.Statement{Postgres.PostgresStyle}, Postgres.PostgresStyle}

"""
The SQLSTATE code of a PostgreSQL error, such as `\"23505\"`, or `nothing` for other errors.
Looks through a [`StatementNotRun`](@ref) to the error it wraps.
"""
sqlstate(err)::Union{String,Nothing} = (e = _pg_cause(err)) isa Postgres.Error ? e.code : nothing

"The constraint a PostgreSQL error names, or `nothing`. Looks through a [`StatementNotRun`](@ref)."
constraint_name(err)::Union{String,Nothing} = (e = _pg_cause(err)) isa Postgres.Error ? e.constraint : nothing

_pg_cause(err) = err isa StatementNotRun ? err.cause : err

"A bounded pool of connections to one database, made by [`with_db_pool`](@ref)."
mutable struct DBPool
    host::String
    user::String
    password::String
    dbname::String
    port::Int
    application_name::String
    idle_evict_seconds::Float64
    limit::Int
    statement_cache_maxsize::Int
    prefer_ipv4::Bool
    time_zone::Union{String,Nothing}
    connect_timeout_seconds::Int
    read_timeout_seconds::Int
    timeout_settings::Union{String,Nothing}
    timestamps_as_text::Bool
    condition::Threads.Condition
    idle::Vector{PgConnection}
    active::IdDict{PgConnection,Nothing}
    schema_generation::Int
    connection_generations::IdDict{PgConnection,Int}
    in_use::Int
    draining::Threads.Atomic{Bool}
end

const DB_POOL = ScopedValue{DBPool}()
const DB_CONNECTION = ScopedValue{PgConnection}()

struct _QueryCounter
    statements::Threads.Atomic{Int}
    round_trips::Threads.Atomic{Int}
end
_QueryCounter() = _QueryCounter(Threads.Atomic{Int}(0), Threads.Atomic{Int}(0))

const QUERY_COUNTER = ScopedValue{_QueryCounter}()

"""
    with_query_counter(f)

Run `f()` counting the [`query`](@ref), [`queryall`](@ref), and [`execute`](@ref) calls
inside it, spawned ones included. Read the counts with [`query_count`](@ref) and
[`round_trip_count`](@ref). A retry counts again.
"""
with_query_counter(f) = @with QUERY_COUNTER => _QueryCounter() f()

"The number of statements run so far inside the current [`with_query_counter`](@ref), or 0 outside one."
query_count() = isassigned(QUERY_COUNTER) ? QUERY_COUNTER[].statements[] : 0

"""
    round_trip_count() -> Int

Count one trip per statement or batch and one each to begin and end a transaction.
Returns 0 outside [`with_query_counter`](@ref). This counts calls to the driver. It
excludes connection setup, separate write preparation and any extra trips the driver
needs to send a large batch.
"""
round_trip_count() = isassigned(QUERY_COUNTER) ? QUERY_COUNTER[].round_trips[] : 0

_count_query!() = isassigned(QUERY_COUNTER) && Threads.atomic_add!(QUERY_COUNTER[].statements, 1)
_count_round_trip!() = isassigned(QUERY_COUNTER) && Threads.atomic_add!(QUERY_COUNTER[].round_trips, 1)

const _LIVE_POOLS = IdDict{DBPool,Nothing}()
const _LIVE_POOLS_LOCK = ReentrantLock()

# Run `f()` holding the pool's lock. `lock(f, ::Threads.Condition)` hands `f` on
# without specializing on it, which Julia 1.14's trim verifier cannot resolve.
function _locked(f::F, pool::DBPool) where {F}
    lock(pool.condition)
    try
        return f()
    finally
        unlock(pool.condition)
    end
end

function _register_pool!(pool::DBPool)
    lock(() -> (_LIVE_POOLS[pool] = nothing), _LIVE_POOLS_LOCK)
    return pool
end

"""
    with_db_pool(f, host, user, password, dbname, port = 5432; kwargs...)

Run `f()` with a pool of connections to the database, so the [`query`](@ref),
[`queryall`](@ref), [`execute`](@ref), and [`transaction`](@ref) calls inside it use the
pool. Connections open on first use. When `f` returns or throws, the pool closes its
connections, unless `persist = true` and `f` returned normally (a server keeps its pool
until [`drain!`](@ref)).

Keywords:
- `limit = 100`: the most connections open at once. Callers past it wait for one.
- `idle_evict_seconds = 300`: a connection unused this long is closed instead of reused,
  for servers or proxies that drop idle sessions. `0` keeps idle connections.
- `application_name = "ScopedPostgres"`: shown in `pg_stat_activity`.
- `statement_cache_maxsize = 1024`: prepared statements each connection keeps. Set it
  above the number of distinct SQL strings the program runs, or hot statements get
  prepared again.
- `prefer_ipv4 = false`: resolve the host to an IPv4 address and connect to that, keeping
  the host name for TLS (SNI). Falls back to the name when it does not resolve.
- `time_zone = "UTC"`: the session time zone set on each new connection (`nothing`
  leaves the server default). TIMESTAMPTZ values are rendered in it.
- `statement_timeout_ms`, `lock_timeout_ms` and `idle_in_transaction_session_timeout_ms`:
  PostgreSQL timeouts in milliseconds. The default `nothing` leaves each server
  setting alone. Use `0` to disable a timeout. These apply to new sessions
  before the first statement or transaction.
- `connect_timeout_seconds = 0`: whole seconds per driver connection attempt, including
  authentication. Waiting for a pool slot and the pool's optional IPv4 lookup happen
  before this timer starts. `0` disables the limit.
- `read_timeout_seconds = 0`: whole seconds to wait for each new chunk of reply data
  after sign-in. `0` disables the limit. A query can be silent until it finishes, so
  allow time for the server to report cancellation (for example, 40 seconds for
  `statement_timeout_ms = 30_000`). On expiry the driver closes the connection.
  A write may have committed. The retry rules in [`query`](@ref) apply.
- `timestamps_as_text = false`: decode TIMESTAMP and TIMESTAMPTZ columns as `String`
  instead of `DateTime`, for programs that parse them themselves.
"""
function with_db_pool(f, host::String, user::String, password::String, dbname::String, port::Int = 5432;
                      persist::Bool = false, limit::Int = 100, idle_evict_seconds::Real = 300.0,
                      application_name::String = "ScopedPostgres", statement_cache_maxsize::Int = 1024,
                      prefer_ipv4::Bool = false, time_zone::Union{String,Nothing} = "UTC",
                      statement_timeout_ms::Union{Int,Nothing} = nothing,
                      lock_timeout_ms::Union{Int,Nothing} = nothing,
                      idle_in_transaction_session_timeout_ms::Union{Int,Nothing} = nothing,
                      connect_timeout_seconds::Int = 0, read_timeout_seconds::Int = 0,
                      timestamps_as_text::Bool = false)
    # The block's queries would otherwise run on the outer pool's connection.
    isassigned(DB_CONNECTION) && throw(ArgumentError(
        "with_db_pool cannot open inside a with_db_connection or transaction block"))
    limit > 0 || throw(ArgumentError("limit must be a positive integer, got $limit"))
    idle_evict_seconds >= 0 ||
        throw(ArgumentError("idle_evict_seconds must be a non-negative number, got $idle_evict_seconds"))
    statement_cache_maxsize > 0 ||
        throw(ArgumentError("statement_cache_maxsize must be a positive integer, got $statement_cache_maxsize"))
    connect_timeout_seconds >= 0 ||
        throw(ArgumentError("connect_timeout_seconds must not be negative, got $connect_timeout_seconds"))
    read_timeout_seconds >= 0 ||
        throw(ArgumentError("read_timeout_seconds must not be negative, got $read_timeout_seconds"))
    time_zone === nothing || occursin(r"^[A-Za-z0-9_+\-/:.]+$", time_zone) ||
        throw(ArgumentError("time_zone must be a time zone name such as \"UTC\" or \"America/Denver\""))
    pool = _register_pool!(DBPool(
        host,
        user,
        password,
        dbname,
        port,
        application_name,
        Float64(idle_evict_seconds),
        limit,
        statement_cache_maxsize,
        prefer_ipv4,
        time_zone,
        connect_timeout_seconds,
        read_timeout_seconds,
        _timeout_settings(statement_timeout_ms, lock_timeout_ms, idle_in_transaction_session_timeout_ms),
        timestamps_as_text,
        Threads.Condition(),
        PgConnection[],
        IdDict{PgConnection,Nothing}(),
        0,
        IdDict{PgConnection,Int}(),
        0,
        Threads.Atomic{Bool}(false),
    ))
    completed = false
    try
        result = @with DB_POOL => pool f()
        completed = true
        return result
    finally
        (!persist || !completed) && drain!(pool)
    end
end

function _get_db_pool()
    isassigned(DB_POOL) || error("No database pool set. Run this inside `with_db_pool`.")
    return DB_POOL[]
end

"The current pool's `limit`."
pool_limit() = _get_db_pool().limit

"The current pool's `limit`, the connections checked out (`in_use`), and the idle ones kept (`in_pool`)."
function pool_stats()
    pool = _get_db_pool()
    return _locked(pool) do
        (limit = pool.limit, in_use = pool.in_use, in_pool = length(pool.idle))
    end
end

# Only fixed setting names and validated integers enter this SQL. Build it
# once per pool, so callers do not have to configure or track checkouts.
function _timeout_settings(stmt, wait, idle)
    stmt === nothing && wait === nothing && idle === nothing && return nothing
    settings = String[]
    for (name, ms) in (("statement_timeout", stmt), ("lock_timeout", wait),
                       ("idle_in_transaction_session_timeout", idle))
        ms === nothing && continue
        0 <= ms <= typemax(Int32) ||
            throw(ArgumentError("$(name)_ms must be between 0 and $(typemax(Int32))"))
        push!(settings, "pg_catalog.set_config('$name', '$ms', false) AS $name")
    end
    return join(settings, ", ")
end

function _configure_session!(conn::PgConnection, pool::DBPool)
    zone = pool.time_zone
    settings = pool.timeout_settings
    if settings === nothing
        zone === nothing || DBInterface.execute(conn, string("SET TIME ZONE '", zone, "'"))
        return
    end
    # Apply all settings in the same round trip, before a transaction can
    # roll them back or a snapshot can restrict what statements may run.
    prefix = zone === nothing ? "SELECT " : "SELECT pg_catalog.set_config('TimeZone', '$zone', false), "
    try
        DBInterface.execute(conn, string(prefix, settings))
    catch e
        # No user statement has reached this connection yet.
        e isa Exception ? throw(StatementNotRun(e)) : rethrow()
    end
    return
end

function connect(pool::DBPool)::PgConnection
    pool.draining[] && error("Database pool is shutting down")
    # With `prefer_ipv4`, resolve with libc and dial the IPv4 address, keeping TLS
    # SNI on the host name (some hosted databases route by SNI). On hosts with an
    # unreliable IPv6 route or resolver, libc and IPv4 work consistently. Falls back
    # to the host name when resolution fails (it is already an IP, or a local name).
    resolved = pool.prefer_ipv4 ? try
        string(Sockets.getaddrinfo(pool.host, Sockets.IPv4))
    catch
        nothing
    end : nothing
    # Keep the keyword types concrete for juliac --trim. The SNI path always
    # passes a String and the other path omits sslservername.
    kwargs = (; dbname=pool.dbname, port=pool.port, application_name=pool.application_name,
              connect_timeout=pool.connect_timeout_seconds, read_timeout=pool.read_timeout_seconds,
              statement_cache_maxsize=pool.statement_cache_maxsize)
    conn = if resolved === nothing
        DBInterface.connect(Postgres.Connection, pool.host, pool.user, pool.password; kwargs...)
    else
        DBInterface.connect(Postgres.Connection, resolved, pool.user, pool.password; sslservername=pool.host, kwargs...)
    end::PgConnection
    try
        _configure_session!(conn, pool)
        if pool.timestamps_as_text
            # TIMESTAMP (1114) and TIMESTAMPTZ (1184) arrive as the server's text.
            conn.type_registry[1114] = Postgres.API.TypeInfo(String, nothing)
            conn.type_registry[1184] = Postgres.API.TypeInfo(String, nothing)
        end
        return conn
    catch
        _close_connection!(conn)
        rethrow()
    end
end

# A server or proxy can reap idle connections, which may still look open locally.
# `idle_evict_seconds` closes them first; keep it longer than a normal gap between
# requests so statement caches survive routine pauses. 0 relies entirely on the
# first-use retry policy.
const _LAST_RELEASED = Dict{UInt,Float64}()
const _LAST_RELEASED_LOCK = ReentrantLock()

function _mark_released!(conn::PgConnection)
    lock(() -> (_LAST_RELEASED[objectid(conn)] = time()), _LAST_RELEASED_LOCK)
    return nothing
end
_idle_seconds(conn::PgConnection) =
    time() - lock(() -> get(_LAST_RELEASED, objectid(conn), time()), _LAST_RELEASED_LOCK)

function _close_connection!(conn::PgConnection)
    try
        close(conn)
    catch e
        @debug "failed to close database connection" exception = e
    end
    lock(() -> delete!(_LAST_RELEASED, objectid(conn)), _LAST_RELEASED_LOCK)
    return false
end

"""
Checkout validity: open, not stuck inside a transaction a previous occupant
abandoned (reusing such a connection surfaces as protocol desyncs —
"unexpected message type: E" — on unrelated later requests), and not idle
past `idle_evict_seconds`. NOTE: probing the socket buffer here
(bytesavailable) blocks on the TLS layer and livelocks the pool — don't.
Invalid connections are closed outside the pool lock and replaced.
"""
function _connection_ready(pool::DBPool, conn::PgConnection)
    isopen(conn) || return false
    (pool.idle_evict_seconds > 0 && _idle_seconds(conn) > pool.idle_evict_seconds) && return false
    _locked(pool) do
        get(pool.connection_generations, conn, -1) == pool.schema_generation
    end || return false
    return !_in_transaction(conn)
end

# The server's flag also catches a transaction a raw `BEGIN` opened.
_in_transaction(conn::PgConnection) = try
    conn.in_transaction || conn.server_in_transaction
catch
    true
end

# Reserve one of the bounded checkout slots and optionally take an idle client.
# A forced-fresh checkout discards one idle client when available; otherwise a
# pool full of idle clients could open limit + 1 physical PostgreSQL sessions.
function _reserve_slot!(pool::DBPool; forcenew::Bool=false)
    lock(pool.condition)
    try
        while !pool.draining[] && pool.in_use >= pool.limit
            wait(pool.condition)
        end
        pool.draining[] && error("Database pool is shutting down")
        pool.in_use += 1
        conn = isempty(pool.idle) ? nothing : pop!(pool.idle)
        return forcenew ? (nothing, conn) : (conn, nothing)
    finally
        unlock(pool.condition)
    end
end

function _take_idle(pool::DBPool)
    return _locked(pool) do
        pool.draining[] && return (nothing, false)
        return (isempty(pool.idle) ? nothing : pop!(pool.idle), true)
    end
end

function _activate_connection!(pool::DBPool, conn::PgConnection)
    return _locked(pool) do
        pool.draining[] && return false
        generation = get(pool.connection_generations, conn, pool.schema_generation)
        generation == pool.schema_generation || return false
        pool.connection_generations[conn] = generation
        pool.active[conn] = nothing
        return true
    end
end

function _forget_connection!(pool::DBPool, conn::PgConnection)
    _locked(pool) do
        delete!(pool.connection_generations, conn)
    end
    return nothing
end

function _release_slot!(pool::DBPool)
    _locked(pool) do
        pool.in_use > 0 || error("Cannot release a database slot when none are checked out")
        pool.in_use -= 1
        notify(pool.condition; all=false)
    end
    return nothing
end

# Never close a TLS/Postgres socket while holding `condition`: close can wait
# on network teardown, and doing that under the lock stalls every checkout.
function _acquire_connection(dbpool::DBPool; forcenew::Bool=false)::PgConnection
    dbpool.draining[] && error("Database pool is shutting down")
    conn, discarded = _reserve_slot!(dbpool; forcenew)
    if discarded !== nothing
        _forget_connection!(dbpool, discarded)
        _close_connection!(discarded)
    end
    try
        if !forcenew
            while conn !== nothing
                if _connection_ready(dbpool, conn) && !dbpool.draining[]
                    _activate_connection!(dbpool, conn) && return conn
                end
                _forget_connection!(dbpool, conn)
                _close_connection!(conn)
                conn, allowed = _take_idle(dbpool)
                allowed || error("Database pool is shutting down")
            end
        end
        conn = connect(dbpool)
        if !_activate_connection!(dbpool, conn)
            _close_connection!(conn)
            error("Database pool is shutting down")
        end
        return conn
    catch
        _release_slot!(dbpool)
        rethrow()
    end
end

function _release_connection!(pool::DBPool, conn::Union{PgConnection,Nothing})
    return_to_pool = false
    _locked(pool) do
        pool.in_use > 0 || error("Cannot release a database connection when none are checked out")
        pool.in_use -= 1
        conn === nothing || delete!(pool.active, conn)
        if conn !== nothing
            current_schema = get(pool.connection_generations, conn, -1) == pool.schema_generation
            if !pool.draining[] && current_schema
                push!(pool.idle, conn)
                return_to_pool = true
            else
                delete!(pool.connection_generations, conn)
            end
        end
        notify(pool.condition; all=false)
    end
    return_to_pool || (conn === nothing || _close_connection!(conn))
    return nothing
end

# Remove a broken connection from the pool's books and free its slot. The
# socket is closed outside the pool lock because TLS teardown can block on the
# network.
function _discard_connection!(pool::DBPool, conn::PgConnection)
    _locked(pool) do
        pool.in_use > 0 || error("Cannot release a database connection when none are checked out")
        pool.in_use -= 1
        delete!(pool.active, conn)
        delete!(pool.connection_generations, conn)
        notify(pool.condition; all=false)
    end
    _close_connection!(conn)
    return nothing
end

"""
Decide whether a checked-out connection is safe to pool again after `f` threw.

A server-reported SQL error (unique violation, a validation trigger's RAISE, a
permission failure) leaves the protocol synced: the driver parsed the
ErrorResponse and consumed through ReadyForQuery before throwing, so the
session is healthy. Closing it would pay a full TLS reconnect and lose the
session's prepared-statement cache on every routine constraint rejection.
Application exceptions raised between statements (an HTTP 409 thrown inside a
transaction block, say) also leave a healthy session once the rollback ran.

Transport failures, protocol desyncs, and stale-session errors are the
opposite — that session can never be trusted again. Result-decode failures are
also discarded: the error interrupts result consumption mid-stream, so the
protocol position is unknown. The final open/no-transaction check catches a
rollback that itself failed.
"""
function _reusable_after_error(conn::PgConnection, @nospecialize(e))
    cause = e isa StatementNotRun ? e.cause : e
    (_is_connection_error(cause) || _is_stale_session_error(cause)) && return false
    _is_result_decode_error(cause) && return false
    return try
        isopen(conn) && !_in_transaction(conn)
    catch
        false
    end
end

# Give a checked-out connection back to the pool, or close it when it cannot be
# reused. Kept out of line: `with_db_connection` is compiled once for each function
# passed to it, and this part is the same for all of them.
@noinline function _finish_checkout!(pool::DBPool, conn::PgConnection, reusable::Bool)
    if reusable
        pool.draining[] || _mark_released!(conn)
        _release_connection!(pool, conn)
    else
        _discard_connection!(pool, conn)
    end
end

"""
    with_db_connection(f; forcenew = false)

Run `f()` on one checked-out connection, so every statement inside it uses the same
session. Nested calls reuse the outer connection. `forcenew = true` opens a fresh one.
A task started inside the block inherits the connection: finish it before the block
ends, or its statements run on a connection the pool has lent to someone else.
"""
function with_db_connection(f::F; forcenew::Bool=false) where {F}
    isassigned(DB_CONNECTION) && return f()
    pool = _get_db_pool()
    conn = _acquire_connection(pool; forcenew)
    reusable = true
    try
        result = @with DB_CONNECTION => conn f()
        # The block may have caught a timeout that closed the socket, or left a
        # raw SQL transaction open that would hold locks while the session sits idle.
        reusable = isopen(conn) && !_in_transaction(conn)
        return result
    catch e
        reusable = _reusable_after_error(conn, e)
        rethrow()
    finally
        _finish_checkout!(pool, conn, reusable)
    end
end

function _get_db_connection()
    isassigned(DB_CONNECTION) || error("No database connection set. Run this inside `with_db_connection` or `transaction`.")
    if in_transaction()
        tx = _TRANSACTION[]
        @lock tx.lock begin
            _check_open(tx)
            _send_reads!(tx)
        end
    end
    return DB_CONNECTION[]
end

"""
    current_connection() -> Postgres.Connection

The connection the current [`with_db_connection`](@ref) or [`transaction`](@ref) block
holds, for driver calls such as `DBInterface.execute(conn, "SAVEPOINT s")`. Throws
outside one. Call it again for each statement: it first sends the reads that
[`spawn_queryall`](@ref) holds back, which the driver knows nothing about.
"""
current_connection() = _get_db_connection()

"""
    drain!(pool) -> Int
    drain!() -> Int

Close a pool's connections, or every live pool's, and stop it handing out more. Returns
the number closed. Runs for every pool when the process exits.
"""
function drain!(dbpool::DBPool)
    connections = PgConnection[]
    _locked(dbpool) do
        dbpool.draining[] = true
        append!(connections, dbpool.idle)
        append!(connections, keys(dbpool.active))
        empty!(dbpool.idle)
        empty!(dbpool.active)
        empty!(dbpool.connection_generations)
        notify(dbpool.condition; all=true)
    end
    for conn in connections
        _close_connection!(conn)
    end
    lock(() -> delete!(_LIVE_POOLS, dbpool), _LIVE_POOLS_LOCK)
    return length(connections)
end

"""
    invalidate_schema!(dbname) -> (pools, closed_idle, retiring_active)

Advance the schema generation for every live pool connected to `dbname`.
Idle sessions are closed immediately because their driver and server-side
prepared statements may describe pre-migration row shapes. Checked-out
sessions are marked stale and closed when released instead of returning to the
pool. Call this after an external migration runner completes while the process
remains alive; normal deployments restart the process after migrations.
"""
function invalidate_schema!(dbname::AbstractString)
    pools = lock(() -> [pool for pool in keys(_LIVE_POOLS)
                        if pool.dbname == dbname], _LIVE_POOLS_LOCK)
    closed_idle = 0
    retiring_active = 0
    invalidated = 0
    for pool in pools
        connections = PgConnection[]
        # The count comes back as the block's value: a variable assigned inside the
        # block would be boxed, which a trimmed program cannot compile.
        active_count = _locked(pool) do
            pool.draining[] && return -1
            pool.schema_generation += 1
            append!(connections, pool.idle)
            empty!(pool.idle)
            foreach(conn -> delete!(pool.connection_generations, conn), connections)
            return length(pool.active)
        end
        active_count < 0 && continue
        for conn in connections
            _close_connection!(conn)
        end
        invalidated += 1
        closed_idle += length(connections)
        retiring_active += active_count
    end
    return (pools = invalidated, closed_idle, retiring_active)
end

function drain!()
    pools = lock(() -> collect(keys(_LIVE_POOLS)), _LIVE_POOLS_LOCK)
    closed = 0
    for pool in pools
        closed += drain!(pool)
    end
    return closed
end

function __init__()
    atexit(drain!)
end

# A trimmed program cannot dispatch on an arbitrary function from a list. Keep the
# function alive alongside a pointer to the specialization that knows its type.
struct _Callback
    pointer::Ptr{Cvoid}
    f::Any
end

function _run_callback(f::F) where {F}
    try
        f()
    catch e
        # Neither the function nor a failing logger may throw across @cfunction.
        try
            @error "a function given to after_commit failed" error = error_brief(e)
        catch
        end
    end
    return nothing
end

@generated _call_pointer(::Type{F}) where {F} = :(@cfunction(_run_callback, Cvoid, (Ref{$F},)))
_call(callback::_Callback) = ccall(callback.pointer, Cvoid, (Any,), callback.f)

# Child tasks inherit the transaction. Use the driver's connection lock so that checking
# the scope, queuing or sending a statement and closing the scope cannot race each other.
mutable struct _Transaction
    const lock::ReentrantLock
    const snapshot::Bool
    const owns_commit::Bool
    ended::Bool
    callbacks::Union{Nothing,Vector{_Callback}}
    reads::Union{Nothing,Postgres.Batch{Postgres.PostgresStyle}}
    const readers::Vector{Task}
    error::Union{Nothing,Postgres.Error}
end

const _TRANSACTION = ScopedValue{_Transaction}()

"Whether the current task is inside a [`transaction`](@ref) (or a [`read_snapshot`](@ref))."
in_transaction() = isassigned(_TRANSACTION)

"""
    after_commit(f) -> nothing

Run `f()` after PostgreSQL confirms the outermost [`transaction`](@ref) or
[`read_snapshot`](@ref) committed, before that call returns. A rollback, failed commit
or lost commit reply skips the callbacks. Outside a transaction, run `f()` immediately.
In either case, exceptions from `f` go to Julia's `@error` logger and the next
callback still runs.

Callbacks run in registration order, outside the transaction. Queries in a callback
or a task it starts check out their own connections unless an enclosing
[`with_db_connection`](@ref) still holds one. Finish such tasks before that block ends.

Register callbacks before the transaction block ends. A late registration from a
child task throws `ArgumentError`, as does registration when raw SQL or the driver
controls the outer transaction.
"""
function after_commit(f::F) where {F}
    if !in_transaction()
        isassigned(DB_CONNECTION) && _in_transaction(DB_CONNECTION[]) &&
            throw(ArgumentError("after_commit requires ScopedPostgres to manage the outer transaction"))
        return _run_callback(f)
    end
    tx = _TRANSACTION[]
    callback = _Callback(_call_pointer(F), f)
    @lock tx.lock begin
        tx.owns_commit && !tx.ended || throw(ArgumentError(
            "after_commit requires an active ScopedPostgres block that controls the outer commit"))
        callbacks = tx.callbacks
        callbacks === nothing && (callbacks = tx.callbacks = _Callback[])
        push!(callbacks, callback)
    end
    return nothing
end

"""
    transaction(f; mock = false)

Run `f()` inside one database transaction on one connection: it commits when `f` returns
and rolls back when `f` throws. A nested `transaction` joins the outer one. If the
connection fails before the transaction begins, it is retried once on a fresh connection,
unless it started inside `with_db_connection`, whose connection the retry would reuse.
Statements inside a transaction are never retried. If PostgreSQL rejects a statement
because an earlier one failed, the block reports the original error until a successful
rollback to a savepoint. A task started inside the block inherits its connection.
Finish the task before the block ends, or start it with [`after_commit`](@ref).
`mock = true` runs `f()` without a transaction.
"""
function transaction(f::F; mock::Bool=false) where {F}
    (in_transaction() || mock) && return f()
    return _run_transaction(f, false)
end

function _run_transaction(f::F, snapshot::Bool) where {F}
    result, callbacks = _commit(f, snapshot)
    callbacks === nothing || foreach(_call, callbacks)
    return result
end

function _commit(f::F, snapshot::Bool) where {F}
    mode = snapshot ? "ISOLATION LEVEL REPEATABLE READ READ ONLY" : ""
    for attempt in 1:2
        begun = Ref(false)
        try
            return with_db_connection(; forcenew = attempt == 2) do
                conn = _get_db_connection()
                # In an existing transaction the driver only releases a savepoint.
                tx = _Transaction(conn.lock, snapshot, !_in_transaction(conn), false, nothing, nothing, Task[], nothing)
                _count_round_trip!() # BEGIN
                result = DBInterface.transaction(conn; mode) do
                    begun[] = true
                    completed = false
                    value = try
                        answer = @with _TRANSACTION => tx f()
                        completed = true
                        answer
                    finally
                        _end!(tx, completed)
                    end
                    # COMMIT on a failed transaction would report only a rollback.
                    if tx.error !== nothing && conn.socket.ready_status == UInt8('E')
                        throw(tx.error)
                    end
                    # A manual ROLLBACK leaves nothing to commit. An unclosed driver
                    # transaction turns the commit into a savepoint release.
                    if tx.callbacks !== nothing && (!conn.server_in_transaction || conn.transaction_depth != 1)
                        throw(ArgumentError("leave the outer transaction open for ScopedPostgres to commit"))
                    end
                    return value
                end
                return result, tx.callbacks
            end
        catch e
            # A connection failure during session setup or BEGIN leaves the
            # body untouched. Retry once on a fresh connection, unless the
            # caller holds a connection that the retry would have to reuse.
            cause = _pg_cause(e)
            retryable = attempt == 1 && !begun[] && !isassigned(DB_CONNECTION) &&
                (_is_connection_error(cause) || _is_stale_session_error(cause))
            retryable || rethrow()
        end
    end
    error("transaction retry loop exited without returning or throwing")
end

"""
    read_snapshot(f; mock = false)

Run `f()` in one read-only, repeatable-read transaction, so every query in it sees the
database as of the same moment: use it for a response built from several queries, which
a write between them could otherwise leave half old and half new. Inside a
[`transaction`](@ref), `f()` joins that transaction at its isolation level instead,
because PostgreSQL sets the level before a transaction's first statement.
"""
function read_snapshot(f::F; mock::Bool=false) where {F}
    (in_transaction() || mock) && return f()
    return _run_transaction(f, true)
end

# Only query handles can hold a BatchResult. Otherwise trimming fetch requires a
# database decoder for every result type a function can return, including vectors.
"A read started by [`spawn_read`](@ref); `fetch` returns its `T` result."
struct SpawnedRead{T}
    source::Task
end

"Reads `spawn_read` is running concurrently, across all requests."
const _CONCURRENT_READS = Threads.Atomic{Int}(0)

# Run `f()` on a new task of the caller's thread. A trimmed program lacks the code of a task
# whose function captures nothing (JuliaLang/julia#65822), so this one always captures a `Ref`.
function _start_task(f::F) where {F}
    held = Ref(f)
    return @async held[]()
end

"""
    spawn_read(f, T) -> SpawnedRead{T}

Start the read-only `f()` on its own task, so its database round trips overlap
the caller's other queries. `fetch` waits for it and returns its result, which
must be a `T`, or throws the exception `f` threw.

The task runs on the caller's thread: reads overlap while they wait on the
database but never compile code at the same moment on two threads, which
Julia 1.12's compiler does not always survive.

In a [`read_snapshot`](@ref) the reads share the snapshot's connection. Readers ready
at the same time send their next queries together. The snapshot waits for its readers
before returning, even on failure. Once the block ends, further queries and new readers
are refused. A reader must be able to finish without waiting for the snapshot to return.

Outside a connection block, each read checks out its own connections, one at a time.
At most half the pool's limit of reads run concurrently. Past that limit, and inside
a read-write [`transaction`](@ref) or a [`with_db_connection`](@ref) block, `f` finishes
before `spawn_read` returns. In a read-write transaction, `spawn_read` immediately
throws a database error from `f`. Other errors wait for `fetch`.
"""
function spawn_read(f::F, ::Type{T}) where {F,T}
    if in_transaction()
        tx = _TRANSACTION[]
        @lock tx.lock begin
            _check_open(tx)
            if tx.snapshot
                task = _start_task(f)
                push!(tx.readers, task)
                return SpawnedRead{T}(task)
            end
        end
    elseif !isassigned(DB_CONNECTION)
        # Before taking a slot: outside a pool this throws, and the slot would never return.
        limit = pool_limit()
        if Threads.atomic_add!(_CONCURRENT_READS, 1) < limit ÷ 2
            return SpawnedRead{T}(_start_task() do
                try
                    f()
                finally
                    Threads.atomic_sub!(_CONCURRENT_READS, 1)
                end
            end)
        end
        Threads.atomic_sub!(_CONCURRENT_READS, 1)
    end
    task = _start_task(f)
    wait(task; throw = false)
    # After a database error PostgreSQL rejects every later statement of the transaction,
    # so report this error now rather than let the caller's next statement fail in its place.
    if in_transaction() && istaskfailed(task)
        e = task.exception
        sqlstate(e) === nothing || throw(e)
    end
    return SpawnedRead{T}(task)
end

"A read started by [`spawn_queryall`](@ref); `fetch` returns its rows as a `Vector{T}`."
struct SpawnedRows{T}
    source::Union{Task,Postgres.BatchResult{Vector{T},Postgres.PostgresStyle}}
end

"""
    spawn_queryall(T, sql, params = nothing; retry_on_disconnect = false) -> SpawnedRows{T}

Start a [`queryall`](@ref) without waiting for its rows; `fetch` returns them. Spawn all the
reads a result needs before you fetch the first, so they share the wait for the database.

Outside a transaction the read runs like any other [`spawn_read`](@ref). In a
[`transaction`](@ref) or [`read_snapshot`](@ref), queued reads run on the transaction's
connection in the order they were spawned. Fetching one, running another statement or
returning normally sends the batch. Only the owning transaction can send it. After
that, `fetch` decodes buffered rows, even outside the block. If the block throws, it
drops unsent reads. A database error is thrown by the call that sent the batch and by
every `fetch` of a read in it.
"""
function spawn_queryall(::Type{T}, sql::String, @nospecialize(params=nothing); retry_on_disconnect::Bool=false) where {T}
    if !in_transaction()
        read = spawn_read(() -> queryall(T, sql, params; retry_on_disconnect), Vector{T})
        return SpawnedRows{T}(read.source)
    end
    values = _normalize_params(params)
    tx = _TRANSACTION[]
    _count_query!()
    return @lock tx.lock begin
        _check_open(tx)
        SpawnedRows{T}(_add_read!(tx, Vector{T}, sql, values))
    end
end

"A read started by [`spawn_query`](@ref); `fetch` returns its row as a `T`, or `nothing`."
struct SpawnedRow{T}
    rows::SpawnedRows{T}
end

"""
    spawn_query(T, sql, params = nothing; retry_on_disconnect = false) -> SpawnedRow{T}

Start a [`query`](@ref) as [`spawn_queryall`](@ref) does: `fetch` returns the row as a `T`,
or `nothing` when there are no rows.
"""
function spawn_query(::Type{T}, sql::String, @nospecialize(params=nothing); retry_on_disconnect::Bool=false) where {T}
    _check_row_type(T)
    return SpawnedRow{T}(spawn_queryall(T, sql, params; retry_on_disconnect))
end

function _fetch_task(task::Task)
    wait(task; throw = false)
    # The read's own exception, not a TaskFailedException, decides the error response.
    istaskfailed(task) && throw(task.exception)
    return fetch(task)
end

Base.fetch(read::SpawnedRead{T}) where {T} = _fetch_task(read.source)::T

function Base.fetch(read::SpawnedRows{T}) where {T}
    source = read.source
    return source isa Task ? _fetch_task(source)::Vector{T} : _fetch_held(source)
end

Base.fetch(read::SpawnedRow) = _only_row(fetch(read.rows))

# The caller holds tx.lock when inspecting, extending or sending the current batch.
function _held_reads(tx::_Transaction)
    reads = tx.reads
    return reads === nothing || !isopen(reads) ? nothing : reads
end

function _add_read!(tx::_Transaction, ::Type{T}, sql::String, params::Vector{Union{String, Missing}}) where {T}
    reads = _held_reads(tx)
    reads === nothing && (reads = Postgres.Batch(DB_CONNECTION[]; prepare = true))
    read = Postgres.queue!(reads, sql, params, T)
    tx.reads = reads
    return read
end

function _fetch_held(read::Postgres.BatchResult)
    batch = read.batch
    gather = @lock batch.conn.lock begin
        # Decoding a buffered result must not change the current transaction's error.
        isopen(batch) || return fetch(read)
        in_transaction() && _TRANSACTION[].lock === batch.conn.lock && _TRANSACTION[].reads === batch ||
            throw(ArgumentError("only the transaction that queued this read can send it"))
        !isempty(_TRANSACTION[].readers)
    end
    if gather
        # Give the other readers a turn, then their children. A producer can keep
        # queuing reads until this fetch returns, so never wait for it to stop.
        yield()
        isopen(batch) && yield()
    end
    @lock batch.conn.lock begin
        isopen(batch) && _send_reads!(_TRANSACTION[])
        return fetch(read)
    end
end

function _send_reads!(tx::_Transaction)
    reads = _held_reads(tx)
    reads === nothing && return
    _run_statement(() -> Postgres.run!(reads), tx, reads)
    return
end

# Record only newly executed statements. PostgreSQL rejects later statements with
# 25P02 until a rollback, so keep the cause for all readers of a rejected batch.
function _run_statement(f::F, tx::_Transaction, batch = nothing) where {F}
    _count_round_trip!()
    try
        result = f()
        tx.error = nothing
        return result
    catch e
        e isa Postgres.Error || rethrow()
        cause = tx.error
        if e.code == "25P02" && cause !== nothing
            batch === nothing || (batch.error = cause)
            throw(cause)
        end
        tx.error = e
        rethrow()
    end
end

_check_open(tx::_Transaction) =
    tx.ended && throw(ArgumentError("the transaction this query belongs to has ended"))

# Stop accepting statements before flushing or cancelling the final batch. Never
# wait on a task while holding the lock it needs to observe the closed scope.
function _end!(tx::_Transaction, completed::Bool)
    try
        @lock tx.lock begin
            tx.ended = true
            if completed
                _send_reads!(tx)
            else
                reads = _held_reads(tx)
                reads === nothing || close(reads)
            end
        end
    finally
        for task in tx.readers
            wait(task; throw = false)
        end
        _count_round_trip!() # COMMIT or ROLLBACK
    end
end

# ── Retry policy ─────────────────────────────────────────────────────────────
"Marker: the failure happened before the statement could possibly run."
struct StatementNotRun <: Exception
    cause::Exception
end
Base.showerror(io::IO, e::StatementNotRun) = showerror(io, e.cause)

# Typed message extraction instead of `sprint(showerror, ::Any)`: the generic
# showerror fallback is a pile of unresolvable dynamic dispatch under
# `juliac --trim`, and every string these classifiers sniff lives in a typed
# field of a known driver-stack exception anyway. Unknown types return "" and
# classify as non-retryable — the safe default.
function _error_message(@nospecialize(e))::String
    e isa ErrorException && begin
        m = e.msg
        # ErrorException.msg is declared AbstractString; narrow before returning
        return m isa String ? m : "ErrorException"
    end
    e isa Base.IOError && return e.msg
    e isa Postgres.Reseau.TLS.TLSError && return e.message
    e isa Postgres.API.Error && return e.message
    if e isa ArgumentError
        m = e.msg
        return m isa String ? m : ""
    end
    return ""
end

@noinline function _is_connection_error(@nospecialize(e))::Bool
    e isa EOFError && return true
    # the (fixed) driver surfaces a backend that died mid-query as the
    # server's own ErrorResponse rather than a raw EOF: SQLSTATE class 08
    # (connection exception) or 57P01–57P03 (operator intervention)
    if e isa Postgres.API.Error
        return startswith(e.code, "08") ||
               e.code == "57P01" || e.code == "57P02" || e.code == "57P03" ||
               _is_connection_error_message(e.message)
    end
    return _is_connection_error_message(_error_message(e))
end

_is_connection_error_message(message::String) =
    occursin("tls read failed", message) ||
    occursin("Connection reset by peer", message) ||
    occursin("Operation timed out", message) ||
    occursin("Broken pipe", message) ||
    occursin("broken pipe", message) ||
    occursin("read end of file", message) ||
    occursin("connection is closed", message)

"""
Server/session-state desyncs where our statement provably didn't execute. Only the
driver's own errors count: an exception thrown by other code, such as a row type's
constructor, can carry the same words after a write ran.
"""
@noinline function _is_stale_session_error(@nospecialize(e))::Bool
    e isa Postgres.API.Error || return false
    message = e.message
    # An error inside a function can use the same SQLSTATE or text after
    # side effects. Only accept top-level statement or bind rejections.
    e.where === nothing || return false
    return e.code == "26000" ||
           (e.code == "0A000" && occursin("cached plan must not change result type", message)) ||
           (e.code == "08P01" && startswith(message, "bind message supplies "))
end

# Discard a session after a decoding failure. The server already ran the
# statement, so decoding failures never justify another execution.
@noinline function _is_result_decode_error(@nospecialize(e))::Bool
    e isa TypeError && e.expected === String && e.got === nothing && return true
    return occursin("in typeassert, expected String, got a value of type Nothing",
                    _error_message(e))
end

_is_select(sql::AbstractString) = occursin(r"^\s*SELECT\b"i, sql)

function _should_retry(@nospecialize(e), sql::AbstractString, retry_on_disconnect::Bool=false)
    # A caller holding the connection would get the same session back.
    isassigned(DB_CONNECTION) && return false
    if e isa StatementNotRun
        return _is_connection_error(e.cause) || _is_stale_session_error(e.cause)
    end
    _is_stale_session_error(e) && return true
    # A lost reply says nothing about whether execution committed. Even a
    # SELECT can call a function that writes or advances a sequence.
    return retry_on_disconnect && _is_select(sql) && _is_connection_error(e)
end

# ── trim-safe query-parameter normalization ─────────────────────────────────
# Callers pass params as tuples whose elements are often Union{Nothing,String}
# (nullable ids). Tuples with union-typed elements are not dispatch types, so a
# specialized query call per params-tuple can't be statically resolved under
# `juliac --trim` — one flagged call per call site.
# Normalize once at this boundary into the driver's native
# Vector{Union{String,Missing}} (reusing the driver's `Postgres._param`
# stringification rules); the element narrowing below keeps the barrier itself
# fully static for any parameter shape. Unsupported element types
# throw — add a branch to `_param_narrowed` rather than widening a call site.
"""
    error_brief(e) -> String

A short, trim-safe description of a database error for logs: the SQLSTATE, message, and
detail of a PostgreSQL error, otherwise the message or exception type. At most 1,500
characters.
"""
@noinline function error_brief(@nospecialize(e))::String
    s = if e isa Postgres.API.Error
        d = e.detail
        string("PG ", e.code, ": ", e.message, d isa String ? string(" (", d, ")") : "")
    elseif e isa Postgres.PostgresInterfaceError
        e.msg
    elseif e isa StatementNotRun
        c = e.cause
        c isa Postgres.API.Error ? string("PG ", c.code, ": ", c.message) : "statement not run"
    elseif e isa ArgumentError
        m = e.msg
        m isa String ? m : m isa SubString{String} ? String(m) : "invalid argument"
    elseif e isa ErrorException
        m = e.msg
        m isa String ? m : m isa SubString{String} ? String(m) : "error"
    elseif e isa KeyError
        "KeyError: key not found"
    elseif e isa MethodError
        "MethodError"
    elseif e isa TypeError
        "TypeError"
    elseif e isa BoundsError
        "BoundsError"
    else
        # Rendering arbitrary exception payloads is dynamic under --trim.
        String(nameof(typeof(e)))
    end
    return first(s, 1500)
end

# hand-formatted pg date/timestamp literals: the driver's generic _param falls
# back to string(::Date/::DateTime), which routes through Dates' dynamic
# show machinery under --trim
function _pg_date_string(d::Date)::String
    return string(lpad4(Dates.year(d)), '-', lpad2(Dates.month(d)), '-', lpad2(Dates.day(d)))
end

function _pg_datetime_string(dt::DateTime)::String
    ms = Dates.millisecond(dt)
    base = string(lpad4(Dates.year(dt)), '-', lpad2(Dates.month(dt)), '-', lpad2(Dates.day(dt)),
                  'T', lpad2(Dates.hour(dt)), ':', lpad2(Dates.minute(dt)), ':', lpad2(Dates.second(dt)))
    return ms == 0 ? base : string(base, '.', lpad3(ms))
end

# The same text for a microsecond `Timestamp`, the precision PostgreSQL stores: no
# fraction for a whole second, three digits for a whole millisecond, six otherwise. A
# value with no sub-millisecond part prints exactly as the `DateTime` text above.
function _pg_datetime_string(t::Timestamp{Microsecond})::String
    base = string(lpad4(Dates.year(t)), '-', lpad2(Dates.month(t)), '-', lpad2(Dates.day(t)),
                  'T', lpad2(Dates.hour(t)), ':', lpad2(Dates.minute(t)), ':', lpad2(Dates.second(t)))
    micros = mod(Dates.value(t), 1_000_000)
    micros == 0 && return base
    micros % 1000 == 0 && return string(base, '.', lpad3(micros ÷ 1000))
    return string(base, '.', lpad(micros, 6, '0'))
end

lpad2(x::Int)::String = x < 10 ? string('0', x) : string(x)
lpad3(x::Int)::String = x < 10 ? string("00", x) : x < 100 ? string('0', x) : string(x)
lpad4(x::Int)::String = x < 10 ? string("000", x) : x < 100 ? string("00", x) : x < 1000 ? string('0', x) : string(x)

@noinline function _param_narrowed(@nospecialize(p))::Union{String, Missing}
    p === nothing && return missing
    p === missing && return missing
    p isa String && return p
    p isa SubString{String} && return Postgres._param(p)
    p isa Int && return Postgres._param(p)
    p isa Int32 && return Postgres._param(p)
    p isa Float64 && return Postgres._param(p)
    p isa Bool && return Postgres._param(p)
    p isa Date && return _pg_date_string(p)
    p isa DateTime && return _pg_datetime_string(p)
    p isa Timestamp{Microsecond} && return _pg_datetime_string(p)
    p isa Vector{UInt8} && return Postgres._param(p)
    p isa Vector{String} && return Postgres._param(p)
    p isa Vector{Int} && return Postgres._param(p)
    p isa Vector{Float64} && return Postgres._param(p)
    throw(ArgumentError("unsupported query parameter type: pass a String, Int, Int32, Float64, Bool, Date, DateTime, Timestamp{Microsecond}, Vector{UInt8}, or a Vector of String, Int, or Float64"))
end

@noinline function _normalize_params(@nospecialize(params))::Vector{Union{String, Missing}}
    # No parameters and an empty list are the same input to the driver, so every
    # statement reaches it with one parameter type.
    params === nothing && return Union{String, Missing}[]
    params isa Vector{Union{String, Missing}} && return params
    if params isa Tuple
        # `nfields` and `getfield` are builtins, so this loop has no dynamic dispatch
        # under `juliac --trim` for any tuple shape.
        out = Vector{Union{String, Missing}}(undef, nfields(params))
        for i in eachindex(out)
            out[i] = _param_narrowed(getfield(params, i))
        end
        return out
    elseif params isa Vector{Any}
        out = Vector{Union{String, Missing}}(undef, length(params))
        for i in eachindex(params)
            out[i] = _param_narrowed(params[i])
        end
        return out
    end
    throw(ArgumentError("unsupported params shape: pass a tuple or Vector{Any}"))

end

# Run one statement on a checked-out connection and decode its result as a `T`: a
# `Vector` of rows, or `Any` for the driver's own result.
function _execute_once(::Type{T}, sql::String, params::Vector{Union{String, Missing}};
                       forcenew::Bool=false) where {T}
    _count_query!()
    if in_transaction()
        tx = _TRANSACTION[]
        read = @lock tx.lock begin
            _check_open(tx)
            if _held_reads(tx) === nothing
                filter!(task -> !istaskdone(task), tx.readers)
                isempty(tx.readers) && return _run_statement(() -> execute_prepared(DB_CONNECTION[], sql, params, T), tx)
            end
            _add_read!(tx, T, sql, params)
        end
        return _fetch_held(read)
    end
    with_db_connection(; forcenew) do
        _count_round_trip!()
        return execute_prepared(_get_db_connection(), sql, params, T)
    end
end

function _execute(::Type{T}, sql::String, @nospecialize(params), retry_on_disconnect::Bool) where {T}
    values = _normalize_params(params)
    try
        return _execute_once(T, sql, values)
    catch e
        _should_retry(e, sql, retry_on_disconnect) || rethrow()
        return _execute_once(T, sql, values; forcenew=true)
    end
end

"""
    query(T, sql, params = nothing; retry_on_disconnect = false) -> Union{T, Nothing}

Run `sql` with `params` (a tuple or a `Vector{Any}`) and decode its
row as a `T`, or return `nothing` when there are no rows. More than one row throws an
`ArgumentError`; use [`queryall`](@ref) for those. `\$1`, `\$2`, ... in `sql`
are the parameters. `nothing` and `missing` parameters are SQL NULL.

Set `retry_on_disconnect = true` only for a `SELECT` that is safe to run twice.
If the connection dies during execution, the pool can then retry it once on a
fresh connection. Calls inside [`with_db_connection`](@ref) or [`transaction`](@ref)
never retry.
"""
function query(::Type{T}, sql::String, @nospecialize(params=nothing); retry_on_disconnect::Bool=false) where {T}
    _check_row_type(T)
    return _only_row(_execute(Vector{T}, sql, params, retry_on_disconnect))
end

_check_row_type(::Type{T}) where {T} =
    T === Any && throw(ArgumentError("query needs a row type; use execute when you don't need the rows"))

# Counts decoded rows, since a row constructor can itself throw a "no rows" error.
function _only_row(rows::Vector)
    length(rows) > 1 && throw(ArgumentError(
        "query returned $(length(rows)) rows; use queryall for more than one"))
    return isempty(rows) ? nothing : rows[1]
end

"""
    queryall(T, sql, params = nothing; retry_on_disconnect = false) -> Vector{T}

Run `sql` with the same parameters and retry policy as [`query`](@ref) and decode every row as a `T`.
"""
function queryall(::Type{T}, sql::String, @nospecialize(params=nothing); retry_on_disconnect::Bool=false) where {T}
    return _execute(Vector{T}, sql, params, retry_on_disconnect)
end

# Prepare `sql` on `conn` in a round trip of its own, so that a failure proves the
# statement did not run and the retry policy may run any statement again.
@noinline function _prepare_first(conn::PgConnection, sql::String)
    try
        DBInterface.prepare(conn, sql)
    catch e
        e isa Exception ? throw(StatementNotRun(e)) : rethrow()
    end
    return
end

# A new SELECT and any statement inside a transaction can prepare and run
# in one round trip. For other statements, a separate prepare on a cache
# miss lets us safely replace a dead idle connection before sending Execute.
function execute_prepared(conn::PgConnection, sql::String, params, ::Type{T}) where {T}
    in_transaction() || _is_select(sql) || _prepare_first(conn, sql)
    return DBInterface.execute(conn, sql, params, T; prepare = true)
end

"""
    execute(sql, params = nothing; retry_on_disconnect = false)

Run `sql` with the same parameters and retry policy as [`query`](@ref) when you do not need the rows.
"""
function execute(sql::String, @nospecialize(params=nothing); retry_on_disconnect::Bool=false)
    return _execute(Any, sql, params, retry_on_disconnect)
end

end # module ScopedPostgres
