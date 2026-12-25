using Test, Dates, Sockets, ScopedPostgres, DBInterface
using ScopedPostgres: Postgres
using Durations: Timestamp
const SP = ScopedPostgres

const conn_reset = ErrorException("tls read failed: unexpected TLS failure [SystemError: read: Connection reset by peer]")
const conn_timeout = ErrorException("tls read failed: unexpected TLS failure [SystemError: read: Operation timed out]")
const auth_failed = ErrorException("password authentication failed for user \"app\"")
const stale_stmt = Postgres.API.Error("ERROR", "08P01",
    "bind message supplies 1 parameters, but prepared statement \"s1\" requires 2", (nothing for _ = 1:14)...)

# Rows whose own constructor throws errors that look like the driver's.
struct RejectsRow
    id::String
    RejectsRow(id::String) = throw(ArgumentError("prepared statement does not exist"))
end
struct EmptyInsideRow
    id::String
    EmptyInsideRow(id::String) = (only(String[]); new(id))
end
struct LostRow
    n::Int
    LostRow(n::Int) = throw(EOFError())
end

# The driver reports a backend killed mid-query as the server's ErrorResponse.
_pg_error(code, message) = Postgres.API.Error("FATAL", code, message, (nothing for _ = 1:14)...)
const backend_killed = _pg_error("57P01", "terminating connection due to administrator command")
const conn_failure = _pg_error("08006", "connection failure")
const unique_violation = _pg_error("23505", "duplicate key value violates unique constraint")
const stale_row_shape = _pg_error("0A000", "cached plan must not change result type")

@testset "ScopedPostgres" begin

@testset "query parameters" begin
    @test SP._normalize_params((Date(2026, 7, 19),)) == ["2026-07-19"]
    @test SP._normalize_params((DateTime(2026, 7, 19, 12, 34, 56),)) == ["2026-07-19T12:34:56"]
    @test SP._normalize_params((DateTime(2026, 7, 19, 12, 34, 56, 7),)) == ["2026-07-19T12:34:56.007"]
    micro(us) = Timestamp{Microsecond}(2026, 7, 19, 12, 34, 56) + Microsecond(us)
    @test SP._normalize_params((micro(0), micro(7_000), micro(7_008))) ==
        ["2026-07-19T12:34:56", "2026-07-19T12:34:56.007", "2026-07-19T12:34:56.007008"]
    @test SP._normalize_params(([1, 2, 3],)) == ["{1, 2, 3}"]
    @test isequal(SP._normalize_params((nothing, missing, true)), [missing, missing, "true"])
    @test SP._normalize_params(ntuple(identity, 26)) == string.(1:26)
    @test SP._normalize_params(Any["a", 1]) == ["a", "1"]
    @test SP._normalize_params(()) == Union{String,Missing}[]
    @test SP._normalize_params(nothing) == Union{String,Missing}[]
    # One type comes out for every input, so callers are compiled for one parameter type.
    @test Base.return_types(SP._normalize_params, (Any,)) == [Vector{Union{String,Missing}}]
    @test_throws ArgumentError SP._normalize_params((:symbol,))
    @test SP._normalize_params(ntuple(identity, 40)) == string.(1:40)
end

@testset "pool settings" begin
    scoped_pool = Ref{SP.DBPool}()
    SP.with_db_pool("localhost", "user", "password", "database", 5432;
            limit = 3, idle_evict_seconds = 0, application_name = "test-app") do
        scoped_pool[] = SP._get_db_pool()
        @test SP.pool_limit() == 3
        @test SP.pool_stats() == (limit = 3, in_use = 0, in_pool = 0)
        @test SP._get_db_pool().idle_evict_seconds == 0
        @test SP._get_db_pool().application_name == "test-app"
        @test SP._get_db_pool().schema_generation == 0
        @test SP.invalidate_schema!("other-database") == (pools = 0, closed_idle = 0, retiring_active = 0)
        @test SP.invalidate_schema!("database") == (pools = 1, closed_idle = 0, retiring_active = 0)
        @test SP._get_db_pool().schema_generation == 1
    end
    @test scoped_pool[].draining[]

    # A persistent pool is still closed when its block throws.
    failed_pool = Ref{SP.DBPool}()
    @test_throws ErrorException SP.with_db_pool("localhost", "user", "password", "database"; persist = true) do
        failed_pool[] = SP._get_db_pool()
        error("startup failed")
    end
    @test failed_pool[].draining[]

    SP.with_db_pool("localhost", "user", "password", "database") do
        pool = SP._get_db_pool()
        @test (pool.port, pool.limit, pool.idle_evict_seconds, pool.application_name) ==
            (5432, 100, 300.0, "ScopedPostgres")
        @test (pool.statement_cache_maxsize, pool.prefer_ipv4, pool.time_zone, pool.timestamps_as_text) ==
            (1024, false, "UTC", false)
        @test (pool.connect_timeout_seconds, pool.read_timeout_seconds) == (0, 0)
    end
    for bad in ((; limit = 0), (; idle_evict_seconds = -1), (; statement_cache_maxsize = 0),
                (; statement_timeout_ms = -1), (; lock_timeout_ms = -1),
                (; idle_in_transaction_session_timeout_ms = -1),
                (; connect_timeout_seconds = -1), (; read_timeout_seconds = -1),
                (; time_zone = "UTC'; DROP TABLE users; --"))
        @test_throws ArgumentError SP.with_db_pool(() -> nothing, "localhost", "user", "password", "database"; bad...)
    end
    if Sys.WORD_SIZE > 32
        @test_throws ArgumentError SP.with_db_pool(identity, "localhost", "user", "password", "database";
            statement_timeout_ms = Int(typemax(Int32)) + 1)
    end
    @test_throws ErrorException SP.query(Int, "SELECT 1")
    @test_throws ErrorException SP.current_connection()
    @test_throws ArgumentError SP.spawn_query(Any, "SELECT 1")
end

@testset "retry policy" begin
    @testset "connection errors" begin
        @test SP._is_connection_error(conn_reset)
        @test SP._is_connection_error(conn_timeout)
        @test SP._is_connection_error(EOFError())
        @test SP._is_connection_error(ErrorException("Broken pipe"))
        @test !SP._is_connection_error(auth_failed)
        @test !SP._is_connection_error(ErrorException("duplicate key value"))
        @test SP._is_connection_error(backend_killed)
        @test SP._is_connection_error(conn_failure)
        @test !SP._is_connection_error(unique_violation)
    end

    @testset "statement verbs" begin
        @test SP._is_select("SELECT * FROM users")
        @test SP._is_select("\n  select 1")
        @test SP._is_select("\tSeLeCt(1)")
        @test !SP._is_select("selected")
        @test !SP._is_select("INSERT INTO users VALUES (1) RETURNING *")
        @test !SP._is_select("UPDATE users SET x = 1")
        @test !SP._is_select("WITH x AS (SELECT 1) UPDATE users SET y = 1")
    end

    @testset "retry decisions" begin
        # Failed before running: retry any statement.
        @test SP._should_retry(SP.StatementNotRun(conn_reset), "INSERT INTO t VALUES (1)")
        @test SP._should_retry(SP.StatementNotRun(conn_timeout), "SELECT 1")
        @test !SP._should_retry(SP.StatementNotRun(auth_failed), "SELECT 1")
        # The caller must know this particular SELECT is safe to repeat.
        @test !SP._should_retry(conn_reset, "SELECT * FROM users WHERE id = \$1")
        @test SP._should_retry(conn_reset, "SELECT * FROM users WHERE id = \$1", true)
        @test !SP._should_retry(EOFError(), "SELECT nextval('ids')")
        @test !SP._should_retry(EOFError(), "SELECT pg_advisory_lock(42)")
        @test !SP._should_retry(EOFError(), "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", true)
        @test !SP._should_retry(conn_reset, "INSERT INTO payments VALUES (\$1)", true)
        @test !SP._should_retry(conn_reset, "INSERT INTO payments VALUES (\$1)")
        @test !SP._should_retry(EOFError(), "UPDATE registrations SET status = 'confirmed'")
        @test !SP._should_retry(conn_timeout, "UPDATE registrations SET status = 'confirmed'")
        # The session lost its statements: the statement never ran.
        @test SP._should_retry(stale_stmt, "INSERT INTO t VALUES (1)")
        # What PostgreSQL actually reports for a statement the session no longer has.
        @test SP._should_retry(_pg_error("26000", "prepared statement \"s3\" does not exist"), "INSERT INTO t VALUES (1)")
        @test SP._should_retry(stale_row_shape, "UPDATE events SET name = 'new'")
        @test !SP._should_retry(_pg_error("0A000", "feature not supported"), "SELECT 1")
        @test SP._should_retry(backend_killed, "SELECT * FROM users", true)
        @test !SP._should_retry(backend_killed, "UPDATE users SET x = 1")
        decode_failure = TypeError(:typeassert, "", String, nothing)
        @test !SP._should_retry(decode_failure, "SELECT * FROM users", true)
        @test !SP._should_retry(decode_failure, "INSERT INTO t VALUES (1) RETURNING *")
        # Only the driver's own errors say a write never ran, not a message from other code.
        @test !SP._should_retry(ArgumentError("prepared statement does not exist"), "INSERT INTO t VALUES (1)")
        @test !SP._should_retry(ErrorException("bind message supplies 1 parameters"), "INSERT INTO t VALUES (1)")
        @test !SP._should_retry(_pg_error("P0001", "prepared statement does not exist"), "INSERT INTO t VALUES (1)")
        # Real query errors never retry.
        @test !SP._should_retry(ErrorException("duplicate key value"), "SELECT 1")
        @test !SP._should_retry(auth_failed, "SELECT 1")
        @test !SP._should_retry(unique_violation, "SELECT 1")
    end

    @testset "which errors spoil a connection" begin
        for poisoned in (conn_reset, EOFError(), stale_stmt, backend_killed, conn_failure, stale_row_shape,
                         ErrorException("TypeError: in typeassert, expected String, got a value of type Nothing"))
            @test SP._is_connection_error(poisoned) || SP._is_stale_session_error(poisoned) ||
                  SP._is_result_decode_error(poisoned)
        end
        for clean in (unique_violation, ErrorException("boom"), ArgumentError("bad input"))
            @test !(SP._is_connection_error(clean) || SP._is_stale_session_error(clean) ||
                    SP._is_result_decode_error(clean))
        end
    end
end

@testset "errors" begin
    # Byte 1,500 is the middle of a two-byte character.
    @test SP.error_brief(ErrorException("é"^1000)) == "é"^1000
    @test SP.error_brief(ErrorException("x"^2000)) == "x"^1500
    @test SP.error_brief(unique_violation) == "PG 23505: duplicate key value violates unique constraint"
    @test SP.error_brief(KeyError(:x)) == "KeyError: key not found"
    @test occursin("Connection reset by peer", sprint(showerror, SP.StatementNotRun(conn_reset)))
    @test SP.sqlstate(unique_violation) == "23505"
    @test SP.sqlstate(ErrorException("x")) === nothing
    # An error raised while preparing reaches callers wrapped in StatementNotRun.
    @test SP.sqlstate(SP.StatementNotRun(_pg_error("42P01", "relation \"nope\" does not exist"))) == "42P01"
end

@testset "after_commit without a transaction" begin
    ran = String[]
    @test SP.after_commit(() -> push!(ran, "at once")) === nothing
    SP.transaction(() -> SP.after_commit(() -> push!(ran, "mocked")); mock = true)
    @test ran == ["at once", "mocked"]
    @test_logs (:error, "a function given to after_commit failed") SP.after_commit(() -> error("no mail server"))
end

@testset "spawned reads" begin
    SP.with_db_pool("localhost", "user", "password", "database"; limit = 4) do
        read = SP.spawn_read(() -> 6 * 7, Int)
        @test read isa SP.SpawnedRead{Int}
        @test @inferred(fetch(read)) == 42
        @test_throws TypeError fetch(SP.spawn_read(() -> 42.0, Int))
        # The caller sees the read's own exception.
        @test_throws ArgumentError("bad id") fetch(SP.spawn_read(() -> throw(ArgumentError("bad id")), Int))
        # Half the pool's limit of reads (2) run at once; the next runs before spawn_read returns.
        release = Channel{Nothing}(2)
        held = [SP.spawn_read(() -> (take!(release); 1), Int) for _ in 1:2]
        third = SP.spawn_read(() -> 3, Int)
        @test istaskdone(third.source)
        @test !any(read -> istaskdone(read.source), held)
        # A read that runs before spawn_read returns still throws from fetch, not from spawn_read.
        failed = SP.spawn_read(() -> throw(ArgumentError("bad id")), Int)
        @test istaskdone(failed.source)
        @test_throws ArgumentError("bad id") fetch(failed)
        foreach(_ -> put!(release, nothing), 1:2)
        @test sum(fetch, held) + fetch(third) == 5
    end
    # A read refused because no pool is set keeps none of the concurrent-read slots.
    for _ in 1:2
        @test_throws ErrorException SP.spawn_read(() -> 1, Int)
    end
    SP.with_db_pool("localhost", "user", "password", "database"; limit = 4) do
        read = SP.spawn_read(() -> (sleep(0.05); 1), Int)
        @test !istaskdone(read.source)
        @test fetch(read) == 1
    end
end

# The rest needs a PostgreSQL server: set PGHOST (and PGPORT, PGUSER, PGPASSWORD,
# PGDATABASE as needed). CI runs them against a service container.
if isempty(get(ENV, "PGHOST", ""))
    @info "PGHOST is not set; skipping the tests that need a database"
else
    database_port = parse(Int, get(ENV, "PGPORT", "5432"))
    function with_test_pool(f; host = ENV["PGHOST"], port = database_port, kwargs...)
        SP.with_db_pool(f, host, get(ENV, "PGUSER", "postgres"), get(ENV, "PGPASSWORD", ""),
            get(ENV, "PGDATABASE", "postgres"), port; kwargs...)
    end

    # Keep forwarding requests so PostgreSQL can commit. Drop only replies on
    # connections open when silence!() runs, or from startup for a stalled dial.
    function with_relay(f; silent_from_start = false)
        listener = Sockets.listen(Sockets.localhost, 0)
        epoch = Ref(0)
        @sync try
            @async while isopen(listener)
                client = try
                    Sockets.accept(listener)
                catch
                    isopen(listener) && rethrow()
                    break
                end
                server, opened = Sockets.connect(ENV["PGHOST"], database_port), epoch[]
                for (from, to) in ((client, server), (server, client))
                    @async try
                        while !eof(from)
                            data = readavailable(from)
                            if from === server && (silent_from_start || opened != epoch[])
                                # The client must close first. Fail instead of hanging if it never does.
                                timedwait(() -> !isopen(client), 15) == :ok || error("client did not time out")
                                break
                            end
                            write(to, data)
                        end
                    catch e
                        e isa Base.IOError || e isa EOFError || rethrow()
                    finally
                        close(from)
                        close(to)
                    end
                end
            end
            f(Int(Sockets.getsockname(listener)[2]), () -> (epoch[] += 1))
        finally
            close(listener)
        end
    end

    @testset "against a database" begin
        with_test_pool(; limit = 4) do
            # Fails, instead of replacing it, when the database already has this table.
            SP.execute("""
                CREATE TABLE scopedpostgres_items (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL, size INT, added_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
            Item = @NamedTuple{id::String, name::String, size::Union{Int,Nothing}}

            @testset "typed queries" begin
                SP.execute("INSERT INTO scopedpostgres_items (id, name, size) VALUES (\$1, \$2, \$3)", ("a", "Alpha", 3))
                SP.execute("INSERT INTO scopedpostgres_items (id, name, size) VALUES (\$1, \$2, \$3)", ("b", "Bravo", nothing))
                @test SP.query(Item, "SELECT id, name, size FROM scopedpostgres_items WHERE id = \$1", ("a",)) ==
                    (id = "a", name = "Alpha", size = 3)
                @test SP.query(Item, "SELECT id, name, size FROM scopedpostgres_items WHERE id = \$1", ("z",)) === nothing
                @test SP.queryall(Item, "SELECT id, name, size FROM scopedpostgres_items ORDER BY id") ==
                    [(id = "a", name = "Alpha", size = 3), (id = "b", name = "Bravo", size = nothing)]
                @test SP.query(@NamedTuple{n::Int}, "SELECT \$1::int + 1 AS n", (41,)).n == 42
            end

            @testset "omitted and empty statement parameters" begin
                Row = @NamedTuple{n::Int}
                SP.with_db_connection() do
                    @test SP.query(Row, "SELECT 1 AS n").n == 1
                    @test SP.queryall(Row, "SELECT 1 AS n", ()) == [(n = 1,)]
                    @test SP.query(Row, "SELECT \$1::int AS n", (2,)).n == 2
                    @test_throws Postgres.PostgresInterfaceError SP.query(Row, "SELECT \$1::int AS n")
                    @test SP.query(Row, "SELECT 1 AS n", nothing).n == 1
                    @test SP.query(Row, "SELECT \$1::int AS n", (3,)).n == 3
                end
                # On a cache miss PostgreSQL checks the count. The transaction
                # must roll back and the same session must accept a valid bind.
                SP.with_db_connection(; forcenew = true) do
                    sql = "SELECT \$1::int AS n"
                    @test_throws Postgres.PostgresInterfaceError SP.transaction(() -> SP.query(Row, sql))
                    @test SP.query(Row, sql, (4,)).n == 4
                end
            end

            @testset "transactions" begin
                @test_throws ErrorException SP.transaction() do
                    SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES ('c', 'Charlie')")
                    @test SP.in_transaction()
                    error("roll it back")
                end
                @test SP.query(Item, "SELECT id, name, size FROM scopedpostgres_items WHERE id = 'c'") === nothing
                count = SP.transaction() do
                    SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES ('c', 'Charlie')")
                    # A nested transaction joins the outer one, on the same session.
                    inner = SP.transaction() do
                        SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid
                    end
                    @test inner == SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid
                    SP.query(@NamedTuple{n::Int}, "SELECT count(*)::int AS n FROM scopedpostgres_items").n
                end
                @test count == 3
                @test !SP.in_transaction()
                err = try
                    SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES ('a', 'Again')")
                catch e
                    e
                end
                @test SP.sqlstate(err) == "23505"
                @test SP.constraint_name(err) == "scopedpostgres_items_pkey"
                # A read's database error inside a transaction is the error the transaction
                # throws, not the "transaction is aborted" error of the statement after it.
                N = Union{Nothing,@NamedTuple{n::Int}}
                err = try
                    SP.transaction() do
                        read = SP.spawn_read(() -> SP.query(@NamedTuple{n::Int}, "SELECT 'x'::int AS n"), N)
                        SP.query(@NamedTuple{n::Int}, "SELECT 1 AS n")
                        fetch(read)
                    end
                catch e
                    e
                end
                @test SP.sqlstate(err) == "22P02"
                # Later statements throw the error that ended the transaction, not PostgreSQL's
                # "current transaction is aborted", until a rollback to a savepoint.
                SP.transaction() do
                    run(sql) = SP.sqlstate(try SP.execute(sql) catch e; e end)
                    SP.execute("SAVEPOINT s")
                    @test run("SELECT 1 / 0") == "22012"
                    @test run("SELECT 1") == "22012"
                    SP.execute("ROLLBACK TO SAVEPOINT s")
                    @test SP.query(@NamedTuple{n::Int}, "SELECT 1 AS n").n == 1
                    @test_throws Postgres.Error Postgres.DBInterface.execute(SP.current_connection(), "SELECT 'x'::int")
                    @test run("SELECT 1") == "25P02" # the pool did not see what went wrong
                    SP.execute("ROLLBACK TO SAVEPOINT s")
                end
                # Other errors still wait for fetch.
                SP.transaction() do
                    read = SP.spawn_read(() -> throw(ArgumentError("bad id")), Int)
                    @test SP.query(@NamedTuple{n::Int}, "SELECT 1 AS n").n == 1
                    @test_throws ArgumentError("bad id") fetch(read)
                end
            end

            @testset "reads spawned in a transaction" begin
                N = @NamedTuple{n::Int}
                count_sql = "SELECT count(*)::int AS n FROM scopedpostgres_items"
                total = SP.query(N, count_sql).n
                sent_with(read) = read isa SP.SpawnedRow ? read.rows.source.batch : read.source.batch
                SP.read_snapshot() do
                    items = SP.spawn_queryall(Item, "SELECT id, name, size FROM scopedpostgres_items ORDER BY id")
                    none = SP.spawn_query(Item, "SELECT id, name, size FROM scopedpostgres_items WHERE id = \$1", ("z",))
                    one = SP.spawn_query(N, "SELECT 1 AS n")
                    @test items isa SP.SpawnedRows{Item}
                    # Held back until something needs an answer, then sent in one round trip.
                    batch = sent_with(items)
                    @test isopen(batch)
                    @test SP.query(N, "SELECT 2 AS n") == (n = 2,)
                    @test !isopen(batch)
                    @test sent_with(none) === sent_with(one) === batch
                    @test length(batch.statements) == 4
                    @test length(@inferred(fetch(items))) == total
                    @test first(fetch(items)) == (id = "a", name = "Alpha", size = 3)
                    @test fetch(none) === nothing
                    @test fetch(one) == (n = 1,)
                    later = SP.spawn_query(N, "SELECT 3 AS n")
                    @test isopen(sent_with(later))
                    @test fetch(later) == (n = 3,)
                    @test_throws ArgumentError fetch(SP.spawn_query(N, "SELECT generate_series(1, 2) AS n"))
                    tasks = [@async(SP.spawn_query(N, "SELECT \$1::int AS n", (i,))) for i in 1:5]
                    @test [fetch(fetch(task)).n for task in tasks] == 1:5
                end
                # An unrelated task cannot send a batch on the owner's connection.
                pending = Ref{SP.SpawnedRow{N}}()
                outsider = Task(() -> fetch(pending[]))
                SP.transaction() do
                    pending[] = SP.spawn_query(N, "SELECT 1 AS n")
                    wait(schedule(outsider); throw = false)
                    @test outsider.exception isa ArgumentError
                    @test isopen(sent_with(pending[]))
                end
                @test fetch(pending[]).n == 1

                # A read keeps its place among the transaction's other statements.
                SP.transaction() do
                    before = SP.spawn_query(N, count_sql)
                    SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES ('e', 'Echo')")
                    between = SP.spawn_query(N, count_sql)
                    Postgres.DBInterface.execute(SP.current_connection(), "DELETE FROM scopedpostgres_items WHERE id = 'e'")
                    after = SP.spawn_query(N, count_sql)
                    @test [fetch(read).n for read in (before, between, after)] == [total, total + 1, total]
                end
                # Whatever sends the reads throws the first database error, and so does each fetch.
                err = try
                    SP.transaction() do
                        bad = SP.spawn_query(N, "SELECT 'x'::int AS n")
                        good = SP.spawn_query(N, "SELECT 1 AS n")
                        for run in (() -> SP.query(N, "SELECT 2 AS n"), () -> fetch(bad), () -> fetch(good))
                            @test SP.sqlstate(try run() catch e; e end) == "22P02"
                        end
                        fetch(good)
                    end
                catch e
                    e
                end
                @test SP.sqlstate(err) == "22P02"
                # Fetching an old result runs no SQL. It can neither clear a new error
                # nor restore an error that a savepoint rollback has cleared.
                SP.transaction() do
                    state(f) = SP.sqlstate(try f() catch e; e end)
                    old = SP.spawn_query(N, "SELECT 1 AS n")
                    SP.execute("SAVEPOINT s")
                    @test state(() -> SP.execute("SELECT 1 / 0")) == "22012"
                    @test fetch(old).n == 1
                    @test state(() -> SP.execute("SELECT 1")) == "22012"
                    rejected = SP.spawn_query(N, "SELECT 2 AS n")
                    @test state(() -> fetch(rejected)) == "22012"
                    SP.execute("ROLLBACK TO SAVEPOINT s")
                    @test state(() -> SP.execute("SELECT 'x'::int")) == "22P02"
                    @test state(() -> fetch(rejected)) == "22012"
                    @test state(() -> SP.execute("SELECT 1")) == "22P02"
                    SP.execute("ROLLBACK TO SAVEPOINT s")
                end
                # A read that nobody fetches still runs before the commit.
                err = try
                    SP.transaction() do
                        SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES ('e', 'Echo')")
                        SP.spawn_query(N, "SELECT 1 / 0 AS n")
                    end
                catch e
                    e
                end
                @test SP.sqlstate(err) == "22012"
                @test SP.query(N, count_sql).n == total
                @test fetch(SP.transaction(() -> SP.spawn_query(N, count_sql))).n == total
                # Nobody can send one on a connection that the transaction has given back.
                held = Ref{SP.SpawnedRow{N}}()
                @test_throws ErrorException("roll it back") SP.transaction() do
                    held[] = SP.spawn_query(N, "SELECT 1 AS n")
                    error("roll it back")
                end
                @test_throws Postgres.PostgresInterfaceError fetch(held[])
                # Each read counts as a statement. BEGIN, the reads together, COMMIT: three round trips.
                SP.with_query_counter() do
                    SP.read_snapshot() do
                        @test SP.round_trip_count() == 1
                        SP.spawn_query(N, "SELECT 1 AS n")
                        SP.query(N, "SELECT 2 AS n")
                        @test SP.round_trip_count() == 2
                    end
                    @test (SP.query_count(), SP.round_trip_count()) == (2, 3)
                    # The same with a statement of its own first, and reads that nobody fetches.
                    SP.transaction() do
                        SP.query(N, "SELECT 1 AS n")
                        SP.spawn_query(N, "SELECT 2 AS n")
                        SP.spawn_query(N, "SELECT 3 AS n")
                    end
                    @test (SP.query_count(), SP.round_trip_count()) == (5, 7)
                end
                # Outside a transaction a read runs on its own.
                @test fetch(SP.spawn_query(N, "SELECT 1 AS n")) == (n = 1,)
                SP.with_db_connection() do
                    rows = SP.spawn_queryall(N, "SELECT 1 AS n")
                    @test rows isa SP.SpawnedRows{N}
                    @test istaskdone(rows.source)
                    @test @inferred(fetch(rows)) == [(n = 1,)]
                end
            end

            @testset "reads spawned in a snapshot" begin
                N = @NamedTuple{n::Int}
                # Runs `f` in a snapshot. Returns its result and how many queries each round trip carried.
                function snapshot(f)
                    trips = []
                    ask(n) = begin
                        row = SP.query(N, "SELECT \$1::int AS n", (n,))
                        # Whoever sent a batch comes here first, before anybody starts the next one.
                        batch = SP._TRANSACTION[].reads
                        batch === nothing || batch in trips || push!(trips, batch)
                        row.n
                    end
                    result = SP.with_query_counter() do
                        value = SP.read_snapshot(() -> f(ask))
                        @test SP.round_trip_count() == length(trips) + 2 # BEGIN and COMMIT
                        value
                    end
                    return result, [length(batch.statements) for batch in trips]
                end
                twice(ask, n) = ask(ask(n) + 1)

                # Each trip takes the next query of everyone who waits for one, the caller included.
                result, trips = snapshot() do ask
                    reads = [SP.spawn_read(() -> twice(ask, 10i), Int) for i in 1:3]
                    held = SP.spawn_query(N, "SELECT 7 AS n")
                    own = ask(5)
                    [own, fetch(held).n, map(fetch, reads)...]
                end
                @test result == [5, 7, 11, 21, 31]
                @test trips == [5, 3]
                # Fetching a held read takes the others along too, and reads can spawn reads.
                result, trips = snapshot() do ask
                    outer = SP.spawn_read(Int) do
                        inner = SP.spawn_read(() -> twice(ask, 1), Int)
                        ask(3) + fetch(inner)
                    end
                    held = SP.spawn_query(N, "SELECT 7 AS n")
                    fetch(held).n + fetch(outer)
                end
                @test result == 7 + 3 + 2
                @test trips == [3, 1]

                # A producer can queue on every turn until the caller gets its answer.
                # Bound it here so a regression fails the test instead of hanging it.
                SP.read_snapshot() do
                    done = Ref(false)
                    producer = SP.spawn_read(Int) do
                        queued = 0
                        while !done[] && queued < 20
                            SP.spawn_query(N, "SELECT 1 AS n")
                            queued += 1
                            yield()
                        end
                        queued
                    end
                    @test SP.query(N, "SELECT 2 AS n").n == 2
                    done[] = true
                    @test 0 < fetch(producer) < 20
                end

                # An error that is not the database's belongs to its own read.
                SP.read_snapshot() do
                    bad = SP.spawn_read(() -> throw(ArgumentError("bad id")), Int)
                    good = SP.spawn_read(() -> SP.query(N, "SELECT 1 AS n").n, Int)
                    @test_throws ArgumentError("bad id") fetch(bad)
                    @test fetch(good) == 1
                end
                # A database error ends the snapshot. Reads that come later get that error, and
                # not "current transaction is aborted".
                SP.with_db_connection() do
                    failed = Base.Event()
                    try
                        SP.read_snapshot() do
                            bad = SP.spawn_read(() -> SP.query(N, "SELECT 1 / 0 AS n").n, Int)
                            late = SP.spawn_read(() -> (wait(failed); SP.query(N, "SELECT 1 AS n").n), Int)
                            @test SP.sqlstate(try fetch(bad) catch e; e end) == "22012"
                            notify(failed)
                            @test SP.sqlstate(try fetch(late) catch e; e end) == "22012"
                            @test SP.sqlstate(try SP.query(N, "SELECT 1 AS n") catch e; e end) == "22012"
                            error("give up")
                        end
                    catch e
                        @test e == ErrorException("give up")
                    end
                    # The same connection works again after the rollback.
                    @test SP.query(N, "SELECT 1 AS n").n == 1
                end

                # An unfetched reader can abort the snapshot while the caller is busy.
                # Preserve its error when leaving the block and skip the callbacks.
                called = Ref(false)
                failure = try
                    SP.read_snapshot() do
                        SP.after_commit(() -> called[] = true)
                        bad = SP.spawn_read(() -> SP.query(N, "SELECT 1 / 0 AS n").n, Int)
                        wait(bad.source; throw = false)
                    end
                catch e
                    e
                end
                @test SP.sqlstate(failure) == "22012"
                @test !called[]

                # When the block ends, a read that is not done stops at its next query, and the
                # connection is given back after that.
                steps = Int[]
                abandoned = Ref{Any}()
                @test_throws ErrorException("not found") SP.read_snapshot() do
                    abandoned[] = SP.spawn_read(Int) do
                        for n in 1:3
                            SP.query(N, "SELECT 1 AS n, pg_sleep(0.05)::text AS slept")
                            push!(steps, n)
                        end
                        0
                    end
                    SP.query(N, "SELECT 1 AS n")
                    error("not found")
                end
                @test istaskdone(abandoned[].source)
                # Its next query was refused, or dropped before it was sent.
                @test (try fetch(abandoned[]) catch e; e end) isa Union{ArgumentError,Postgres.PostgresInterfaceError}
                @test steps == [1]
                # A reader cannot start another reader after the owner is done, even
                # when the final flush fails. The pool gets the connection back.
                SP.with_db_connection() do
                    connection = SP.current_connection()
                    late = Ref{SP.SpawnedRead{Int}}()
                    failure = try
                        SP.read_snapshot() do
                            late[] = SP.spawn_read(() -> fetch(SP.spawn_read(() -> 1, Int)), Int)
                            SP.spawn_query(N, "SELECT 1 / 0 AS n")
                        end
                    catch e
                        e
                    end
                    @test SP.sqlstate(failure) == "22012"
                    @test istaskdone(late[].source)
                    @test_throws ArgumentError fetch(late[])
                    @test SP.current_connection() === connection
                    @test SP.query(N, "SELECT 1 AS n").n == 1
                end
                for run in (SP.transaction, SP.read_snapshot)
                    stray = run(() -> Task(() -> SP.spawn_read(() -> 1, Int)))
                    wait(schedule(stray); throw = false)
                    @test stray.exception isa ArgumentError
                end

                # In a transaction, which may write, a read is done before spawn_read returns.
                SP.transaction() do
                    for run in (f -> f(), f -> SP.read_snapshot(f))
                        read = run(() -> SP.spawn_read(() -> SP.query(N, "SELECT 1 AS n").n, Int))
                        @test istaskdone(read.source)
                        @test fetch(read) == 1
                    end
                end
            end

            @testset "after a commit" begin
                count_items() = SP.query(@NamedTuple{n::Int}, "SELECT count(*)::int AS n FROM scopedpostgres_items").n
                before = count_items()
                ran = String[]
                function insert_item()
                    SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES ('d', 'Delta')")
                    SP.after_commit(() -> push!(ran, "first, $(SP.in_transaction()), $(count_items() - before)"))
                    # A nested transaction joins the outer one, and so do its functions.
                    SP.transaction(() -> SP.after_commit(() -> push!(ran, "second")))
                    @test isempty(ran)
                    "the block's value"
                end
                @test (@inferred SP.transaction(insert_item)) == "the block's value"
                @test ran == ["first, false, 1", "second"]

                # A task started there does not inherit the transaction or its connection.
                task = Ref{Task}()
                SP.transaction() do
                    SP.after_commit(() -> task[] = @async (SP.in_transaction(), isassigned(SP.DB_CONNECTION)))
                end
                @test fetch(task[]) == (false, false)

                # Nothing runs after a rollback, whether the block or its commit fails.
                empty!(ran)
                @test_throws ErrorException SP.transaction() do
                    SP.after_commit(() -> push!(ran, "after the block threw"))
                    error("roll it back")
                end
                err = try
                    SP.transaction() do
                        SP.execute("""
                            CREATE TEMP TABLE scopedpostgres_deferred (id INT UNIQUE DEFERRABLE INITIALLY DEFERRED)
                            ON COMMIT DROP""")
                        SP.execute("INSERT INTO scopedpostgres_deferred VALUES (1), (1)")
                        SP.after_commit(() -> push!(ran, "after the commit failed"))
                    end
                catch e
                    e
                end
                @test SP.sqlstate(err) == "23505"
                @test isempty(ran)

                # The changes are saved, so a failure is logged and the next function runs.
                @test_logs (:error, "a function given to after_commit failed") SP.transaction() do
                    SP.after_commit(() -> error("no mail server"))
                    SP.after_commit(() -> push!(ran, "still ran"))
                end
                @test ran == ["still ran"]

                # A function may use a transaction, whose own functions run after it commits.
                empty!(ran)
                SP.transaction() do
                    SP.after_commit() do
                        SP.transaction(() -> SP.after_commit(() -> push!(ran, "inner")))
                        push!(ran, "outer")
                    end
                end
                @test ran == ["inner", "outer"]

                SP.execute("DELETE FROM scopedpostgres_items WHERE id = 'd'")
            end

            @testset "after_commit from child tasks" begin
                ran = Int[]
                late = SP.read_snapshot() do
                    @sync for i in 1:32
                        Threads.@spawn SP.after_commit(() -> push!(ran, i))
                    end
                    @test isempty(ran)
                    # A task inherits its scope when created, even if it starts later.
                    Task(() -> SP.after_commit(() -> push!(ran, 0)))
                end
                @test sort(ran) == 1:32
                wait(schedule(late); throw = false)
                @test late.exception isa ArgumentError
            end

            @testset "after_commit on a held connection" begin
                SP.with_db_connection() do
                    conn = SP.current_connection()
                    ran = Bool[]
                    register() = SP.after_commit(() -> push!(ran, SP.current_connection() === conn))
                    # Releasing a savepoint inside someone else's transaction isn't a commit.
                    DBInterface.execute(conn, "BEGIN")
                    try
                        @test_throws ArgumentError register()
                        @test_throws ArgumentError SP.transaction(register)
                    finally
                        DBInterface.execute(conn, "ROLLBACK")
                    end
                    @test_throws ArgumentError DBInterface.transaction(() -> SP.transaction(register), conn)
                    @test_throws ArgumentError SP.transaction() do
                        register()
                        DBInterface.execute(conn, "ROLLBACK")
                    end
                    @test isempty(ran)
                    SP.transaction(register)
                    @test ran == [true]
                end
                ran = Ref(false)
                @test_throws ArgumentError SP.transaction() do
                    SP.after_commit(() -> ran[] = true)
                    Postgres.start_transaction(SP.current_connection())
                end
                @test !ran[]
            end

            @testset "one row or none" begin
                @test_throws ArgumentError SP.query(@NamedTuple{n::Int}, "SELECT n FROM generate_series(1, 2) n")
                @test_throws ArgumentError SP.query(Any, "SELECT n FROM generate_series(1, 2) n")
                err = try
                    SP.query(@NamedTuple{n::Int}, "SELECT n FROM scopedpostgres_missing")
                catch e
                    e
                end
                @test SP.sqlstate(err) == "42P01"
                # An error from the row's own constructor is not taken for "no rows".
                @test_throws ArgumentError SP.query(EmptyInsideRow,
                    "INSERT INTO scopedpostgres_items (id, name) VALUES ('s', 'Sierra') RETURNING id")
            end

            @testset "a write whose row fails to decode runs once" begin
                @test_throws ArgumentError SP.query(RejectsRow,
                    "INSERT INTO scopedpostgres_items (id, name) VALUES (md5(random()::text), 'Romeo') RETURNING id")
                @test SP.query(@NamedTuple{n::Int},
                    "SELECT count(*)::int AS n FROM scopedpostgres_items WHERE name = 'Romeo'").n == 1
            end

            @testset "a SELECT can have effects before a lost reply" begin
                SP.execute("CREATE SEQUENCE scopedpostgres_seq")
                try
                    # The row constructor throws EOF after nextval has run.
                    sql = "SELECT nextval('scopedpostgres_seq') AS n"
                    @test_throws EOFError SP.query(LostRow, sql)
                    @test SP.query(@NamedTuple{n::Int}, "SELECT last_value AS n FROM scopedpostgres_seq").n == 1
                    # A pinned connection never retries, even with explicit opt-in.
                    SP.with_db_connection() do
                        @test_throws EOFError SP.queryall(LostRow, sql; retry_on_disconnect = true)
                    end
                    @test SP.query(@NamedTuple{n::Int}, "SELECT last_value AS n FROM scopedpostgres_seq").n == 2
                    # An error raised by the statement itself is not a failed Bind.
                    err = try
                        SP.execute(raw"""
                            DO $$ BEGIN
                                PERFORM nextval('scopedpostgres_seq');
                                RAISE EXCEPTION 'prepared statement does not exist' USING ERRCODE = '26000';
                            END $$""")
                    catch e
                        e
                    end
                    @test SP.sqlstate(err) == "26000"
                    @test SP.query(@NamedTuple{n::Int}, "SELECT last_value AS n FROM scopedpostgres_seq").n == 3
                finally
                    SP.execute("DROP SEQUENCE scopedpostgres_seq")
                end
            end

            @testset "a connection left inside a transaction is not lent out again" begin
                stray_pid = SP.with_db_connection() do
                    DBInterface.execute(SP.current_connection(), "BEGIN")
                    SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid
                end
                # It is closed rather than kept idle in its transaction, holding its locks.
                # Look from a second pool, which leaves this pool's idle connections alone.
                stray_session(pid) = with_test_pool() do
                    SP.query(@NamedTuple{n::Int},
                        "SELECT count(*)::int AS n FROM pg_stat_activity WHERE pid = \$1", (pid,)).n
                end
                for _ in 1:50
                    stray_session(stray_pid) == 0 && break
                    sleep(0.1)
                end
                @test stray_session(stray_pid) == 0
                SP.transaction() do
                    @test SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid != stray_pid
                    SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES ('t', 'Tango')")
                end
                seen = SP.with_db_connection(; forcenew = true) do
                    SP.query(Item, "SELECT id, name, size FROM scopedpostgres_items WHERE id = 't'")
                end
                @test seen == (id = "t", name = "Tango", size = nothing)
            end

            @testset "a statement the session lost is prepared again" begin
                SP.with_db_connection() do
                    @test SP.query(@NamedTuple{n::Int}, "SELECT 7 AS n").n == 7
                    SP.execute("DEALLOCATE ALL")
                end
                # The pool hands back the same session; its cached statement is gone.
                @test SP.query(@NamedTuple{n::Int}, "SELECT 7 AS n").n == 7
            end

            @testset "an idle connection that died is replaced" begin
                # End the session the pool lends out next, as a server restart does.
                function end_idle_session()
                    pid = SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid
                    with_test_pool() do
                        @test SP.query(@NamedTuple{stopped::Bool},
                            "SELECT pg_terminate_backend(\$1, 5000) AS stopped", (pid,)).stopped
                    end
                end
                named(name) = SP.query(@NamedTuple{n::Int},
                    "SELECT count(*)::int AS n FROM scopedpostgres_items WHERE name = \$1", (name,)).n
                end_idle_session()
                @test SP.query(Item, "SELECT id, name, size FROM scopedpostgres_items WHERE name = 'Alpha'";
                    retry_on_disconnect = true).id == "a"
                # A write that this session has never run is retried, and lands once.
                end_idle_session()
                SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES (md5(random()::text), 'Delta')")
                @test named("Delta") == 1
                end_idle_session()
                SP.transaction() do
                    SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES (md5(random()::text), 'Echo')")
                end
                @test named("Echo") == 1
            end

            @testset "connection errors after BEGIN never replay the body" begin
                for run in (SP.transaction, SP.read_snapshot)
                    calls = Ref(0)
                    @test_throws EOFError run() do
                        calls[] += 1
                        throw(EOFError())
                    end
                    @test calls[] == 1
                    @test !SP.in_transaction()
                end
            end

            @testset "a session keeps the statements it runs" begin
                SP.with_db_connection(; forcenew = true) do
                    # Straight to the driver, so that looking adds no statement.
                    kept() = sort!([row.statement for row in DBInterface.execute(SP.current_connection(),
                        "SELECT statement FROM pg_prepared_statements")])
                    read, write = "SELECT 21 AS n", "UPDATE scopedpostgres_items SET size = size"
                    foreach(_ -> SP.query(@NamedTuple{n::Int}, read), 1:2)
                    foreach(_ -> SP.execute(write), 1:2)
                    @test kept() == [read, write]
                    SP.transaction() do
                        SP.execute(write)
                        SP.query(@NamedTuple{n::Int}, "SELECT 22 AS n")
                    end
                    @test kept() == [read, "SELECT 22 AS n", write]
                end
            end

            @testset "snapshots and one session" begin
                mode() = SP.query(@NamedTuple{isolation::String, read_only::String}, """
                    SELECT current_setting('transaction_isolation') AS isolation,
                        current_setting('transaction_read_only') AS read_only""")
                SP.with_query_counter() do
                    @test SP.read_snapshot(mode) == (isolation = "repeatable read", read_only = "on")
                    @test SP.query_count() == 1
                end
                # The server's default isolation level is configurable.
                defaults = mode()
                SP.transaction() do
                    @test mode() == defaults
                    @test SP.read_snapshot(mode) == defaults
                end
                pids = SP.with_db_connection() do
                    [SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid for _ in 1:3]
                end
                @test allequal(pids)
            end

            @testset "counting statements" begin
                n = SP.with_query_counter() do
                    SP.query(@NamedTuple{n::Int}, "SELECT 1 AS n")
                    SP.queryall(@NamedTuple{n::Int}, "SELECT 1 AS n")
                    SP.execute("SELECT 1")
                    (SP.query_count(), SP.round_trip_count())
                end
                @test n == (3, 3)
                @test (SP.query_count(), SP.round_trip_count()) == (0, 0)
            end

            @testset "connection settings" begin
                @test SP.query(@NamedTuple{zone::String}, "SELECT current_setting('TimeZone') AS zone").zone == "UTC"
                @test SP.query(@NamedTuple{at::DateTime}, "SELECT added_at AS at FROM scopedpostgres_items WHERE id = 'a'").at isa DateTime
                @test SP.pool_stats().in_pool >= 1
            end

            @testset "a stalled connection attempt returns its slot" begin
                with_relay(; silent_from_start = true) do port, _
                    with_test_pool(; host = "localhost", port, limit = 1, prefer_ipv4 = true,
                                   connect_timeout_seconds = 1) do
                        @test_throws "timeout expired while connecting" SP.with_db_connection(() -> nothing)
                        @test SP.pool_stats() == (limit = 1, in_use = 0, in_pool = 0)
                    end
                end
            end

            @testset "a silent connection is given up and replaced" begin
                with_relay() do port, silence!
                    with_test_pool(; host = "127.0.0.1", port, limit = 1, read_timeout_seconds = 1,
                                   connect_timeout_seconds = 10) do
                        Session = @NamedTuple{pid::Int}
                        session() = SP.query(Session, "SELECT pg_backend_pid() AS pid"; retry_on_disconnect = true).pid
                        before = session()
                        silence!()
                        started = time_ns()
                        replacement = session()
                        @test 0.9 < (time_ns() - started) / 1e9 < 10
                        @test replacement != before

                        # A lost BEGIN reply is safe to retry because the body has not run.
                        silence!()
                        runs = Ref(0)
                        @test SP.transaction() do
                            runs[] += 1
                            session()
                        end != replacement
                        @test runs[] == 1

                        # The server receives COMMIT but its reply never reaches the client.
                        # Neither the write nor the callback may be replayed.
                        sent = Ref(false)
                        err = try
                            SP.transaction() do
                                SP.execute("INSERT INTO scopedpostgres_items (id, name) VALUES (md5(random()::text), 'Lost commit')")
                                SP.after_commit(() -> sent[] = true)
                                silence!()
                            end
                        catch e
                            e
                        end
                        @test SP.sqlstate(err) == "08006"
                        @test !sent[]
                        @test SP.query(@NamedTuple{n::Int},
                            "SELECT count(*) AS n FROM scopedpostgres_items WHERE name = 'Lost commit'").n == 1

                        # Cache the INSERT so the reply we lose is for execution, not preparation.
                        insert = "INSERT INTO scopedpostgres_items (id, name) VALUES (md5(random()::text), \$1)"
                        SP.execute(insert, ("Warmup",))
                        silence!()
                        err = try
                            SP.execute(insert, ("Lost reply",))
                        catch e
                            e
                        end
                        @test SP.sqlstate(err) == "08006"
                        @test SP.pool_stats() == (limit = 1, in_use = 0, in_pool = 0)
                        @test SP.query(@NamedTuple{n::Int},
                            "SELECT count(*) AS n FROM scopedpostgres_items WHERE name = 'Lost reply'").n == 1

                        # Even if the caller handles the timeout, the closed socket must leave the pool.
                        SP.with_db_connection() do
                            silence!()
                            @test_throws Postgres.Error session()
                            @test !isopen(SP.current_connection())
                        end
                        @test SP.pool_stats() == (limit = 1, in_use = 0, in_pool = 0)
                    end
                end
            end
            SP.execute("DROP TABLE scopedpostgres_items")
        end

        with_test_pool(; time_zone = "America/Denver", timestamps_as_text = true, application_name = "scopedpostgres-test") do
            @test SP.query(@NamedTuple{zone::String}, "SELECT current_setting('TimeZone') AS zone").zone == "America/Denver"
            @test SP.query(@NamedTuple{at::String}, "SELECT TIMESTAMPTZ '2026-01-02 03:04:05Z' AS at").at ==
                "2026-01-01 20:04:05-07"
            @test SP.query(@NamedTuple{name::String}, "SELECT current_setting('application_name') AS name").name ==
                "scopedpostgres-test"
        end

        @testset "session timeouts precede the first transaction" begin
            values_sql = """
                SELECT current_setting('statement_timeout') AS stmt,
                       current_setting('lock_timeout') AS wait,
                       current_setting('idle_in_transaction_session_timeout') AS idle,
                       current_setting('TimeZone') AS zone"""
            Setting = @NamedTuple{stmt::String, wait::String, idle::String, zone::String}
            settings() = SP.query(Setting, values_sql)
            with_test_pool(; limit = 1, time_zone = "America/Denver", statement_timeout_ms = 30_000,
                            lock_timeout_ms = 1234, idle_in_transaction_session_timeout_ms = 0) do
                expected = (stmt = "30s", wait = "1234ms", idle = "0", zone = "America/Denver")
                @test_throws ErrorException SP.transaction() do
                    @test settings() == expected
                    SP.execute("SET LOCAL lock_timeout = 2345")
                    @test settings().wait == "2345ms"
                    error("roll back")
                end
                @test settings() == expected
                @test SP.with_db_connection(settings; forcenew = true) == expected
                @test SP.read_snapshot(settings) == expected
                # Session configuration must not count as an application statement.
                SP.with_query_counter() do
                    @test SP.with_db_connection(settings; forcenew = true) == expected
                    @test SP.query_count() == 1
                end
            end
            with_test_pool(; time_zone = nothing) do
                defaults = settings()
                with_test_pool(; time_zone = nothing, lock_timeout_ms = 1234) do
                    @test SP.read_snapshot(settings) == merge(defaults, (wait = "1234ms",))
                end
            end
        end

        @testset "a failed session setup returns the slot without running the body" begin
            with_test_pool(; limit = 1, time_zone = "Invalid/Zone", lock_timeout_ms = 500) do
                reached = Ref(false)
                for _ in 1:2
                    err = try
                        SP.transaction() do
                            reached[] = true
                        end
                        nothing
                    catch e
                        e
                    end
                    @test err isa SP.StatementNotRun
                    @test SP.sqlstate(err) == "22023"
                    @test !reached[]
                    @test SP.pool_stats() == (limit = 1, in_use = 0, in_pool = 0)
                end
            end
        end

        @testset "a pool cannot open inside another pool's connection" begin
            with_test_pool() do
                SP.with_db_connection() do
                    @test_throws ArgumentError with_test_pool(() -> SP.query(@NamedTuple{n::Int}, "SELECT 1 AS n"))
                end
                SP.transaction() do
                    @test_throws ArgumentError with_test_pool(() -> nothing)
                end
                # Outside a connection block, an inner pool is fine and uses its own connections.
                @test with_test_pool(() -> SP.pool_stats().in_use) == 0
            end
        end

        @testset "a transaction that can't begin on a held connection is not retried on it" begin
            with_test_pool() do
                pool = SP._get_db_pool()
                err = SP.with_db_connection() do
                    pid = SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid
                    killer = SP._acquire_connection(pool; forcenew = true)
                    try
                        DBInterface.execute(killer, "SELECT pg_terminate_backend($pid)")
                    finally
                        SP._release_connection!(pool, killer)
                    end
                    sleep(0.5)
                    try
                        SP.transaction(() -> nothing)
                        nothing
                    catch e
                        e
                    end
                end
                # The caller sees the server's own reason, not a second try's "connection is closed".
                @test SP.sqlstate(err) == "57P01"
            end
        end

        @testset "a migration retires the pool's sessions" begin
            with_test_pool() do
                first_pid = SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid
                @test SP.invalidate_schema!(get(ENV, "PGDATABASE", "postgres")).closed_idle == 1
                @test SP.query(@NamedTuple{pid::Int}, "SELECT pg_backend_pid() AS pid").pid != first_pid
            end
        end
    end
end

end
