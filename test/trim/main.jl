# Compiled with `juliac` in CI to check that the pool, typed queries, transactions and
# their `after_commit` functions, snapshots, spawned reads, schema invalidation, and the
# retry and error paths stay trim-safe, then run against the CI database (PGHOST, PGPORT,
# PGUSER, PGPASSWORD, PGDATABASE).
using ScopedPostgres

const Item = @NamedTuple{id::String, name::String, size::Union{Int,Nothing}}

# What a reader builds need not be something a database row can be decoded into.
struct Page
    items::Vector{Item}
    sizes::Dict{String,Int}
end

function check(name::String, ok::Bool)::Bool
    println(Core.stdout, ok ? "ok   " : "FAIL ", name)
    return ok
end

function run_checks()::Bool
    # Fails, instead of replacing it, when the database already has this table.
    ScopedPostgres.execute("CREATE TABLE trim_items (id TEXT PRIMARY KEY, name TEXT NOT NULL, size INT)")
    ScopedPostgres.execute("INSERT INTO trim_items VALUES (\$1, \$2, \$3)", ("a", "Alpha", 3))
    ScopedPostgres.execute("INSERT INTO trim_items VALUES (\$1, \$2, \$3)", ("b", "Bravo", nothing))
    ok = check("query", ScopedPostgres.query(Item, "SELECT id, name, size FROM trim_items WHERE id = \$1", ("a",)) ==
        (id = "a", name = "Alpha", size = 3))
    ok &= check("queryall", length(ScopedPostgres.queryall(Item, "SELECT id, name, size FROM trim_items")) == 2)
    rolled_back = try
        ScopedPostgres.transaction() do
            ScopedPostgres.execute("INSERT INTO trim_items VALUES ('c', 'Charlie', NULL)")
            error("roll back")
        end
        false
    catch
        ScopedPostgres.query(Item, "SELECT id, name, size FROM trim_items WHERE id = 'c'") === nothing
    end
    ok &= check("transaction rolls back", rolled_back)
    order = Int[]
    result = ScopedPostgres.transaction() do
        ScopedPostgres.after_commit(() -> push!(order, 1))
        ScopedPostgres.after_commit() do
            push!(order, 2)
            error("callback failed")
        end
        ScopedPostgres.after_commit(() -> push!(order, 3))
        42
    end
    ok &= check("after_commit", result == 42 && order == [1, 2, 3])
    level = ScopedPostgres.read_snapshot() do
        ScopedPostgres.query(@NamedTuple{level::String},
            "SELECT current_setting('transaction_isolation') AS level").level
    end
    ok &= check("read_snapshot", level == "repeatable read")
    spawned = ScopedPostgres.spawn_queryall(Item, "SELECT id, name, size FROM trim_items", nothing;
        retry_on_disconnect = true)
    ok &= check("spawn_queryall", length(fetch(spawned)) == 2)
    ok &= check("reads spawned in a snapshot", ScopedPostgres.read_snapshot() do
        items = ScopedPostgres.spawn_queryall(Item, "SELECT id, name, size FROM trim_items")
        bravo = ScopedPostgres.spawn_query(Item, "SELECT id, name, size FROM trim_items WHERE id = \$1", ("b",))
        none = ScopedPostgres.spawn_query(Item, "SELECT id, name, size FROM trim_items WHERE id = \$1", ("z",))
        sizes = ScopedPostgres.spawn_read(Vector{Int}) do
            named = ScopedPostgres.queryall(Item, "SELECT id, name, size FROM trim_items WHERE size IS NOT NULL")
            ids = String[item.id for item in named]
            Int[row.n for row in ScopedPostgres.queryall(@NamedTuple{n::Int},
                "SELECT size AS n FROM trim_items WHERE id = ANY(\$1)", (ids,))]
        end
        ScopedPostgres.query(@NamedTuple{n::Int}, "SELECT 1 AS n") == (n = 1,) && length(fetch(items)) == 2 &&
            fetch(bravo) == (id = "b", name = "Bravo", size = nothing) && fetch(none) === nothing && fetch(sizes) == [3]
    end)
    reader = ScopedPostgres.spawn_read(Page) do
        items = ScopedPostgres.queryall(Item, "SELECT id, name, size FROM trim_items ORDER BY id")
        Page(items, Dict{String,Int}(item.id => something(item.size, 0) for item in items))
    end
    page = fetch(reader)
    ok &= check("spawn_read of a struct", length(page.items) == 2 && page.sizes == Dict("a" => 3, "b" => 0))
    pages = ScopedPostgres.spawn_read(() -> [page], Vector{Page})
    ok &= check("spawn_read of a vector of structs", only(fetch(pages)) === page)
    code = try
        ScopedPostgres.execute("INSERT INTO trim_items VALUES ('a', 'Again', NULL)")
        nothing
    catch e
        println(Core.stdout, "     ", ScopedPostgres.error_brief(e))
        ScopedPostgres.sqlstate(e)
    end
    ok &= check("sqlstate", code == "23505")
    counts = ScopedPostgres.with_query_counter() do
        ScopedPostgres.query(@NamedTuple{n::Int}, "SELECT 1 AS n")
        (ScopedPostgres.query_count(), ScopedPostgres.round_trip_count())
    end
    ok &= check("query counter", counts == (1, 1))
    retired = ScopedPostgres.invalidate_schema!(get(ENV, "PGDATABASE", "postgres"))
    ok &= check("invalidate_schema!", retired.pools == 1 &&
        ScopedPostgres.query(@NamedTuple{n::Int}, "SELECT 1 AS n") == (n = 1,))
    ok &= check("session timeout after reconnect", ScopedPostgres.query(@NamedTuple{wait::String},
        "SELECT current_setting('lock_timeout') AS wait") == (wait = "2345ms",))
    ScopedPostgres.execute("DROP TABLE trim_items")
    return ok
end

function (@main)(args::Vector{String})::Cint
    port = something(tryparse(Int, get(ENV, "PGPORT", "5432")), 5432)
    ok = try
        ScopedPostgres.with_db_pool(run_checks, get(ENV, "PGHOST", "localhost"), get(ENV, "PGUSER", "postgres"),
            get(ENV, "PGPASSWORD", ""), get(ENV, "PGDATABASE", "postgres"), port; limit = 4, lock_timeout_ms = 2345,
            connect_timeout_seconds = 10, read_timeout_seconds = 60)
    catch e
        # A trimmed program cannot print an exception that nobody catches.
        println(Core.stdout, "FAIL ", ScopedPostgres.error_brief(e))
        false
    end
    println(Core.stdout, ok ? "all checks passed" : "some checks failed")
    return ok ? Cint(0) : Cint(1)
end
