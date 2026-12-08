using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>LAB ONLY (#11061), never merged: seeds a field-like Query Store store in its own database, then times the grid's 30-day read.</summary>
public sealed class Lab11061
{
    private const int ServerId = -9111283;
    private const string Db = "lab11061";
    private static readonly DateTime End = DateTime.SpecifyKind(DateTime.Parse(Environment.GetEnvironmentVariable("LAB_END")!, System.Globalization.CultureInfo.InvariantCulture), DateTimeKind.Unspecified);
    private static readonly DateTime Today0 = End.Date;
    private static readonly DateTime TickNow = End;
    private const int Servers = 42;
    private const int Retention = 10;

    private static string Out => Environment.GetEnvironmentVariable("LAB_OUT") ?? "C:/runner/lab11061-out.txt";

    private static void Say(string line)
    {
        File.AppendAllText(Out, line + "\n");
    }

    private static string StoreCs()
    {
        var b = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!) { Database = Db, CommandTimeout = 3000, Timeout = 60 };
        return b.ConnectionString;
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct, params (string, object)[] ps)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 3000 };
        foreach (var (n, v) in ps) { cmd.Parameters.AddWithValue(n, v); }
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<string>> TextRowsAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 600 };
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            rows.Add(string.Join(" | ", Enumerable.Range(0, r.FieldCount).Select(i => r.IsDBNull(i) ? "NULL" : Convert.ToString(r.GetValue(i), System.Globalization.CultureInfo.InvariantCulture))));
        }
        return rows;
    }

    [Fact]
    public async Task Lab()
    {
        var phase = Environment.GetEnvironmentVariable("LAB_PHASE");
        Assert.SkipWhen(string.IsNullOrEmpty(phase), "lab only");
        var ct = TestContext.Current.CancellationToken;
        if (phase == "seed") { await SeedAsync(ct); }
        else if (phase == "read") { await ReadAsync(ct); }
        else if (phase == "explain") { await ExplainAsync(ct); }
        else if (phase == "dump") { Dump(); }
        else if (phase == "cost") { await CostAsync(ct); }
        else if (phase == "dropindex") { await DropIndexAsync(ct); }
        else if (phase == "buildindex") { await BuildIndexAsync(ct); }
    }

    private static async Task DropIndexAsync(CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        await ExecAsync(conn, QueryStoreBackgroundIndexes.GridDailyRanking.PlainDropSql, ct);
        Say("index dropped");
    }

    private static async Task BuildIndexAsync(CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        await QueryStoreBackgroundIndexes.EnsureAsync(conn, QueryStoreBackgroundIndexes.GridDailyRanking, NullLogger.Instance, ct);
        await ExecAsync(conn, "VACUUM (ANALYZE) collect.query_store_grid_daily", ct);
        await ExecAsync(conn, "CHECKPOINT", ct);
        Say("index built and vacuumed");
    }

    /// <summary>The index's size and build rate, and the daily build's cost without it and with it (the tick rebuilds every built day).</summary>
    private static async Task CostAsync(CancellationToken ct)
    {
        QueryStoreClosedDayRollup.SetReadClockForTests(Db, TickNow, Retention);
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        var postgres = NpgsqlDataSource.Create(StoreCs());
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var store = new QueryStoreClosedDayRollupLiveTests.Store { Scratch = null!, Connection = conn, Postgres = postgres, Runner = runner, Viewer = null! };
        await ExecAsync(conn, QueryStoreBackgroundIndexes.GridDailyRanking.PlainDropSql, ct);
        var rows = await TextRowsAsync(conn, "SELECT count(*) FROM collect.query_store_grid_daily", ct);
        Say($"COST daily rows before {rows[0]}");
        for (var pass = 0; pass < 2; pass++)
        {
            await ExecAsync(conn, "UPDATE collect.query_store_closed_day_built SET rebuild_needed = TRUE WHERE NOT removed", ct);
            var sw = Stopwatch.StartNew();
            var t = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, Retention, ct, TickNow, null, allowStepFailure: true);
            Say($"COST tick NOINDEX pass {pass}: built {t.Built} failed {t.Failed} {sw.ElapsedMilliseconds} ms");
        }

        var swb = Stopwatch.StartNew();
        await QueryStoreBackgroundIndexes.EnsureAsync(conn, QueryStoreBackgroundIndexes.GridDailyRanking, NullLogger.Instance, ct);
        var buildMs = swb.ElapsedMilliseconds;
        var size = await TextRowsAsync(conn, "SELECT count(*), pg_relation_size('collect.ix_query_store_grid_daily_ranking'), pg_size_pretty(pg_relation_size('collect.ix_query_store_grid_daily_ranking')), pg_size_pretty(pg_relation_size('collect.query_store_grid_daily')), pg_size_pretty(pg_relation_size('collect.ux_query_store_grid_daily')), pg_size_pretty(pg_relation_size('collect.idx_query_store_grid_daily_query')), pg_relation_size('collect.query_store_grid_daily') FROM collect.query_store_grid_daily", ct);
        Say($"COST index build {buildMs} ms; rows | idx bytes | idx size | heap size | ux size | query idx size | heap bytes: {size[0]}");
        for (var pass = 0; pass < 2; pass++)
        {
            await ExecAsync(conn, "UPDATE collect.query_store_closed_day_built SET rebuild_needed = TRUE WHERE NOT removed", ct);
            var sw = Stopwatch.StartNew();
            var t = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, Retention, ct, TickNow, null, allowStepFailure: true);
            Say($"COST tick WITHINDEX pass {pass}: built {t.Built} failed {t.Failed} {sw.ElapsedMilliseconds} ms");
        }

        /* The visibility: the keys read's heap fetches straight after the tick's rewrite, before any vacuum, then after one. */
        var vm = await TextRowsAsync(conn, "SELECT relallvisible, relpages FROM pg_class WHERE oid = 'collect.query_store_grid_daily'::regclass", ct);
        Say($"COST after tick, before vacuum: pg_class relallvisible | relpages: {vm[0]}");
        var vm2 = await TextRowsAsync(conn, "SELECT n_live_tup, n_dead_tup, n_ins_since_vacuum, last_autovacuum, autovacuum_count FROM pg_stat_all_tables WHERE relid = 'collect.query_store_grid_daily'::regclass", ct);
        Say($"COST autovacuum state: live | dead | ins since vacuum | last autovacuum | count: {vm2[0]}");
        await ExplainAsync(ct, "NOVACUUM");
        await ExecAsync(conn, "VACUUM (ANALYZE) collect.query_store_grid_daily", ct);
        await ExplainAsync(ct, "VACUUMED");
        var vm3 = await TextRowsAsync(conn, "SELECT relallvisible, relpages FROM pg_class WHERE oid = 'collect.query_store_grid_daily'::regclass", ct);
        Say($"COST after vacuum: relallvisible | relpages: {vm3[0]}");
        await ExecAsync(conn, "CHECKPOINT", ct);
    }

    /// <summary>Prints the statements the Viewer sends, gzipped and base64, so a psql file can carry their exact text.</summary>
    private static void Dump()
    {
        var parts = new Dictionary<string, string>
        {
            ["served"] = QueryStoreClosedDayRollup.ServedDaysSql,
            ["keys_split"] = ViewerDataService.QueryStoreTopRollupSplitKeysSqlFor("__SLACK__"),
            ["top_split"] = ViewerDataService.QueryStoreTopRollupSplitByKeysSqlFor("__SLACK__"),
            ["keys_plain"] = ViewerDataService.QueryStoreTopRollupKeysSql,
            ["top_plain"] = ViewerDataService.QueryStoreTopRollupByKeysSql,
            ["slack"] = QueryStoreIntervalWide.EdgeMarginSqlFor(TimeSpan.FromHours(24) + QueryStoreIntervalWide.IntervalStartSlack),
            ["horizon"] = QueryStoreIntervalPartitions.WideHorizonDays.ToString(),
        };
        var json = System.Text.Json.JsonSerializer.Serialize(parts);
        using var ms = new MemoryStream();
        using (var gz = new System.IO.Compression.GZipStream(ms, System.IO.Compression.CompressionLevel.SmallestSize, true))
        {
            gz.Write(Encoding.UTF8.GetBytes(json));
        }

        var b64 = Convert.ToBase64String(ms.ToArray());
        for (var i = 0; i < b64.Length; i += 2000) { Say("B64 " + i / 2000 + " " + b64.Substring(i, Math.Min(2000, b64.Length - i))); }
        Say("B64 END " + b64.Length);
    }

    private static async Task SeedAsync(CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var groupsPerInterval = int.Parse(Environment.GetEnvironmentVariable("LAB_A") ?? "3000");
        var groupsOther = int.Parse(Environment.GetEnvironmentVariable("LAB_B") ?? "300");
        var universe = int.Parse(Environment.GetEnvironmentVariable("LAB_U") ?? "60000");
        var hot = int.Parse(Environment.GetEnvironmentVariable("LAB_HOT") ?? "1200");
        var universeOther = 20000;
        var hotOther = 150;
        var admin = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!) { Database = "postgres" };
        await using (var a = new NpgsqlConnection(admin.ConnectionString))
        {
            await a.OpenAsync(ct);
            await ExecAsync(a, $"DROP DATABASE IF EXISTS {Db} WITH (FORCE)", ct);
            await ExecAsync(a, $"CREATE DATABASE {Db}", ct);
        }

        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        await PgMigrations.MigrateAsync(conn, ct);
        Say($"migrated {sw.ElapsedMilliseconds} ms");
        await ExecAsync(conn, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", ct);
        var ver = await TextRowsAsync(conn, "SELECT version(), (SELECT extversion FROM pg_extension WHERE extname='timescaledb')", ct);
        Say("versions: " + string.Join(" ; ", ver));

        await QueryStoreIntervalRetentionTestKit.PromoteAsync(conn, QueryStoreIntervalPartitions.Wide, Today0.AddDays(-14), NullLogger.Instance, ct);
        var ahead = await QueryStoreIntervalPartitions.CreateAheadAsync(conn, QueryStoreIntervalPartitions.Wide, Today0.AddDays(3), NullLogger.Instance, ct);
        Say($"promoted + create-ahead {ahead.Outcome} {ahead.Detail} {sw.ElapsedMilliseconds} ms");

        var postgres = NpgsqlDataSource.Create(StoreCs());
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        await QueryStoreIntervalWideGridLiveTests.SeedGridAsync(runner, ServerId, Today0, ct);
        await ExecAsync(conn, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @v WHERE server_id = @s", ct, ("s", ServerId), ("v", Today0.AddDays(-90)));
        await ExecAsync(conn, "DELETE FROM collect.query_store_interval_wide WHERE server_id = @s", ct, ("s", ServerId));
        await ExecAsync(conn, "INSERT INTO collect.servers (server_id, server_name, is_enabled) SELECT @s + g, 'lab-11061-' || g, TRUE FROM generate_series(0, 41) AS g ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE", ct, ("s", ServerId));

        /* The query text table: one row per (database, query id), 600 bytes of text. */
        await ExecAsync(conn, $@"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
SELECT @s, 'db' || (g % 20), 1000 + g, 'SELECT /* lab */ ' || repeat('col' || g || ', ', 80) || ' 1 FROM dbo.t' || g, @now
FROM generate_series(1, {universe}) AS g", ct, ("s", ServerId), ("now", End));
        Say($"text seeded {sw.ElapsedMilliseconds} ms");

        var tail = universe - hot;
        var tailOther = universeOther - hotOther;
        for (var d = 0; d <= Retention; d++)
        for (var hour = 0; hour < 24; hour++)
        {
            var day = Today0.AddDays(d - Retention);
            if (day.AddHours(hour) >= End) { continue; }
            await ExecAsync(conn, $@"
INSERT INTO collect.query_store_interval_wide
(
    collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
    module_name, query_hash, execution_count,
    avg_duration_us, min_duration_us, max_duration_us, avg_cpu_time_us, min_cpu_time_us, max_cpu_time_us,
    avg_logical_io_reads, min_logical_io_reads, max_logical_io_reads, avg_logical_io_writes, min_logical_io_writes, max_logical_io_writes,
    avg_physical_io_reads, min_physical_io_reads, max_physical_io_reads, avg_clr_time_us, min_clr_time_us, max_clr_time_us,
    min_dop, max_dop, avg_query_max_used_memory, min_query_max_used_memory, max_query_max_used_memory,
    avg_rowcount, min_rowcount, max_rowcount, avg_num_physical_io_reads, min_num_physical_io_reads, max_num_physical_io_reads,
    avg_log_bytes_used, min_log_bytes_used, max_log_bytes_used, avg_tempdb_space_used, min_tempdb_space_used, max_tempdb_space_used,
    plan_type, plan_forcing_type, is_forced_plan, force_failure_count, last_force_failure_reason, compatibility_level,
    query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc
)
SELECT
    i.starts + interval '70 minutes', @s + sv, 'db' || (g.g % 20), 1000 + g.g, 2000 + g.g,
    CASE WHEN g.g % 6 = 0 THEN 'Aborted' ELSE 'Regular' END, i.starts + interval '10 minutes', i.starts + interval '65 minutes',
    CASE WHEN g.g % 4 = 0 THEN 'dbo.proc_' || g.g END, '0xH' || g.g, 1 + (g.g * 7 + h) % 500,
    v.n, v.n / 2, v.n * 3, v.n + 11, (v.n + 11) / 2, (v.n + 11) * 3,
    v.n % 977, (v.n % 977) / 2, (v.n % 977) * 3, v.n % 53, 0, (v.n % 53) * 2,
    CASE WHEN g.g % 7 = 0 THEN NULL ELSE v.n % 31 END, CASE WHEN g.g % 7 = 0 THEN NULL ELSE 0 END, CASE WHEN g.g % 7 = 0 THEN NULL ELSE (v.n % 31) * 4 END,
    CASE WHEN g.g % 5 = 0 THEN NULL ELSE v.n % 13 END, CASE WHEN g.g % 5 = 0 THEN NULL ELSE 0 END, CASE WHEN g.g % 5 = 0 THEN NULL ELSE v.n % 17 END,
    1, 1 + g.g % 8, v.n % 4096, (v.n % 4096) / 2, (v.n % 4096) * 2,
    v.n % 211, 0, (v.n % 211) * 5, v.n % 19, 0, (v.n % 19) * 3,
    v.n % 7001, 0, (v.n % 7001) * 2, CASE WHEN h = 7 THEN NULL ELSE v.n % 89 END, 0, (v.n % 89) * 2,
    CASE WHEN g.g % 3 = 0 THEN 'Compiled Plan' END, NULL, FALSE, g.g % 3,
    CASE WHEN g.g % 11 = 0 THEN 'NO_PLAN' END, 160,
    '0xP' || g.g, NULL, @dn * 24 + h, i.starts, i.starts + interval '1 hour'
FROM generate_series(@h, @h) AS h
CROSS JOIN generate_series(0, {Servers - 1}) AS sv
CROSS JOIN generate_series(1, {groupsPerInterval}) AS q
CROSS JOIN LATERAL (SELECT CASE WHEN sv = 0 THEN {groupsPerInterval} ELSE {groupsOther} END AS ga, CASE WHEN sv = 0 THEN {hot} ELSE {hotOther} END AS hot, CASE WHEN sv = 0 THEN {tail} ELSE {tailOther} END AS tail) AS p
CROSS JOIN LATERAL (SELECT @day + make_interval(hours => h) AS starts) AS i
CROSS JOIN LATERAL (SELECT CASE WHEN q <= p.hot THEN q ELSE p.hot + 1 + (((CAST(@dn AS bigint) * 24 + h) * p.ga + q) * 7919) % p.tail END AS g) AS g
CROSS JOIN LATERAL (SELECT CAST(1000 + (g.g * 131 + @dn * 17 + h * 7 + sv) % 90000 AS bigint) AS n) AS v
WHERE q <= p.ga
ORDER BY q / 40, sv", ct, ("s", ServerId), ("day", day), ("dn", d + Retention), ("h", hour));
            if (hour == 0) { Say($"day {d} seeded {sw.ElapsedMilliseconds} ms"); }
        }

        Say($"interval rows seeded {sw.ElapsedMilliseconds} ms");
        foreach (var spec in new[] { QueryStoreBackgroundIndexes.WideServerFirstExec, QueryStoreBackgroundIndexes.WideNullStartFirstExec, QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec })
        {
            await QueryStoreBackgroundIndexes.EnsureAsync(conn, spec, NullLogger.Instance, ct);
        }

        Say($"background indexes {sw.ElapsedMilliseconds} ms");
        await ExecAsync(conn, "DELETE FROM collect.query_store_closed_day_built", ct);
        var store = new QueryStoreClosedDayRollupLiveTests.Store { Scratch = null!, Connection = conn, Postgres = postgres, Runner = runner, Viewer = null! };
        var tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, Retention, ct, TickNow, null, allowStepFailure: true);
        Say($"tick built {tick.Built} failed {tick.Failed} {sw.ElapsedMilliseconds} ms");
        var cover = await QueryStoreIntervalWideCoverIndex.EnsureAsync(conn, QueryStoreIntervalPartitions.Wide, End.AddHours(13), NullLogger.Instance, ct);
        Say($"cover {cover.Outcome} {cover.Detail} {cover.Count} {sw.ElapsedMilliseconds} ms");
        await ExecAsync(conn, "VACUUM (ANALYZE) collect.query_store_interval_wide", ct);
        await ExecAsync(conn, "VACUUM (ANALYZE) collect.query_store_grid_daily", ct);
        await ExecAsync(conn, "VACUUM (ANALYZE) collect.query_store_text", ct);
        await ExecAsync(conn, "CHECKPOINT", ct);
        await ExecAsync(conn, $"ALTER DATABASE {Db} SET work_mem = '64MB'", ct);
        var sizes = await TextRowsAsync(conn, "SELECT (SELECT count(*) FROM collect.query_store_interval_wide), (SELECT count(*) FROM collect.query_store_grid_daily), pg_size_pretty(pg_total_relation_size('collect.query_store_interval_wide')), pg_size_pretty(pg_total_relation_size('collect.query_store_grid_daily')), (SELECT count(*) FROM collect.query_store_closed_day_built WHERE NOT removed)", ct);
        Say("rows: wide | daily | wide size | daily size | built days: " + string.Join(" ; ", sizes));
        Say($"seed done {sw.ElapsedMilliseconds} ms");
    }

    private static string Digest(IEnumerable<ViewerQueryStoreRow> rows)
    {
        var text = string.Join("\n", rows.Select(QueryStoreClosedDayRollupLiveTests.GridLine));
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..16];
    }

    private static async Task ReadAsync(CancellationToken ct)
    {
        var label = Environment.GetEnvironmentVariable("LAB_LABEL") ?? "run";
        QueryStoreClosedDayRollup.SetReadClockForTests(Db, TickNow, Retention);
        await using var side = new NpgsqlConnection(StoreCs());
        await side.OpenAsync(ct);
        await ExecAsync(side, "SELECT pg_stat_statements_reset()", ct);
        await using var viewer = new ViewerDataService(StoreCs());
        var sw = Stopwatch.StartNew();
        var grid = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, End.AddDays(-int.Parse(Environment.GetEnvironmentVariable("LAB_DAYS") ?? "9")), End, 50, null, null, null, ct);
        var cold = sw.Elapsed.TotalMilliseconds;
        Say($"[{label}] COLD grid {cold:F1} ms rows {grid.Rows.Count} digest {Digest(grid.Rows)} table {grid.Plan?.UseTable} shape {grid.Plan?.Source?.Shape}");
        foreach (var line in await TextRowsAsync(side,
            "SELECT calls, round(total_exec_time::numeric, 1), left(regexp_replace(query, '\\s+', ' ', 'g'), 80), right(regexp_replace(query, '\\s+', ' ', 'g'), 50) FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) ORDER BY total_exec_time DESC LIMIT 12", ct))
        {
            Say($"[{label}]   stmt {line}");
        }

        var warm = new List<double>();
        for (var i = 0; i < 3; i++)
        {
            sw.Restart();
            var g2 = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, End.AddDays(-int.Parse(Environment.GetEnvironmentVariable("LAB_DAYS") ?? "9")), End, 50, null, null, null, ct);
            warm.Add(sw.Elapsed.TotalMilliseconds);
            if (Digest(g2.Rows) != Digest(grid.Rows)) { Say($"[{label}] WARM DIGEST DIFFERS"); }
        }

        Say($"[{label}] WARM {string.Join(", ", warm.Select(w => w.ToString("F1")))} ms");
    }

    private static async Task ExplainAsync(CancellationToken ct, string label = "")
    {
        QueryStoreClosedDayRollup.SetReadClockForTests(Db, TickNow, Retention);
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        var runStart = Today0.AddDays(-29);
        var runEnd = Today0;
        var readStart = End.AddDays(-int.Parse(Environment.GetEnvironmentVariable("LAB_DAYS") ?? "9"));
        var (keysSql, _) = ViewerDataService.QueryStoreTopRollupStatements(splitBuilt: true, TimeSpan.FromHours(24));
        await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " + keysSql, conn) { CommandTimeout = 600 };
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = readStart });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
        cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 250 });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = runStart });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = runEnd });
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct)) { Say("EXPLAIN keys " + label + ": " + r.GetString(0)); }
    }
}
