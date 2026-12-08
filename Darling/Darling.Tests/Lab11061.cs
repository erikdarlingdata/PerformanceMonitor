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
    private const int Retention = 13;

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

    private static int Days => int.Parse(Environment.GetEnvironmentVariable("LAB_DAYS") ?? "30");

    [Fact]
    public async Task Lab()
    {
        var phase = Environment.GetEnvironmentVariable("LAB_PHASE");
        Assert.SkipWhen(string.IsNullOrEmpty(phase), "lab only");
        var ct = TestContext.Current.CancellationToken;
        if (phase == "seed") { await SeedAsync(ct); }
        else if (phase == "buildindex") { await BuildIndexAsync(ct); }
        else if (phase == "readkeys") { await ReadKeysAsync(ct); }
        else if (phase == "read") { await ReadAsync(ct); }
        else if (phase == "newday") { await NewDayAsync(ct); }
        else if (phase == "cost") { await CostAsync(ct); }
    }

    private static async Task BuildIndexAsync(CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        var sw = Stopwatch.StartNew();
        await QueryStoreBackgroundIndexes.EnsureAsync(conn, QueryStoreBackgroundIndexes.GridDailyRanking, NullLogger.Instance, ct);
        var buildMs = sw.ElapsedMilliseconds;
        await ExecAsync(conn, "VACUUM (ANALYZE) collect.query_store_grid_daily", ct);
        await ExecAsync(conn, "CHECKPOINT", ct);
        var size = await TextRowsAsync(conn, "SELECT count(*), pg_relation_size('collect.ix_query_store_grid_daily_ranking'), pg_relation_size('collect.query_store_grid_daily'), pg_relation_size('collect.ux_query_store_grid_daily'), pg_relation_size('collect.idx_query_store_grid_daily_query') FROM collect.query_store_grid_daily", ct);
        Say($"R INDEX build {buildMs} ms | rows | ranking idx bytes | heap bytes | ux bytes | query idx bytes: {size[0]}");
    }

    /// <summary>The keys statement as the Viewer binds it for a read ending at <paramref name="clock"/>: the product's split rollup text, its edge margin, its served run.</summary>
    private static async Task<(string Sql, QueryStoreClosedDayRollup.ServedDays Served, DateTime ReadStart)> KeysSpecAsync(NpgsqlConnection conn, DateTime clock, CancellationToken ct)
    {
        var readStart = clock.AddDays(-Days);
        var served = await QueryStoreClosedDayRollup.ResolveServedDaysAsync(conn, null, ServerId, readStart, clock, 30, ct) ?? throw new InvalidOperationException("no served run");
        var (edgeMargin, longestSpan) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(conn, ServerId, readStart, clock, 30, ct);
        var (keysSql, _) = ViewerDataService.QueryStoreTopRollupStatements(splitBuilt: true, longestSpan);
        if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
        {
            keysSql = QueryStoreIntervalWide.WithEdgeMargin(keysSql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
        }

        return (keysSql, served, readStart);
    }

    private static NpgsqlCommand KeysCommand(NpgsqlConnection conn, NpgsqlTransaction tx, string prefix, string sql, QueryStoreClosedDayRollup.ServedDays served, DateTime readStart)
    {
        var cmd = new NpgsqlCommand(prefix + sql, conn, tx) { CommandTimeout = 600 };
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(readStart, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
        cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
        cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 250 });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(served.Start, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(served.End, DateTimeKind.Unspecified) });
        return cmd;
    }

    /// <summary>Runs the keys statement under EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) in the Viewer's transaction shape (zero parallel costs).
    /// Returns the server's execution time, the client's wall time and the daily table's scan nodes with their heap fetches and buffers.</summary>
    private static async Task<(double Exec, double Wall, string Nodes, string Root)> KeysExplainAsync(NpgsqlConnection conn, (string Sql, QueryStoreClosedDayRollup.ServedDays Served, DateTime ReadStart) spec, CancellationToken ct)
    {
        await using var tx = await conn.BeginTransactionAsync(ct);
        await ExecInTxAsync(conn, tx, "SET LOCAL parallel_setup_cost TO 0; SET LOCAL parallel_tuple_cost TO 0", ct);
        var plan = new List<string>();
        var sw = Stopwatch.StartNew();
        await using (var cmd = KeysCommand(conn, tx, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) ", spec.Sql, spec.Served, spec.ReadStart))
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct)) { plan.Add(r.GetString(0)); }
        }

        var wall = sw.Elapsed.TotalMilliseconds;
        await tx.RollbackAsync(ct);
        var exec = 0.0;
        var root = string.Empty;
        var nodes = new List<string>();
        for (var i = 0; i < plan.Count; i++)
        {
            var line = plan[i].Trim();
            if (line.StartsWith("Execution Time:", StringComparison.Ordinal)) { exec = double.Parse(line.Split(' ')[2], System.Globalization.CultureInfo.InvariantCulture); }
            if (root.Length == 0 && line.StartsWith("Buffers:", StringComparison.Ordinal)) { root = line; }
            if (line.Contains("grid_daily", StringComparison.Ordinal) && line.Contains("Scan", StringComparison.Ordinal))
            {
                var type = System.Text.RegularExpressions.Regex.Match(line, @"(Parallel )?(Index Only Scan|Bitmap Heap Scan|Bitmap Index Scan|Index Scan|Seq Scan)").Value.Replace("Parallel ", "P ");
                var rowsM = System.Text.RegularExpressions.Regex.Match(line, @"actual rows=([0-9.]+) loops=([0-9]+)");
                var extra = new List<string>();
                for (var j = i + 1; j < Math.Min(plan.Count, i + 6); j++)
                {
                    var t = plan[j].Trim();
                    if (t.StartsWith("Heap Fetches:", StringComparison.Ordinal)) { extra.Add("hf=" + t.Substring(13).Trim()); }
                    else if (t.StartsWith("Heap Blocks:", StringComparison.Ordinal)) { extra.Add(t.Replace("Heap Blocks: ", "hb ")); }
                    else if (t.StartsWith("Buffers:", StringComparison.Ordinal)) { extra.Add(t.Replace("Buffers: shared ", "buf ")); break; }
                }

                nodes.Add($"{type} rows={rowsM.Groups[1].Value}x{rowsM.Groups[2].Value} {string.Join(" ", extra)}");
            }
        }

        return (exec, wall, string.Join(" ;; ", nodes), root);
    }

    private static async Task ExecInTxAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The first thing a restarted process does: the keys statement cold under EXPLAIN, three warm ones, then the keys' rows as a digest.</summary>
    private static async Task ReadKeysAsync(CancellationToken ct)
    {
        var label = Environment.GetEnvironmentVariable("LAB_LABEL") ?? "run";
        QueryStoreClosedDayRollup.SetReadClockForTests(Db, TickNow, Retention);
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        var spec = await KeysSpecAsync(conn, TickNow, ct);
        var cold = await KeysExplainAsync(conn, spec, ct);
        var warm = new List<(double Exec, double Wall, string Nodes, string Root)>();
        for (var i = 0; i < 3; i++) { warm.Add(await KeysExplainAsync(conn, spec, ct)); }
        var lines = new List<string>();
        await using (var tx = await conn.BeginTransactionAsync(ct))
        {
            await ExecInTxAsync(conn, tx, "SET LOCAL parallel_setup_cost TO 0; SET LOCAL parallel_tuple_cost TO 0", ct);
            await using var cmd = KeysCommand(conn, tx, string.Empty, spec.Sql, spec.Served, spec.ReadStart);
            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                lines.Add(string.Join("|", Enumerable.Range(0, r.FieldCount).Select(i => r.IsDBNull(i) ? "NULL" : Convert.ToString(r.GetValue(i), System.Globalization.CultureInfo.InvariantCulture))));
            }
        }

        lines.Sort(StringComparer.Ordinal);
        var digest = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', lines))))[..16];
        Say($"R {label} keys COLD {cold.Exec:F0}/{cold.Wall:F0} ms WARM {string.Join(",", warm.Select(w => w.Exec.ToString("F0")))} | {cold.Root.Replace("Buffers: ", string.Empty)} | digest {digest} n={lines.Count}");
        if (label.EndsWith("k1", StringComparison.Ordinal) || label.EndsWith("k3", StringComparison.Ordinal)) { Say($"R {label} nodes {cold.Nodes}"); }
    }

    /// <summary>The newest-day check: one more day of interval rows, one more tick, no vacuum after it, then the keys statement again.</summary>
    private static async Task NewDayAsync(CancellationToken ct)
    {
        var clock2 = End.AddDays(1);
        var groupsPerInterval = int.Parse(Environment.GetEnvironmentVariable("LAB_A") ?? "3000");
        var universe = int.Parse(Environment.GetEnvironmentVariable("LAB_U") ?? "60000");
        var hot = int.Parse(Environment.GetEnvironmentVariable("LAB_HOT") ?? "1200");
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        for (var hour = 0; hour < 24; hour++)
        {
            if (Today0.AddHours(hour) < End) { continue; }
            await SeedHourAsync(conn, Retention, hour, Today0, groupsPerInterval, 300, hot, 150, universe - hot, 20000 - 150, ct);
        }

        var postgres = NpgsqlDataSource.Create(StoreCs());
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var store = new QueryStoreClosedDayRollupLiveTests.Store { Scratch = null!, Connection = conn, Postgres = postgres, Runner = runner, Viewer = null! };
        var sw = Stopwatch.StartNew();
        var tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, Retention, ct, clock2, null, allowStepFailure: true);
        Say($"R NEWDAY tick built {tick.Built} removed {tick.DaysRemoved} failed {tick.Failed} {sw.ElapsedMilliseconds} ms");
        var vm = await TextRowsAsync(conn, "SELECT c.relallvisible, c.relpages, s.n_live_tup, s.n_dead_tup, s.n_ins_since_vacuum FROM pg_class AS c JOIN pg_stat_all_tables AS s ON s.relid = c.oid WHERE c.oid = 'collect.query_store_grid_daily'::regclass", ct);
        Say($"R NEWDAY relallvisible | relpages | live | dead | ins since vacuum: {vm[0]}");
        QueryStoreClosedDayRollup.SetReadClockForTests(Db, clock2, Retention);
        var spec = await KeysSpecAsync(conn, clock2, ct);
        for (var i = 0; i < 2; i++)
        {
            var x = await KeysExplainAsync(conn, spec, ct);
            Say($"R NEWDAY keys read {i + 1} exec {x.Exec:F1} ms wall {x.Wall:F1} ms served {spec.Served.Start:yyyy-MM-dd}..{spec.Served.End:yyyy-MM-dd} | {x.Nodes} | root {x.Root}");
        }
    }

    /// <summary>One server-day's insert into scratch copies of the daily table, without and with the covering index, alternating, 3 reps each.</summary>
    private static async Task CostAsync(CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(StoreCs());
        await conn.OpenAsync(ct);
        var ranking = (await TextRowsAsync(conn, "SELECT indexdef FROM pg_indexes WHERE schemaname = 'collect' AND indexname = 'ix_query_store_grid_daily_ranking'", ct))[0];
        var dayText = (await TextRowsAsync(conn, $"SELECT max(day_utc) FROM collect.query_store_grid_daily WHERE server_id = {ServerId}", ct))[0];
        var day = DateTime.Parse(dayText, System.Globalization.CultureInfo.InvariantCulture).Date;
        await ExecAsync(conn, "DROP TABLE IF EXISTS collect.lab_gd_a, collect.lab_gd_b", ct);
        foreach (var t in new[] { "a", "b" })
        {
            await ExecAsync(conn, $"CREATE TABLE collect.lab_gd_{t} (LIKE collect.query_store_grid_daily INCLUDING ALL)", ct);
            foreach (var ix in await TextRowsAsync(conn, $"SELECT indexname FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'lab_gd_{t}' AND indexdef LIKE '%INCLUDE%'", ct))
            {
                await ExecAsync(conn, $"DROP INDEX collect.\"{ix}\"", ct);
            }

            await ExecAsync(conn, $"INSERT INTO collect.lab_gd_{t} SELECT * FROM collect.query_store_grid_daily WHERE server_id = {ServerId} AND day_utc <> @d", ct, ("d", day));
            await ExecAsync(conn, $"VACUUM (ANALYZE) collect.lab_gd_{t}", ct);
        }

        await ExecAsync(conn, ranking.Replace("ix_query_store_grid_daily_ranking", "ix_lab_gd_b_ranking").Replace("collect.query_store_grid_daily", "collect.lab_gd_b"), ct);
        await ExecAsync(conn, $"CREATE TEMP TABLE lab_stage AS SELECT * FROM collect.query_store_grid_daily WHERE server_id = {ServerId} AND day_utc = '{day:yyyy-MM-dd}'::date", ct);
        var n =(await TextRowsAsync(conn, "SELECT count(*) FROM lab_stage", ct))[0];
        var a = new List<long>();
        var b = new List<long>();
        for (var rep = 0; rep < 5; rep++)
        {
            foreach (var t in new[] { "a", "b" })
            {
                await ExecAsync(conn, $"DELETE FROM collect.lab_gd_{t} WHERE day_utc = @d", ct, ("d", day));
                await ExecAsync(conn, $"VACUUM collect.lab_gd_{t}", ct);
                var sw = Stopwatch.StartNew();
                await ExecAsync(conn, $"INSERT INTO collect.lab_gd_{t} SELECT * FROM lab_stage", ct);
                (t == "a" ? a : b).Add(sw.ElapsedMilliseconds);
            }
        }

        Say($"R COST one server-day insert ({n} rows): without the index {string.Join(", ", a)} ms, with it {string.Join(", ", b)} ms");
        await ExecAsync(conn, "DROP TABLE collect.lab_gd_a, collect.lab_gd_b", ct);
    }


    /// <summary>One hour of the busiest server's interval rows (server index 0 alone: the interval table is not what #11061 reads).</summary>
    private static async Task SeedHourAsync(NpgsqlConnection conn, int d, int hour, DateTime day, int groupsPerInterval, int groupsOther, int hot, int hotOther, int tail, int tailOther, CancellationToken ct)
    {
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
CROSS JOIN generate_series(0, 0) AS sv
CROSS JOIN generate_series(1, {groupsPerInterval}) AS q
CROSS JOIN LATERAL (SELECT CASE WHEN sv = 0 THEN {groupsPerInterval} ELSE {groupsOther} END AS ga, CASE WHEN sv = 0 THEN {hot} ELSE {hotOther} END AS hot, CASE WHEN sv = 0 THEN {tail} ELSE {tailOther} END AS tail) AS p
CROSS JOIN LATERAL (SELECT @day + make_interval(hours => h) AS starts) AS i
CROSS JOIN LATERAL (SELECT CASE WHEN q <= p.hot THEN q ELSE p.hot + 1 + (((CAST(@dn AS bigint) * 24 + h) * p.ga + q) * 7919) % p.tail END AS g) AS g
CROSS JOIN LATERAL (SELECT CAST(1000 + (g.g * 131 + @dn * 17 + h * 7 + sv) % 90000 AS bigint) AS n) AS v
WHERE q <= p.ga
ORDER BY q / 40, sv", ct, ("s", ServerId), ("day", day), ("dn", d + Retention), ("h", hour));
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
        /* The field's raw table is a hypertable with a chunk floor: a 30 day window is served from the tables only when raw's oldest chunk sits
           above the interval table's floor (QueryStoreIntervalWide.UseTable), so the lab converts raw and gives it one row a day back. */
        Say("timescale " + await TimescaleSupport.TryEnableAsync(conn, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(conn, null, ct);
        await ExecAsync(conn, "INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc) VALUES (1, @t, @s, 'lab', 'db1', 1, 1, 'Regular', @t, NULL, '0xH1', 1, 1, 1, 1, 1, NULL, 1, @t)", ct, ("t", End.AddDays(-1)), ("s", ServerId));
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
            await SeedHourAsync(conn, d, hour, day, groupsPerInterval, groupsOther, hot, hotOther, tail, tailOther, ct);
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
        /* The lab owns the vacuum state of the daily table: the field's older days are all-visible, so the lab vacuums once after the build
           and nothing else touches the visibility map until the new-day check. */
        await ExecAsync(conn, "ALTER TABLE collect.query_store_grid_daily SET (autovacuum_enabled = false)", ct);
        for (var pass = 0; pass < 10; pass++)
        {
            var tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, Retention, ct, TickNow, null, allowStepFailure: true);
            Say($"tick built {tick.Built} failed {tick.Failed} deferred {tick.Deferred} {sw.ElapsedMilliseconds} ms");
            if (tick.Deferred == 0) { break; }
        }

        await FillOtherServersAsync(conn, ct);
        Say($"fillers done {sw.ElapsedMilliseconds} ms");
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

    /// <summary>The other 41 servers' built days, copied from the busiest server's rows in the tick's own order (newest day first, server
    /// ascending) so the heap holds a day-major layout. Each filler server-day keeps 60 percent of the rows, which is about the field's
    /// average per server-day. The tick does not build them: 41 more servers' interval rows would not fit the lab's time budget.</summary>
    private static async Task FillOtherServersAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        var cols = await TextRowsAsync(conn, "SELECT column_name FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_store_grid_daily' ORDER BY ordinal_position", ct);
        var list = string.Join(", ", cols.Select(c => "\"" + c + "\""));
        var select = string.Join(", ", cols.Select(c => c == "server_id" ? "(@s + g.g)" : "t.\"" + c + "\""));
        var days = await TextRowsAsync(conn, $"SELECT day_utc FROM collect.query_store_grid_daily WHERE server_id = {ServerId} GROUP BY day_utc ORDER BY day_utc DESC", ct);
        foreach (var dayText in days)
        {
            var day = DateTime.Parse(dayText, System.Globalization.CultureInfo.InvariantCulture).Date;
            await ExecAsync(conn, $@"
INSERT INTO collect.query_store_grid_daily ({list})
SELECT {select}
FROM collect.query_store_grid_daily AS t
CROSS JOIN generate_series(1, {Servers - 1}) AS g(g)
WHERE t.server_id = @s AND t.day_utc = @d AND ((t.query_id * 7 + g.g) % 100) < 60
ORDER BY g.g, t.query_id", ct, ("s", ServerId), ("d", day));
        }
    }

    private static string Digest(IEnumerable<ViewerQueryStoreRow> rows)
    {
        var text = string.Join("\n", rows.Select(QueryStoreClosedDayRollupLiveTests.GridLine));
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..16];
    }

    /// <summary>The full grid read as the Viewer runs it: first call cold, then three warm ones; the page digest is the same text in every read.</summary>
    private static async Task ReadAsync(CancellationToken ct)
    {
        var label = Environment.GetEnvironmentVariable("LAB_LABEL") ?? "run";
        QueryStoreClosedDayRollup.SetReadClockForTests(Db, TickNow, Retention);
        await using var viewer = new ViewerDataService(StoreCs());
        var sw = Stopwatch.StartNew();
        var grid = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, End.AddDays(-Days), End, 50, null, null, null, ct);
        var cold = sw.Elapsed.TotalMilliseconds;
        var digest = Digest(grid.Rows);
        var warm = new List<double>();
        for (var i = 0; i < 3; i++)
        {
            sw.Restart();
            var g2 = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, End.AddDays(-Days), End, 50, null, null, null, ct);
            warm.Add(sw.Elapsed.TotalMilliseconds);
            if (Digest(g2.Rows) != digest) { Say($"R {label} grid WARM DIGEST DIFFERS"); }
        }

        Say($"R {label} grid COLD {cold:F0} ms WARM {string.Join(",", warm.Select(w => w.ToString("F0")))} rows {grid.Rows.Count} digest {digest}" + (label.EndsWith("g1", StringComparison.Ordinal) ? $" table {grid.Plan?.UseTable} shape {grid.Plan?.Source?.Shape}" : string.Empty));
    }
}
