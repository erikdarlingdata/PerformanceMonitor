using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: scratch lab for #10111, mints its own database. Removed before the PR is final. */
public sealed class Lab10111Scratch
{
    private const int ServerId = -10111;
    private const string ServerName = "lab10111";
    private const string OutPath = "C:/runner/lab10111-out.txt";

    [Fact]
    public async Task Lab()
    {
        var sb = new StringBuilder();
        try { await LabCore(sb); }
        catch (Exception ex) when (ex is not Xunit.Sdk.XunitException)
        {
            sb.AppendLine("EXCEPTION " + ex.GetType().Name + " " + ex.Message.Replace((char)10, (char)32) + " " + (ex.StackTrace ?? "").Replace((char)10, (char)32));
        }

        await File.WriteAllTextAsync(OutPath, sb.ToString());
        Assert.Fail("Total: lab output at " + OutPath + " lines " + sb.ToString().Split((char)10).Length);
    }

    private async Task LabCore(StringBuilder sb)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "needs DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        var perHour = int.Parse(Environment.GetEnvironmentVariable("LAB_PER_HOUR") ?? "2590");
        var pool = int.Parse(Environment.GetEnvironmentVariable("LAB_POOL") ?? "360000");
        var servers = int.Parse(Environment.GetEnvironmentVariable("LAB_SERVERS") ?? "40");
        var collectors = int.Parse(Environment.GetEnvironmentVariable("LAB_COLLECTORS") ?? "40");
        void Say(string s) { sb.AppendLine(s); File.WriteAllText(OutPath, sb.ToString()); }

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await TimescaleSupport.EnsureMaterializationChunkIntervalAsync(connection, null, ct);
        await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
        Say("server " + await ScalarAsync(connection, "SHOW server_version", ct) + " ts " + await ScalarAsync(connection, "SELECT extversion FROM pg_extension WHERE extname='timescaledb'", ct)
            + " work_mem " + await ScalarAsync(connection, "SHOW work_mem", ct)
            + " workers/gather " + await ScalarAsync(connection, "SHOW max_parallel_workers_per_gather", ct)
            + " chunkwise " + await ScalarAsync(connection, "SHOW timescaledb.enable_chunkwise_aggregation", ct));

        var hour = new DateTime(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day, DateTime.UtcNow.Hour, 0, 0, DateTimeKind.Unspecified);
        var first = hour.AddDays(-31);
        var last = hour.AddMinutes(-20);

        var sw = Stopwatch.StartNew();
        for (var d = 0; d < 32; d++)
        {
            var dayStart = first.AddDays(d).AddMinutes(10);
            var dayEnd = first.AddDays(d + 1).AddMinutes(10).AddSeconds(-1);
            if (dayStart > last) { break; }
            if (dayEnd > last) { dayEnd = last; }
            await ExecAsync(connection, $@"
INSERT INTO collect.query_stats
 (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, query_text,
  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
SELECT {d}::bigint * 10000000 + 7000000000 + row_number() OVER (), h, {ServerId}, '{ServerName}', 'db' || (q % 3), '0x' || lpad(to_hex(q), 16, '0'), '0xSH' || q,
       'SELECT lab',
       1 + (q % 17), 1000 * (1 + ((hashtext(q || h::text) & 1048575) % 20000)), 2000 * (1 + ((hashtext(h::text || q) & 1048575) % 30000)),
       1000 * (1 + (q % 50)), (q % 5), (q % 7), 3600
FROM (SELECT h, 1 + ((hashtext(h::text || ':' || i)::bigint & 2147483647) % {pool}) AS q
      FROM generate_series('{dayStart:yyyy-MM-dd HH:mm:ss}'::timestamp, '{dayEnd:yyyy-MM-dd HH:mm:ss}'::timestamp, interval '1 hour') AS h,
           generate_series(1, {perHour}) AS i) AS s
GROUP BY h, q", ct);
        }

        Say($"seed raw query_stats: {sw.ElapsedMilliseconds} ms");
        sw.Restart();
        var views = new[] { TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView };
        foreach (var view in views)
        {
            await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{first.AddDays(-1):yyyy-MM-dd}'::timestamp, '{hour.AddHours(1):yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);
        }

        Say($"refresh: {sw.ElapsedMilliseconds} ms");
        await ExecAsync(connection, $"SELECT count(*) FROM drop_chunks('collect.query_stats', older_than => '{hour.AddDays(-7):yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);

        /* collection_log for the permission-denied read: servers x collectors x 7 days at a 15 minute cadence. */
        sw.Restart();
        for (var s = 0; s < servers; s++)
        {
            var sid = 20001 + s;
            await DarlingMcpTestData.RegisterServerAsync(connection, sid, "lab-srv-" + s, ct);
            await ExecAsync(connection, $@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
SELECT {s}::bigint * 100000000 + row_number() OVER (), {sid}, 'lab-srv-{s}', 'collector_' || c, t, 100,
       CASE WHEN {s} = 0 AND c < 3 THEN 'PERMISSIONS' WHEN (c + {s}) % 17 = 0 AND extract(minute from t) = 0 THEN 'SKIPPED' ELSE 'SUCCESS' END, NULL, 5, 80, 20
FROM generate_series('{hour.AddDays(-7).AddMinutes(3):yyyy-MM-dd HH:mm:ss}'::timestamp, '{last:yyyy-MM-dd HH:mm:ss}'::timestamp, interval '15 minutes') AS t,
     generate_series(1, {collectors}) AS c", ct);
        }

        await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.CollectionHealthHourlyView}'::regclass, '{first:yyyy-MM-dd}'::timestamp, '{hour.AddHours(1):yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);
        Say($"collection_log seed+refresh: {sw.ElapsedMilliseconds} ms rows " + await ScalarAsync(connection, "SELECT count(*) FROM collect.collection_log", ct));

        /* Compress every rollup chunk but the newest four days, as in the field. */
        sw.Restart();
        foreach (var view in views.Append(TimescaleSupport.CollectionHealthHourlyView))
        {
            try
            {
                var mat = await ScalarAsync(connection, $"SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_name = '{view}'", ct);
                var cutoff = view == TimescaleSupport.CollectionHealthHourlyView ? "now() - interval '2 days'" : "date_trunc('day', now()) - interval '3 days'";
                var n = await ScalarAsync(connection, $"SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('{mat}'::regclass, older_than => ({cutoff})::timestamp) c", ct);
                Say("compressed " + view + ": " + n + " chunks");
            }
            catch (Exception ex) { Say("compress " + view + " FAILED: " + ex.Message.Replace((char)10, (char)32)); if (connection.State != System.Data.ConnectionState.Open) { connection = new NpgsqlConnection(scratch.ConnectionString); await connection.OpenAsync(ct); } }
        }

        await ExecAsync(connection, "ANALYZE", ct);
        Say($"compress+analyze: {sw.ElapsedMilliseconds} ms");
        Say("io rollup chunks total/compressed: " + await ScalarAsync(connection, "SELECT count(*) || ' / ' || count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks WHERE hypertable_name IN (SELECT materialization_hypertable_name FROM timescaledb_information.continuous_aggregates WHERE view_name = 'query_stats_io_hourly')", ct));
        Say("io rollup rows " + await ScalarAsync(connection, "SELECT count(*) FROM collect.query_stats_io_hourly", ct)
            + " groups " + await ScalarAsync(connection, "SELECT count(*) FROM (SELECT DISTINCT database_name, query_hash FROM collect.query_stats_io_hourly) x", ct)
            + " mean rows/chunk-day " + await ScalarAsync(connection, "SELECT count(*)/31 FROM collect.query_stats_io_hourly", ct)
            + " groups/day(avg) " + await ScalarAsync(connection, "SELECT avg(g) FROM (SELECT date_trunc('day', bucket) d, count(DISTINCT (database_name, query_hash)) g FROM collect.query_stats_io_hourly GROUP BY 1) x", ct));

        var end = DateTime.UtcNow;
        var start = end.AddDays(-30);
        await using (var viewer = new ViewerDataService(scratch.ConnectionString))
        {
            await Phase(viewer, connection, start, end, Say, ct);
        }

        var winStart = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-7), DateTimeKind.Unspecified);
        var headEnd = CollectionHealthRollupSupport.CeilingHour(winStart);
        var composed = CollectionHealthRollupSupport.ComposeFleetSql(ViewerDataService.FleetCollectionHealthByServerSql);
        var scoped = "SELECT * FROM (" + composed + ") AS fleet WHERE fleet.server_id = $3";
        void PermParams(NpgsqlCommand cmd, bool one)
        {
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = winStart });
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = headEnd });
            if (one) { cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 20001 }); }
        }

        await RunVariant(connection, "perm statement FLEET", composed, c => PermParams(c, false), "SET LOCAL work_mem = '64MB'", null, Say, ct);
        await RunVariant(connection, "perm statement ONE SERVER", scoped, c => PermParams(c, true), "SET LOCAL work_mem = '64MB'", null, Say, ct);
        await Plan(connection, "perm statement ONE SERVER", scoped, c => PermParams(c, true), "SET LOCAL work_mem = '64MB'", Say, ct);

        for (var i = 0; i < 6; i++)
        {
            await using var v = new ViewerDataService(scratch.ConnectionString);
            var t = Stopwatch.StartNew();
            var n = await v.GetPermissionDeniedCollectorCountAsync(20001, ct);
            Say($"permission count (one server read) run {i}: {t.ElapsedMilliseconds} ms -> {n}");
        }

        for (var i = 0; i < 6; i++)
        {
            await using var v = new ViewerDataService(scratch.ConnectionString);
            var t = Stopwatch.StartNew();
            var byServer = await v.GetFleetCollectionHealthByServerAsync(ct);
            Say($"fleet read (old badge path) run {i}: {t.ElapsedMilliseconds} ms -> servers {byServer.Count}");
        }
    }

    private static async Task Phase(ViewerDataService viewer, NpgsqlConnection connection, DateTime start, DateTime end, Action<string> say, CancellationToken ct)
    {
        async Task Time<T>(string label, Func<Task<T>> read)
        {
            var times = new List<long>();
            for (var i = 0; i < 6; i++)
            {
                var s = Stopwatch.StartNew();
                await read();
                times.Add(s.ElapsedMilliseconds);
            }

            var warm = times.Skip(1).OrderBy(x => x).ToList();
            say($"{label}: first {times[0]} ms, warm runs {string.Join(",", times.Skip(1))} median {warm[2]} ms");
        }

        var now = DateTime.UtcNow;
        var (_, coverage, tier) = await viewer.ResolveQueryStatsTierAsync(now, start, ct);
        say("tier " + tier);
        await Time("Top Queries grid (viewer)", () => viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end));
        await Time("Top Queries slicer (viewer)", () => viewer.GetQueryStatsSlicerDataAsync(ServerId, start, end));

        var fromClause = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsIoHourlyView, "f", start, RollupCoverage.StitchTier.Hourly);
        var ceiling = coverage.HourlyEndCeiling(TimescaleSupport.QueryStatsIoHourlyView, start);
        var whole = ViewerDataService.SlicerWholeHours(start, end, ceiling)!.Value;

        /* ---- slicer: new (branch) against the old COUNT(DISTINCT) statement ---- */
        var current = ViewerDataService.BuildQueryStatsSlicerHourlySql(fromClause);
        var partsMethod = typeof(ViewerDataService).GetMethod("QueryStatsSlicerHourlyParts", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!;
        var partsCte = "WITH parts AS (" + (string)partsMethod.Invoke(null, new object[] { fromClause, false })! + ")";
        var old = partsCte + @"
        SELECT
            date_bin(CAST($5 AS integer) * INTERVAL '1 minute', t, TIMESTAMP '2000-01-01 00:00:00') AS bucket,
            COUNT(DISTINCT query_hash) AS query_count,
            COALESCE(SUM(cpu), 0) / 1000.0 AS total_cpu_ms,
            COALESCE(SUM(elapsed), 0) / 1000.0 AS total_elapsed_ms,
            COALESCE(SUM(reads), 0) AS total_reads,
            COALESCE(SUM(writes), 0) AS total_writes,
            COALESCE(SUM(physical), 0) AS total_physical_reads
        FROM parts
        GROUP BY 1
        ORDER BY bucket";

        void SlicerParams(NpgsqlCommand cmd)
        {
            ViewerDataService.AddServerWindowParameters(cmd, ServerId, start, end);
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 60 });
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
        }

        string? slicerBase = null;
        foreach (var (label, sql) in new[] { ("slicer OLD", old), ("slicer NEW", current) })
        {
            try
            {
                slicerBase = await RunVariant(connection, label, sql, SlicerParams, null, slicerBase, say, ct);
                await Plan(connection, label, sql, SlicerParams, null, say, ct);
            }
            catch (Exception ex) { say("FAILED " + label + ": " + ex.Message.Replace((char)10, (char)32) + " SQL " + sql[..Math.Min(600, sql.Length)].Replace((char)10, (char)32)); }
        }

        /* ---- grid: current statement, with and without chunk-wise aggregation ---- */
        var gridSql = ViewerDataService.BuildTopQueriesHourlySql(fromClause, withIo: true, ceiling: ceiling);

        void GridParams(NpgsqlCommand cmd)
        {
            ViewerDataService.AddServerWindowParameters(cmd, ServerId, start, end);
            cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            cmd.Parameters.Add(DatabaseFilter.All.ExcludeParameter());
            ViewerDataService.AddHourlyCeilingParameter(cmd, ceiling);
        }

        var gridOldSql = gridSql.Replace(", database_name, query_hash
        LIMIT", "
        LIMIT", StringComparison.Ordinal);
        var off = "SET LOCAL timescaledb.enable_chunkwise_aggregation = off";
        string? gridBase = null;
        var gridVariants = new (string Label, string Sql, string? Set)[]
        {
            ("grid G0 old statement, chunkwise on", gridOldSql, null),
            ("grid G1 old statement, chunkwise off", gridOldSql, off),
            ("grid G1t new statement (tiebreak), chunkwise off", gridSql, off),
            ("grid G2 chunkwise off + 256MB work_mem", gridOldSql, off + "; SET LOCAL work_mem = '256MB'"),
            ("grid G3 chunkwise off, no parallel", gridOldSql, off + "; SET LOCAL max_parallel_workers_per_gather = 0"),
            ("grid G4 chunkwise off, no vectorized agg", gridOldSql, off + "; SET LOCAL timescaledb.enable_vectorized_aggregation = off"),
        };
        foreach (var (label, sql, set) in gridVariants)
        {
            try
            {
                gridBase = await RunVariant(connection, label, sql, GridParams, set, gridBase, say, ct);
                if (label.StartsWith("grid G0", StringComparison.Ordinal) || label.StartsWith("grid G1 ", StringComparison.Ordinal) || label.StartsWith("grid G1t", StringComparison.Ordinal))
                {
                    await Plan(connection, label, sql, GridParams, set, say, ct);
                }
            }
            catch (Exception ex) { say("FAILED " + label + ": " + ex.Message.Replace((char)10, (char)32)); }
        }
    }

    private static async Task<string> RunVariant(NpgsqlConnection connection, string label, string sql, Action<NpgsqlCommand> addParams, string? setLocal, string? baseline, Action<string> say, CancellationToken ct)
    {
        var times = new List<long>();
        var rowsText = "";
        for (var i = 0; i < 6; i++)
        {
            await using var tx = await connection.BeginTransactionAsync(ct);
            if (setLocal is not null)
            {
                await using var set = new NpgsqlCommand(setLocal, connection, tx);
                await set.ExecuteNonQueryAsync(ct);
            }

            await using var cmd = new NpgsqlCommand(sql, connection, tx) { CommandTimeout = 300 };
            addParams(cmd);
            var sw = Stopwatch.StartNew();
            var sbr = new StringBuilder();
            await using (var r = await cmd.ExecuteReaderAsync(ct))
            {
                while (await r.ReadAsync(ct))
                {
                    for (var c = 0; c < r.FieldCount; c++)
                    {
                        sbr.Append(Convert.ToString(r.GetValue(c), System.Globalization.CultureInfo.InvariantCulture)).Append('|');
                    }

                    sbr.Append('\n');
                }
            }

            times.Add(sw.ElapsedMilliseconds);
            rowsText = sbr.ToString();
            await tx.CommitAsync(ct);
        }

        baseline ??= rowsText;
        say($"{label}: first {times[0]} ms, warm {string.Join(",", times.Skip(1))} median {times.Skip(1).OrderBy(x => x).ElementAt(2)} ms, identical to first variant: {rowsText == baseline}, rows {rowsText.Split('\n').Length - 1}");
        return baseline;
    }

    private static async Task Plan(NpgsqlConnection connection, string label, string sql, Action<NpgsqlCommand> addParams, string? setLocal, Action<string> say, CancellationToken ct)
    {
        await using var tx = await connection.BeginTransactionAsync(ct);
        if (setLocal is not null)
        {
            await using var set = new NpgsqlCommand(setLocal, connection, tx);
            await set.ExecuteNonQueryAsync(ct);
        }

        await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, connection, tx) { CommandTimeout = 300 };
        addParams(cmd);
        say("--- PLAN " + label);
        var seenChunk = 0;
        var lines = new List<string>();
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                lines.Add(r.GetString(0));
            }
        }

        var n = 0;
        foreach (var line in lines)
        {
            var t = line.TrimStart();
            if (t.StartsWith("Filter:", StringComparison.Ordinal) || t.StartsWith("Index Cond", StringComparison.Ordinal) || t.StartsWith("Rows Removed", StringComparison.Ordinal)
                || t.StartsWith("Worker ", StringComparison.Ordinal) || t.StartsWith("Output:", StringComparison.Ordinal) || t.StartsWith("Heap Fetches", StringComparison.Ordinal)
                || t.StartsWith("Group Key", StringComparison.Ordinal))
            {
                continue;
            }

            if (line.Contains("_hyper_", StringComparison.Ordinal) && seenChunk++ > 2) { continue; }
            if (n++ < 55) { say(line.Length > 200 ? line[..200] : line); }
        }

        await tx.RollbackAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 1800 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ScalarAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 600 };
        return Convert.ToString(await cmd.ExecuteScalarAsync(ct)) ?? "";
    }
}
