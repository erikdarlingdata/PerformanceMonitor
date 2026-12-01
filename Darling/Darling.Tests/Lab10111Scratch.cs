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

    private static string _baselineQ = "", _baselineRaw = "", _baselineProc = "";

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
        var queries = int.Parse(Environment.GetEnvironmentVariable("LAB_QUERIES") ?? "1500");
        var procs = int.Parse(Environment.GetEnvironmentVariable("LAB_PROCS") ?? "300");
        void Say(string s) { sb.AppendLine(s); }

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
        Say("server " + await ScalarAsync(connection, "SHOW server_version", ct) + " work_mem " + await ScalarAsync(connection, "SHOW work_mem", ct)
            + " workers/gather " + await ScalarAsync(connection, "SHOW max_parallel_workers_per_gather", ct)
            + " ts " + await ScalarAsync(connection, "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'", ct));

        var hour = new DateTime(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day, DateTime.UtcNow.Hour, 0, 0, DateTimeKind.Unspecified);
        var first = hour.AddDays(-31);
        var last = hour.AddMinutes(-20);

        await ExecAsync(connection, $@"
INSERT INTO collect.query_stats
 (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, query_text,
  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
SELECT 7000000000 + row_number() OVER (), h, {ServerId}, '{ServerName}', 'db' || (q % 3), '0x' || lpad(to_hex(q), 16, '0'), '0xSH' || q,
       'SELECT lab FROM t' || q,
       1 + (q % 17), (100000000 / q) * (1 + (hashtext(q || h::text) & 7)), (200000000 / q) * (1 + (hashtext(q || h::text) & 7)),
       1000 * (1 + (q % 50)), (q % 5), (q % 7), 3600
FROM generate_series('{first:yyyy-MM-dd HH:mm:ss}'::timestamp + interval '10 minutes', '{last:yyyy-MM-dd HH:mm:ss}'::timestamp, interval '1 hour') AS h,
     generate_series(1, {queries}) AS q
WHERE (hashtext(q || h::text) & 255) < 192", ct);
        await ExecAsync(connection, $@"
INSERT INTO collect.procedure_stats
 (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, sample_interval_seconds)
SELECT 8000000000 + row_number() OVER (), h, {ServerId}, '{ServerName}', 'db' || (q % 3), 'dbo', 'proc' || q, '0xPH' || q,
       1 + (q % 17), (100000000 / q) * (1 + (hashtext(q || h::text) & 7)), (200000000 / q) * (1 + (hashtext(q || h::text) & 7)),
       1000 * (1 + (q % 50)), 3600
FROM generate_series('{first:yyyy-MM-dd HH:mm:ss}'::timestamp + interval '10 minutes', '{last:yyyy-MM-dd HH:mm:ss}'::timestamp, interval '1 hour') AS h,
     generate_series(1, {procs}) AS q
WHERE (hashtext(q || h::text) & 255) < 230", ct);

        var views = new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView };
        foreach (var view in views)
        {
            await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{first.AddDays(-1):yyyy-MM-dd}'::timestamp, '{hour.AddHours(1):yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);
        }

        /* Raw retention: keep only the last 7 days of raw, as the service does. */
        await ExecAsync(connection, $"SELECT count(*) FROM drop_chunks('collect.query_stats', older_than => '{hour.AddDays(-7):yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);
        await ExecAsync(connection, $"SELECT count(*) FROM drop_chunks('collect.procedure_stats', older_than => '{hour.AddDays(-7):yyyy-MM-dd HH:mm:ss}'::timestamp)", ct);
        await ExecAsync(connection, "ANALYZE", ct);
        Say("rows: raw q " + await ScalarAsync(connection, "SELECT count(*) FROM collect.query_stats", ct)
            + " io rollup q " + await ScalarAsync(connection, "SELECT count(*) FROM collect.query_stats_io_hourly", ct)
            + " raw p " + await ScalarAsync(connection, "SELECT count(*) FROM collect.procedure_stats", ct)
            + " io rollup p " + await ScalarAsync(connection, "SELECT count(*) FROM collect.procedure_stats_io_hourly", ct));

        var end = DateTime.UtcNow;
        var start = end.AddDays(-30);
        await using (var viewer = new ViewerDataService(scratch.ConnectionString))
        {
            await Phase("UNCOMPRESSED", viewer, connection, start, end, Say, ct);
        }

        try { await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct); Say("EnsureAggregateCompression ok, state " + connection.State); } catch (Exception ex) { Say("EnsureAggregateCompression FAILED: " + ex.Message.Replace((char)10, (char)32)); }
        foreach (var view in views)
        {
            try
            {
                var mat = await ScalarAsync(connection, $"SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_name = '{view}'", ct);
                var n = await ScalarAsync(connection, $"SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('{mat}'::regclass, older_than => (now() - interval '2 days')::timestamp) c", ct);
                Say("compressed " + view + ": " + n + " chunks");
            }
            catch (Exception ex) { Say("compress " + view + " FAILED: " + ex.Message.Replace((char)10, (char)32)); if (connection.State != System.Data.ConnectionState.Open) { connection = new NpgsqlConnection(scratch.ConnectionString); await connection.OpenAsync(ct); } }
        }

        await ExecAsync(connection, "ANALYZE", ct);
        Say("io rollup chunks total/compressed: " + await ScalarAsync(connection, "SELECT count(*) || ' / ' || count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks WHERE hypertable_name IN (SELECT materialization_hypertable_name FROM timescaledb_information.continuous_aggregates WHERE view_name = 'query_stats_io_hourly')", ct));
        await using (var viewer2 = new ViewerDataService(scratch.ConnectionString))
        {
            await Phase("COMPRESSED", viewer2, connection, start, end, Say, ct);
        }
    }

    private static async Task Phase(string name, ViewerDataService viewer, NpgsqlConnection connection, DateTime start, DateTime end, Action<string> say, CancellationToken ct)
    {
        say("=========== " + name);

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
            say($"{label}: cold {times[0]} warm {string.Join(",", times.Skip(1))} median {warm[2]} ms");
        }

        await Time("Top Queries grid", () => viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end));
        await Time("Top Procedures grid", () => viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end));
        var (_, coverage) = await viewer.GetRollupAvailabilityAsync(ct);
        var fromClause = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsIoHourlyView, "f", start, RollupCoverage.StitchTier.Hourly);
        var ceiling = coverage.HourlyEndCeiling(TimescaleSupport.QueryStatsIoHourlyView, start);
        var whole = ViewerDataService.SlicerWholeHours(start, end, ceiling)!.Value;
        var procFrom = coverage.StitchedRelationSql(TimescaleSupport.ProcedureStatsIoHourlyView, "f", start, RollupCoverage.StitchTier.Hourly);
        var procCeiling = coverage.HourlyEndCeiling(TimescaleSupport.ProcedureStatsIoHourlyView, start);
        var procWhole = ViewerDataService.SlicerWholeHours(start, end, procCeiling)!.Value;
        var rawStart = end.AddDays(-6);

        void AddHourlyParams(NpgsqlCommand cmd, (DateTime Start, DateTime End) w)
        {
            ViewerDataService.AddServerWindowParameters(cmd, ServerId, start, end);
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 60 });
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(w.Start, DateTimeKind.Unspecified) });
            cmd.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(w.End, DateTimeKind.Unspecified) });
        }

        void AddRawParams(NpgsqlCommand cmd)
        {
            ViewerDataService.AddServerWindowParameters(cmd, ServerId, rawStart, end);
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 60 });
        }

        var cases = new (string Label, string Sql, bool Raw, bool Proc)[]
        {
            ("Q hourly OLD", ViewerDataService.BuildQueryStatsSlicerHourlySql(fromClause), false, false),
            ("Q hourly B narrow-group", VariantB(fromClause, false), false, false),
            ("Q hourly C narrow-distinct-C", VariantA(fromClause, true), false, false),
            ("Q hourly D narrow-group-C", VariantB(fromClause, true), false, false),
            ("Q raw(6d) OLD", ViewerDataService.QueryStatsSlicerSql, true, false),
            ("Q raw(6d) A", RawA, true, false),
        };

        foreach (var (label, sql, raw, proc) in cases)
        {
            var times = new List<long>();
            var rowsText = "";
            for (var i = 0; i < 6; i++)
            {
                await using var cmd = new NpgsqlCommand(sql, connection);
                if (raw) { AddRawParams(cmd); } else { AddHourlyParams(cmd, proc ? procWhole : whole); }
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
            }

            string same;
            if (label.EndsWith("OLD", StringComparison.Ordinal))
            {
                same = "baseline";
                if (raw) { _baselineRaw = rowsText; } else if (proc) { _baselineProc = rowsText; } else { _baselineQ = rowsText; }
            }
            else
            {
                same = (rowsText == (raw ? _baselineRaw : proc ? _baselineProc : _baselineQ)).ToString();
            }

            say($"{label}: warm {string.Join(",", times.Skip(1))} median {times.Skip(1).OrderBy(x => x).ElementAt(2)} ms, same rows as OLD: {same}, rows {rowsText.Split('\n').Length - 1}");
        }

        if (!name.StartsWith("COMPRESSED", StringComparison.Ordinal)) { return; }
        await using (var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + ViewerDataService.BuildQueryStatsSlicerHourlySql(fromClause), connection))
        {
            AddHourlyParams(cmd, whole);
            say("--- Q hourly OLD plan ---");
            await PlanTop(cmd, say, ct);
        }

        await using (var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + VariantB(fromClause, true), connection))
        {
            AddHourlyParams(cmd, whole);
            say("--- Q hourly D plan ---");
            await PlanTop(cmd, say, ct);
        }

        var gridSql = ViewerDataService.BuildTopQueriesHourlySql(fromClause, withIo: true, ceiling: ceiling);
        await using (var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + gridSql, connection))
        {
            ViewerDataService.AddServerWindowParameters(cmd, ServerId, start, end);
            cmd.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
            cmd.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            cmd.Parameters.Add(DatabaseFilter.All.ExcludeParameter());
            ViewerDataService.AddHourlyCeilingParameter(cmd, ceiling);
            say("--- Q GRID plan ---");
            await PlanTop(cmd, say, ct);
        }
    }

    private const string RawA = @"
        WITH sums AS
        (
            SELECT date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, TIMESTAMP '2000-01-01 00:00:00') AS bucket,
                COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS total_cpu_ms,
                COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS total_elapsed_ms,
                COALESCE(SUM(delta_logical_reads), 0) AS total_reads,
                COALESCE(SUM(delta_logical_writes), 0) AS total_writes,
                COALESCE(SUM(delta_physical_reads), 0) AS total_physical_reads
            FROM query_stats
            WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND sample_interval_seconds IS DISTINCT FROM 0
            AND ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY 1
        ), counts AS
        (
            SELECT date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, TIMESTAMP '2000-01-01 00:00:00') AS bucket,
                COUNT(DISTINCT query_hash) AS query_count
            FROM query_stats
            WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND sample_interval_seconds IS DISTINCT FROM 0
            AND ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY 1
        )
        SELECT s.bucket, COALESCE(c.query_count, 0) AS query_count, s.total_cpu_ms, s.total_elapsed_ms, s.total_reads, s.total_writes, s.total_physical_reads
        FROM sums s LEFT JOIN counts c ON c.bucket = s.bucket
        ORDER BY s.bucket";

    private static string PartsFor(string name, string fromClause, bool narrow)
    {
        var raw1 = narrow ? "collection_time AS t, query_hash" : "collection_time AS t, query_hash, delta_worker_time AS cpu, delta_elapsed_time AS elapsed, delta_logical_reads AS reads, delta_logical_writes AS writes, delta_physical_reads AS physical";
        var raw2 = narrow ? "collection_time, query_hash" : "collection_time, query_hash, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads";
        var roll = narrow ? "bucket, query_hash" : "bucket, query_hash, worker_time_sum, elapsed_time_sum, logical_reads_sum, logical_writes_sum, physical_reads_sum";
        return $@"{name} AS
        (
            SELECT {raw1} FROM query_stats
            WHERE server_id = $1 AND collection_time > $2 AND collection_time < $6 AND sample_interval_seconds IS DISTINCT FROM 0 AND ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT {roll} FROM {fromClause}
            WHERE server_id = $1 AND bucket >= $6 AND bucket < $7 AND ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT {raw2} FROM query_stats
            WHERE server_id = $1 AND collection_time >= $7 AND collection_time <= $3 AND sample_interval_seconds IS DISTINCT FROM 0 AND ($4::text[] IS NULL OR database_name = ANY($4))
        )";
    }

    private static string Collate(bool c) => c ? " COLLATE \"C\"" : "";

    private const string Bucket = "date_bin(CAST($5 AS integer) * INTERVAL '1 minute', t, TIMESTAMP '2000-01-01 00:00:00')";

    private static string VariantA(string fromClause, bool collateC) => "WITH " + PartsFor("parts", fromClause, false) + ", " + PartsFor("hashes", fromClause, true) + $@",
        sums AS (SELECT {Bucket} AS bucket, COALESCE(SUM(cpu), 0) / 1000.0 AS total_cpu_ms, COALESCE(SUM(elapsed), 0) / 1000.0 AS total_elapsed_ms,
                 COALESCE(SUM(reads), 0) AS total_reads, COALESCE(SUM(writes), 0) AS total_writes, COALESCE(SUM(physical), 0) AS total_physical_reads FROM parts GROUP BY 1),
        counts AS (SELECT {Bucket} AS bucket, COUNT(DISTINCT query_hash{Collate(collateC)}) AS query_count FROM hashes GROUP BY 1)
        SELECT s.bucket, COALESCE(c.query_count, 0) AS query_count, s.total_cpu_ms, s.total_elapsed_ms, s.total_reads, s.total_writes, s.total_physical_reads
        FROM sums s LEFT JOIN counts c ON c.bucket = s.bucket ORDER BY s.bucket";

    private static string VariantB(string fromClause, bool c) => "WITH " + PartsFor("parts", fromClause, false) + ", " + PartsFor("hashes", fromClause, true) + $@",
        sums AS (SELECT {Bucket} AS bucket, COALESCE(SUM(cpu), 0) / 1000.0 AS total_cpu_ms, COALESCE(SUM(elapsed), 0) / 1000.0 AS total_elapsed_ms,
                 COALESCE(SUM(reads), 0) AS total_reads, COALESCE(SUM(writes), 0) AS total_writes, COALESCE(SUM(physical), 0) AS total_physical_reads FROM parts GROUP BY 1),
        counts AS (SELECT bucket, COUNT(query_hash) AS query_count FROM (SELECT {Bucket} AS bucket, query_hash FROM hashes GROUP BY 1, query_hash{Collate(c)}) g GROUP BY bucket)
        SELECT s.bucket, COALESCE(c.query_count, 0) AS query_count, s.total_cpu_ms, s.total_elapsed_ms, s.total_reads, s.total_writes, s.total_physical_reads
        FROM sums s LEFT JOIN counts c ON c.bucket = s.bucket ORDER BY s.bucket";

    private static async Task PlanTop(NpgsqlCommand cmd, Action<string> say, CancellationToken ct)
    {
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var n = 0;
        var chunkLines = 0;
        var buffers = 0;
        while (await r.ReadAsync(ct))
        {
            var t = r.GetString(0).Trim();
            if (t.Contains("_hyper_", StringComparison.Ordinal)) { chunkLines++; continue; }
            var node = t.StartsWith("->", StringComparison.Ordinal)
                && (t.Contains("Sort", StringComparison.Ordinal) || t.Contains("Aggregate", StringComparison.Ordinal) || t.Contains("Decompress", StringComparison.Ordinal)
                    || t.Contains("Custom Scan", StringComparison.Ordinal) || t.Contains("Append", StringComparison.Ordinal));
            var other = t.StartsWith("Sort Method", StringComparison.Ordinal) || t.StartsWith("Execution Time", StringComparison.Ordinal) || t.StartsWith("Planning Time", StringComparison.Ordinal)
                || (t.StartsWith("Buffers: shared", StringComparison.Ordinal) && buffers++ == 0);
            if ((node || other) && n++ < 14) { say("  " + (t.Length > 140 ? t[..140] : t)); }
        }

        say($"  (chunk-level lines skipped: {chunkLines})");
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ScalarAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        return Convert.ToString(await cmd.ExecuteScalarAsync(ct)) ?? "";
    }
}
