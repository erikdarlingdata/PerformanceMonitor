using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

[Collection("timing")]
public sealed class QueryStatsComparisonTimingLab
{
    private const int ServerId = -119522;
    private const string ServerName = "query-comparison-timing";
    private static readonly DateTime Hour = new(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day, DateTime.UtcNow.Hour, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public Task Lab() => WithStoreAsync(async (scratch, connection, ct) =>
    {
        var outPath = Environment.GetEnvironmentVariable("PM_TIMING_OUT") ?? Path.Combine(Path.GetTempPath(), "cmp-timing.txt");
        var lines = new List<string>();
        await using (var seed = new NpgsqlCommand($"""
            INSERT INTO collect.query_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text, delta_execution_count, delta_worker_time,
                 delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
            SELECT {ServerId}::bigint * 10000000 + row_number() OVER (ORDER BY t, k), t, {ServerId}, '{ServerName}', 'Db' || (k % 4), '0xH' || lpad(k::text, 4, '0'),
                   'SELECT ' || k, 1 + (k * 7 + extract(minute FROM t)::int) % 50, 100 * (k + 1) + extract(minute FROM t)::int, 90 * (k + 1) + extract(hour FROM t)::int,
                   1000 + k, 1, k % 5, 300
            FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(0, 199) AS k
            WHERE (k + extract(hour FROM t)::int + extract(minute FROM t)::int / 5) % 3 <> 0
            """, connection) { CommandTimeout = 600 })
        {
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddDays(-16));
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
            lines.Add($"seeded rows {await seed.ExecuteNonQueryAsync(ct)}");
        }

        foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection) { CommandTimeout = 600 };
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddDays(-17));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }

        await using (var analyze = new NpgsqlCommand("ANALYZE collect.query_stats", connection) { CommandTimeout = 600 })
        {
            await analyze.ExecuteNonQueryAsync(ct);
        }

        var current = (Start: Hour.AddDays(-7).AddMinutes(17), End: Hour.AddMinutes(-27));
        var baseline = (Start: Hour.AddDays(-14).AddMinutes(17), End: Hour.AddDays(-7).AddMinutes(-27));
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var cur = await viewer.PlanQueryStatsComparisonWindowAsync(current.Start, current.End, ct);
        var bas = await viewer.PlanQueryStatsComparisonWindowAsync(baseline.Start, baseline.End, ct);
        lines.Add($"routes current {cur.Describe()} baseline {bas.Describe()}");
        var mineSql = ViewerDataService.BuildQueryStatsComparisonSql(cur, bas);
        lines.Add("SQL " + mineSql.Replace("\r", "").Replace("\n", "~~"));

        NpgsqlCommand Bind(string sql, bool mine)
        {
            var c = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
            ViewerDataService.AddComparisonParameters(c, ServerId, current.Start, current.End, baseline.Start, baseline.End);
            c.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            if (mine)
            {
                foreach (var w in new[] { cur, bas })
                {
                    if (w.Whole is { } whole)
                    {
                        c.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = whole.Start });
                        c.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = whole.End });
                    }
                }
            }

            return c;
        }

        async Task<long> RunAsync(string sql, bool mine)
        {
            var sw = Stopwatch.StartNew();
            await using var c = Bind(sql, mine);
            await using var r = await c.ExecuteReaderAsync(ct);
            var n = 0;
            while (await r.ReadAsync(ct)) { n++; }
            sw.Stop();
            return sw.ElapsedMilliseconds * 1000 + n;
        }

        var dev = new List<long>();
        var routed = new List<long>();
        long devRows = 0, mineRows = 0;
        for (var run = 0; run < 7; run++)
        {
            var d = await RunAsync(ViewerDataService.QueryStatsComparisonSql, false);
            var m = await RunAsync(mineSql, true);
            dev.Add(d / 1000); routed.Add(m / 1000);
            devRows = d % 1000; mineRows = m % 1000;
        }

        dev.Sort(); routed.Sort();
        lines.Add($"dev ms runs {string.Join(',', dev)} median {dev[3]} rows {devRows}");
        lines.Add($"mine ms runs {string.Join(',', routed)} median {routed[3]} rows {mineRows}");

        foreach (var (name, sql, mine) in new[] { ("dev", ViewerDataService.QueryStatsComparisonSql, false), ("mine", mineSql, true) })
        {
            await using var c = Bind("EXPLAIN (ANALYZE, BUFFERS) " + sql, mine);
            await using var r = await c.ExecuteReaderAsync(ct);
            var plan = new List<string>();
            while (await r.ReadAsync(ct)) { plan.Add(r.GetString(0)); }
            var keep = plan.Where(l => l.Contains("Scan") || l.Contains("Execution Time") || l.Contains("Planning Time")).Select(l => l.Trim()).Take(24);
            lines.AddRange(keep.Select(l => $"{name} plan: " + (l.Length > 170 ? l[..170] : l)));
        }

        File.WriteAllLines(outPath, lines);
    });

    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the timing lab.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The timing lab needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt)));
            });
        }
    }
}
