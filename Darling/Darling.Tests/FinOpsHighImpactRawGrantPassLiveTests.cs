/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes a continuous aggregate. */
/// <summary>
/// #11262: the raw route of the high-impact read takes the hourly route's grouped grant pass. <see cref="PriorRawSql"/> is the raw statement
/// as it read before, with a grant probe per hash, kept here as the oracle. For a window of 24 hours or less the new raw route returns its
/// rows. For a longer window it returns the hourly route's rows over a complete rollup, which is what a store with the rollup already gets.
/// </summary>
public sealed class FinOpsHighImpactRawGrantPassLiveTests
{
    private const int ServerId = -1126201;
    private const string ServerName = "a11262-raw-grant-pass";
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;

    private static readonly DateTime Now = At(12, 10, 20);
    private static readonly DateTime RollupFrom = At(5, 0, 0);
    private static readonly DateTime RollupCeiling = At(12, 9, 0);

    private static DateTime At(int day, int hour, int minute) => new(2026, 1, day, hour, minute, 0, DateTimeKind.Unspecified);

    /// <summary>The raw statement before #11262: one ordered probe of the hash's own rows per hash of the window. $1 server_id, $2 cutoff, $3 the keep count.</summary>
    private const string PriorRawSql = $@"
WITH per_database AS
(
    SELECT query_hash, database_name,
           SUM(delta_execution_count) AS executions,
           SUM(delta_worker_time) AS worker_time,
           SUM(delta_elapsed_time) AS elapsed_time,
           SUM(delta_logical_reads) AS logical_reads,
           SUM(delta_logical_writes) AS logical_writes
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   query_hash IS NOT NULL AND query_hash != ''
    AND   delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY query_hash, database_name
),
per_hash AS
(
    SELECT
        query_hash,
        (ARRAY_AGG(database_name ORDER BY worker_time DESC NULLS LAST, LOWER(database_name), database_name)
            FILTER (WHERE database_name IS NOT NULL))[1] AS database_name,
        SUM(executions) AS total_executions,
        SUM(worker_time) AS total_worker_time,
        SUM(elapsed_time) AS total_elapsed_time,
        SUM(logical_reads) AS total_reads,
        SUM(logical_writes) AS total_writes,
        COUNT(DISTINCT database_name) AS database_count
    FROM per_database
    GROUP BY query_hash
    HAVING SUM(executions) > 0
),
ranked AS
(
    SELECT h.*, g.max_grant_kb AS peak_grant_kb,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_worker_time, 0) DESC, h.total_worker_time DESC, h.query_hash) AS cpu_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_elapsed_time, 0) DESC, h.total_worker_time DESC, h.query_hash) AS duration_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_reads, 0) DESC, h.total_worker_time DESC, h.query_hash) AS reads_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(h.total_writes, 0) DESC, h.total_worker_time DESC, h.query_hash) AS writes_rank,
           ROW_NUMBER() OVER (ORDER BY COALESCE(g.max_grant_kb, 0) DESC, h.total_worker_time DESC, h.query_hash) AS memory_rank,
           ROW_NUMBER() OVER (ORDER BY h.total_executions DESC, h.total_worker_time DESC, h.query_hash) AS executions_rank
    FROM per_hash AS h
    LEFT JOIN LATERAL
    (
        SELECT qs.max_grant_kb
        FROM collect.query_stats AS qs
        WHERE qs.server_id = $1
        AND   qs.query_hash = h.query_hash
        AND   qs.collection_time >= $2
        AND   qs.delta_execution_count > 0
        AND   {TimescaleSupport.IntervalHonestSourceFilter}
        ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_worker_time DESC NULLS LAST
        LIMIT 1
    ) AS g ON true
)
SELECT
    query_hash,
    database_name,
    total_executions,
    total_worker_time / 1000.0 AS total_cpu_ms,
    total_elapsed_time / 1000.0 AS total_duration_ms,
    total_reads,
    total_writes,
    peak_grant_kb / 1024.0 AS peak_memory_mb,
    database_count
FROM ranked
WHERE cpu_rank <= $3 OR duration_rank <= $3 OR reads_rank <= $3
OR    writes_rank <= $3 OR memory_rank <= $3 OR executions_rank <= $3
ORDER BY total_worker_time DESC, query_hash";

    private sealed record Row(string Hash, string Database, int DatabaseCount, long Executions, decimal CpuMs, decimal DurationMs, long Reads,
        long Writes, decimal? PeakMemoryMb, DateTime? LastHour);

    private static Row[] Rows(IEnumerable<HighImpactQuery> rows, bool withLastHour) =>
        rows.Select(r => new Row(r.QueryHash, r.DatabaseName, r.DatabaseCount, r.TotalExecutions, r.TotalCpuMs, r.TotalDurationMs, r.TotalReads,
            r.TotalWrites, r.PeakMemoryMb, withLastHour ? r.LastHourUtc : null)).ToArray();

    private static RollupCoverage Coverage()
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [IoView] = RollupFrom };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [IoView] = RollupCeiling };
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    /// <summary>
    /// For windows of 1 and 24 hours the new raw route returns the prior statement's rows, in the same order, on a seed built for the grant
    /// pick: a newest row with no creation time that shares its collection time with one that has, tied newest rows that differ in a NULL CPU
    /// delta, a newest row with no grant above an older one that has one, a newer plan-less row, a restart row and a zero-execution row newer
    /// than the row that is the reading, a hash that ranks on nothing, and a hash in two databases. Limits 1, 2, 3 and 50.
    /// </summary>
    [Fact]
    public Task ForWindowsOf24HoursAndLess_TheRawRouteReturnsThePriorStatementsRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantGrantCasesAsync(connection, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var rowCounts = new List<int>();
            foreach (var cutoff in new[] { Now.AddHours(-1), Now.AddHours(-24) })
            {
                foreach (var topN in new[] { 1, 2, 3, 50 })
                {
                    var prior = await RunPriorAsync(connection, cutoff, topN, ct);
                    var current = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(
                        source, ServerId, cutoff, topN, 60, route: null, Now, ct), withLastHour: false);
                    Assert.Equal(prior, current);
                    rowCounts.Add(current.Length);

                    if (topN == 50)
                    {
                        var byHash = current.ToDictionary(r => r.Hash, r => r.PeakMemoryMb);
                        Assert.Equal(222m / 1024m, byHash["0xNULLCT"]);
                        Assert.Equal(444m / 1024m, byHash["0xNULLCPU"]);
                        Assert.Null(byHash["0xNULLGRANT"]);
                        Assert.Equal(20m / 1024m, byHash["0xNEWNULL"]);
                        Assert.Equal(50m / 1024m, byHash["0xRESTART"]);
                        Assert.Equal(4_096m / 1024m, byHash["0xZEROEXEC"]);
                        Assert.Contains("0xOUT", byHash.Keys);
                    }
                }
            }

            Assert.True(rowCounts.Min() < rowCounts.Max(), "every limit kept the same rows, so no rank cut anything and the comparison proves little");
        });

    /// <summary>
    /// For a window of 168 hours the new raw route returns the hourly route's rows over a complete rollup: the same hashes in the same order, the
    /// same sums, the same grants and the same last hours. The seed holds hashes that last ran before the grant span (one with two plans in its
    /// newest collection, one whose last-hour row carries no grant, one whose grant alone leads memory), which rank on memory as 0 on both
    /// routes and read their grant from their last hour only when they are kept.
    /// </summary>
    [Fact]
    public Task ForA168HourWindow_TheRawRouteEqualsTheHourlyRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantGrantCasesAsync(connection, ct);
            await PlantOlderHashesAsync(connection, ct);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var cutoff = Now.AddHours(-168);
            var route = DarlingFinOpsHighImpactReader.ResolveRoute(RollupAvailability.All, Coverage(), cutoff);
            Assert.NotNull(route);

            var rowCounts = new List<int>();
            foreach (var topN in new[] { 1, 2, 3, 50 })
            {
                var hourly = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, topN, 60, route, Now, ct), withLastHour: true);
                var raw = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, topN, 60, route: null, Now, ct), withLastHour: true);
                Assert.Equal(hourly, raw);
                rowCounts.Add(raw.Length);

                if (topN == 50)
                {
                    var byHash = raw.ToDictionary(r => r.Hash, r => r.PeakMemoryMb);
                    Assert.Equal(222m / 1024m, byHash["0xOLD"]);
                    Assert.Null(byHash["0xOLDNULL"]);
                    Assert.Equal(99_000_000m / 1024m, byHash["0xOLDMEM"]);
                    Assert.Equal(222m / 1024m, byHash["0xNULLCT"]);
                }
            }

            Assert.True(rowCounts.Min() < rowCounts.Max(), "every limit kept the same rows, so no rank cut anything and the comparison proves little");
        });

    // ---------------------------------------------------------------- plumbing

    private static async Task<Row[]> RunPriorAsync(NpgsqlConnection connection, DateTime cutoff, int topN, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PriorRawSql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = topN });
        var rows = new List<Row>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Row(
                reader.GetString(0), reader.IsDBNull(1) ? "" : reader.GetString(1), Convert.ToInt32(reader.GetValue(8)),
                Convert.ToInt64(reader.GetValue(2)), Convert.ToDecimal(reader.GetValue(3)), Convert.ToDecimal(reader.GetValue(4)),
                Convert.ToInt64(reader.GetValue(5)), Convert.ToInt64(reader.GetValue(6)),
                reader.IsDBNull(7) ? null : Convert.ToDecimal(reader.GetValue(7)), null));
        }

        return rows.ToArray();
    }

    /// <summary>Every row lands in the last hour, 09:20 to 10:20 of the 12th, so each case is inside a window of 1 hour and of 24 hours.</summary>
    private static async Task PlantGrantCasesAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var old = At(1, 0, 0);

        /* The newest row has no creation time and shares its collection time with one that has: the one with a creation time wins. */
        await PlantAsync(c, ct, At(12, 9, 30), "0xNULLCT", "Db1", 1, 10, 111, null);
        await PlantAsync(c, ct, At(12, 9, 30), "0xNULLCT", "Db1", 1, 10, 222, old);

        /* Tied newest rows, one with no CPU delta: the one with a CPU delta wins. */
        await PlantAsync(c, ct, At(12, 9, 40), "0xNULLCPU", "Db1", 1, null, 333, old);
        await PlantAsync(c, ct, At(12, 9, 40), "0xNULLCPU", "Db1", 1, 5, 444, old);

        /* The newest row has no grant: the hash reads no grant, though an older row has one. */
        await PlantAsync(c, ct, At(12, 9, 25), "0xNULLGRANT", "Db1", 1, 10, 777, old);
        await PlantAsync(c, ct, At(12, 10, 0), "0xNULLGRANT", "Db1", 1, 10, null, old);

        /* The newer collection time beats the older row's creation time. */
        await PlantAsync(c, ct, At(12, 9, 35), "0xNEWNULL", "Db1", 1, 10, 10, At(2, 0, 0));
        await PlantAsync(c, ct, At(12, 9, 45), "0xNEWNULL", "Db1", 1, 10, 20, null);

        /* A restart row (interval 0) and a zero-execution row, both newer than the honest row that is the reading. */
        await PlantAsync(c, ct, At(12, 9, 30), "0xRESTART", "Db1", 2, 20_000, 50, old);
        await PlantAsync(c, ct, At(12, 10, 0), "0xRESTART", "Db1", 2, 20_000, 8_000_000, old, interval: 0);
        await PlantAsync(c, ct, At(12, 9, 30), "0xZEROEXEC", "Db1", 9, 900_000, 4_096, old);
        await PlantAsync(c, ct, At(12, 10, 5), "0xZEROEXEC", "Db1", 0, 0, 8_888, old);

        /* The leaders of the other measures, a hash in two databases, and hashes that rank on nothing. */
        await PlantAsync(c, ct, At(12, 9, 50), "0xMEM", "Db1", 1, 100, 9_000_000, old);
        await PlantAsync(c, ct, At(12, 9, 55), "0xTWODB", "Db1", 3, 3_000, 30, old);
        await PlantAsync(c, ct, At(12, 9, 56), "0xTWODB", "Db2", 4, 6_000, 40, old);
        await PlantAsync(c, ct, At(12, 9, 26), "0xOUT", "Db1", 1, 1, 1, old);
        foreach (var filler in new[] { "0xF1", "0xF2", "0xF3", "0xF4" })
        {
            await PlantAsync(c, ct, At(12, 9, 27), filler, "Db1", 1, 50, 10, old);
        }
    }

    /// <summary>Hashes whose last row is before the grant span (the 11th at 10:20 on): they run only in the 168 hour window.</summary>
    private static async Task PlantOlderHashesAsync(NpgsqlConnection c, CancellationToken ct)
    {
        /* Two plans in the newest collection: the newer plan's grant is the reading. */
        await PlantAsync(c, ct, At(9, 5, 15), "0xOLD", "Db1", 8, 800_000, 111, At(1, 0, 0));
        await PlantAsync(c, ct, At(9, 5, 15), "0xOLD", "Db1", 1, 100, 222, At(2, 0, 0));

        /* Its last hour's newest row has no grant, an older hour has one: no grant read. */
        await PlantAsync(c, ct, At(8, 6, 0), "0xOLDNULL", "Db1", 6, 600_000, 555, At(1, 0, 0));
        await PlantAsync(c, ct, At(9, 6, 40), "0xOLDNULL", "Db1", 6, 600_000, null, At(1, 0, 0));

        /* Leads memory only, and only by a row outside the span: it ranks 0 on memory on both routes. */
        await PlantAsync(c, ct, At(9, 7, 0), "0xOLDMEM", "Db1", 1, 10, 99_000_000, null);
        await PlantAsync(c, ct, At(10, 8, 0), "0xDURATION", "Db1", 3, 10_000, 100, null);
        await PlantAsync(c, ct, At(8, 10, 30), "0xREADS", "Db1", 40, 20_000, 1_024, null);
    }

    private static async Task PlantAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string hash, string db, long exec, long? cpuUs,
        long? grantKb, DateTime? creation, int? interval = 60)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name,
                query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                delta_logical_writes, max_grant_kb, sample_interval_seconds, last_execution_time, creation_time)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, db, hash, exec, (object?)cpuUs ?? DBNull.Value, (object?)cpuUs ?? DBNull.Value, 1L, 0L,
            (object?)grantKb ?? DBNull.Value, (object?)interval ?? DBNull.Value, at, (object?)creation ?? DBNull.Value);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{IoView}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates and this class's server registered, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11262 raw grant pass tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11262 raw grant pass tests need TimescaleDB.");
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
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
