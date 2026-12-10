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

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */
/// <summary>
/// #11213: the hourly route's grant pass reads the grant rollup (<see cref="GrantHourlyRollup"/>) for the span's whole hours below its ceiling.
/// <see cref="OracleSql"/> is the hourly statement as it read before, with the grant pass over raw rows, kept here as the oracle. Over one seed the reader
/// returns the oracle's rows when the rollup is current, when it lags the io hourly's ceiling, when it is empty (the gate's fallback), and when the grant
/// span starts in the middle of an hour with rows on both sides of it.
/// </summary>
public sealed class FinOpsHighImpactGrantRollupLiveTests
{
    private const int ServerId = -1121303;
    private const string ServerName = "a11213-grant-rollup";
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;
    private const string GrantView = GrantHourlyRollup.View;

    private static readonly DateTime Now = At(12, 10, 20);
    private static readonly DateTime RollupFrom = At(5, 0, 0);
    private static readonly DateTime IoCeiling = At(12, 9, 0);

    private static DateTime At(int day, int hour, int minute) => new(2026, 1, day, hour, minute, 0, DateTimeKind.Unspecified);

    /// <summary>The hourly statement before #11213, as the oracle. $1 server_id, $2 cutoff, $3 keep count, $4 first rollup hour, $5 the io hourly's ceiling, $6 the grant span start.</summary>
    private static string OracleSql(DarlingFinOpsHighImpactReader.HighImpactRoute route) => $@"
WITH recent AS MATERIALIZED
(
    -- One pass over the newest raw rows: the sums of the hours past the rollup's ceiling ($5), and each hash's newest row in the grant
    -- span ($6) as an array that sorts the way the raw statement orders its pick (collection time, plan creation time, CPU delta), with
    -- the grant last. A missing creation time or CPU delta sorts below every real one. A missing grant is -1 in the array, below every
    -- real grant, and the final select reads it as NULL.
    SELECT query_hash, database_name,
           COUNT(*) FILTER (WHERE collection_time >= $5) AS trailing_rows,
           SUM(delta_execution_count) FILTER (WHERE collection_time >= $5) AS executions,
           SUM(delta_worker_time) FILTER (WHERE collection_time >= $5) AS worker_time,
           SUM(delta_elapsed_time) FILTER (WHERE collection_time >= $5) AS elapsed_time,
           SUM(delta_logical_reads) FILTER (WHERE collection_time >= $5) AS logical_reads,
           SUM(delta_logical_writes) FILTER (WHERE collection_time >= $5) AS logical_writes,
           date_trunc('hour', MAX(collection_time)) AS seen_hour,
           MAX(ARRAY[
               CAST(EXTRACT(EPOCH FROM collection_time) * 1000000 AS bigint),
               COALESCE(CAST(EXTRACT(EPOCH FROM creation_time) * 1000000 AS bigint), -9223372036854775807),
               COALESCE(delta_worker_time, -9223372036854775807),
               COALESCE(max_grant_kb, -1)]) FILTER (WHERE collection_time >= $6) AS newest
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= LEAST($5, $6)
    AND   query_hash IS NOT NULL AND query_hash != ''
    AND   delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    GROUP BY query_hash, database_name
),
parts AS
(
    SELECT f.query_hash, f.database_name,
           f.execution_count_sum AS executions, f.worker_time_sum AS worker_time, f.elapsed_time_sum AS elapsed_time,
           f.logical_reads_sum AS logical_reads, f.logical_writes_sum AS logical_writes, f.bucket AS seen_hour
    FROM {route.RelationSql}
    WHERE f.server_id = $1
    AND   f.bucket >= $4{RollupCoverage.HourlyCeilingClause(5)}
    AND   f.query_hash IS NOT NULL AND f.query_hash != ''
    AND   f.execution_count_max > 0

    UNION ALL

    SELECT query_hash, database_name, delta_execution_count, delta_worker_time, delta_elapsed_time,
           delta_logical_reads, delta_logical_writes, date_trunc('hour', collection_time)
    FROM collect.query_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <  $4
    AND   query_hash IS NOT NULL AND query_hash != ''
    AND   delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}

    UNION ALL

    SELECT query_hash, database_name, executions, worker_time, elapsed_time, logical_reads, logical_writes, seen_hour
    FROM recent
    WHERE trailing_rows > 0
),
per_database AS
(
    -- One group per (hash, database): its CPU subtotal picks the hash's database (#7695).
    SELECT query_hash, database_name,
           SUM(executions) AS executions,
           SUM(worker_time) AS worker_time,
           SUM(elapsed_time) AS elapsed_time,
           SUM(logical_reads) AS logical_reads,
           SUM(logical_writes) AS logical_writes,
           MAX(seen_hour) AS seen_hour
    FROM parts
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
        COUNT(DISTINCT database_name) AS database_count,
        MAX(seen_hour) AS last_hour
    FROM per_database
    GROUP BY query_hash
    HAVING SUM(executions) > 0
),
grants AS
(
    SELECT query_hash, MAX(newest) AS newest
    FROM recent
    WHERE newest IS NOT NULL
    GROUP BY query_hash
),
ranked AS MATERIALIZED
(
    -- Every hash of the window with its grant span reading, built once: the six picks below each read it.
    SELECT h.*, g.newest
    FROM per_hash AS h
    LEFT JOIN grants AS g ON g.query_hash = h.query_hash
),
kept AS MATERIALIZED
(
    -- The scorer keeps the top $3 hashes on each of its six measures and scores that union. Each pick is a top-$3 sort, which holds $3
    -- rows however many hashes the window has, where a row number over the whole set sorts every hash six times. Each order breaks a
    -- tie the way the scorer's stable sort over this statement's final order does: more CPU first, then query_hash, which is unique
    -- here, so each order is total and the pick is the rows a row number of $3 or less names. The memory order reads the grant span's
    -- grant, and a hash with none ranks as 0.
    SELECT r.*
    FROM ranked AS r
    WHERE r.query_hash IN
    (
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_worker_time, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_elapsed_time, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_reads, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY COALESCE(total_writes, 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY GREATEST(COALESCE(newest[4], 0), 0) DESC, total_worker_time DESC, query_hash LIMIT $3)
        UNION ALL
        (SELECT query_hash FROM ranked ORDER BY total_executions DESC, total_worker_time DESC, query_hash LIMIT $3)
    )
)
SELECT
    k.query_hash,
    k.database_name,
    k.total_executions,
    k.total_worker_time / 1000.0 AS total_cpu_ms,
    k.total_elapsed_time / 1000.0 AS total_duration_ms,
    k.total_reads,
    k.total_writes,
    -- NULL when no grant was read: no stored row was read for the hash, or the row that was read carries none (the -1 of the array).
    -- A grant of zero is a measurement and reads 0.
    CASE WHEN k.newest IS NOT NULL THEN NULLIF(k.newest[4], -1) ELSE o.max_grant_kb END / 1024.0 AS peak_memory_mb,
    k.database_count,
    k.last_hour
FROM kept AS k
-- A kept hash with no row in the grant span: its newest row is in its last hour of the window, so the probe reads that hour alone
-- (one chunk, the batches of one hour), with the raw statement's row rule and order. At most one probe per kept hash.
LEFT JOIN LATERAL
(
    SELECT qs.max_grant_kb
    FROM collect.query_stats AS qs
    WHERE qs.server_id = $1
    AND   qs.query_hash = k.query_hash
    AND   k.newest IS NULL
    AND   qs.collection_time >= GREATEST(k.last_hour, $2)
    AND   qs.collection_time <  k.last_hour + INTERVAL '1 hour'
    AND   qs.delta_execution_count > 0
    AND   {TimescaleSupport.IntervalHonestSourceFilter}
    ORDER BY qs.collection_time DESC, qs.creation_time DESC NULLS LAST, qs.delta_worker_time DESC NULLS LAST
    LIMIT 1
) AS o ON true
ORDER BY k.total_worker_time DESC, k.query_hash";

    private sealed record Row(string Hash, string Database, int DatabaseCount, long Executions, decimal CpuMs, decimal DurationMs, long Reads,
        long Writes, decimal? PeakMemoryMb, DateTime? LastHour);

    private static Row[] Rows(IEnumerable<HighImpactQuery> rows) =>
        rows.Select(r => new Row(r.QueryHash, r.DatabaseName, r.DatabaseCount, r.TotalExecutions, r.TotalCpuMs, r.TotalDurationMs, r.TotalReads,
            r.TotalWrites, r.PeakMemoryMb, r.LastHourUtc)).ToArray();

    private static RollupCoverage Coverage()
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [IoView] = RollupFrom };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [IoView] = IoCeiling };
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    /// <summary>The rollup refreshed to the io hourly's ceiling: the gate opens, and the rollup and the raw pass meet at the io ceiling.</summary>
    [Fact]
    public Task WithTheRollupRefreshedToTheIoCeiling_TheReaderReturnsTheOraclesRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, IoView, RollupFrom, IoCeiling, ct);
            await RefreshAsync(connection, GrantView, RollupFrom, IoCeiling, ct);
            await AssertSameAsOracleAsync(scratch, connection, Now.AddHours(-168), expectedCeiling: IoCeiling, ct);
        });

    /// <summary>The rollup refreshed to an earlier hour than the io hourly: the raw pass reads from the rollup's own ceiling, so no hour between is missed.</summary>
    [Fact]
    public Task WithTheRollupLaggingTheIoHourly_TheReaderReturnsTheOraclesRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, IoView, RollupFrom, IoCeiling, ct);
            await RefreshAsync(connection, GrantView, RollupFrom, At(12, 5, 0), ct);
            await AssertSameAsOracleAsync(scratch, connection, Now.AddHours(-168), expectedCeiling: At(12, 5, 0), ct);
        });

    /// <summary>An empty rollup (a new store, the first day after the upgrade): the gate stays closed and the statement without the rollup answers.</summary>
    [Fact]
    public Task WithAnEmptyRollup_TheGateIsClosed_AndTheReaderReturnsTheOraclesRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, IoView, RollupFrom, IoCeiling, ct);
            await AssertSameAsOracleAsync(scratch, connection, Now.AddHours(-168), expectedCeiling: null, ct);
        });

    /// <summary>A rollup that has not reached the hour holding the span start keeps the gate closed.</summary>
    [Fact]
    public Task WithARollupBehindTheSpanStart_TheGateIsClosed() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, IoView, RollupFrom, IoCeiling, ct);
            await RefreshAsync(connection, GrantView, RollupFrom, At(11, 10, 0), ct);
            await AssertSameAsOracleAsync(scratch, connection, Now.AddHours(-168), expectedCeiling: null, ct);
        });

    /// <summary>
    /// A window whose cutoff, and so the grant span start, is in the middle of an hour (12th 05:35), with rows on both sides of it in that hour and a hash
    /// whose only row in the hour is before it. The hour is read from the rollup whole, so its pick is kept only when it is at or after the start.
    /// </summary>
    [Fact]
    public Task WithTheSpanStartInTheMiddleOfAnHour_TheReaderReturnsTheOraclesRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, IoView, RollupFrom, IoCeiling, ct);
            await RefreshAsync(connection, GrantView, RollupFrom, IoCeiling, ct);
            await AssertSameAsOracleAsync(scratch, connection, At(12, 5, 35), expectedCeiling: IoCeiling, ct);
        });

    /// <summary>
    /// The grant rollup refreshed from a window that starts inside the hour that holds the span start (12th 05:35), so the refresh skips that hour's
    /// bucket and the rollup's ceiling is still past it. The hash with the largest grant has its only span row in that hour. The first partial hour is
    /// read from raw, so the hash keeps its memory rank and the rows are the oracle's, where a read of that bucket from the rollup drops the hash off
    /// the page (#11213).
    /// </summary>
    [Fact]
    public Task WithTheSpanStartHourMissingFromTheRollup_TheLargestGrantKeepsItsRank() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await PlantAsync(connection, ct, At(12, 5, 45), "0xHEADBIG", "Db1", 1, 1, 5_000_000, At(1, 0, 0));
            await RefreshAsync(connection, IoView, RollupFrom, IoCeiling, ct);
            await RefreshAsync(connection, GrantView, At(12, 5, 35), IoCeiling, ct);

            await using (var count = new NpgsqlCommand($"SELECT count(*) FROM collect.{GrantView} WHERE server_id = $1 AND bucket = $2", connection))
            {
                count.Parameters.AddWithValue(ServerId);
                count.Parameters.AddWithValue(At(12, 5, 0));
                Assert.Equal(0L, Convert.ToInt64(await count.ExecuteScalarAsync(ct)));
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = At(12, 5, 35);
            var route = DarlingFinOpsHighImpactReader.ResolveRoute(RollupAvailability.All, Coverage(), cutoff);
            Assert.NotNull(route);
            var kept = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, 1, 60, route, Now, ct));
            Assert.Equal(5_000_000m / 1024m, Assert.Single(kept, r => r.Hash == "0xHEADBIG").PeakMemoryMb);

            await AssertSameAsOracleAsync(scratch, connection, cutoff, expectedCeiling: IoCeiling, ct);
        });

    private static async Task AssertSameAsOracleAsync(
        ScratchPostgres scratch, NpgsqlConnection connection, DateTime cutoff, DateTime? expectedCeiling, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var route = DarlingFinOpsHighImpactReader.ResolveRoute(RollupAvailability.All, Coverage(), cutoff);
        Assert.NotNull(route);

        var spanStart = DarlingFinOpsHighImpactReader.SpanStart(cutoff, Now);
        Assert.Equal(expectedCeiling, await DarlingFinOpsHighImpactReader.ResolveGrantRollupCeilingAsync(source, route, spanStart, 60, ct));

        var rowCounts = new List<int>();
        foreach (var topN in new[] { 1, 2, 3, 50 })
        {
            var oracle = await RunOracleAsync(connection, route, cutoff, spanStart, topN, ct);
            var actual = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, topN, 60, route, Now, ct));
            Assert.Equal(oracle, actual);
            rowCounts.Add(actual.Length);

            if (topN == 50)
            {
                var byHash = actual.ToDictionary(r => r.Hash, r => r.PeakMemoryMb);
                if (cutoff < At(12, 0, 0))
                {
                    Assert.Equal(200m / 1024m, byHash["0xSPAN1"]);
                    Assert.Equal(150m / 1024m, byHash["0xSPAN2"]);
                    Assert.Equal(5m / 1024m, byHash["0xSPAN3"]);
                    Assert.Equal(40m / 1024m, byHash["0xSPAN5"]);
                    Assert.Equal(66m / 1024m, byHash["0xTIE"]);
                    Assert.Null(byHash["0xNOGRANT"]);
                }
                else
                {
                    Assert.Equal(20m / 1024m, byHash["0xMID"]);
                }
            }
        }

        Assert.True(rowCounts.Min() < rowCounts.Max(), "every limit kept the same rows, so no rank cut anything and the comparison proves little");
    }

    private static async Task<Row[]> RunOracleAsync(
        NpgsqlConnection connection, DarlingFinOpsHighImpactReader.HighImpactRoute route, DateTime cutoff, DateTime spanStart, int topN, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(OracleSql(route), connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = topN });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = route.HourlyStartUtc });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = route.HourlyEndUtc });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = spanStart });
        var rows = new List<Row>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Row(
                reader.GetString(0), reader.IsDBNull(1) ? "" : reader.GetString(1), Convert.ToInt32(reader.GetValue(8)),
                Convert.ToInt64(reader.GetValue(2)), Convert.ToDecimal(reader.GetValue(3)), Convert.ToDecimal(reader.GetValue(4)),
                Convert.ToInt64(reader.GetValue(5)), Convert.ToInt64(reader.GetValue(6)),
                reader.IsDBNull(7) ? null : Convert.ToDecimal(reader.GetValue(7)), reader.IsDBNull(9) ? null : reader.GetDateTime(9)));
        }

        return rows.ToArray();
    }

    /// <summary>
    /// One seed for every case. The grant span of the 168 hour window starts at 11th 10:20: its first hour holds rows on both sides of that, and a hash whose
    /// only row there is before it, with a grant that leads memory. The rest are spread over the span's hours, below, at and above the lagging rollup's
    /// ceiling (12th 05:00) and the io hourly's (12th 09:00), with a tie on collection time that has one NULL creation time, a newest row with no grant, and
    /// rows that are not the reading (zero executions, a restart interval).
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var old = At(1, 0, 0);

        await PlantAsync(c, ct, At(11, 10, 5), "0xSPAN1", "Db1", 2, 10, 100, old);
        await PlantAsync(c, ct, At(11, 10, 40), "0xSPAN1", "Db1", 2, 10, 200, old);
        await PlantAsync(c, ct, At(11, 10, 5), "0xBEFORE", "Db1", 1, 10, 99_000_000, old);

        await PlantAsync(c, ct, At(11, 20, 0), "0xSPAN2", "Db1", 3, 20, 700, old);
        await PlantAsync(c, ct, At(12, 2, 0), "0xSPAN2", "Db1", 3, 20, 150, old);

        await PlantAsync(c, ct, At(12, 4, 30), "0xSPAN3", "Db1", 1, 30, 900, old);
        await PlantAsync(c, ct, At(12, 7, 30), "0xSPAN3", "Db1", 1, 30, 800, old);
        await PlantAsync(c, ct, At(12, 8, 50), "0xSPAN3", "Db1", 1, 30, 5, old);
        await PlantAsync(c, ct, At(12, 8, 30), "0xSPAN4", "Db1", 5, 40, 1_000, old);

        await PlantAsync(c, ct, At(12, 8, 10), "0xSPAN5", "Db1", 1, 50, 3_000, old);
        await PlantAsync(c, ct, At(12, 9, 30), "0xSPAN5", "Db1", 1, 50, 40, old);

        await PlantAsync(c, ct, At(12, 3, 15), "0xTIE", "Db1", 1, 60, 6_000, null);
        await PlantAsync(c, ct, At(12, 3, 15), "0xTIE", "Db1", 1, 60, 66, old);
        await PlantAsync(c, ct, At(12, 3, 0), "0xNOGRANT", "Db1", 1, 70, 7_000, old);
        await PlantAsync(c, ct, At(12, 3, 50), "0xNOGRANT", "Db1", 1, 70, null, old);

        await PlantAsync(c, ct, At(12, 6, 0), "0xRESTART", "Db1", 2, 80, 50, old);
        await PlantAsync(c, ct, At(12, 6, 30), "0xRESTART", "Db1", 2, 80, 8_000_000, old, interval: 0);
        await PlantAsync(c, ct, At(12, 6, 10), "0xZEROEXEC", "Db1", 9, 90, 4_096, old);
        await PlantAsync(c, ct, At(12, 6, 40), "0xZEROEXEC", "Db1", 0, 0, 8_888, old);

        /* The mid-hour window (cutoff 12th 05:35): rows on both sides of it in hour 05, and a hash whose only row there is before it. */
        await PlantAsync(c, ct, At(12, 5, 20), "0xMID", "Db1", 1, 15, 10, old);
        await PlantAsync(c, ct, At(12, 5, 50), "0xMID", "Db1", 1, 15, 20, old);
        await PlantAsync(c, ct, At(12, 5, 20), "0xMIDBEFORE", "Db1", 1, 16, 55_000_000, old);
        await PlantAsync(c, ct, At(12, 5, 58), "0xMIDAFTER", "Db1", 1, 17, 30, old);

        await PlantAsync(c, ct, At(12, 7, 55), "0xTWODB", "Db1", 3, 3_000, 31, old);
        await PlantAsync(c, ct, At(12, 7, 56), "0xTWODB", "Db2", 4, 6_000, 41, old);
        foreach (var filler in new[] { "0xF1", "0xF2", "0xF3", "0xF4" })
        {
            await PlantAsync(c, ct, At(12, 8, 40), filler, "Db1", 1, 5, 10, old);
        }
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

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates and this class's server registered, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11213 grant rollup read tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11213 grant rollup read tests need TimescaleDB.");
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
