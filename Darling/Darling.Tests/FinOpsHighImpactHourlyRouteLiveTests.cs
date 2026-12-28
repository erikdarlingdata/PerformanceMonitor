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
using System.Text.Json;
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

/* #1776 own-store: each fact mints a scratch database, because it materializes a continuous aggregate and deletes raw rows. */
/// <summary>
/// #10095: the high-impact read over the hourly rollup that keeps reads and writes. The oracle is the raw statement, kept here as
/// <see cref="RawOracleSql"/>. The settings the route depends on, and the value pairs each fact covers:
/// window inside or outside raw retention, start on the hour or not, rollup with a ceiling, without one or absent, limit small or large,
/// and a grant leader that does or does not lead another measure (the seed holds one of each: <c>0xCPU</c> and <c>0xMEM</c>).
/// </summary>
public sealed class FinOpsHighImpactHourlyRouteLiveTests
{
    private const int ServerId = -1009501;
    private const string ServerName = "a10095-high-impact-hourly";
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;

    /* #11213: a second server in the same store, whose rollup buckets must not decide the first server's read. */
    private const int OtherServerId = -1009502;
    private const string OtherServerName = "a11213-high-impact-other";

    /// <summary>The seed's clock. Every fact but the wall-clock one reads against it.</summary>
    private static readonly DateTime Now = At(12, 10, 20);
    private static readonly DateTime RollupFrom = At(5, 0, 0);
    private static readonly DateTime RollupCeiling = At(12, 9, 0);
    private static readonly DateTime RawFloor = At(8, 0, 0);

    private static DateTime At(int day, int hour, int minute) => new(2026, 1, day, hour, minute, 0, DateTimeKind.Unspecified);

    /// <summary>The raw statement as it reads on a store with no rollup. $1 server_id, $2 cutoff, $3 the per-measure keep count.</summary>
    private const string RawOracleSql = @"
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
    AND   query_hash IS NOT NULL AND query_hash != '' AND query_hash != '0x0000000000000000'
    AND   delta_execution_count > 0
    AND   sample_interval_seconds IS DISTINCT FROM 0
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
    SELECT h.*, COALESCE(g.max_grant_kb, 0) AS peak_grant_kb,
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
        AND   sample_interval_seconds IS DISTINCT FROM 0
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

    private sealed record Row(string Hash, string Database, int DatabaseCount, long Executions, decimal CpuMs, decimal DurationMs, long Reads, long Writes, decimal? PeakMemoryMb);

    private static Row[] Rows(IEnumerable<HighImpactQuery> rows) =>
        rows.Select(r => new Row(r.QueryHash, r.DatabaseName, r.DatabaseCount, r.TotalExecutions, r.TotalCpuMs, r.TotalDurationMs, r.TotalReads, r.TotalWrites, r.PeakMemoryMb)).ToArray();

    // ---------------------------------------------------------------- the route (no store)

    private static RollupCoverage Coverage(DateTime? floor, DateTime? ceiling)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (floor is DateTime f) floors[IoView] = f;
        if (ceiling is DateTime c) ceilings[IoView] = c;
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    /// <summary>Rollup absent, or present without a floor or a ceiling: the raw statement answers, whatever the window (inside or outside raw
    /// retention, on the hour or not).</summary>
    [Theory]
    [InlineData(96, 0)]
    [InlineData(96, 20)]
    [InlineData(168, 0)]
    [InlineData(168, 20)]
    public void NoRollup_NoFloor_OrNoCeiling_ReadsRaw(int hoursBack, int startMinute)
    {
        var cutoff = At(12, 10, startMinute).AddHours(-hoursBack);
        Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.None, Coverage(RollupFrom, RollupCeiling), cutoff));
        Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, null), cutoff));
        Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(null, RollupCeiling), cutoff));
        Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, RollupCoverage.Unknown, cutoff));
    }

    /// <summary>With a floor and a ceiling the rollup answers from the window's first whole hour (the start itself when it is on the hour) to
    /// the ceiling. A rollup younger than the window answers from its own first bucket, and one with no whole hour of the window reads raw.</summary>
    [Fact]
    public void WithACeiling_TheRollupAnswersTheWholeHours()
    {
        var onHour = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), At(8, 10, 0));
        Assert.Equal((At(8, 10, 0), RollupCeiling), (onHour!.HourlyStartUtc, onHour.HourlyEndUtc));

        var offHour = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), At(8, 10, 20));
        Assert.Equal((At(8, 11, 0), RollupCeiling), (offHour!.HourlyStartUtc, offHour.HourlyEndUtc));
        Assert.Contains(IoView, offHour.RelationSql, StringComparison.Ordinal);

        var young = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(At(10, 3, 0), RollupCeiling), At(8, 10, 20));
        Assert.Equal(At(10, 3, 0), young!.HourlyStartUtc);

        Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), At(12, 8, 30)));
    }

    // ---------------------------------------------------------------- the oracle

    /// <summary>
    /// Inside raw retention the hourly route returns the raw statement's rows: the same hashes in the same order, the same totals, database
    /// pick, database count and grant. Covers start on the hour and off it, limit small (2) and large (50), a grant leader that leads CPU
    /// (<c>0xCPU</c>) and one that leads nothing else (<c>0xMEM</c>), a hash last seen before the grant span (<c>0xOLD</c>, two plans in its
    /// newest collection), restart rows, a NULL interval, rows with no executions, and a NULL and an empty hash.
    /// </summary>
    [Fact]
    public Task InsideRawRetention_TheHourlyRouteEqualsTheRawStatement() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantSeedAsync(connection, ct);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            foreach (var cutoff in new[] { At(8, 10, 0), At(8, 10, 20) })
            {
                foreach (var topN in new[] { 2, 50 })
                {
                    var route = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), cutoff);
                    Assert.NotNull(route);
                    var oracle = await RunRawOracleAsync(connection, cutoff, topN, ct);
                    var hourly = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, topN, 60, route, Now, ct));
                    Assert.Equal(oracle, hourly);

                    Assert.Contains(hourly, r => r.Hash == "0xMEM");
                    Assert.Contains(hourly, r => r.Hash == "0xOLD" && r.PeakMemoryMb == 222m / 1024m);
                    Assert.Contains(hourly, r => r.Hash == "0xCPU" && r.Database == "Db2" && r.DatabaseCount == 2);
                    Assert.DoesNotContain(hourly, r => r.Hash is "0xZERO" or "");
                    if (topN == 2)
                    {
                        Assert.True(hourly.Length < 9, $"limit 2 kept {hourly.Length} rows, so no rank cut anything and the comparison proves nothing");
                    }
                }
            }
        });

    /// <summary>
    /// A window older than raw retention is answered from the rollup. The raw statement is read first, while raw still holds the whole week.
    /// Then the raw rows below the retention line are deleted, as retention does, and the hourly route still returns every hash and total of
    /// the first read. The raw statement over the same store now misses the hash that only ran before the line, which is the count this fact
    /// is red on without the route. A hash whose last hour raw no longer holds reads no grant: null, where a measured zero stays zero.
    /// </summary>
    [Fact]
    public Task OlderThanRawRetention_TheRollupAnswersTheWholeWindow() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantSeedAsync(connection, ct);
            await PlantAsync(connection, ct, At(6, 12, 0), "0xANCIENT", "Db1", 7, 5_000_000, 5_500_000, 70, 7, 333);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var cases = (from cutoff in new[] { At(5, 10, 0), At(5, 10, 20) } from topN in new[] { 2, 50 } select (cutoff, topN)).ToArray();
            var oracles = new List<Row[]>();
            foreach (var (cutoff, topN) in cases)
            {
                oracles.Add(await RunRawOracleAsync(connection, cutoff, topN, ct));
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, RawFloor);

            for (var i = 0; i < cases.Length; i++)
            {
                var (cutoff, topN) = cases[i];
                var route = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), cutoff);
                var hourly = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, topN, 60, route, Now, ct));

                /* The grant of a hash whose last hour is below the retention line is the one documented difference. */
                var expected = oracles[i].Select(r => r.Hash == "0xANCIENT" ? r with { PeakMemoryMb = null } : r).ToArray();
                Assert.Equal(expected, hourly);
                Assert.Contains(hourly, r => r.Hash == "0xANCIENT" && r.CpuMs == 5_000m);

                var rawNow = await RunRawOracleAsync(connection, cutoff, topN, ct);
                Assert.DoesNotContain(rawNow, r => r.Hash == "0xANCIENT");
            }
        });

    /// <summary>
    /// #13836: on the hourly route the list, the shares and the scores are those of the window without its WAITFOR hashes, one of which last
    /// ran before the grant span. A spare hash with a large grant from before the span takes no memory place and adds nothing to the memory total.
    /// </summary>
    [Fact]
    public Task AWaitForTakesNoPlaceAndNoShare_OnTheHourlyRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantSeedAsync(connection, ct);
            await PlantAsync(connection, ct, At(9, 7, 0), "0xOLDMEM", "Db1", 1, 10, 10, 1, 0, 99_000_000);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = At(8, 10, 20);
            var route = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), cutoff);
            Assert.NotNull(route);

            var oneBefore = await JudgedAsync(1);
            var twoBefore = await JudgedAsync(2);
            Assert.DoesNotContain(oneBefore, r => r.Hash == "0xOLDMEM");
            /* The grants of the span's eight hashes, and the probed 1024 KB of 0xREADS, which is listed. */
            Assert.Equal(Math.Round(100m * 9_000_000m / 9_803_870m, 1), oneBefore.Single(r => r.Hash == "0xMEM").MemoryShare);

            for (var i = 0; i < 12; i++)
            {
                await PlantAsync(connection, ct, i == 0 ? At(9, 6, 0) : At(11, 11, i), "0xWAIT" + i, "Db1", 5_000_000 + i, 1, 900_000_000 + i, 0, 0, 2_000_000);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collect.query_stats SET query_text = 'WAITFOR (RECEIVE 1)' WHERE server_id = $1 AND query_hash LIKE '0xWAIT%'", ServerId);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);

            Assert.Equal(oneBefore, await JudgedAsync(1));
            Assert.Equal(twoBefore, await JudgedAsync(2));

            /* A listed hash with a larger grant from before the span does not take the place of the hash that leads the memory measure. */
            await PlantAsync(connection, ct, At(9, 8, 0), "0xOLDREADS", "Db1", 1, 10, 10, 90_000_000, 0, 99_000_000);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);
            Assert.Superset(new HashSet<string> { "0xOLDREADS", "0xMEM" }, (await JudgedAsync(1)).Select(r => r.Hash).ToHashSet());

            async Task<(string Hash, int Score, decimal? Cpu, decimal? Duration, decimal? Reads, decimal? Writes, decimal? MemoryShare, decimal? Executions)[]> JudgedAsync(int topN) =>
                (await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, cutoff, Now, route, 60, ct, topN))
                    .Select(r => (r.QueryHash, r.ImpactScore, r.CpuShare, r.DurationShare, r.ReadsShare, r.WritesShare, r.MemoryShare, r.ExecutionsShare)).ToArray();
        });

    /// <summary>
    /// The two places the hourly route's numbers differ from the raw statement inside raw retention. (1) A sample with no execution delta that
    /// shares its hour, database and hash with a sample that ran adds its CPU on the hourly route and not on the raw one. (2) The memory rank
    /// reads the newest <see cref="DarlingFinOpsHighImpactReader.GrantSpanHours"/> hours: at limit 1 a grant leader that last ran before them is
    /// kept by the raw statement and not by the hourly route, and at a limit that keeps every hash both return it with the same grant.
    /// </summary>
    [Fact]
    public Task DocumentedDifferences_ZeroExecutionSamplesAndTheGrantSpan() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantSeedAsync(connection, ct);
            await PlantAsync(connection, ct, At(10, 14, 10), "0xMIXED", "Db1", 5, 1_000, 1_000, 1, 0, 1);
            await PlantAsync(connection, ct, At(10, 14, 20), "0xMIXED", "Db1", 0, 700, 700, 1, 0, 1);
            await PlantAsync(connection, ct, At(9, 7, 0), "0xOLDMEM", "Db1", 1, 10, 10, 1, 0, 99_000_000);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = At(8, 10, 20);
            var route = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), cutoff);

            var rawAll = await RunRawOracleAsync(connection, cutoff, 50, ct);
            var hourlyAll = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, 50, 60, route, Now, ct));
            Assert.Equal(1.0m, rawAll.Single(r => r.Hash == "0xMIXED").CpuMs);
            Assert.Equal(1.7m, hourlyAll.Single(r => r.Hash == "0xMIXED").CpuMs);
            Assert.Equal(5, hourlyAll.Single(r => r.Hash == "0xMIXED").Executions);
            Assert.Equal(rawAll.Where(r => r.Hash != "0xMIXED"), hourlyAll.Where(r => r.Hash != "0xMIXED"));
            Assert.Equal(99_000_000m / 1024m, hourlyAll.Single(r => r.Hash == "0xOLDMEM").PeakMemoryMb);

            var rawOne = await RunRawOracleAsync(connection, cutoff, 1, ct);
            var hourlyOne = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, 1, 60, route, Now, ct));
            Assert.Contains(rawOne, r => r.Hash == "0xOLDMEM");
            Assert.DoesNotContain(hourlyOne, r => r.Hash == "0xOLDMEM");
            Assert.Contains(hourlyOne, r => r.Hash == "0xMEM");
        });

    /// <summary>
    /// #10226: an upgraded store whose frozen interval hourly reaches further back than the io hourly, with the io hourly's floor inside a
    /// 168 hour window and raw rows for the rest. The route reads the io hourly from its floor and raw below it, and returns the raw
    /// statement's rows. A relation stitched to the interval hourly below the io floor carries no logical reads or writes, so the statement
    /// would fail on it.
    /// </summary>
    [Fact]
    public Task AnIntervalHourlyOlderThanTheIoHourly_WithTheIoFloorInsideTheWindow_TheRouteEqualsTheRawStatement() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            const string interval = TimescaleSupport.QueryStatsIntervalHourlyView;
            var ioFloor = At(10, 3, 0);
            await PlantSeedAsync(connection, ct);
            await RefreshAsync(connection, ioFloor, RollupCeiling, ct);
            await using (var refreshInterval = new NpgsqlCommand(
                $"CALL refresh_continuous_aggregate('collect.{interval}'::regclass, $1::timestamp, $2::timestamp)", connection))
            {
                refreshInterval.Parameters.AddWithValue(RollupFrom);
                refreshInterval.Parameters.AddWithValue(ioFloor);
                await refreshInterval.ExecuteNonQueryAsync(ct);
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [IoView] = ioFloor, [interval] = RollupFrom };
            var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [IoView] = RollupCeiling, [interval] = ioFloor };
            var coverage = new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
            var cutoff = Now.AddHours(-168);

            var route = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, coverage, cutoff);
            Assert.NotNull(route);
            Assert.Equal((ioFloor, RollupCeiling), (route.HourlyStartUtc, route.HourlyEndUtc));
            foreach (var topN in new[] { 2, 50 })
            {
                var oracle = await RunRawOracleAsync(connection, cutoff, topN, ct);
                var hourly = Rows(await DarlingFinOpsHighImpactReader.ReadRoutedCandidatesAsync(source, ServerId, cutoff, topN, 60, route, Now, ct));
                Assert.Equal(oracle, hourly);
                Assert.Contains(hourly, r => r.Hash == "0xREADS" && r.Reads == 9_500_000);
            }
        });

    /// <summary>
    /// The whole read against the wall clock and the store's own rollup probe: a 168 hour window whose oldest rows raw no longer holds is
    /// answered from the rollup, by the storage read and by get_finops, whose notice says the window was not truncated.
    /// </summary>
    [Fact]
    public Task ReadAsync_AnswersAWeekFromTheRollup_AndTheNoticeIsNotTruncated() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            /* One row before the window: the server's history starts ahead of the window, so the notice has nothing to report. */
            await PlantAsync(connection, ct, hour.AddHours(-169).AddMinutes(10), "0xBEFORE", "Db1", 9, 9_000_000, 9_500_000, 90, 9, 111);
            await PlantAsync(connection, ct, hour.AddHours(-150).AddMinutes(10), "0xWEEKOLD", "Db1", 7, 5_000_000, 5_500_000, 70, 7, 333);
            await PlantAsync(connection, ct, hour.AddHours(-30).AddMinutes(10), "0xYESTERDAY", "Db1", 3, 2_000_000, 2_500_000, 30, 3, 444);
            await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), "0xTODAY", "Db1", 2, 1_000_000, 1_500_000, 20, 2, 0);
            /* Two hashes whose newest row carries no grant: one inside the grant span, one before it and inside the raw rows. */
            await PlantAsync(connection, ct, hour.AddHours(-3).AddMinutes(10), "0xNOGRANT", "Db1", 2, 800_000, 900_000, 15, 1, null);
            await PlantAsync(connection, ct, hour.AddHours(-40).AddMinutes(10), "0xNOGRANTOLD", "Db1", 2, 700_000, 800_000, 14, 1, null);
            await RefreshAsync(connection, hour.AddHours(-170), hour.AddHours(-1), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, hour.AddHours(-96));

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(source, ServerId, 168, 60, ct, topN: 5);
            var hashes = rows.Select(r => r.QueryHash).ToArray();
            Assert.True(hashes.Length == 5, $"the 168 hour read returned {hashes.Length} of the 5 hashes seeded in the window ({string.Join(", ", hashes)}): the hash that only ran before raw retention comes from the rollup");
            Assert.True(route is not null, "the store's rollup probe gave no hourly route, so the week was read from raw");
            Assert.Equal(5_000m, rows.Single(r => r.QueryHash == "0xWEEKOLD").TotalCpuMs);
            Assert.Equal(444m / 1024m, rows.Single(r => r.QueryHash == "0xYESTERDAY").PeakMemoryMb);
            /* #10095: no stored row carries the grant of the hash that last ran before the raw rows, so it reads null. A measured zero reads zero. */
            Assert.Null(rows.Single(r => r.QueryHash == "0xWEEKOLD").PeakMemoryMb);
            Assert.Equal(0m, rows.Single(r => r.QueryHash == "0xTODAY").PeakMemoryMb);
            /* A picked row that carries no grant reads null too, from the grant span's pass and from the last-hour probe, and on the raw statement. */
            foreach (var hash in new[] { "0xNOGRANT", "0xNOGRANTOLD" })
            {
                var grant = rows.Single(r => r.QueryHash == hash).PeakMemoryMb;
                Assert.True(grant is null, $"hourly route: {hash}'s newest row carries no grant and peak_memory_mb reads {grant}, not null");
            }

            var raw = await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, now.AddHours(-168), now, null, 60, ct, topN: 5);
            foreach (var hash in new[] { "0xNOGRANT", "0xNOGRANTOLD" })
            {
                var grant = raw.Single(r => r.QueryHash == hash).PeakMemoryMb;
                Assert.True(grant is null, $"raw statement: {hash}'s newest row carries no grant and peak_memory_mb reads {grant}, not null");
            }

            Assert.Equal(0m, raw.Single(r => r.QueryHash == "0xTODAY").PeakMemoryMb);

            var json = await DarlingMcpFinOpsTools.GetFinOps(source, "high_impact", ServerName, hours_back: 168, limit: 5, cancellationToken: ct);
            Assert.False(McpHelpers.IsErrorEnvelope(json), json);
            var root = JsonDocument.Parse(json).RootElement;
            Assert.False(root.GetProperty("window_truncated").GetBoolean(), json);
            Assert.Contains(root.GetProperty("rows").EnumerateArray(), r => r.GetProperty("query_hash").GetString() == "0xWEEKOLD");
            var wire = root.GetProperty("rows").EnumerateArray().ToDictionary(r => r.GetProperty("query_hash").GetString()!, r => r);
            Assert.True(!wire["0xWEEKOLD"].TryGetProperty("peak_memory_mb", out var unread) || unread.ValueKind == JsonValueKind.Null, json);
            Assert.Equal(0m, wire["0xTODAY"].GetProperty("peak_memory_mb").GetDecimal());
            Assert.True(!wire["0xNOGRANT"].TryGetProperty("peak_memory_mb", out var noGrant) || noGrant.ValueKind == JsonValueKind.Null, json);
            Assert.True(!wire["0xNOGRANTOLD"].TryGetProperty("peak_memory_mb", out var noGrantOld) || noGrantOld.ValueKind == JsonValueKind.Null, json);
        });

    /// <summary>#13749: 20 equal hashes are 5% each on the hourly statement, though it keeps 6 of them, and a zero total has no share.</summary>
    [Fact]
    public Task Shares_OnTheHourlyRoute_AreOfEveryHashInTheWindow() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            /* 0xAAA ties on every summed measure and sorts first. Its one row is older than the grant span, so its grant comes from the probe. */
            await PlantAsync(connection, ct, hour.AddHours(-30).AddMinutes(10), "0xAAA", "Db1", 10, 100_000, 200_000, 1_000, 0, 19_456);
            for (var i = 1; i <= 19; i++)
            {
                var hash = "0xEQ" + i.ToString("D2");
                await PlantAsync(connection, ct, hour.AddHours(-30).AddMinutes(10), hash, "Db1", 5, 50_000, 100_000, 500, 0, 1_024);
                await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), hash, "Db1", 5, 50_000, 100_000, 500, 0, 1_024);
            }

            await RefreshAsync(connection, hour.AddHours(-48), hour.AddHours(-1), ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(source, ServerId, 168, 60, ct, topN: 5);

            Assert.NotNull(route);
            /* 0xAAA and four others lead five measures. Memory ranks the grants of the span, so its five places go to 0xEQ01 to 0xEQ05. */
            Assert.Equal(6, rows.Count);
            Assert.All(rows, r =>
            {
                Assert.Equal(new decimal?[] { 5m, 5m, 5m, null, 5m }, new decimal?[] { r.CpuShare, r.DurationShare, r.ReadsShare, r.WritesShare, r.ExecutionsShare });
                /* 19 MB probed beside 19 grants of 1 MB from the span. */
                Assert.Equal(r.QueryHash == "0xAAA" ? 50m : 2.6m, r.MemoryShare);
            });
        });

    /// <summary>
    /// A refresh outage leaves an hour the rollup lacks while the raw rows still hold it. The rollup is built for every other hour and the
    /// raw rows begin inside the window, so the hourly route would read the window with that hour missing. The read takes the raw statement
    /// instead, and its answer is the raw statement's: the hash that only ran in the hour the rollup lacks is in it, with its totals.
    /// </summary>
    [Fact]
    public Task AHoleInTheRollupInsideRawRetention_ReadsTheRawStatement() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            var holeHour = hour.AddHours(-30);
            await PlantAsync(connection, ct, hour.AddHours(-60).AddMinutes(10), "0xKEEP", "Db1", 3, 2_000_000, 2_500_000, 30, 3, 444);
            await PlantAsync(connection, ct, holeHour.AddMinutes(10), "0xHOLE", "Db1", 4, 3_000_000, 3_500_000, 40, 4, 555);
            await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), "0xTODAY", "Db1", 2, 1_000_000, 1_500_000, 20, 2, 0);

            /* The two refreshes leave the bucket that starts at holeHour out. */
            await RefreshAsync(connection, hour.AddHours(-170), holeHour, ct);
            await RefreshAsync(connection, holeHour.AddHours(1), hour.AddHours(-1), ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(source, ServerId, 168, 60, ct, topN: 5);
            var hashes = string.Join(", ", rows.Select(r => r.QueryHash).OrderBy(h => h, StringComparer.Ordinal));
            var holeHashLost = !rows.Any(r => r.QueryHash == "0xHOLE");
            Assert.False(holeHashLost,
                $"the hourly rollup lacks the hour {holeHour:s} while the raw rows hold it, and the read returned {hashes}: the raw statement's answer includes 0xHOLE");

            var raw = await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, now.AddHours(-168), now, null, 60, ct, topN: 5);
            Assert.Equal(Rows(raw), Rows(rows));
            Assert.Equal(3_000m, rows.Single(r => r.QueryHash == "0xHOLE").TotalCpuMs);
            Assert.True(route is null, "a rollup with a hole inside the raw rows answered the read: the route is the raw statement");
        });

    /// <summary>
    /// The same refresh outage, older than the oldest raw row: the raw rows of that hour are gone, so there is nothing to fall back to and the
    /// hourly route keeps the read. The hash that only ran in the hour the rollup lacks cannot be returned, and the hash that ran before the
    /// raw rows begin comes from the rollup.
    /// </summary>
    [Fact]
    public Task AHoleOlderThanTheRawRows_KeepsTheHourlyRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            var holeHour = hour.AddHours(-120);
            await PlantAsync(connection, ct, hour.AddHours(-150).AddMinutes(10), "0xWEEKOLD", "Db1", 7, 5_000_000, 5_500_000, 70, 7, 333);
            await PlantAsync(connection, ct, holeHour.AddMinutes(10), "0xGONE", "Db1", 4, 3_000_000, 3_500_000, 40, 4, 555);
            await PlantAsync(connection, ct, hour.AddHours(-60).AddMinutes(10), "0xKEEP", "Db1", 3, 2_000_000, 2_500_000, 30, 3, 444);
            await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), "0xTODAY", "Db1", 2, 1_000_000, 1_500_000, 20, 2, 0);
            await RefreshAsync(connection, hour.AddHours(-170), holeHour, ct);
            await RefreshAsync(connection, holeHour.AddHours(1), hour.AddHours(-1), ct);

            /* Retention drops the raw rows below the line, the rows of the hour the rollup lacks among them. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, hour.AddHours(-96));

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(source, ServerId, 168, 60, ct, topN: 5);
            Assert.True(route is not null, $"the rollup lacks only the hour {holeHour:s}, which no raw row holds, and the read left the hourly route");
            Assert.Equal(new[] { "0xKEEP", "0xTODAY", "0xWEEKOLD" }, rows.Select(r => r.QueryHash).OrderBy(h => h, StringComparer.Ordinal).ToArray());
            Assert.Equal(5_000m, rows.Single(r => r.QueryHash == "0xWEEKOLD").TotalCpuMs);
        });

    /// <summary>
    /// #11213: the rollup holds an hour for ANOTHER server and lacks it for the server the read ranks, while the raw rows of the ranked server
    /// hold it. The hole check is bound to the ranked server, so the hour is a hole and the read takes the raw statement, whose answer counts
    /// the hour's work. The store-wide check saw the other server's bucket, called the hour covered, took the rollup and dropped the hash.
    /// </summary>
    [Fact]
    public Task AHourTheRollupHoldsOnlyForAnotherServer_ReadsTheRawStatement() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            var holeHour = hour.AddHours(-30);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            await PlantAsync(connection, ct, hour.AddHours(-60).AddMinutes(10), "0xKEEP", "Db1", 3, 2_000_000, 2_500_000, 30, 3, 444);
            await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), "0xTODAY", "Db1", 2, 1_000_000, 1_500_000, 20, 2, 0);
            await PlantAsync(connection, ct, holeHour.AddMinutes(20), "0xOTHER", "Db1", 5, 1_000_000, 1_500_000, 10, 1, 100, serverId: OtherServerId, serverName: OtherServerName);
            await RefreshAsync(connection, hour.AddHours(-170), hour.AddHours(-1), ct);

            /* This server's rows of the hour arrive after the refresh: the rollup holds the hour for the other server only. */
            await PlantAsync(connection, ct, holeHour.AddMinutes(10), "0xHOLE", "Db1", 4, 3_000_000, 3_500_000, 40, 4, 555);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(source, ServerId, 168, 60, ct, topN: 5);
            var hashes = string.Join(", ", rows.Select(r => r.QueryHash).OrderBy(h => h, StringComparer.Ordinal));
            Assert.True(route is null, $"the rollup lacks the hour {holeHour:s} for this server (another server has it) and the read still took the rollup: it returned {hashes}");
            Assert.Equal(3_000m, rows.Single(r => r.QueryHash == "0xHOLE").TotalCpuMs);
            Assert.DoesNotContain(rows, r => r.QueryHash == "0xOTHER");
        });

    /// <summary>
    /// #11213: the rollup lacks an hour that holds raw rows of ANOTHER server, and holds every hour of the ranked server. That is not a hole
    /// for this read: the route keeps the rollup, and the answer is the raw statement's on the same rows (the hash that leads each measure
    /// included). The store-wide check called the other server's missing bucket a hole and sent this read to raw.
    /// </summary>
    [Fact]
    public Task AHourOnlyAnotherServerLacks_KeepsTheHourlyRoute_AndTheRollupAnswersAsRawDoes() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var hour = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
            var otherHour = hour.AddHours(-30);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            await PlantAsync(connection, ct, hour.AddHours(-100).AddMinutes(10), "0xCPU", "Db1", 6, 9_000_000, 2_000_000, 30, 3, 1_000);
            await PlantAsync(connection, ct, hour.AddHours(-60).AddMinutes(10), "0xREADS", "Db1", 3, 2_000_000, 2_500_000, 90_000_000, 3, 2_000);
            await PlantAsync(connection, ct, hour.AddHours(-45).AddMinutes(10), "0xWRITES", "Db2", 2, 1_000_000, 1_500_000, 20, 800_000, 3_000);
            await PlantAsync(connection, ct, hour.AddHours(-31).AddMinutes(10), "0xEXEC", "Db1", 900, 100_000, 150_000, 10, 1, 4_000);
            await PlantAsync(connection, ct, hour.AddHours(-2).AddMinutes(10), "0xTODAY", "Db1", 2, 1_000_000, 1_500_000, 20, 2, 5_000_000);
            await RefreshAsync(connection, hour.AddHours(-170), otherHour, ct);
            await RefreshAsync(connection, otherHour.AddHours(1), hour.AddHours(-1), ct);

            /* The other server's rows of the hour the rollup skipped. */
            await PlantAsync(connection, ct, otherHour.AddMinutes(20), "0xOTHER", "Db1", 5, 1_000_000, 1_500_000, 10, 1, 100, serverId: OtherServerId, serverName: OtherServerName);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(source, ServerId, 168, 60, ct, topN: 2);
            Assert.True(route is not null, $"the rollup lacks the hour {otherHour:s} only for another server and the read left the hourly route");

            var raw = await DarlingFinOpsHighImpactReader.ReadWithRouteAsync(source, ServerId, now.AddHours(-168), now, null, 60, ct, topN: 2);
            Assert.Equal(Rows(raw), Rows(rows));
            Assert.Contains(rows, r => r.QueryHash == "0xCPU" && r.TotalCpuMs == 9_000m);
        });

    /// <summary>
    /// The hourly statement takes the kept set with top-N sorts: its plan has no WindowAgg node. A row number over the whole set sorts
    /// every hash of the window once for each of the six measures.
    /// </summary>
    [Fact]
    public Task TheHourlyStatement_PlansNoWindowOverEveryHash() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantSeedAsync(connection, ct);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);
            var cutoff = At(8, 10, 20);
            var route = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), cutoff);
            Assert.NotNull(route);

            await using var command = new NpgsqlCommand("EXPLAIN (FORMAT JSON) " + DarlingFinOpsHighImpactReader.HighImpactQueriesSqlFor(route), connection);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 2 });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = route.HourlyStartUtc });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = route.HourlyEndUtc });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingFinOpsHighImpactReader.SpanStart(cutoff, Now) });
            var plan = (string)(await command.ExecuteScalarAsync(ct))!;

            var root = JsonDocument.Parse(plan).RootElement;
            var windows = CountNodes(root, "WindowAgg");
            var limits = CountNodes(root, "Limit");
            Assert.True(windows == 0, $"the hourly candidate statement plans {windows} WindowAgg nodes: each one sorts every hash of the window");
            Assert.True(limits >= 6, $"the hourly candidate statement plans {limits} Limit nodes, fewer than the six top-N picks");
        });

    private static int CountNodes(JsonElement element, string nodeType)
    {
        var count = 0;
        if (element.ValueKind == JsonValueKind.Object)
        {
            if (element.TryGetProperty("Node Type", out var type) && type.GetString() == nodeType) { count++; }
            foreach (var property in element.EnumerateObject()) { count += CountNodes(property.Value, nodeType); }
        }
        else if (element.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in element.EnumerateArray()) { count += CountNodes(item, nodeType); }
        }

        return count;
    }

    // ---------------------------------------------------------------- plumbing

    private static async Task PlantSeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        /* 0xCPU leads CPU and holds the second largest grant. Two databases, Db2 with the most CPU. A restart row (interval 0) that no route
           counts, a NULL interval that both count, a sample with no executions and no deltas, and a database that never ran it. */
        await PlantAsync(c, ct, At(9, 3, 10), "0xCPU", "Db1", 10, 500_000, 600_000, 100, 10, 4_096);
        await PlantAsync(c, ct, At(10, 14, 30), "0xCPU", "Db2", 20, 900_000, 1_000_000, 200, 20, 4_096);
        await PlantAsync(c, ct, At(10, 14, 31), "0xCPU", "Db2", 9, 99_999_999, 99_999_999, 9_999, 999, 7_777_777, interval: 0);
        await PlantAsync(c, ct, At(10, 14, 32), "0xCPU", "Db1", 1, 1_000, 1_000, 1, 1, 4_096, interval: null);
        await PlantAsync(c, ct, At(10, 14, 33), "0xCPU", "Db2", 0, 0, 0, 0, 0, 4_096);
        await PlantAsync(c, ct, At(10, 15, 10), "0xCPU", "Db3", 0, 0, 0, 0, 0, 4_096);
        await PlantAsync(c, ct, At(12, 9, 40), "0xCPU", "Db2", 5, 100_000, 120_000, 50, 5, 800_000);

        await PlantAsync(c, ct, At(11, 20, 5), "0xDUR", "Db1", 3, 10_000, 9_000_000, 10, 1, 2_048);

        /* 0xREADS: one row before the off-hour start and inside the on-hour one, one in the partial first hour of the off-hour window. */
        await PlantAsync(c, ct, At(8, 10, 10), "0xREADS", "Db1", 1, 2_000, 3_000, 500_000, 1, 1_024);
        await PlantAsync(c, ct, At(8, 10, 30), "0xREADS", "Db1", 4, 20_000, 30_000, 9_000_000, 2, 1_024);

        /* 0xWRITES runs only after the rollup's ceiling. */
        await PlantAsync(c, ct, At(12, 10, 5), "0xWRITES", "Db1", 2, 5_000, 6_000, 5, 7_000_000, 512);

        await PlantAsync(c, ct, At(11, 8, 15), "0xEXEC", "Db1", 1_000_000, 30_000, 40_000, 30, 3, 256);
        await PlantAsync(c, ct, At(12, 9, 10), "0xEXEC", "Db1", 10, 300, 400, 3, 0, 256);

        /* 0xMEM leads the grant and nothing else. */
        await PlantAsync(c, ct, At(12, 2, 0), "0xMEM", "Db1", 1, 100, 100, 1, 0, 9_000_000);

        /* 0xOLD last ran before the grant span: two plans in its newest collection, the newer plan's grant is the reading. */
        await PlantAsync(c, ct, At(9, 5, 15), "0xOLD", "Db1", 8, 800_000, 850_000, 80, 8, 111, creation: At(1, 0, 0));
        await PlantAsync(c, ct, At(9, 5, 15), "0xOLD", "Db1", 1, 100, 100, 1, 0, 222, creation: At(2, 0, 0));

        foreach (var filler in new[] { "0xF1", "0xF2", "0xF3" })
        {
            await PlantAsync(c, ct, At(11, 12, 0), filler, "Db1", 1, 50, 50, 1, 0, 10);
        }

        /* Never ranked: a hash with no executions at all, a NULL hash, an empty one and the zero one (#13865), in the rolled-up hours and after them. */
        await PlantAsync(c, ct, At(11, 13, 7), "0x0000000000000000", "Db1", 900, 90_000_000, 90_000_000, 900_000, 900_000, 9_000_000);
        await PlantAsync(c, ct, At(12, 10, 6), "0x0000000000000000", "Db1", 900, 90_000_000, 90_000_000, 900_000, 900_000, 9_000_000);
        await PlantAsync(c, ct, At(11, 13, 0), "0xZERO", "Db1", 0, 0, 0, 0, 0, 5);
        await PlantAsync(c, ct, At(11, 13, 5), null, "Db1", 4, 4_000, 4_000, 4, 4, 5);
        await PlantAsync(c, ct, At(11, 13, 6), "", "Db1", 4, 4_000, 4_000, 4, 4, 5);
    }

    private static async Task PlantAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string? hash, string db,
        long exec, long cpuUs, long elapsedUs, long reads, long writes, long? grantKb, int? interval = 60, DateTime? creation = null,
        int serverId = ServerId, string serverName = ServerName)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name,
                query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
                delta_logical_writes, max_grant_kb, sample_interval_seconds, last_execution_time, creation_time)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
            CollectionIdGenerator.Next(), at, serverId, serverName, db, (object?)hash ?? DBNull.Value, exec, cpuUs, elapsedUs, reads, writes,
            (object?)grantKb ?? DBNull.Value,
            (object?)interval ?? DBNull.Value, at, (object?)creation ?? DBNull.Value);
    }

    private static async Task<Row[]> RunRawOracleAsync(NpgsqlConnection connection, DateTime cutoff, int topN, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(RawOracleSql, connection);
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
                Convert.ToInt64(reader.GetValue(5)), Convert.ToInt64(reader.GetValue(6)), Convert.ToDecimal(reader.GetValue(7))));
        }

        return rows.ToArray();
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
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10095 high-impact hourly route tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await PreparedStore.Aggregates.CloneAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        await body(scratch, connection, ct);
    }
}
