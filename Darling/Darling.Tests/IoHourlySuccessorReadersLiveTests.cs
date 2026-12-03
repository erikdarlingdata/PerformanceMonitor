/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch database, because it materializes continuous aggregates (and drops one),
   which no other class sharing the store may see. */
/// <summary>
/// #10226, live: the readers that take the io hourly (<c>query_stats_io_hourly</c>, <c>procedure_stats_io_hourly</c>) in place of the interval hourly where it alone
/// serves the window. The oracle seed is <see cref="IoRollupOracleSeed"/> (a NULL-reads group, a reads tie, two sql_handles under one query_hash, two databases, a
/// zero-interval row the rollups drop and a NULL-interval row they keep). Raw rows before the survivor's hour are deleted, so the window can only be answered by a
/// rollup, and every read goes through a FRESH data source because coverage is cached per data source.
///
/// <para>Two kinds of test. The equality tests read the same window with the io hourly present (so the reader names it) and again after the io hourly is dropped
/// (so the reader names the interval hourly), and the pages, ceilings and notices are the same. The routing tests refresh the io hourly one hour short of the
/// interval hourly, so the io hourly's ceiling and its rows differ from the interval hourly's, and the read shows which relation it walked.</para>
/// </summary>
public sealed class IoHourlySuccessorReadersLiveTests
{
    private const int ServerId = -1022602;
    private const string ServerName = "a10226-successor-readers";
    private const int Top = 10;

    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = WindowStart.AddHours(IoRollupOracleSeed.Hours + 1);
    private static readonly DateTime SurvivorAt = WindowStart.AddHours(IoRollupOracleSeed.Hours).AddMinutes(30);

    /// <summary>A window start below the first bucket of both the interval hourly and the io hourly.</summary>
    private static readonly DateTime BeforeBothFloors = WindowStart.AddHours(-6);

    private static readonly TopRanking[] Rankings = [TopRanking.Cpu, TopRanking.Duration, TopRanking.Executions];

    private sealed record Total(string Db, string Name, long Executions, long CpuUs, long ElapsedUs);

    private static Total[] Totals(IEnumerable<DarlingDataReader.TopQueryRow> rows) =>
        rows.Select(r => new Total(r.DatabaseName, r.QueryHash, r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs)).ToArray();

    private static Total[] Totals(IEnumerable<DarlingDataReader.TopProcedureRow> rows) =>
        rows.Select(r => new Total(r.DatabaseName, r.ObjectName, r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs)).ToArray();

    /* ─────────────────────────── the ranked top reads ─────────────────────────── */

    [Fact]
    public Task TopQueries_StartingBeforeBothFloors_ReturnTheSamePageFromTheIoHourlyAsFromTheIntervalHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = new Dictionary<TopRanking, DarlingDataReader.TopQueriesReadResult>();
            foreach (var ranking in Rankings)
            {
                viaIo[ranking] = await ReadQueriesAsync(scratch, ranking, ct);
            }

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            foreach (var ranking in Rankings)
            {
                var label = TopRankings.WireName(ranking);
                var viaInterval = await ReadQueriesAsync(scratch, ranking, ct);
                var io = viaIo[ranking];

                Assert.Equal(RetentionTier.Hourly, io.Tier);
                Assert.Equal(RetentionTier.Hourly, viaInterval.Tier);
                Assert.False(io.IoRoute, $"{label}: the io hourly serves the interval columns here, it is not the io route");
                Assert.True(viaInterval.Rows.Count >= 5, $"{label}: the seed should rank at least five groups, or the comparison proves nothing");
                Assert.Equal(Totals(viaInterval.Rows), Totals(io.Rows));
                Assert.Equal(viaInterval.HourlyFirstBucket, io.HourlyFirstBucket);
                Assert.Equal(viaInterval.HourlyCeiling, io.HourlyCeiling);
                Assert.Equal(viaInterval.RetentionNotice, io.RetentionNotice);
            }
        });

    [Fact]
    public Task TopQueries_WhereTheIoHourlyIsAnHourShortOfTheIntervalHourly_AnswerFromTheIntervalHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);

            /* The io hourly stops before the survivor's hour and the interval hourly holds it: the io hourly's ceiling is in an earlier hour than the interval hourly's,
               so the read names the interval hourly and ends where the interval route ends. */
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var lagging = await ReadQueriesAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(RetentionTier.Hourly, lagging.Tier);
            Assert.Contains(lagging.Rows, r => r.QueryHash == "0xQSURV");
            Assert.NotNull(lagging.HourlyCeiling);

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadQueriesAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(Totals(viaInterval.Rows), Totals(lagging.Rows));
            Assert.Equal(viaInterval.HourlyFirstBucket, lagging.HourlyFirstBucket);
            Assert.Equal(viaInterval.HourlyCeiling, lagging.HourlyCeiling);
        });

    [Fact]
    public Task TopQueries_WhereTheIoHourlyHoldsHoursTheIntervalHourlyDoesNot_TheHourlyArmEndsWhereTheIoHourlyEnds() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);

            /* The io hourly holds every seeded hour and the interval hourly only the first two, and the raw rows of the hours between are purged: the hourly arm reads
               the relation it names, so it ends at that relation's ceiling. An end bound from the legacy hourly's ceiling cuts the hours only the io hourly holds. */
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowStart.AddHours(2), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var coverage = await MeasureCoverageAsync(scratch, ct);
            var ioCeiling = coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView);
            var intervalCeiling = coverage.CeilingOf(TimescaleSupport.QueryStatsIntervalHourlyView);
            Assert.NotNull(ioCeiling);
            Assert.NotNull(intervalCeiling);
            Assert.True(ioCeiling.Value > intervalCeiling.Value);

            var read = await ReadQueriesAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(RetentionTier.Hourly, read.Tier);
            Assert.Contains(read.Rows, r => r.QueryHash == "0xQSURV");
            Assert.NotNull(read.HourlyCeiling);
            Assert.Equal(ioCeiling.Value, read.HourlyCeiling.Value);
        });

    /// <summary>The oracle seed's group A holds two sql_handles under one query_hash, three executions each, in every seeded hour.</summary>
    private const long FirstHourExecutionsOfGroupA = 6;

    [Fact]
    public Task TopQueries_WhereOnlyTheIoHourlyHoldsTheFirstHour_TheNonIoArmReadsTheIoHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshWithOnlyTheIoHourlyHoldingTheFirstHourAsync(
                connection, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            /* A CPU ranking is not the io route, so the read is the non-io arm: the io hourly answers it, and its first bucket and totals show it. */
            var viaIo = await ReadQueriesAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(RetentionTier.Hourly, viaIo.Tier);
            Assert.False(viaIo.IoRoute);
            Assert.Equal(WindowStart, viaIo.HourlyFirstBucket);
            var groupA = Assert.Single(viaIo.Rows, r => r.QueryHash == "0xQHA");

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadQueriesAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(WindowStart.AddHours(1), viaInterval.HourlyFirstBucket);
            Assert.Equal(groupA.TotalExecutions - FirstHourExecutionsOfGroupA, Assert.Single(viaInterval.Rows, r => r.QueryHash == "0xQHA").TotalExecutions);
        });

    [Fact]
    public Task TopProcedures_StartingBeforeBothFloors_ReturnTheSamePageFromTheIoHourlyAsFromTheIntervalHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantProceduresAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.procedure_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = new Dictionary<TopRanking, DarlingDataReader.TopProceduresReadResult>();
            foreach (var ranking in Rankings)
            {
                viaIo[ranking] = await ReadProceduresAsync(scratch, ranking, ct);
            }

            await DropViewAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct);

            foreach (var ranking in Rankings)
            {
                var label = TopRankings.WireName(ranking);
                var viaInterval = await ReadProceduresAsync(scratch, ranking, ct);
                var io = viaIo[ranking];

                Assert.Equal(RetentionTier.Hourly, io.Tier);
                Assert.Equal(RetentionTier.Hourly, viaInterval.Tier);
                Assert.False(io.IoRoute, $"{label}: the io hourly serves the interval columns here, it is not the io route");
                Assert.True(viaInterval.Rows.Count >= 5, $"{label}: the seed should rank at least five groups, or the comparison proves nothing");
                Assert.Equal(Totals(viaInterval.Rows), Totals(io.Rows));
                Assert.Equal(viaInterval.HourlyFirstBucket, io.HourlyFirstBucket);
                Assert.Equal(viaInterval.HourlyCeiling, io.HourlyCeiling);
                Assert.Equal(viaInterval.RetentionNotice, io.RetentionNotice);
            }
        });

    [Fact]
    public Task TopProcedures_WhereTheIoHourlyIsAnHourShortOfTheIntervalHourly_AnswerFromTheIntervalHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantProceduresAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, WindowStart, WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);
            await PurgeRawBeforeAsync(connection, "collect.procedure_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var lagging = await ReadProceduresAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(RetentionTier.Hourly, lagging.Tier);
            Assert.Contains(lagging.Rows, r => r.ObjectName == "usp_QSURV");
            Assert.NotNull(lagging.HourlyCeiling);

            await DropViewAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct);

            var viaInterval = await ReadProceduresAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(Totals(viaInterval.Rows), Totals(lagging.Rows));
            Assert.Equal(viaInterval.HourlyFirstBucket, lagging.HourlyFirstBucket);
            Assert.Equal(viaInterval.HourlyCeiling, lagging.HourlyCeiling);
        });

    [Fact]
    public Task TopProcedures_WhereTheIoHourlyHoldsHoursTheIntervalHourlyDoesNot_TheHourlyArmEndsWhereTheIoHourlyEnds() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantProceduresAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, WindowStart, WindowStart.AddHours(2), ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.procedure_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var coverage = await MeasureCoverageAsync(scratch, ct);
            var ioCeiling = coverage.CeilingOf(TimescaleSupport.ProcedureStatsIoHourlyView);
            var intervalCeiling = coverage.CeilingOf(TimescaleSupport.ProcedureStatsIntervalHourlyView);
            Assert.NotNull(ioCeiling);
            Assert.NotNull(intervalCeiling);
            Assert.True(ioCeiling.Value > intervalCeiling.Value);

            var read = await ReadProceduresAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(RetentionTier.Hourly, read.Tier);
            Assert.Contains(read.Rows, r => r.ObjectName == "usp_QSURV");
            Assert.NotNull(read.HourlyCeiling);
            Assert.Equal(ioCeiling.Value, read.HourlyCeiling.Value);
        });

    [Fact]
    public Task TopProcedures_WhereOnlyTheIoHourlyHoldsTheFirstHour_TheNonIoArmReadsTheIoHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantProceduresAsync(connection, ct);
            await RefreshWithOnlyTheIoHourlyHoldingTheFirstHourAsync(
                connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView, ct);
            await PurgeRawBeforeAsync(connection, "collect.procedure_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = await ReadProceduresAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(RetentionTier.Hourly, viaIo.Tier);
            Assert.False(viaIo.IoRoute);
            Assert.Equal(WindowStart, viaIo.HourlyFirstBucket);
            var groupA = Assert.Single(viaIo.Rows, r => r.ObjectName == "usp_A");

            await DropViewAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct);

            var viaInterval = await ReadProceduresAsync(scratch, TopRanking.Cpu, ct);
            Assert.Equal(WindowStart.AddHours(1), viaInterval.HourlyFirstBucket);
            Assert.Equal(groupA.TotalExecutions - FirstHourExecutionsOfGroupA, Assert.Single(viaInterval.Rows, r => r.ObjectName == "usp_A").TotalExecutions);
        });

    /* ─────────────────────────── the io hourly's sample-count child ─────────────────────────── */

    [Fact]
    public Task TheIoChildFloor_IsAbsentWhileTheChildIsCold_AndIsTheChildsFirstHourOnceItHoldsRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            var ioView = TimescaleSupport.QueryStatsIoHourlyView;
            var child = IoHourlySampleCounts.QueryStatsView;

            /* The rung creates the child with no data and its policy fills only the last day: the io hourly has materialized and the child holds no hour. */
            var cold = await MeasureCoverageAsync(scratch, ct);
            Assert.Equal(WindowStart, cold.FloorOf(ioView));
            Assert.DoesNotContain(child, cold.IoChildFloors.Keys);
            Assert.False(cold.IoChildCovers(ioView, WindowStart));

            /* A child that starts two hours after the io hourly covers a window from its own first hour and not one that starts earlier. */
            await RefreshAsync(connection, child, WindowStart.AddHours(2), WindowEnd.AddHours(1), ct);
            var late = await MeasureCoverageAsync(scratch, ct);
            Assert.Equal(WindowStart.AddHours(2), late.IoChildFloors[child]);
            Assert.False(late.IoChildCovers(ioView, WindowStart));
            Assert.True(late.IoChildCovers(ioView, WindowStart.AddHours(2)));

            await RefreshAsync(connection, child, WindowStart, WindowEnd.AddHours(1), ct);
            var warm = await MeasureCoverageAsync(scratch, ct);
            Assert.Equal(WindowStart, warm.IoChildFloors[child]);
            Assert.True(warm.IoChildCovers(ioView, WindowStart));
        });

    /* ─────────────────────────── the Daily Summary range read ─────────────────────────── */

    [Fact]
    public Task DailySummary_HourlyTier_ReadsTheIoHourly_AndEqualsTheIntervalHourlysAnswer() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);

            await AssertDailySummaryReadsIoAsync(scratch, connection, WindowStart.Date.AddDays(-1), WindowStart.Date.AddDays(1), stitched: false, ct);
        });

    [Fact]
    public Task DailySummary_StitchedHourlyTier_KeepsTheIntervalHourlyToItsCeilingHour_AndEqualsTheIntervalHourlysAnswer() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            /* The legacy hourly holds the first day and the interval pair and the io hourly the second, so the window that starts on the first day stitches at the second's midnight. */
            var firstDay = WindowStart.Date.AddDays(-1);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, firstDay);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsHourlyView, firstDay, WindowStart, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);

            await AssertDailySummaryReadsIoAsync(scratch, connection, firstDay, WindowStart.Date.AddDays(1), stitched: true, ct);
        });

    /// <summary>
    /// The statement the Daily Summary routes with the io hourly present names it, and its answer over [start, end) equals the statement routed without the io hourly, row for row,
    /// EXCEPT both ways. Where the interval hourly alone serves the window, the plan reads the io hourly's chunks and none of the interval hourly's. Where the window starts below
    /// both floors and the io hourly reaches as far back as the interval hourly, the statement reads the legacy hourly, the interval hourly to its ceiling's hour and the io hourly
    /// from it, as the grid does, so the plan reads the interval hourly's chunks.
    /// </summary>
    private static async Task AssertDailySummaryReadsIoAsync(
        ScratchPostgres scratch, NpgsqlConnection connection, DateTime start, DateTime end, bool stitched, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        Assert.True(rollups.QueryGrainIoHourly);
        var withIo = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        var withoutIo = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups with { QueryGrainIoHourly = false, ProcedureGrainIoHourly = false }, ct);
        Assert.Equal(stitched, withIo.StitchFloor(TimescaleSupport.QueryStatsHourlyView, RollupCoverage.StitchTier.Hourly, start) is not null);

        var ioSql = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, withIo, start);
        var intervalSql = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, withoutIo, start);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", ioSql, StringComparison.Ordinal);
        if (stitched)
        {
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", ioSql, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", ioSql, StringComparison.Ordinal);
        }
        Assert.DoesNotContain($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", intervalSql, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", intervalSql, StringComparison.Ordinal);

        var rows = await AssertSameAsync(connection, intervalSql, ioSql, start, end, ct);
        Assert.True(rows >= (stitched ? 2 : 1), $"the window holds a row per seeded day, got {rows}");

        var ioChunks = await ChunkNamesAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
        var intervalChunks = await ChunkNamesAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, ct);
        Assert.NotEmpty(ioChunks);
        Assert.NotEmpty(intervalChunks);
        var plan = await ExplainAsync(connection, ioSql, start, end, ct);
        if (stitched)
        {
            Assert.True(ExplainBuffers.RowsReadAtLeast(plan, intervalChunks) > 0, "the statement reads the interval hourly's chunks below its ceiling hour");
            return;
        }
        Assert.True(ExplainBuffers.RowsReadAtLeast(plan, ioChunks) > 0, "the statement reads the io hourly's chunks");
        Assert.Equal(0L, ExplainBuffers.RowsReadAtMost(plan, intervalChunks));
    }

    /* ─────────────────────────── the io dailies under the Daily Summary ─────────────────────────── */

    [Fact]
    public Task DailySummary_DailyTier_ReadsTheIoDaily_AndEqualsTheIntervalDailysAnswer() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var day = await PlantAndRefreshBothFamiliesAsync(connection, ct);
            await AssertDailySummaryReadsIoDailyAsync(scratch, connection, RetentionTier.Daily, day, day.AddDays(1), ct);
        });

    [Fact]
    public Task DailySummary_HourlyTier_CountsClosedDaysFromTheIoDaily_AndEqualsTheIntervalDailysAnswer() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var day = await PlantAndRefreshBothFamiliesAsync(connection, ct);
            await AssertDailySummaryReadsIoDailyAsync(scratch, connection, RetentionTier.Hourly, day, day.AddDays(1), ct);
        });

    /// <summary>Plants the seed's day and refreshes both hourlies and both dailies over it, so the interval and io families hold the same day. Returns that day.</summary>
    private static async Task<DateTime> PlantAndRefreshBothFamiliesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var day = WindowStart.Date;
        await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, day, day.AddDays(1), ct);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, day, day.AddDays(1), ct);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, day, day.AddDays(1), ct);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsIoDailyView, day, day.AddDays(1), ct);
        Assert.True(await CountAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIoDailyView}", ct) > 0, "the io daily holds the seeded day");
        return day;
    }

    /// <summary>
    /// The statement the Daily Summary routes with the io daily present names it where the interval daily would serve, and none of the interval daily, and its answer
    /// over [start, end) equals the statement routed without the io daily, row for row, EXCEPT both ways. The plan reads the io daily's chunks and none of the interval daily's.
    /// </summary>
    private static async Task AssertDailySummaryReadsIoDailyAsync(
        ScratchPostgres scratch, NpgsqlConnection connection, RetentionTier tier, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        Assert.True(rollups.QueryGrainIoDaily);
        var withIo = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        var withoutIo = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups with { QueryGrainIoDaily = false, ProcedureGrainIoDaily = false }, ct);

        var ioSql = DailySummarySql.RangeSqlFor(tier, withIo, start);
        var intervalSql = DailySummarySql.RangeSqlFor(tier, withoutIo, start);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoDailyView}", ioSql, StringComparison.Ordinal);
        Assert.DoesNotContain($"collect.{TimescaleSupport.QueryStatsIntervalDailyView}", ioSql, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalDailyView}", intervalSql, StringComparison.Ordinal);

        var rows = await AssertSameAsync(connection, intervalSql, ioSql, start, end, ct);
        Assert.True(rows >= 1, $"the window holds a row for the seeded day, got {rows}");

        var ioChunks = await ChunkNamesAsync(connection, TimescaleSupport.QueryStatsIoDailyView, ct);
        var intervalChunks = await ChunkNamesAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, ct);
        Assert.NotEmpty(ioChunks);
        Assert.NotEmpty(intervalChunks);
        var plan = await ExplainAsync(connection, ioSql, start, end, ct);
        Assert.True(ExplainBuffers.RowsReadAtLeast(plan, ioChunks) > 0, "the statement reads the io daily's chunks");
        Assert.Equal(0L, ExplainBuffers.RowsReadAtMost(plan, intervalChunks));
    }

    /* ─────────────────────────── the heat map and the duration trend ─────────────────────────── */

    [Fact]
    public Task Heatmap_StartingBeforeBothFloors_PlansTheIoHourly_AndTheCellsEqualTheIntervalHourlys() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = await ReadHeatmapAsync(scratch, ct);
            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, viaIo.Source);
            Assert.Contains(TimescaleSupport.QueryStatsIoHourlyView, viaIo.Rollup!.HourlyRelation, StringComparison.Ordinal);
            Assert.NotEmpty(viaIo.Rows);

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadHeatmapAsync(scratch, ct);
            Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, viaInterval.Source);
            Assert.Contains(TimescaleSupport.QueryStatsIntervalHourlyView, viaInterval.Rollup!.HourlyRelation, StringComparison.Ordinal);
            Assert.Equal(viaInterval.Rollup.FromUtc, viaIo.Rollup.FromUtc);
            Assert.Equal(viaInterval.Rollup.ToUtc, viaIo.Rollup.ToUtc);
            Assert.Equal(viaInterval.Rows, viaIo.Rows);
        });

    [Fact]
    public Task QueryDurationTrend_StartingBeforeBothFloors_WalksTheIoHourly_AndThePointsEqualTheIntervalHourlys() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = await ReadTrendAsync(scratch, ct);
            Assert.Equal(RetentionTier.Hourly, viaIo.Route.Tier);
            Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, viaIo.Route.HourlyView);
            Assert.NotEmpty(viaIo.Points);

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadTrendAsync(scratch, ct);
            Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, viaInterval.Route.HourlyView);
            Assert.Equal(viaInterval.Route.Tier, viaIo.Route.Tier);
            Assert.Equal(viaInterval.EffectiveStartUtc, viaIo.EffectiveStartUtc);
            Assert.Equal(viaInterval.Truncated, viaIo.Truncated);
            Assert.Equal(viaInterval.Points, viaIo.Points);
        });

    /* ─────────────────────────── the FinOps top consumers ─────────────────────────── */

    /// <summary>The oracle seed's SeedDb1 holds three rows of three executions in every seeded hour (the zero-interval row is in SeedDb2).</summary>
    private const long FirstHourExecutionsOfSeedDb1 = 9;

    [Fact]
    public Task FinOpsTopConsumers_StartingBeforeBothFloors_ReadTheIoHourly_AndEqualTheIntervalHourlysRows() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = await ReadConsumersAsync(scratch, ct);
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView} ", viaIo.Sql, StringComparison.Ordinal);
            Assert.DoesNotContain($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} ", viaIo.Sql, StringComparison.Ordinal);

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadConsumersAsync(scratch, ct);
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} ", viaInterval.Sql, StringComparison.Ordinal);
            Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, viaInterval.Sql, StringComparison.Ordinal);
            Assert.True(viaInterval.Rows.Count >= 3, "the seed holds two oracle databases and the survivor's, or the comparison proves nothing");
            Assert.Equal(viaInterval.Rows, viaIo.Rows);
        });

    [Fact]
    public Task FinOpsTopConsumers_WhereOnlyTheIoHourlyHoldsTheFirstHour_ReadTheIoHourly_WhileItsSampleCountChildIsCold() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshWithOnlyTheIoHourlyHoldingTheFirstHourAsync(
                connection, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            /* The consumers read the interval columns the io hourly carries and never its sample-count child, so a cold child does not keep them off it. */
            var cold = await MeasureCoverageAsync(scratch, ct);
            Assert.DoesNotContain(IoHourlySampleCounts.QueryStatsView, cold.IoChildFloors.Keys);

            var viaIo = await ReadConsumersAsync(scratch, ct);
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView} ", viaIo.Sql, StringComparison.Ordinal);
            var seedDb1 = Assert.Single(viaIo.Rows, r => r.Database == "SeedDb1");

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadConsumersAsync(scratch, ct);
            Assert.Equal(seedDb1.Executions - FirstHourExecutionsOfSeedDb1, Assert.Single(viaInterval.Rows, r => r.Database == "SeedDb1").Executions);
        });

    [Fact]
    public Task FinOpsTopConsumers_WhereTheIoHourlyIsAnHourShortOfTheIntervalHourly_ReadTheIntervalHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            /* The survivor's database is in the interval hourly's last hour alone: the io hourly stops an hour short of it. */
            var lagging = await ReadConsumersAsync(scratch, ct);
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} ", lagging.Sql, StringComparison.Ordinal);
            Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, lagging.Sql, StringComparison.Ordinal);
            Assert.Contains(lagging.Rows, r => r.Database == TopRankingLiveTests.Db);

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadConsumersAsync(scratch, ct);
            Assert.Equal(viaInterval.Rows, lagging.Rows);
        });

    /* ─────────────────────────── the get_query_trend tool ─────────────────────────── */

    private const string TrendQueryHash = "0xQHA";
    private const string TrendDatabase = "SeedDb1";

    [Fact]
    public Task QueryTrendTool_StartingBeforeBothFloors_ReadsTheIoHourly_AndThePointsEqualTheIntervalHourlys() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = await ReadQueryTrendToolAsync(scratch, TrendQueryHash, TrendDatabase, ct);
            Assert.Equal("hourly", viaIo.GetProperty("source").GetString());
            Assert.True(viaIo.GetProperty("trend").GetArrayLength() >= IoRollupOracleSeed.Hours, "one point a seeded hour, or the comparison proves nothing");

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadQueryTrendToolAsync(scratch, TrendQueryHash, TrendDatabase, ct);
            Assert.Equal("hourly", viaInterval.GetProperty("source").GetString());
            Assert.Equal(viaInterval.GetProperty("effective_start").GetString(), viaIo.GetProperty("effective_start").GetString());
            Assert.Equal(viaInterval.GetProperty("trend").GetRawText(), viaIo.GetProperty("trend").GetRawText());
        });

    [Fact]
    public Task QueryTrendTool_WhereOnlyTheIoHourlyHoldsTheFirstHour_ReadsTheIoHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshWithOnlyTheIoHourlyHoldingTheFirstHourAsync(
                connection, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = (await ReadQueryTrendToolAsync(scratch, TrendQueryHash, TrendDatabase, ct)).GetProperty("trend").EnumerateArray().ToArray();
            Assert.StartsWith(Stamp(WindowStart), viaIo[0].GetProperty("collection_time").GetString(), StringComparison.Ordinal);
            Assert.Equal(FirstHourExecutionsOfGroupA, viaIo[0].GetProperty("execution_count").GetInt64());

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = (await ReadQueryTrendToolAsync(scratch, TrendQueryHash, TrendDatabase, ct)).GetProperty("trend").EnumerateArray().ToArray();
            Assert.StartsWith(Stamp(WindowStart.AddHours(1)), viaInterval[0].GetProperty("collection_time").GetString(), StringComparison.Ordinal);
            Assert.Equal(viaIo.Length - 1, viaInterval.Length);
        });

    [Fact]
    public Task QueryTrendTool_WhereTheIoHourlyIsAnHourShortOfTheIntervalHourly_ReadsTheIntervalHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowEnd.AddHours(1), ct);

            /* The survivor's one point is in the interval hourly's last hour, which the io hourly lacks, and no raw row is left to stand in for it. */
            var lagging = await ReadQueryTrendToolAsync(scratch, TopRankingLiveTests.QueryHash("QSURV"), TopRankingLiveTests.Db, ct);
            var point = Assert.Single(lagging.GetProperty("trend").EnumerateArray());
            Assert.Equal(1L, point.GetProperty("execution_count").GetInt64());

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadQueryTrendToolAsync(scratch, TopRankingLiveTests.QueryHash("QSURV"), TopRankingLiveTests.Db, ct);
            Assert.Equal(viaInterval.GetProperty("trend").GetRawText(), lagging.GetProperty("trend").GetRawText());
        });

    /* ─────────────────────────── the get_query_fleet_summary tool ─────────────────────────── */

    [Fact]
    public Task FleetSummaryTool_StartingBeforeBothFloors_ReadsTheIoHourly_AndTheRowEqualsTheIntervalHourlys() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            var viaIo = await ReadFleetSummaryAsync(scratch, TrendQueryHash, ct);
            Assert.Equal("hourly", viaIo.GetProperty("source").GetString());
            var ioRow = FleetRowFor(viaIo, TrendDatabase);
            Assert.True(ioRow.GetProperty("execution_count").GetInt64() > 0, "the seed ran the statement, or the comparison proves nothing");

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = await ReadFleetSummaryAsync(scratch, TrendQueryHash, ct);
            Assert.Equal("hourly", viaInterval.GetProperty("source").GetString());
            Assert.Equal(FleetRowFor(viaInterval, TrendDatabase).GetRawText(), ioRow.GetRawText());
        });

    [Fact]
    public Task FleetSummaryTool_WhereOnlyTheIoHourlyHoldsTheFirstHour_ReadsTheIoHourly_WhileItsSampleCountChildIsCold() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshWithOnlyTheIoHourlyHoldingTheFirstHourAsync(
                connection, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);

            /* The statement reads the interval columns the io hourly carries and never its sample-count child, so a cold child does not keep it off the io hourly. */
            var cold = await MeasureCoverageAsync(scratch, ct);
            Assert.DoesNotContain(IoHourlySampleCounts.QueryStatsView, cold.IoChildFloors.Keys);

            var viaIo = FleetRowFor(await ReadFleetSummaryAsync(scratch, TrendQueryHash, ct), TrendDatabase);
            Assert.StartsWith(Stamp(WindowStart), viaIo.GetProperty("first_hour").GetString(), StringComparison.Ordinal);

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = FleetRowFor(await ReadFleetSummaryAsync(scratch, TrendQueryHash, ct), TrendDatabase);
            Assert.StartsWith(Stamp(WindowStart.AddHours(1)), viaInterval.GetProperty("first_hour").GetString(), StringComparison.Ordinal);
            Assert.Equal(
                viaIo.GetProperty("execution_count").GetInt64() - FirstHourExecutionsOfGroupA,
                viaInterval.GetProperty("execution_count").GetInt64());
        });

    [Fact]
    public Task FleetSummaryTool_WhereTheIoHourlyIsAnHourShortOfTheIntervalHourly_ReadsTheIntervalHourly() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantQueriesAsync(connection, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, WindowStart, WindowEnd.AddHours(1), ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, WindowStart, WindowStart.AddHours(IoRollupOracleSeed.Hours), ct);
            await PurgeRawBeforeAsync(connection, "collect.query_stats", WindowEnd.AddHours(1), ct);

            /* The survivor is in the interval hourly's last hour, which the io hourly lacks, and no raw row is left to stand in for it. */
            var survivor = TopRankingLiveTests.QueryHash("QSURV");
            var lagging = FleetRowFor(await ReadFleetSummaryAsync(scratch, survivor, ct), TopRankingLiveTests.Db);
            Assert.Equal(1L, lagging.GetProperty("execution_count").GetInt64());

            await DropViewAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);

            var viaInterval = FleetRowFor(await ReadFleetSummaryAsync(scratch, survivor, ct), TopRankingLiveTests.Db);
            Assert.Equal(viaInterval.GetRawText(), lagging.GetRawText());
        });

    /* ─────────────────────────── reads ─────────────────────────── */

    private sealed record Consumer(string? Database, decimal CpuTimeMs, long Executions);

    /// <summary>The hourly statement the FinOps top consumers build for a window that starts before both floors, and the rows it returns.</summary>
    private static async Task<(string Sql, IReadOnlyList<Consumer> Rows)> ReadConsumersAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        var sql = DarlingFinOpsDatabaseResourcesReader.TopResourceConsumersSqlFor(RetentionTier.Hourly, coverage, BeforeBothFloors);
        await using var command = source.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(BeforeBothFloors, DateTimeKind.Unspecified) });

        var rows = new List<Consumer>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new Consumer(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? 0m : Convert.ToDecimal(reader.GetValue(1), CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture)));
        }

        return (sql, rows);
    }

    private static string Stamp(DateTime value) => value.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary><c>get_query_trend</c> for 168 hours ending at the window's end, on a fresh data source, in whole-hour points.</summary>
    private static async Task<JsonElement> ReadQueryTrendToolAsync(ScratchPostgres scratch, string queryHash, string database, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var json = await DarlingMcpTrendTools.GetQueryTrend(
            source, queryHash, database, ServerName, 168, Stamp(WindowEnd) + "Z", 60, TrendBudget.Mcp(TrendBuckets.QueryTrendMaxPoints), null, ct);
        var root = JsonDocument.Parse(json).RootElement;
        Assert.False(root.TryGetProperty("error", out _), json);
        Assert.True(root.TryGetProperty("trend", out _), json);
        return root;
    }

    /// <summary><c>get_query_fleet_summary</c> for 168 hours ending at the window's end, on a fresh data source.</summary>
    private static async Task<JsonElement> ReadFleetSummaryAsync(ScratchPostgres scratch, string queryHash, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(source, queryHash, 168, Stamp(WindowEnd) + "Z", 50, null, ct);
        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.TryGetProperty("servers", out _), json);
        return root;
    }

    /// <summary>The plan-cache entry of <paramref name="database"/> in a fleet summary reply.</summary>
    private static JsonElement FleetRowFor(JsonElement reply, string database) =>
        reply.GetProperty("servers").EnumerateArray().Single(r =>
            r.GetProperty("database_name").GetString() == database && r.GetProperty("source").GetString() == "plan_cache");

    private static async Task<DarlingDataReader.TopQueriesReadResult> ReadQueriesAsync(ScratchPostgres scratch, TopRanking ranking, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
            source, ServerId, BeforeBothFloors, WindowEnd, Top, databaseName: null, ranking: ranking, cancellationToken: ct);
    }

    private static async Task<DarlingDataReader.TopProceduresReadResult> ReadProceduresAsync(ScratchPostgres scratch, TopRanking ranking, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(
            source, ServerId, BeforeBothFloors, WindowEnd, Top, databaseName: null, ranking: ranking, cancellationToken: ct);
    }

    private static async Task<DarlingQueryHeatmapReader.HeatmapRead> ReadHeatmapAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        return await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            source, coverage, ServerId, HeatmapMetric.Duration, BeforeBothFloors, WindowEnd, DatabaseFilter.One(null), 60, 5000, 80, ct);
    }

    private static async Task<DarlingTrendReader.DurationTrendResult> ReadTrendAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        var route = DarlingTrendReader.ResolveQueryDurationTrendRoute(BeforeBothFloors, rollups, coverage, null, WindowEnd);
        return await DarlingTrendReader.GetQueryDurationTrendAsync(source, ServerId, BeforeBothFloors, WindowEnd, route, 60, ct);
    }

    /// <summary>The coverage a fresh data source measures: floors, ceilings and the io children's first hours.</summary>
    private static async Task<RollupCoverage> MeasureCoverageAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        return coverage;
    }

    /* ─────────────────────────── seed and store ─────────────────────────── */

    /// <summary>
    /// The interval hourly materializes from the second hour on and the io hourly from the first, both to the same end, so only the io hourly holds the window's first
    /// hour and the relation a read names shows in what it returns.
    /// </summary>
    private static async Task RefreshWithOnlyTheIoHourlyHoldingTheFirstHourAsync(NpgsqlConnection connection, string intervalView, string ioView, CancellationToken ct)
    {
        await RefreshAsync(connection, intervalView, WindowStart.AddHours(1), WindowEnd.AddHours(1), ct);
        await RefreshAsync(connection, ioView, WindowStart, WindowEnd.AddHours(1), ct);
    }

    private static async Task PlantQueriesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
        await TopRankingLiveTests.PlantQueryAsync(connection, ct, "collect.query_stats", ServerId, ServerName, SurvivorAt, "QSURV", 1_000, 1_000, 7, 1);
    }

    private static async Task PlantProceduresAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, WindowStart);
        await TopRankingLiveTests.PlantProcedureAsync(connection, ct, "collect.procedure_stats", ServerId, ServerName, SurvivorAt, "QSURV", 1_000, 1_000, 7, 1);
    }

    private static async Task PurgeRawBeforeAsync(NpgsqlConnection connection, string table, DateTime before, CancellationToken ct)
    {
        await using var purge = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = $1 AND collection_time < $2", connection);
        purge.Parameters.AddWithValue(ServerId);
        purge.Parameters.AddWithValue(before);
        await purge.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropViewAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{view} CASCADE", connection);
        await drop.ExecuteNonQueryAsync(ct);
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>EXCEPT both ways between two statements over [start, end), whole rows; returns the row count.</summary>
    private static async Task<long> AssertSameAsync(NpgsqlConnection connection, string sqlA, string sqlB, DateTime start, DateTime end, CancellationToken ct)
    {
        const string types = "int, timestamp, timestamp, timestamp";
        var args = $"{ServerId}, '{Ts(start)}', '{Ts(end)}', '{Ts(EventWindowFloor.For(start))}'";
        await ExecuteAsync(connection, "DROP TABLE IF EXISTS pg_temp.qs_a", ct);
        await ExecuteAsync(connection, "DROP TABLE IF EXISTS pg_temp.qs_b", ct);
        await ExecuteAsync(connection, "DEALLOCATE ALL", ct);
        await ExecuteAsync(connection, $"PREPARE qs_a_q({types}) AS {sqlA}", ct);
        await ExecuteAsync(connection, $"PREPARE qs_b_q({types}) AS {sqlB}", ct);
        await ExecuteAsync(connection, $"CREATE TEMP TABLE qs_a AS EXECUTE qs_a_q({args})", ct);
        await ExecuteAsync(connection, $"CREATE TEMP TABLE qs_b AS EXECUTE qs_b_q({args})", ct);

        var rows = await CountAsync(connection, "SELECT count(*) FROM qs_a", ct);
        Assert.Equal(rows, await CountAsync(connection, "SELECT count(*) FROM qs_b", ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM (SELECT * FROM qs_a EXCEPT SELECT * FROM qs_b) AS x", ct));
        Assert.Equal(0L, await CountAsync(connection, "SELECT count(*) FROM (SELECT * FROM qs_b EXCEPT SELECT * FROM qs_a) AS x", ct));
        return rows;
    }

    private static async Task<object?> ExplainAsync(NpgsqlConnection connection, string sql, DateTime start, DateTime end, CancellationToken ct)
    {
        await ExecuteAsync(connection, "DEALLOCATE ALL", ct);
        await ExecuteAsync(connection, $"PREPARE qs_rows_q(int, timestamp, timestamp, timestamp) AS {sql}", ct);
        await using var command = new NpgsqlCommand(
            $"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE qs_rows_q({ServerId}, '{Ts(start)}', '{Ts(end)}', '{Ts(EventWindowFloor.For(start))}')", connection)
        { CommandTimeout = 300 };
        return await command.ExecuteScalarAsync(ct);
    }

    /// <summary>The chunk names of <paramref name="view"/>'s materialization hypertable, which the plan's scan nodes carry.</summary>
    private static async Task<HashSet<string>> ChunkNamesAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        var names = new HashSet<string>(StringComparer.Ordinal);
        await using var chunks = new NpgsqlCommand("SELECT chunk_name FROM timescaledb_information.chunks WHERE hypertable_schema = $1 AND hypertable_name = $2", connection);
        chunks.Parameters.AddWithValue(materialization!.Value.Schema);
        chunks.Parameters.AddWithValue(materialization.Value.Name);
        await using var reader = await chunks.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates and this class's server registered, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10226 io hourly reader tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10226 io hourly reader tests need TimescaleDB.");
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
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture);
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
