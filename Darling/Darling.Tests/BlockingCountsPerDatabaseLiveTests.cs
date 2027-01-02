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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13667: on Azure SQL Database each database numbers its own sessions, so one pair of session ids blocked at one time in two
/// databases is two waits. On every other engine the same rows are one wait. Gated on DARLING_TEST_PG.
/// </summary>
/* #1776 own-store: each case works in its own scratch database. */
[Collection("live-postgres")]
public sealed class BlockingCountsPerDatabaseLiveTests
{
    private const int Reports = 13667_01;
    private const int Snapshots = 13667_02;
    private const int Mixed = 13667_03;
    internal const int Charts = 13667_04;
    private const int ReportWaitMs = 6000;
    private static readonly int[] ReportsOnly = [Reports];
    private static readonly string[] BothDatabases = ["alpha", "beta"];

    internal static string Name(int id) => "blocking-scope-" + id;

    private static async Task WithStoreAsync(int edition, Func<string, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var at = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10)));
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            foreach (var id in new[] { Reports, Snapshots, Mixed })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')",
                    id, Name(id), edition);
            }

            foreach (var database in BothDatabases)
            {
                await ReportAsync(connection, Reports, at, database, ct);
                await SnapshotAsync(connection, Snapshots, at, database, ReportWaitMs, ct);
            }

            /* The report saw one database's pair and the snapshot the other's, in the same minute. The snapshot's wait is twice as long,
               so the longest wait in units of the report's is 2 when both count and 1 when only the report does. */
            await ReportAsync(connection, Mixed, at, "alpha", ct);
            await SnapshotAsync(connection, Mixed, at, "beta", 2 * ReportWaitMs, ct);

            /* The blocking fact needs a watched window: wait samples in it, and one from before it. */
            foreach (var minutes in new[] { -4320, -20, -15, -10, -5, 0, 5 })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms) VALUES ($1, $2, $3, $4, 'CXPACKET', 1, 1, 0)",
                    CollectionIdGenerator.Next(), at.AddMinutes(minutes), Reports, Name(Reports));
            }
        }

        await body(scratch.ConnectionString, at, ct);
    }

    private static Task ReportAsync(NpgsqlConnection connection, int id, DateTime at, string database, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocking_status) VALUES ($1, $2, $3, $4, $2, $5, 82, 90, 6000, 'S', 'sleeping')",
            CollectionIdGenerator.Next(), at, id, Name(id), database);

    private static Task SnapshotAsync(NpgsqlConnection connection, int id, DateTime at, string database, int waitMs, CancellationToken ct, int? blocked = 82, int blocker = 90) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocking_status) VALUES ($1, $2, $3, $4, $2, $5, $7, $8, $6, 'S', 'sleeping')",
            CollectionIdGenerator.Next(), at, id, Name(id), database, waitMs, (object?)blocked ?? DBNull.Value, blocker);

    /// <summary>The first minute of the chart rows, inside the window the tests read.</summary>
    internal static DateTime ChartMinute(DateTime at) => at.AddTicks(-(at.Ticks % TimeSpan.TicksPerMinute)).AddMinutes(-5);

    /// <summary>
    /// alpha has reports (two in minute 1, one in minute 2) and a snapshot row in minute 3. beta has snapshot rows only (minutes 0 and 1),
    /// and so has a row that names no database (minute 0). All rows carry the same two session ids.
    /// </summary>
    internal static Task WithChartsAsync(int edition, Func<string, DateTime, CancellationToken, Task> body) => WithChartsAsync(edition, SeedChartsAsync, body);

    private static async Task WithChartsAsync(
        int edition, Func<NpgsqlConnection, DateTime, CancellationToken, Task> seed, Func<string, DateTime, CancellationToken, Task> body) => await WithStoreAsync(edition, async (cs, at, ct) =>
    {
        await using (var connection = new NpgsqlConnection(cs))
        {
            await connection.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')",
                Charts, Name(Charts), edition);
            await seed(connection, ChartMinute(at), ct);
        }

        await body(cs, at, ct);
    });

    private static async Task SeedChartsAsync(NpgsqlConnection connection, DateTime minute, CancellationToken ct)
    {
        await SnapshotAsync(connection, Charts, minute.AddSeconds(3), "beta", 4000, ct);
        await SnapshotAsync(connection, Charts, minute.AddSeconds(3), "nameless", 4000, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE dmv_blocking_snapshots SET database_name = NULL WHERE server_id = $1 AND database_name = 'nameless'", Charts);
        await ReportAsync(connection, Charts, minute.AddMinutes(1).AddSeconds(1), "alpha", ct);
        await ReportAsync(connection, Charts, minute.AddMinutes(1).AddSeconds(2), "alpha", ct);
        await SnapshotAsync(connection, Charts, minute.AddMinutes(1).AddSeconds(3), "beta", 2 * ReportWaitMs, ct);
        await ReportAsync(connection, Charts, minute.AddMinutes(2).AddSeconds(1), "alpha", ct);
        await SnapshotAsync(connection, Charts, minute.AddMinutes(3).AddSeconds(3), "alpha", 9000, ct);
    }

    /// <summary>
    /// Snapshots only. Minute 0: two samples of session 82 behind three blockers, and session 83 behind one in the first. Minute 1: one
    /// sample of session 82 in two databases. Minute 2: rows that name no blocked session, each id with two blockers.
    /// </summary>
    internal static Task WithSharedWaitsAsync(int edition, Func<string, DateTime, CancellationToken, Task> body) => WithChartsAsync(edition, async (connection, minute, ct) =>
    {
        foreach (var blocker in new[] { 90, 91, 92 })
        {
            await SnapshotAsync(connection, Charts, minute.AddSeconds(3), "beta", 4000, ct, 82, blocker);
            await SnapshotAsync(connection, Charts, minute.AddSeconds(33), "beta", 34000, ct, 82, blocker);
        }

        await SnapshotAsync(connection, Charts, minute.AddSeconds(3), "beta", 1000, ct, 83, 93);
        await SnapshotAsync(connection, Charts, minute.AddSeconds(63), "alpha", 2000, ct);
        await SnapshotAsync(connection, Charts, minute.AddSeconds(63), "beta", 2000, ct);
        foreach (var blocker in new[] { 90, 91 })
        {
            await SnapshotAsync(connection, Charts, minute.AddSeconds(123), "beta", 500, ct, 0, blocker);
            await SnapshotAsync(connection, Charts, minute.AddSeconds(123), "beta", 500, ct, null, blocker);
        }
    }, body);

    /// <summary>minute | sessions.</summary>
    internal static string[] ExpectedSharedTrend(int edition) => ["0|3", edition == 5 ? "1|2" : "1|1", "2|4"];

    /// <summary>minute | sessions | total | longest | average.</summary>
    internal static string[] ExpectedSharedStats(int edition) =>
        ["0|3|39000|34000|13000", edition == 5 ? "1|2|4000|2000|2000" : "1|1|2000|2000|2000", "2|4|2000|500|500"];

    private const string Report = "blocked-process-report";
    private const string Snapshot = "DMV snapshot";
    private const string Both = "blocked-process-report and DMV snapshot";

    /// <summary>minute | rows | source.</summary>
    internal static string[] ExpectedTrend(int edition) => edition == 5
        ? ["0|2|" + Snapshot, "1|3|" + Both, "2|1|" + Report, "3|1|" + Snapshot]
        : ["0|1|" + Snapshot, "1|2|" + Report, "2|1|" + Report, "3|1|" + Snapshot];

    /// <summary>minute | rows | total | longest | average | source.</summary>
    internal static string[] ExpectedStats(int edition) => edition == 5
        ? ["0|2|8000|4000|4000|" + Snapshot, "1|3|24000|12000|8000|" + Both, "2|1|6000|6000|6000|" + Report, "3|1|9000|9000|9000|" + Snapshot]
        : ["0|1|4000|4000|4000|" + Snapshot, "1|2|12000|6000|6000|" + Report, "2|1|6000|6000|6000|" + Report, "3|1|9000|9000|9000|" + Snapshot];

    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task TheServiceCharts_TakeReportsOrSnapshotsPerDatabase(int edition) => await WithChartsAsync(edition, async (cs, at, ct) =>
    {
        await using var postgres = NpgsqlDataSource.Create(cs);
        var start = at.AddMinutes(-20);
        var end = at.AddMinutes(5);
        var minute = ChartMinute(at);

        var trend = await DarlingBlockingTrendReader.GetBlockingTrendAsync(postgres, Charts, start, end, DatabaseFilter.All, ct);
        Assert.Equal(ExpectedTrend(edition), trend.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.Count}|{p.Source}"));

        var stats = await DarlingDataReader.GetBlockingDurationStatsAsync(postgres, Charts, start, end, ct);
        Assert.Equal(ExpectedStats(edition), stats.Select(p =>
            $"{(p.Time - minute).TotalMinutes:0}|{p.EventCount}|{p.TotalDurationMs}|{p.MaxDurationMs}|{p.AvgDurationMs:0.##}|{p.Source}"));

        /* The first minute has snapshots only, so the answer's source is not the first point's. */
        using var trendAnswer = JsonDocument.Parse(await DarlingMcpBlockingTools.GetBlockingTrend(postgres, Name(Charts), 1, end.ToString("o"), DatabaseFilter.All, cancellationToken: ct));
        Assert.Equal(Both, trendAnswer.RootElement.GetProperty("source").GetString());
        Assert.Equal(PerformanceMonitor.Common.BlockingWaits.MixedCountNote(perDatabase: edition == 5), trendAnswer.RootElement.GetProperty("count_note").GetString());

        using var statsAnswer = JsonDocument.Parse(await DarlingMcpDataTools.GetBlockingStats(postgres, Name(Charts), 1, DatabaseFilter.All, end.ToString("o"), cancellationToken: ct));
        Assert.Equal(Both, statsAnswer.RootElement.GetProperty("source").GetString());
        Assert.Equal(PerformanceMonitor.Common.BlockingWaits.MixedCountNote(perDatabase: edition == 5), statsAnswer.RootElement.GetProperty("count_note").GetString());
    });

    /// <summary>#14516, #14539: a window that starts after the reports, and one that ends before them, hold no point the whole window lacks.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task AWiderWindow_HoldsEveryPointOfANarrowerOne(int edition) => await WithChartsAsync(edition, async (cs, at, ct) =>
    {
        await using var postgres = NpgsqlDataSource.Create(cs);
        var minute = ChartMinute(at);
        var wide = await DarlingBlockingTrendReader.GetBlockingTrendAsync(postgres, Charts, minute.AddMinutes(-20), minute.AddMinutes(4), DatabaseFilter.All, ct);
        var wideStats = await DarlingDataReader.GetBlockingDurationStatsAsync(postgres, Charts, minute.AddMinutes(-20), minute.AddMinutes(4), ct);

        foreach (var (from, to) in new[] { (-20, 1), (3, 4) })
        {
            var narrow = Assert.Single(await DarlingBlockingTrendReader.GetBlockingTrendAsync(postgres, Charts, minute.AddMinutes(from), minute.AddMinutes(to), DatabaseFilter.All, ct));
            Assert.Equal(Snapshot, narrow.Source);
            Assert.Contains(narrow, wide);

            var narrowStats = Assert.Single(await DarlingDataReader.GetBlockingDurationStatsAsync(postgres, Charts, minute.AddMinutes(from), minute.AddMinutes(to), ct));
            Assert.Equal(Snapshot, narrowStats.Source);
            Assert.Contains(narrowStats, wideStats);
        }
    });

    /// <summary>A session that waits for several blockers counts once in each snapshot, with its wait once.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task TheServiceCharts_CountAWaitingSessionOncePerSnapshot(int edition) => await WithSharedWaitsAsync(edition, async (cs, at, ct) =>
    {
        await using var postgres = NpgsqlDataSource.Create(cs);
        var minute = ChartMinute(at);

        var trend = await DarlingBlockingTrendReader.GetBlockingTrendAsync(postgres, Charts, at.AddMinutes(-20), at.AddMinutes(5), DatabaseFilter.All, ct);
        var stats = await DarlingDataReader.GetBlockingDurationStatsAsync(postgres, Charts, at.AddMinutes(-20), at.AddMinutes(5), ct);

        Assert.Multiple(
            () => Assert.Equal(ExpectedSharedTrend(edition), trend.Select(p => $"{(p.Time - minute).TotalMinutes:0}|{p.Count}")),
            () => Assert.Equal(ExpectedSharedStats(edition), stats.Select(p =>
                $"{(p.Time - minute).TotalMinutes:0}|{p.EventCount}|{p.TotalDurationMs}|{p.MaxDurationMs}|{p.AvgDurationMs:0.##}")));
    });

    /// <summary>The reports answer the first minute and the snapshots a later one, so both collectors watch the trend.</summary>
    [Fact]
    public async Task AMixedTrend_WasWatchedByTheSnapshotsToo() => await WithChartsAsync(5, async (cs, at, ct) =>
    {
        await using (var connection = new NpgsqlConnection(cs))
        {
            await connection.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM dmv_blocking_snapshots WHERE server_id = $1", Charts);
            await SnapshotAsync(connection, Charts, ChartMinute(at).AddMinutes(3), "beta", 4000, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) SELECT row_number() OVER (), $1, $2, 'dmv_blocking_snapshot', t, 12, 'SUCCESS', 0 FROM generate_series($3::timestamp, $4::timestamp, interval '1 minute') AS t",
                Charts, Name(Charts), DarlingMcpTestData.Naive(ChartMinute(at).AddMinutes(-20)), DarlingMcpTestData.Naive(ChartMinute(at).AddMinutes(4)));
        }

        await using var postgres = NpgsqlDataSource.Create(cs);
        using var answer = JsonDocument.Parse(await DarlingMcpBlockingTools.GetBlockingTrend(
            postgres, Name(Charts), 1, at.AddMinutes(5).ToString("o"), DatabaseFilter.All, cancellationToken: ct));
        Assert.Equal(Both, answer.RootElement.GetProperty("source").GetString());
        Assert.Equal(JsonValueKind.Array, answer.RootElement.GetProperty("watched_ranges").ValueKind);
        Assert.NotEqual(0, answer.RootElement.GetProperty("watched_ranges").GetArrayLength());
    });

    /// <summary>Every read is compared at once, so a failure names each read that is wrong.</summary>
    private static void AssertCounts(long expected, List<(string Read, long Count)> counts) =>
        Assert.Equal(counts.Select(c => c.Read + "=" + expected), counts.Select(c => c.Read + "=" + c.Count));

    [Theory]
    [InlineData(5, 2)]
    [InlineData(3, 1)]
    public async Task TheServiceAndTheAnalysis_CountOnePairInTwoDatabases(int edition, int expected) => await WithStoreAsync(edition, async (cs, at, ct) =>
    {
        await using var postgres = NpgsqlDataSource.Create(cs);
        var start = at.AddMinutes(-20);
        var end = at.AddMinutes(5);
        var counts = new List<(string Read, long Count)>();

        foreach (var id in new[] { Reports, Snapshots })
        {
            counts.Add(("summary " + id, (await DarlingHealthReader.GetServerSummaryAsync(postgres, id, null, null, null, ct)).BlockingCount));
        }

        var fleet = await DarlingFleetReader.GetFleetOverviewAsync(postgres, start, end, end, cancellationToken: ct);
        counts.Add(("fleet reports", fleet.Cards.Single(c => c.ServerId == Reports).BlockingCount));
        counts.Add(("fleet snapshots", fleet.Cards.Single(c => c.ServerId == Snapshots).BlockingCount));

        /* A report in one database and a snapshot in the other: each database has its own source. */
        var mixedCard = fleet.Cards.Single(c => c.ServerId == Mixed);
        counts.Add(("summary mixed", (await DarlingHealthReader.GetServerSummaryAsync(postgres, Mixed, null, null, null, ct)).BlockingCount));
        counts.Add(("summary mixed at a time", (await DarlingHealthReader.GetServerSummaryAsync(postgres, Mixed, end, null, null, ct)).BlockingCount));
        counts.Add(("fleet mixed", mixedCard.BlockingCount));
        counts.Add(("fleet mixed longest wait", (mixedCard.MaxBlockingWaitMs ?? 0) / ReportWaitMs));

        counts.Add(("merged list", (await DarlingBlockingReader.GetRecentBlockedProcessReportsAsync(postgres, Mixed, start, end, 50, ct)).Count));

        await using (var tags = postgres.CreateCommand("SELECT CAST(SUM(blocked_reports) AS bigint) FROM ("
            + QueryTagRollupSql.BlockingReportsSql.Replace(QueryTagRollupSql.EventFloorPlaceholder, QueryTagRollupSql.EventFloorClause, StringComparison.Ordinal) + ") AS t"))
        {
            tags.Parameters.AddWithValue(ReportsOnly);
            tags.Parameters.AddWithValue(start);
            tags.Parameters.AddWithValue(end);
            tags.Parameters.AddWithValue(EventWindowFloor.For(start));
            counts.Add(("query tags", (long)(await tags.ExecuteScalarAsync(ct))!));
        }

        await using (var rcsi = postgres.CreateCommand("SELECT CAST(SUM(wait_count) AS bigint) FROM (" + PgDrillDownCollector.RcsiWaitsSql + ") AS t"))
        {
            rcsi.Parameters.AddWithValue(Reports);
            rcsi.Parameters.AddWithValue(start);
            rcsi.Parameters.AddWithValue(end);
            rcsi.Parameters.AddWithValue(EventWindowFloor.For(start));
            rcsi.Parameters.AddWithValue(BothDatabases);
            counts.Add(("rcsi", (long)(await rcsi.ExecuteScalarAsync(ct))!));
        }

        foreach (var id in new[] { Reports, Snapshots })
        {
            var context = new AnalysisContext
            {
                ServerId = id, ServerName = Name(id), TimeRangeStart = start, TimeRangeEnd = end,
                ServerUtcOffset = TimeSpan.Zero, CancellationToken = ct
            };
            var finding = new AnalysisFinding { RootFactKey = "BLOCKING_EVENTS", StoryPath = "BLOCKING_EVENTS", PathKeys = ["BLOCKING_EVENTS"], Severity = 1.0 };
            await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);
            counts.Add(("top chains " + id, JsonSerializer.SerializeToElement(finding.DrillDown!["top_blocking_chains"]).GetArrayLength()));

            if (id == Reports)
            {
                var fact = (await new PgFactCollector(postgres).CollectFactsAsync(context)).Single(f => f.Key == "BLOCKING_EVENTS");
                counts.Add(("fact waits", (long)fact.Metadata["event_count"]));
                counts.Add(("fact head blockers", (long)fact.Metadata["distinct_head_blockers"]));
            }
        }

        AssertCounts(expected, counts);
    });

    [Theory]
    [InlineData(5, 2)]
    [InlineData(3, 1)]
    public async Task TheActiveQueriesFact_CountsOneSessionIdInTwoDatabases(int edition, int expected) => await WithStoreAsync(edition, async (cs, at, ct) =>
    {
        await using (var connection = new NpgsqlConnection(cs))
        {
            await connection.OpenAsync(ct);
            foreach (var database in BothDatabases)
            {
                /* The row without a session id is no session. */
                foreach (var session in new[] { "57", "57", "NULL" })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, total_elapsed_time_ms, program_name) VALUES ($1, $2, $3, $4, " + session + ", $5, 'SELECT 1', 'running', 1000, 'Orders.Api')",
                        CollectionIdGenerator.Next(), at, Reports, Name(Reports), database);
                }
            }
        }

        await using var postgres = NpgsqlDataSource.Create(cs);
        var context = new AnalysisContext
        {
            ServerId = Reports, ServerName = Name(Reports), TimeRangeStart = at.AddMinutes(-20), TimeRangeEnd = at.AddMinutes(5),
            ServerUtcOffset = TimeSpan.Zero, CancellationToken = ct
        };
        var fact = (await new PgFactCollector(postgres).CollectFactsAsync(context)).Single(f => f.Key == "ACTIVE_QUERIES");

        Assert.Equal(6, (int)fact.Metadata["total_snapshots"]);
        Assert.Equal(expected, (int)fact.Metadata["distinct_sessions"]);
    });

    [Theory]
    [InlineData(5, 2)]
    [InlineData(3, 1)]
    public async Task TheViewer_CountsOnePairInTwoDatabases(int edition, int expected) => await WithStoreAsync(edition, async (cs, at, ct) =>
    {
        await using var viewer = new ViewerDataService(cs);
        var start = at.AddMinutes(-20);
        var end = at.AddMinutes(5);
        var counts = new List<(string Read, long Count)>();
        var cards = (await viewer.GetServerSummariesAsync(
            new[] { Reports, Snapshots, Mixed }.Select(id => new DarlingServer(id, Name(id), Name(id), true, null)).ToList(), DateTime.UtcNow, null, ct)).Cards;

        foreach (var id in new[] { Reports, Snapshots })
        {
            counts.Add(("card " + id, (await viewer.GetServerSummaryAsync(id, Name(id), null, ct)).BlockingCount));
            counts.Add(("fleet card " + id, cards[id].BlockingCount));
            counts.Add(("calendar " + id, (await viewer.GetDailySummaryRangeAsync(id, at.Date, at.Date.AddDays(1), ct)).Sum(r => (long)r.BlockingEvents)));

            var bucket = Assert.Single(await viewer.GetBlockingSlicerDataAsync(id, start, end, cancellationToken: ct));
            counts.Add(("slicer blockers " + id, (long)bucket.TotalElapsed));
            counts.Add(("slicer blocked " + id, (long)bucket.TotalReads));
        }

        counts.Add(("merged list", (await viewer.GetRecentBlockedProcessReportsAsync(Mixed, start, end, cancellationToken: ct)).Count));

        /* A report in one database and a snapshot in the other: each database has its own source. */
        var mixedCard = await viewer.GetServerSummaryAsync(Mixed, Name(Mixed), null, ct);
        counts.Add(("card mixed", mixedCard.BlockingCount));
        counts.Add(("card mixed longest wait", mixedCard.MaxBlockingWaitMs / ReportWaitMs));
        counts.Add(("fleet card mixed", cards[Mixed].BlockingCount));
        counts.Add(("fleet card mixed longest wait", cards[Mixed].MaxBlockingWaitMs / ReportWaitMs));
        counts.Add(("calendar mixed", (await viewer.GetDailySummaryRangeAsync(Mixed, at.Date, at.Date.AddDays(1), ct)).Sum(r => (long)r.BlockingEvents)));

        /* The total holds the three servers, which count the same. */
        counts.Add(("fleet total of three", (await viewer.GetFleetTotalsAsync(start, end, ct)).TotalBlockingEvents / 3));

        AssertCounts(expected, counts);
    });
}
