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
    private const int ReportWaitMs = 6000;
    private static readonly int[] ReportsOnly = [Reports];
    private static readonly string[] BothDatabases = ["alpha", "beta"];

    private static string Name(int id) => "blocking-scope-" + id;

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

    private static Task SnapshotAsync(NpgsqlConnection connection, int id, DateTime at, string database, int waitMs, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocking_status) VALUES ($1, $2, $3, $4, $2, $5, 82, 90, $6, 'S', 'sleeping')",
            CollectionIdGenerator.Next(), at, id, Name(id), database, waitMs);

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
