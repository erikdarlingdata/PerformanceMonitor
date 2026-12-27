/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10153 on a live PostgreSQL store: the Darling alert adapter reads the Wait Pile-up window and the card's requests through its own SQL: this
/// server's successful <c>query_snapshots</c> runs, the waiting requests per collection, trimmed wait type and database (no system session, no
/// monitor session, no request without a wait), and the requests of one collection on the asked waits, longest elapsed first, capped. The counts
/// read takes the collections the judged runs can match and no more. Darling logs a run when it ENDS, so its rows are stored a moment before the
/// run's log time; the read hands back the run's start and the evaluator matches them. The class names no Viewer type, so the Linux build runs it.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each fact mints its own scratch database through ScratchPostgres. */
public sealed class WaitPileupAlertAdapterLiveTests
{
    private const string ServerName = "darling-wait-pileup-e2e";
    private const string OtherServerName = "darling-wait-pileup-e2e-other";
    private const string Clr = "CLR_MANUAL_EVENT";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #10153 Wait Pile-up adapter tests (they mint their own scratch databases).";

    [Fact]
    public async Task TheAdapter_ReadsThisServersRunsAndWaitingRequests_AndTheRequestsOfOneCollection()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);
        var key = ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, OtherServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* Nothing stored: nothing found. */
            var empty = await adapter.GetWaitPileupWindowAsync(key, WaitPileupEvaluator.ReadLookbackMinutes, now, WaitPileupEvaluator.MaxWindowMinutes, ct);
            Assert.Empty(empty.RunTimes);
            Assert.Empty(empty.Counts);

            /* The runs' STARTS. Each run is logged when it ends, 40 seconds later (more than half the 1-minute cadence), with that duration: the read
               hands back the start, so each run still takes its own collection. */
            var runs = Enumerable.Range(0, 5).Select(i => now.AddSeconds(-70).AddMinutes(-i)).ToList();
            foreach (var run in runs)
            {
                await LogAsync(connection, ct, ServerId, "query_snapshots", run.AddSeconds(40), "SUCCESS", durationMs: 40_000);

                /* The rows carry the run's start time. 12 requests on CLR_MANUAL_EVENT, half of them with the trailing space the collector can store. */
                var collected = run;
                for (var s = 0; s < 12; s++)
                {
                    await SnapshotAsync(connection, ct, ServerId, collected, 100 + s, s % 2 == 0 ? Clr : Clr + " ", "BillingService", (s + 1) * 60_000L);
                }

                /* Read as stored; the evaluator leaves lock waits out. */
                await SnapshotAsync(connection, ct, ServerId, collected, 200, "LCK_M_X", "BillingService", 1_000);
                /* Not read: a system session, the monitor's own session, a request that is not waiting. */
                await SnapshotAsync(connection, ct, ServerId, collected, 30, Clr, "BillingService", 1_000);
                await SnapshotAsync(connection, ct, ServerId, collected, 201, Clr, MonitorApplicationNames.Darling, 1_000);
                await SnapshotAsync(connection, ct, ServerId, collected, 202, null, "BillingService", 1_000);
            }

            /* Not runs of this read: a failed run, another collector's run, another server's run. */
            await LogAsync(connection, ct, ServerId, "query_snapshots", now.AddSeconds(-5), "ERROR");
            await LogAsync(connection, ct, ServerId, "wait_stats", now.AddSeconds(-5), "SUCCESS");
            await LogAsync(connection, ct, OtherServerId, "query_snapshots", now.AddSeconds(-5), "SUCCESS");
            await SnapshotAsync(connection, ct, OtherServerId, runs[0], 100, Clr, "BillingService", 1_000);

            var window = await adapter.GetWaitPileupWindowAsync(key, WaitPileupEvaluator.ReadLookbackMinutes, now, WaitPileupEvaluator.MaxWindowMinutes, ct);

            Assert.Equal(runs, window.RunTimes.ToList());
            Assert.All(window.Counts, c => Assert.Contains(c.WaitType, new[] { Clr, "LCK_M_X" }));
            Assert.Equal(5, window.Counts.Count(c => c.WaitType == Clr));
            Assert.All(window.Counts.Where(c => c.WaitType == Clr), c => Assert.Equal(12, c.Requests));
            Assert.All(window.Counts, c => Assert.Equal("Billing", c.DatabaseName));

            var reading = WaitPileupEvaluator.Read(window, now, 5, null)!;
            var finding = Assert.Single(WaitPileupEvaluator.Evaluate(reading, 10, 20));
            Assert.Equal(Clr, finding.WaitType);
            Assert.Equal(12, finding.FewestRequests);
            Assert.Equal(runs[0], reading.NewestCollectionTime);

            var requests = await adapter.GetWaitPileupRequestsAsync(key, reading.NewestCollectionTime!.Value, new[] { Clr }, Array.Empty<string>(), 5, ct);

            Assert.Equal(5, requests.Count);
            Assert.All(requests, r => Assert.Equal(Clr, r.WaitType));
            Assert.Equal(new[] { 720_000L, 660_000L, 600_000L, 540_000L, 480_000L }, requests.Select(r => r.ElapsedMs).ToArray());
            Assert.All(requests, r => Assert.Equal("app_user", r.LoginName));
            Assert.All(requests, r => Assert.Equal("0xAA", r.QueryHash));
            Assert.All(requests, r => Assert.Equal("EXEC dbo.usp_Calc", r.QueryText));

            Assert.Empty(await adapter.GetWaitPileupRequestsAsync(key, reading.NewestCollectionTime.Value, Array.Empty<string>(), Array.Empty<string>(), 5, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheCardDetail_ListsTheCountedRequests_WhenLongerRequestsFromAnExcludedDatabaseFillTheCap()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);
        var key = ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var collected = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* #10752: 500 longer requests on the wait from a database the alert excludes, and 12 counted ones from Billing. */
            for (var s = 0; s < WaitPileupEvaluator.DetailMaxRows; s++)
            {
                await SnapshotAsync(connection, ct, ServerId, collected, 1000 + s, Clr, "BillingService", 2_000_000L + s, "Reporting");
            }

            for (var s = 0; s < 12; s++)
            {
                await SnapshotAsync(connection, ct, ServerId, collected, 100 + s, Clr, "BillingService", (s + 1) * 60_000L);
            }

            var excluded = new[] { "Reporting" };
            var requests = await adapter.GetWaitPileupRequestsAsync(key, collected, new[] { Clr }, excluded, WaitPileupEvaluator.DetailMaxRows, ct);
            var detail = WaitPileupEvaluator.BuildDetail(Clr, requests, excluded);

            Assert.NotNull(detail);
            Assert.Equal(12, detail!.Requests);
            Assert.Equal(("Billing", 12), detail.TopDatabases.Single());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheCardDetail_GivesEachFiringWaitTypeItsOwnCap()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);
        var key = ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var collected = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* #10752: one wait type holds 500 longer requests, the other 12 shorter ones. One shared cap left the second with no lists. */
            for (var s = 0; s < WaitPileupEvaluator.DetailMaxRows; s++)
            {
                await SnapshotAsync(connection, ct, ServerId, collected, 1000 + s, Clr, "BillingService", 2_000_000L + s);
            }

            for (var s = 0; s < 12; s++)
            {
                await SnapshotAsync(connection, ct, ServerId, collected, 100 + s, "PAGEIOLATCH_SH", "BillingService", (s + 1) * 1_000L);
            }

            var requests = await adapter.GetWaitPileupRequestsAsync(key, collected, new[] { Clr, "PAGEIOLATCH_SH" }, Array.Empty<string>(), WaitPileupEvaluator.DetailMaxRows, ct);

            Assert.Equal(WaitPileupEvaluator.DetailMaxRows, WaitPileupEvaluator.BuildDetail(Clr, requests, null)!.Requests);
            Assert.Equal(12, WaitPileupEvaluator.BuildDetail("PAGEIOLATCH_SH", requests, null)?.Requests);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#13775: an older capture gives the card only the counted wait type and database pairs, ahead of the cap.</summary>
    [Fact]
    public async Task TheCaptureRead_TakesOnlyItsPairs_WhenAnotherDatabaseFillsTheCap()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var collected = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            for (var s = 0; s < 5; s++)
            {
                await SnapshotAsync(connection, ct, ServerId, collected, 1000 + s, Clr, "BillingService", 2_000_000L + s, "Crm");
                await SnapshotAsync(connection, ct, ServerId, collected, 200 + s, "PAGEIOLATCH_SH", "BillingService", 1_000);
            }

            for (var s = 0; s < 3; s++)
            {
                await SnapshotAsync(connection, ct, ServerId, collected, 100 + s, Clr, "BillingService", 60_000);
            }

            var requests = await adapter.GetWaitPileupCaptureRequestsAsync(
                ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture), collected,
                [new WaitPileupPair(Clr, "Billing"), new WaitPileupPair("PAGEIOLATCH_SH", "Crm")], 4, ct);

            Assert.Equal(3, requests.Count);
            Assert.All(requests, r => Assert.Equal((Clr, "Billing"), (r.WaitType, r.DatabaseName)));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheCountsRead_TakesTheJudgedRunsRows_EvenStoredBeforeTheFloor_AndNoMore()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);
        var key = ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var floor = now.AddMinutes(-WaitPileupEvaluator.ReadLookbackMinutes);

            /* 60 runs a minute apart, the oldest starting half a second after the 60-minute floor. Each is logged 40 seconds after its start with that
               duration, and its rows carry a stamp 1 second before the start the log hands back (duration_ms leaves out the time before the fetch),
               so the oldest run's rows sit half a second before the floor. Every run holds 12 requests on CLR_MANUAL_EVENT. */
            var starts = Enumerable.Range(0, 60).Select(k => floor.AddSeconds(0.5).AddMinutes(k)).ToList();
            foreach (var start in starts)
            {
                await LogAsync(connection, ct, ServerId, "query_snapshots", start.AddSeconds(40), "SUCCESS", durationMs: 40_000);
                for (var s = 0; s < 12; s++)
                {
                    await SnapshotAsync(connection, ct, ServerId, start.AddSeconds(-1), 100 + s, Clr, "BillingService", 60_000);
                }
            }

            /* A slow run that started before the floor and was logged after it: not a run of the lookback. */
            var straddler = starts[0].AddMinutes(-1);
            await LogAsync(connection, ct, ServerId, "query_snapshots", floor.AddSeconds(0.5), "SUCCESS", durationMs: 60_000);
            for (var s = 0; s < 12; s++)
            {
                await SnapshotAsync(connection, ct, ServerId, straddler.AddSeconds(-1), 100 + s, Clr, "BillingService", 60_000);
            }

            /* The 60-minute window judges every run, the oldest included: its rows are read, so it holds the bar and nothing reads as cleared. */
            var hour = await adapter.GetWaitPileupWindowAsync(key, WaitPileupEvaluator.ReadLookbackMinutes, now, 60, ct);
            Assert.Equal(starts.OrderByDescending(t => t).ToList(), hour.RunTimes.ToList());
            Assert.Equal(60, hour.Counts.Select(c => c.CollectionTime).Distinct().Count());
            var hourReading = WaitPileupEvaluator.Read(hour, now, 60, null)!;
            Assert.Equal(60, hourReading.RunCount);
            var held = Assert.Single(WaitPileupEvaluator.Evaluate(hourReading, 10, 20));
            Assert.Equal(12, held.FewestRequests);

            /* The 5-minute window judges the newest 5 runs: only their collections are read, though the runs still cover the lookback. */
            var five = await adapter.GetWaitPileupWindowAsync(key, WaitPileupEvaluator.ReadLookbackMinutes, now, 5, ct);
            Assert.Equal(60, five.RunTimes.Count);
            Assert.Equal(
                starts.Skip(55).Select(t => t.AddSeconds(-1)).OrderBy(t => t).ToList(),
                five.Counts.Select(c => c.CollectionTime).Distinct().OrderBy(t => t).ToList());
            var fiveReading = WaitPileupEvaluator.Read(five, now, 5, null)!;
            Assert.Equal(5, fiveReading.RunCount);
            Assert.Equal(12, Assert.Single(WaitPileupEvaluator.Evaluate(fiveReading, 10, 20)).FewestRequests);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#13698: the newest run and one before it did not read the busy database of an Azure SQL Database server. The read hands the
    /// evaluator that record and the older capture it needs.</summary>
    [Fact]
    public async Task ARunThatDidNotReadTheBusyDatabase_KeepsItsPileup()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var adapter = new DarlingAlertReadAdapter(dataSource);
        var serverId = ServerIdHelper.GetDeterministicHashCode("darling-wait-pileup-partial-13698");

        var bodySucceeded = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            for (var i = 5; i >= 0; i--)
            {
                /* Finer than the store keeps, as a collector's clock is. */
                var run = now.AddSeconds(-70).AddMinutes(-i).AddTicks(7);
                var missed = i is 0 or 2;
                for (var s = 0; s < 12 && !missed; s++)
                {
                    await SnapshotAsync(connection, ct, serverId, run, 100 + s, Clr, "BillingService", 60_000);
                }

                SnapshotPassReach.Shared.PassEnded(serverId, ["Billing", "Crm"], missed ? ["Crm"] : ["Billing", "Crm"], run, storedRows: !missed);
                await LogAsync(connection, ct, serverId, "query_snapshots", run.AddSeconds(40), "SUCCESS", durationMs: 40_000);
            }

            /* The window judges three runs, and two of them did not read Billing. */
            var window = await adapter.GetWaitPileupWindowAsync(
                serverId.ToString(System.Globalization.CultureInfo.InvariantCulture), WaitPileupEvaluator.ReadLookbackMinutes, now, 3, ct);
            var finding = Assert.Single(WaitPileupEvaluator.Evaluate(WaitPileupEvaluator.Read(window, now, 3, null), 10, 20));
            Assert.Equal(12, finding.FewestRequests);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task LogAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string collector, DateTime at, string status, int durationMs = 12) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, $6, $7, 0)",
            CollectionIdGenerator.Next(), serverId, serverId == ServerId ? ServerName : OtherServerName, collector, DarlingMcpTestData.Naive(at), durationMs, status);

    private static Task SnapshotAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, DateTime at, int session, string? wait, string program, long elapsedMs, string database = "Billing") =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, elapsed_time_formatted, query_text, status, blocking_session_id, wait_type, wait_time_ms, cpu_time_ms, total_elapsed_time_ms, reads, writes, logical_reads, granted_query_memory_gb, transaction_isolation_level, dop, parallel_worker_count, login_name, host_name, program_name, open_transaction_count, request_id, query_hash)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, serverId == ServerId ? ServerName : OtherServerName, session, database, "00 00:10:00.000",
            "EXEC dbo.usp_Calc", "suspended", 0, (object?)wait ?? DBNull.Value, 1_000L,
            10L, elapsedMs, 0L, 0L, 0L, 0m, "Read Committed", 1, 0, "app_user", "APP01", program, 0, 0, "0xAA");
}
