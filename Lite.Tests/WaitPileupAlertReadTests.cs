/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10153: the DuckDB execution of the Wait Pile-up alert's reads through Lite's own queries. The window read returns this server's successful
/// <c>query_snapshots</c> runs and, per collection, the waiting requests by trimmed wait type and database: no system session, no monitor session,
/// no request without a wait. The requests read returns the rows of exactly one collection on the asked wait types, longest elapsed first, capped.
/// Lite logs a run when it STARTS, so the rows are stored a little after their run; the evaluator matches them.
/// </summary>
public sealed class WaitPileupAlertReadTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 454545;
    private const string ServerName = "WAIT-PILEUP-LITE";
    private const string Clr = "CLR_MANUAL_EVENT";
    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 2_000_000;

    public WaitPileupAlertReadTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    [Fact]
    public async Task TheReads_ReturnThisServersRunsAndWaitingRequests_AndTheEvaluatorFiresOnThem()
    {
        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);

        Assert.Same(WaitPileupWindow.Empty, await service.GetWaitPileupWindowAsync(ServerId, WaitPileupEvaluator.ReadLookbackMinutes, now, 5));

        var runs = Enumerable.Range(0, 5).Select(i => now.AddSeconds(-40).AddMinutes(-i)).ToList();
        foreach (var run in runs)
        {
            await LogAsync(ServerId, "query_snapshots", run, "SUCCESS");

            /* Lite logs the run's start; the rows carry the collector's own stamp a moment later. 12 requests on CLR_MANUAL_EVENT, half of them with the trailing space
               the collector can store. */
            var collected = run.AddSeconds(1);
            for (var s = 0; s < 12; s++)
            {
                await SnapshotAsync(ServerId, collected, 100 + s, s % 2 == 0 ? Clr : Clr + " ", "Billing", "BillingService", (s + 1) * 60_000L);
            }

            /* Read as stored; the evaluator leaves lock waits out. */
            await SnapshotAsync(ServerId, collected, 200, "LCK_M_X", "Billing", "BillingService", 1_000);
            /* Not read: a system session, the monitor's own session, a request that is not waiting. */
            await SnapshotAsync(ServerId, collected, 30, Clr, "Billing", "BillingService", 1_000);
            await SnapshotAsync(ServerId, collected, 201, Clr, "Billing", "PerformanceMonitorLite", 1_000);
            await SnapshotAsync(ServerId, collected, 202, null, "Billing", "BillingService", 1_000);
        }

        /* Not runs of this read: a failed run, another collector's run, another server's run. */
        await LogAsync(ServerId, "query_snapshots", now.AddSeconds(-10), "ERROR");
        await LogAsync(ServerId, "wait_stats", now.AddSeconds(-10), "SUCCESS");
        await LogAsync(ServerId + 1, "query_snapshots", now.AddSeconds(-10), "SUCCESS");
        await SnapshotAsync(ServerId + 1, runs[0].AddSeconds(1), 100, Clr, "Billing", "BillingService", 1_000);

        var window = await service.GetWaitPileupWindowAsync(ServerId, WaitPileupEvaluator.ReadLookbackMinutes, now, 5);

        Assert.Equal(runs, window.RunTimes.Select(t => DateTime.SpecifyKind(t, DateTimeKind.Utc)).ToList());
        Assert.All(window.Counts, c => Assert.Contains(c.WaitType, new[] { Clr, "LCK_M_X" }));
        Assert.Equal(5, window.Counts.Count(c => c.WaitType == Clr));
        Assert.All(window.Counts.Where(c => c.WaitType == Clr), c => Assert.Equal(12, c.Requests));
        Assert.All(window.Counts, c => Assert.Equal("Billing", c.DatabaseName));

        var reading = WaitPileupEvaluator.Read(window, Naive(now), 5, null)!;
        var finding = Assert.Single(WaitPileupEvaluator.Evaluate(reading, 10, 20));
        Assert.Equal(Clr, finding.WaitType);
        Assert.Equal(12, finding.FewestRequests);
        Assert.Equal(runs[0].AddSeconds(1), DateTime.SpecifyKind(reading.NewestCollectionTime!.Value, DateTimeKind.Utc));

        var requests = await service.GetWaitPileupRequestsAsync(ServerId, reading.NewestCollectionTime.Value, new[] { Clr }, Array.Empty<string>(), maxRows: 5);

        Assert.Equal(5, requests.Count);
        Assert.All(requests, r => Assert.Equal(Clr, r.WaitType));
        Assert.Equal(new[] { 720_000L, 660_000L, 600_000L, 540_000L, 480_000L }, requests.Select(r => r.ElapsedMs).ToArray());
        Assert.All(requests, r => Assert.Equal("app_user", r.LoginName));
        Assert.All(requests, r => Assert.Equal("0xAA", r.QueryHash));
        Assert.All(requests, r => Assert.Equal("EXEC dbo.usp_Calc", r.QueryText));

        Assert.Empty(await service.GetWaitPileupRequestsAsync(ServerId, reading.NewestCollectionTime.Value, Array.Empty<string>(), Array.Empty<string>(), maxRows: 5));
    }

    [Fact]
    public async Task TheCardDetail_ListsTheCountedRequests_WhenLongerRequestsFromAnExcludedDatabaseFillTheCap()
    {
        var service = new LocalDataService(_duckDb);
        var collected = DateTime.SpecifyKind(DateTime.UtcNow.AddSeconds(-30), DateTimeKind.Unspecified);
        collected = new DateTime(collected.Ticks - collected.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Unspecified);

        /* #10752: 500 longer requests on the wait from a database the alert excludes, and 12 counted ones from Billing. */
        for (var s = 0; s < WaitPileupEvaluator.DetailMaxRows; s++)
        {
            await SnapshotAsync(ServerId, collected, 1000 + s, Clr, "Reporting", "BillingService", 2_000_000L + s);
        }

        for (var s = 0; s < 12; s++)
        {
            await SnapshotAsync(ServerId, collected, 100 + s, Clr, "Billing", "BillingService", (s + 1) * 60_000L);
        }

        var excluded = new[] { "Reporting" };
        var requests = await service.GetWaitPileupRequestsAsync(ServerId, collected, new[] { Clr }, excluded, WaitPileupEvaluator.DetailMaxRows);
        var detail = WaitPileupEvaluator.BuildDetail(Clr, requests, excluded);

        Assert.NotNull(detail);
        Assert.Equal(12, detail!.Requests);
        Assert.Equal(("Billing", 12), detail.TopDatabases.Single());
    }

    [Fact]
    public async Task TheCardDetail_GivesEachFiringWaitTypeItsOwnCap()
    {
        var service = new LocalDataService(_duckDb);
        var collected = DateTime.SpecifyKind(DateTime.UtcNow.AddSeconds(-30), DateTimeKind.Unspecified);
        collected = new DateTime(collected.Ticks - collected.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Unspecified);

        /* #10752: one wait type holds 500 longer requests, the other 12 shorter ones. One shared cap left the second with no lists. */
        for (var s = 0; s < WaitPileupEvaluator.DetailMaxRows; s++)
        {
            await SnapshotAsync(ServerId, collected, 1000 + s, Clr, "Billing", "BillingService", 2_000_000L + s);
        }

        for (var s = 0; s < 12; s++)
        {
            await SnapshotAsync(ServerId, collected, 100 + s, "PAGEIOLATCH_SH", "Billing", "BillingService", (s + 1) * 1_000L);
        }

        var requests = await service.GetWaitPileupRequestsAsync(ServerId, collected, new[] { Clr, "PAGEIOLATCH_SH" }, Array.Empty<string>(), WaitPileupEvaluator.DetailMaxRows);

        Assert.Equal(WaitPileupEvaluator.DetailMaxRows, WaitPileupEvaluator.BuildDetail(Clr, requests, null)!.Requests);
        Assert.Equal(12, WaitPileupEvaluator.BuildDetail("PAGEIOLATCH_SH", requests, null)?.Requests);
    }

    /// <summary>#13775: an older capture gives the card only the counted wait type and database pairs, ahead of the cap.</summary>
    [Fact]
    public async Task TheCaptureRead_TakesOnlyItsPairs_WhenAnotherDatabaseFillsTheCap()
    {
        var service = new LocalDataService(_duckDb);
        var collected = DateTime.SpecifyKind(DateTime.UtcNow.AddSeconds(-30), DateTimeKind.Unspecified);
        collected = new DateTime(collected.Ticks - collected.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Unspecified);
        for (var s = 0; s < 5; s++)
        {
            await SnapshotAsync(ServerId, collected, 1000 + s, Clr, "Crm", "BillingService", 2_000_000L + s);
            await SnapshotAsync(ServerId, collected, 200 + s, "PAGEIOLATCH_SH", "Billing", "BillingService", 1_000);
        }

        for (var s = 0; s < 3; s++)
        {
            await SnapshotAsync(ServerId, collected, 100 + s, Clr, "Billing", "BillingService", 60_000);
        }

        var requests = await service.GetWaitPileupCaptureRequestsAsync(
            ServerId, collected, [new WaitPileupPair(Clr, "Billing"), new WaitPileupPair("PAGEIOLATCH_SH", "Crm")], maxRows: 4);

        Assert.Equal(3, requests.Count);
        Assert.All(requests, r => Assert.Equal((Clr, "Billing"), (r.WaitType, r.DatabaseName)));
    }

    [Fact]
    public async Task TheCountsRead_TakesOnlyTheCollectionsTheWindowJudges()
    {
        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);

        /* 60 runs a minute apart over the lookback, the oldest half a second inside it, each with 12 requests on CLR_MANUAL_EVENT stamped a second
           after the run. */
        var runs = Enumerable.Range(0, 60).Select(k => now.AddMinutes(-WaitPileupEvaluator.ReadLookbackMinutes).AddSeconds(0.5).AddMinutes(k)).ToList();
        foreach (var run in runs)
        {
            await LogAsync(ServerId, "query_snapshots", run, "SUCCESS");
            for (var s = 0; s < 12; s++)
            {
                await SnapshotAsync(ServerId, run.AddSeconds(1), 100 + s, Clr, "Billing", "BillingService", 60_000);
            }
        }

        /* The 5-minute window judges the newest 5 runs, so only their collections are read, while the runs still cover the lookback. */
        var five = await service.GetWaitPileupWindowAsync(ServerId, WaitPileupEvaluator.ReadLookbackMinutes, now, 5);
        Assert.Equal(60, five.RunTimes.Count);
        Assert.Equal(
            runs.Skip(55).Select(t => t.AddSeconds(1)).ToList(),
            five.Counts.Select(c => DateTime.SpecifyKind(c.CollectionTime, DateTimeKind.Utc)).Distinct().OrderBy(t => t).ToList());
        var fiveReading = WaitPileupEvaluator.Read(five, Naive(now), 5, null)!;
        Assert.Equal(5, fiveReading.RunCount);
        Assert.Equal(12, Assert.Single(WaitPileupEvaluator.Evaluate(fiveReading, 10, 20)).FewestRequests);

        /* The 60-minute window judges all 60, and reads all 60 collections. */
        var hour = await service.GetWaitPileupWindowAsync(ServerId, WaitPileupEvaluator.ReadLookbackMinutes, now, 60);
        Assert.Equal(60, hour.Counts.Select(c => c.CollectionTime).Distinct().Count());
        Assert.Equal(12, Assert.Single(WaitPileupEvaluator.Evaluate(WaitPileupEvaluator.Read(hour, Naive(now), 60, null), 10, 20)).FewestRequests);
    }

    /// <summary>#13698: the newest run and one before it did not read the busy database of an Azure SQL Database server. The read hands the
    /// evaluator that record and the older capture it needs.</summary>
    [Fact]
    public async Task ARunThatDidNotReadTheBusyDatabase_KeepsItsPileup()
    {
        const int partialServer = 13698001;
        var service = new LocalDataService(_duckDb);
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);

        for (var i = 5; i >= 0; i--)
        {
            var run = now.AddSeconds(-40).AddMinutes(-i);
            /* Finer than the store keeps, as a collector's clock is. */
            var collected = run.AddSeconds(1).AddTicks(7);
            var missed = i is 0 or 2;
            for (var s = 0; s < 12 && !missed; s++)
            {
                await SnapshotAsync(partialServer, collected, 100 + s, Clr, "Billing", "BillingService", 60_000);
            }

            SnapshotPassReach.Shared.PassEnded(partialServer, ["Billing", "Crm"], missed ? ["Crm"] : ["Billing", "Crm"], collected, storedRows: !missed);
            await LogAsync(partialServer, "query_snapshots", run, "SUCCESS");
        }

        /* The window judges three runs, and two of them did not read Billing. */
        var window = await service.GetWaitPileupWindowAsync(partialServer, WaitPileupEvaluator.ReadLookbackMinutes, now, 3);
        var finding = Assert.Single(WaitPileupEvaluator.Evaluate(WaitPileupEvaluator.Read(window, Naive(now), 3, null), 10, 20));
        Assert.Equal(12, finding.FewestRequests);
    }

    /// <summary>
    /// #13779: the read behind an open alert gives a query its database's last capture however old, once a run missed that database, and the
    /// server's newest capture when no run did. A capture from before the alert, an excluded database and a raised threshold give nothing.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheLastCaptures_OfAnOpenAlert_ReachPastTheFreshnessLimit(bool runsMissBilling)
    {
        var serverId = runsMissBilling ? 13779001 : 13779002;
        var now = DateTime.UtcNow;
        now = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        var service = new LocalDataService(_duckDb);

        /* Finer than the store keeps, as a collector's clock is. */
        var capture = now.AddMinutes(-20).AddTicks(7);
        await SnapshotAsync(serverId, capture, 71, Clr, "Billing", "BillingService", 3_600_000);
        await LogAsync(serverId, "query_snapshots", capture.AddMilliseconds(-1), "SUCCESS");
        await LogAsync(serverId, "query_snapshots", now.AddMinutes(-3), "ERROR");
        if (runsMissBilling)
        {
            SnapshotPassReach.Shared.PassEnded(serverId, ["Billing", "Crm"], ["Billing", "Crm"], capture, storedRows: true);
            await SnapshotAsync(serverId, now.AddMinutes(-1), 72, Clr, "Crm", "CrmService", 1_000);
            SnapshotPassReach.Shared.PassEnded(serverId, ["Billing", "Crm"], ["Crm"], now.AddMinutes(-1), storedRows: true);
            await LogAsync(serverId, "query_snapshots", now.AddMinutes(-1), "SUCCESS");
        }

        Task<LongRunningQueryLastCaptures> ReadAsync(int openMinutes = 40, int threshold = 30, params string[] excluded) =>
            service.GetLongRunningQueryLastCapturesAsync(serverId, now.AddMinutes(-openMinutes), now, threshold, true, true, true, true, true,
                LongRunningQueryExclusions.Defaults, excluded);

        Assert.Empty((await service.GetLongRunningQueriesAsync(serverId, 30)).Sessions);

        var last = await ReadAsync();
        Assert.Equal("Billing", Assert.Single(last.Sessions).DatabaseName);
        Assert.Equal(runsMissBilling ? 2 : 1, last.RunEnds.Count);
        Assert.True(LongRunningQueryStanding.Judge(last, now).StaysOpen);
        Assert.NotNull(LongRunningQueryStanding.Judge(last, now.AddMinutes(10)).Reason);
        Assert.All(last.RunEnds, end => Assert.True(end.Ticks > capture.Ticks));

        Assert.Empty((await ReadAsync(openMinutes: 15)).Sessions);
        Assert.Empty((await ReadAsync(threshold: 90)).Sessions);
        Assert.Empty((await ReadAsync(excluded: "billing")).Sessions);

        if (!runsMissBilling)
        {
            /* A later run that found no request stores no row and reads past the capture. */
            await LogAsync(serverId, "query_snapshots", now.AddMinutes(-2), "SUCCESS");
            Assert.Equal(new LongRunningQueryStanding.Verdict(false, null), LongRunningQueryStanding.Judge(await ReadAsync(), now));
        }
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private Task LogAsync(int serverId, string collector, DateTime at, string status) =>
        ExecAsync(
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) VALUES ($1, $2, $3, $4, $5, 5, $6)",
            _nextId++, serverId, ServerName, collector, Naive(at), status);

    private Task SnapshotAsync(int serverId, DateTime at, int session, string? wait, string database, string program, long elapsedMs) =>
        ExecAsync(@"
INSERT INTO query_snapshots
    (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status,
     blocking_session_id, wait_type, cpu_time_ms, total_elapsed_time_ms, program_name, login_name, query_hash, request_id)
VALUES ($1, $2, $3, $4, $5, $6, 'EXEC dbo.usp_Calc', 'suspended', 0, $7, 10, $8, $9, 'app_user', '0xAA', 0)",
            _nextId++, Naive(at), serverId, ServerName, session, database, (object?)wait ?? DBNull.Value, elapsedMs, program);

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var value in values)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await cmd.ExecuteNonQueryAsync();
    }
}
