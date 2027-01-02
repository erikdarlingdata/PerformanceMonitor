/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Lite's get_query_store_regressions (#2484), the twin of Darling's.
///
/// <para>Two things are pinned here that no reader-level test would see. The four empty branches - only one
/// of which is good news - and the DEDUP, which is correctness rather than performance on this read: the
/// baseline arm is unbounded while the recent arm is a short window, so the two sides being compared have
/// systematically different re-collection density per interval, and losing the dedup moves the averages and
/// the 25% gate for reasons that have nothing to do with the query.</para>
/// </summary>
public sealed class QueryStoreRegressionsToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "RegressionsSrv";
    private const string Db = "AppDb";

    /* Lite DERIVES its server id from the storage name; a hardcoded one would seed rows the tool looks
       straight past and pass the never-collected assertion for the wrong reason. */
    private readonly int _serverId;

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public QueryStoreRegressionsToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-regressions-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(),
            ServerName = ServerName,
            IsEnabled = true,
        };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task FourKindsOfNothing_AreFourDifferentAnswers()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);

        /* 1. nothing ever collected. */
        var never = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal("unavailable", never.GetProperty("status").GetString());
        var neverText = never.GetProperty("message").GetString()!;
        Assert.Contains("EVER", neverText, StringComparison.Ordinal);
        Assert.Contains("Query Store may be OFF", neverText, StringComparison.Ordinal);

        /*
            2. a baseline exists but nothing landed in the window. Seeded FIRST, and the ordering is
            load-bearing: once a row exists 30 minutes ago no window a caller can legally ask for excludes
            it, so this branch is unreachable after the recent row is planted. The four states are walked
            by moving hours_back over one fixed set of rows rather than by deleting rows between
            assertions.
        */
        await SeedAsync(baseNow.AddHours(-40), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 2);

        var noRecent = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 2));
        Assert.Equal("empty", noRecent.GetProperty("status").GetString());
        var noRecentText = noRecent.GetProperty("message").GetString()!;
        Assert.Contains("Widen hours_back", noRecentText, StringComparison.Ordinal);
        Assert.DoesNotContain("EVER", noRecentText, StringComparison.Ordinal);

        /* 3. both sides collected, nothing regressed: the ONE good-news answer. The store must hold the whole span the
           read compares (#4966): the probe checks from the baseline's start, 7 days before the window, so a row older
           than that (outside both windows, another query) shows the span covered. Without it the window is cut, and
           the all-clear rightly gives way to the cut sentence. */
        await SeedAsync(baseNow.AddDays(-10), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 3, queryId: 99);
        await SeedAsync(baseNow.AddMinutes(-30), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 1);

        /* #13021: nobody watched the window, so the same rows are no all-clear. */
        var unwatched = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal("unavailable", unwatched.GetProperty("status").GetString());
        Assert.DoesNotContain("all-clear", unwatched.GetProperty("message").GetString()!, StringComparison.Ordinal);

        await WatchedRuns.SeedAsync(_duckDb, _serverId, ServerName, "query_store", 24);
        var clear = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal("empty", clear.GetProperty("status").GetString());
        var clearText = clear.GetProperty("message").GetString()!;
        Assert.Contains("all-clear", clearText, StringComparison.Ordinal);
        Assert.DoesNotContain("EVER", clearText, StringComparison.Ordinal);
        Assert.DoesNotContain("Widen", clearText, StringComparison.Ordinal);

        /*
            4. recent rows but NO baseline - the branch this read exists to get right, reached from the
            SAME rows by widening the window until every one of them falls inside it. There is then nothing
            to compare against, and answering "no regressions" would be a confident wrong answer rather
            than a missing one.
        */
        var noBaseline = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 48));
        Assert.Equal("unavailable", noBaseline.GetProperty("status").GetString());
        var noBaselineText = noBaseline.GetProperty("message").GetString()!;
        Assert.Contains("no baseline", noBaselineText, StringComparison.Ordinal);
        Assert.Contains("NOT a clean bill of health", noBaselineText, StringComparison.Ordinal);

        /* The baseline is a FIXED 7-day lookback now, not "everything before the window" - so the message
           names the lookback rather than telling the caller to shorten hours_back, which no longer helps
           once the whole lookback itself has nothing in it. */
        Assert.Contains("baseline lookback yet", noBaselineText, StringComparison.Ordinal);
        Assert.DoesNotContain("Widen", noBaselineText, StringComparison.Ordinal);

        /* Four sentences, not one sentence four times. */
        var messages = new[] { neverText, noBaselineText, noRecentText, clearText };
        Assert.Equal(4, messages.Distinct(StringComparer.Ordinal).Count());
    }

    /// <summary>
    /// #7592: the grade follows how much time was added, not the percent alone. Four rows, CPU and duration moving together:
    /// 11: 4.73 ms to 12.67 ms over 162 runs (+168%): 1.3 s added in total and 7.9 ms a run. LOW, it used to read CRITICAL.
    /// 12: 0.12 ms to 3,263 ms over 4 runs: 13 s added in total but 3.3 s a run. Stays CRITICAL on the per-run floor.
    /// 13: 1.5 ms to 1.95 ms (+30%) over 2,900 runs: 1.3 s added, 0.45 ms a run. LOW, it used to read MEDIUM.
    /// 14: 3 ms to 8 ms (+167%) over 13,000 runs: 65 s added. Stays CRITICAL on the total floor.
    /// Every row stays listed.
    /// </summary>
    [Fact]
    public async Task TheGrade_NeedsAMinuteInTotalOrASecondARun_ToReadAboveLow()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);

        async Task Pair(long queryId, long baseUs, long recentUs, long recentRuns)
        {
            await SeedAsync(baseNow.AddHours(-40), 100, baseUs, baseUs, intervalId: 3, queryId: queryId);
            await SeedAsync(baseNow.AddMinutes(-30), recentRuns, recentUs, recentUs, intervalId: 4, queryId: queryId);
        }

        await Pair(11, 4_730, 12_670, 162);
        await Pair(12, 120, 3_263_000, 4);
        await Pair(13, 1_500, 1_950, 2_900);
        await Pair(14, 3_000, 8_000, 13_000);

        var hit = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        var rows = hit.GetProperty("regressions").EnumerateArray()
            .ToDictionary(r => r.GetProperty("query_id").GetInt64(), r => r.GetProperty("severity").GetString());

        Assert.Equal(4, rows.Count);
        Assert.Equal("LOW", rows[11]);
        Assert.Equal("CRITICAL", rows[12]);
        Assert.Equal("LOW", rows[13]);
        Assert.Equal("CRITICAL", rows[14]);
    }

    /// <summary>#14177, #14603: a query_id that Query Store gave to another statement (another hash and another text) is no cost regression and
    /// takes no place in the list: at every limit the other rows are the ones listed without it. Its timeouts are listed as a new query's.</summary>
    [Fact]
    public async Task AReusedQueryId_IsNoCostRegression_AndIsListedForItsTimeouts_AtEveryLimit()
    {
        var baseNow = Truncate(DateTime.UtcNow);
        var service = new LocalDataService(_duckDb);
        int[] limits = [1, 3, 4, 8, 50];

        for (var id = 1; id <= 6; id++)
        {
            await SeedAsync(baseNow.AddHours(-40), 100, 1_000, 1_000, 3, id);
            await SeedAsync(baseNow.AddMinutes(-30), 500, 10_000 * id, 10_000 * id, 5, id);
        }

        for (var id = 31; id <= 34; id++)
            await SeedAsync(baseNow.AddMinutes(-30), 100 + id, 1_000, 1_000, 5, id, executionType: "Aborted");

        async Task<List<string>> ListsAsync()
        {
            var lists = new List<string>();
            foreach (var limit in limits)
            {
                var rows = await service.GetQueryStoreRegressionsAsync(_serverId, hoursBack: 24, maxRows: limit);
                lists.Add(string.Join("; ", rows.Select(r =>
                    $"{r.QueryId} {r.RegressionReason} {r.Severity} {r.BaselineDurationMs} {r.RecentDurationMs} {r.BaselineExecCount} {r.RecentExecCount} {r.RecentAbortedCount}{(limit == 50 ? $" of {r.TotalCount}" : "")}")));
            }

            return lists;
        }

        var without = await ListsAsync();
        Assert.Equal(10, without[^1].Split("; ").Length);

        for (var id = 101; id <= 109; id++)
        {
            await SeedAsync(baseNow.AddHours(-40), 100, 1_000, 1_000, 3, id, queryHash: "0xA", queryText: $"SELECT old_{id}");
            await SeedAsync(baseNow.AddMinutes(-30), 500, 900_000, 900_000, 5, id, queryHash: "0xB", queryText: $"SELECT new_{id}");
        }

        /* The oldest baseline row of this one holds no text: a later row of its hash does. */
        await SeedAsync(baseNow.AddHours(-41), 100, 1_000, 1_000, 4, 101, queryHash: "0xA", queryText: null);

        /* These were reused inside the baseline: its newest row is the recent statement's own. */
        for (var id = 102; id <= 104; id++)
            await SeedAsync(baseNow.AddHours(-30), 1, 900_000, 900_000, 4, id, queryHash: "0xB", queryText: $"SELECT new_{id}");

        Assert.Equal(without, await ListsAsync());

        for (var id = 131; id <= 135; id++)
        {
            await SeedAsync(baseNow.AddHours(-40), 1, 1_000, 1_000, 3, id, executionType: "Aborted", queryHash: "0xA", queryText: $"SELECT old_{id}");
            await SeedAsync(baseNow.AddMinutes(-30), 900, 1_000, 1_000, 5, id, executionType: "Aborted", queryHash: "0xB", queryText: $"SELECT new_{id}");
        }

        string[] expected =
        [
            "6",
            "6,5,131",
            "6,5,4,131",
            "6,5,4,3,2,1,131,132",
            "6,5,4,3,2,1,131,132,133,134,135,34,33,32,31",
        ];
        for (var i = 0; i < limits.Length; i++)
        {
            var rows = await service.GetQueryStoreRegressionsAsync(_serverId, hoursBack: 24, maxRows: limits[i]);
            Assert.Equal(expected[i], string.Join(",", rows.Select(r => r.QueryId)));
            Assert.All(rows, r => Assert.Equal(15, r.TotalCount));
            Assert.All(rows.Where(r => r.QueryId > 100), r =>
            {
                Assert.Equal(("timeouts", "HIGH", 900L, $"SELECT new_{r.QueryId}"), (r.RegressionReason, r.Severity, r.RecentAbortedCount, r.QueryTextSample));
                AssertNoBaseline(r);
            });
        }
    }

    private static void AssertNoBaseline(QueryStoreRegressionRow r)
    {
        Assert.Equal((0L, 0, 0.0, 0.0, 0.0), (r.BaselineExecCount, r.BaselinePlanCount, r.BaselineDurationMs, r.BaselineCpuMs, r.AdditionalDurationMs));
        Assert.All(new[] { r.DurationRegressionPercent, r.CpuRegressionPercent, r.BaselineRegularPerHour }, v => Assert.Null(v));
        Assert.All(new[] { r.Aborted, r.Exception }, g =>
        {
            Assert.Equal(0, g.BaselineCount);
            Assert.All(new[] { g.BaselineCpuMs, g.BaselineDurationMs, g.BaselinePerHour }, v => Assert.Null(v));
        });
    }

    /// <summary>#14603: the failures of a reused query_id are those under the recent statement's hash, whatever the earlier statement's were:
    /// 201: only the earlier one failed, early in the window. 202: both failed. 203: the earlier one failed more often in the baseline.
    /// 204: as 203, but the text is the same, so it is one statement. 205: slower than the earlier one, and failing. Query 1 is a cost row.</summary>
    [Fact]
    public async Task AReusedQueryId_IsJudgedByTheRecentStatementsOwnFailures()
    {
        var baseNow = Truncate(DateTime.UtcNow);
        Task OldAsync(long id, double hoursAgo, long runs, string type, long intervalId) =>
            SeedAsync(baseNow.AddHours(-hoursAgo), runs, 1_000, 1_000, intervalId, id, executionType: type, queryHash: "0xA", queryText: "SELECT old");
        Task NewAsync(long id, long runs, string type, string text = "SELECT new", long us = 2_000) =>
            SeedAsync(baseNow.AddMinutes(-30), runs, us, us, 9, id, executionType: type, queryHash: "0xB", queryText: text);

        await SeedAsync(baseNow.AddHours(-40), 100, 1_000, 1_000, 3, 1);
        await SeedAsync(baseNow.AddMinutes(-30), 500, 10_000, 10_000, 5, 1);

        await OldAsync(201, 40, 100, "Regular", 3);
        await OldAsync(201, 20, 50, "Aborted", 5);
        await NewAsync(201, 500, "Regular");

        await OldAsync(202, 40, 100, "Regular", 3);
        await OldAsync(202, 20, 50, "Aborted", 5);
        await OldAsync(202, 20, 50, "Exception", 5);
        await NewAsync(202, 7, "Aborted");

        await OldAsync(203, 40, 900, "Aborted", 3);
        await NewAsync(203, 20, "Aborted");

        await OldAsync(204, 40, 900, "Aborted", 3);
        await NewAsync(204, 20, "Aborted", "SELECT old");

        await OldAsync(205, 40, 100, "Regular", 3);
        await NewAsync(205, 500, "Regular", us: 900_000);
        await NewAsync(205, 30, "Exception");

        var service = new LocalDataService(_duckDb);
        foreach (var (limit, expected) in new[] { (1, "1"), (2, "1,205"), (3, "1,205,203"), (50, "1,205,203,202") })
        {
            var page = await service.GetQueryStoreRegressionsAsync(_serverId, hoursBack: 24, maxRows: limit);
            Assert.Equal(expected, string.Join(",", page.Select(r => r.QueryId)));
            Assert.All(page, r => Assert.Equal(4, r.TotalCount));
        }

        var rows = (await service.GetQueryStoreRegressionsAsync(_serverId, hoursBack: 24)).Where(r => r.QueryId > 1).ToDictionary(r => r.QueryId);
        Assert.All(rows.Values, r =>
        {
            Assert.Equal(("HIGH", "SELECT new"), (r.Severity, r.QueryTextSample));
            AssertNoBaseline(r);
        });
        Assert.Equal(("timeouts", 7L, 0L), (rows[202].RegressionReason, rows[202].RecentAbortedCount, rows[202].RecentExceptionCount));
        Assert.Equal(2.0, rows[202].RecentAbortedDurationMs!.Value, 6);
        Assert.Null(rows[202].RecentExceptionDurationMs);
        Assert.Equal(("timeouts", 20L), (rows[203].RegressionReason, rows[203].RecentAbortedCount));
        Assert.Equal(("errors", 30L), (rows[205].RegressionReason, rows[205].RecentExceptionCount));
    }

    /// <summary>#14177: a living statement can change its hash (its table was made again). The same text (21), a text that was not stored (22),
    /// a hash that was not stored (23) or a withheld text on either side (24, 25) is the same statement, so its regression stays listed.</summary>
    [Fact]
    public async Task AStatementWhoseHashChanged_IsStillCompared()
    {
        var baseNow = Truncate(DateTime.UtcNow);
        async Task PairAsync(long id, string? baselineHash, string? baselineText, string recentText = "SELECT living")
        {
            await SeedAsync(baseNow.AddHours(-40), 100, 1_000, 1_000, 3, id, queryHash: baselineHash, queryText: baselineText);
            await SeedAsync(baseNow.AddMinutes(-30), 500, 10_000, 10_000, 5, id, queryHash: "0xB", queryText: recentText);
        }

        await PairAsync(21, "0xA", "SELECT living");
        await PairAsync(22, "0xA", null);
        await PairAsync(23, null, "SELECT other");
        await PairAsync(24, "0xA", SensitiveStatements.PlaceholderText);
        await PairAsync(25, "0xA", "SELECT living", SensitiveStatements.PlaceholderText);

        var rows = await new LocalDataService(_duckDb).GetQueryStoreRegressionsAsync(_serverId, hoursBack: 24);

        Assert.Equal("21,22,23,24,25", string.Join(",", rows.Select(r => r.QueryId).Order()));
        Assert.All(rows, r => Assert.Equal((1.0, 10.0), (Math.Round(r.BaselineDurationMs, 6), Math.Round(r.RecentDurationMs, 6))));
    }

    [Fact]
    public async Task ARealRegression_IsRanked_AndSurvivesTheDedup()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);

        /*
            Query 7 doubles its CPU and quadruples its duration between the baseline and the window. The
            baseline interval is ALSO re-collected with a higher cumulative count, which is what the dedup
            has to survive: un-deduped, the baseline exec_count would be 140 (50 + 90) rather than 90 and
            the baseline averages would be an avg-of-avgs over two snapshots of one interval.
        */
        await SeedAsync(baseNow.AddHours(-40), 50, 1000, 1000, intervalId: 3, queryId: 7);
        await SeedAsync(baseNow.AddHours(-39), 90, 1000, 1000, intervalId: 3, queryId: 7);
        /* #6781: enough recent runs that the rise adds at least 1 s of CPU (QueryStoreRegressionRules.CostMinAddedCpuMs). */
        await SeedAsync(baseNow.AddMinutes(-30), 500, 4000, 4000, intervalId: 4, queryId: 7);

        var hit = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal(ServerName, hit.GetProperty("server").GetString());
        Assert.Equal(1, hit.GetProperty("regression_count").GetInt32());
        Assert.False(hit.GetProperty("truncated").GetBoolean());

        var row = hit.GetProperty("regressions")[0];
        Assert.Equal(7, row.GetProperty("query_id").GetInt64());
        Assert.Equal(Db, row.GetProperty("database_name").GetString());

        /* 1 ms -> 4 ms is +300%, the CRITICAL band (> 100%) by percent, but 500 runs add only 1.5 s and 3 ms a run, under the
           #7592 grade floor (a minute in total and a second a run), so it reads LOW. The CRITICAL side is in TheGrade_NeedsAMinuteInTotalOrASecondARun_ToReadAboveLow. */
        Assert.Equal("LOW", row.GetProperty("severity").GetString());
        Assert.Equal(1.0, row.GetProperty("baseline_duration_ms").GetDouble(), 6);
        Assert.Equal(4.0, row.GetProperty("recent_duration_ms").GetDouble(), 6);
        Assert.Equal(300.0, row.GetProperty("duration_regression_percent").GetDouble(), 6);

        /* The ranking key: 3 ms per execution across the 500 recent executions. */
        Assert.Equal(1500.0, row.GetProperty("additional_duration_ms").GetDouble(), 6);

        /* 90, not 140. This is the dedup, and it is the assertion the whole read leans on. */
        Assert.Equal(90, row.GetProperty("baseline_exec_count").GetInt64());
        Assert.Equal(500, row.GetProperty("recent_exec_count").GetInt64());
    }

    /// <summary>
    /// #6750: a server whose first row comes after the 168-hour window's start has an empty baseline and a cut recent window, and the note
    /// says so with the three shared sentences, not with the one for a baseline that holds part of its span. A 24-hour read keeps the old
    /// sentence.
    /// </summary>
    [Fact]
    public async Task AServerWhoseFirstRowIsAfterTheWindowStart_SaysTheBaselineIsEmpty_AndTheRecentWindowIsCut()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);

        await SeedAsync(baseNow.AddHours(-30), 3, 1000, 1000, intervalId: 3, queryId: 7, executionType: "Aborted");
        await SeedAsync(baseNow.AddHours(-10), 6, 1000, 1000, intervalId: 4, queryId: 7, executionType: "Aborted");

        var hit = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 168));
        Assert.True(hit.GetProperty("window_truncated").GetBoolean());
        var note = hit.GetProperty("truncation_note").GetString()!;
        Assert.EndsWith(
            PerformanceMonitor.Common.QueryStoreRegressionRules.EmptyBaselineTail + " " + PerformanceMonitor.Common.QueryStoreRegressionRules.RecentCutTail + " " + PerformanceMonitor.Common.QueryStoreRegressionRules.RecentHoursHeldTail,
            note, StringComparison.Ordinal);
        Assert.DoesNotContain(PerformanceMonitor.Common.QueryStoreRegressionRules.BaselineWindowTail, note, StringComparison.Ordinal);
        Assert.Equal("timeouts", Assert.Single(hit.GetProperty("regressions").EnumerateArray()).GetProperty("regression_reason").GetString());

        /* A 24-hour read of the same store: 3 timeouts in the 6 hours of baseline it holds (0.5 an hour) against 36 in the 24-hour window
           (1.5 an hour). It must be a rise, or the answer is the empty envelope, which carries the note under hints, not at the top. */
        await SeedAsync(baseNow.AddHours(-2), 30, 1000, 1000, intervalId: 5, queryId: 7, executionType: "Aborted");
        var day = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.EndsWith(PerformanceMonitor.Common.QueryStoreRegressionRules.BaselineWindowTail, day.GetProperty("truncation_note").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>
    /// #6750: the per-hour rates divide by the hours the store HOLDS, not by the 7 days and the window it was asked for. The store's
    /// first row is 30 hours back, so a 24-hour read holds 6 hours of baseline. The steady query runs 2 timeouts an hour in both
    /// (12 in the 6 hours held, 48 in the 24 hours), so it is not a rise: over the 168 hours asked for its baseline rate reads 0.07 an
    /// hour and it would be flagged. The rising query's baseline rate is its count over the hours held.
    /// </summary>
    [Fact]
    public async Task AStoreHoldingPartOfTheBaseline_DividesTheRatesByTheHoursHeld()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);

        await SeedAsync(baseNow.AddHours(-30), 12, 1000, 1000, intervalId: 3, queryId: 8, executionType: "Aborted");
        await SeedAsync(baseNow.AddHours(-3), 48, 1000, 1000, intervalId: 4, queryId: 8, executionType: "Aborted");
        await SeedAsync(baseNow.AddHours(-30), 6, 1000, 1000, intervalId: 5, queryId: 7, executionType: "Aborted");
        await SeedAsync(baseNow.AddHours(-3), 120, 1000, 1000, intervalId: 6, queryId: 7, executionType: "Aborted");

        var hit = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        var row = Assert.Single(hit.GetProperty("regressions").EnumerateArray());
        Assert.Equal(7, row.GetProperty("query_id").GetInt64());
        Assert.Equal("timeouts", row.GetProperty("regression_reason").GetString());

        /* 6 runs over the 6 hours held (the 30 hours back to the window's start), not over 168. */
        Assert.Equal(1.0, row.GetProperty("baseline_aborted_per_hour").GetDouble(), 1);
        Assert.Equal(5.0, row.GetProperty("recent_aborted_per_hour").GetDouble(), 1);
    }

    /// <summary>
    /// #6654: with no database named, a regression in a database the server dropped (an earlier database_states snapshot lists it,
    /// the newest does not) is left out before the cap and named in databases_left_out; naming the database reads it as asked.
    /// </summary>
    [Fact]
    public async Task ADroppedDatabasesRegression_IsLeftOut_AndNamed_UntilTheDatabaseIsNamed()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);
        const string Gone = "GoneDb";

        await SeedAsync(baseNow.AddDays(-10), 100, 1000, 1000, intervalId: 9, queryId: 99);
        foreach (var (queryId, database) in new[] { (20L, Db), (30L, Gone) })
        {
            await SeedAsync(baseNow.AddHours(-40), 100, 1000, 1000, intervalId: 1, queryId: queryId, database: database);
            /* #6781: 600 recent runs at +2 ms add 1.2 s of CPU, over the 1 s floor. */
            await SeedAsync(baseNow.AddMinutes(-30), 600, 3000, 3000, intervalId: 2, queryId: queryId, database: database);
        }

        var connection = await SeedConnectionAsync();
        foreach (var (age, names) in new[] { (TimeSpan.FromHours(1), new[] { Db, Gone }), (TimeSpan.FromMinutes(5), new[] { Db }) })
        {
            var at = DateTime.UtcNow - age;
            var n = 1;
            foreach (var name in names)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES "
                    + $"({_nextId++}, TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}', {_serverId}, '{ServerName}', '{name}', {n++}, 'ONLINE', false)";
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        var all = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal([20L], all.GetProperty("regressions").EnumerateArray().Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        Assert.Equal([Gone], all.GetProperty("databases_left_out").EnumerateArray().Select(x => x.GetString()).ToArray());

        var named = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24, Gone));
        Assert.Equal([30L], named.GetProperty("regressions").EnumerateArray().Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        Assert.True(named.GetProperty("databases_left_out").ValueKind == JsonValueKind.Null);
    }

    [Fact]
    public async Task AnOutOfRangeCap_IsRefused_NotSilentlyClamped()
    {
        var service = new LocalDataService(_duckDb);
        await SeedAsync(Truncate(DateTime.UtcNow).AddMinutes(-30), 100, 1000, 1000, intervalId: 1);

        var tooBig = await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24, null, 5000);
        Assert.Contains("exceeds maximum of", tooBig, StringComparison.Ordinal);
        Assert.Contains("1000", tooBig, StringComparison.Ordinal);
    }

    /// <summary>
    /// #6877: an as_of replay whose 24 hour window and 7 day baseline both end before the stored rows start (the only rows are 3 days
    /// back, the replay is 6 days back), on a server whose collector was storing rows 20 days back. The answer names where the stored
    /// data starts and says there is nothing to compare, instead of "no sample stored yet" quoting the server now.
    /// </summary>
    [Fact]
    public async Task AReplayWindowEndingBeforeTheStoredRows_OnAServerCollectedBeforeIt_NamesWhereTheDataStarts()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);
        await SeedAsync(baseNow.AddDays(-3), 100, 1000, 1000, intervalId: 1);
        await SeedCollectionLogAsync(baseNow.AddDays(-20), baseNow);

        var root = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24, as_of: ReplayAsOf(baseNow, 6)));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("This window (", message, StringComparison.Ordinal);
        Assert.Contains($"is older than this server's raw Query Store data, which starts {baseNow.AddDays(-3).ToString("MMM d", System.Globalization.CultureInfo.InvariantCulture)}, so there is nothing to compare", message, StringComparison.Ordinal);
        Assert.DoesNotContain("no Query Store sample has been stored yet", message, StringComparison.Ordinal);
        /* A productive run at or before the window's start is the evidence, so the sentence says retention MAY have dropped the data. */
        Assert.Contains("may have been dropped by retention", message, StringComparison.Ordinal);
        Assert.DoesNotContain("has since aged out", message, StringComparison.Ordinal);
        var hints = root.GetProperty("hints");
        Assert.True(hints.GetProperty("window_truncated").GetBoolean());
        Assert.NotEqual(JsonValueKind.Null, hints.GetProperty("effective_start").ValueKind);
    }

    /// <summary>#13018: a server whose first productive run is after the replay window is told where its history starts, with no claim that anything aged out.</summary>
    [Fact]
    public async Task AReplayWindowEndingBeforeTheStoredRows_OnAServerAddedAfterIt_DoesNotClaimTheDataAgedOut()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);
        await SeedAsync(baseNow.AddDays(-3), 100, 1000, 1000, intervalId: 1);
        await SeedCollectionLogAsync(baseNow.AddDays(-2), baseNow);

        var root = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24, as_of: ReplayAsOf(baseNow, 6)));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains($"which starts {baseNow.AddDays(-3).ToString("MMM d", System.Globalization.CultureInfo.InvariantCulture)}", message, StringComparison.Ordinal);
        Assert.DoesNotContain("EVER", message, StringComparison.Ordinal);
        Assert.DoesNotContain("aged out", message, StringComparison.Ordinal);
        Assert.DoesNotContain("dropped by retention", message, StringComparison.Ordinal);
    }

    /// <summary>#13018: the plain Query Store reads of a range before the server's history say where it starts. A watched, quiet range stays empty. Darling's twin has the same.</summary>
    [Theory]
    [InlineData("top", false)]
    [InlineData("top", true)]
    [InlineData("trend", false)]
    [InlineData("trend", true)]
    [InlineData("trend", false, "NoRowsDb")]
    public async Task AnOldRange_OfAServerWithHistory_SaysWhereTheHistoryIs(string tool, bool watched, string? database = null)
    {
        var service = new LocalDataService(_duckDb);
        var held = Truncate(DateTime.UtcNow).AddDays(-1);
        await SeedAsync(held, 100, 1000, 1000, intervalId: 1);
        if (watched)
        {
            await WatchedRuns.SeedAsync(_duckDb, _serverId, ServerName, "query_store", 24 * 8);
        }

        var asOf = held.AddDays(-4).ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture);
        var root = Root(tool == "top"
            ? await McpQueryTools.GetQueryStoreTop(service, _serverManager, ServerName, 24, as_of: asOf)
            : await McpQueryTools.GetQueryStoreDurationTrend(service, _serverManager, ServerName, 24, as_of: asOf, database_name: database));
        var message = root.GetProperty("message").GetString()!;

        if (database is not null)
        {
            Assert.Contains($"{ServerName} has Query Store history", message, StringComparison.Ordinal);
            Assert.DoesNotContain(database, message, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("may not be enabled", message, StringComparison.Ordinal);
        Assert.Equal((watched ? "empty" : "unavailable", message), (root.GetProperty("status").GetString(), message));
        Assert.Equal(!watched, message.Contains($"can be read from {held:yyyy-MM-dd HH:mm}Z", StringComparison.Ordinal));
    }

    /// <summary>#13018: samples older than the window and its baseline are samples. Only a server with none gets "no sample stored yet". Darling's twin has the same.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task NoSampleStoredYet_IsSaidOnlyOfAServerWithNoSample(bool hasOldSamples)
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);
        await SeedCollectionLogAsync(baseNow.AddDays(-21), baseNow);
        if (hasOldSamples)
        {
            await SeedAsync(baseNow.AddDays(-20), 100, 1000, 1000, intervalId: 1);
        }

        using (_duckDb.AcquireReadLock())
        {
            var connection = await SeedConnectionAsync();
            using var health = connection.CreateCommand();
            health.CommandText = "INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state, readonly_reason) VALUES "
                + $"({_nextId++}, TIMESTAMP '{baseNow.AddMinutes(-5):yyyy-MM-dd HH:mm:ss}', {_serverId}, '{ServerName}', '{Db}', 'READ_WRITE', 'READ_WRITE', 0)";
            await health.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var root = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Equal(!hasOldSamples, message.Contains("no Query Store sample has been stored yet", StringComparison.Ordinal));
        Assert.DoesNotContain("EVER", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10212: the collector's newest run is asked only where the window holds no measured answer. Both sides collected with nothing
    /// regressed is measured, so a newest <c>query_store</c> run that was refused does not replace it with <c>precondition</c>, read
    /// live or replayed with <c>as_of</c>. Darling's twin has the same tests.
    /// </summary>
    [Fact]
    public async Task TheAllClear_IsNotReplacedByAPreconditionFromTheNewestRun_LiveOrReplayed()
    {
        var service = new LocalDataService(_duckDb);
        var baseNow = Truncate(DateTime.UtcNow);

        /* Live: a capture older than the seven-day lookback so the baseline is covered in full, a baseline row, a recent row. */
        await SeedAsync(baseNow.AddDays(-9), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 3, queryId: 99);
        await SeedAsync(baseNow.AddDays(-3), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 2);
        await SeedAsync(baseNow.AddMinutes(-30), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 1);

        /* Replayed: the same shape ending two days back, the oldest row before its baseline's start. */
        var asOf = baseNow.AddDays(-2);
        await SeedAsync(asOf.AddDays(-9), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 6, queryId: 98);
        await SeedAsync(asOf.AddDays(-3), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 5, queryId: 97);
        await SeedAsync(asOf.AddMinutes(-30), executions: 100, avgDurationUs: 1000, avgCpuUs: 1000, intervalId: 4, queryId: 97);

        await WatchedRuns.SeedAsync(_duckDb, _serverId, ServerName, "query_store", 80);
        await SeedRunAsync("PERMISSIONS", DateTime.UtcNow);

        var live = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal("empty", live.GetProperty("status").GetString());
        Assert.StartsWith("No query on ", live.GetProperty("message").GetString()!, StringComparison.Ordinal);

        var replayed = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24, as_of: ReplayAsOf(baseNow, 2)));
        Assert.Equal("empty", replayed.GetProperty("status").GetString());
        Assert.StartsWith("No query on ", replayed.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>One run of the <c>query_store</c> collector with the given status, for the read that asks the newest outcome (#10212).</summary>
    private async Task SeedRunAsync(string status, DateTime collectionTime)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
VALUES ($1, $2, $3, 'query_store', $4, $5, 5)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        await cmd.ExecuteNonQueryAsync();
    }

    private static string ReplayAsOf(DateTime now, int daysBack) =>
        now.AddDays(-daysBack).ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>One successful query_store run a day from <paramref name="from"/> to <paramref name="to"/>.</summary>
    private async Task SeedCollectionLogAsync(DateTime from, DateTime to)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        for (var t = from; t <= to; t = t.AddDays(1))
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
VALUES ($1, $2, $3, 'query_store', $4, 'SUCCESS', 5)";
            cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
            cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
            cmd.Parameters.Add(new DuckDBParameter { Value = t });
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement;

    private static DateTime Truncate(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    /// <summary>#14517: an all-clear names what it did not compare. A query new to the window, and a database with no baseline, can be slow and unlisted.</summary>
    [Fact]
    public async Task AnAllClear_CountsTheQueriesAndNamesTheDatabases_ItDidNotCompare()
    {
        var service = new LocalDataService(_duckDb);
        var now = Truncate(DateTime.UtcNow);
        await WatchedRuns.SeedAsync(_duckDb, _serverId, ServerName, "query_store", 24);
        await SeedAsync(now.AddDays(-10), 100, 1_000, 1_000, 3, 99);

        /* Two databases ran and neither has a baseline. Another one has a baseline and did not run. */
        await SeedAsync(now.AddHours(-40), 100, 1_000, 1_000, 4, 50, database: "IdleDb");
        await SeedAsync(now.AddMinutes(-30), 100, 9_000_000, 9_000_000, 5, 7, database: "NewDb");
        var nothing = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal("unavailable", nothing.GetProperty("status").GetString());
        Assert.Contains("NOT a clean bill of health", nothing.GetProperty("message").GetString(), StringComparison.Ordinal);

        /* Query 1 is compared. Query 2 only timed out in the baseline and query 3 is new, so neither has a cost to compare with. */
        await SeedAsync(now.AddHours(-40), 100, 1_000, 1_000, 4, 1);
        await SeedAsync(now.AddMinutes(-30), 100, 1_000, 1_000, 5, 1);
        await SeedAsync(now.AddHours(-40), 1, 1_000, 1_000, 4, 2, executionType: "Aborted");
        await SeedAsync(now.AddMinutes(-30), 100, 9_000_000, 9_000_000, 5, 2);
        await SeedAsync(now.AddMinutes(-30), 100, 9_000_000, 9_000_000, 5, 3);
        var partly = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        var text = partly.GetProperty("message").GetString()!;
        Assert.Equal("empty", partly.GetProperty("status").GetString());
        Assert.Contains("not an all-clear for the databases without one", text, StringComparison.Ordinal);
        Assert.Equal(3, partly.GetProperty("hints").GetProperty("queries_without_baseline").GetInt64());
        Assert.Equal(new[] { "NewDb" }, partly.GetProperty("hints").GetProperty("databases_not_compared").EnumerateArray().Select(d => d.GetString()));
        Assert.DoesNotContain(QueryStoreRegressionRules.QueryHistoryRead, text, StringComparison.Ordinal);

        /* The filter names a compared database, so the other one is no gap of this answer. */
        var filtered = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24, database_name: Db));
        Assert.Equal(2, filtered.GetProperty("hints").GetProperty("queries_without_baseline").GetInt64());
        Assert.Equal(0, filtered.GetProperty("hints").GetProperty("databases_not_compared").GetArrayLength());

        /* The text sends the reader to get_query_store_top for them. */
        var top = await McpQueryTools.GetQueryStoreTop(service, _serverManager, ServerName, 24);
        Assert.Equal(new long[] { 2, 3, 7 }, Root(top).GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("query_id").GetInt64()).Where(id => id != 1).Order());

        /* Queries 5 and 8 took an old id, and 8 is the only one of its database. Query 4 is one statement under a new hash, so it is compared. */
        foreach (var (id, database, oldText) in new[] { (4, Db, "SELECT new"), (5, Db, "SELECT old"), (8, "ReusedDb", "SELECT old") })
        {
            await SeedAsync(now.AddHours(-40), 100, 1_000, 1_000, 4, id, database, queryHash: "0xA", queryText: oldText);
            await SeedAsync(now.AddMinutes(-30), 100, id == 4 ? 1_000 : 9_000_000, id == 4 ? 1_000 : 9_000_000, 5, id, database, queryHash: "0xB", queryText: "SELECT new");
        }

        var reused = Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        Assert.Equal("empty", reused.GetProperty("status").GetString());
        Assert.Equal(5, reused.GetProperty("hints").GetProperty("queries_without_baseline").GetInt64());
        Assert.Equal(new[] { "NewDb", "ReusedDb" }, reused.GetProperty("hints").GetProperty("databases_not_compared").EnumerateArray().Select(d => d.GetString()));
    }

    /// <summary>#14517: the all-clear outlives a failure of the read that names its gaps, and says so. A cancelled one is no all-clear.</summary>
    [Fact]
    public async Task AnAllClear_WhoseGapsCouldNotBeRead_StaysAndSaysSo()
    {
        var now = Truncate(DateTime.UtcNow);
        await WatchedRuns.SeedAsync(_duckDb, _serverId, ServerName, "query_store", 24);
        await SeedAsync(now.AddDays(-10), 100, 1_000, 1_000, 3, 99);
        await SeedAsync(now.AddHours(-40), 100, 1_000, 1_000, 4, 1);
        await SeedAsync(now.AddMinutes(-30), 100, 1_000, 1_000, 5, 1);

        /* Fails one connection of the call at a time: the one that reads the gaps is among them. */
        async Task<JsonElement> FailingAsync(int at, Exception failure)
        {
            var opened = 0;
            var service = new LocalDataService(_duckDb) { ConnectionOpened = _ => { if (++opened == at) throw failure; } };
            return Root(await McpQueryTools.GetQueryStoreRegressions(service, _serverManager, ServerName, 24));
        }

        static bool Unread(JsonElement answer) =>
            answer.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object && hints.TryGetProperty(QueryStoreRegressionRules.NotComparedUnreadHint, out _);
        var (position, unread) = (0, default(JsonElement));
        while (position < 30 && !Unread(unread = await FailingAsync(++position, new InvalidOperationException("planted failure"))))
        {
        }

        Assert.True(Unread(unread), "No failed connection gave the answer whose gaps were not read.");
        var text = unread.GetProperty("message").GetString()!;
        Assert.Equal("empty", unread.GetProperty("status").GetString());
        Assert.Contains("this is the all-clear for this read", text, StringComparison.Ordinal);
        Assert.Contains(QueryStoreRegressionRules.NotComparedUnreadSentence, text, StringComparison.Ordinal);
        Assert.False(unread.GetProperty("hints").TryGetProperty("queries_without_baseline", out _), text);

        Exception? thrown = null;
        JsonElement cancelled = default;
        try { cancelled = await FailingAsync(position, new OperationCanceledException()); }
        catch (OperationCanceledException ex) { thrown = ex; }
        Assert.True(thrown is not null || cancelled.GetProperty("status").GetString() == "error", cancelled.ToString());
    }

    private async Task SeedAsync(
        DateTime collectionTime, long executions, long avgDurationUs, long avgCpuUs, long intervalId, long queryId = 1, string database = Db, string executionType = "Regular", string? queryHash = null,
        string? queryText = "SELECT * FROM dbo.Widgets")
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, last_execution_time, query_hash)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = 9L });
        cmd.Parameters.Add(new DuckDBParameter { Value = executionType });
        cmd.Parameters.Add(new DuckDBParameter { Value = executions });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgDurationUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = 100L });
        cmd.Parameters.Add(new DuckDBParameter { Value = intervalId });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)queryText ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)queryHash ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }
}
