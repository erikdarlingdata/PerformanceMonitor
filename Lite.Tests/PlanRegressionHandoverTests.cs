/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11246: the regressed-queries drill-down shows the window the PLAN_REGRESSION fact scored, and takes the fact pass's kept rows instead of
/// reading the Query Store a second time. A read whose end is the clock ends the fact's window at the newest row the store holds, which is
/// earlier than the context's end, so the fact's window starts earlier than the drill-down's own did. The seed holds one query whose cheap
/// plan ran only in that sliver: the fact scores it, and a drill-down over its own window cannot see the cheap plan.
/// </summary>
public sealed class PlanRegressionHandoverTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 39110;
    private const string ServerName = "RegrHandoverSrv";
    private const int RegressedQueries = 6;
    private const long SliverQueryId = 900;

    private static readonly DateTime PeriodEnd =
        DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);

    /// <summary>The read's end is two hours past the newest row, as a read made some time after the last collection ends.</summary>
    private static readonly DateTime ReadEnd = PeriodEnd.AddHours(2);

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public PlanRegressionHandoverTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    private static AnalysisContext NewContext() => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = ReadEnd.AddHours(-4),
        TimeRangeEnd = ReadEnd,
        WindowEndsAtClock = true,
    };

    [Fact]
    public async Task WithTheHandover_TheDrillDownReadsNoQueryStore_AndTheReplyIsAFreshReadOverTheFactsWindow()
    {
        await SeedAsync();

        var pass = NewContext();
        var fact = (await new DuckDbFactCollector(_duckDb).CollectFactsAsync(pass)).Single(f => f.Key == "PLAN_REGRESSION");
        Assert.Contains(pass.PlanRegressionOffenders!, o => o.QueryId == SliverQueryId);
        Assert.Equal(RegressedQueries + 1, fact.Metadata["offender_count"]);

        var reads = new List<string>();
        var handed = await DrillDownRowsAsync(pass, reads);
        Assert.Empty(reads);

        /* A read over the fact's window, from a context that only carries the window: the reply the statement gives for it. */
        var fresh = NewContext();
        fresh.PlanRegressionOffenders = pass.PlanRegressionOffenders;
        PlanRegressionHandover.SetWindow(fresh, PlanRegressionHandover.For(pass)!.Window!.Value);
        var freshReads = new List<string>();
        var read = await DrillDownRowsAsync(fresh, freshReads);

        Assert.NotEmpty(freshReads);
        Assert.Equal(5, handed.Count);
        Assert.Equal(SliverQueryId, handed[0].GetProperty("query_id").GetInt64());
        Assert.Equal(read.Select(r => r.GetRawText()), handed.Select(r => r.GetRawText()));
    }

    [Fact]
    public async Task APassWithNothingHandedOver_ReadsTheQueryStore_OverTheFactsWindowWhenItIsKnown()
    {
        await SeedAsync();

        var pass = NewContext();
        await new DuckDbFactCollector(_duckDb).CollectFactsAsync(pass);
        var factWindow = PlanRegressionHandover.For(pass)!.Window!.Value;

        /* The fact's window is known, its rows are not (a family left out at its deadline, a fault): the read runs (a statement for each database), over that window. */
        var windowOnly = NewContext();
        PlanRegressionHandover.SetWindow(windowOnly, factWindow);
        var reads = new List<string>();
        var rows = await DrillDownRowsAsync(windowOnly, reads);
        Assert.NotEmpty(reads);
        Assert.Contains(rows, r => r.GetProperty("query_id").GetInt64() == SliverQueryId);

        /* Not even the window: the read the drill-down always made, over the context's own window, which cannot see the sliver's cheap plan. */
        var neither = NewContext();
        var ownReads = new List<string>();
        var own = await DrillDownRowsAsync(neither, ownReads);
        Assert.NotEmpty(ownReads);
        Assert.DoesNotContain(own, r => r.GetProperty("query_id").GetInt64() == SliverQueryId);
    }

    [Fact]
    public async Task OnAClockRead_TheFactsWindowIsEarlierThanTheContexts_AndTheDrillDownShowsTheFactsRow()
    {
        await SeedAsync();

        var pass = NewContext();
        await new DuckDbFactCollector(_duckDb).CollectFactsAsync(pass);
        var window = PlanRegressionHandover.For(pass)!.Window!.Value;

        /* The newest row is older than the read's end, so the fact's window ends there and starts that much earlier. */
        Assert.True(window.ScanEnd < pass.TimeRangeEnd);
        Assert.Equal(pass.TimeRangeEnd - window.ScanEnd, pass.TimeRangeStart.AddDays(-14) - window.ScanStart);

        /* The drill-down names the best plan only the sliver holds: the row the fact scored. */
        var rows = await DrillDownRowsAsync(pass, []);
        var sliver = rows.Single(r => r.GetProperty("query_id").GetInt64() == SliverQueryId);
        Assert.StartsWith("0xCHEAP", sliver.GetProperty("best_plan_hash").GetString());
    }

    /// <summary>
    /// #11246: the parameter sensitivity flag on a handover pass comes from the narrow read, which renumbers the shared statement's parameters
    /// and scopes it to the kept rows' hashes. The fact pass and the drill-down run on ONE context, so the handover is taken (no regression read
    /// runs). A query whose plan cache row carries the detector's firing signature, compiled before the window, is flagged. The others are not.
    /// </summary>
    [Fact]
    public async Task WithTheHandover_TheParameterSensitivityFlag_IsTrueForTheFlaggedQueriesAndFalseForTheRest()
    {
        await SeedAsync();
        /* Flagged: the sliver (database 0), query 4 (database 0) and query 3 (database 1). Query 5 and 6 carry the plan cache rows of a quiet plan. */
        await SeedCacheAsync(DatabaseFor(SliverQueryId), "0xQH" + SliverQueryId, firing: true);
        await SeedCacheAsync(DatabaseFor(4), "0xQH4", firing: true);
        await SeedCacheAsync(DatabaseFor(3), "0xQH3", firing: true);
        await SeedCacheAsync(DatabaseFor(5), "0xQH5", firing: false);
        await SeedCacheAsync(DatabaseFor(6), "0xQH6", firing: false);

        var flags = await HandedFlagsAsync();

        Assert.True(flags[SliverQueryId]);
        Assert.True(flags[4]);
        Assert.True(flags[3]);
        Assert.False(flags[5]);
        Assert.False(flags[6]);
    }

    /// <summary>
    /// The flag is per (database, query_hash). The narrow read scopes both databases and every kept hash at once, so a hash that fires in one
    /// database comes back beside the same hash in another: only the query that lives in the firing database is flagged.
    /// </summary>
    [Fact]
    public async Task WithTheHandover_TheParameterSensitivityFlag_FollowsTheDatabaseTheHashFiredIn()
    {
        await SeedAsync();
        /* Query 6 fires in its own database. Query 4 (database 0) and query 3 (database 1) share their hashes with firing rows of the OTHER database. */
        await SeedCacheAsync(DatabaseFor(6), "0xQH6", firing: true);
        await SeedCacheAsync(DatabaseFor(5), "0xQH4", firing: true);
        await SeedCacheAsync(DatabaseFor(4), "0xQH3", firing: true);
        await SeedCacheAsync(DatabaseFor(4), "0xQH4", firing: false);
        await SeedCacheAsync(DatabaseFor(3), "0xQH3", firing: false);

        var flags = await HandedFlagsAsync();

        Assert.True(flags[6]);
        Assert.False(flags[4]);
        Assert.False(flags[3]);
        Assert.False(flags[5]);
        Assert.False(flags[SliverQueryId]);
    }

    /// <summary>The fact pass and the drill-down on one context, the handover asserted, and each returned row's flag by query id.</summary>
    private async Task<Dictionary<long, bool>> HandedFlagsAsync()
    {
        var pass = NewContext();
        await new DuckDbFactCollector(_duckDb).CollectFactsAsync(pass);

        var reads = new List<string>();
        var rows = await DrillDownRowsAsync(pass, reads);
        Assert.Empty(reads);
        Assert.Equal(5, rows.Count);

        return rows.ToDictionary(r => r.GetProperty("query_id").GetInt64(), r => r.GetProperty("parameter_sensitivity_cofired").GetBoolean());
    }

    /* One plan cache row, compiled three days before the window: the parameter sensitivity floors are met by a dearest run of 20 s against a cheapest of 20 ms. */
    private async Task SeedCacheAsync(string database, string queryHash, bool firing)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     creation_time, execution_count, min_worker_time, max_worker_time, min_grant_kb, max_grant_kb,
     min_spills, max_spills, query_text, delta_execution_count)
VALUES ($1, $2, $3, $4, $5, $6, 'PH' || $6, $7, 5000, 20000, $8, 1024, 1048576, 0, 50, 'cache text', 500)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = PeriodEnd.AddMinutes(-5) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = ReadEnd.AddHours(-4).AddDays(-3) });
        cmd.Parameters.Add(new DuckDBParameter { Value = firing ? 20_000_000L : 20_000L });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<List<JsonElement>> DrillDownRowsAsync(AnalysisContext context, List<string> regressionReads)
    {
        var finding = new AnalysisFinding
        {
            RootFactKey = "PLAN_REGRESSION",
            StoryPath = "PLAN_REGRESSION",
            PathKeys = ["PLAN_REGRESSION"],
            Severity = 1.0,
        };

        var collector = new DrillDownCollector(_duckDb)
        {
            StatementObserver = (name, text) =>
            {
                if (name == "regressed_queries") lock (regressionReads) regressionReads.Add(text);
            },
        };
        await collector.EnrichFindingsAsync([finding], context);

        if (finding.DrillDown is null || !finding.DrillDown.TryGetValue("regressed_queries", out var raw))
            return [];

        return [.. JsonSerializer.SerializeToElement(raw).EnumerateArray()];
    }

    private static string DatabaseFor(long queryId) => "RegrHandoverDb" + (queryId % 2);

    /* Regressed query q (1..6): a cheap plan that ran days back and a costlier plan still running at the newest row. The sliver query: the
       same, but its cheap plan's last run is before the context's 14-day start and inside the fact's. */
    private async Task SeedAsync()
    {
        var windowStart = ReadEnd.AddHours(-4);
        for (long q = 1; q <= RegressedQueries; q++)
        {
            await SeedPlanAsync(q, planId: (q * 10) + 1, "0xCHEAP" + q, cpuUs: 100_000, firstIntervalId: 1, lastExec: PeriodEnd.AddDays(-5));
            await SeedPlanAsync(q, planId: (q * 10) + 2, "0xCOSTLY" + q, cpuUs: 100_000 * (2 + (q / 2.0)), firstIntervalId: 11, lastExec: PeriodEnd);
        }

        await SeedPlanAsync(SliverQueryId, planId: 9001, "0xCHEAP" + SliverQueryId, cpuUs: 100_000, firstIntervalId: 1,
            lastExec: windowStart.AddDays(-14).AddHours(-1));
        await SeedPlanAsync(SliverQueryId, planId: 9002, "0xCOSTLY" + SliverQueryId, cpuUs: 100_000 * 12, firstIntervalId: 11, lastExec: PeriodEnd);
    }

    private async Task SeedPlanAsync(long queryId, long planId, string planHash, double cpuUs, long firstIntervalId, DateTime lastExec)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        for (var interval = 0; interval < 2; interval++)
        {
            var firstExec = lastExec.AddHours(-(2 - interval));
            for (var collection = 1; collection <= 2; collection++)
            {
                using var cmd = _seedConn.CreateCommand();
                cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Regular', $8, $9, $10, $11, $12, $13, $14, false, 0, $15, $16, NULL, $17)";
                cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
                cmd.Parameters.Add(new DuckDBParameter { Value = PeriodEnd.AddMinutes(-10 + collection) });
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
                cmd.Parameters.Add(new DuckDBParameter { Value = DatabaseFor(queryId) });
                cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
                cmd.Parameters.Add(new DuckDBParameter { Value = planId });
                cmd.Parameters.Add(new DuckDBParameter { Value = firstExec });
                cmd.Parameters.Add(new DuckDBParameter { Value = lastExec.AddHours(-(1 - interval)) });
                cmd.Parameters.Add(new DuckDBParameter { Value = "0xQH" + queryId });
                cmd.Parameters.Add(new DuckDBParameter { Value = 50L * collection });
                cmd.Parameters.Add(new DuckDBParameter { Value = (long)cpuUs });
                cmd.Parameters.Add(new DuckDBParameter { Value = (long)cpuUs + 20_000 });
                cmd.Parameters.Add(new DuckDBParameter { Value = planHash });
                cmd.Parameters.Add(new DuckDBParameter { Value = firstIntervalId + interval });
                cmd.Parameters.Add(new DuckDBParameter { Value = firstExec });
                cmd.Parameters.Add(new DuckDBParameter { Value = "SELECT " + queryId });
                await cmd.ExecuteNonQueryAsync();
            }
        }
    }
}
