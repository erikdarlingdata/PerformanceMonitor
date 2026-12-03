/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10260 (#10200): one plan_id can carry two query_plan_hash values (Query Store renumbers its ids after a clear, a restore or a drop and
/// recreate of a same-named database). Each hash is its own plan, so the plan regression reads cost a plan_id's two hashes as two groups,
/// each on its own rows, and not as one blend of a cheap plan and an expensive one. The store holds one plan_id whose older interval carries
/// one hash and whose newer interval carries another, written first so a read that takes the first row it meets sees the older hash.
/// </summary>
public sealed class PlanIdWithTwoHashesTests : IDisposable
{
    private const int ServerId = 10200;
    private const int Runs = 10;
    private static readonly DateTime Now = Whole(DateTime.UtcNow);
    private static readonly DateTime Old = Now.AddDays(-5);
    private static readonly DateTime Recent = Now.AddHours(-1);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public PlanIdWithTwoHashesTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static DateTime Whole(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = "TestSrv",
        TimeRangeStart = Now.AddHours(-4),
        TimeRangeEnd = Now,
    };

    private string Row(long plan, string? hash, long interval, DateTime collected, DateTime lastExec, long executions, double cpu, bool nullTime = false, long query = 1) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, replica_role, avg_rowcount)
VALUES ({_nextId++}, {Ts(collected)}, {ServerId}, 'TestSrv', 'Db1', {query}, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {(nullTime ? "NULL" : Ts(lastExec))},
     'SELECT 1 FROM dbo.t', '0xQ1', {executions}, {cpu.ToString(System.Globalization.CultureInfo.InvariantCulture)},
     {(cpu + 20000).ToString(System.Globalization.CultureInfo.InvariantCulture)}, {(hash is null ? "NULL" : $"'{hash}'")}, false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, NULL, 10)";

    /// <summary>
    /// Query 1: plan 1 carries 0xAAA in an old interval (20,000 us a call) and 0xBBB in a newer one (400,000 us a call), 100 executions each.
    /// Plan 2 carries 0xAAA only (20,000). The 0xBBB group is plan 1's newer rows alone and the 0xAAA group is the rows of plan 1 and plan 2
    /// that carry it, so the regression is 400,000 against 20,000, a factor of 20. One cost for plan 1 over both its hashes would be 210,000
    /// (a factor of 10.5). With <paramref name="nullTimeRow"/>, a second 0xAAA row of plan 1 has no last_execution_time: the reads' window
    /// filter leaves it out. With <paramref name="onePlanId"/>, query 2 holds one plan_id, 5, that carries 0xAAA in an old interval (20,000)
    /// and 0xBBB in a newer one (400,000): the plan_id is both groups' plan, and the two hashes are all there is to compare.
    /// </summary>
    private void Seed(bool nullTimeRow = false, bool onePlanId = false)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        var rows = new List<string>
        {
            Row(plan: 1, hash: "0xAAA", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000),
            Row(plan: 1, hash: "0xBBB", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 400_000),
            Row(plan: 2, hash: "0xAAA", interval: 2, collected: Old.AddHours(2).AddMinutes(1), lastExec: Old.AddHours(2), executions: 100, cpu: 20_000),
        };
        if (nullTimeRow)
            rows.Add(Row(plan: 1, hash: "0xAAA", interval: 12, collected: Recent.AddMinutes(2), lastExec: Recent, executions: 100, cpu: 20_000, nullTime: true));
        if (onePlanId)
        {
            rows.Add(Row(plan: 5, hash: "0xAAA", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000, query: 2));
            rows.Add(Row(plan: 5, hash: "0xBBB", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 400_000, query: 2));
        }
        foreach (var sql in rows)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ThePlanRegressionCostRead_CostsAPlanIdsTwoHashesAsTwoGroups_OnEveryRun(bool nullTimeRow)
    {
        Seed(nullTimeRow);
        var context = Context();
        var token = TestContext.Current.CancellationToken;

        var runs = new List<List<DuckDbFactCollector.PlanRegressionCandidate>>();
        for (var i = 0; i < Runs; i++)
            runs.Add(await ReadCostAsync(context, token));

        /* The 0xBBB group is plan 1's newer rows alone, at 400,000 us a call, and the 0xAAA group is cheapest at 20,000: a blend of plan 1's
           two hashes (210,000, a factor of 10.5) is what one cost for the plan_id would give. */
        var candidate = Assert.Single(runs[0]);
        Assert.Equal(1L, candidate.QueryId);
        Assert.Equal(1L, candidate.LatestPlanId!.Value);
        Assert.Equal(2L, candidate.BestPlanId!.Value);
        Assert.Equal("0xBBB", candidate.LatestHash);
        Assert.Equal("0xAAA", candidate.BestHash);
        Assert.Equal(400_000d, candidate.LatestCpu, 3);
        Assert.Equal(20_000d, candidate.BestCpu, 3);
        Assert.Equal(20d, candidate.RegressionFactor, 3);
        foreach (var run in runs)
            Assert.Equal(runs[0], run);
    }

    [Fact]
    public async Task ThePlanRegressionCostRead_ComparesTheTwoHashesOfOnePlanId_WhenThatIsAllTheQueryHas()
    {
        Seed(onePlanId: true);
        var context = Context();
        var token = TestContext.Current.CancellationToken;

        var candidates = await ReadCostAsync(context, token);

        /* Query 2 has one plan_id. It is a regression only because its two hashes are two groups: costed as one plan there is nothing to compare. */
        var candidate = Assert.Single(candidates, c => c.QueryId == 2L);
        Assert.Equal(5L, candidate.LatestPlanId!.Value);
        Assert.Equal(5L, candidate.BestPlanId!.Value);
        Assert.Equal("0xBBB", candidate.LatestHash);
        Assert.Equal("0xAAA", candidate.BestHash);
        Assert.Equal(400_000d, candidate.LatestCpu, 3);
        Assert.Equal(20_000d, candidate.BestCpu, 3);
        Assert.Equal(20d, candidate.RegressionFactor, 3);
    }

    /// <summary>
    /// Two hash groups that tie break on the hash, as both evidence reads and Darling's fact read do: query 3's two cheapest groups both cost 20,000 us a call, and the lower hash
    /// (0xC31) is the best; query 4's two newest groups share one last execution, and the higher hash (0xR42) is the latest.
    /// </summary>
    [Fact]
    public async Task ThePlanRegressionCostRead_BreaksATieBetweenTwoHashGroupsOnTheHash()
    {
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            foreach (var sql in new[]
            {
                Row(plan: 32, hash: "0xC32", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000, query: 3),
                Row(plan: 31, hash: "0xC31", interval: 2, collected: Old.AddHours(2).AddMinutes(1), lastExec: Old.AddHours(2), executions: 100, cpu: 20_000, query: 3),
                Row(plan: 33, hash: "0xL3", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 400_000, query: 3),
                Row(plan: 43, hash: "0xB4", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000, query: 4),
                Row(plan: 41, hash: "0xR41", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 380_000, query: 4),
                Row(plan: 42, hash: "0xR42", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 400_000, query: 4),
            })
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }
        }

        var candidates = await ReadCostAsync(Context(), TestContext.Current.CancellationToken);

        var tiedBest = Assert.Single(candidates, c => c.QueryId == 3L);
        Assert.Equal("0xC31", tiedBest.BestHash);
        Assert.Equal(31L, tiedBest.BestPlanId!.Value);
        Assert.Equal("0xL3", tiedBest.LatestHash);
        var tiedLatest = Assert.Single(candidates, c => c.QueryId == 4L);
        Assert.Equal("0xR42", tiedLatest.LatestHash);
        Assert.Equal(42L, tiedLatest.LatestPlanId!.Value);
        Assert.Equal("0xB4", tiedLatest.BestHash);
    }

    /// <summary>
    /// The drill-down breaks the cost read's ties the same way, so the card names the fact's hashes (Darling's rows 800 and 810, in its live test). Query 800's two cheapest
    /// groups (0xC81, 0xC82) both cost 100 us a call and query 820's (0xC91, 0xC92) too, the lower hash the best: in 800 the best is the lower plan_id, in 820 the higher. Query
    /// 810's two newest groups (0xR81, 0xR82) share one last execution and query 830's (0xR91, 0xR92) too, the higher hash the latest: in 810 the latest is the higher plan_id,
    /// in 830 the lower. Each winner is seeded second. So an order that follows the plan_id, or the order the rows were written, leaves at least one query's pick wrong.
    /// In 800 and 820 the best group is the newer of the two, so query 840's best (0xD91, the higher plan_id, seeded second) is the older, and its latest hash (0x0A9)
    /// sorts first: an order that follows the last execution leaves 840's pick wrong. Each row below is <c>query|latest hash|best hash|best plan_id</c>. Each hash here is
    /// held by one plan_id, so the best plan_id agrees too; where one hash is held by more than one plan_id the fact names its busiest plan_id and the drill-down its newest
    /// unshared one, and this test does not compare those. A reversed tie break fails this test; a removed one fails only through the order DuckDB happens to give
    /// equal sort keys, which it does not promise, so a removal's failure is not a guarantee.
    /// </summary>
    [Fact]
    public async Task TheRegressedQueriesDrillDown_BreaksATieBetweenTwoHashGroupsAsTheCostReadDoes()
    {
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            foreach (var sql in new[]
            {
                Row(plan: 8002, hash: "0xC82", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 600, cpu: 100, query: 800),
                Row(plan: 8001, hash: "0xC81", interval: 2, collected: Old.AddHours(2).AddMinutes(1), lastExec: Old.AddHours(2), executions: 600, cpu: 100, query: 800),
                Row(plan: 8003, hash: "0xL8", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 40_000, cpu: 1000, query: 800),
                Row(plan: 8201, hash: "0xC92", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 600, cpu: 100, query: 820),
                Row(plan: 8202, hash: "0xC91", interval: 2, collected: Old.AddHours(2).AddMinutes(1), lastExec: Old.AddHours(2), executions: 600, cpu: 100, query: 820),
                Row(plan: 8203, hash: "0xL9", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 40_000, cpu: 1000, query: 820),
                Row(plan: 8103, hash: "0xB81", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 600, cpu: 100, query: 810),
                Row(plan: 8101, hash: "0xR81", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 40_000, cpu: 900, query: 810),
                Row(plan: 8102, hash: "0xR82", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 40_000, cpu: 1000, query: 810),
                Row(plan: 8303, hash: "0xB83", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 600, cpu: 100, query: 830),
                Row(plan: 8302, hash: "0xR91", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 40_000, cpu: 900, query: 830),
                Row(plan: 8301, hash: "0xR92", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 40_000, cpu: 1000, query: 830),
                Row(plan: 8401, hash: "0xD92", interval: 2, collected: Old.AddHours(2).AddMinutes(1), lastExec: Old.AddHours(2), executions: 600, cpu: 100, query: 840),
                Row(plan: 8402, hash: "0xD91", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 600, cpu: 100, query: 840),
                Row(plan: 8403, hash: "0x0A9", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 40_000, cpu: 1000, query: 840),
            })
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }
        }

        var queries = new[] { 800L, 810L, 820L, 830L, 840L };
        var candidates = await ReadCostAsync(Context(), TestContext.Current.CancellationToken);
        var fact = string.Join("\n", queries.Select(q => Assert.Single(candidates, c => c.QueryId == q))
            .Select(c => $"{c.QueryId}|{c.LatestHash}|{c.BestHash}|{c.BestPlanId}"));
        Assert.Equal("800|0xL8|0xC81|8001\n810|0xR82|0xB81|8103\n820|0xL9|0xC91|8202\n830|0xR92|0xB83|8303\n840|0x0A9|0xD91|8402", fact);

        for (var i = 0; i < Runs; i++)
        {
            var rows = await ReadDrillDownRowsAsync();
            var drillDown = string.Join("\n", queries.Select(q => RowOf(rows, q)).Select(r => string.Join("|",
                r.GetProperty("query_id").GetInt64().ToString(System.Globalization.CultureInfo.InvariantCulture),
                r.GetProperty("latest_plan_hash").GetString(),
                r.GetProperty("best_plan_hash").GetString(),
                r.GetProperty("best_plan_id").GetInt64().ToString(System.Globalization.CultureInfo.InvariantCulture))));
            Assert.Equal(fact, drillDown);
        }
    }

    private async Task<List<DuckDbFactCollector.PlanRegressionCandidate>> ReadCostAsync(AnalysisContext context, System.Threading.CancellationToken token)
    {
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14), token);
        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        return await DuckDbFactCollector.ReadPlanRegressionCandidatesAsync(connection, context, plan, DuckDbFactCollector.PlanRegressionCostSql);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRegressedQueriesDrillDown_CostsAPlanIdsTwoHashesAsTwoGroups_OnEveryRun(bool nullTimeRow)
    {
        Seed(nullTimeRow);
        var context = Context();

        var runs = new List<List<string>>();
        for (var i = 0; i < Runs; i++)
        {
            var plan = await _duckDb.PlanArchiveReadAsync(
                System.Threading.CancellationToken.None,
                new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart),
                new ArchiveWindow("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14)));
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync();
            runs.Add((await DrillDownCollector.ReadRegressedQueriesAsync(connection, context, plan, databases: null))
                .Select(r => JsonSerializer.Serialize(r.Item)).ToList());
        }

        var row = JsonDocument.Parse(Assert.Single(runs[0])).RootElement;
        Assert.Equal(1L, row.GetProperty("query_id").GetInt64());
        Assert.Equal("0xBBB", row.GetProperty("latest_plan_hash").GetString());
        Assert.Equal("0xAAA", row.GetProperty("best_plan_hash").GetString());
        Assert.Equal(2L, row.GetProperty("best_plan_id").GetInt64());
        /* Each group on its own rows: 0xBBB is plan 1's newer interval (400,000 us a call), not a blend with its 0xAAA interval (210,000). */
        Assert.Equal(400_000d, row.GetProperty("latest_cpu_per_exec_us").GetDouble(), 3);
        Assert.Equal(20_000d, row.GetProperty("best_cpu_per_exec_us").GetDouble(), 3);
        Assert.Equal(20d, row.GetProperty("regression_factor").GetDouble(), 3);
        foreach (var run in runs)
            Assert.Equal(runs[0], run);
    }

    private async Task<List<object>> ReadDrillDownRowsAsync()
    {
        var context = Context();
        var plan = await _duckDb.PlanArchiveReadAsync(
            System.Threading.CancellationToken.None,
            new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart),
            new ArchiveWindow("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14)));
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        return (await DrillDownCollector.ReadRegressedQueriesAsync(connection, context, plan, databases: null)).Select(r => r.Item).ToList();
    }

    private static JsonElement RowOf(List<object> rows, long queryId) =>
        JsonSerializer.SerializeToElement(rows).EnumerateArray().Single(r => r.GetProperty("query_id").GetInt64() == queryId);

    /// <summary>The finding the card is built from: the drill-down's own rows, rendered by the one renderer both apps share.</summary>
    private static string Render(List<object> rows) =>
        FactRemediation.GenerateForFinding(new AnalysisFinding
        {
            FindingId = 1,
            AnalysisTime = Now,
            ServerId = ServerId,
            ServerName = "TestSrv",
            DatabaseName = "Db1",
            TimeRangeStart = Now.AddHours(-4),
            TimeRangeEnd = Now,
            Severity = 1.6,
            Confidence = 1.0,
            Category = "queries",
            StoryPath = "PLAN_REGRESSION",
            StoryPathHash = "hash_PLAN_REGRESSION",
            StoryText = "story",
            RootFactKey = "PLAN_REGRESSION",
            DrillDown = new Dictionary<string, object> { ["regressed_queries"] = rows },
        }) ?? "";

    /// <summary>
    /// Query 3: plan 8 carries the cheap hash 0xAAA in an old interval and the costly hash 0xBBB in a newer one, and plan 7 carries 0xAAA alone.
    /// The best hash is 0xAAA. Plan 8 is also the id of the 0xBBB plan, so a force by 8 can name the costly plan, and it is the larger id: the
    /// best plan's own id is 7, and the card says that it was picked from among ids another hash also holds.
    /// </summary>
    private void SeedASharedIdThatIsTheNewest()
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in new[]
        {
            Row(plan: 7, hash: "0xAAA", interval: 3, collected: Old.AddHours(3).AddMinutes(1), lastExec: Old.AddHours(3), executions: 100, cpu: 20_000, query: 3),
            Row(plan: 8, hash: "0xAAA", interval: 4, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000, query: 3),
            Row(plan: 8, hash: "0xBBB", interval: 14, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 400_000, query: 3),
        })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    [Fact]
    public async Task TheRegressedQueriesDrillDown_NamesTheBestHashsOwnPlanId_NotTheLargerIdAnotherHashShares_AndTheCardNotesItWasPicked()
    {
        SeedASharedIdThatIsTheNewest();
        var rows = await ReadDrillDownRowsAsync();

        var row = RowOf(rows, 3);
        Assert.Equal("0xAAA", row.GetProperty("best_plan_hash").GetString());
        Assert.Equal(7L, row.GetProperty("best_plan_id").GetInt64());
        Assert.True(row.GetProperty("best_plan_forceable").GetBoolean());
        Assert.Equal("", row.GetProperty("best_plan_withheld_reason").GetString());
        Assert.True(row.GetProperty("best_plan_id_shared").GetBoolean());

        /* Through the shared renderer: the statement forces the best plan's own id, and the note beside it says the id was picked from among
           ids that name more than one plan. */
        var sql = Render(rows);
        Assert.Contains("-- query_id = 3, forcing plan_id = 7", sql, StringComparison.Ordinal);
        Assert.Contains("is also the plan_id of a different plan of this query", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("forcing plan_id = 8", sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheRegressedQueriesDrillDown_WithholdsATargetWhoseEveryIdAnotherHashShares_AndTheCardNamesNoPlanId()
    {
        Seed(onePlanId: true);
        var rows = await ReadDrillDownRowsAsync();

        /* Query 2 has one plan_id, 5, that carries both hashes: the best hash has no id of its own to force by. */
        var row = RowOf(rows, 2);
        Assert.Equal("0xAAA", row.GetProperty("best_plan_hash").GetString());
        Assert.Equal(0L, row.GetProperty("best_plan_id").GetInt64());
        Assert.False(row.GetProperty("best_plan_forceable").GetBoolean());
        Assert.Equal("plan_id_reused", row.GetProperty("best_plan_withheld_reason").GetString());
        Assert.True(row.GetProperty("best_plan_id_shared").GetBoolean());

        var sql = Render(rows);
        Assert.Contains("-- query_id = 2, no plan_id is offered as a force", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("-- query_id = 2, forcing plan_id", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("@query_id = 2", sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheRegressedQueriesDrillDown_ARowWhoseIdsAreEachOneHashsAlone_IsForceableAndNotMarkedShared()
    {
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            /* Query 4: plan 9 carries the cheap hash alone and plan 10 the costly hash alone. */
            foreach (var sql in new[]
            {
                Row(plan: 9, hash: "0xAAA", interval: 5, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000, query: 4),
                Row(plan: 10, hash: "0xBBB", interval: 15, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 400_000, query: 4),
            })
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }
        }

        var rows = await ReadDrillDownRowsAsync();

        var row = RowOf(rows, 4);
        Assert.Equal(9L, row.GetProperty("best_plan_id").GetInt64());
        Assert.True(row.GetProperty("best_plan_forceable").GetBoolean());
        Assert.Equal("", row.GetProperty("best_plan_withheld_reason").GetString());
        Assert.False(row.GetProperty("best_plan_id_shared").GetBoolean());

        var sql2 = Render(rows);
        Assert.Contains("-- query_id = 4, forcing plan_id = 9", sql2, StringComparison.Ordinal);
        Assert.DoesNotContain("is also the plan_id of a different plan of this query", sql2, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheRegressedQueriesDrillDown_LeavesAGroupWithNoHashOutOfThePlans_SoTheNewestHashedPlanIsTheLatest()
    {
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            /* Query 5: the newest rows carry no hash. A group with no hash is not a plan: the costly hashed plan is the latest and the compare is
               0xBBB against 0xAAA. Were the no-hash group a plan it would be the newest, and a NULL hash is never different from another. */
            foreach (var sql in new[]
            {
                Row(plan: 11, hash: "0xAAA", interval: 6, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000, query: 5),
                Row(plan: 12, hash: "0xBBB", interval: 16, collected: Recent.AddMinutes(1), lastExec: Recent.AddMinutes(-30), executions: 100, cpu: 400_000, query: 5),
                Row(plan: 13, hash: null, interval: 26, collected: Recent.AddMinutes(2), lastExec: Recent, executions: 100, cpu: 400_000, query: 5),
            })
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }
        }

        var row = RowOf(await ReadDrillDownRowsAsync(), 5);

        Assert.Equal("0xBBB", row.GetProperty("latest_plan_hash").GetString());
        Assert.Equal("0xAAA", row.GetProperty("best_plan_hash").GetString());
        Assert.Equal(11L, row.GetProperty("best_plan_id").GetInt64());
        Assert.True(row.GetProperty("best_plan_forceable").GetBoolean());
        Assert.False(row.GetProperty("best_plan_id_shared").GetBoolean());
    }

    /// <summary>
    /// The force target's three columns for a best hash that has no <c>plan_pick</c> group, through the drill-down's own expressions and join over a hand-made
    /// <c>top_rows</c> and <c>plan_pick</c>: rows cannot reach that case, since both read the statement's one <c>plan_agg</c>. These are the rows Darling's
    /// <c>PlanIdWithTwoHashesLiveTests</c> runs its drill-down's through, and the answer is Darling's: no group is plan_id 0, not forceable,
    /// <c>plan_id_unconfirmed</c>; a group with an id offers it; a group whose ids another hash holds is <c>plan_id_reused</c>.
    /// </summary>
    [Fact]
    public void TheDrillDownTarget_OfABestHashWithNoPlanPickGroup_IsWithheldAsUnconfirmed_AsDarlingsIs()
    {
        var sql = @"WITH top_rows (database_name, query_id, query_hash, replica_role, best_plan_hash) AS
(
    VALUES ('db', 1::BIGINT, '0xQ1', NULL::VARCHAR, '0xB1'), ('db', 2, '0xQ2', NULL, '0xB2'), ('db', 3, '0xQ3', NULL, '0xB3')
),
plan_pick (database_name, query_id, query_hash, replica_role, query_plan_hash, hash_groups, plan_id, reused) AS
(
    VALUES ('db', 2::BIGINT, '0xQ2', NULL::VARCHAR, '0xB2', 1::BIGINT, 802::BIGINT, FALSE), ('db', 3, '0xQ3', NULL, '0xB3', 2, NULL, TRUE)
)
SELECT
    t.query_id,
    " + DrillDownCollector.BestPlanIdSql + @",
    " + DrillDownCollector.BestPlanForceableSql + @",
    " + DrillDownCollector.BestPlanWithheldSql + @"
FROM top_rows AS t
" + DrillDownCollector.BestPlanJoin + @"
ORDER BY t.query_id";
        using var connection = new DuckDB.NET.Data.DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        var rows = new List<string>();
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                var values = new string[reader.FieldCount];
                for (var i = 0; i < reader.FieldCount; i++)
                    values[i] = reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture) ?? "";
                rows.Add(string.Join("|", values));
            }
        }

        var expected = new[] { "1|0|False|plan_id_unconfirmed", "2|802|True|<null>", "3|0|False|plan_id_reused" };
        Assert.Equal(expected, rows);
    }
}
