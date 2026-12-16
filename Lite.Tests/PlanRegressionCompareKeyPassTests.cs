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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;
using WindowedPlanRegression = PerformanceMonitorLite.Analysis.DuckDbFactCollector.WindowedPlanRegression;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994: a compare's read of both windows runs its key pass once, in its first hold, or in a hold of its own when the server has a
/// fit of its own compare reads (#11345): the queries with two plans in either window,
/// over every database. The holds after it read their databases' keys from it, filter their scans on those keys' query ids, a
/// database with no such query takes no hold, and a
/// later hold is sized at the row price as well as at the rate the hold before it measured. The rows are the statement's own: each
/// window's candidates and the rows each batch of databases returns, the statement's limit and order included. Holds are counted
/// through the read's seams and their times given to it, never timed.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class PlanRegressionCompareKeyPassTests : IDisposable
{
    private const string ServerName = "KeyPassServer";
    private const int ServerId = 99944;

    /// <summary>A second server of the same store.</summary>
    private const int OtherServerId = ServerId + 1;

    private const int HoursBack = 4;
    private const int BaselineHoursBack = 28;

    /// <summary>A database name that holds a quote and both markers the keyed statement's text is written at.</summary>
    private const string MarkerName = "Odd'/*DB*/ /*KEYS*/";

    /// <summary>The end of the comparison window: an hour ago, so every window is anchored and nothing is stored after it.</summary>
    private static readonly DateTime Anchor = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)).AddHours(-1), DateTimeKind.Unspecified);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_9994_keys_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    /// <summary>The server the rows being seeded belong to.</summary>
    private int _seedServerId = ServerId;

    public PlanRegressionCompareKeyPassTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
        /* Every compare of the class answers through the keyed read: no answered compare starts a bucket build, so a later compare on
           the same server never reads buckets that an earlier compare's build kept while it waited for the compare gate (#9994). The
           class's collection runs alone, so the switch is the class's. */
        DuckDbFactCollector.SetBucketBuildsStartForTests(_duckDb, false);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static string Constant(string value) => "'" + value.Replace("'", "''", StringComparison.Ordinal) + "'";

    private string Row(string database, long query, long plan, string hash, long interval, DateTime collected, DateTime lastExec, long execs, double cpu, string? role) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount, replica_role)
VALUES ({_nextId++}, {Ts(collected)}, {_seedServerId}, '{ServerName}', {Constant(database)}, {query}, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {Ts(lastExec)},
     'SELECT {query} FROM dbo.t{query}', '0xQ{query}', {execs}, {cpu}, {cpu + 20000}, '{hash}', false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, 10,
     {(role is null ? "NULL" : Constant(role))})";

    /// <summary>Two intervals of one plan, each collected twice (the newer snapshot holds more executions), starting at <paramref name="from"/>.</summary>
    private IEnumerable<string> Plan(string database, long query, long plan, string hash, long firstInterval, DateTime from, double cpu, string? role)
    {
        for (var interval = 0; interval < 2; interval++)
        {
            var lastExec = from.AddMinutes(interval * 10);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(1), lastExec, 30, cpu, role);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(2), lastExec, 60, cpu, role);
        }
    }

    /// <summary>What a seeded query's plans do in the two windows.</summary>
    private enum Shape
    {
        /// <summary>The costly second plan starts before the baseline window ends and is still the newest in the comparison window.</summary>
        InBoth,

        /// <summary>The costly second plan starts after the baseline window ends.</summary>
        InComparisonOnly,

        /// <summary>The costly second plan is the newest as the baseline window ends, and the cheap plan runs again before the comparison window ends.</summary>
        InBaselineOnly,

        /// <summary>A second plan that costs what the first does: a query with two plans and no regression.</summary>
        InNeither,

        /// <summary>One plan only, run five days back and again in the comparison window: no query with two plans.</summary>
        OnePlan,
    }

    /// <summary>One query of <paramref name="database"/>: a cheap plan five days back, and what <paramref name="shape"/> says after it.</summary>
    private IEnumerable<string> Query(string database, long query, Shape shape, double costly, string? role = null)
    {
        var cheap = query * 10 + 1;
        var second = query * 10 + 2;
        var rows = Plan(database, query, cheap, "0xCHEAP" + cheap, 1, Anchor.AddDays(-5), 20_000, role).ToList();
        rows.AddRange(shape switch
        {
            Shape.InBoth => Plan(database, query, second, "0xCOSTLY" + second, 11, Anchor.AddHours(-30), costly, role),
            Shape.InComparisonOnly => Plan(database, query, second, "0xCOSTLY" + second, 11, Anchor.AddHours(-2), costly, role),
            Shape.InBaselineOnly => Plan(database, query, second, "0xCOSTLY" + second, 11, Anchor.AddHours(-30), costly, role)
                .Concat(Plan(database, query, cheap, "0xCHEAP" + cheap, 21, Anchor.AddHours(-2), 20_000, role)),
            Shape.InNeither => Plan(database, query, second, "0xSAME" + second, 11, Anchor.AddHours(-30), 20_000, role),
            _ => Plan(database, query, cheap, "0xCHEAP" + cheap, 21, Anchor.AddHours(-2), 20_000, role),
        });
        return rows;
    }

    /// <summary>Runs <paramref name="statements"/> against the store, synchronously: the store's lock is thread-affine.</summary>
    private void Execute(IEnumerable<string> statements)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    /// <summary>
    /// Queries with two plans in three databases and none in two. Db1 holds more regressions than the statement's limit in each
    /// window, so the limit cuts its rows. Db2 and Db3 hold queries of each shape whose costly plans cost the most, so their rows rank
    /// first. Query 305 of Db3 runs on two replicas, a key each. Db4 and Db5 hold queries of one plan. With
    /// <paramref name="markerName"/>, a sixth database whose name holds a quote and the statement's markers holds a regression too.
    /// </summary>
    private void SeedMixed(bool markerName = false)
    {
        var statements = new List<string>();
        for (var q = 1; q <= DuckDbFactCollector.PlanRegressionCandidateLimit + 10; q++)
            statements.AddRange(Query("Db1", q, Shape.InBoth, 200_000 + q * 1_000));
        for (var q = 201; q <= 208; q++)
            statements.AddRange(Query("Db2", q, (Shape)(q % 4), 2_000_000 + q * 1_000));
        for (var q = 301; q <= 304; q++)
            statements.AddRange(Query("Db3", q, (Shape)(q % 4), 2_000_000 + q * 1_000));
        statements.AddRange(Query("Db3", 305, Shape.InBoth, 3_000_000));
        statements.AddRange(Query("Db3", 305, Shape.InBoth, 3_100_000, role: "SECONDARY"));
        for (var q = 401; q <= 405; q++)
            statements.AddRange(Query("Db4", q, Shape.OnePlan, 0));
        for (var q = 501; q <= 503; q++)
            statements.AddRange(Query("Db5", q, Shape.OnePlan, 0));
        if (markerName) statements.AddRange(Query(MarkerName, 601, Shape.InBoth, 2_500_000));
        Execute(statements);
    }

    private static DateTime ComparisonStart => Anchor.AddHours(-HoursBack);
    private static DateTime BaselineStart => Anchor.AddHours(-BaselineHoursBack);
    private static DateTime BaselineEnd => Anchor.AddHours(-BaselineHoursBack + HoursBack);

    private static AnalysisContext Window(DateTime start, DateTime end, int serverId = ServerId) => new()
    {
        ServerId = serverId,
        ServerName = ServerName,
        TimeRangeStart = start,
        TimeRangeEnd = end,
    };

    private static AnalysisContext Baseline(int serverId = ServerId) => Window(BaselineStart, BaselineEnd, serverId);

    private static AnalysisContext Comparison(int serverId = ServerId) => Window(ComparisonStart, Anchor, serverId);

    /// <summary>A collector of its own keep whose compare counts the statements its holds run, one a hold.</summary>
    private static DuckDbFactCollector Counted(DuckDbInitializer store, TimeSpan? holdTarget, Action onStatement) => new(store)
    {
        CostKeep = new PlanRegressionCostKeep(),
        PlanRegressionHoldTargetForTests = holdTarget,
        InPlanRegressionComparePairHoldForTests = onStatement,
    };

    /// <summary>
    /// The statement with its first step read from the keys returns the rows of the statement that reads its queries with two plans
    /// itself, for every database at once and for every batch of them, row for row in the statement's order and up to its limit. The
    /// key pass lists the databases that hold such a query, each with every Regular row it holds in the scan, and no other. A database
    /// whose name holds a quote and the markers is read as the name it is.
    /// </summary>
    [Fact]
    public async Task TheKeyedStatement_ReturnsTheRowsOfTheStatementThatFindsItsOwnQueriesOfTwoPlans_ForEveryBatch()
    {
        SeedMixed(markerName: true);
        var token = TestContext.Current.CancellationToken;
        var context = Baseline();
        var first = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Baseline());
        var second = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Comparison());
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, token);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var keys = new DuckDbFactCollector.PlanRegressionKeyPass(first, second);
        var listed = await keys.ReadAsync(connection, context, plan, both, null);

        var keyed = new[] { "Db1", "Db2", "Db3", MarkerName };
        Assert.Equal(keyed, listed.Select(d => d.Name));
        Assert.Equal(keyed, keys.Databases);
        Assert.Equal(8L * (DuckDbFactCollector.PlanRegressionCandidateLimit + 10), listed.Single(d => d.Name == "Db1").Rows);
        Assert.Equal(1, keys.Reads);

        var batches = new IReadOnlyList<string>?[]
        {
            null, ["Db1"], ["Db2"], ["Db3"], [MarkerName], ["Db2", "Db3"], ["Db1", "Db4"], ["Db4", "Db5"], ["Db3", MarkerName, "Db5"],
        };
        foreach (var batch in batches)
        {
            var own = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, batch, both, first, second);
            var fromKeys = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, batch, both, first, second, keys: keys);
            Assert.Equal(own, fromKeys);
        }

        /* Not vacuous: the limit cuts each window's rows of every database, every keyed database returns rows, both replicas of query
           305 among them, and a batch of the databases with one plan returns none. */
        var all = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second);
        Assert.Equal(DuckDbFactCollector.PlanRegressionCandidateLimit, all.Count(r => r.Window == 0));
        Assert.Equal(DuckDbFactCollector.PlanRegressionCandidateLimit, all.Count(r => r.Window == 1));
        Assert.All(keyed, name => Assert.Contains(all, r => r.Row.Candidate.DatabaseName == name));
        Assert.Contains(all, r => r.Row.Candidate.QueryId == 305 && r.Row.ReplicaRole == "SECONDARY");
        Assert.Contains(all, r => r.Row.Candidate.QueryId == 305 && r.Row.ReplicaRole is null);
        Assert.Empty(await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, ["Db4", "Db5"], both, first, second));
    }

    /// <summary>
    /// Each window's candidates from the compare's read are the candidates its own statement gives, over a store whose databases
    /// hold queries with two plans or none, in one hold and in a hold a database. The count the cap left out is what the read's
    /// statements returned past it, and each statement keeps up to its limit, so the count follows how the databases were batched:
    /// the own read reads the largest database alone first, as the compare's read does in a hold a database, and the compare's read
    /// in one hold runs one statement over every database.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EachWindowsCandidates_AreThoseOfItsOwnStatement_OverDatabasesWithQueriesOfTwoPlansOrNone(bool aHoldADatabase)
    {
        SeedMixed();
        var token = TestContext.Current.CancellationToken;
        var statements = 0;
        var paired = Counted(_duckDb, aHoldADatabase ? TimeSpan.Zero : null, () => Interlocked.Increment(ref statements));
        if (aHoldADatabase)
        {
            DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
            DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        }
        else
        {
            /* The first hold has spent nothing when its statement starts, so the priced list fits it whole. */
            DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);
        }

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
        }

        /* One hold, or at a zero target a hold for each piece of the three databases with a query of two plans (#11484): the sizer has
           no room, so each piece takes its floor. Db3, the smallest, goes whole in the first hold, Db1's 110 keys go a twelfth and then a
           sixth at a time (10, five of 19 and 5: seven holds) and Db2's 8 keys go 1, 2, 2, 2 and 1 (five holds), 13 holds in all. */
        Assert.Equal(aHoldADatabase ? 13 : 1, statements);
        Assert.Equal(1, paired.KeyPassReadsForTests);
        foreach (var context in new[] { Baseline(), Comparison() })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromPair, pairTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, ownTime) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);

            Assert.True(pairTime.FromKeep);
            Assert.False(ownTime.FromKeep);
            Assert.Equal(DuckDbFactCollector.PlanRegressionCostCap, own.Count);
            Assert.Equal(own, fromPair);
            /* The count left out is what the read's statements returned past the cap, and each statement keeps up to its limit. Db1 is
               the one database with more regressions than the limit in a window, Db2 and Db3 hold 8 between them, and Db4 and Db5 none.
               The own read lists and reads in one hold when the databases fit it (#11174), so one statement reads every database and
               keeps the limit alone, where the limit cuts Db1's rows to make room for the 8. The compare's read in one hold keeps the
               same. In pieces of at most 19 keys Db1 keeps every one of its 110 regressions, no piece reaching the limit, so the read
               keeps the 10 the limit cuts from one statement and the 8 of Db2 and Db3 on top of the limit. */
            var oneStatementLeftOut = DuckDbFactCollector.PlanRegressionCandidateLimit - DuckDbFactCollector.PlanRegressionCostCap;
            Assert.Equal(oneStatementLeftOut, ownTime.LeftOut);
            const int LimitCutsFromDb1 = 10;
            const int OtherDatabasesRegressions = 8;
            Assert.Equal(aHoldADatabase ? oneStatementLeftOut + LimitCutsFromDb1 + OtherDatabasesRegressions : oneStatementLeftOut, pairTime.LeftOut);
            Assert.Contains(own, c => c.DatabaseName == "Db2");
            Assert.Contains(own, c => c.DatabaseName == "Db3");
        }
    }

    /// <summary>
    /// A hold a database: the two databases with a query of two plans take a hold each, and the three with none take no hold. A
    /// statement is counted as its hold runs it.
    /// </summary>
    [Fact]
    public async Task ADatabaseWithNoQueryOfTwoPlans_TakesNoHold()
    {
        var statements = new List<string>();
        statements.AddRange(Query("Db1", 1, Shape.InBoth, 300_000));
        statements.AddRange(Query("Db2", 2, Shape.InNeither, 0));
        for (var q = 3; q <= 5; q++)
            statements.AddRange(Query("Db" + q, q, Shape.OnePlan, 0));
        Execute(statements);
        var holds = 0;
        var paired = Counted(_duckDb, TimeSpan.Zero, () => Interlocked.Increment(ref holds));
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
        }

        Assert.Equal(2, holds);
        Assert.Equal(1, paired.KeyPassReadsForTests);
    }

    /// <summary>
    /// #11484: a hold target of zero leaves the sizer no room, so it cuts every database into pieces of its keys. The read returns the
    /// rows of one whole read, no key is read by two holds, a database is read in more holds than one, and the key pass holds alone:
    /// the first statement runs after the first hold has ended.
    /// </summary>
    [Fact]
    public async Task TheKeyedRead_ReadsEveryKeyInOneHold_AndTheKeyPassHoldsAlone_WhenTheSizerCutsADatabaseIntoPieces()
    {
        var statements = new List<string>();
        for (var q = 1; q <= 24; q++)
            statements.AddRange(Query("Db1", q, Shape.InBoth, 200_000 + q * 1_000));
        for (var q = 201; q <= 208; q++)
            statements.AddRange(Query("Db2", q, Shape.InBoth, 300_000 + q * 1_000));
        for (var q = 301; q <= 306; q++)
            statements.AddRange(Query("Db3", q, q % 2 == 0 ? Shape.InBoth : Shape.InComparisonOnly, 400_000 + q * 1_000));
        statements.AddRange(Query("Db4", 401, Shape.OnePlan, 0));
        Execute(statements);
        var token = TestContext.Current.CancellationToken;
        var context = Baseline();
        var first = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Baseline());
        var second = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Comparison());
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, token);
        var whole = await WholeReadAsync();
        Assert.Equal(new[] { "Db1", "Db2", "Db3" }, whole.Select(r => r.Row.Candidate.DatabaseName).Distinct().OrderBy(n => n, StringComparer.Ordinal).ToArray());

        var keyPass = new DuckDbFactCollector.PlanRegressionKeyPass(first, second);
        var holdsEnded = DuckDbFactCollector.CaptureFirstHoldTimesForTests();
        var calls = new List<IReadOnlyList<string>>();
        var endedBeforeTheFirstStatement = -1;
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        List<WindowedPlanRegression> pieces;

        try
        {
            (pieces, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
                _duckDb, context, plan,
                async (connection, databases, source) =>
                {
                    if (endedBeforeTheFirstStatement < 0) endedBeforeTheFirstStatement = holdsEnded.Count;
                    calls.Add(databases!.ToList());
                    return await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source, keys: keyPass);
                },
                null, null, TimeSpan.Zero, both,
                [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
                firstBatchInListHold: true, keyPass: keyPass);
        }
        finally
        {
            DuckDbFactCollector.StopFirstHoldTimesForTests();
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
        }

        /* The key pass was the first hold: it had ended, and was recorded, before the first statement ran. */
        Assert.Equal(1, endedBeforeTheFirstStatement);
        Assert.Equal(1, keyPass.Reads);
        /* Not vacuous: the three databases with a query of two plans took more holds than they number, and one of them took pieces. */
        Assert.DoesNotContain("Db4", calls.SelectMany(c => c));
        Assert.True(calls.Count > 3, $"{calls.Count} statement holds");
        Assert.Contains(calls.SelectMany(c => c).GroupBy(name => name), g => g.Count() > 1);
        /* No key is read twice, and the keys read are the keys of one whole read. */
        string[] Keys(IEnumerable<WindowedPlanRegression> rows) => rows
            .Select(r => $"{r.Window}/{r.Row.Candidate.DatabaseName}/{r.Row.Candidate.QueryId}/{r.Row.ReplicaRole}").OrderBy(k => k, StringComparer.Ordinal).ToArray();
        Assert.Equal(Keys(pieces).Distinct().Count(), pieces.Count);
        Assert.Equal(Keys(whole), Keys(pieces));

        async Task<List<WindowedPlanRegression>> WholeReadAsync()
        {
            using var readLock = _duckDb.AcquireReadLock(token);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(token);
            return await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second);
        }
    }

    /// <summary>
    /// A store whose queries each have one plan runs no statement: the key pass lists no database, so the first hold ends after it.
    /// Each window's own statement finds no candidate either.
    /// </summary>
    [Fact]
    public async Task AStoreWithNoQueryOfTwoPlans_RunsNoStatement()
    {
        var statements = new List<string>();
        for (var q = 1; q <= 3; q++)
            statements.AddRange(Query("Db" + q, q, Shape.OnePlan, 0));
        Execute(statements);
        var token = TestContext.Current.CancellationToken;
        var holds = 0;
        var paired = Counted(_duckDb, null, () => Interlocked.Increment(ref holds));

        Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));

        Assert.Equal(0, holds);
        Assert.Equal(1, paired.KeyPassReadsForTests);
        foreach (var context in new[] { Baseline(), Comparison() })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromPair, pairTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, _) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);
            Assert.True(pairTime.FromKeep);
            Assert.Empty(own);
            Assert.Empty(fromPair);
        }
    }

    /// <summary>
    /// The holds after the first are sized at the row price when the rate the hold before measured allows less: seven databases of
    /// eight rows, a row price of <see cref="DuckDbFactCollector.PlanRegressionStatementRowMicroseconds"/>, and a target that prices
    /// <paramref name="databasesAHold"/> databases and four rows more. Every hold counts as 1 ms, so the measured rate allows the next
    /// database alone inside the target and thousands of rows inside the one-hold ceiling, and a hold has no fixed cost. The first hold has spent its one-hold limit when its statement starts, so it reads
    /// the smallest database alone, and the remainder is never set inside the park tail. The second hold, sized from the first
    /// hold's rate alone, reads the next database alone (#10689): that rate fits no row inside the one-sample limit, which is the
    /// one-hold tolerance of this target. The five left go <paramref name="databasesAHold"/> a hold.
    /// </summary>
    [Theory]
    [InlineData(1, 7)]
    [InlineData(2, 5)]
    [InlineData(3, 4)]
    public async Task TheHoldsAfterTheFirst_TakeTheDatabasesTheRowPriceFits_WhenTheMeasuredRateAllowsFewer(int databasesAHold, int expectedHolds)
    {
        var statements = new List<string>();
        for (var q = 1; q <= 7; q++)
            statements.AddRange(Query("Db" + q, q, Shape.InBoth, 300_000));
        Execute(statements);
        /* The sizer prices a database of eight rows and one query at the prior of a row and a key, and a database whose first piece
           is read is held to two thirds of the room, so a room of 1.5 times (databasesAHold + 0.5) prices fits databasesAHold of them. */
        var databasePrice = PlanRegressionKeyedHoldSizer.PriorMicrosPerDatabaseRow * 8 + PlanRegressionKeyedHoldSizer.PriorMicrosPerKey;
        var target = TimeSpan.FromMicroseconds(databasePrice * 1.5 * (databasesAHold + 0.5));
        var listedSeen = new List<long>();
        var holds = 0;
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        var paired = Counted(_duckDb, target, () => Interlocked.Increment(ref holds));
        DuckDbFactCollector.SetRowPriceForTests(_ => DuckDbFactCollector.PlanRegressionStatementRowMicroseconds);
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetFirstHoldSpentForTests(target * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetHoldTimeForTests((_, listed) =>
        {
            lock (listedSeen) listedSeen.Add(listed);
            return TimeSpan.FromMilliseconds(1);
        });

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetRowPriceForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        Assert.Equal(expectedHolds, holds);
        Assert.Equal(1.0, price.Factor);
        /* The key pass listed the seven databases' 56 rows, which the row price is read from. */
        Assert.NotEmpty(listedSeen);
        Assert.All(listedSeen, listed => Assert.Equal(56, listed));
        Assert.Equal(1, paired.KeyPassReadsForTests);
    }

    /// <summary>
    /// #11484: a keyed read of more than one database holds its key pass alone, and its first statement hold, priced from the list,
    /// is the call's first hold, so it teaches the store's price (#9994). Three databases on a server with no stored fit, a row price
    /// that fits them in one statement hold, and a host whose every hold runs 10 s, past the target times the tolerance and slower
    /// than its price: two such compares in a row raise the factor the next compare's first hold is priced with.
    /// </summary>
    [Fact]
    public async Task TwoCompares_WhoseFirstStatementHoldOverruns_RaiseTheHoldPrice_WhenTheKeyPassHoldsAlone()
    {
        var statements = new List<string>();
        for (var q = 1; q <= 3; q++)
            statements.AddRange(Query("Db" + q, q, Shape.InBoth, 300_000));
        Execute(statements);
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        DuckDbFactCollector.SetRowPriceForTests(_ => 1.0);
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetHoldTimeForTests((_, _) => TimeSpan.FromSeconds(10));

        var keyPassReads = new List<int>();
        try
        {
            for (var compare = 0; compare < 2; compare++)
            {
                var paired = Counted(_duckDb, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, () => { });
                Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
                keyPassReads.Add(paired.KeyPassReadsForTests);
            }
        }
        finally
        {
            DuckDbFactCollector.SetRowPriceForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        /* Each compare ran its key pass, so each read was keyed and in batches, with the key pass in a hold of its own. */
        Assert.Equal(new[] { 1, 1 }, keyPassReads);
        Assert.True(price.Factor > 1.0, $"the factor is {price.Factor}");
    }

    /// <summary>
    /// <paramref name="keys"/> queries of two plans in <paramref name="database"/>, in bulk: the shape of <see cref="Shape.InBoth"/>, a
    /// cheap plan five days back and a costly one 30 hours back, each in two intervals collected twice, so the store holds eight rows a key.
    /// </summary>
    private void SeedKeys(string database, int firstQuery, int keys)
    {
        var rowsOfTheKeys = (long)keys * 8;
        Execute(
        [
            $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount, replica_role)
SELECT {_nextId} + ((a.q * 2 + p.plan) * 2 + iv.i) * 2 + c.c, last_exec + to_minutes((1 + c.c)::BIGINT), {_seedServerId}, '{ServerName}', {Constant(database)},
     {firstQuery} + a.q, ({firstQuery} + a.q) * 10 + 1 + p.plan, 'Regular', last_exec - to_hours(1), last_exec, 'SELECT ' || ({firstQuery} + a.q),
     '0xQ' || ({firstQuery} + a.q), 30 * (c.c + 1), CASE WHEN p.plan = 0 THEN 20000 ELSE 200000 + a.q END, CASE WHEN p.plan = 0 THEN 40000 ELSE 220000 + a.q END,
     CASE WHEN p.plan = 0 THEN '0xCHEAP' ELSE '0xCOSTLY' END || (({firstQuery} + a.q) * 10 + 1 + p.plan), false, 0, iv.i + 1 + 10 * p.plan, last_exec - to_hours(1), 10, NULL
FROM range({keys}) AS a(q), range(2) AS p(plan), range(2) AS iv(i), range(2) AS c(c),
     LATERAL (SELECT (CASE WHEN p.plan = 0 THEN {Ts(Anchor.AddDays(-5))} ELSE {Ts(Anchor.AddHours(-30))} END) + to_minutes((iv.i * 10)::BIGINT) AS last_exec) AS t",
        ]);
        _nextId += rowsOfTheKeys * 2;
    }

    /// <summary>
    /// #11829: a read whose rows alone fit one hold is split when its keys do not. A database of 9,000 queries with two plans and a
    /// database of three hold 72,000 rows, which the row price takes in one statement, but the statement's cost grows with its keys,
    /// so the key price puts it past the hold line and the read takes more than one statement. The rows are the statement's own, as
    /// the compare of any read returns them.
    /// </summary>
    [Fact]
    public async Task AReadOfManyKeys_IsSplitIntoMoreThanOneStatement_WhereTheRowPriceTookItWhole_AndReturnsTheSameRows()
    {
        SeedKeys("Wide", 1_000, 9_000);
        SeedKeys("Narrow", 100, 3);
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        var statements = 0;
        var paired = Counted(_duckDb, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, () => Interlocked.Increment(ref statements));
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.FromMilliseconds(700));
        DuckDbFactCollector.SetKeyPassTimeForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetFirstHoldSetupForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetHoldTimeForTests((_, _) => TimeSpan.FromMilliseconds(1));
        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetKeyPassTimeForTests(null);
            DuckDbFactCollector.SetFirstHoldSetupForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        /* The rows alone: 72,000 rows and the held 700 ms put the whole read inside the line at the row price. */
        Assert.True(
            TimeSpan.FromMilliseconds(700) + DuckDbFactCollector.EstimatedStatement(9_003L * 8)
            <= DuckDbFactCollector.PlanRegressionComparePairHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        Assert.True(statements > 1, $"the read ran {statements} statement(s)");
        Assert.Equal(1.0, price.Factor);
        var token = TestContext.Current.CancellationToken;
        foreach (var context in new[] { Baseline(), Comparison() })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromPair, pairTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, _) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);
            Assert.True(pairTime.FromKeep);
            Assert.NotEmpty(own);
            Assert.Equal(own, fromPair);
        }
    }

    /// <summary>
    /// On a host whose rows cost more than the row price, the holds after the first take the databases the measured rate fits inside
    /// the one-hold ceiling, not the row price's count: seven databases of eight rows, a row price of 1 us that fits every database
    /// in one hold at the compare's target, and a host whose every row costs 200 ms with no fixed cost a hold. The first hold has spent
    /// its one-hold limit when its statement starts, so it reads the smallest database alone, and the remainder is never set inside
    /// the park tail. The measured rate alone allows one database a hold at the target. The second hold, sized from the first hold's
    /// rate alone, takes the databases that rate fits inside the one-sample limit (#10689), and each hold after it the databases whose
    /// rows the rate fits inside the ceiling.
    /// </summary>
    [Fact]
    public async Task TheHoldsAfterTheFirst_TakeNoMoreThanTheMeasuredRateFitsInsideTheCeiling_WhenTheRowPriceAllowsMore()
    {
        const double HostMicrosPerRow = 200_000;
        const int RowsADatabase = 8;
        var statements = new List<string>();
        for (var q = 1; q <= 7; q++)
            statements.AddRange(Query("Db" + q, q, Shape.InBoth, 300_000));
        Execute(statements);
        var holds = 0;
        var heldAfterTheFirst = new List<TimeSpan>();
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        var paired = Counted(_duckDb, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, () => Interlocked.Increment(ref holds));
        DuckDbFactCollector.SetRowPriceForTests(_ => 1.0);
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetFirstHoldSpentForTests(DuckDbFactCollector.PlanRegressionComparePairHoldTarget * DuckDbFactCollector.PlanRegressionOneHoldTolerance);
        DuckDbFactCollector.SetHoldTimeForTests((rows, _) =>
        {
            var held = TimeSpan.FromMicroseconds(rows * HostMicrosPerRow);
            /* Each hold's time is asked for when it is reported and again when the next hold is sized. The first hold reads one database. */
            if (rows > RowsADatabase)
            {
                lock (heldAfterTheFirst) heldAfterTheFirst.Add(held);
            }
            return held;
        });

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetRowPriceForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        /* The ceiling fits more than one database at the host's rate and fewer than the six the row price fits, so neither the measured
           rate alone nor the row price alone gives the count. */
        var databasesAHold = (int)(DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds / HostMicrosPerRow) / RowsADatabase;
        Assert.InRange(databasesAHold, 2, 5);
        var oneSample = DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(DuckDbFactCollector.PlanRegressionComparePairHoldTarget);
        var secondHold = Math.Max(1, (int)(oneSample.TotalMicroseconds / HostMicrosPerRow) / RowsADatabase);
        Assert.InRange(secondHold, 1, databasesAHold - 1);
        Assert.Equal(2 + (6 - secondHold + databasesAHold - 1) / databasesAHold, holds);
        Assert.NotEmpty(heldAfterTheFirst);
        Assert.All(heldAfterTheFirst, held => Assert.True(held <= DuckDbFactCollector.PlanRegressionOneHoldCeiling, $"a hold took {held} at the host's rate"));
        Assert.Equal(1.0, price.Factor);
        Assert.Equal(1, paired.KeyPassReadsForTests);
    }

    /// <summary>The rows of Db01 in <see cref="SeedTwelve"/>, the smallest database, which a first hold with no room reads alone.</summary>
    private const int TwelveSmallestRows = 8;

    /// <summary>The rows of each of Db02 to Db12 in <see cref="SeedTwelve"/>.</summary>
    private const int TwelveRowsADatabase = 16;

    /// <summary>
    /// Twelve databases with a regression each: Db01 holds its query of two plans alone (<see cref="TwelveSmallestRows"/> rows), and
    /// Db02 to Db12 a query of one plan beside it (<see cref="TwelveRowsADatabase"/> rows each).
    /// </summary>
    private void SeedTwelve()
    {
        var statements = new List<string>();
        statements.AddRange(Query("Db01", 1, Shape.InBoth, 300_000));
        for (var d = 2; d <= 12; d++)
        {
            statements.AddRange(Query($"Db{d:00}", d * 10, Shape.InBoth, 300_000 + d * 1_000));
            statements.AddRange(Query($"Db{d:00}", d * 10 + 1, Shape.OnePlan, 0));
        }
        Execute(statements);
    }

    /// <summary>
    /// One compare read over <see cref="SeedTwelve"/> at the compare's target, with a row price of 1 us that fits every database in
    /// one hold, so the measured rate and the one-hold ceiling decide. The first hold has spent <paramref name="firstSpent"/> when its
    /// statement starts, past what the first batch's pricing leaves room for, so it reads Db01 alone, and counts
    /// <paramref name="firstHold"/>, of which <paramref name="keyPass"/> was the key pass. A later hold counts
    /// <paramref name="laterFixed"/> and <paramref name="hostMicrosPerRow"/> a row. The remainder is never set inside the park tail,
    /// or with <paramref name="configuredTail"/> it is set against the writers' configured park tail, as in the product. With
    /// <paramref name="microsPerRowAtHold"/> a later hold's rows cost what it gives for the hold's number in place of
    /// <paramref name="hostMicrosPerRow"/>, and <paramref name="rowsAHold"/> gets the rows of each hold after the first by its number.
    /// With <paramref name="firstSetup"/> the first hold counts that as spent before its statement less its key pass, else none, and
    /// with <paramref name="laterSetup"/> each later hold counts that as spent before its statement, else none. With
    /// <paramref name="remainderCeiling"/> the remainder is set against it in place of the park tail. With <paramref name="storedFit"/>
    /// the server holds that hold fit, as its compare reads leave it (#9994, #11345), and the key pass holds alone.
    /// Returns the holds, the time of each hold after the first and the lines the read logged, and asserts that each window's
    /// candidates are its own statement's.
    /// </summary>
    private async Task<(int Holds, List<TimeSpan> Later, List<string> Lines)> ReadTwelveAsync(
        TimeSpan firstHold, TimeSpan keyPass, TimeSpan firstSpent, TimeSpan holdFixedCost, TimeSpan laterFixed, double hostMicrosPerRow,
        bool configuredTail = false, Func<int, double>? microsPerRowAtHold = null, Dictionary<int, long>? rowsAHold = null,
        TimeSpan? firstSetup = null, TimeSpan? laterSetup = null, TimeSpan? remainderCeiling = null,
        DuckDbFactCollector.PlanRegressionHoldFit? storedFit = null)
    {
        if (storedFit is { } fit) DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, DuckDbFactCollector.PlanRegressionFitRead.Compare, fit);
        var holds = 0;
        var later = new List<TimeSpan>();
        var lines = DuckDbFactCollector.CaptureHoldLinesForTests();
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        var paired = Counted(_duckDb, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, () => Interlocked.Increment(ref holds));
        DuckDbFactCollector.SetRowPriceForTests(_ => 1.0);
        DuckDbFactCollector.SetHoldFixedCostForTests(holdFixedCost);
        DuckDbFactCollector.SetRemainderCeilingForTests(remainderCeiling ?? (configuredTail ? null : TimeSpan.Zero));
        DuckDbFactCollector.SetFirstHoldSpentForTests(firstSpent);
        DuckDbFactCollector.SetKeyPassTimeForTests(keyPass);
        DuckDbFactCollector.SetFirstHoldSetupForTests(firstSetup);
        DuckDbFactCollector.SetLaterHoldSetupForTests(laterSetup ?? firstSetup);
        DuckDbFactCollector.SetHoldTimeForTests((rows, _) =>
        {
            /* Each hold's time is asked for when it is reported and again when the next hold is sized. Db01 is read by the first statement hold
               alone, and every later hold reads databases of 16 rows. A hold's statement has run, and counted the hold, before either
               ask, so the count is the hold's number. */
            /* The key pass is a hold of its own (#11484), so the first statement hold is the first hold less the key pass. */
            if (rows == TwelveSmallestRows) return firstHold - keyPass;
            var hold = Volatile.Read(ref holds);
            var held = laterFixed + TimeSpan.FromMicroseconds(rows * (microsPerRowAtHold?.Invoke(hold) ?? hostMicrosPerRow));
            lock (later)
            {
                later.Add(held);
                if (rowsAHold is not null) rowsAHold[hold] = rows;
            }
            return held;
        });

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetRowPriceForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetKeyPassTimeForTests(null);
            DuckDbFactCollector.SetFirstHoldSetupForTests(null);
            DuckDbFactCollector.SetLaterHoldSetupForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        /* The paired read's lines, taken before the reads below: they run with no injected hold time, and each logs lines of its own. */
        var pairedLines = lines.ToList();
        Assert.Equal(1.0, price.Factor);
        Assert.Equal(1, paired.KeyPassReadsForTests);
        var token = TestContext.Current.CancellationToken;
        foreach (var context in new[] { Baseline(), Comparison() })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromPair, pairTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, _) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);
            Assert.True(pairTime.FromKeep);
            Assert.NotEmpty(own);
            Assert.Equal(own, fromPair);
        }

        return (holds, later, pairedLines);
    }

    /// <summary>
    /// #10673: a first hold whose time is mostly its key pass sizes the holds after it from the hold less the key pass. Twelve
    /// databases, the derived path's fixed cost, a host whose holds cost that and 20 ms a row, and a first hold of 2.05 s that reads
    /// 8 rows, 1.64 s of it the key pass. Less the key pass, the first hold's rate is the host's: the second hold, sized from that
    /// rate alone, takes as many databases as it fits inside the one-sample limit (#10689), and the databases left take as many a
    /// hold as the host's rate fits inside the one-hold ceiling. With the key pass in, its rate is more than ten times the host's,
    /// the ceiling fits less than two databases, and the second hold reads one alone. The rows are each window's own statement's
    /// either way. The line on the first hold's remainder gives the hold's time less its key pass, which its estimate was made
    /// from, and says so.
    /// </summary>
    [Fact]
    public async Task TheHoldsAfterTheFirst_AreSizedFromTheFirstHoldLessItsKeyPass_WhenTheKeyPassIsMostOfIt()
    {
        const double HostMicrosPerRow = 20_000;
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + holdFixedCost;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * HostMicrosPerRow);

        var (holds, later, lines) = await ReadTwelveAsync(firstHold, keyPass, firstSpent, holdFixedCost, holdFixedCost, HostMicrosPerRow);

        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var room = (ceiling - holdFixedCost).TotalMicroseconds;
        var databasesAHold = (int)(room / HostMicrosPerRow) / TwelveRowsADatabase;
        var oneSample = DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(DuckDbFactCollector.PlanRegressionComparePairHoldTarget);
        var secondHold = (int)((oneSample - holdFixedCost).TotalMicroseconds / HostMicrosPerRow) / TwelveRowsADatabase;
        Assert.InRange(databasesAHold, 2, 11);
        Assert.InRange(secondHold, 2, databasesAHold - 1);
        /* Not vacuous: the key pass is most of the first hold, and at the first hold's whole rate the ceiling fits less than two
           databases. */
        Assert.True(keyPass > firstHold * 0.75);
        Assert.True(room / ((firstHold - holdFixedCost).TotalMicroseconds / TwelveSmallestRows) < 2 * TwelveRowsADatabase);
        Assert.Equal(2 + (11 - secondHold + databasesAHold - 1) / databasesAHold, holds);
        Assert.NotEmpty(later);
        Assert.All(later, held => Assert.True(held <= ceiling, $"a hold took {held} at the host's rate"));
        /* #11484: the key pass is a hold of its own, so the first statement hold is 410 ms of the 2,050 and the remainder line gives that
           time with no key pass left out of it. */
        var remainder = Assert.Single(lines, l => l.Contains("after hold 1, decided by the measured rate", StringComparison.Ordinal));
        Assert.Contains(
            $" over {TwelveSmallestRows} rows in {(long)(firstHold - keyPass).TotalMilliseconds} ms at {(long)holdFixedCost.TotalMilliseconds} ms a hold, ",
            remainder, StringComparison.Ordinal);
        Assert.DoesNotContain("key pass", remainder, StringComparison.Ordinal);
    }

    /// <summary>
    /// #11484: a read whose rows cost more at each hold than at the hold before it caps each hold after a slow one at the slowest
    /// rate so far, inside the target, so no hold after the first runs past twice its target. Twelve databases, the derived path's
    /// fixed cost, and a host whose rows cost 20 ms at hold 1 and a quarter more at each hold after it. Capped only by the ceiling at
    /// the rate of the hold before it, hold 3 takes every database left and runs about two and a half times its target. Counted in
    /// rows: no hold from the third reads more rows than the slowest rate so far fits inside the target (or the next database alone),
    /// the holds read every database once, and the rows are each window's own statement's.
    /// </summary>
    [Fact]
    public async Task EveryHoldAfterTheFirst_RunsInsideTwiceItsTarget_WhenTheCostOfARowRisesFromHoldToHold()
    {
        const double FirstMicrosPerRow = 20_000;
        const double Rise = 1.25;
        double RateAt(int hold) => FirstMicrosPerRow * Math.Pow(Rise, hold - 1);
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + holdFixedCost;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * FirstMicrosPerRow);
        var rowsAHold = new Dictionary<int, long>();

        var (holds, later, lines) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, holdFixedCost, holdFixedCost, FirstMicrosPerRow, microsPerRowAtHold: RateAt, rowsAHold: rowsAHold);

        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        /* Not vacuous: the read runs past hold 3, the second hold ran slower than the first priced it (so the rate rose), and every
           database after the first is read once. */
        Assert.True(holds >= 4, $"the read took {holds} holds");
        Assert.Equal(holds - 1, rowsAHold.Count);
        Assert.Equal((long)(11 * TwelveRowsADatabase), rowsAHold.Values.Sum());
        Assert.Contains(later, held => held > target);
        /* Counted in rows against the cap the keyed read sets after a rise: the rows the slowest rate so far fits inside the target
           less the fixed cost, and at least a database. */
        foreach (var (hold, rows) in rowsAHold.Where(h => h.Key >= 3))
        {
            var slice = (long)((target - holdFixedCost).TotalMicroseconds / RateAt(hold - 1));
            Assert.True(rows <= Math.Max(TwelveRowsADatabase, slice), $"hold {hold} read {rows} rows, past the {slice} its capped slice fits");
        }
        Assert.All(later, held => Assert.True(held <= target * 2, $"a hold took {held}, past twice its target of {target}"));
        /* A hold of 2.25 s is inside three targets: no hold of this read writes the far-past line. */
        Assert.DoesNotContain(lines, l => l.Contains(" times its target of ", StringComparison.Ordinal));
    }

    /// <summary>
    /// #11484: a single hold that runs past three times its target writes one line that names its number, the time it was priced at,
    /// the time it took and the time per row it measured, and a hold inside three targets writes none. Hold 2 of the twelve databases
    /// is sized from hold 1's rate of 20 ms a row and reads rows that cost four times that.
    /// </summary>
    [Fact]
    public async Task AHoldPastThreeTimesItsTarget_LogsItsNumberItsPriceItsTimeAndItsRate()
    {
        const double FirstMicrosPerRow = 20_000;
        const double SlowMicrosPerRow = 80_000;
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + holdFixedCost;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * FirstMicrosPerRow);
        var rowsAHold = new Dictionary<int, long>();

        var (_, later, lines) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, holdFixedCost, holdFixedCost, FirstMicrosPerRow,
            microsPerRowAtHold: hold => hold == 2 ? SlowMicrosPerRow : FirstMicrosPerRow, rowsAHold: rowsAHold);

        var target = DuckDbFactCollector.PlanRegressionComparePairHoldTarget;
        var rows = rowsAHold[2];
        var actual = holdFixedCost + TimeSpan.FromMicroseconds(rows * SlowMicrosPerRow);
        var priced = holdFixedCost + TimeSpan.FromMicroseconds(rows * FirstMicrosPerRow);
        /* Not vacuous: hold 2 ran past three targets, and no other hold of the read did. */
        Assert.True(actual > target * 3, $"hold 2 took {actual}");
        Assert.Single(later.Where(held => held > target * 3).Distinct());
        var line = Assert.Single(lines, l => l.Contains(" times its target of ", StringComparison.Ordinal));
        Assert.Contains(" cost read hold 2 for ", line, StringComparison.Ordinal);
        Assert.Contains($" ran past 3 times its target of {(long)target.TotalMilliseconds} ms: ", line, StringComparison.Ordinal);
        Assert.Contains(FormattableString.Invariant($"priced {(long)priced.TotalMilliseconds} ms at {FirstMicrosPerRow:0.000} us a row"), line, StringComparison.Ordinal);
        Assert.Contains($"actual {(long)actual.TotalMilliseconds} ms at ", line, StringComparison.Ordinal);
        Assert.EndsWith($" us a row over {rows} source rows", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// #9994: a first hold that spends more than the path's fixed cost before its statement, past its key pass, sizes the holds after
    /// it with that as their fixed cost and its statement's rate. Twelve databases, the derived path's fixed cost, a host whose holds
    /// spend 450 ms before their statement and 20 ms a row, and a first hold that reads 8 rows after a key pass of 1.64 s. With the
    /// setup as the fixed cost, the first hold's rate is the host's, and the second hold takes as many databases as that rate fits
    /// inside the one-sample limit (#10689) less the setup. Counted at the path's fixed cost, the setup past it goes into the rate,
    /// which is more than twice the host's, and the second hold takes half the databases. Every hold after the first ends inside the
    /// ceiling, and the read takes fewer holds than one and a hold a database.
    /// </summary>
    [Fact]
    public async Task TheHoldsAfterTheFirst_AreSizedWithTheFirstHoldsSetupAsTheirFixedCost_WhenItIsPastThePathsFixedCost()
    {
        const double HostMicrosPerRow = 20_000;
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var setup = holdFixedCost + TimeSpan.FromMilliseconds(200);
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + setup;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * HostMicrosPerRow);
        var rowsAHold = new Dictionary<int, long>();

        var (holds, later, _) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, holdFixedCost, setup, HostMicrosPerRow, rowsAHold: rowsAHold, firstSetup: setup);

        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var oneSample = DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(DuckDbFactCollector.PlanRegressionComparePairHoldTarget);
        var secondHold = (int)((oneSample - setup).TotalMicroseconds / HostMicrosPerRow) / TwelveRowsADatabase;
        /* Not vacuous: at the first hold's rate with the setup past the path's fixed cost in it, the one-sample limit fits fewer. */
        var rateWithSetup = (firstHold - keyPass - holdFixedCost).TotalMicroseconds / TwelveSmallestRows;
        var secondHoldWithSetupInTheRate = (int)((oneSample - holdFixedCost).TotalMicroseconds / rateWithSetup) / TwelveRowsADatabase;
        Assert.InRange(secondHold, 2, 10);
        Assert.InRange(secondHoldWithSetupInTheRate, 1, secondHold - 1);
        Assert.Equal(secondHold * TwelveRowsADatabase, rowsAHold[2]);
        /* The second hold reads 4 databases in 1.73 s at the host's rate, and the third, sized at the slower of the two holds' rates
           inside the ceiling, the 7 left in 2.69 s. Counted at the path's fixed cost, the second hold reads 2 and the read takes 4. */
        Assert.Equal(3, holds);
        Assert.True(holds < 1 + 11, $"the read took {holds} holds, one and a hold a database");
        Assert.NotEmpty(later);
        Assert.All(later, held => Assert.True(held <= ceiling, $"a hold took {held} at the host's rate"));
    }

    /// <summary>
    /// #9994: a first hold that is mostly its setup, with a cheap statement, sizes the second hold at the statement's rate. Twelve
    /// databases, the derived path's fixed cost, a 1.64 s key pass, a host whose holds spend 1.2 s before their statement and 1 ms a
    /// row, and a first hold of 8 rows. The rate's floor is a quarter of the hold less its setup, so the rate is the host's and the
    /// second hold takes what the one-sample limit (#10689) fits less the setup. With the floor a quarter of the whole hold less its
    /// key pass, the setup is back in the rate, at more than 37 times the host's, and the second hold takes one database.
    /// </summary>
    [Fact]
    public async Task TheSecondHold_IsSizedAtTheStatementsRate_WhenTheFirstHoldIsMostlyItsSetup()
    {
        const double HostMicrosPerRow = 1_000;
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var setup = TimeSpan.FromMilliseconds(1_200);
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + setup;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * HostMicrosPerRow);
        var rowsAHold = new Dictionary<int, long>();

        var (_, later, _) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, holdFixedCost, setup, HostMicrosPerRow, rowsAHold: rowsAHold, firstSetup: setup);

        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var oneSample = DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(DuckDbFactCollector.PlanRegressionComparePairHoldTarget);
        /* Not vacuous: at a quarter of the hold less its key pass a row, setup included, the one-sample limit fits under two databases. */
        var flooredWithSetup = DuckDbFactCollector.PlanRegressionStatementRateFloorShare * (firstHold - keyPass).TotalMicroseconds / TwelveSmallestRows;
        Assert.True((oneSample - setup).TotalMicroseconds / flooredWithSetup < 2 * TwelveRowsADatabase);
        Assert.True(rowsAHold[2] >= 4 * TwelveRowsADatabase, $"the second hold read {rowsAHold[2]} rows");
        Assert.NotEmpty(later);
        Assert.All(later, held => Assert.True(held <= ceiling, $"a hold took {held} at the host's rate"));
    }

    /// <summary>
    /// #9994: a later hold's setup is a fixed cost too, so the hold after it and the rule for the rest are sized from its statement,
    /// as after the first hold. Twelve databases, the derived path's fixed cost, a 1.64 s key pass, a host whose every hold spends
    /// 1.5 s before its statement and 10 ms a row, and the rest set against the 4 s ceiling. The second hold takes one database. After
    /// it, the rule prices the rest with the same fixed cost and rate as after the first hold, so the 160 rows left fold into the
    /// third hold, which reads them in 3.1 s. Counted with no setup, the second hold's 1.5 s is in its rate, at 8.8 times the host's,
    /// the rest does not fold, and the third hold is cut to two databases.
    /// </summary>
    [Fact]
    public async Task TheHoldAfterASmallLaterHold_IsSizedFromItsStatement_WhenEveryHoldHasALargeSetup()
    {
        const double HostMicrosPerRow = 10_000;
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var setup = TimeSpan.FromMilliseconds(1_500);
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + setup;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * HostMicrosPerRow);
        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var rowsAHold = new Dictionary<int, long>();

        var (holds, later, lines) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, holdFixedCost, setup, HostMicrosPerRow, rowsAHold: rowsAHold,
            firstSetup: setup, laterSetup: setup, remainderCeiling: ceiling);

        const long Left = 10 * TwelveRowsADatabase;
        /* The rest after the second hold, priced from the first hold's own figures, takes one hold, and the 176 rows after the first
           hold do not. */
        var atTheFirstHoldsFigures = DuckDbFactCollector.RemainderEstimate(Left, TwelveSmallestRows, firstHold - keyPass, setup, setup, setup).Estimate;
        Assert.True(DuckDbFactCollector.RemainderTakesOneHold(atTheFirstHoldsFigures, ceiling), $"estimated {atTheFirstHoldsFigures}");
        Assert.Equal(TwelveRowsADatabase, rowsAHold[2]);
        Assert.Equal(Left, rowsAHold[3]);
        Assert.Equal(3, holds);
        Assert.Contains(lines, l => l.Contains("splits the rest after hold 1, decided by the measured rate: 10000.000 us a row over", StringComparison.Ordinal)
            && l.Contains(" at 1500 ms a hold,", StringComparison.Ordinal));
        Assert.Contains(lines, l => l.Contains(
            "reads the rest in one hold after hold 2, decided by the measured rate: 10000.000 us a row over 16 rows in 1660 ms at 1500 ms a hold,",
            StringComparison.Ordinal));
        Assert.All(later, held => Assert.True(held <= ceiling, $"a hold took {held} at the host's rate"));
    }

    /// <summary>
    /// #9994: the first hold's setup is measured from the lock to the end of the key pass, less the key pass. A source whose build
    /// takes at least 50 ms longer gives a setup of at least that, and the setup and the key pass together are never more than the
    /// whole hold. Nothing is timed against a bound: each figure is set against another measured on the same read.
    /// </summary>
    [Fact]
    public async Task TheFirstHoldsSetup_HoldsItsSourceBuild_AndWithItsKeyPassIsNoMoreThanTheHold()
    {
        SeedTwelve();
        var delay = TimeSpan.FromMilliseconds(50);
        var paired = Counted(_duckDb, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, () => { });
        var times = DuckDbFactCollector.CaptureFirstHoldTimesForTests();
        QueryStoreReducedSource.SetBuildDelayForTests(delay);

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            QueryStoreReducedSource.SetBuildDelayForTests(null);
            DuckDbFactCollector.StopFirstHoldTimesForTests();
        }

        Assert.Equal(1, paired.KeyPassReadsForTests);
        Assert.NotEmpty(times);
        Assert.All(times, t =>
        {
            Assert.True(t.Setup >= delay, $"the setup was {t.Setup}, the build's delay {delay}");
            Assert.True(t.Setup + t.KeyPass <= t.Held, $"the setup {t.Setup} and the key pass {t.KeyPass} are past the hold {t.Held}");
        });
    }

    /// <summary>
    /// #10689: a cheap first database cannot lift the second hold past the ceiling at the slower rate of the databases after it.
    /// Twelve databases, the derived path's fixed cost, a first hold whose key pass takes 1.64 s and whose 8 rows cost 50 ms each,
    /// and later databases whose rows cost 90 ms each, the 5 and 9 microseconds of #10689's figures scaled to the test's rows. At the
    /// first hold's rate the ceiling fits four databases, and four at the later rate take 6.01 s, past the writers' 5 s budget. The
    /// second hold, sized from that one rate, takes only what it fits inside the one-sample limit, and every hold after the first
    /// ends inside the ceiling at the later rate.
    /// </summary>
    [Fact]
    public async Task TheSecondHold_StaysInsideTheCeilingAtTheLaterRate_WhenTheFirstDatabaseIsCheap()
    {
        const double FirstMicrosPerRow = 50_000;
        const double LaterMicrosPerRow = 90_000;
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + holdFixedCost;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * FirstMicrosPerRow);

        var (holds, later, _) = await ReadTwelveAsync(firstHold, keyPass, firstSpent, holdFixedCost, holdFixedCost, LaterMicrosPerRow);

        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        /* Not vacuous: at the first hold's rate the ceiling fits four databases, a hold the later rate puts past the writers' budget. */
        var liftedAtTheFirstRate = (int)((ceiling - holdFixedCost).TotalMicroseconds / FirstMicrosPerRow) / TwelveRowsADatabase;
        Assert.Equal(4, liftedAtTheFirstRate);
        Assert.True(holdFixedCost + TimeSpan.FromMicroseconds(liftedAtTheFirstRate * TwelveRowsADatabase * LaterMicrosPerRow) > PerformanceMonitorLite.Services.LocalDataService.DefaultWriteLockBudget);
        Assert.NotEmpty(later);
        Assert.All(later, held => Assert.True(held <= ceiling, $"a hold took {held} at the later rate"));
        /* The second hold takes the two databases the first rate fits inside the one-sample limit, and its rate of 90 ms a row is
           more than 1.2 times the first hold's, so every hold after it is capped at that rate inside the 1.3 s target (#11484), which
           fits less than one database: the nine left go a database a hold. */
        Assert.Equal(11, holds);
    }

    /// <summary>
    /// #10689: a hold from the third on takes no more than the ceiling at the slower of the two holds before it fits, whatever sizes it.
    /// Twelve databases, the derived path's fixed cost and a first hold whose key pass takes 1.64 s. Every hold's rows cost
    /// <paramref name="slowMicrosPerRow"/> each but hold <paramref name="cheapHold"/>'s, which cost <paramref name="cheapMicrosPerRow"/>.
    /// With 90 and 10 ms at hold 2 (the 9, 1 and 9 microseconds a row of the review, scaled to the test's rows) the rows the cheap rate
    /// fits inside the target are six databases, 8.89 s at the slow rate. With 90 and 50 ms at hold 2 that rate sizes one database and
    /// the ceiling at the cheap rate lifts the hold to four, 6.01 s at the slow rate. With 90 and 5 ms at hold 5 and the writers'
    /// configured park tail, the four databases left after it are estimated inside the tail at the cheap rate, and folded into one hold
    /// they take 6.01 s at the slow rate. Each hold after the cheap one takes the two databases the slow rate fits inside the ceiling.
    /// </summary>
    [Theory]
    [InlineData(90_000d, 10_000d, 2, false)]
    [InlineData(90_000d, 50_000d, 2, false)]
    [InlineData(90_000d, 5_000d, 5, true)]
    public async Task AHoldFromTheThird_TakesNoMoreThanTheCeilingAtTheSlowerOfTheTwoHoldsBeforeIt_WhenOneOfThemIsCheap(
        double slowMicrosPerRow, double cheapMicrosPerRow, int cheapHold, bool configuredTail)
    {
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + holdFixedCost;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * slowMicrosPerRow);
        /* The shipped 1 s tail, which this host's initializers start past (HostWriteLockPark). */
        if (configuredTail) _duckDb.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        double Rate(int hold) => hold == cheapHold ? cheapMicrosPerRow : slowMicrosPerRow;
        var rowsAHold = new Dictionary<int, long>();

        var (holds, _, _) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, holdFixedCost, holdFixedCost, slowMicrosPerRow, configuredTail, Rate, rowsAHold);

        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        Assert.Equal(holds - 1, rowsAHold.Count);
        foreach (var (hold, rows) in rowsAHold.Where(h => h.Key >= 3))
        {
            var atTheSlower = holdFixedCost + TimeSpan.FromMicroseconds(rows * Math.Max(Rate(hold - 1), Rate(hold - 2)));
            Assert.True(atTheSlower <= ceiling, $"hold {hold} read {rows} rows, {atTheSlower} at the slower rate of the two holds before it");
        }
        Assert.Equal(2 * TwelveRowsADatabase, rowsAHold[cheapHold + 1]);
        Assert.Equal(7, holds);
    }

    /// <summary>
    /// #10689: the remainder line names the key pass it left out of the hold's time only when the key pass is 1 ms or more, the unit
    /// the line prints, so a key pass under 1 ms does not read "of 0 ms".
    /// </summary>
    [Theory]
    [InlineData(0.6, false)]
    [InlineData(1.0, true)]
    public void TheRemainderLine_NamesTheKeyPassItLeftOut_OnlyWhenItIsAWholeMillisecondOrMore(double keyPassMilliseconds, bool named)
    {
        var line = DuckDbFactCollector.DescribeRemainder(
            ServerName, ServerId, 1, TwelveSmallestRows, TimeSpan.FromMilliseconds(410), DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost,
            20_000, 11 * TwelveRowsADatabase, 11, TimeSpan.FromSeconds(6), TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(keyPassMilliseconds));

        const string Note = " (the hold less its key pass of ";
        if (named) Assert.Contains(Note + "1 ms) at 250 ms a hold, ", line, StringComparison.Ordinal);
        else Assert.DoesNotContain(Note, line, StringComparison.Ordinal);
        Assert.DoesNotContain("of 0 ms", line, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10673 on the fold: with the key pass taken out of the first hold, what is left is estimated inside the writers' configured
    /// park tail and goes in one final hold, where the estimate from the whole first hold is past it. Twelve databases, no fixed cost
    /// a hold, a host whose rows cost 2 ms each, and a first hold that reads 8 rows after a key pass of 1.8 s, which leaves no room
    /// for the first batch's pricing, with the remainder set against the configured tail, as in the product. The read is two holds,
    /// and the line on the first hold's remainder says it reads the rest in one hold.
    /// </summary>
    [Fact]
    public async Task TheRestGoesInOneFinalHold_WhenTheEstimateLessTheKeyPassIsInsideTheConfiguredTail_AndTheWholeHoldsEstimateIsPastIt()
    {
        const double HostMicrosPerRow = 2_000;
        SeedTwelve();
        var holdFixedCost = TimeSpan.Zero;
        var keyPass = TimeSpan.FromMilliseconds(1_800);
        var firstSpent = keyPass;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * HostMicrosPerRow);
        /* The shipped 1 s tail, which this host's initializers start past (HostWriteLockPark). */
        _duckDb.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;

        var (holds, later, lines) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, holdFixedCost, holdFixedCost, HostMicrosPerRow, configuredTail: true);

        /* Not vacuous: the eleven databases left are estimated inside the configured tail from the first hold less its key pass, and
           past it from the whole first hold. */
        var tail = DuckDbFactCollector.RemainderCeiling(_duckDb);
        const long Left = 11 * TwelveRowsADatabase;
        var adjusted = DuckDbFactCollector.RemainderCeilingEstimate(Left, TwelveSmallestRows, firstHold - keyPass, holdFixedCost, holdFixedCost);
        var unadjusted = DuckDbFactCollector.RemainderCeilingEstimate(Left, TwelveSmallestRows, firstHold, holdFixedCost, holdFixedCost);
        Assert.True(adjusted <= tail, $"the estimate less the key pass is {adjusted} against a tail of {tail}");
        Assert.True(unadjusted > tail, $"the whole hold's estimate is {unadjusted} against a tail of {tail}");
        Assert.Equal(2, holds);
        Assert.NotEmpty(later);
        Assert.All(later, held => Assert.Equal(holdFixedCost + TimeSpan.FromMicroseconds(Left * HostMicrosPerRow), held));
        var remainder = Assert.Single(lines, l => l.Contains("after hold 1, decided by the measured rate", StringComparison.Ordinal));
        Assert.Contains(" reads the rest in one hold after hold 1, ", remainder, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10673: with the key pass taken out of the first hold, a host whose rows are slow and whose holds cost more than the path's
    /// fixed cost still takes no hold past the one-hold ceiling. Twelve databases, the derived path's fixed cost, a host whose holds
    /// each cost 870 ms and 100 ms a row, and a first hold that reads 8 rows after a key pass of 1 s. Two databases a hold would pass
    /// the ceiling at the host's cost, so every hold after the first reads one database. The hold's time past the key pass, its
    /// fixed cost included, is what the rate is made from: a rate from the statement's time alone, with the path's fixed cost in
    /// place of the host's, sizes the second hold at two databases.
    /// </summary>
    [Fact]
    public async Task TheHoldsAfterTheFirst_StayInsideTheCeiling_WhenTheKeyPassIsTakenOut_OnAHostWhoseHoldsCostMoreThanTheFixedCost()
    {
        const double HostMicrosPerRow = 100_000;
        SeedTwelve();
        var hostFixed = TimeSpan.FromMilliseconds(870);
        var keyPass = TimeSpan.FromSeconds(1);
        var firstSpent = keyPass + hostFixed;
        var firstHold = firstSpent + TimeSpan.FromMicroseconds(TwelveSmallestRows * HostMicrosPerRow);

        var (holds, later, _) = await ReadTwelveAsync(
            firstHold, keyPass, firstSpent, DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost, hostFixed, HostMicrosPerRow);

        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        Assert.True(hostFixed + TimeSpan.FromMicroseconds(2 * TwelveRowsADatabase * HostMicrosPerRow) > ceiling);
        Assert.True(hostFixed + TimeSpan.FromMicroseconds(TwelveRowsADatabase * HostMicrosPerRow) <= ceiling);
        Assert.Equal(12, holds);
        Assert.NotEmpty(later);
        Assert.All(later, held => Assert.True(held <= ceiling, $"a hold took {held} at the host's cost"));
    }

    /// <summary>
    /// The keys are read once, in the first hold, and the holds after it read their databases' keys from there: a query with two plans
    /// stored in a database between the first hold and that database's hold is not a key, so the read returns no row of it, while a
    /// read that starts after it finds it. Db3 is the smallest of three databases, so the first hold reads it alone. A hold a database.
    /// </summary>
    [Fact]
    public async Task AKeyStoredAfterTheFirstHold_IsNotReadByALaterHold()
    {
        var statements = new List<string>();
        for (var q = 1; q <= 3; q++)
            statements.AddRange(Query("Db1", q, Shape.InBoth, 300_000 + q * 1_000));
        for (var q = 4; q <= 5; q++)
            statements.AddRange(Query("Db2", q, Shape.InBoth, 300_000 + q * 1_000));
        statements.AddRange(Query("Db3", 6, Shape.InBoth, 306_000));
        Execute(statements);
        var token = TestContext.Current.CancellationToken;
        var holds = 0;
        var between = 0;
        var paired = Counted(_duckDb, TimeSpan.Zero, () => Interlocked.Increment(ref holds));
        paired.AfterPlanRegressionDatabaseReadForTests = () =>
        {
            /* After the first hold and before the second, with no lock held. */
            if (Interlocked.Increment(ref between) == 1) Execute(Query("Db2", 99, Shape.InBoth, 900_000));
        };
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
        }

        /* At a zero target the smallest database goes whole in the first hold and each later hold takes one key of its database: Db2's two and Db1's three. */
        Assert.Equal(6, holds);
        Assert.Equal(1, paired.KeyPassReadsForTests);
        foreach (var context in new[] { Baseline(), Comparison() })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromPair, pairTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, _) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);

            Assert.True(pairTime.FromKeep);
            /* Db2 was read in a later hold, with the keys of the first. */
            Assert.Contains(fromPair, c => c.DatabaseName == "Db2" && c.QueryId == 4);
            Assert.DoesNotContain(fromPair, c => c.QueryId == 99);
            Assert.Contains(own, c => c.DatabaseName == "Db2" && c.QueryId == 99);
            Assert.Equal(own.Where(c => c.QueryId != 99), fromPair);
        }
    }

    /// <summary>
    /// #9994: the keyed statement adds <c>AND query_id IN (...)</c> over its batch's keyed query ids, so a scan drops the rows of every
    /// other query early, and the semi join on the keys stays, so the rows are the statement's own. Queries of one plan share every
    /// keyed database here, 15 of them in each, and the statement returns the same rows with the filter as the statement that finds
    /// its own queries of two plans does, for every batch. The filter lists a batch's distinct keyed query ids, in order, each
    /// replica of a query once.
    /// </summary>
    [Fact]
    public async Task TheKeyedStatement_ReturnsTheSameRowsWithItsQueryIdFilter_WhenOtherQueriesShareItsDatabases()
    {
        SeedMixed();
        var others = new List<string>();
        for (var q = 0; q < 15; q++)
        {
            others.AddRange(Query("Db1", 700 + q, Shape.OnePlan, 0));
            others.AddRange(Query("Db2", 800 + q, Shape.OnePlan, 0));
            others.AddRange(Query("Db3", 900 + q, Shape.OnePlan, 0));
        }
        Execute(others);
        var token = TestContext.Current.CancellationToken;
        var context = Baseline();
        var first = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Baseline());
        var second = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Comparison());
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, token);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var keys = new DuckDbFactCollector.PlanRegressionKeyPass(first, second);
        var listed = await keys.ReadAsync(connection, context, plan, both, null);

        /* Not vacuous: each keyed database holds rows of queries with one plan beside its keyed queries' rows, and the key pass lists
           all of them. */
        Assert.Equal(8L * (DuckDbFactCollector.PlanRegressionCandidateLimit + 10 + 15), listed.Single(d => d.Name == "Db1").Rows);
        Assert.Equal("AND query_id IN (301, 302, 303, 304, 305)", keys.QueryIdFilter(["Db3"]));
        Assert.Equal("AND query_id IN (201, 202, 203, 204, 205, 206, 207, 208, 301, 302, 303, 304, 305)", keys.QueryIdFilter(["Db2", "Db3"]));
        Assert.DoesNotContain("700", keys.QueryIdFilter(["Db1"]), StringComparison.Ordinal);

        var batches = new IReadOnlyList<string>?[] { null, ["Db1"], ["Db2"], ["Db3"], ["Db2", "Db3"], ["Db1", "Db4"], ["Db3", "Db5"] };
        foreach (var batch in batches)
        {
            var own = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, batch, both, first, second);
            var fromKeys = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, batch, both, first, second, keys: keys);
            Assert.Equal(own, fromKeys);
        }

        var all = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second);
        Assert.NotEmpty(all);
        Assert.DoesNotContain(all, r => r.Row.Candidate.QueryId >= 700);
    }

    /// <summary>
    /// #9994: a batch of databases that holds no key adds no query id filter, so a read that finds no key reads as it did, and a read
    /// that names no database (every database) adds none either. The filter of a batch of keyed and unkeyed databases is the keyed
    /// ones' alone.
    /// </summary>
    [Fact]
    public async Task AKeyedBatchOfDatabasesWithNoKey_AddsNoQueryIdFilter()
    {
        SeedMixed();
        var token = TestContext.Current.CancellationToken;
        var context = Baseline();
        var first = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Baseline());
        var second = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Comparison());
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", both.ScanStart, token);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var keys = new DuckDbFactCollector.PlanRegressionKeyPass(first, second);
        await keys.ReadAsync(connection, context, plan, both, null);

        Assert.Equal("", keys.QueryIdFilter(["Db4", "Db5"]));
        Assert.Equal("", keys.QueryIdFilter(["NoSuchDatabase"]));
        Assert.Equal("", keys.QueryIdFilter([]));
        Assert.Equal(keys.QueryIdFilter(["Db3"]), keys.QueryIdFilter(["Db3", "Db4", "Db5"]));
        Assert.Empty(await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, ["Db4", "Db5"], both, first, second, keys: keys));
        var own = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second);
        var fromKeys = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second, keys: keys);
        Assert.Equal(own, fromKeys);
    }

    /// <summary>
    /// The rows of the first statement hold of one compare read over <see cref="SeedTwelve"/>, whose key pass lists 184 rows (the
    /// 8 of Db01 and 16 of each of Db02 to Db12), with a key pass that takes <paramref name="keyPass"/>, a first hold that has spent
    /// <paramref name="firstSpent"/> when a first batch is priced from the list, and with <paramref name="storedFit"/> the fit the
    /// server's compare reads measured, or none. A hold has no fixed cost and the remainder is never set inside the park tail. With a
    /// stored fit the key pass holds alone and the first statement hold's time is 10 ms, and with none the first hold carries the key
    /// pass, so its time is the key pass and 10 ms. Returns the rows and the statements the read ran, and asserts that each
    /// window's candidates are its own statement's.
    /// </summary>
    private async Task<(long FirstRows, int Statements)> ReadTheFirstStatementHoldAsync(
        TimeSpan keyPass, TimeSpan firstSpent, DuckDbFactCollector.PlanRegressionHoldFit? storedFit)
    {
        SeedTwelve();
        if (storedFit is { } fit) DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, DuckDbFactCollector.PlanRegressionFitRead.Compare, fit);
        long? firstRows = null;
        var statements = 0;
        var timesAsked = 0;
        var price = PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        var paired = Counted(_duckDb, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, () => Interlocked.Increment(ref statements));
        DuckDbFactCollector.SetRowPriceForTests(_ => 1.0);
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetFirstHoldSpentForTests(firstSpent);
        DuckDbFactCollector.SetKeyPassTimeForTests(keyPass);
        DuckDbFactCollector.SetFirstHoldSetupForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetHoldTimeForTests((rows, _) =>
        {
            /* The first hold's time is asked for twice, when it is reported and when the hold after it is sized, and the key pass hold
               of a read with a stored fit is asked for none: the first time asked is the first statement hold's. */
            var firstHold = Interlocked.Increment(ref timesAsked) <= 2;
            if (firstHold) firstRows ??= rows;
            return TimeSpan.FromMilliseconds(10) + (firstHold && storedFit is null ? keyPass : TimeSpan.Zero);
        });

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(), Comparison()));
        }
        finally
        {
            DuckDbFactCollector.SetRowPriceForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetKeyPassTimeForTests(null);
            DuckDbFactCollector.SetFirstHoldSetupForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        Assert.Equal(1.0, price.Factor);
        Assert.Equal(1, paired.KeyPassReadsForTests);
        var token = TestContext.Current.CancellationToken;
        foreach (var context in new[] { Baseline(), Comparison() })
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), token);
            var (fromPair, pairTime) = await paired.ReadPlanRegressionCostAsync(context, plan);
            var (own, _) = await new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() }.ReadPlanRegressionCostAsync(context, plan);
            Assert.True(pairTime.FromKeep);
            Assert.NotEmpty(own);
            Assert.Equal(own, fromPair);
        }

        return (firstRows!.Value, statements);
    }

    /// <summary>
    /// #9994: the first statement hold of a read of batches whose server holds a stored compare fit is sized after the key pass hold from the
    /// key pass's time per row times <see cref="DuckDbFactCollector.PlanRegressionStatementReadsPerKeyPassRow"/>, never above the
    /// rows the stored fit says fit the one-hold ceiling at its rate times
    /// <see cref="DuckDbFactCollector.PlanRegressionRemainderRateMargin"/>. With no stored fit the key pass and the first batch share
    /// the first hold, and the batch is the rows a first hold priced from the list takes, whatever the key pass cost. The hold takes,
    /// largest first, the databases that fit those rows. Twelve databases of 184 rows: a 20 ms key pass fits every row (14,720), and
    /// a 3 s key pass 98 rows. A fit of 250 ms and 40 ms a row (60 ms with the margin) fits 62 rows, so the hold takes three
    /// databases of 16 rows and the 8-row one, 56. Where the fit is looser than the key pass's rows, the key pass's rows decide: 98
    /// rows take six databases, 96. A fit that fits everything leaves the whole read to one statement. With no fit, a first hold that
    /// has spent past its one-hold limit has no room, so it reads the smallest database alone, 8 rows, and one that has spent
    /// nothing takes the whole read, 184, with a 3 s key pass as with a 20 ms one.
    /// </summary>
    [Theory]
    [InlineData(20, 250, 40_000d, 0, 56)]
    [InlineData(3_000, 100, 10d, 0, 96)]
    [InlineData(20, 100, 10d, 0, 184)]
    [InlineData(20, -1, 0d, 1_950, 8)]
    [InlineData(20, -1, 0d, 0, 184)]
    [InlineData(3_000, -1, 0d, 0, 184)]
    public async Task TheFirstStatementHold_TakesNoMoreThanTheKeyPassRateFitsNorTheStoredFit_AndWithNoFitTheFirstHoldPricingAlone(
        int keyPassMilliseconds, int fitFixedMilliseconds, double fitMicrosPerRow, int firstSpentMilliseconds, long expectedRows)
    {
        var fit = fitFixedMilliseconds < 0
            ? (DuckDbFactCollector.PlanRegressionHoldFit?)null
            : new DuckDbFactCollector.PlanRegressionHoldFit(fitFixedMilliseconds * 1_000d, fitMicrosPerRow);

        var (firstRows, statements) = await ReadTheFirstStatementHoldAsync(
            TimeSpan.FromMilliseconds(keyPassMilliseconds), TimeSpan.FromMilliseconds(firstSpentMilliseconds), fit);

        Assert.Equal(expectedRows, firstRows);
        /* A hold that takes every row is the only statement, and one that does not leaves rows for another. */
        Assert.Equal(expectedRows == 184, statements == 1);
        /* Not vacuous: the key pass's rows alone fit every row of the 20 ms key pass, so it is the stored fit or the first hold's
           pricing that cuts the hold, and the 3 s key pass's rows fit 98. */
        var keyPassRows = DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds
            / (keyPassMilliseconds * 1_000d / 184 * DuckDbFactCollector.PlanRegressionStatementReadsPerKeyPassRow);
        Assert.Equal(keyPassMilliseconds == 20, keyPassRows > 184);
        if (fit is { } stored)
        {
            var fitRows = (DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds - stored.FixedMicros)
                / (stored.MicrosPerRow * DuckDbFactCollector.PlanRegressionRemainderRateMargin);
            Assert.True(firstRows <= fitRows, $"the first statement hold read {firstRows} rows of the {fitRows} the fit allows");
        }
    }

    /// <summary>
    /// #11484: the key pass holds alone whether or not the server has a stored compare fit (#9994, #11345). Twelve databases, the
    /// derived path's fixed cost, a host whose holds cost that and 20 ms a row, a key pass of 1.64 s and a first statement hold that
    /// reads Db01's 8 rows. The key pass is a hold of its own, so the first statement hold's time holds no key pass: the remainder
    /// line gives that time and names no key pass, and the first statement's rate is the host's, so the second hold takes the same
    /// databases and the read takes the same holds with a stored fit that fits 13 rows or none.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheKeyPassHoldsAlone_WhetherOrNotTheServerHasAStoredCompareFit(bool storedFit)
    {
        const double HostMicrosPerRow = 20_000;
        SeedTwelve();
        var holdFixedCost = DuckDbFactCollector.PlanRegressionDerivedHoldFixedCost;
        var keyPass = TimeSpan.FromMilliseconds(1_640);
        var firstSpent = keyPass + holdFixedCost;
        var statementHold = holdFixedCost + TimeSpan.FromMicroseconds(TwelveSmallestRows * HostMicrosPerRow);
        var fit = new DuckDbFactCollector.PlanRegressionHoldFit(100_000, 195_000);

        var (holds, later, lines) = await ReadTwelveAsync(
            keyPass + statementHold, keyPass, firstSpent, holdFixedCost, holdFixedCost, HostMicrosPerRow,
            storedFit: storedFit ? fit : null);

        var ceiling = DuckDbFactCollector.PlanRegressionOneHoldCeiling;
        var room = (ceiling - holdFixedCost).TotalMicroseconds;
        var databasesAHold = (int)(room / HostMicrosPerRow) / TwelveRowsADatabase;
        var oneSample = DuckDbFactCollector.PlanRegressionOneSampleHoldCeiling(DuckDbFactCollector.PlanRegressionComparePairHoldTarget);
        var secondHold = (int)((oneSample - holdFixedCost).TotalMicroseconds / HostMicrosPerRow) / TwelveRowsADatabase;
        Assert.InRange(databasesAHold, 2, 11);
        Assert.InRange(secondHold, 2, databasesAHold - 1);
        /* Not vacuous: the fit fits Db01 and no second database, and at the rate of a hold that carried the key pass the ceiling fits
           less than two databases. */
        var fitRows = (ceiling.TotalMicroseconds - fit.FixedMicros) / (fit.MicrosPerRow * DuckDbFactCollector.PlanRegressionRemainderRateMargin);
        Assert.True(fitRows >= TwelveSmallestRows && fitRows < TwelveSmallestRows + TwelveRowsADatabase, $"the fit fits {fitRows} rows");
        Assert.True(room / ((keyPass + statementHold - holdFixedCost).TotalMicroseconds / TwelveSmallestRows) < 2 * TwelveRowsADatabase);
        Assert.Equal(2 + (11 - secondHold + databasesAHold - 1) / databasesAHold, holds);
        Assert.NotEmpty(later);
        Assert.All(later, held => Assert.True(held <= ceiling, $"a hold took {held} at the host's rate"));
        var remainder = Assert.Single(lines, l => l.Contains("after hold 1, decided by the measured rate", StringComparison.Ordinal));
        Assert.Contains(
            $" over {TwelveSmallestRows} rows in {(long)statementHold.TotalMilliseconds} ms at {(long)holdFixedCost.TotalMilliseconds} ms a hold, ",
            remainder, StringComparison.Ordinal);
        Assert.DoesNotContain("key pass", remainder, StringComparison.Ordinal);
    }

    /// <summary>
    /// One compare read of <paramref name="serverId"/> over <see cref="SeedTwelve"/>'s databases (184 rows a server) with a key pass
    /// that takes <paramref name="keyPass"/> and a first hold that has spent <paramref name="firstSpent"/> when a first batch is
    /// priced from the list. Each statement hold takes <paramref name="statementTime"/> of its rows, and a first hold that carries the
    /// key pass (<paramref name="keyPassInFirstHold"/>) takes that much more. A hold has no fixed cost and the remainder is never set
    /// inside the park tail. Returns the rows of the first statement hold and the statements the read ran.
    /// </summary>
    private async Task<(long FirstRows, int Statements)> CompareOfAsync(
        int serverId, TimeSpan keyPass, TimeSpan firstSpent, Func<long, TimeSpan> statementTime, bool keyPassInFirstHold)
    {
        long? firstRows = null;
        var statements = 0;
        var timesAsked = 0;
        PlanRegressionHoldPrice.ReplaceForTests(_duckDb, new global::Lite.Tests.PlanRegressionHoldPriceTests.ManualTime());
        var paired = Counted(_duckDb, DuckDbFactCollector.PlanRegressionComparePairHoldTarget, () => Interlocked.Increment(ref statements));
        DuckDbFactCollector.SetRowPriceForTests(_ => 1.0);
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetFirstHoldSpentForTests(firstSpent);
        DuckDbFactCollector.SetKeyPassTimeForTests(keyPass);
        DuckDbFactCollector.SetFirstHoldSetupForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetHoldTimeForTests((rows, _) =>
        {
            /* The first hold's time is asked for twice, when it is reported and when the hold after it is sized, and the key pass hold
               of a read with a fit is asked for none: the first time asked is the first statement hold's. */
            var firstHold = Interlocked.Increment(ref timesAsked) <= 2;
            if (firstHold) firstRows ??= rows;
            return statementTime(rows) + (firstHold && keyPassInFirstHold ? keyPass : TimeSpan.Zero);
        });

        try
        {
            Assert.True(await paired.ReadPlanRegressionCostForBothAsync(Baseline(serverId), Comparison(serverId)));
        }
        finally
        {
            DuckDbFactCollector.SetRowPriceForTests(null);
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
            DuckDbFactCollector.SetKeyPassTimeForTests(null);
            DuckDbFactCollector.SetFirstHoldSetupForTests(null);
            DuckDbFactCollector.SetHoldTimeForTests(null);
            PlanRegressionHoldPrice.ReplaceForTests(_duckDb);
        }

        return (firstRows!.Value, statements);
    }

    /// <summary>
    /// #11345: a compare learns a fit from its own statement holds, and the next compare on that server sizes its first statement hold
    /// from it, the key pass holding alone. Two servers hold the same twelve databases. A first compare on server A has no fit, and
    /// its first hold has no room, so it reads Db01's 8 rows alone and goes on in holds that read other row counts, at 250 ms and 40
    /// ms a row: it learns that floor and rate. A first compare on server B, which has none, reads its 184 rows in one statement as
    /// a read with no fit does, and learns nothing from one hold. A's next compare reads 56 rows in its first statement hold: the
    /// 62 rows its fit says fit the one-hold ceiling (at 60 ms a row with the margin), the databases that fit them, largest first.
    /// </summary>
    [Fact]
    public async Task ACompare_LearnsAFitFromItsOwnHolds_ThatSizesTheNextCompareOnItsServer_AndNoOther()
    {
        const double FloorMicros = 250_000;
        const double MicrosPerRow = 40_000;
        const int FitFirstHoldRows = 56;
        var compare = DuckDbFactCollector.PlanRegressionFitRead.Compare;
        SeedTwelve();
        _seedServerId = OtherServerId;
        SeedTwelve();
        _seedServerId = ServerId;
        var wholeRead = TwelveSmallestRows + 11 * TwelveRowsADatabase;
        var keyPass = TimeSpan.FromMilliseconds(20);
        TimeSpan Statement(long rows) => TimeSpan.FromMicroseconds(FloorMicros + rows * MicrosPerRow);

        var learning = await CompareOfAsync(ServerId, keyPass, TimeSpan.FromMilliseconds(1_950), Statement, keyPassInFirstHold: false);
        var fitOfA = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, compare);
        var fitOfBBefore = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, OtherServerId, compare);
        var onB = await CompareOfAsync(OtherServerId, keyPass, TimeSpan.Zero, Statement, keyPassInFirstHold: false);
        var fitOfBAfter = DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, OtherServerId, compare);
        var next = await CompareOfAsync(ServerId, keyPass, TimeSpan.Zero, Statement, keyPassInFirstHold: false);

        Assert.Equal(TwelveSmallestRows, learning.FirstRows);
        Assert.True(learning.Statements > 1, $"the first compare on A ran {learning.Statements} statements");
        Assert.NotNull(fitOfA);
        Assert.Equal(FloorMicros, fitOfA!.Value.FixedMicros, 1);
        Assert.Equal(MicrosPerRow, fitOfA.Value.MicrosPerRow, 1);
        Assert.Null(fitOfBBefore);
        Assert.Equal(wholeRead, onB.FirstRows);
        Assert.Equal(1, onB.Statements);
        Assert.Null(fitOfBAfter);
        Assert.Equal(FitFirstHoldRows, next.FirstRows);
        Assert.True(next.Statements > 1, $"the next compare on A ran {next.Statements} statements");
        /* Not vacuous: the fit fits fewer rows than the read holds, and the key pass's own rate fits every row. */
        var fitRows = (DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds - FloorMicros)
            / (MicrosPerRow * DuckDbFactCollector.PlanRegressionRemainderRateMargin);
        Assert.InRange(fitRows, FitFirstHoldRows, wholeRead - 1);
        Assert.True(DuckDbFactCollector.PlanRegressionOneHoldCeiling.TotalMicroseconds
            / (keyPass.TotalMicroseconds / wholeRead * DuckDbFactCollector.PlanRegressionStatementReadsPerKeyPassRow) > wholeRead);
    }

    /// <summary>
    /// #11345: a compare whose first statement hold, sized from its server's fit, runs past the estimate that fit gave it forgets the
    /// fit when it learns none of its own, as a one-window cost read does. The fit says 100 ms and 1 us a row, which puts the
    /// 184 rows in one hold estimated at 100 ms and 184 rows at 1.5 us, and one hold gives a read no fit of its own. A hold of 3 s
    /// is past that estimate, so the fit is forgotten. A hold of the floor and the rows at the fit's rate is inside it, and the fit
    /// stands.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACompare_ForgetsItsFit_OnlyWhenItsFirstStatementHoldRunsPastTheEstimateTheFitGave(bool overruns)
    {
        SeedTwelve();
        var compare = DuckDbFactCollector.PlanRegressionFitRead.Compare;
        var taught = new DuckDbFactCollector.PlanRegressionHoldFit(100_000, 1.0);
        DuckDbFactCollector.PlanRegressionHoldFit.Learn(_duckDb, ServerId, compare, taught);
        var wholeRead = TwelveSmallestRows + 11 * TwelveRowsADatabase;
        TimeSpan Statement(long rows) => overruns ? TimeSpan.FromSeconds(3) : TimeSpan.FromMicroseconds(taught.FixedMicros + rows * taught.MicrosPerRow);

        var read = await CompareOfAsync(ServerId, TimeSpan.FromMilliseconds(20), TimeSpan.Zero, Statement, keyPassInFirstHold: false);

        Assert.Equal(wholeRead, read.FirstRows);
        Assert.Equal(1, read.Statements);
        Assert.Equal<DuckDbFactCollector.PlanRegressionHoldFit?>(
            overruns ? null : taught, DuckDbFactCollector.PlanRegressionHoldFit.Learned(_duckDb, ServerId, compare));
    }
}
