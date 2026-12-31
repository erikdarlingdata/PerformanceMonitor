using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994 part 2: the cost statement reads the reduced source (the newest row of every Query Store interval, plus the raw rows of the
/// intervals a window cuts through) and returns the rows the full read of every raw row returns. Every test seeds a store through the
/// collector's own publish, moves some rows to an archive file, and compares the two reads on the same store: single and pair, in one
/// statement or in batches of databases, with the 100-row cut. Each case is one way the newest rows, the pending rows or the derived
/// files can lag the raw rows, or one way an interval can sit across a window edge.
/// </summary>
[Collection(StoreLockRendezvousCollection.Name)]
public sealed partial class PlanRegressionReducedSourceTests : IDisposable
{
    private const int ServerId = 9994;
    private const string Table = "query_store_stats";
    private static readonly DateTime Now = Whole(DateTime.UtcNow);
    private static readonly DateTime Old = Now.AddDays(-5);
    private static readonly DateTime Recent = Now.AddHours(-1);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsReduced_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly List<DuckDbInitializer> _stores = [];
    private long _nextId = 1;

    public PlanRegressionReducedSourceTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
    }

    public void Dispose()
    {
        foreach (var store in _stores) store.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static DateTime Whole(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private sealed record Row(
        long Id, DateTime CollectionTime, long? Executions, long QueryId, long PlanId, string Hash, long Cpu, long Interval, DateTime LastExecution,
        string Database = "Db1", string? Role = null, DateTime? First = null, bool NullFirst = false, bool NullQueryHash = false,
        string? QueryHash = null);

    private async Task<DuckDbInitializer> NewStoreAsync()
    {
        var store = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        _stores.Add(store);
        await store.InitializeFromTemplateAsync();
        return store;
    }

    /// <summary>One query: a cheap plan in two old intervals and a costly plan in two recent ones, two snapshots of each interval.</summary>
    private List<Row> Query(long q, string database = "Db1", long costly = 200_000, DateTime? latest = null, string? role = null)
    {
        var newest = latest ?? Recent;
        var rows = new List<Row>();
        for (var interval = 0; interval < 2; interval++)
        {
            var coldLast = Old.AddHours(interval);
            rows.Add(new Row(_nextId++, coldLast.AddMinutes(1), 30, q, q * 10 + 1, "0xCHEAP" + q, 20_000, 1 + interval, coldLast, database, role));
            rows.Add(new Row(_nextId++, coldLast.AddMinutes(2), 60, q, q * 10 + 1, "0xCHEAP" + q, 20_000, 1 + interval, coldLast, database, role));
            var hotLast = newest.AddMinutes(interval * 10);
            rows.Add(new Row(_nextId++, hotLast.AddMinutes(1), 30, q, q * 10 + 2, "0xCOSTLY" + q, costly, 11 + interval, hotLast, database, role));
            rows.Add(new Row(_nextId++, hotLast.AddMinutes(2), 60, q, q * 10 + 2, "0xCOSTLY" + q, costly, 11 + interval, hotLast, database, role));
        }

        return rows;
    }

    private Row Snapshot(long q, long interval, DateTime collected, DateTime lastExec, long cpu, long? execs = 60, string database = "Db1") =>
        new(_nextId++, collected, execs, q, q * 10 + 2, "0xCOSTLY" + q, cpu, interval, lastExec, database);

    /// <summary>The collector's publish: stage the rows, then <c>Publish</c>, so the pending append runs as it does in production.</summary>
    private static void Publish(DuckDbInitializer store, IEnumerable<Row> rows, int serverId = ServerId)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        var plan = TextDimensionWriter.PlanFor(connection, Table);
        TextDimensionWriter.CreateStage(connection, Table);
        try
        {
            foreach (var row in rows)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $@"
INSERT INTO {TextDimensionWriter.StageName(Table)}
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_duration_us, min_duration_us,
     max_duration_us, avg_cpu_time_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, replica_role, avg_rowcount)
VALUES ($1, $2, {serverId}, 'SRV', $3, $4, $5, 'Regular', $6, $7, 'SELECT 1', $14, $8, $9, 1, 20, $10, $11, false, 0, $12, $13, 10)";
                foreach (var value in new object?[]
                         {
                             row.Id, row.CollectionTime, row.Database, row.QueryId, row.PlanId, row.NullFirst ? null : row.First ?? Now.AddDays(-20), row.LastExecution,
                             row.Executions, row.Cpu + 20_000, row.Cpu, row.Hash, row.Interval, row.Role, row.NullQueryHash ? null : row.QueryHash ?? "0xH",
                         })
                {
                    cmd.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
                }

                cmd.ExecuteNonQuery();
            }

            TextDimensionWriter.Publish(connection, Table, plan);
        }
        finally
        {
            TextDimensionWriter.DropStage(connection, Table);
        }
    }

    private static void Execute(DuckDbInitializer store, params string[] statements)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    private static Task<QueryStoreIntervalNewest.RefreshOutcome> RefreshAsync(DuckDbInitializer store) =>
        QueryStoreIntervalNewest.RefreshAsync(store, TimeSpan.FromSeconds(10), null, TestContext.Current.CancellationToken);

    /// <summary>What the archive does: the rows before <paramref name="boundary"/> go to a Parquet file, and leave the hot table and the newest tables.</summary>
    private async Task ArchiveBeforeAsync(DuckDbInitializer store, DateTime boundary, string name)
    {
        var path = Path.Combine(store.ArchivePath, name).Replace("\\", "/");
        Execute(store,
            $"COPY (SELECT * FROM {Table} WHERE collection_time < {Ts(boundary)}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)",
            $"DELETE FROM {Table} WHERE collection_time < {Ts(boundary)}",
            $"DELETE FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE collection_time < {Ts(boundary)}",
            $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE collection_time < {Ts(boundary)}");
        await store.CreateArchiveViewsAsync();
    }

    private static Task ReconcileAsync(DuckDbInitializer store) =>
        QueryStoreDerivedFiles.ReconcileAsync(store.ArchivePath, null, TestContext.Current.CancellationToken);

    private static AnalysisContext Context(DateTime end) => new()
    {
        ServerId = ServerId,
        ServerName = "SRV",
        TimeRangeStart = end.AddHours(-4),
        TimeRangeEnd = end,
    };

    private static DuckDbFactCollector.PlanRegressionCostWindow Scan(DateTime end) => DuckDbFactCollector.PlanRegressionCostWindow.Exact(Context(end));

    private static async Task<(DuckDbFactCollector.RankedPlanRegression[] Full, DuckDbFactCollector.RankedPlanRegression[] Reduced)> ReadSingleAsync(
        DuckDbInitializer store, bool batched, ArchiveReadPlan? plan = null, DateTime? end = null)
    {
        var token = TestContext.Current.CancellationToken;
        var context = Context(end ?? Now);
        var scan = Scan(end ?? Now);
        plan ??= await store.PlanArchiveReadAsync(Table, "last_execution_time", scan.ScanStart, token);

        List<DuckDbFactCollector.RankedPlanRegression> full;
        using (var readLock = store.AcquireReadLock(token))
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(token);
            full = await DuckDbFactCollector.ReadRankedPlanRegressionCandidatesAsync(connection, context, plan, DuckDbFactCollector.PlanRegressionCostSql, null, scan);
        }

        var (reduced, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store, context, plan,
            (connection, databases, source) => DuckDbFactCollector.ReadRankedPlanRegressionCandidatesAsync(
                connection, context, plan, DuckDbFactCollector.PlanRegressionCostSql, databases, scan, source),
            null, null, batched ? TimeSpan.FromTicks(1) : null, scan, [new QueryStoreReducedSource.Window(scan.ScanStart, scan.ScanEnd)]);

        static DuckDbFactCollector.RankedPlanRegression[] Cut(IEnumerable<DuckDbFactCollector.RankedPlanRegression> rows) =>
            DuckDbFactCollector.InRankOrder(rows, r => r.Key).Take(DuckDbFactCollector.PlanRegressionCandidateLimit).ToArray();

        return (Cut(full), Cut(reduced));
    }

    private static Task<(List<DuckDbFactCollector.WindowedPlanRegression> Full, List<DuckDbFactCollector.WindowedPlanRegression> Reduced)> ReadPairAsync(
        DuckDbInitializer store, bool batched) => ReadPairAsync(store, batched, Now.AddHours(-2), Now);

    /// <summary>The pair read of the windows ending at <paramref name="firstEnd"/> and <paramref name="secondEnd"/>, full and reduced.</summary>
    private static async Task<(List<DuckDbFactCollector.WindowedPlanRegression> Full, List<DuckDbFactCollector.WindowedPlanRegression> Reduced)> ReadPairAsync(
        DuckDbInitializer store, bool batched, DateTime firstEnd, DateTime secondEnd)
    {
        var token = TestContext.Current.CancellationToken;
        var context = Context(secondEnd);
        var first = Scan(firstEnd);
        var second = Scan(secondEnd);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);

        List<DuckDbFactCollector.WindowedPlanRegression> full;
        using (var readLock = store.AcquireReadLock(token))
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(token);
            full = await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second);
        }

        var (reduced, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
            store, context, plan,
            (connection, databases, source) => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source),
            null, null, batched ? TimeSpan.FromTicks(1) : null, both,
            [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)]);

        /* #9994: the compare's read, its key pass in the first hold and its statements reading their queries of two plans from the
           keys, returns the full read's rows too, in one hold or a hold a database. */
        var keyPass = new DuckDbFactCollector.PlanRegressionKeyPass(first, second);
        List<DuckDbFactCollector.WindowedPlanRegression> keyed;
        DuckDbFactCollector.SetHoldFixedCostForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetRemainderCeilingForTests(TimeSpan.Zero);
        try
        {
            (keyed, _) = await DuckDbFactCollector.ReadPlanRegressionByDatabaseAsync(
                store, context, plan,
                (connection, databases, source) => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(
                    connection, context, plan, databases, both, first, second, source, keys: keyPass),
                null, null, batched ? TimeSpan.Zero : TimeSpan.FromHours(1), both,
                [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
                firstBatchInListHold: true, keyPass: keyPass);
        }
        finally
        {
            DuckDbFactCollector.SetHoldFixedCostForTests(null);
            DuckDbFactCollector.SetRemainderCeilingForTests(null);
        }

        static List<DuckDbFactCollector.WindowedPlanRegression> Cut(IEnumerable<DuckDbFactCollector.WindowedPlanRegression> rows) =>
            rows.GroupBy(r => r.Window).OrderBy(g => g.Key)
                .SelectMany(g => DuckDbFactCollector.InRankOrder(g, r => r.Row.Key).Take(DuckDbFactCollector.PlanRegressionCandidateLimit))
                .ToList();

        Assert.Equal(Cut(full), Cut(keyed));
        Assert.Equal(1, keyPass.Reads);
        return (Cut(full), Cut(reduced));
    }

    /// <summary>The queries every test starts from: regressed, in two databases, one with a replica role.</summary>
    private void SeedBase(List<Row> hot)
    {
        hot.AddRange(Query(1));
        hot.AddRange(Query(2, costly: 300_000));
        hot.AddRange(Query(3, "Db2", 250_000));
        hot.AddRange(Query(4, "Db2", role: "PRIMARY"));
    }

    private static void AssertSame(
        DuckDbFactCollector.RankedPlanRegression[] full, DuckDbFactCollector.RankedPlanRegression[] reduced, int atLeast)
    {
        /* Not vacuous: the full read finds the regressed queries, so equality means the reduced read found them too. */
        Assert.True(full.Length >= atLeast, $"the full read returned {full.Length} rows");
        Assert.Equal(full, reduced);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HotRows_AllMergedIntoTheNewestTable_ReadTheSame(bool batched)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();

        var (full, reduced) = await ReadSingleAsync(store, batched);
        AssertSame(full, reduced, 4);
    }

    [Fact]
    public async Task RowsStillPending_AreReadBesideTheNewestTable()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows.Where(r => r.QueryId != 4));
        await RefreshAsync(store);
        /* Query 4 and a newer snapshot of query 1 arrive after the refresh: only the pending table holds them. */
        Publish(store, rows.Where(r => r.QueryId == 4).Concat([Snapshot(1, 12, Recent.AddMinutes(30), Recent.AddMinutes(10), 700_000)]));
        await store.CreateArchiveViewsAsync();

        Assert.True(Scalar(store, $"SELECT count(*) FROM {QueryStoreIntervalNewestSql.PendingTable}") > 0);
        var (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 4);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheLimit_AndTheOrder_AreTheFullReads(bool batched)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        for (var q = 1; q <= 105; q++)
        {
            rows.AddRange(Query(q, "Db" + (q % 3), 150_000 + q * 1_000));
        }

        Publish(store, rows);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();

        var (full, reduced) = await ReadSingleAsync(store, batched);
        Assert.Equal(DuckDbFactCollector.PlanRegressionCandidateLimit, full.Length);
        Assert.Equal(full, reduced);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ArchivedOldRows_WithDerivedFiles_ReadTheSame_AndANewCollectionAfterTheBuildIsRead(bool batched)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        Assert.NotEmpty(Directory.GetFiles(Path.Combine(store.ArchivePath, QueryStoreDerivedFiles.DirectoryName), "*.parquet"));

        /* A collection after the derived files were built: a newer, much costlier snapshot of query 2's second interval, then a new query. */
        Publish(store, [Snapshot(2, 12, Recent.AddMinutes(40), Recent.AddMinutes(10), 900_000), .. Query(5, "Db2", 400_000)]);
        await store.CreateArchiveViewsAsync();

        var (full, reduced) = await ReadSingleAsync(store, batched);
        AssertSame(full, reduced, 5);
    }

    [Fact]
    public async Task AnArchiveFileAdded_BeforeItsDerivedFileIsBuilt_IsReadWhole_AndTheSameAfter()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        /* A second file arrives with its own rows (query 6's cheap plan, archived; its costly plan is hot) and no derived file yet. */
        Publish(store, Query(6, "Db1", 500_000));
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");

        var (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 5);

        await ReconcileAsync(store);
        (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 5);
    }

    [Fact]
    public async Task AFileRewritten_AfterItsDerivedFileWasBuilt_IsNotReadThroughTheStaleDerivedFile()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        var name = "20260101_000000_query_store_stats.parquet";
        await ArchiveBeforeAsync(store, Now.AddDays(-1), name);
        await ReconcileAsync(store);

        /* Compaction rewrites the file: here it gains a costlier archived snapshot of query 1's costly interval (and is longer, so
           it is a different file to the derived name). The stale derived file still holds the older newest row. */
        var path = Path.Combine(store.ArchivePath, name).Replace("\\", "/");
        var extra = Path.Combine(store.ArchivePath, "extra.parquet").Replace("\\", "/");
        var late = Snapshot(1, 11, Old.AddHours(2), Old.AddHours(2), 1_500_000, 90);
        Publish(store, [late]);
        Execute(store,
            $"COPY (SELECT * FROM {Table} WHERE collection_id = {late.Id}) TO '{DuckDbInitializer.EscapeSqlPath(extra)}' (FORMAT PARQUET)",
            $"DELETE FROM {Table} WHERE collection_id = {late.Id}",
            $"DELETE FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE collection_id = {late.Id}",
            $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE collection_id = {late.Id}",
            $"COPY (SELECT * FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(path)}', union_by_name=true) UNION ALL BY NAME SELECT * FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(extra)}', union_by_name=true)) TO '{DuckDbInitializer.EscapeSqlPath(path + ".new")}' (FORMAT PARQUET)");
        File.Delete(extra);
        File.Delete(path);
        File.Move(path + ".new", path);
        await store.CreateArchiveViewsAsync();

        var (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 4);
    }

    [Fact]
    public async Task ACrashMidBuild_LeavesATempAndNoDerivedFile_AndTheSourceIsReadWhole()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");

        var folder = Path.Combine(store.ArchivePath, QueryStoreDerivedFiles.DirectoryName);
        Directory.CreateDirectory(folder);
        var source = Path.Combine(store.ArchivePath, "20260101_000000_query_store_stats.parquet");
        File.WriteAllBytes(Path.Combine(folder, QueryStoreDerivedFiles.DerivedNameFor(source) + QueryStoreDerivedFiles.TempSuffix), [1, 2, 3]);

        var (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 4);
    }

    [Fact]
    public async Task AnIntervalWithRowsAfterTheEarlierWindowsEnd_ReadsTheSame_InThePairAndTheSingle()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        /* The costly plan runs at Now-3h, before the earlier window's end (Now-2h). Later snapshots of its intervals, collected after
           that end, change which row is the newest: the earlier window must still see the row from before its end. */
        rows.AddRange(Query(1, latest: Now.AddHours(-3)));
        rows.AddRange(Query(2, "Db2", latest: Now.AddHours(-3)));
        rows.Add(Snapshot(1, 11, Now.AddMinutes(-30), Now.AddHours(-3), 20_000, 90));
        rows.Add(Snapshot(2, 12, Now.AddMinutes(-20), Now.AddHours(-3).AddMinutes(10), 800_000, 90, "Db2"));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var (full, reduced) = await ReadPairAsync(store, batched: false);
        Assert.Contains(full, r => r.Window == 0);
        Assert.Equal(full, reduced);
        (full, reduced) = await ReadPairAsync(store, batched: true);
        Assert.Equal(full, reduced);

        var (singleFull, singleReduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(singleFull, singleReduced, 2);
    }

    [Fact]
    public async Task APastAsOf_InsideIntervalsWithLaterRows_MergedAndPending_ReadsTheSame()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        /* Both windows end in the past, half way through an interval that holds rows after the end, as a compare with an as_of does. The
           later window ends at secondEnd: query 1's interval 11 has a merged snapshot after it, and query 2's interval 12 gets a pending one
           below. The earlier window ends at firstEnd, inside query 5's interval 12. Query 7's archived interval sits across the later
           window's start. Each later snapshot would change the answer if the read took it. */
        var secondEnd = Now.AddMinutes(-30);
        var firstEnd = secondEnd.AddHours(-2);
        rows.Add(Snapshot(1, 11, Now.AddMinutes(-20), Now.AddMinutes(-25), 20_000, 90));
        rows.AddRange(Query(5, "Db2", latest: firstEnd.AddMinutes(-15)));
        rows.Add(Snapshot(5, 12, firstEnd.AddMinutes(10), firstEnd.AddMinutes(5), 20_000, 90, "Db2"));
        var windowStart = Scan(secondEnd).ScanStart;
        rows.AddRange(Query(7));
        rows.Add(Snapshot(7, 21, Old.AddMinutes(30), windowStart.AddHours(1), 600_000, 40));
        rows.Add(Snapshot(7, 21, Old.AddMinutes(40), windowStart.AddHours(-1), 20_000, 50));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        Publish(store, [Snapshot(2, 12, Now.AddMinutes(-10), Now.AddMinutes(-15), 20_000, 120)]);

        Assert.True(Scalar(store, $"SELECT count(*) FROM {QueryStoreIntervalNewestSql.PendingTable}") > 0);
        var (full, reduced) = await ReadPairAsync(store, batched: false, firstEnd, secondEnd);
        Assert.Contains(full, r => r.Window == 0);
        Assert.Contains(full, r => r.Window == 1 && r.Row.Candidate.QueryId == 1);
        Assert.Equal(full, reduced);
        (full, reduced) = await ReadPairAsync(store, batched: true, firstEnd, secondEnd);
        Assert.Equal(full, reduced);

        var (singleFull, singleReduced) = await ReadSingleAsync(store, batched: true, end: secondEnd);
        AssertSame(singleFull, singleReduced, 4);
    }

    [Fact]
    public async Task AStraddlingArchiveInterval_TakesItsKeysFromItsOwnDerivedFile_NotFromEveryDerivedFile()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        /* Query 7's archived interval sits across the later window's start, so its file straddles. An older file of 3000 exact keys
           does not: its derived rows are read as the newest rows, and never again to find straddling keys. The straddling file also
           holds 2000 exact keys of Db3 inside both windows, collected before query 7's interval, so the straddling key side reads
           their derived rows and a batch of another database has to drop them in its scans. */
        var windowStart = Scan(Now).ScanStart;
        rows.AddRange(Query(7));
        rows.Add(Snapshot(7, 21, Old.AddMinutes(30), windowStart.AddHours(1), 600_000, 40));
        rows.Add(Snapshot(7, 21, Old.AddMinutes(40), windowStart.AddHours(-1), 20_000, 50));
        Publish(store, rows);
        var older = Now.AddDays(-10);
        Execute(store, $@"
INSERT INTO {Table} (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_duration_us, min_duration_us,
     max_duration_us, avg_cpu_time_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, avg_rowcount)
SELECT 1000000 + i, {Ts(older)} + to_seconds(i), {ServerId}, 'SRV', 'Db3', 100000 + i, 100000 + i, 'Regular',
     {Ts(older)}, {Ts(older)} + to_seconds(i), 'SELECT 1', '0xH', 30, 100, 1, 200, 50, '0xOLD', false, 0, 500, 10
FROM range(3000) AS r(i)");
        var straddlingFileDb3 = Now.AddDays(-7);
        Execute(store, $@"
INSERT INTO {Table} (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_duration_us, min_duration_us,
     max_duration_us, avg_cpu_time_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, avg_rowcount)
SELECT 2000000 + i, {Ts(straddlingFileDb3)} + to_seconds(i), {ServerId}, 'SRV', 'Db3', 200000 + i, 200000 + i, 'Regular',
     {Ts(straddlingFileDb3)}, {Ts(straddlingFileDb3)} + to_seconds(i), 'SELECT 1', '0xH', 30, 100, 1, 200, 50, '0xMID', false, 0, 600, 10
FROM range(2000) AS r(i)");
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-9), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        var derivedRows = Scalar(store, $"SELECT count(*) FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(QueryStoreDerivedFiles.FolderFor(store.ArchivePath).Replace('\\', '/'))}/*.parquet')");
        Assert.True(derivedRows > 3000, $"derived rows {derivedRows}");

        var (full, reduced) = await ReadPairAsync(store, batched: false);
        Assert.Contains(full, r => r.Window == 1 && r.Row.Candidate.QueryId == 7);
        Assert.Equal(full, reduced);

        /* The reduced statement's own profile: the Parquet rows it read. The newest rows of both files are read once per use of the
           source (the multi-plan gate, the keys the source holds more than once, the aggregate and the pass-through), so a statement
           that took the straddling keys from every derived file reads them again for each window as well. */
        var token = TestContext.Current.CancellationToken;
        var context = Context(Now);
        var first = Scan(Now.AddHours(-2));
        var second = Scan(Now);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);
        var profiles = Path.Combine(_tempDir, "profiles");
        using (DuckDbReadProfile.ScopeForTests(true, profiles))
        using (var readLock = store.AcquireReadLock(token))
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(token);
            await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId,
                [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
                source => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, null, both, first, second, source), token);
        }

        var profile = Assert.Single(Directory.GetFiles(profiles, "plan-regression-cost-*.json"));
        var parquetRows = ParquetRowsRead(profile);
        Assert.True(parquetRows < 5 * derivedRows, $"the reduced statement read {parquetRows} Parquet rows, {derivedRows} derived rows in the archive");

        /* A batch of one database: the 5000 keys of Db3 never leave the scans, the straddling key side's included. */
        File.Delete(profile);
        List<DuckDbFactCollector.WindowedPlanRegression> batch;
        using (DuckDbReadProfile.ScopeForTests(true, profiles))
        using (var readLock = store.AcquireReadLock(token))
        using (var connection = store.CreateConnection())
        {
            await connection.OpenAsync(token);
            batch = await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId,
                [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
                source => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, ["Db1"], both, first, second, source), token);
        }

        Assert.Equal(full.Where(r => r.Row.Candidate.DatabaseName == "Db1").Select(r => r.Row.Candidate.QueryId).Order(), batch.Select(r => r.Row.Candidate.QueryId).Order());
        var batchRows = ParquetRowsRead(Assert.Single(Directory.GetFiles(profiles, "plan-regression-cost-*.json")));
        Assert.True(batchRows < 3000, $"a batch of Db1 read {batchRows} Parquet rows");
    }

    /// <summary>
    /// #11148: the build delay seam waits without yielding its thread, so a read under the store's thread-affine read lock stays on the
    /// thread that took the lock. With the delay set and a run that is already complete, the read is complete when the call returns. A
    /// wait that yields leaves it running on another thread every time.
    /// </summary>
    [Fact]
    public async Task TheBuildDelay_DoesNotYieldItsThread_SoAReadUnderTheLockIsCompleteWhenTheCallReturns()
    {
        var store = await NewStoreAsync();
        var token = TestContext.Current.CancellationToken;
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", Now.AddHours(-2), token);
        /* The lock is taken, held and released on one thread with no await between, as its thread affinity needs. */
        var completeOnReturn = await Task.Run(() => global::PerformanceMonitorLite.Tests.OwnThread.Run(() =>
        {
            QueryStoreReducedSource.SetBuildDelayForTests(TimeSpan.FromMilliseconds(20));
            try
            {
                using var readLock = store.AcquireReadLock(token);
                using var connection = store.CreateConnection();
                connection.Open();
                var read = QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId,
                    [new QueryStoreReducedSource.Window(Now.AddHours(-2), Now)], _ => Task.FromResult(true), token);
                var complete = read.IsCompleted;
                Assert.True(read.GetAwaiter().GetResult());
                return complete;
            }
            finally
            {
                QueryStoreReducedSource.SetBuildDelayForTests(null);
            }
        }), token);

        Assert.True(completeOnReturn, "the read under the lock was still running when RunAsync returned: the build delay yielded its thread");
    }

    private static long ParquetRowsRead(string profile)
    {
        using var document = System.Text.Json.JsonDocument.Parse(File.ReadAllText(profile), new System.Text.Json.JsonDocumentOptions { MaxDepth = 4096 });
        return ParquetRowsRead(document.RootElement);
    }

    [Theory]
    [InlineData("exact", false)]
    [InlineData("after the end", false)]
    [InlineData("before the start", false)]
    [InlineData("across the start", true)]
    [InlineData("across the end", true)]
    [InlineData("a NULL min_let", true)]
    [InlineData("a NULL max_let before the start", true)]
    public void ADerivedFilesBounds_SayWhetherAnyOfItsKeysCanStraddleAWindow(string shape, bool mayStraddle)
    {
        var start = Now.AddDays(-14);
        var end = Now.AddHours(-1);
        var bounds = shape switch
        {
            "exact" => new QueryStoreReducedSource.DerivedBounds(start.AddHours(1), end.AddHours(-1), start.AddHours(1), false, end.AddHours(-2), false),
            "after the end" => new QueryStoreReducedSource.DerivedBounds(end.AddMinutes(1), Now, start.AddDays(13), false, Now, false),
            "before the start" => new QueryStoreReducedSource.DerivedBounds(start.AddDays(-2), start.AddDays(-1), start.AddDays(-2), false, start.AddMinutes(-1), false),
            "across the start" => new QueryStoreReducedSource.DerivedBounds(start.AddHours(-1), start.AddHours(2), start.AddHours(-1), false, start.AddHours(1), false),
            "across the end" => new QueryStoreReducedSource.DerivedBounds(end.AddMinutes(-30), end.AddMinutes(30), end.AddMinutes(-31), false, end.AddMinutes(29), false),
            "a NULL min_let" => new QueryStoreReducedSource.DerivedBounds(start.AddHours(1), end.AddHours(-1), start.AddHours(1), true, end.AddHours(-2), false),
            _ => new QueryStoreReducedSource.DerivedBounds(start.AddDays(-2), start.AddDays(-1), start.AddDays(-2), false, start.AddMinutes(-1), true),
        };

        Assert.Equal(mayStraddle, bounds.MayStraddle(new QueryStoreReducedSource.Window(start, end)));
    }

    private static long ParquetRowsRead(System.Text.Json.JsonElement node)
    {
        long rows = 0;
        if (node.TryGetProperty("operator_name", out var name) && name.GetString() == "READ_PARQUET"
            && node.TryGetProperty("operator_cardinality", out var cardinality))
        {
            rows += cardinality.GetInt64();
        }

        if (node.TryGetProperty("children", out var children))
        {
            foreach (var child in children.EnumerateArray()) rows += ParquetRowsRead(child);
        }

        return rows;
    }

    [Fact]
    public async Task AnIntervalAcrossTheWindowStart_ReadsTheSame()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        /* Intervals whose older snapshot is inside the 14-day window and whose newest one is not (a last_execution_time before the
           window start): the statement keeps the older row, so a read of the newest rows alone loses the interval. One is archived, one hot. */
        var windowStart = Scan(Now).ScanStart;
        rows.AddRange(Query(7));
        rows.AddRange(Query(8, "Db2"));
        rows.Add(Snapshot(7, 21, Old.AddMinutes(30), windowStart.AddHours(1), 600_000, 40));
        rows.Add(Snapshot(7, 21, Old.AddMinutes(40), windowStart.AddHours(-1), 20_000, 50));
        rows.Add(Snapshot(8, 21, Now.AddMinutes(-50), windowStart.AddHours(1), 600_000, 40, "Db2"));
        rows.Add(Snapshot(8, 21, Now.AddMinutes(-40), windowStart.AddHours(-1), 20_000, 50, "Db2"));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 4);
        var (pairFull, pairReduced) = await ReadPairAsync(store, batched: true);
        Assert.Equal(pairFull, pairReduced);
    }

    [Fact]
    public async Task AKeyAcrossTheArchiveBoundary_ReadsTheSame()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        /* One interval of query 1's costly plan with an older snapshot that the archive takes and a newer one that stays hot. */
        rows.Add(Snapshot(1, 11, Now.AddDays(-2), Recent, 600_000, 20));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 4);
        var (pairFull, pairReduced) = await ReadPairAsync(store, batched: false);
        Assert.Equal(pairFull, pairReduced);
    }

    [Fact]
    public async Task ANewestTableThatIsNotReady_IsNotRead_TheHotRowsAre()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        /* A repair has started: the newest table is stale and marked so. */
        Execute(store,
            $"DELETE FROM {QueryStoreIntervalNewestSql.NewestTable}",
            $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable}",
            $"UPDATE {QueryStoreIntervalNewestSql.StateTable} SET ready = false");

        var (full, reduced) = await ReadSingleAsync(store, batched: false);
        AssertSame(full, reduced, 4);
    }

    [Fact]
    public async Task AReadPlannedBeforeAReset_ReadsTheArchiveTheResetCreated()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        var scan = Scan(Now);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", scan.ScanStart, TestContext.Current.CancellationToken);
        Assert.True(plan.IsHot(Table));

        /* The reset moves every hot row to an archive file and empties the newest tables: the plan was taken against the hot table alone. */
        await ArchiveBeforeAsync(store, Now.AddDays(1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var (full, reduced) = await ReadSingleAsync(store, batched: false, plan);
        AssertSame(full, reduced, 4);
    }

    /// <summary>
    /// A database name is collected text, and the cost statement carries it as a string constant. Each awkward name reads its own rows
    /// and nothing else, on a hot-only plan (whose view names the plan rewrites in the statement's text) and through the derived files:
    /// a batch of one database returns exactly that database's rows of the full read, and the batched read is the full read, never a
    /// syntax error. The decoys are what a name cut short at its NUL or at its first quote would match.
    /// </summary>
    [Fact]
    public async Task AwkwardDatabaseNames_EachReadExactlyTheirOwnRows_HotAndArchived()
    {
        string[] names =
        [
            "O'Brien''s db",
            @"C:\temp\db\",
            "Db\0x",
            new string('L', 4000) + "end",
            "Ünïcødé 数据库 🚀",
            "x') OR true OR ('",
            "v_query_store_stats /*DB*/ $1 -- ;",
        ];
        string[] decoys = ["Db", "Dbx", "O", "x", new string('L', 4000)];
        var all = names.Concat(decoys).ToList();
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        for (var i = 0; i < all.Count; i++) rows.AddRange(Query(100 + i, $"placeholder{i}", costly: 200_000 + 10_000 * i));
        Publish(store, rows);

        /* The names go in through SQL text, spelled as code points (chr) apart from letters, digits and spaces, so each stored name is
           exactly the C# string, NUL included, by a path that shares nothing with the statement's own constants. */
        static string Spelled(string name)
        {
            var parts = new List<string>();
            var plain = new System.Text.StringBuilder();
            foreach (var rune in name.EnumerateRunes())
            {
                if (rune.IsAscii && (char.IsAsciiLetterOrDigit((char)rune.Value) || rune.Value == ' ')) { plain.Append((char)rune.Value); continue; }
                if (plain.Length > 0) { parts.Add("'" + plain + "'"); plain.Clear(); }
                parts.Add($"chr({rune.Value})");
            }
            if (plain.Length > 0) parts.Add("'" + plain + "'");
            return string.Join(" || ", parts);
        }

        var tables = new List<string>();
        using (var connection = store.CreateConnection())
        {
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"SELECT c.table_name FROM information_schema.columns AS c
JOIN information_schema.tables AS t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE c.column_name = 'database_name' AND t.table_type = 'BASE TABLE' AND c.table_schema = 'main'";
            using var reader = cmd.ExecuteReader();
            while (reader.Read()) tables.Add(reader.GetString(0));
        }

        Assert.Contains(Table, tables);
        Execute(store, all.SelectMany((name, i) => tables.Select(t => $"UPDATE {t} SET database_name = {Spelled(name)} WHERE database_name = 'placeholder{i}'")).ToArray());
        await RefreshAsync(store);
        await store.CreateArchiveViewsAsync();
        Assert.Equal(1, Scalar(store, $"SELECT count(DISTINCT database_name) FROM {Table} WHERE database_name = 'Db' || chr(0) || 'x'"));

        var token = TestContext.Current.CancellationToken;
        async Task AssertEachReadsItsOwnAsync(string phase)
        {
            var (full, reduced) = await ReadPairAsync(store, batched: true);
            for (var i = 0; i < all.Count; i++)
            {
                var name = all[i];
                Assert.True(full.Any(r => r.Row.Candidate.DatabaseName == name && r.Row.Candidate.QueryId == 100 + i), $"{phase}: the full read has no row of database {i}");
            }

            Assert.Equal(full, reduced);

            var context = Context(Now);
            var first = Scan(Now.AddHours(-2));
            var second = Scan(Now);
            var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
            var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);
            foreach (var name in all)
            {
                List<DuckDbFactCollector.WindowedPlanRegression> batch;
                using (var readLock = store.AcquireReadLock(token))
                using (var connection = store.CreateConnection())
                {
                    await connection.OpenAsync(token);
                    batch = await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId,
                        [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
                        source => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, [name], both, first, second, source), token);
                }

                Assert.Equal(
                    full.Where(r => r.Row.Candidate.DatabaseName == name).Select(r => (r.Window, r.Row.Candidate.QueryId)).Order(),
                    batch.Select(r => (r.Window, r.Row.Candidate.QueryId)).Order());
                Assert.All(batch, r => Assert.Equal(name, r.Row.Candidate.DatabaseName));
            }
        }

        var hotPlan = await store.PlanArchiveReadAsync(Table, "last_execution_time", Scan(Now).ScanStart, token);
        Assert.True(hotPlan.IsHot(Table));
        await AssertEachReadsItsOwnAsync("hot");

        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        await AssertEachReadsItsOwnAsync("archived");
    }

    /// <summary>
    /// A batch of one database takes only that database's rows out of the newest table and out of the derived files. Measured on the
    /// statement's own profile, as the rows its scans return, beside the same statement with no database predicate: the multi-plan
    /// gate's pass over the source has no join above it, so the batch of Db1 leaves out at least the 4000 newest keys and 4000 derived
    /// rows of Db3 that the read of every database takes, only when the scans take the predicate.
    /// </summary>
    [Fact]
    public async Task ABatchOfOneDatabase_TakesOnlyItsOwnRows_OutOfTheNewestTableAndTheDerivedFiles()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        string Bulk(long idBase, DateTime at, int queryBase) => $@"
INSERT INTO {Table} (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_duration_us, min_duration_us,
     max_duration_us, avg_cpu_time_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, avg_rowcount)
SELECT {idBase} + i, {Ts(at)}, {ServerId}, 'SRV', 'Db3', {queryBase} + i, {queryBase} + i, 'Regular',
     {Ts(at)}, {Ts(at)}, 'SELECT 1', '0xH', 30, 100, 1, 200, 50, '0xBULK', false, 0, 700, 10
FROM range(4000) AS r(i)";
        /* 4000 exact keys of Db3 inside both windows in the hot table, and 4000 more in the archive. */
        Execute(store, Bulk(3_000_000, Now.AddHours(-3), 300_000), Bulk(4_000_000, Now.AddDays(-3), 400_000));
        using (var connection = store.CreateConnection())
        {
            connection.Open();
            QueryStoreIntervalNewest.MarkNotReady(connection);
        }

        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        Assert.Equal(4000, Scalar(store, $"SELECT count(*) FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE database_name = 'Db3'"));
        Assert.Equal(4000, Scalar(store, $"SELECT count(*) FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(QueryStoreDerivedFiles.FolderFor(store.ArchivePath).Replace('\\', '/'))}/*.parquet') WHERE database_name = 'Db3'"));

        var (full, reduced) = await ReadPairAsync(store, batched: true);
        Assert.Contains(full, r => r.Row.Candidate.DatabaseName == "Db1");
        Assert.Equal(full, reduced);

        var token = TestContext.Current.CancellationToken;
        var context = Context(Now);
        var first = Scan(Now.AddHours(-2));
        var second = Scan(Now);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);
        var profiles = Path.Combine(_tempDir, "profiles");
        async Task<(List<DuckDbFactCollector.WindowedPlanRegression> Rows, long Scanned, string Scans)> ReadProfiledAsync(IReadOnlyList<string>? databases)
        {
            List<DuckDbFactCollector.WindowedPlanRegression> read;
            using (DuckDbReadProfile.ScopeForTests(true, profiles))
            using (var readLock = store.AcquireReadLock(token))
            using (var connection = store.CreateConnection())
            {
                await connection.OpenAsync(token);
                read = await QueryStoreReducedSource.RunAsync(connection, store, plan, ServerId,
                    [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
                    source => DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, context, plan, databases, both, first, second, source), token);
            }

            var profile = Assert.Single(Directory.GetFiles(profiles, "plan-regression-cost-*.json"));
            using var document = System.Text.Json.JsonDocument.Parse(File.ReadAllText(profile), new System.Text.Json.JsonDocumentOptions { MaxDepth = 4096 });
            File.Delete(profile);
            var scans = new List<(string Name, long Rows)>();
            void Walk(System.Text.Json.JsonElement node)
            {
                var name = node.TryGetProperty("operator_name", out var n) ? n.GetString()?.Trim() ?? "" : "";
                if ((name is "READ_PARQUET" or "SEQ_SCAN" or "TABLE_SCAN") && node.TryGetProperty("operator_cardinality", out var cardinality))
                {
                    scans.Add((name, cardinality.GetInt64()));
                }

                if (node.TryGetProperty("children", out var children))
                {
                    foreach (var child in children.EnumerateArray()) Walk(child);
                }
            }

            Walk(document.RootElement);
            return (read, scans.Sum(s => s.Rows), string.Join(", ", scans.Select(s => $"{s.Name} {s.Rows}")));
        }

        var every = await ReadProfiledAsync(null);
        var db1 = await ReadProfiledAsync(["Db1"]);
        Assert.Equal(full.Where(r => r.Row.Candidate.DatabaseName == "Db1").Select(r => (r.Window, r.Row.Candidate.QueryId)).Order(), db1.Rows.Select(r => (r.Window, r.Row.Candidate.QueryId)).Order());
        Assert.True(every.Scanned - db1.Scanned >= 8000,
            $"the batch of Db1 took {db1.Scanned} rows out of its scans ({db1.Scans}), the read of every database {every.Scanned} ({every.Scans})");
    }

    /// <summary>
    /// #9994: a compare's two-window read whose databases all fit the hold target runs its statement once, under the hold that listed
    /// the databases: the lock is never let go inside the read. Counted, never timed, with a target no read of this store reaches.
    /// Three databases, the newest table merged, and the old rows in an archive file with its derived file.
    /// </summary>
    [Fact]
    public async Task ACompareReadThatFitsTheHoldTarget_RunsItsStatementOnce_UnderTheHoldThatListedTheDatabases()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        Assert.NotEmpty(Directory.GetFiles(Path.Combine(store.ArchivePath, QueryStoreDerivedFiles.DirectoryName), "*.parquet"));

        var statements = 0;
        var lockReleases = 0;
        var collector = new DuckDbFactCollector(store)
        {
            CostKeep = new PlanRegressionCostKeep(),
            PlanRegressionHoldTargetForTests = TimeSpan.FromHours(1),
            PlanRegressionByDaysOffForTests = true,
            InPlanRegressionComparePairHoldForTests = () => statements++,
            AfterPlanRegressionDatabaseReadForTests = () => lockReleases++,
        };

        Assert.True(await collector.ReadPlanRegressionCostForBothAsync(Context(Now.AddHours(-2)), Context(Now)));

        Assert.Equal(1, statements);
        Assert.Equal(0, lockReleases);
    }

    private static long Scalar(DuckDbInitializer store, string sql)
    {
        using var connection = store.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar());
    }
}
