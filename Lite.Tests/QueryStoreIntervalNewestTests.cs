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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The hot newest-row-per-interval tables (#9994 part 2). Rows go in through the collector's real publish (a TEMP stage and
/// <c>TextDimensionWriter.Publish</c>), so the pending append is exercised, and every read asserts against the stored rows: after a
/// refresh the newest table must be what one aggregate over the hot rows gives, bounds included.
/// </summary>
[Collection("CollectionResetGate")] /* the archive test runs a real pass, and a pass holds one process-wide lock */
public sealed class QueryStoreIntervalNewestTests : IDisposable
{
    private static readonly DateTime T = new(2026, 11, 21, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime FirstExecution = T.AddDays(-1);
    private const string Table = "query_store_stats";

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsNewest_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly List<DuckDbInitializer> _stores = [];

    public QueryStoreIntervalNewestTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
    }

    public void Dispose()
    {
        foreach (var store in _stores)
        {
            store.Dispose();
        }

        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private sealed record Row(
        long Id, DateTime CollectionTime, long? Executions, long QueryId = 1, string? ReplicaRole = null, long? IntervalId = 7,
        DateTime? LastExecution = null, string Type = "Regular", long PlanId = 11, long? Cpu = null);

    private async Task<DuckDbInitializer> NewStoreAsync(string name = "store")
    {
        var store = new DuckDbInitializer(Path.Combine(_tempDir, name + ".duckdb"));
        _stores.Add(store);
        await store.InitializeFromTemplateAsync();
        return store;
    }

    /// <summary>The collector's publish, on its own connection under the read lock: stage the rows, then <c>Publish</c>.</summary>
    private static void Publish(DuckDbInitializer store, params Row[] rows)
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
     max_duration_us, avg_cpu_time_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, replica_role)
VALUES ($1, $2, 1, 'SRV', 'DB', $3, $4, $5, $6, $7, 'SELECT 1', '0xH', $8, 10, 1, 20, $11, '0xP' || CAST($4 AS VARCHAR), false, 0, $9, $10)";
                foreach (var value in new object?[]
                         {
                             row.Id, row.CollectionTime, row.QueryId, row.PlanId, row.Type, FirstExecution,
                             row.LastExecution ?? row.CollectionTime, row.Executions, row.IntervalId, row.ReplicaRole, row.Cpu ?? row.Id * 10,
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

    private static Task<QueryStoreIntervalNewest.RefreshOutcome> RefreshAsync(DuckDbInitializer store, Action? between = null) =>
        QueryStoreIntervalNewest.RefreshAsync(store, TimeSpan.FromSeconds(10), null, TestContext.Current.CancellationToken, between);

    private static long Scalar(DuckDbInitializer store, string sql)
    {
        using var connection = store.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar());
    }

    private static List<long> Ids(DuckDbInitializer store, string sql)
    {
        using var connection = store.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        var ids = new List<long>();
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            ids.Add(Convert.ToInt64(reader.GetValue(0)));
        }

        return ids;
    }

    private static readonly string s_columns = string.Join(", ", QueryStoreIntervalNewestSql.KeyColumns
        .Concat(["execution_type_desc"]).Concat(QueryStoreIntervalNewestSql.PayloadColumns).Concat(QueryStoreIntervalNewestSql.BoundColumns));

    /// <summary>Rows that differ between the newest table and one aggregate over the hot rows, in either direction. Zero means the table is exact.</summary>
    private static long Differences(DuckDbInitializer store)
    {
        var aggregate = QueryStoreIntervalNewestSql.AggregateSql(Table);
        return Scalar(store, $@"
SELECT (SELECT count(*) FROM (SELECT {s_columns} FROM qs_interval_newest EXCEPT SELECT {s_columns} FROM ({aggregate}))) +
       (SELECT count(*) FROM (SELECT {s_columns} FROM ({aggregate}) EXCEPT SELECT {s_columns} FROM qs_interval_newest))");
    }

    private static long NewestId(DuckDbInitializer store, long queryId) =>
        Scalar(store, $"SELECT collection_id FROM qs_interval_newest WHERE query_id = {queryId}");

    /// <summary>
    /// The newest row of an interval is the larger (collection_time, execution_count, collection_id), whichever order the rows arrive and
    /// whichever refresh meets them. A NULL count ranks below every count, and an older row that arrives late (a backfill) never displaces a
    /// newer one. The incremental result equals one aggregate over the hot rows, bounds included.
    /// </summary>
    [Fact]
    public async Task TheNewestRow_IsTheLargestTimeCountAndId_WhateverTheArrivalOrder()
    {
        var store = await NewStoreAsync();

        /* Query 1: the newer row arrives first, the older one second. Query 2: a count tie-break beats the id. Query 3: an id tie-break.
           Query 4: a NULL count loses to a zero count. Query 5: two NULL counts, the id decides. */
        Publish(store, new Row(2, T.AddMinutes(1), 5, QueryId: 1), new Row(1, T, 50, QueryId: 1));
        Publish(store,
            new Row(20, T, 9, QueryId: 2), new Row(21, T, 5, QueryId: 2),
            new Row(30, T, 5, QueryId: 3), new Row(31, T, 5, QueryId: 3),
            new Row(40, T, null, QueryId: 4), new Row(41, T, 0, QueryId: 4),
            new Row(43, T, null, QueryId: 5), new Row(42, T, null, QueryId: 5));
        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Refreshed, await RefreshAsync(store));

        Assert.Equal(2L, NewestId(store, 1));
        Assert.Equal(20L, NewestId(store, 2));
        Assert.Equal(31L, NewestId(store, 3));
        Assert.Equal(41L, NewestId(store, 4));
        Assert.Equal(43L, NewestId(store, 5));
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_pending"));

        /* A later refresh merges onto the stored rows: a later collection wins query 1, a late older row changes nothing for query 2
           but still widens the bounds, and the winner's own payload (here the CPU, ten times the id) rides with it. */
        Publish(store, new Row(3, T.AddMinutes(2), 7, QueryId: 1), new Row(19, T.AddMinutes(-30), 99, QueryId: 2));
        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Refreshed, await RefreshAsync(store));

        Assert.Equal(3L, NewestId(store, 1));
        Assert.Equal(310L, Scalar(store, "SELECT avg_cpu_time_us FROM qs_interval_newest WHERE query_id = 3"));
        Assert.Equal(20L, NewestId(store, 2));
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_newest WHERE query_id = 2 AND first_ct <> TIMESTAMP '2026-11-21 09:30:00'"));
        Assert.Equal(0L, Differences(store));
    }

    /// <summary>
    /// The key is seven columns and NULLs in it are equal to each other: two rows with a NULL replica_role or interval id are one interval, and
    /// a different replica role is a different one. Only Regular rows reach the tables.
    /// </summary>
    [Fact]
    public async Task TheKey_MatchesNullsToNulls_KeepsReplicasApart_AndTakesRegularRowsOnly()
    {
        var store = await NewStoreAsync();
        Publish(store,
            new Row(1, T, 5, QueryId: 1, ReplicaRole: null, IntervalId: null),
            new Row(2, T.AddMinutes(1), 5, QueryId: 1, ReplicaRole: null, IntervalId: null),
            new Row(3, T, 5, QueryId: 2, ReplicaRole: "PRIMARY"),
            new Row(4, T, 5, QueryId: 2, ReplicaRole: "SECONDARY"),
            new Row(5, T, 5, QueryId: 3, Type: "Aborted"));
        await RefreshAsync(store);
        Publish(store, new Row(6, T.AddMinutes(2), 5, QueryId: 1, ReplicaRole: null, IntervalId: null));
        await RefreshAsync(store);

        Assert.Equal([6L], Ids(store, "SELECT collection_id FROM qs_interval_newest WHERE query_id = 1"));
        Assert.Equal([3L, 4L], Ids(store, "SELECT collection_id FROM qs_interval_newest WHERE query_id = 2 ORDER BY collection_id"));
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_newest WHERE query_id = 3"));
        Assert.Equal(0L, Differences(store));
    }

    /// <summary>
    /// A row a collector commits while a refresh runs is not in the refresh's snapshot, so the refresh's DELETE leaves it: it stays pending,
    /// is absent from the newest table, and the next refresh folds it in.
    /// </summary>
    [Fact]
    public async Task ACommitDuringARefresh_StaysPending_UntilTheNextRefresh()
    {
        var store = await NewStoreAsync();
        Publish(store, new Row(1, T, 5, QueryId: 1));

        await RefreshAsync(store, between: () => Publish(store, new Row(2, T.AddMinutes(1), 5, QueryId: 2)));

        Assert.Equal([1L], Ids(store, "SELECT collection_id FROM qs_interval_newest"));
        Assert.Equal([2L], Ids(store, "SELECT collection_id FROM qs_interval_pending"));

        await RefreshAsync(store);
        Assert.Equal([1L, 2L], Ids(store, "SELECT collection_id FROM qs_interval_newest ORDER BY collection_id"));
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_pending"));
    }

    /// <summary>
    /// The archive removes the keys whose newest row it moved out of the hot table, and keeps a key that has a row at or after the cutoff, even
    /// though that key's older rows were archived.
    /// </summary>
    [Fact]
    public async Task Archiving_RemovesAnArchivedKey_AndKeepsAKeyAcrossTheCutoff()
    {
        var store = await NewStoreAsync();
        var now = DateTime.UtcNow;
        Publish(store,
            new Row(1, now.AddDays(-10), 5, QueryId: 1),
            new Row(2, now.AddDays(-10), 5, QueryId: 2), new Row(3, now.AddHours(-1), 8, QueryId: 2));
        await RefreshAsync(store);
        /* A row that is still pending when the archive runs goes with its hot row. */
        Publish(store, new Row(4, now.AddDays(-9), 5, QueryId: 3));

        var archive = new ArchiveService(store, Path.Combine(_tempDir, "archive"));
        Assert.True(await archive.ArchiveOldDataAsync(hotDataDays: 7, cancellationToken: TestContext.Current.CancellationToken));

        Assert.Equal([3L], Ids(store, "SELECT collection_id FROM query_store_stats"));
        Assert.Equal([2L], Ids(store, "SELECT query_id FROM qs_interval_newest"));
        Assert.Equal([3L], Ids(store, "SELECT collection_id FROM qs_interval_newest"));
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_pending"));
    }

    /// <summary>
    /// A backfill slice's copy that the backfill deletes right after writing it never reaches the newest table: with no pending row left, the
    /// refresh keeps the original as the newest. A row of the same slice that is not a copy still merges.
    /// </summary>
    [Fact]
    public async Task ARemovedBackfillCopy_LeavesNoGhostNewestRow()
    {
        var store = await NewStoreAsync();
        var stamp = T.AddHours(2);
        Publish(store, new Row(1, T, 25, QueryId: 1), new Row(2, T, 25, QueryId: 2));
        await RefreshAsync(store);

        /* The slice: an exact copy of query 1's row (a later stamp, a higher id) and a query 2 row with more executions. */
        Publish(store, new Row(10, stamp, 25, QueryId: 1, LastExecution: T, Cpu: 10), new Row(11, stamp, 40, QueryId: 2, LastExecution: T));
        int removed;
        using (store.AcquireReadLock())
        {
            using var connection = store.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            removed = RemoteCollectorService.RemoveStoredBackfillCopies(connection, 1, "DB", stamp);
        }

        Assert.Equal(1, removed);
        await RefreshAsync(store);

        Assert.Equal(1L, NewestId(store, 1));
        Assert.Equal(11L, NewestId(store, 2));
        Assert.Equal(0L, Differences(store));
    }

    /// <summary>
    /// The slice repair deletes split slices and rewrites the survivor's counts, so a stored newest row can be a slice that no longer exists.
    /// After the repair the table is rebuilt and ready, and equals one aggregate over the repaired rows.
    /// </summary>
    [Fact]
    public async Task ASliceRepair_RebuildsTheNewestTable()
    {
        var store = await NewStoreAsync();
        /* One interval stored twice by an older build: both slices share the collection time, the larger flushed slice wins the newest row. */
        Publish(store,
            new Row(3, T, 100, QueryId: 1, LastExecution: T),
            new Row(5, T, 25, QueryId: 1, LastExecution: T.AddMinutes(1)));
        await RefreshAsync(store);
        Assert.Equal(3L, NewestId(store, 1));

        var result = await new QueryStoreSliceRepairService(store, Path.Combine(_tempDir, "archive")).RepairAsync();

        Assert.Empty(result.Failures);
        Assert.Equal(1L, Scalar(store, "SELECT count(*) FROM query_store_stats"));
        Assert.Equal(1L, Scalar(store, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(125L, Scalar(store, "SELECT execution_count FROM qs_interval_newest WHERE query_id = 1"));
        Assert.Equal(0L, Differences(store));
    }

    /// <summary>
    /// A store at v88 climbs to v89 with the tables built from the rows it already holds, ready, and its pending table empty.
    /// </summary>
    [Fact]
    public async Task AV88Store_MigratesToV89_WithTheTablesBuiltAndReady()
    {
        var path = Path.Combine(_tempDir, "v88.duckdb");
        using (var fresh = new DuckDbInitializer(path))
        {
            await fresh.InitializeAsync();
            Assert.Equal(1L, Scalar(fresh, "SELECT count(*) FROM qs_interval_state WHERE ready"));
            Publish(fresh, new Row(1, T, 5, QueryId: 1), new Row(2, T.AddMinutes(1), 5, QueryId: 1), new Row(3, T, 5, QueryId: 2));
        }

        DowngradeToV88(path);

        using var upgraded = new DuckDbInitializer(path);
        await upgraded.InitializeAsync();

        Assert.Equal((long)DuckDbInitializer.CurrentSchemaVersion, Scalar(upgraded, "SELECT max(version) FROM schema_version"));
        Assert.Equal(1L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(2L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_newest"));
        Assert.Equal(2L, NewestId(upgraded, 1));
        Assert.Equal(0L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_pending"));
        Assert.Equal(0L, Differences(upgraded));
    }

    /// <summary>
    /// #10262: a store at v89 holds newest rows built before the tables carried the statement hash: the newest and pending tables have no
    /// query_hash column. The climb to v90 adds it (empty) and marks the tables not ready, so a reader uses the raw rows (the reduced source
    /// reads the state row). A refresh that fails leaves the store not ready and the rows without the hash. The next refresh rebuilds them,
    /// and the rebuilt table is exact and carries the hash.
    /// </summary>
    [Fact]
    public async Task AV89Store_ClimbsToV90_NotReady_UntilTheNextRefreshRebuildsTheTables()
    {
        var path = Path.Combine(_tempDir, "v89.duckdb");
        using (var fresh = new DuckDbInitializer(path))
        {
            await fresh.InitializeAsync();
            Publish(fresh, new Row(1, T, 5, QueryId: 1), new Row(2, T.AddMinutes(1), 5, QueryId: 1), new Row(3, T, 5, QueryId: 2));
            await RefreshAsync(fresh);
            Assert.Equal(1L, Scalar(fresh, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        }

        DropTheStatementHash(path);
        StampVersion(path, 89);

        using var upgraded = new DuckDbInitializer(path);
        await upgraded.InitializeAsync();

        Assert.Equal((long)DuckDbInitializer.CurrentSchemaVersion, Scalar(upgraded, "SELECT max(version) FROM schema_version"));
        Assert.Equal(0L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(2L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_newest WHERE query_hash IS NULL"));

        /* A refresh that fails: the rebuild's pending table is not there, so its transaction rolls back. */
        using (var renamer = OpenConnection(upgraded))
        {
            ExecuteOn(renamer, "ALTER TABLE qs_interval_pending RENAME TO qs_interval_pending_held");
        }

        await Assert.ThrowsAnyAsync<Exception>(() => RefreshAsync(upgraded));
        Assert.Equal(0L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(2L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_newest WHERE query_hash IS NULL"));
        using (var renamer = OpenConnection(upgraded))
        {
            ExecuteOn(renamer, "ALTER TABLE qs_interval_pending_held RENAME TO qs_interval_pending");
        }

        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Rebuilt, await RefreshAsync(upgraded));
        Assert.Equal(1L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(2L, Scalar(upgraded, "SELECT count(*) FROM qs_interval_newest WHERE query_hash = '0xH'"));
        Assert.Equal(0L, Differences(upgraded));
    }

    /// <summary>
    /// A rebuild that fails during the climb leaves the stamp at v88 and the store not ready, so the next start retries and a reader meanwhile
    /// uses the raw rows. The next start climbs and builds. A refresh of a store that is not ready rebuilds it.
    /// </summary>
    [Fact]
    public async Task AFailedRebuild_HoldsTheVersionAt88_AndTheNextStartRetriesIt()
    {
        var path = Path.Combine(_tempDir, "held.duckdb");
        using (var fresh = new DuckDbInitializer(path))
        {
            await fresh.InitializeAsync();
            Publish(fresh, new Row(1, T, 5, QueryId: 1));
        }

        DowngradeToV88(path);

        using (var failing = new DuckDbInitializer(path) { BeforeV89RebuildForTests = () => throw new InvalidOperationException("injected") })
        {
            await failing.InitializeAsync();
            Assert.Equal(88L, Scalar(failing, "SELECT max(version) FROM schema_version"));
            Assert.Equal(0L, Scalar(failing, "SELECT count(*) FROM qs_interval_state WHERE ready"));
            Assert.Equal(0L, Scalar(failing, "SELECT count(*) FROM qs_interval_newest"));
        }

        using var retry = new DuckDbInitializer(path);
        await retry.InitializeAsync();
        Assert.Equal((long)DuckDbInitializer.CurrentSchemaVersion, Scalar(retry, "SELECT max(version) FROM schema_version"));
        Assert.Equal(1L, Scalar(retry, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(1L, Scalar(retry, "SELECT count(*) FROM qs_interval_newest"));

        using (var marker = OpenConnection(retry))
        {
            QueryStoreIntervalNewest.MarkNotReady(marker);
        }

        Publish(retry, new Row(2, T.AddMinutes(1), 5, QueryId: 1));
        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Rebuilt, await RefreshAsync(retry));
        Assert.Equal(1L, Scalar(retry, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(2L, NewestId(retry, 1));
        Assert.Equal(0L, Scalar(retry, "SELECT count(*) FROM qs_interval_pending"));
    }

    private static QueryStoreCollector.Row CollectorRow(long queryId) => new()
    {
        DatabaseName = "AppDb",
        QueryId = queryId,
        PlanId = 70,
        ExecutionTypeDesc = "Regular",
        FirstExecutionTime = T.AddHours(-2),
        LastExecutionTime = T.AddMinutes(-2),
        QueryText = "SELECT 1",
        QueryHash = "0xAB" + queryId,
        ExecutionCount = 25,
        AvgDurationUs = 4000,
        MinDurationUs = 100,
        MaxDurationUs = 9000,
        AvgCpuTimeUs = 3000,
        MaxCpuTimeUs = 7000,
        AvgLogicalIoReads = 500,
        QueryPlanHash = "0xCD70",
        IntervalStartTimeUtc = T.AddMinutes(-30),
    };

    /// <summary>The collector's real batch write (<c>WriteBatch</c>) on its own connection under the read lock, as a collector holds it.</summary>
    private static void WriteThroughCollector(DuckDbInitializer store, params long[] queryIds)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        var context = new CollectorContext { ServerId = 1, ServerName = "SRV", CollectionTime = T, Deltas = new DeltaCalculator() };
        RemoteCollectorService.WriteBatch(
            connection, QueryStoreCollector.Instance, queryIds.Select(CollectorRow).ToList(), 1, "SRV", T, context);
    }

    private static void Execute(DuckDbInitializer store, params string[] statements)
    {
        using var connection = OpenConnection(store);
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    /// <summary>The shape of a store whose digest column could not be added: no view over the table's text, and no digest column.</summary>
    private static void MakeQueryStoreStatsPlain(DuckDbInitializer store) => DropQueryStoreStatsColumn(store, LiteTextDimensions.QueryTextDigestColumn);

    /// <summary>Drops a column of query_store_stats and the view over its text. DuckDB refuses DROP COLUMN on an indexed table, so the indexes go and come back.</summary>
    private static void DropQueryStoreStatsColumn(DuckDbInitializer store, string column)
    {
        var indexes = new List<string>();
        using (var connection = OpenConnection(store))
        {
            using var names = connection.CreateCommand();
            names.CommandText = $"SELECT index_name FROM duckdb_indexes() WHERE table_name = '{Table}'";
            using var reader = names.ExecuteReader();
            while (reader.Read())
            {
                indexes.Add(reader.GetString(0));
            }
        }

        Execute(store, indexes.Select(i => $"DROP INDEX IF EXISTS {i}")
            .Concat([$"DROP VIEW IF EXISTS {LiteTextDimensions.ViewName(Table)}", $"ALTER TABLE {Table} DROP COLUMN {column}"])
            .Concat(Schema.GetAllIndexStatements()).ToArray());
    }

    /// <summary>
    /// A write that takes the positional path (the table has no digest column) never reaches the publish, so its rows never reach the
    /// pending table. It marks the store not ready, so nothing reads the newest table as if it held them.
    /// </summary>
    [Fact]
    public async Task APlainWrite_MarksTheStoreNotReady()
    {
        var store = await NewStoreAsync();
        WriteThroughCollector(store, 1);
        await RefreshAsync(store);
        Assert.Equal(1L, Scalar(store, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        MakeQueryStoreStatsPlain(store);
        Assert.Equal(TextDimensionWriter.WritePlan.Plain, PlanOf(store));

        WriteThroughCollector(store, 2);

        Assert.Equal(2L, Scalar(store, "SELECT count(*) FROM query_store_stats"));
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_pending"));
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_state WHERE ready"));
    }

    private static TextDimensionWriter.WritePlan PlanOf(DuckDbInitializer store)
    {
        using var connection = OpenConnection(store);
        return TextDimensionWriter.PlanFor(connection, Table);
    }

    /// <summary>
    /// While the table takes the positional write, a refresh of a store that is not ready does not rebuild: a rebuild would mark it ready over
    /// a table the next positional batch makes stale. Once the digest column is back, the refresh rebuilds, and the rows the positional
    /// writes stored are in the newest table.
    /// </summary>
    [Fact]
    public async Task ARefresh_WaitsForTheDigestColumns_ThenRebuildsWithThePlainWrittenRows()
    {
        var path = Path.Combine(_tempDir, "plain.duckdb");
        using (var first = new DuckDbInitializer(path))
        {
            await first.InitializeAsync();
            WriteThroughCollector(first, 1);
            await RefreshAsync(first);
            MakeQueryStoreStatsPlain(first);
            WriteThroughCollector(first, 2);

            Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Deferred, await RefreshAsync(first));
            Assert.Equal(0L, Scalar(first, "SELECT count(*) FROM qs_interval_state WHERE ready"));

            /* No rebuild ran (it holds the write lock for as long as the table is long): the newest table is as the first refresh left it. */
            Assert.Equal([1L], Ids(first, "SELECT query_id FROM qs_interval_newest"));
        }

        /* The next start adds the digest column and the view back. */
        using var restarted = new DuckDbInitializer(path);
        await restarted.InitializeAsync();
        Assert.NotEqual(TextDimensionWriter.WritePlan.Plain, PlanOf(restarted));
        Assert.Equal(0L, Scalar(restarted, "SELECT count(*) FROM qs_interval_state WHERE ready"));

        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Rebuilt, await RefreshAsync(restarted));
        Assert.Equal(1L, Scalar(restarted, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal([1L, 2L], Ids(restarted, "SELECT query_id FROM qs_interval_newest ORDER BY query_id"));
        Assert.Equal(0L, Differences(restarted));
    }

    /// <summary>
    /// A start that reads schema version 0 treats the file as empty, but the read answers 0 on any failure, so a file that holds rows starts
    /// not ready. The refresh then rebuilds it from the rows, which are there whether or not the newest table held them.
    /// </summary>
    [Fact]
    public async Task AStartWithNoSchemaVersion_AndRows_StartsNotReady_UntilARefreshRebuilds()
    {
        var path = Path.Combine(_tempDir, "noversion.duckdb");
        using (var first = new DuckDbInitializer(path))
        {
            await first.InitializeAsync();
            Publish(first, new Row(1, T, 5, QueryId: 1), new Row(2, T, 5, QueryId: 2));
            Execute(first, "DELETE FROM schema_version");
        }

        using var restarted = new DuckDbInitializer(path);
        await restarted.InitializeAsync();

        Assert.Equal(0L, Scalar(restarted, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Rebuilt, await RefreshAsync(restarted));
        Assert.Equal(1L, Scalar(restarted, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal([1L, 2L], Ids(restarted, "SELECT query_id FROM qs_interval_newest ORDER BY query_id"));
        Assert.Equal(0L, Differences(restarted));
    }

    /// <summary>
    /// A v88 file whose query_store_stats lacks a column the new tables copy cannot build them. The start still succeeds, with the tables not
    /// ready and the stamp held at v88. The next start, with the column back, builds them and climbs.
    /// </summary>
    [Fact]
    public async Task AV88Store_MissingAColumn_StartsWithTheTablesNotReady_AndTheNextStartRetries()
    {
        var path = Path.Combine(_tempDir, "missingcolumn.duckdb");
        string columnType;
        using (var fresh = new DuckDbInitializer(path))
        {
            await fresh.InitializeAsync();
            Publish(fresh, new Row(1, T, 5, QueryId: 1));
            using var connection = OpenConnection(fresh);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT data_type FROM information_schema.columns WHERE table_name = 'query_store_stats' AND column_name = 'avg_rowcount'";
            columnType = (string)cmd.ExecuteScalar()!;
            DropQueryStoreStatsColumn(fresh, "avg_rowcount");
        }

        DowngradeToV88(path);

        using (var held = new DuckDbInitializer(path))
        {
            await held.InitializeAsync();
            Assert.Equal(88L, Scalar(held, "SELECT max(version) FROM schema_version"));
            Assert.Equal(1L, Scalar(held, "SELECT count(*) FROM query_store_stats"));
        }

        using (var column = new DuckDBConnection($"Data Source={path}"))
        {
            column.Open();
            using var cmd = column.CreateCommand();
            cmd.CommandText = $"ALTER TABLE {Table} ADD COLUMN avg_rowcount {columnType}";
            cmd.ExecuteNonQuery();
        }

        using var retry = new DuckDbInitializer(path);
        await retry.InitializeAsync();
        Assert.Equal((long)DuckDbInitializer.CurrentSchemaVersion, Scalar(retry, "SELECT max(version) FROM schema_version"));
        Assert.Equal(1L, Scalar(retry, "SELECT count(*) FROM qs_interval_state WHERE ready"));
        Assert.Equal(0L, Differences(retry));
    }

    /// <summary>
    /// A backfill copy removal can delete a same-stamp row an earlier pass already merged into the newest table. No pending row goes with it,
    /// so the newest table would keep a collection_id the store no longer holds: the store is not ready, and the rebuild leaves it out.
    /// </summary>
    [Fact]
    public async Task ACopyRemoval_OfAMergedRow_LeavesTheStoreNotReady_AndTheRebuildDropsIt()
    {
        var store = await NewStoreAsync();
        var stamp = T.AddHours(2);
        Publish(store, new Row(1, T, 25, QueryId: 1));
        Publish(store, new Row(10, stamp, 25, QueryId: 1, LastExecution: T, Cpu: 10));
        await RefreshAsync(store);
        Assert.Equal(10L, NewestId(store, 1));

        int removed;
        using (store.AcquireReadLock())
        {
            using var connection = store.CreateConnection();
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            removed = RemoteCollectorService.RemoveStoredBackfillCopies(connection, 1, "DB", stamp);
        }

        Assert.Equal(1, removed);
        Assert.Equal(0L, Scalar(store, "SELECT count(*) FROM qs_interval_state WHERE ready"));

        Assert.Equal(QueryStoreIntervalNewest.RefreshOutcome.Rebuilt, await RefreshAsync(store));
        Assert.Equal(1L, NewestId(store, 1));
        Assert.Equal(0L, Differences(store));
    }

    private static DuckDBConnection OpenConnection(DuckDbInitializer store)
    {
        var connection = store.CreateConnection();
        connection.Open();
        return connection;
    }

    /// <summary>Stamps the file at <paramref name="version"/>, its tables as they are, so the next start climbs from there.</summary>
    private static void StampVersion(string path, int version)
    {
        using var connection = new DuckDBConnection($"Data Source={path}");
        connection.Open();
        foreach (var sql in new[] { "DELETE FROM schema_version", $"INSERT INTO schema_version (version) VALUES ({version})" })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    /// <summary>The newest and pending tables as v89 made them: no query_hash column. Neither table has an index, so DuckDB drops the column.</summary>
    private static void DropTheStatementHash(string path)
    {
        using var connection = new DuckDBConnection($"Data Source={path}");
        connection.Open();
        foreach (var sql in new[] { "ALTER TABLE qs_interval_newest DROP COLUMN query_hash", "ALTER TABLE qs_interval_pending DROP COLUMN query_hash" })
        {
            ExecuteOn(connection, sql);
        }
    }

    private static void ExecuteOn(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>The shape of a v88 store: no newest-row tables, the stamp at 88.</summary>
    private static void DowngradeToV88(string path)
    {
        using var connection = new DuckDBConnection($"Data Source={path}");
        connection.Open();
        foreach (var sql in new[]
                 {
                     "DROP TABLE qs_interval_newest", "DROP TABLE qs_interval_pending", "DROP TABLE qs_interval_state",
                     "DELETE FROM schema_version", "INSERT INTO schema_version (version) VALUES (88)",
                 })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }
}
