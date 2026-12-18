/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11909: the statement read under <c>get_object_usage</c> tests the database name against each statement's distinct texts and then reads the
/// snapshots without their text. These tests run it on a store whose snapshots sit in the hot table (some with the text inline, some through the
/// text dimension) and in a parquet archive file, which is every place the text can be.
/// </summary>
public sealed class ObjectUsageStatementReadTests : IDisposable
{
    private const int ServerId = 4244;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-objstmt-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
    private long _nextId = -1;

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    /// <summary>
    /// The statement read before #11909 (<c>git show 512703911:Lite/Services/LocalDataService.ObjectUsage.cs</c>, PR for #11909). Its last three
    /// columns carry the names the new read gives them, because the comparison matches column names.
    /// </summary>
    private const string OldSql = @"
WITH deduped AS
(
    SELECT
        database_name,
        query_id,
        query_text,
        execution_count,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   (database_name = $2 OR regexp_matches(query_text, $2, 'il'))
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
)
SELECT
    database_name,
    CAST(SUM(execution_count) AS BIGINT) AS executions,
    MAX(last_execution_time) AS last_execution_time,
    MAX(query_text) AS query_text
FROM deduped
WHERE rn = 1
AND   database_name IS NOT NULL
GROUP BY
    database_name,
    query_id";

    /// <summary>
    /// The executions read before #11909 (<c>ObjectUsageExecutionsSql</c> as of the PR that put the aggregate in its place), with the
    /// ROW_NUMBER window. Its select list carries the aliases the new read gives its columns, because the comparison matches column names.
    /// </summary>
    private const string OldExecutionsSql = @"
WITH deduped AS
(
    SELECT
        module_name,
        execution_count,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   database_name = $2
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
)
SELECT
    module_name,
    CAST(SUM(execution_count) AS BIGINT) AS executions,
    MAX(last_execution_time) AS last_execution_time
FROM deduped
WHERE rn = 1
AND   module_name IS NOT NULL
AND   module_name NOT IN ('Adhoc', 'Unknown')
GROUP BY
    module_name";

    /// <summary>
    /// The statement read as it was on dev before the texts were found by digest (#11909, <c>git show c236b42ed:Lite/Services/LocalDataService.ObjectUsage.cs</c>,
    /// <c>ObjectUsageStatementsSql</c>): the distinct texts come from <c>v_query_store_stats</c>, which joins every hot row to the text dimension. Kept
    /// whole so the differential test runs the old and the new read on one store.
    /// </summary>
    internal const string DevSql = @"
WITH texts AS
(
    SELECT
        database_name,
        query_id,
        any_value(query_text) AS query_text
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
    GROUP BY
        database_name,
        query_id,
        hash(query_text)
),
wanted AS
(
    SELECT
        database_name,
        query_id,
        MAX(query_text) AS query_text
    FROM texts
    WHERE database_name = $2
    OR    regexp_matches(query_text, $2, 'il')
    GROUP BY
        database_name,
        query_id
),
deduped AS
(
    SELECT
        s.database_name,
        s.query_id,
        arg_max
        (
            struct_pack(execution_count := s.execution_count, last_execution_time := s.last_execution_time),
            (s.collection_time, COALESCE(s.execution_count, -1))
        ) AS newest
    FROM v_query_store_stats AS s
    JOIN wanted AS w
      ON  w.database_name = s.database_name
      AND w.query_id IS NOT DISTINCT FROM s.query_id
    WHERE s.server_id = $1
    AND   COALESCE(s.interval_start_time_utc, s.collection_time) >= $3
    AND   s.collection_time >= $3 - INTERVAL '1 day'
    GROUP BY
        s.database_name,
        s.query_id,
        s.plan_id,
        s.runtime_stats_interval_id,
        s.first_execution_time,
        s.execution_type_desc,
        s.replica_role
),
grouped AS
(
    SELECT
        database_name,
        query_id,
        CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT) AS executions,
        MAX(struct_extract(newest, 'last_execution_time')) AS last_execution_time
    FROM deduped
    GROUP BY
        database_name,
        query_id
)
SELECT
    g.database_name,
    g.executions,
    g.last_execution_time,
    w.query_text
FROM grouped AS g
JOIN wanted AS w
  ON  w.database_name = g.database_name
  AND w.query_id IS NOT DISTINCT FROM g.query_id";

    private static void Run(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        command.ExecuteNonQuery();
    }

    /// <summary>One snapshot. The text is inline, or (with <paramref name="viaDimension"/>) held once in the dimension and referenced by its digest.</summary>
    private void Snapshot(
        DuckDBConnection connection, DateTime at, string database, long? queryId, long intervalId, long executions, string? text, bool viaDimension)
    {
        if (viaDimension && text is not null)
        {
            Run(connection, "INSERT INTO query_text_dim (digest, query_text) SELECT unhex(sha256($1)), $1 WHERE NOT EXISTS (SELECT 1 FROM query_text_dim WHERE digest = unhex(sha256($1)))", text);
        }

        var intervalStart = new DateTime(at.Year, at.Month, at.Day, at.Hour, 0, 0, DateTimeKind.Unspecified);
        Run(
            connection,
            @"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                 execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text, query_text_digest)
              SELECT $1, $2, $3, 'S', $4, CAST($5 AS BIGINT), 1, 'Regular', 'Adhoc', $6, $2, $7, $8, $8,
                     CASE WHEN $10 THEN NULL ELSE CAST($9 AS VARCHAR) END,
                     CASE WHEN $10 AND $9 IS NOT NULL THEN unhex(sha256($9)) END",
            _nextId--, at, ServerId, database, queryId, executions, intervalId, intervalStart, text, viaDimension);
    }

    /// <summary>One snapshot with every column the dedup partitions or orders on given, and its own last_execution_time.</summary>
    private void Detailed(
        DuckDBConnection connection, DateTime at, string database, long? queryId, long planId, long intervalId, string? replicaRole,
        string executionType, DateTime firstExecution, long? executions, DateTime last, string? text = null, string? module = "Adhoc")
    {
        var intervalStart = new DateTime(at.Year, at.Month, at.Day, at.Hour, 0, 0, DateTimeKind.Unspecified);
        Run(
            connection,
            @"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                 execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text, replica_role)
              SELECT $1, $2, $3, 'S', $4, CAST($5 AS BIGINT), $6, $7, $15, CAST($8 AS BIGINT), $9, $10, $11, $12, $13, $14",
            _nextId--, at, ServerId, database, queryId, planId, executionType, executions, last, intervalId, intervalStart, firstExecution, text, replicaRole, module);
    }

    private string StorePath => Path.Combine(_root, "monitor.duckdb");

    /// <summary>Seeds the store, archives what is older than <paramref name="archiveOlderThanDays"/> days into a parquet file, and opens a plain connection to read it.</summary>
    private async Task<DuckDBConnection> SeedAndArchiveAsync(DuckDbInitializer store, Action<DuckDBConnection> seed, int archiveOlderThanDays)
    {
        await store.InitializeFromTemplateAsync();
        using (store.AcquireReadLock())
        using (var seedConnection = store.CreateConnection())
        {
            seedConnection.Open();
            seed(seedConnection);
        }

        var archive = new ArchiveService(store, store.ArchivePath)
        {
            TimestampForTests = _end.AddDays(-archiveOlderThanDays).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture),
        };
        await archive.ArchiveOldDataAsync(hotDataHours: archiveOlderThanDays * 24);

        var connection = new DuckDBConnection($"Data Source={StorePath}");
        await connection.OpenAsync();
        return connection;
    }

    [Fact]
    public async Task TheDistinctTextRead_ReturnsTheRowsThePerSnapshotTextTestDid_ForNamesWithRegexAndLikeCharacters()
    {
        var ct = TestContext.Current.CancellationToken;
        var texts = new[]
        {
            "select 1 from Sa_es.dbo.v", "select 1 from SA_ES.dbo.v", "select 1 from [sa_ES].dbo.v", "select 1 from SaXes.dbo.v",
            "select 1 from Sa%.dbo.v", "select 1 from [sa%x].dbo.v", "select 1 from Sales.dbo.v", "select 1 from Sa.es.dbo.v", "select 1 from [SA.ES].dbo.v",
            "select 1 from Sa(es.dbo.v", "select 1 from SA(ES.dbo.v", @"select 1 from Sa\es.dbo.v", "select 1 from [Caf\u00e9].dbo.v", "select 1 from [CAF\u00c9].dbo.v",
            "select 1 from dbo.nothing",
        };

        Directory.CreateDirectory(_root);
        using var store = new DuckDbInitializer(StorePath);
        using var connection = await SeedAndArchiveAsync(
            store,
            c =>
            {
                /* Each statement has an old interval (it ends up in the archive file) and a recent one (hot), the open interval collected twice, and its
                   text inline or through the dimension, so every branch of the view holds some of the texts. */
                for (var i = 0; i < texts.Length; i++)
                {
                    var queryId = i + 1;
                    var viaDimension = i % 2 == 0;
                    Snapshot(c, _end.AddDays(-12).AddMinutes(i), "Other", queryId, 100 + i, 4, texts[i], viaDimension);
                    Snapshot(c, _end.AddDays(-2).AddMinutes(i), "Other", queryId, 200 + i, 2, texts[i], viaDimension);
                    Snapshot(c, _end.AddDays(-2).AddMinutes(i + 20), "Other", queryId, 200 + i, 5, texts[i], viaDimension);
                }

                /* The database's own statements, one with a NULL query_id, with and without text. */
                Snapshot(c, _end.AddDays(-12), "Sales", 90, 300, 7, "select 1 from dbo.own", true);
                Snapshot(c, _end.AddDays(-2), "Sales", null, 301, 3, null, false);
                Snapshot(c, _end.AddDays(-2), "Sales", null, 301, 6, null, false);
                Snapshot(c, _end.AddDays(-2), "Other", null, 302, 1, "select 1 from Sales.dbo.nullid", false);
                Snapshot(c, _end.AddDays(-2), "Sales", 91, 303, 2, null, false);
            },
            archiveOlderThanDays: 5);

        var windowStart = _end.AddDays(-30);
        var found = 0;
        foreach (var name in new[] { "Sales", "sa_es", "Sa%", "SA.es", "sa(ES", @"sa\ES", "[sa_es]", "Caf\u00e9", "a.b", "nomatch" })
        {
            found += await StoreQueryDifferential.AssertSameRowsAsync(
                connection, OldSql, LocalDataService.ObjectUsageStatementsSqlFor(store), new object?[] { ServerId, name, windowStart },
                new StoreDifferentialOptions { Unordered = true }, ct);
        }

        Assert.True(found > 10, "the seed must return rows for the names, or the comparison is vacuous");
    }

    /// <summary>
    /// #11909: the newest snapshot of each interval is a hash aggregate (arg_max) where it was a window function. This seeds what the pick has
    /// to get right and compares the rows with the window's: ties on collection_time broken by execution_count (the greater count inserted
    /// first and last), a NULL count, a newest snapshot whose last_execution_time is the older one, NULL query_ids, and the other partition columns
    /// (replica role including NULL, plan, execution type, first execution time) each splitting one interval into groups that add up.
    /// </summary>
    [Fact]
    public async Task TheAggregatePick_ReturnsTheRowsTheWindowDid_ForTiesNullCountsNullQueryIdsAndEveryPartitionColumn()
    {
        var ct = TestContext.Current.CancellationToken;
        var hour = new DateTime(_end.Year, _end.Month, _end.Day, _end.Hour, 0, 0, DateTimeKind.Unspecified);
        var first = hour.AddDays(-2);
        const string Regular = "Regular";

        Directory.CreateDirectory(_root);
        using var store = new DuckDbInitializer(StorePath);
        using var connection = await SeedAndArchiveAsync(
            store,
            c =>
            {
                /* Ties on collection_time: the greater count wins, and its last_execution_time (the older one) is the one reported. The
                   greater count is inserted second for query 1 and first for query 2, so neither insert order passes by accident. */
                Detailed(c, first.AddMinutes(5), "Sales", 1, 1, 10, "Primary", Regular, first, 5, first.AddMinutes(5));
                Detailed(c, first.AddMinutes(20), "Sales", 1, 1, 10, "Primary", Regular, first, 9, first.AddMinutes(20));
                Detailed(c, first.AddMinutes(20), "Sales", 1, 1, 10, "Primary", Regular, first, 12, first.AddMinutes(1));
                Detailed(c, first.AddMinutes(20), "Sales", 2, 1, 10, "Primary", Regular, first, 40, first.AddMinutes(2));
                Detailed(c, first.AddMinutes(20), "Sales", 2, 1, 10, "Primary", Regular, first, 7, first.AddMinutes(3));

                /* A newest snapshot with a NULL count is the interval's row: it adds nothing, and the older count does not stand in for it. */
                Detailed(c, first.AddMinutes(10), "Sales", 3, 1, 10, "Primary", Regular, first, 4, first.AddMinutes(10));
                Detailed(c, first.AddMinutes(30), "Sales", 3, 1, 10, "Primary", Regular, first, null, first.AddMinutes(30));
                Detailed(c, first.AddMinutes(10), "Sales", 3, 1, 11, "Primary", Regular, first, 3, first.AddMinutes(10));

                /* A NULL count tied on collection_time with a real one: the real one wins, whichever was inserted first. */
                Detailed(c, first.AddMinutes(15), "Sales", 4, 1, 12, "Primary", Regular, first, null, first.AddMinutes(15));
                Detailed(c, first.AddMinutes(15), "Sales", 4, 1, 12, "Primary", Regular, first, 3, first.AddMinutes(16));
                Detailed(c, first.AddMinutes(15), "Sales", 4, 1, 13, "Primary", Regular, first, 6, first.AddMinutes(16));
                Detailed(c, first.AddMinutes(15), "Sales", 4, 1, 13, "Primary", Regular, first, null, first.AddMinutes(15));

                /* One interval of one query, split by replica role (with a NULL one), plan, execution type and first execution time: each is
                   its own group with its own newest snapshot, and they add up. */
                foreach (var (replica, older, newer) in new (string?, long, long)[] { ("Primary", 2, 6), ("Secondary", 1, 8), (null, 3, 4) })
                {
                    Detailed(c, first.AddMinutes(5), "Sales", 5, 1, 14, replica, Regular, first, older, first.AddMinutes(5));
                    Detailed(c, first.AddMinutes(25), "Sales", 5, 1, 14, replica, Regular, first, newer, first.AddMinutes(25));
                }

                Detailed(c, first.AddMinutes(5), "Sales", 5, 2, 14, "Primary", Regular, first, 20, first.AddMinutes(5));
                Detailed(c, first.AddMinutes(25), "Sales", 5, 2, 14, "Primary", Regular, first, 30, first.AddMinutes(25));
                Detailed(c, first.AddMinutes(25), "Sales", 5, 1, 14, "Primary", "Aborted", first, 10, first.AddMinutes(25));
                Detailed(c, first.AddMinutes(5), "Sales", 5, 1, 14, "Primary", Regular, first.AddMinutes(-30), 100, first.AddMinutes(5));
                Detailed(c, first.AddMinutes(25), "Sales", 5, 1, 14, "Primary", Regular, first.AddMinutes(-30), 110, first.AddMinutes(25));

                /* NULL query_ids: one group per interval and role, in the database and in another that names it. */
                Detailed(c, first.AddMinutes(5), "Sales", null, 1, 15, "Primary", Regular, first, 2, first.AddMinutes(5));
                Detailed(c, first.AddMinutes(25), "Sales", null, 1, 15, "Primary", Regular, first, 13, first.AddMinutes(25));
                Detailed(c, first.AddMinutes(25), "Sales", null, 1, 16, "Primary", Regular, first, 1, first.AddMinutes(25));
                Detailed(c, first.AddMinutes(5), "Other", null, 1, 17, "Primary", Regular, first, 3, first.AddMinutes(5), "select 1 from Sales.dbo.nullid");
                Detailed(c, first.AddMinutes(25), "Other", null, 1, 17, "Primary", Regular, first, 9, first.AddMinutes(25), "select 1 from Sales.dbo.nullid");

                /* Another database that names Sales, on two replicas. */
                Detailed(c, first.AddMinutes(5), "Other", 7, 1, 18, "Primary", Regular, first, 4, first.AddMinutes(5), "select 1 from SALES.dbo.v");
                Detailed(c, first.AddMinutes(25), "Other", 7, 1, 18, "Primary", Regular, first, 8, first.AddMinutes(25), "select 1 from SALES.dbo.v");
                Detailed(c, first.AddMinutes(25), "Other", 7, 1, 18, "Secondary", Regular, first, 5, first.AddMinutes(25), "select 1 from SALES.dbo.v");

                /* An old interval of query 1, so the archive file holds some of the snapshots. */
                Detailed(c, first.AddDays(-10).AddMinutes(5), "Sales", 1, 1, 19, "Primary", Regular, first.AddDays(-10), 1, first.AddDays(-10).AddMinutes(5));
                Detailed(c, first.AddDays(-10).AddMinutes(25), "Sales", 1, 1, 19, "Primary", Regular, first.AddDays(-10), 2, first.AddDays(-10).AddMinutes(25));
            },
            archiveOlderThanDays: 5);

        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, OldSql, LocalDataService.ObjectUsageStatementsSqlFor(store), new object?[] { ServerId, "Sales", _end.AddDays(-30) },
            new StoreDifferentialOptions { Unordered = true }, ct);

        /* Not vacuous: Sales queries 1 to 5 and the NULL query_id, and the two statements of Other that name it. */
        Assert.True(rows >= 8, "the seed returned only " + rows + " rows");
    }

    /// <summary>
    /// #11909: the executions read keeps the newest snapshot of each interval by hash aggregate (arg_max) where it was a window function. This
    /// seeds what the pick has to get right and compares the rows with the window's: ties on collection_time broken by execution_count (the
    /// greater count inserted first and last, and carrying a different module name and last_execution_time than the lesser), a NULL count,
    /// two snapshots of one interval, replica role (including NULL) splitting an interval, a newest snapshot whose module is Adhoc, Unknown or NULL, and
    /// a module that also has rows in another database.
    /// </summary>
    [Fact]
    public async Task TheExecutionsAggregatePick_ReturnsTheRowsTheWindowDid_ForTiesNullCountsNullRolesAndModulesInTwoDatabases()
    {
        var ct = TestContext.Current.CancellationToken;
        var hour = new DateTime(_end.Year, _end.Month, _end.Day, _end.Hour, 0, 0, DateTimeKind.Unspecified);
        var first = hour.AddDays(-2);
        const string Regular = "Regular";

        Directory.CreateDirectory(_root);
        using var store = new DuckDbInitializer(StorePath);
        using var connection = await SeedAndArchiveAsync(
            store,
            c =>
            {
                /* Two snapshots of one interval: the newer is the interval's row. */
                Detailed(c, first.AddMinutes(5), "Sales", 1, 1, 10, "Primary", Regular, first, 5, first.AddMinutes(5), module: "dbo.alpha");
                Detailed(c, first.AddMinutes(25), "Sales", 1, 1, 10, "Primary", Regular, first, 9, first.AddMinutes(25), module: "dbo.alpha");

                /* Ties on collection_time: the greater count wins with its own last_execution_time and its own module name. The greater count is
                   inserted second for query 2 and first for query 3, so neither insert order passes by accident. */
                Detailed(c, first.AddMinutes(20), "Sales", 2, 1, 10, "Primary", Regular, first, 12, first.AddMinutes(1), module: "dbo.beta");
                Detailed(c, first.AddMinutes(20), "Sales", 2, 1, 10, "Primary", Regular, first, 40, first.AddMinutes(2), module: "dbo.gamma");
                Detailed(c, first.AddMinutes(20), "Sales", 3, 1, 10, "Primary", Regular, first, 70, first.AddMinutes(3), module: "dbo.gamma");
                Detailed(c, first.AddMinutes(20), "Sales", 3, 1, 10, "Primary", Regular, first, 7, first.AddMinutes(4), module: "dbo.beta");

                /* A newest snapshot with a NULL count is the interval's row: it adds nothing, and the older count does not stand in for it. */
                Detailed(c, first.AddMinutes(10), "Sales", 4, 1, 10, "Primary", Regular, first, 4, first.AddMinutes(10), module: "dbo.delta");
                Detailed(c, first.AddMinutes(30), "Sales", 4, 1, 10, "Primary", Regular, first, null, first.AddMinutes(30), module: "dbo.delta");
                Detailed(c, first.AddMinutes(10), "Sales", 4, 1, 11, "Primary", Regular, first, 3, first.AddMinutes(10), module: "dbo.delta");

                /* A NULL count tied on collection_time with a real one: the real one wins, whichever was inserted first. */
                Detailed(c, first.AddMinutes(15), "Sales", 5, 1, 12, "Primary", Regular, first, null, first.AddMinutes(15), module: "dbo.epsilon");
                Detailed(c, first.AddMinutes(15), "Sales", 5, 1, 12, "Primary", Regular, first, 3, first.AddMinutes(16), module: "dbo.epsilon");
                Detailed(c, first.AddMinutes(15), "Sales", 5, 1, 13, "Primary", Regular, first, 6, first.AddMinutes(16), module: "dbo.epsilon");
                Detailed(c, first.AddMinutes(15), "Sales", 5, 1, 13, "Primary", Regular, first, null, first.AddMinutes(15), module: "dbo.epsilon");

                /* One interval split by replica role, with a NULL one: each role is its own group with its own newest snapshot, and they add up. */
                foreach (var (replica, older, newer) in new (string?, long, long)[] { ("Primary", 2, 6), ("Secondary", 1, 8), (null, 3, 4) })
                {
                    Detailed(c, first.AddMinutes(5), "Sales", 6, 1, 14, replica, Regular, first, older, first.AddMinutes(5), module: "dbo.zeta");
                    Detailed(c, first.AddMinutes(25), "Sales", 6, 1, 14, replica, Regular, first, newer, first.AddMinutes(25), module: "dbo.zeta");
                }

                /* Other partition columns: plan, execution type, first execution time. */
                Detailed(c, first.AddMinutes(5), "Sales", 6, 2, 14, "Primary", Regular, first, 20, first.AddMinutes(5), module: "dbo.zeta");
                Detailed(c, first.AddMinutes(25), "Sales", 6, 2, 14, "Primary", Regular, first, 30, first.AddMinutes(25), module: "dbo.zeta");
                Detailed(c, first.AddMinutes(25), "Sales", 6, 1, 14, "Primary", "Aborted", first, 10, first.AddMinutes(25), module: "dbo.zeta");
                Detailed(c, first.AddMinutes(5), "Sales", 6, 1, 14, "Primary", Regular, first.AddMinutes(-30), 100, first.AddMinutes(5), module: "dbo.zeta");
                Detailed(c, first.AddMinutes(25), "Sales", 6, 1, 14, "Primary", Regular, first.AddMinutes(-30), 110, first.AddMinutes(25), module: "dbo.zeta");

                /* The newest snapshot decides the module: an interval whose newest row is Adhoc, Unknown or NULL is dropped, though an older
                   row of it named a module, and one whose newest row names a module counts although an older row was Adhoc. */
                Detailed(c, first.AddMinutes(5), "Sales", 7, 1, 15, "Primary", Regular, first, 50, first.AddMinutes(5), module: "dbo.eta");
                Detailed(c, first.AddMinutes(25), "Sales", 7, 1, 15, "Primary", Regular, first, 60, first.AddMinutes(25), module: "Adhoc");
                Detailed(c, first.AddMinutes(5), "Sales", 8, 1, 15, "Primary", Regular, first, 50, first.AddMinutes(5), module: "dbo.theta");
                Detailed(c, first.AddMinutes(25), "Sales", 8, 1, 15, "Primary", Regular, first, 60, first.AddMinutes(25), module: null);
                Detailed(c, first.AddMinutes(5), "Sales", 9, 1, 15, "Primary", Regular, first, 50, first.AddMinutes(5), module: "Unknown");
                Detailed(c, first.AddMinutes(25), "Sales", 9, 1, 15, "Primary", Regular, first, 60, first.AddMinutes(25), module: "dbo.iota");
                Detailed(c, first.AddMinutes(25), "Sales", 10, 1, 15, "Primary", Regular, first, 77, first.AddMinutes(25), module: "Adhoc");
                Detailed(c, first.AddMinutes(5), "Sales", 12, 1, 15, "Primary", Regular, first, 50, first.AddMinutes(5), module: "dbo.lambda");
                Detailed(c, first.AddMinutes(25), "Sales", 12, 1, 15, "Primary", Regular, first, 60, first.AddMinutes(25), module: "Unknown");

                /* A module with rows in two databases: the read is for Sales and counts only its rows. */
                Detailed(c, first.AddMinutes(5), "Other", 1, 1, 16, "Primary", Regular, first, 1000, first.AddMinutes(5), module: "dbo.alpha");
                Detailed(c, first.AddMinutes(25), "Other", 1, 1, 16, "Primary", Regular, first, 2000, first.AddMinutes(25), module: "dbo.alpha");
                Detailed(c, first.AddMinutes(25), "Other", 11, 1, 16, "Primary", Regular, first, 5000, first.AddMinutes(25), module: "dbo.other");

                /* NULL query_id: one group per interval and role. */
                Detailed(c, first.AddMinutes(5), "Sales", null, 1, 17, "Primary", Regular, first, 2, first.AddMinutes(5), module: "dbo.kappa");
                Detailed(c, first.AddMinutes(25), "Sales", null, 1, 17, "Primary", Regular, first, 13, first.AddMinutes(25), module: "dbo.kappa");

                /* An old interval of alpha, so the archive file holds some of the snapshots. */
                Detailed(c, first.AddDays(-10).AddMinutes(5), "Sales", 1, 1, 19, "Primary", Regular, first.AddDays(-10), 1, first.AddDays(-10).AddMinutes(5), module: "dbo.alpha");
                Detailed(c, first.AddDays(-10).AddMinutes(25), "Sales", 1, 1, 19, "Primary", Regular, first.AddDays(-10), 2, first.AddDays(-10).AddMinutes(25), module: "dbo.alpha");
            },
            archiveOlderThanDays: 5);

        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, OldExecutionsSql, LocalDataService.ObjectUsageExecutionsSql, new object?[] { ServerId, "Sales", _end.AddDays(-30) },
            new StoreDifferentialOptions { Unordered = true }, ct);

        /* Not vacuous: alpha, gamma, delta, epsilon, zeta, iota and kappa. Beta only ever loses a tie, so a read that returned it would differ.
           Eta, theta and lambda are named only by an older snapshot whose newest one is Adhoc, NULL or Unknown, so they add no row and the
           floor stays 7. */
        Assert.True(rows >= 7, "the seed returned only " + rows + " rows");
    }

    /// <summary>
    /// #11909: the distinct texts are found by digest for the hot rows (through the dimension once per digest) and by text hash for the archive
    /// and for hot rows that keep their text inline. This runs dev's read and the new one on one store and compares the rows. The seed holds hot
    /// rows with a digest, hot rows with inline text and no digest, archived rows, a hot row whose digest the dimension does not hold, one
    /// query_id with two different texts (the matching one first and last, so a dedupe that kept the first digest of a statement fails), the
    /// same text under two query_ids and in two databases, a text that matches only by the case-insensitive regex, and a database that
    /// matches by name with and without text.
    /// </summary>
    [Fact]
    public async Task TheDigestDedupe_ReturnsTheRowsTheViewReadDid_ForTwoTextsOfOneQueryIdSharedTextsAndEveryPlaceTheTextCanBe()
    {
        var ct = TestContext.Current.CancellationToken;
        const string Miss = "select 1 from dbo.nothing";
        Directory.CreateDirectory(_root);
        using var store = new DuckDbInitializer(StorePath);
        using var connection = await SeedAndArchiveAsync(
            store,
            c =>
            {
                /* One query_id with two texts in the hot table, through the dimension: the non-matching text first for query 1, the matching one first for query 2. */
                Snapshot(c, _end.AddDays(-3).AddMinutes(1), "Other", 1, 100, 3, Miss + " a", true);
                Snapshot(c, _end.AddDays(-2).AddMinutes(1), "Other", 1, 101, 4, "select 1 from Sales.dbo.twoTexts", true);
                Snapshot(c, _end.AddDays(-3).AddMinutes(2), "Other", 2, 102, 5, "select 1 from Sales.dbo.twoTextsFirst", true);
                Snapshot(c, _end.AddDays(-2).AddMinutes(2), "Other", 2, 103, 6, Miss + " b", true);

                /* The same two-text shape with the texts inline (no digest), and across the dimension and inline for one query_id. */
                Snapshot(c, _end.AddDays(-3).AddMinutes(3), "Other", 3, 104, 7, Miss + " c", false);
                Snapshot(c, _end.AddDays(-2).AddMinutes(3), "Other", 3, 105, 8, "select 1 from SALES.dbo.inlineSecond", false);
                Snapshot(c, _end.AddDays(-3).AddMinutes(4), "Other", 4, 106, 9, Miss + " d", true);
                Snapshot(c, _end.AddDays(-2).AddMinutes(4), "Other", 4, 107, 10, "select 1 from sales.dbo.mixed", false);

                /* One text under two query_ids and in two databases, in the dimension: each statement is returned with its own counts. */
                Snapshot(c, _end.AddDays(-2).AddMinutes(5), "Other", 5, 108, 11, "select 1 from Sales.dbo.shared", true);
                Snapshot(c, _end.AddDays(-2).AddMinutes(6), "Other", 6, 109, 12, "select 1 from Sales.dbo.shared", true);
                Snapshot(c, _end.AddDays(-2).AddMinutes(7), "Third", 5, 110, 13, "select 1 from Sales.dbo.shared", true);

                /* A text that matches only by the regex: the case and the bracketed name. */
                Snapshot(c, _end.AddDays(-2).AddMinutes(8), "Other", 7, 111, 14, "select 1 from [sAlEs].dbo.regexOnly", true);

                /* The database's own statements: through the dimension, inline, with no text, and one whose digest the dimension does not hold. */
                Snapshot(c, _end.AddDays(-2).AddMinutes(9), "Sales", 20, 112, 15, "select 1 from dbo.ownDigest", true);
                Snapshot(c, _end.AddDays(-2).AddMinutes(10), "Sales", 21, 113, 16, "select 1 from dbo.ownInline", false);
                Snapshot(c, _end.AddDays(-2).AddMinutes(11), "Sales", 22, 114, 17, null, false);
                Run(
                    c,
                    @"INSERT INTO query_store_stats
                        (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                         execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text_digest)
                      SELECT $1, $2, $3, 'S', 'Sales', 23, 1, 'Regular', 'Adhoc', 18, $2, 115, date_trunc('hour', $2), date_trunc('hour', $2), unhex(sha256('not in the dimension'))",
                    _nextId--, _end.AddDays(-2).AddMinutes(12), ServerId);

                /* The archive: statements whose only snapshots are old, one whose text is archived and whose hot snapshot carries another text, and one
                   whose archived text is the matching one of the two texts a hot digest also holds. */
                Snapshot(c, _end.AddDays(-12).AddMinutes(1), "Other", 30, 200, 21, "select 1 from Sales.dbo.archivedOnly", true);
                Snapshot(c, _end.AddDays(-12).AddMinutes(2), "Other", 31, 201, 22, "select 1 from Sales.dbo.archivedThenHotOther", false);
                Snapshot(c, _end.AddDays(-2).AddMinutes(13), "Other", 31, 202, 23, Miss + " e", true);
                Snapshot(c, _end.AddDays(-12).AddMinutes(3), "Other", 32, 203, 24, Miss + " f", false);
                Snapshot(c, _end.AddDays(-2).AddMinutes(14), "Other", 32, 204, 25, "select 1 from Sales.dbo.archivedThenHotMatch", true);
                Snapshot(c, _end.AddDays(-12).AddMinutes(4), "Sales", 33, 205, 26, "select 1 from dbo.ownArchived", true);
                Snapshot(c, _end.AddDays(-12).AddMinutes(5), "Other", 34, 206, 27, "select 1 from Sales.dbo.shared", true);
            },
            archiveOlderThanDays: 5);

        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, DevSql, LocalDataService.ObjectUsageStatementsSqlFor(store), new object?[] { ServerId, "Sales", _end.AddDays(-30) },
            new StoreDifferentialOptions { Unordered = true }, ct);

        /* Not vacuous: the 17 statements wanted (queries 1 to 7, three of the shared text, the database's own four, and five that have archived snapshots). */
        Assert.True(rows >= 17, "the seed returned only " + rows + " rows");
    }

    [Fact]
    public async Task AStatementThatMentionsTheNameInOnlySomeSnapshots_IsFoundWhicheverBranchHoldsTheText_AndCountsEverySnapshot()
    {
        Directory.CreateDirectory(_root);
        using var store = new DuckDbInitializer(StorePath);
        using var connection = await SeedAndArchiveAsync(
            store,
            c =>
            {
                /* The mention is in the archived snapshot only: the hot one has no text (a key set built from the hot rows would miss it). */
                Snapshot(c, _end.AddDays(-12), "Other", 1, 100, 5, "select 1 from Sales.dbo.vArchived", false);
                Snapshot(c, _end.AddDays(-2), "Other", 1, 200, 7, null, false);

                /* The mention is in the hot snapshot only (through the dimension): the archived one has no text (a key set built from the archive would miss it). */
                Snapshot(c, _end.AddDays(-12), "Other", 2, 101, 3, null, false);
                Snapshot(c, _end.AddDays(-2), "Other", 2, 201, 11, "select 1 from [SALES].dbo.vHot", true);

                /* A statement that never mentions the name, and a statement of the database itself that has no text at all. */
                Snapshot(c, _end.AddDays(-12), "Other", 3, 102, 100, "select 1 from dbo.vNothing", false);
                Snapshot(c, _end.AddDays(-2), "Other", 3, 202, 100, "select 1 from dbo.vNothing", false);
                Snapshot(c, _end.AddDays(-2), "Sales", 4, 203, 9, null, false);
            },
            archiveOlderThanDays: 5);

        var data = new LocalDataService(store);
        using var read = await data.OpenConnectionAsync();
        using var command = read.CreateCommand();
        command.CommandText = LocalDataService.ObjectUsageStatementsSqlFor(store);
        command.Parameters.Add(new DuckDBParameter { Value = ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = "Sales" });
        command.Parameters.Add(new DuckDBParameter { Value = _end.AddDays(-30) });
        var rows = new List<(string Database, long Executions, string? Text)>();
        using (var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken))
        {
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            {
                rows.Add((reader.GetString(0), reader.GetInt64(1), reader.IsDBNull(3) ? null : reader.GetString(3)));
            }
        }

        Assert.Equal(
            new[]
            {
                ("Sales", 9L, (string?)null),
                ("Other", 12L, "select 1 from Sales.dbo.vArchived"),
                ("Other", 14L, "select 1 from [SALES].dbo.vHot"),
            },
            rows.OrderBy(r => r.Executions).Select(r => (r.Database, r.Executions, r.Text)).ToArray());
    }

    [Fact]
    public async Task WhenTheArchiveViewFellBackToTableOnly_TheStatementReadReturnsTheHotRows_AndDoesNotReadTheFilesTheViewGaveUp()
    {
        Directory.CreateDirectory(_root);
        using var store = new DuckDbInitializer(StorePath);
        using var connection = await SeedAndArchiveAsync(
            store,
            c =>
            {
                Snapshot(c, _end.AddDays(-12), "Other", 1, 100, 5, "select 1 from Sales.dbo.vArchived", false);
                Snapshot(c, _end.AddDays(-2), "Other", 2, 201, 11, "select 1 from [SALES].dbo.vHot", false);
                Snapshot(c, _end.AddDays(-2), "Sales", 4, 203, 9, null, false);
            },
            archiveOlderThanDays: 5);

        /* A file whose execution_count is a struct cannot be unioned with the hot table's bigint, so the view's build fails and falls back. */
        using (var write = new DuckDBConnection($"Data Source={StorePath}"))
        {
            await write.OpenAsync(TestContext.Current.CancellationToken);
            var path = Path.Combine(store.ArchivePath, "20200101_0000_query_store_stats.parquet").Replace("\\", "/");
            Run(write, $"COPY (SELECT {ServerId} AS server_id, {{'a': 1}} AS execution_count) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT parquet)");
        }

        await store.CreateArchiveViewsAsync();

        var data = new LocalDataService(store);
        using var read = await data.OpenConnectionAsync();
        using var command = read.CreateCommand();
        command.CommandText = LocalDataService.ObjectUsageStatementsSqlFor(store);
        command.Parameters.Add(new DuckDBParameter { Value = ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = "Sales" });
        command.Parameters.Add(new DuckDBParameter { Value = _end.AddDays(-30) });
        var rows = new List<(string Database, long Executions, string? Text)>();
        using (var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken))
        {
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            {
                rows.Add((reader.GetString(0), reader.GetInt64(1), reader.IsDBNull(3) ? null : reader.GetString(3)));
            }
        }

        /* The archived snapshot is not read: the view is table-only, and the read follows it. */
        Assert.Equal(
            new[]
            {
                ("Sales", 9L, (string?)null),
                ("Other", 11L, "select 1 from [SALES].dbo.vHot"),
            },
            rows.OrderBy(r => r.Executions).Select(r => (r.Database, r.Executions, r.Text)).ToArray());
    }
}
