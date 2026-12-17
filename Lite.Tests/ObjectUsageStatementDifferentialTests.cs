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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11909: the statement read under get_object_usage picks each interval's newest snapshot by arg_max on the narrow columns and tests the
/// text on the winners, where it used to rank every snapshot by a window function that carried the text. Both texts run on one seeded store
/// and must return the same rows (#10206).
///
/// <para><b>Delete this class after the next release.</b> The old text is a reference for one rewrite, not a second implementation to keep.</para>
/// </summary>
public sealed class ObjectUsageStatementDifferentialTests : IDisposable
{
    /* The statement read before #11909, from origin/dev 45b405fcb (LocalDataService.ObjectUsage.cs, ObjectUsageStatementsSql). */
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
    AND   (database_name = $2 OR contains(lower(query_text), lower($2)))
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
)
SELECT
    database_name,
    CAST(SUM(execution_count) AS BIGINT),
    MAX(last_execution_time),
    MAX(query_text)
FROM deduped
WHERE rn = 1
AND   database_name IS NOT NULL
GROUP BY
    database_name,
    query_id";

    private static readonly DateTime Now = new(2026, 11, 14, 12, 0, 0, DateTimeKind.Unspecified);
    private const int ServerId = 77;
    private readonly string _dbPath = Path.Combine(Path.GetTempPath(), "pm-stmtdiff-" + Guid.NewGuid().ToString("N")[..8] + ".duckdb");
    private long _nextId = 1;

    public void Dispose()
    {
        foreach (var f in new[] { _dbPath, _dbPath + ".wal" })
        {
            try { File.Delete(f); } catch (IOException) { /* temp file */ }
        }
    }

    private static DateTime Day(int daysAgo) => Now.AddDays(-daysAgo);

    private async Task AddAsync(
        DuckDBConnection connection, string? database, long queryId, long planId, long intervalId, int collectedMinutesIntoInterval, long? executions, int intervalDaysAgo, string? text,
        string executionType = "Regular", int server = ServerId)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"INSERT INTO query_store_stats
            (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
             execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
            VALUES ($1,$2,$3,'Srv',$4,$5,$6,$7,'Adhoc',$8,$9,$10,$11,$11,$12)";
        var interval = Day(intervalDaysAgo);
        var collected = interval.AddMinutes(collectedMinutesIntoInterval);
        void P(object? v) => cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        P(_nextId++); P(collected); P(server); P(database); P(queryId); P(planId); P(executionType); P(executions); P(collected); P(intervalId); P(interval); P(text);
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task TheArgMaxPick_ReturnsTheRowsTheWindowFunctionDid()
    {
        var ct = TestContext.Current.CancellationToken;
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(ct);

        /* An interval re-collected three times: only the newest snapshot (9) counts, and a NULL count on the newest snapshot loses to the count before it. */
        await AddAsync(connection, "Sales", 1, 1, 601, 10, 2, 3, "SELECT * FROM dbo.vReport");
        await AddAsync(connection, "Sales", 1, 1, 601, 20, 6, 3, "SELECT * FROM dbo.vReport");
        await AddAsync(connection, "Sales", 1, 1, 601, 70, 9, 3, "SELECT * FROM dbo.vReport");
        await AddAsync(connection, "Sales", 2, 1, 601, 10, 4, 3, "SELECT * FROM dbo.vOther");
        await AddAsync(connection, "Sales", 2, 1, 601, 20, null, 3, "SELECT * FROM dbo.vOther");

        /* The flushed and the in-memory slice of one interval share a collection time: the greater count wins, as it did. */
        await AddAsync(connection, "Sales", 3, 1, 601, 30, 94, 3, "SELECT * FROM dbo.vSlices");
        await AddAsync(connection, "Sales", 3, 1, 601, 30, 8, 3, "SELECT * FROM dbo.vSlices");

        /* Two plans and two intervals of one query add up, a second execution type is its own row set of the interval. */
        await AddAsync(connection, "Sales", 4, 1, 601, 10, 5, 4, "SELECT * FROM dbo.vPlans");
        await AddAsync(connection, "Sales", 4, 2, 601, 10, 7, 4, "SELECT * FROM dbo.vPlans");
        await AddAsync(connection, "Sales", 4, 1, 602, 10, 11, 2, "SELECT * FROM dbo.vPlans");
        await AddAsync(connection, "Sales", 4, 1, 602, 15, 3, 2, "SELECT * FROM dbo.vPlans", executionType: "Aborted");

        /* Another database names Sales in its text, in any case, and a second one does not. A statement of Sales with no text still counts. */
        await AddAsync(connection, "Reports", 5, 1, 601, 10, 5, 3, "SELECT * FROM SALES.dbo.vCross");
        await AddAsync(connection, "Reports", 5, 1, 601, 40, 8, 3, "SELECT * FROM SALES.dbo.vCross");
        await AddAsync(connection, "Reports", 6, 1, 601, 10, 5, 3, "SELECT * FROM dbo.vElse");
        await AddAsync(connection, "Reports", 7, 1, 601, 10, 5, 3, null);
        await AddAsync(connection, "Sales", 8, 1, 601, 10, 5, 3, null);

        /* No database name, another server, and an interval before the window. */
        await AddAsync(connection, null, 9, 1, 601, 10, 5, 3, "SELECT * FROM Sales.dbo.vNoDatabase");
        await AddAsync(connection, "Sales", 10, 1, 601, 10, 5, 3, "SELECT * FROM dbo.vOtherServer", server: ServerId + 1);
        await AddAsync(connection, "Sales", 11, 1, 501, 10, 5, 40, "SELECT * FROM dbo.vBeforeTheWindow");

        /* An interval that started before the window and closed inside it, collected on both sides of the start. */
        await AddAsync(connection, "Sales", 12, 1, 700, 10, 3, 31, "SELECT * FROM dbo.vEdge");
        await AddAsync(connection, "Sales", 12, 1, 700, 1500, 9, 31, "SELECT * FROM dbo.vEdge");

        var parameters = new object?[] { ServerId, "Sales", Day(30) };
        /* Wrapped so the rows come back in one order: the read has no ORDER BY of its own. */
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection,
            "SELECT * FROM (" + OldSql + ") ORDER BY 1, 2, 3, 4",
            "SELECT * FROM (" + LocalDataService.ObjectUsageStatementsSql + ") ORDER BY 1, 2, 3, 4",
            parameters,
            cancellationToken: ct);

        /* Not vacuous: the Sales queries 1 to 4 and 8, and the Reports query that names Sales. */
        Assert.True(rows >= 6, "the seed returned only " + rows + " rows");
    }
}
