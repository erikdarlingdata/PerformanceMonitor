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
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10206 and #11909: the view usage statement read (<see cref="LocalDataService.ObjectUsageStatementsSql"/>) was rewritten so the query
/// text is read and tested once per (database, query), not once per interval row. This runs the statement as it was on dev before that
/// rewrite against the product's statement, on one seed of hot rows, hot rows whose text sits in the dimension table, and archived
/// parquet rows, for several databases and windows.
///
/// <para><b>Delete this class after the next release.</b> The old text is a reference for one rewrite, not a second implementation to keep.</para>
///
/// <para><b>What the seed is built to catch.</b> The database's own rows (kept without a text test, a NULL text among them). Another
/// database whose text names the database in another case (kept), whose text does not (dropped), whose text is NULL (dropped), and one
/// whose database name differs from the asked one only in case (not the database, so only its text decides). One query_id used in two
/// databases. Several snapshots of one interval, split between the archive and the hot table, where the newest snapshot has the LOWER
/// count, two snapshots at one instant with different counts, and an exact copy. Plans, execution types and replica roles that split one
/// query's intervals. Rows before the window, a row with no interval start, and rows of another server.</para>
/// </summary>
public sealed class ObjectUsageStatementsDifferentialTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly string _archivePath;
    private long _nextId = 1;

    private const int Server = 7;
    private static readonly DateTime Start = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Unspecified);

    public ObjectUsageStatementsDifferentialTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
        _archivePath = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archivePath);
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* Best-effort cleanup */ }
    }

    /* The statement as it stood on dev before the rewrite (#11909), taken verbatim from `git show 33293a025:Lite/Services/LocalDataService.ObjectUsage.cs`. */
    private const string OldStatementsSql = @"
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

    /* Both statements return the same four columns in the same order, under different names: the reader takes them by position. */
    private static string Named(string sql) =>
        $"SELECT * FROM ({sql}) AS t(database_name, executions, last_execution, query_text)";

    private static DateTime Day(int day, int hour = 0, int minute = 0) => Start.AddDays(day).AddHours(hour).AddMinutes(minute);

    private async Task ExecAsync(DuckDBConnection connection, string sql, CancellationToken ct, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private Task RowAsync(
        DuckDBConnection connection, CancellationToken ct, DateTime collected, string database, long queryId, long intervalId, long executions,
        string? text, DateTime? intervalStart, int server = Server, long planId = 1, string execType = "Regular", string? replica = null,
        DateTime? lastExecution = null, string? digestOf = null) =>
        ExecAsync(
            connection,
            @"INSERT INTO query_store_stats
              (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
               execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text,
               replica_role, query_text_digest)
              VALUES ($1,$2,$3,'s',$4,$5,$6,$7,'Adhoc',$8,$9,$10,$11,$11,$12,$13, CASE WHEN $14 IS NULL THEN NULL ELSE unhex(sha256($14)) END)",
            ct,
            _nextId++, collected, server, database, queryId, planId, execType, executions, lastExecution ?? collected, intervalId, intervalStart, text, replica, digestOf);

    /// <summary>The archived rows first (copied to a parquet file the view reads, then removed from the hot table), then the hot rows.</summary>
    private async Task SeedAsync(DuckDBConnection connection, CancellationToken ct)
    {
        const string OrdersText = "SELECT o.* FROM dbo.Orders AS o";
        const string MentionText = "SELECT * FROM SALES.dbo.OrdersView";
        const string MentionLowerText = "select * from sales.dbo.v";
        const string PlainText = "SELECT 1";

        /* ---- archived rows ---- */
        /* Sales 1: three snapshots of interval 100. The newest (day 12) holds the LOWER count, the hot table adds a fourth below. */
        await RowAsync(connection, ct, Day(10), "Sales", 1, 100, 30, OrdersText, Day(10), lastExecution: Day(10, 0, 1));
        await RowAsync(connection, ct, Day(11), "Sales", 1, 100, 50, OrdersText, Day(10), lastExecution: Day(11, 0, 2));
        await RowAsync(connection, ct, Day(12), "Sales", 1, 100, 40, OrdersText, Day(10), lastExecution: Day(12, 0, 3));
        /* Sales 1: interval 101, two snapshots at one instant with different counts (the higher count wins), and an exact copy of the winner. */
        await RowAsync(connection, ct, Day(13), "Sales", 1, 101, 7, OrdersText, Day(13), lastExecution: Day(13, 1));
        await RowAsync(connection, ct, Day(13), "Sales", 1, 101, 9, OrdersText, Day(13), lastExecution: Day(13, 2));
        await RowAsync(connection, ct, Day(13), "Sales", 1, 101, 9, OrdersText, Day(13), lastExecution: Day(13, 2));
        /* Sales 1: a second plan, an aborted run and a replica role each split the same query's intervals. */
        await RowAsync(connection, ct, Day(13), "Sales", 1, 101, 11, OrdersText, Day(13), planId: 2);
        await RowAsync(connection, ct, Day(13), "Sales", 1, 101, 13, OrdersText, Day(13), execType: "Aborted");
        await RowAsync(connection, ct, Day(13), "Sales", 1, 101, 17, OrdersText, Day(13), replica: "Secondary");
        /* Sales 2: a NULL text. It is the database's own, so it is kept and its text is NULL. */
        await RowAsync(connection, ct, Day(14), "Sales", 2, 102, 5, null, Day(14));
        /* Sales 3 shares its query_id 10 with the other databases' query 10 below. */
        await RowAsync(connection, ct, Day(15), "Sales", 10, 103, 3, PlainText, Day(15));
        /* Archive 10: another database whose text names Sales in other case, one query_id shared with Sales 10 and with Hr 10. */
        await RowAsync(connection, ct, Day(15), "Archive", 10, 104, 20, MentionText, Day(15), lastExecution: Day(15, 5));
        await RowAsync(connection, ct, Day(16), "Archive", 10, 104, 25, MentionText, Day(15), lastExecution: Day(16, 5));
        await RowAsync(connection, ct, Day(16), "Archive", 10, 105, 4, MentionText, Day(16));
        /* Hr 10: the same query_id, text that does not name Sales: dropped. */
        await RowAsync(connection, ct, Day(15), "Hr", 10, 104, 99, PlainText, Day(15));
        /* Archive 11: plain text, dropped. Archive 12: NULL text, dropped. */
        await RowAsync(connection, ct, Day(15), "Archive", 11, 106, 8, PlainText, Day(15));
        await RowAsync(connection, ct, Day(15), "Archive", 12, 107, 6, null, Day(15));
        /* Archive 13: lower-case mention, archived only. */
        await RowAsync(connection, ct, Day(17), "Archive", 13, 108, 12, MentionLowerText, Day(17));
        /* SALES (another database, differing only in case): its own text decides. Query 1 does not mention Sales, query 2 does. */
        await RowAsync(connection, ct, Day(15), "SALES", 1, 109, 70, PlainText, Day(15));
        await RowAsync(connection, ct, Day(15), "SALES", 2, 110, 71, MentionLowerText, Day(15));
        /* Outside the window: an interval before the start, and a collection more than a day before it. */
        await RowAsync(connection, ct, Day(-5), "Sales", 1, 90, 1000, OrdersText, Day(-5));
        await RowAsync(connection, ct, Day(-5), "Archive", 10, 91, 1000, MentionText, Day(-5));
        await RowAsync(connection, ct, Day(-3), "Sales", 1, 92, 1000, OrdersText, Day(5));
        /* Another server's rows. */
        await RowAsync(connection, ct, Day(15), "Sales", 1, 111, 5000, OrdersText, Day(15), server: Server + 1);
        await RowAsync(connection, ct, Day(15), "Archive", 10, 112, 5000, MentionText, Day(15), server: Server + 1);

        var parquet = Path.Combine(_archivePath, "20260910_0000_query_store_stats.parquet").Replace("\\", "/");
        await ExecAsync(connection, $"COPY query_store_stats TO '{parquet}' (FORMAT PARQUET)", ct);
        await ExecAsync(connection, "DELETE FROM query_store_stats", ct);

        /* ---- hot rows ---- */
        /* The hot table numbers its rows from 1 again, so its collection_ids repeat the archive's: the hot Sales 1 row (id 1) meets the
           archived Sales 1 row of id 1 (same database and query), the hot Sales 4 (id 3) and Sales 5 (id 4) meet archived Sales 1 rows and
           the hot Archive 14 (id 5) meets one too (another query, another database). The text read joins on all three keys. */
        _nextId = 1;
        /* Sales 1, interval 100: the newest snapshot, in the hot table, with the highest count. */
        await RowAsync(connection, ct, Day(20), "Sales", 1, 100, 45, OrdersText, Day(10), lastExecution: Day(20, 0, 4));
        await RowAsync(connection, ct, Day(21), "Sales", 1, 120, 60, OrdersText, Day(21), lastExecution: Day(21, 3));
        /* A row with no interval start: its collection time is the window's test. */
        await RowAsync(connection, ct, Day(22), "Sales", 4, 121, 14, OrdersText, null);
        /* Sales 5 keeps its text in the dimension table only, like a row written after the digest column. */
        await ExecAsync(connection, "INSERT INTO query_text_dim (digest, query_text) VALUES (unhex(sha256($1)), $1)", ct, OrdersText + " -- dim");
        await RowAsync(connection, ct, Day(22), "Sales", 5, 122, 15, null, Day(22), digestOf: OrdersText + " -- dim");
        /* Archive 14: another database's text, in the dimension table only, naming Sales in another case. Archive 15: dimension text that does not. */
        await ExecAsync(connection, "INSERT INTO query_text_dim (digest, query_text) VALUES (unhex(sha256($1)), $1)", ct, "EXEC sAlEs.dbo.p");
        await RowAsync(connection, ct, Day(22), "Archive", 14, 123, 16, null, Day(22), digestOf: "EXEC sAlEs.dbo.p");
        await ExecAsync(connection, "INSERT INTO query_text_dim (digest, query_text) VALUES (unhex(sha256($1)), $1)", ct, "EXEC other.dbo.p");
        await RowAsync(connection, ct, Day(22), "Archive", 15, 124, 18, null, Day(22), digestOf: "EXEC other.dbo.p");
        /* Archive 10 again, hot: the same group continues in the archive's query. */
        await RowAsync(connection, ct, Day(23), "Archive", 10, 105, 6, MentionText, Day(16), lastExecution: Day(23, 1));
        /* A hot-only mention from another database. */
        await RowAsync(connection, ct, Day(23), "Archive", 16, 125, 21, "select 1 from [Sales].dbo.t", Day(23));
        /* Hr 10 (does not mention) and Hr 11 (NULL text), hot. */
        await RowAsync(connection, ct, Day(23), "Hr", 11, 126, 22, null, Day(23));
    }

    [Fact]
    public async Task TheTextOncePerQueryRewrite_ReturnsTheRowsTheTextPerRowReadDid()
    {
        var ct = TestContext.Current.CancellationToken;
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        using (var seed = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await seed.OpenAsync(ct);
            await SeedAsync(seed, ct);
        }

        await initializer.CreateArchiveViewsAsync();
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(ct);
        var oldSql = Named(OldStatementsSql);
        var newSql = Named(LocalDataService.ObjectUsageStatementsSql);
        var unordered = new StoreDifferentialOptions { Unordered = true };

        /* Sales, from day 0: its own queries 1 (several plans, types and roles), 2 (NULL text), 4, 5 and 10, and Archive 10, 13, 14 and 16 and SALES 2
           (their text names Sales in some case). Archive 11, 12 and 15, Hr and SALES 1 do not. */
        Assert.Equal(10, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, [Server, "Sales", Day(0)], unordered, ct));

        /* The window starts after the first archived intervals: Sales 2 and 10 and SALES 2 start earlier, and Sales 1 is left with its day 21 interval. */
        Assert.Equal(7, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, [Server, "Sales", Day(16)], unordered, ct));

        /* Another database as the asked one: its own rows (every Archive query), and with the name in another case, SALES's own two
           and every text that names sales in some case. */
        Assert.Equal(7, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, [Server, "Archive", Day(0)], unordered, ct));
        Assert.Equal(6, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, [Server, "SALES", Day(0)], unordered, ct));

        /* A name nothing carries, the other server, and a window after every row. */
        Assert.Equal(0, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, [Server, "NoSuchDb", Day(0)], unordered, ct));
        Assert.Equal(2, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, [Server + 1, "Sales", Day(0)], unordered, ct));
        Assert.Equal(0, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, [Server, "Sales", Day(40)], unordered, ct));
    }
}
