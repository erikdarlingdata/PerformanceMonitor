/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.IO;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitor.Collectors;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10206: the first real use of <see cref="StoreQueryDifferential"/> on DuckDB, over <c>v_collection_log</c>. PR #9214 (issue #9213) rewrote how the
/// fleet collection-health read, <see cref="CollectorFleetLiveness.LivenessSql"/>, fetches each server's newest failure: two correlated
/// subqueries over a materialized CTE became one LEFT JOIN LATERAL over the log index, and the PR said the result sets are identical.
/// This runs the read as it was before that PR against the product's read, on one seed, over six windows.
///
/// <para><b>Delete this class after the next release.</b> The old text is a reference for one rewrite, not a second implementation to keep.</para>
///
/// <para><b>What the seed is built to catch.</b> Several snapshots per server, where the newest row is a success and the newest failure is
/// an earlier row (and where a success and a failure share one instant). Failures one and two microseconds apart. A NULL failure message
/// and a NULL <c>rows_collected</c>. A second collector with a failure at the same instant as the first collector's (the new lookup
/// reads the log, not the window, so it has to filter the collector). A server with no failure (the lateral's NULL side), a server that
/// is only skipping, one that has only a success in the window and an older error outside it, rows exactly on both window edges, an
/// empty window, a one-row window and a window two microseconds wide. The sort key is the server id, a primary key of the result, so
/// the seed has no NULL or tied sort keys to add.</para>
///
/// <para><b>Two intended differences are kept out, on purpose.</b> The same PR (its second commit) also added a <c>total_runs</c> column
/// and widened which servers take the seven-day band. The comparison selects the old read's thirteen columns from the new read, and no
/// server in the seed has its window rows and older rows both inside the seven days in the one state the widening changes (no error, no
/// success, no EXTENSION_MISSING run, newest non-skip run is the newest run).</para>
/// </summary>
public sealed class CollectionHealthFleetDifferentialTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;

    public CollectionHealthFleetDifferentialTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* Best-effort cleanup */ }
    }

    private const string Collector = "query_store";

    private static readonly DateTime End = new(2026, 11, 20, 12, 0, 0, DateTimeKind.Unspecified);

    private static DateTime Before(TimeSpan age) => End - age;

    private static TimeSpan Micro(long microseconds) => TimeSpan.FromTicks(microseconds * 10);

    private sealed record SeedRun(int Server, string Collector, string Status, DateTime At, string? Message, int? Rows);

    /// <summary>The seed, one comment per server saying what it is for. The Lite twin of this test seeds the same rows.</summary>
    private static List<SeedRun> Seed()
    {
        var microsecondBase = Before(TimeSpan.FromHours(3));
        var tieAt = Before(TimeSpan.FromHours(7));
        var sameInstant = Before(TimeSpan.FromMinutes(6 * 60 + 30));
        return
        [
            /* 101: several snapshots. The newest row is a success, the newest failure is the PERMISSIONS run two hours back, and an older error and success sit outside the 24 hours. */
            new(101, Collector, "ERROR", Before(TimeSpan.FromHours(30)), "outside the day", 0),
            new(101, Collector, "SUCCESS", Before(TimeSpan.FromHours(40)), null, 5),
            new(101, Collector, "ERROR", Before(TimeSpan.FromHours(5)), "older denial", 0),
            new(101, Collector, "PERMISSIONS", Before(TimeSpan.FromHours(2)), "newer denial", 0),
            new(101, Collector, "SUCCESS", Before(TimeSpan.FromHours(1)), null, 10),
            new(101, Collector, "SUCCESS", Before(TimeSpan.FromMinutes(10)), null, null),

            /* 102: three failures one microsecond apart. The lookup matches the newest by exact instant. */
            new(102, Collector, "SUCCESS", microsecondBase - TimeSpan.FromHours(1), null, 3),
            new(102, Collector, "ERROR", microsecondBase, "x0", 0),
            new(102, Collector, "ERROR", microsecondBase + Micro(1), "x1", 0),
            new(102, Collector, "ERROR", microsecondBase + Micro(2), "x2", 0),

            /* 103: the newest failure has a NULL message, and an older failure has one. */
            new(103, Collector, "PERMISSIONS", Before(TimeSpan.FromHours(9)), "denied", 0),
            new(103, Collector, "SUCCESS", Before(TimeSpan.FromHours(8)), null, 2),
            new(103, Collector, "ERROR", Before(TimeSpan.FromHours(4)), null, 0),

            /* 104: no failure at all, so the failure columns are NULL. */
            new(104, Collector, "SUCCESS", Before(TimeSpan.FromMinutes(150)), null, 4),
            new(104, Collector, "SUCCESS", Before(TimeSpan.FromMinutes(90)), null, 4),

            /* 105: only EXTENSION_MISSING runs, one of them outside the 24 hours, so its band reads the seven days. */
            new(105, Collector, "EXTENSION_MISSING", Before(TimeSpan.FromMinutes(210)), "no extension", 0),
            new(105, Collector, "EXTENSION_MISSING", Before(TimeSpan.FromMinutes(95)), "no extension", 0),
            new(105, Collector, "EXTENSION_MISSING", Before(TimeSpan.FromDays(3)), "no extension", 0),

            /* 106: only WARNING runs, no older rows: the one state the same PR widened, with nothing in the older days to change. */
            new(106, Collector, "WARNING", Before(TimeSpan.FromMinutes(135)), "slow", 1),
            new(106, Collector, "WARNING", Before(TimeSpan.FromMinutes(45)), "slow", 1),

            /* 107: a success, then a skipping PERMISSIONS run: a candidate for the seven-day band, whose older error is outside every 24 hour window. */
            new(107, Collector, "ERROR", Before(TimeSpan.FromDays(4)), "old error", 0),
            new(107, Collector, "SUCCESS", Before(TimeSpan.FromDays(2)), null, 1),
            new(107, Collector, "SUCCESS", Before(TimeSpan.FromHours(6)), null, 1),
            new(107, Collector, "PERMISSIONS", Before(TimeSpan.FromMinutes(230)), "degraded", 0),

            /* 108: a success and an identical failure pair at one instant. The failure lookup has to take the failure row's status and message. */
            new(108, Collector, "SUCCESS", tieAt, null, 1),
            new(108, Collector, "ERROR", tieAt, "tie error", 0),
            new(108, Collector, "ERROR", tieAt, "tie error", 0),

            /* 109: another collector fails at the same instant, with another message, for the same server. */
            new(109, Collector, "ERROR", sameInstant, "qs-msg", 0),
            new(109, "wait_stats", "ERROR", sameInstant, "ws-msg", 0),
            new(109, "wait_stats", "SUCCESS", Before(TimeSpan.FromMinutes(20)), null, 1),

            /* 110: runs only another collector, so it is absent from every window. */
            new(110, "wait_stats", "ERROR", Before(TimeSpan.FromHours(1)), "other collector", 0),

            /* 111: only runs older than the 24 hours: present in the 7 day window and absent from the 24 hour one. */
            new(111, Collector, "SUCCESS", Before(TimeSpan.FromHours(60)), null, 1),
            new(111, Collector, "ERROR", Before(TimeSpan.FromHours(50)), "stale", 0),

            /* 112 and 113: a failure exactly on the 24 hour window's start, a success exactly on its end. */
            new(112, Collector, "ERROR", Before(TimeSpan.FromHours(24)), "on the start edge", 0),
            new(113, Collector, "SUCCESS", Before(TimeSpan.Zero), null, 1),
        ];
    }

    /* The read as it stood before PR #9214 (issue #9213). Taken verbatim from `git show 6315fc828^1:PerformanceMonitor.Collectors/CollectorFleetLiveness.cs`,
       where 6315fc828 is that PR's merge commit, so its first parent is dev as it was. Only the log relation is a parameter, as it was. The shared
       predicates ({FailureStatusSqlList} and the two below) are the product's own constants: the PR did not touch them. */
    private static string OldLivenessSql(string logRelation) => $@"
WITH w AS (
    SELECT server_id, status, error_message, collection_time, rows_collected
    FROM {logRelation}
    WHERE collector_name = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
),
agg AS (
    SELECT server_id,
           MAX(collection_time) FILTER (WHERE status = 'SUCCESS') AS last_success,
           MAX(collection_time) FILTER (WHERE status IN ({CollectorFleetLiveness.FailureStatusSqlList})) AS last_failure,
           COUNT(*) AS runs,
           COUNT(*) FILTER (WHERE status IN ({CollectorFleetLiveness.FailureStatusSqlList})) AS failures,
           COUNT(*) FILTER (WHERE status = 'SUCCESS' AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}) AS success_runs,
           COUNT(*) FILTER (WHERE status = 'ERROR') AS error_runs,
           COUNT(*) FILTER (WHERE status = 'EXTENSION_MISSING') AS extension_missing_runs,
           MAX(collection_time) AS last_run,
           MAX(collection_time) FILTER (WHERE status IS NULL OR status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})) AS last_non_skip,
           MAX(collection_time) FILTER (WHERE rows_collected > 0) AS last_productive
    FROM w
    GROUP BY server_id
),
cand AS (
    SELECT server_id
    FROM agg
    WHERE (error_runs = 0 AND extension_missing_runs > 0)
    OR    last_non_skip IS NULL
    OR    last_non_skip < last_run
),
band AS (
    SELECT l.server_id,
           COUNT(*) FILTER (WHERE l.status = 'SUCCESS' AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}) AS success_runs,
           COUNT(*) FILTER (WHERE l.status = 'ERROR') AS error_runs,
           COUNT(*) FILTER (WHERE l.status = 'EXTENSION_MISSING') AS extension_missing_runs,
           MAX(l.collection_time) AS last_run,
           MAX(l.collection_time) FILTER (WHERE l.status IS NULL OR l.status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})) AS last_non_skip,
           MAX(l.collection_time) FILTER (WHERE l.rows_collected > 0) AS last_productive
    FROM {logRelation} l
    WHERE l.collector_name = $1
    AND   l.collection_time >= $4
    AND   l.collection_time <= $3
    AND   l.server_id IN (SELECT server_id FROM cand)
    GROUP BY l.server_id
)
SELECT a.server_id,
       a.last_success,
       a.last_failure,
       a.runs,
       a.failures,
       (SELECT x.status FROM w x WHERE x.server_id = a.server_id AND x.collection_time = a.last_failure AND x.status IN ({CollectorFleetLiveness.FailureStatusSqlList}) LIMIT 1) AS failure_status,
       (SELECT x.error_message FROM w x WHERE x.server_id = a.server_id AND x.collection_time = a.last_failure AND x.status IN ({CollectorFleetLiveness.FailureStatusSqlList}) LIMIT 1) AS failure_message,
       COALESCE(b.success_runs, a.success_runs) AS success_runs,
       COALESCE(b.error_runs, a.error_runs) AS error_runs,
       COALESCE(b.extension_missing_runs, a.extension_missing_runs) AS extension_missing_runs,
       COALESCE(b.last_run, a.last_run) AS last_run,
       COALESCE(b.last_non_skip, a.last_non_skip) AS last_non_skip,
       COALESCE(b.last_productive, a.last_productive) AS last_productive
FROM agg a
LEFT JOIN band b ON b.server_id = a.server_id
ORDER BY a.server_id";

    /// <summary>The product's read, narrowed to the columns the old read returned (the PR added <c>total_runs</c>, which has no old value to compare).</summary>
    private static string NewLivenessSql(string logRelation) => $@"
SELECT server_id, last_success, last_failure, runs, failures, failure_status, failure_message,
       success_runs, error_runs, extension_missing_runs, last_run, last_non_skip, last_productive
FROM ({CollectorFleetLiveness.LivenessSql(logRelation)}) n
ORDER BY server_id";

    private static object?[] Window(DateTime start, DateTime end) =>
        [Collector, start, end, CollectorFleetLiveness.BandWindowStart(end)];

    [Fact]
    public async Task TheLateralFailureLookup_ReturnsTheRowsTheCorrelatedSubqueriesDid()
    {
        var ct = TestContext.Current.CancellationToken;
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(ct);
        await SeedAsync(connection, ct);
        var oldSql = OldLivenessSql("v_collection_log");
        var newSql = NewLivenessSql("v_collection_log");

        /* The 24 hour window: 11 servers. The 7 day window adds 111. */
        Assert.Equal(11, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Window(End - TimeSpan.FromHours(24), End), cancellationToken: ct));
        Assert.Equal(12, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Window(End - TimeSpan.FromDays(7), End), cancellationToken: ct));

        /* A window that ends before the newest runs: 101, 107 (its success sits on the start edge) and 112. */
        Assert.Equal(3, await StoreQueryDifferential.AssertSameRowsAsync(
            connection, oldSql, newSql, Window(End - TimeSpan.FromHours(48), End - TimeSpan.FromHours(12)), cancellationToken: ct));

        /* An empty window, a one-row window (101's success, inclusive on both ends) and a window two microseconds wide on 102's failures. */
        Assert.Equal(0, await StoreQueryDifferential.AssertSameRowsAsync(
            connection, oldSql, newSql, Window(End + TimeSpan.FromHours(1), End + TimeSpan.FromHours(2)), cancellationToken: ct));
        var oneRow = Before(TimeSpan.FromHours(1));
        Assert.Equal(1, await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Window(oneRow, oneRow), cancellationToken: ct));
        var micro = Before(TimeSpan.FromHours(3));
        Assert.Equal(1, await StoreQueryDifferential.AssertSameRowsAsync(
            connection, oldSql, newSql, Window(micro + Micro(1), micro + Micro(2)), cancellationToken: ct));
    }

    private static async Task SeedAsync(DuckDBConnection connection, System.Threading.CancellationToken ct)
    {
        long logId = 1;
        foreach (var run in Seed())
        {
            using var command = connection.CreateCommand();
            command.CommandText = @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
                                    VALUES ($1, $2, $3, $4, $5, 0, $6, $7, $8, 0, 0)";
            foreach (var value in new object?[] { logId++, run.Server, "diff-" + run.Server, run.Collector, run.At, run.Status, run.Message, run.Rows })
            {
                command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
            }

            await command.ExecuteNonQueryAsync(ct);
        }
    }
}

