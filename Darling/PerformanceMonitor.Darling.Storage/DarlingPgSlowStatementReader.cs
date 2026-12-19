/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The two analysis reads over <c>collect.pg_log_events</c> that <c>get_pg_log_events</c> sets beside its event page (#12049):
/// the slow-statement family's slowest executions, per-statement roll-up and hourly trend (the PostgreSQL twin of
/// <c>get_long_query_completions</c>), and the stored cancel and timeout lines counted by reason and database.
///
/// <para>Same window rules as <see cref="DarlingPgLogEventReader"/>: windowed on <c>occurred_at</c>, bounded on
/// <c>collection_time</c> so chunks older than the window are excluded, and deduped on <c>raw_line_hash</c> because the
/// <c>pg_read_file</c> route re-reads an overlapping tail every cycle. The keyed <c>statement_fingerprint</c> groups
/// the roll-up and never leaves the store; the statement shown is the masked text in the message.</para>
/// </summary>
public static class DarlingPgSlowStatementReader
{
    public readonly record struct SlowExecutionRow(
        DateTime OccurredAtUtc, string? DatabaseName, string? UserName, int? Pid, long? DurationMs, string Message);

    public readonly record struct SlowStatementGroupRow(
        string? DatabaseName, string? UserName, int Executions, long? MaxMs, long? TotalMs, string SampleMessage);

    public readonly record struct SlowTrendRow(DateTime BucketStartUtc, int Executions, long? MaxMs);

    public readonly record struct SlowStatementSummary(
        IReadOnlyList<SlowExecutionRow> Slowest,
        IReadOnlyList<SlowStatementGroupRow> ByStatement,
        IReadOnlyList<SlowTrendRow> HourlyTrend);

    public readonly record struct CancelReasonRow(
        string Reason, string? DatabaseName, int Events, int DistinctStatementShapes, DateTime LastAtUtc);

    /* The dedupe CTE is spelled once and the three lists read it inside ONE statement, so the window is scanned and deduped once
       (#12049 review): a CTE named more than once is materialized, where three commands sharing its text ran it three times. */
    private const string SlowRowsCte = """
        WITH slow AS (
            SELECT DISTINCT ON (e.raw_line_hash)
                e.occurred_at, e.database_name, e.user_name, e.pid, e.duration_ms, e.message, e.statement_fingerprint,
                (e.message ~ '^duration: \S+ ms\s+(parse|bind) ') AS prep
            FROM pg_log_events AS e
            WHERE e.server_id = $1
            AND   e.occurred_at > $2
            AND   e.occurred_at <= $3
            AND   e.collection_time >= $2
            AND   e.family = 'slow_statement'
            AND   e.raw_line_hash IS NOT NULL
            ORDER BY e.raw_line_hash, e.collection_time
        )
        """;

    /// <summary>
    /// The slowest executions (<c>kind</c> slowest), the per-statement roll-up (statement) and the hourly trend (trend) in one
    /// statement, each list in its own <c>ord</c> order. The statement sample is the SLOWEST execution of its group, picked with
    /// DISTINCT ON over the group's key and carrying the group's counts as window aggregates, so no message is collected per group
    /// (the old ARRAY_AGG(message ORDER BY ...)[1] built every group's whole message array to keep one). A NULL database or user
    /// groups together, as GROUP BY does. The group key also carries whether the line is a parse or bind (<c>prep</c>): an extended-protocol statement logs
    /// parse, bind and execute lines under one fingerprint, database and user, so without it one execution counts up to three times in
    /// <c>executions</c> and parse and bind time lands in <c>total_ms</c>. The execute (or simple-protocol statement) group counts executions. $4 bounds the first two lists.
    /// </summary>
    public const string SlowStatementsSql = SlowRowsCte + """

        ,
        slowest AS (
            SELECT s.occurred_at, s.database_name, s.user_name, s.pid, s.duration_ms, s.message,
                   ROW_NUMBER() OVER (ORDER BY s.duration_ms DESC NULLS LAST, s.occurred_at DESC) AS ord
            FROM slow AS s
            ORDER BY s.duration_ms DESC NULLS LAST, s.occurred_at DESC
            LIMIT $4
        ),
        groups AS (
            SELECT g.database_name, g.user_name, g.executions, g.max_ms, g.total_ms, g.message,
                   ROW_NUMBER() OVER (ORDER BY g.total_ms DESC NULLS LAST, g.executions DESC) AS ord
            FROM (
                SELECT DISTINCT ON (s.statement_fingerprint, s.database_name, s.user_name, s.prep)
                       s.database_name, s.user_name,
                       (COUNT(*) OVER w)::int AS executions, MAX(s.duration_ms) OVER w AS max_ms,
                       (SUM(s.duration_ms) OVER w)::bigint AS total_ms, s.message
                FROM slow AS s
                WINDOW w AS (PARTITION BY s.statement_fingerprint, s.database_name, s.user_name, s.prep)
                ORDER BY s.statement_fingerprint, s.database_name, s.user_name, s.prep, s.duration_ms DESC NULLS LAST
            ) AS g
            ORDER BY g.total_ms DESC NULLS LAST, g.executions DESC
            LIMIT $4
        ),
        trend AS (
            SELECT date_trunc('hour', s.occurred_at) AS bucket, COUNT(*)::int AS executions, MAX(s.duration_ms) AS max_ms,
                   ROW_NUMBER() OVER (ORDER BY date_trunc('hour', s.occurred_at)) AS ord
            FROM slow AS s
            GROUP BY 1
        )
        SELECT 'slowest'::text AS kind, x.ord, x.occurred_at, x.database_name, x.user_name, x.pid, x.duration_ms, x.message,
               NULL::int AS executions, NULL::bigint AS max_ms, NULL::bigint AS total_ms, NULL::timestamp AS bucket
        FROM slowest AS x
        UNION ALL
        SELECT 'statement', x.ord, NULL::timestamp, x.database_name, x.user_name, NULL::int, NULL::bigint, x.message,
               x.executions, x.max_ms, x.total_ms, NULL::timestamp
        FROM groups AS x
        UNION ALL
        SELECT 'trend', x.ord, NULL::timestamp, NULL::text, NULL::text, NULL::int, NULL::bigint, NULL::text,
               x.executions, x.max_ms, NULL::bigint, x.bucket
        FROM trend AS x
        ORDER BY 1, 2
        """;

    /// <summary>The reason a stored error-family message is a cancel or timeout, as SQL; MUST agree with <see cref="ReasonOf"/>.</summary>
    public const string CancelReasonSql = """
        CASE
            WHEN e.message LIKE 'canceling statement due to statement timeout%' THEN 'statement_timeout'
            WHEN e.message LIKE 'canceling statement due to lock timeout%' THEN 'lock_timeout'
            WHEN e.message LIKE 'canceling statement due to user request%' THEN 'user_request'
            WHEN e.message LIKE 'terminating connection due to idle-in-transaction timeout%' THEN 'idle_in_transaction_timeout'
        END
        """;

    public static readonly string CancelsSql = $$"""
        WITH cancels AS (
            SELECT DISTINCT ON (e.raw_line_hash)
                {{CancelReasonSql}} AS reason, e.database_name, e.occurred_at, e.statement_fingerprint
            FROM pg_log_events AS e
            WHERE e.server_id = $1
            AND   e.occurred_at > $2
            AND   e.occurred_at <= $3
            AND   e.collection_time >= $2
            AND   e.family = 'error'
            AND   e.raw_line_hash IS NOT NULL
            AND   (e.message LIKE 'canceling statement due to %' OR e.message LIKE 'terminating connection due to idle-in-transaction timeout%')
            ORDER BY e.raw_line_hash, e.collection_time
        )
        SELECT c.reason, c.database_name, COUNT(*)::int AS events,
               COUNT(DISTINCT c.statement_fingerprint)::int AS shapes, MAX(c.occurred_at) AS last_at
        FROM cancels AS c
        WHERE c.reason IS NOT NULL
        GROUP BY c.reason, c.database_name
        ORDER BY COUNT(*) DESC, c.reason, c.database_name
        LIMIT $4
        """;

    /// <summary>
    /// The slow-statement rows the collector read in the window and left out under its per-cycle cap, summed from the
    /// <c>slow_statements_dropped=N</c> measurement each cut cycle writes on its <c>pg_log_events</c> collection-log row (#12049).
    /// $1 server_id, $2 start, $3 end. One row: rows dropped, cycles that dropped.
    /// </summary>
    public const string CappedCyclesSql = """
        SELECT COALESCE(SUM(((regexp_match(l.error_message, 'slow_statements_dropped=([0-9]+)'))[1])::bigint), 0)::bigint AS dropped,
               COUNT(*)::int AS cycles
        FROM collection_log AS l
        WHERE l.server_id = $1
        AND   l.collector_name = 'pg_log_events'
        AND   l.collection_time > $2
        AND   l.collection_time <= $3
        AND   l.error_message LIKE '%slow_statements_dropped=%'
        """;

    /// <summary>The reason for a stored cancel or timeout message, or null when it is neither. Mirrors <see cref="CancelReasonSql"/>.</summary>
    public static string? ReasonOf(string? message)
    {
        if (message is null) return null;
        if (message.StartsWith("canceling statement due to statement timeout", StringComparison.Ordinal)) return "statement_timeout";
        if (message.StartsWith("canceling statement due to lock timeout", StringComparison.Ordinal)) return "lock_timeout";
        if (message.StartsWith("canceling statement due to user request", StringComparison.Ordinal)) return "user_request";
        if (message.StartsWith("terminating connection due to idle-in-transaction timeout", StringComparison.Ordinal)) return "idle_in_transaction_timeout";
        return null;
    }

    private static NpgsqlCommand Command(NpgsqlDataSource ds, string sql, int serverId, DateTime startUtc, DateTime endUtc, int? limit)
    {
        var command = ds.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        if (limit is { } n) command.Parameters.AddWithValue(n);
        return command;
    }

    private static string? Str(NpgsqlDataReader r, int i) => r.IsDBNull(i) ? null : r.GetString(i);

    private static long? Long(NpgsqlDataReader r, int i) => r.IsDBNull(i) ? null : r.GetInt64(i);

    private static DateTime Utc(NpgsqlDataReader r, int i) => DateTime.SpecifyKind(r.GetDateTime(i), DateTimeKind.Utc);

    /// <summary>The slowest executions, the per-statement roll-up (by database, user and statement shape, ranked by total time) and
    /// the hourly trend of the slow-statement family in the window. <paramref name="top"/> bounds the first two lists.</summary>
    public static async Task<SlowStatementSummary> GetSlowStatementsAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, int top, CancellationToken cancellationToken = default)
    {
        var slowest = new List<SlowExecutionRow>();
        var groups = new List<SlowStatementGroupRow>();
        var trend = new List<SlowTrendRow>();

        await using var command = Command(dataSource, SlowStatementsSql, serverId, startUtc, endUtc, top);
        await using var r = await command.ExecuteReaderAsync(cancellationToken);

        while (await r.ReadAsync(cancellationToken))
        {
            switch (r.GetString(0))
            {
                case "slowest":
                    slowest.Add(new SlowExecutionRow(Utc(r, 2), Str(r, 3), Str(r, 4), r.IsDBNull(5) ? null : r.GetInt32(5), Long(r, 6), r.GetString(7)));
                    break;
                case "statement":
                    groups.Add(new SlowStatementGroupRow(Str(r, 3), Str(r, 4), r.GetInt32(8), Long(r, 9), Long(r, 10), r.GetString(7)));
                    break;
                default:
                    trend.Add(new SlowTrendRow(Utc(r, 11), r.GetInt32(8), Long(r, 9)));
                    break;
            }
        }

        return new SlowStatementSummary(slowest, groups, trend);
    }

    /// <summary>Slow-statement rows the collector dropped under <c>PgSlowStatementCap</c> in the window, and the cycles that did (#12049).</summary>
    public static async Task<(long Rows, int Cycles)> GetCappedAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = Command(dataSource, CappedCyclesSql, serverId, startUtc, endUtc, null);
        await using var r = await command.ExecuteReaderAsync(cancellationToken);
        return await r.ReadAsync(cancellationToken) ? (r.GetInt64(0), r.GetInt32(1)) : (0, 0);
    }

    /// <summary>Stored cancel and timeout lines in the window, counted by reason and database, busiest first.</summary>
    public static async Task<IReadOnlyList<CancelReasonRow>> GetCancelReasonsAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, int top, CancellationToken cancellationToken = default)
    {
        var rows = new List<CancelReasonRow>();
        await using var command = Command(dataSource, CancelsSql, serverId, startUtc, endUtc, top);
        await using var r = await command.ExecuteReaderAsync(cancellationToken);

        while (await r.ReadAsync(cancellationToken))
        {
            rows.Add(new CancelReasonRow(r.GetString(0), Str(r, 1), r.GetInt32(2), r.GetInt32(3), Utc(r, 4)));
        }

        return rows;
    }
}
