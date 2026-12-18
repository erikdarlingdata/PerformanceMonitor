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

    /* One CTE feeds all three slow-statement selects through three commands that share its text, so the dedupe is spelled once. */
    private const string SlowRowsCte = """
        WITH slow AS (
            SELECT DISTINCT ON (e.raw_line_hash)
                e.occurred_at, e.database_name, e.user_name, e.pid, e.duration_ms, e.message, e.statement_fingerprint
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

    public const string SlowestSql = SlowRowsCte + """

        SELECT s.occurred_at, s.database_name, s.user_name, s.pid, s.duration_ms, s.message
        FROM slow AS s
        ORDER BY s.duration_ms DESC NULLS LAST, s.occurred_at DESC
        LIMIT $4
        """;

    public const string ByStatementSql = SlowRowsCte + """

        SELECT s.database_name, s.user_name, COUNT(*)::int AS executions, MAX(s.duration_ms) AS max_ms,
               SUM(s.duration_ms)::bigint AS total_ms,
               (ARRAY_AGG(s.message ORDER BY s.duration_ms DESC NULLS LAST))[1] AS sample_message
        FROM slow AS s
        GROUP BY s.statement_fingerprint, s.database_name, s.user_name
        ORDER BY SUM(s.duration_ms) DESC NULLS LAST, COUNT(*) DESC
        LIMIT $4
        """;

    public const string TrendSql = SlowRowsCte + """

        SELECT date_trunc('hour', s.occurred_at) AS bucket, COUNT(*)::int AS executions, MAX(s.duration_ms) AS max_ms
        FROM slow AS s
        GROUP BY 1
        ORDER BY 1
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

        await using (var command = Command(dataSource, SlowestSql, serverId, startUtc, endUtc, top))
        await using (var r = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await r.ReadAsync(cancellationToken))
            {
                slowest.Add(new SlowExecutionRow(Utc(r, 0), Str(r, 1), Str(r, 2), r.IsDBNull(3) ? null : r.GetInt32(3), Long(r, 4), r.GetString(5)));
            }
        }

        await using (var command = Command(dataSource, ByStatementSql, serverId, startUtc, endUtc, top))
        await using (var r = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await r.ReadAsync(cancellationToken))
            {
                groups.Add(new SlowStatementGroupRow(Str(r, 0), Str(r, 1), r.GetInt32(2), Long(r, 3), Long(r, 4), r.GetString(5)));
            }
        }

        await using (var command = Command(dataSource, TrendSql, serverId, startUtc, endUtc, null))
        await using (var r = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await r.ReadAsync(cancellationToken))
            {
                trend.Add(new SlowTrendRow(Utc(r, 0), r.GetInt32(1), Long(r, 2)));
            }
        }

        return new SlowStatementSummary(slowest, groups, trend);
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
