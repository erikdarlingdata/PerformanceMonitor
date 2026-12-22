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
/// #12756: reads the stored <c>pg_progress</c> samples, one row per operation. An operation is one backend (pid and backend start) running
/// one statement (query start) on one relation. A sample with nothing running stores no row, so whether an operation is still running is
/// judged against the collector's newest SUCCESS run in <c>collection_log</c>: a zero-row run after the newest stored capture ends
/// every operation before it.
/// </summary>
public static class DarlingPgProgressReader
{
    /// <param name="Running">True when the collector's newest run showed it.</param>
    /// <param name="FirstSeen">The first capture in the window that showed it.</param>
    /// <param name="LastMoved">The last capture whose done or phase differed from the one before. The first capture counts.</param>
    /// <param name="Percent">Of the current phase, NULL when the phase has no total.</param>
    /// <param name="Operations">The count of operations in the window before the limit.</param>
    /// <param name="RunningOperations">The count of those still running, also before the limit.</param>
    public sealed record PgProgressRow(
        int? Pid, DateTime? BackendStart, string? Datname, long? Relid, string? Relation, string? Operation, string? Command, string? Phase,
        long? Done, long? Total, string? Unit, int? WaitingOnPid, bool Running, DateTime FirstSeen, DateTime LastSeen, DateTime LastMoved,
        int Samples, int Operations, int RunningOperations)
    {
        public double? Percent => Total is > 0 && Done is { } done ? Math.Round(Math.Min(100.0 * done / Total.Value, 100.0), 1) : null;
    }

    /// <param name="Runs">Successful collector runs in the window, idle ones included.</param>
    /// <param name="NewestRunAt">The newest of them, NULL when there is none.</param>
    public sealed record PgProgressRuns(int Runs, DateTime? NewestRunAt);

    /* $1 server_id, $2 window start (exclusive), $3 window end (inclusive), $4 the most operations to return.
       A run that stored rows is logged after its capture, so only a zero-row run later than the newest capture ends it. */
    public const string OperationsSql = """
        WITH samples AS (
            SELECT collection_time, pid, backend_start, query_start, datname, relid, relation, operation, command, phase,
                   done, total, unit, current_locker_pid,
                   lag(collection_time) OVER op AS previous_time,
                   lag(done) OVER op AS previous_done,
                   lag(phase) OVER op AS previous_phase
            FROM pg_progress
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            WINDOW op AS (PARTITION BY pid, backend_start, query_start, operation, command, datname, relid ORDER BY collection_time)
        ),
        ranked AS (
            SELECT collection_time, pid, backend_start, datname, relid, relation, operation, command, phase,
                   done, total, unit, current_locker_pid,
                   min(collection_time) OVER op AS first_seen,
                   max(collection_time) FILTER (WHERE previous_time IS NULL
                                                OR done IS DISTINCT FROM previous_done
                                                OR phase IS DISTINCT FROM previous_phase) OVER op AS last_moved,
                   count(*) OVER op AS samples,
                   max(collection_time) OVER () AS newest_at,
                   row_number() OVER (PARTITION BY pid, backend_start, query_start, operation, command, datname, relid ORDER BY collection_time DESC) AS rn
            FROM samples
            WINDOW op AS (PARTITION BY pid, backend_start, query_start, operation, command, datname, relid)
        ),
        last_run AS (
            SELECT l.collection_time, l.rows_collected
            FROM collection_log AS l
            WHERE l.server_id = $1
            AND   l.collector_name = 'pg_progress'
            AND   l.status = 'SUCCESS'
            AND   l.collection_time > $2
            AND   l.collection_time <= $3
            ORDER BY l.collection_time DESC
            LIMIT 1
        ),
        operations AS (
            SELECT r.*,
                   r.collection_time = r.newest_at
                   AND NOT EXISTS (SELECT 1 FROM last_run AS l WHERE l.rows_collected = 0 AND l.collection_time > r.newest_at) AS running
            FROM ranked AS r
            WHERE r.rn = 1
        )
        SELECT pid, backend_start, datname, relid, relation, operation, command, phase, done, total, unit, current_locker_pid,
               running, first_seen, collection_time, last_moved, samples::int, (count(*) OVER ())::int AS operations,
               (count(*) FILTER (WHERE running) OVER ())::int AS running_operations
        FROM operations
        ORDER BY running DESC, collection_time DESC, first_seen DESC, pid
        LIMIT $4
        """;

    /* $1 server_id, $2/$3 window. collection_log records an idle capture as a SUCCESS with zero rows. */
    public const string RunsSql = """
        SELECT count(*)::int, max(collection_time)
        FROM collection_log
        WHERE server_id = $1
        AND   collector_name = 'pg_progress'
        AND   status = 'SUCCESS'
        AND   collection_time > $2
        AND   collection_time <= $3
        """;

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return command;
    }

    private static DateTime Utc(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Utc);

    /// <summary>The operations seen in the window: running ones first, then the newest seen.</summary>
    public static async Task<List<PgProgressRow>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgProgressRow>();
        await using var command = Command(postgres, OperationsSql, serverId, startUtc, endUtc);
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            int? I(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : Utc(reader.GetDateTime(i));
            rows.Add(new PgProgressRow(
                I(0), T(1), S(2), L(3), S(4), S(5), S(6), S(7), L(8), L(9), S(10), I(11),
                reader.GetBoolean(12), T(13)!.Value, T(14)!.Value, T(15)!.Value, reader.GetInt32(16), reader.GetInt32(17), reader.GetInt32(18)));
        }

        return rows;
    }

    public static async Task<PgProgressRuns> ReadRunsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = Command(postgres, RunsSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new PgProgressRuns(reader.GetInt32(0), reader.IsDBNull(1) ? null : Utc(reader.GetDateTime(1)));
    }
}
