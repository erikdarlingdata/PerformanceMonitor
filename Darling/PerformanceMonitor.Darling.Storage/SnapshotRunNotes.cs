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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The store reads behind <see cref="SnapshotRunReach"/> and <see cref="SnapshotRangeReach"/>.</summary>
internal static class SnapshotRunNotes
{
    /// <summary>
    /// The log note of the run that wrote the capture at $2 on server $1 (#13682). A log row is stamped when its run ends, and the runs of
    /// one server never overlap, so the writer is the first run logged from $2 on, unless another capture lies between the two. The
    /// row count has to agree as well: a run whose log row was lost leaves the next run in first place.
    /// </summary>
    internal const string RunNoteSql = """
        SELECT run.error_message
        FROM (SELECT collection_time, rows_collected, error_message
              FROM collection_log
              WHERE server_id = $1
              AND   collector_name = 'query_snapshots'
              AND   collection_time >= $2
              AND   collection_time <= $2 + INTERVAL '1 hour'
              ORDER BY collection_time
              LIMIT 1) AS run
        WHERE run.error_message IS NOT NULL
        AND   run.rows_collected = (SELECT COUNT(*) FROM query_snapshots WHERE server_id = $1 AND collection_time = $2)
        AND   NOT EXISTS (SELECT 1 FROM query_snapshots WHERE server_id = $1 AND collection_time > $2 AND collection_time <= run.collection_time)
        """;

    /// <summary>
    /// Each distinct note of the runs of server $1 that looked at it and started in ($2, $3], with its number of runs (#13720). A log row is
    /// stamped when its run ends, so the start is worked out from the run's duration.
    /// </summary>
    internal const string RangeNotesSql = $"""
        SELECT error_message, COUNT(*)
        FROM collection_log
        WHERE server_id = $1
        AND   collector_name = 'query_snapshots'
        AND   collection_time > $2
        AND   collection_time <= $3 + INTERVAL '1 hour'
        AND   collection_time - COALESCE(duration_ms, 0) * INTERVAL '1 millisecond' > $2
        AND   collection_time - COALESCE(duration_ms, 0) * INTERVAL '1 millisecond' <= $3
        AND   {CollectorWatchRules.GoodRunPredicateSql}
        GROUP BY error_message
        """;

    /// <summary>The newest capture of server $1 in ($2, $3], the monitor's own statements counted only with $4.</summary>
    internal const string NewestCaptureSql = $"""
        SELECT MAX(collection_time)
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::boolean OR {MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        """;

    /// <summary>Reads the reach of the run behind the capture at <paramref name="captureTimeUtc"/>. Null also when no run can be tied to it.</summary>
    public static async Task<SnapshotRunReach?> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime captureTimeUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(RunNoteSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(captureTimeUtc, DateTimeKind.Unspecified) });
        return SnapshotRunReach.Parse(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string);
    }

    /// <summary>The time of the newest capture in the window (naive UTC), whatever its database.</summary>
    public static async Task<DateTime?> NewestCaptureAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, bool includeMonitor, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(NewestCaptureSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = includeMonitor });
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as DateTime?;
    }

    /// <summary>What the runs of the range (naive UTC) did not read of the <paramref name="picked"/> databases (empty = every database).</summary>
    public static async Task<SnapshotRangeReach> ReadRangeAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string> picked, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(RangeNotesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        var notes = new List<(string? Note, long Runs)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            notes.Add((await reader.IsDBNullAsync(0, cancellationToken).ConfigureAwait(false) ? null : reader.GetString(0), reader.GetInt64(1)));
        return SnapshotRangeReach.Of(notes, picked);
    }
}
