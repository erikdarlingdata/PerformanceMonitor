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

/// <summary>
/// The newest-runs success streak a collector's band reads (#5646, #5666), one definition for every read: per-server
/// Collection Health uses <see cref="RunOkSql"/> and <see cref="StreakFromFlagsSql"/>, and <see cref="FleetStreakSql"/>
/// is built from the same, so tab and fleet card agree. Fleet roll-ups stay plain aggregates (#3735), and this read is
/// asked only for pairs whose band the streak could change.
/// </summary>
public static class CollectorTrailingRuns
{
    /// <summary>1 when the run (alias <c>v</c> over <c>v_collection_log</c>) succeeded, else 0. An abandonment that
    /// predates #2803 is stored as SUCCESS and is not a success here (the shared #2926 predicate).</summary>
    public const string RunOkSql = $@"CASE WHEN v.status = 'SUCCESS'
                                 AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}
                                THEN 1 ELSE 0 END";

    /// <summary>The leading-success count (0 to 3) from the newest-first array <c>r.flags</c> of
    /// <see cref="RunOkSql"/> values. Counted to
    /// <c>CollectorHealthClassifier.RecoveryTrailingSuccessRuns</c> (3) and no further.</summary>
    public const string StreakFromFlagsSql = @"CASE WHEN r.flags[1] = 1 AND r.flags[2] = 1 AND r.flags[3] = 1 THEN 3
                        WHEN r.flags[1] = 1 AND r.flags[2] = 1 THEN 2
                        WHEN r.flags[1] = 1 THEN 1
                        ELSE 0 END";

    /// <summary>
    /// The fleet follow-up: one row per requested (server, collector) pair with its streak. $1 server ids and $2 collector names (parallel arrays),
    /// $3 the window start (naive UTC). One LATERAL per pair reads the newest three runs, <c>collection_time DESC, log_id DESC</c>, with LIMIT 3:
    /// a keyed index walk that stops after three rows, with no sort of the window.
    /// </summary>
    public const string FleetStreakSql = $@"
SELECT p.server_id,
       p.collector_name,
       {StreakFromFlagsSql} AS trailing_success_runs
FROM unnest($1::integer[], $2::text[]) AS p(server_id, collector_name)
CROSS JOIN LATERAL
(
    SELECT array_agg(x.ok ORDER BY x.collection_time DESC, x.log_id DESC) AS flags
    FROM
    (
        SELECT {RunOkSql} AS ok,
               v.collection_time,
               v.log_id
        FROM v_collection_log v
        WHERE v.server_id = p.server_id
        AND   v.collector_name = p.collector_name
        AND   v.collection_time >= $3
        ORDER BY v.collection_time DESC, v.log_id DESC
        LIMIT 3
    ) x
) r";

    /// <summary><see cref="FleetStreakSql"/> with <paramref name="pairs"/> bound, for a batch.</summary>
    internal static NpgsqlBatchCommand CreateBatchCommand(IReadOnlyList<(int ServerId, string CollectorName)> pairs, DateTime windowStart)
    {
        var serverIds = new int[pairs.Count];
        var collectors = new string[pairs.Count];
        for (var i = 0; i < pairs.Count; i++)
        {
            serverIds[i] = pairs[i].ServerId;
            collectors[i] = pairs[i].CollectorName;
        }

        var command = new NpgsqlBatchCommand(FleetStreakSql);
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = collectors });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified)
        });
        return command;
    }

    /// <summary>The streak of each pair, from the reader's current result. A pair with no runs in the window is absent (read as 0).</summary>
    internal static async Task<Dictionary<(int ServerId, string CollectorName), long>> ReadRowsAsync(
        NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var streaks = new Dictionary<(int ServerId, string CollectorName), long>();
        while (await reader.ReadAsync(cancellationToken))
        {
            streaks[(reader.GetInt32(0), reader.GetString(1))] =
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2));
        }

        return streaks;
    }
}

/// <summary>#14176: the newest run's note of the ring-buffer collectors. The fleet aggregate keeps only the partial-database-failure note, so a
/// loss or a cut-off buffer that bands WARNING on the server's own tab is read here, for the rows that would else band HEALTHY.</summary>
public static class CollectorNewestNotes
{
    private static readonly HashSet<string> RingBufferCollectors = new(StringComparer.Ordinal)
    {
        AttentionCollector.Instance.Name, BlockedProcessReportCollector.Instance.Name, DeadlocksCollector.Instance.Name,
        LongQueryCompletionsCollector.Instance.Name, SystemHealthEventsCollector.Instance.Name,
    };

    /// <summary>One row per requested pair whose newest run succeeded with a note. $1 server ids, $2 collector names and $3 the pair's last run
    /// time (naive UTC), parallel arrays. The time keeps the ordered read to the newest run: the order needs a sort of every run it admits.</summary>
    public const string NewestNoteSql = @"
SELECT p.server_id,
       p.collector_name,
       n.error_message
FROM unnest($1::integer[], $2::text[], $3::timestamp[]) AS p(server_id, collector_name, last_run_time)
CROSS JOIN LATERAL
(
    SELECT v.status,
           v.error_message
    FROM v_collection_log v
    WHERE v.server_id = p.server_id
    AND   v.collector_name = p.collector_name
    AND   v.collection_time >= p.last_run_time
    ORDER BY v.collection_time DESC, v.log_id DESC
    LIMIT 1
) n
WHERE n.status = 'SUCCESS'
AND   n.error_message IS NOT NULL";

    /// <summary>Whether the newest note could change this row's band.</summary>
    public static bool CouldChangeBand(string collectorName, string healthStatus) =>
        healthStatus == CollectorHealthClassifier.Healthy && RingBufferCollectors.Contains(collectorName);

    /// <summary>The note of each pair. Without a pair the store is not touched.</summary>
    public static async Task<Dictionary<(int ServerId, string CollectorName), string>> ReadAsync(
        NpgsqlDataSource dataSource,
        IReadOnlyList<(int ServerId, string CollectorName, DateTime LastRunTime)> pairs,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        await using var command = dataSource.CreateCommand();
        command.CommandText = NewestNoteSql;
        command.CommandTimeout = commandTimeoutSeconds;
        return await ReadAsync(command, pairs, cancellationToken);
    }

    /// <summary>The same read on the caller's own connection.</summary>
    public static async Task<Dictionary<(int ServerId, string CollectorName), string>> ReadAsync(
        NpgsqlConnection connection,
        IReadOnlyList<(int ServerId, string CollectorName, DateTime LastRunTime)> pairs,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var command = connection.CreateCommand();
        command.CommandText = NewestNoteSql;
        command.CommandTimeout = commandTimeoutSeconds;
        return await ReadAsync(command, pairs, cancellationToken);
    }

    private static async Task<Dictionary<(int ServerId, string CollectorName), string>> ReadAsync(
        NpgsqlCommand command,
        IReadOnlyList<(int ServerId, string CollectorName, DateTime LastRunTime)> pairs,
        CancellationToken cancellationToken)
    {
        var notes = new Dictionary<(int ServerId, string CollectorName), string>();
        if (pairs.Count == 0)
        {
            return notes;
        }

        var serverIds = new int[pairs.Count];
        var collectors = new string[pairs.Count];
        var lastRuns = new DateTime[pairs.Count];
        for (var i = 0; i < pairs.Count; i++)
        {
            (serverIds[i], collectors[i], var lastRun) = pairs[i];
            lastRuns[i] = DateTime.SpecifyKind(lastRun, DateTimeKind.Unspecified);
        }

        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = collectors });
        command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = lastRuns });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            notes[(reader.GetInt32(0), reader.GetString(1))] = reader.GetString(2);
        }

        return notes;
    }
}

/// <summary>#13938: the two follow-ups of a fleet health read, the streaks (<see cref="CollectorTrailingRuns"/>) and the quiet runs
/// (<see cref="CollectorObservedQuietRuns"/>), in one trip. Neither needs the other's answer.</summary>
public static class CollectorNewestRuns
{
    /// <summary>Reads what is asked for. Without a pair and a request the store is not touched.</summary>
    public static Task<(Dictionary<(int ServerId, string CollectorName), long> Streaks,
        Dictionary<(int ServerId, string CollectorName), ObservedQuietGaps> QuietGaps)> ReadAsync(
        NpgsqlDataSource dataSource,
        IReadOnlyList<(int ServerId, string CollectorName)> streakPairs,
        IReadOnlyList<(int ServerId, string CollectorName, DateTime? BreakTime)> quietRequests,
        DateTime windowStart,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken) =>
        ReadAsync(dataSource.CreateBatch(), streakPairs, quietRequests, windowStart, commandTimeoutSeconds, cancellationToken);

    /// <summary>The same read on the caller's own connection.</summary>
    public static Task<(Dictionary<(int ServerId, string CollectorName), long> Streaks,
        Dictionary<(int ServerId, string CollectorName), ObservedQuietGaps> QuietGaps)> ReadAsync(
        NpgsqlConnection connection,
        IReadOnlyList<(int ServerId, string CollectorName)> streakPairs,
        IReadOnlyList<(int ServerId, string CollectorName, DateTime? BreakTime)> quietRequests,
        DateTime windowStart,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken) =>
        ReadAsync(connection.CreateBatch(), streakPairs, quietRequests, windowStart, commandTimeoutSeconds, cancellationToken);

    private static async Task<(Dictionary<(int ServerId, string CollectorName), long> Streaks,
        Dictionary<(int ServerId, string CollectorName), ObservedQuietGaps> QuietGaps)> ReadAsync(
        NpgsqlBatch emptyBatch,
        IReadOnlyList<(int ServerId, string CollectorName)> streakPairs,
        IReadOnlyList<(int ServerId, string CollectorName, DateTime? BreakTime)> quietRequests,
        DateTime windowStart,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var batch = emptyBatch;
        batch.Timeout = commandTimeoutSeconds;
        var streaks = new Dictionary<(int ServerId, string CollectorName), long>();
        var quietGaps = new Dictionary<(int ServerId, string CollectorName), ObservedQuietGaps>();
        if (streakPairs.Count > 0)
        {
            batch.BatchCommands.Add(CollectorTrailingRuns.CreateBatchCommand(streakPairs, windowStart));
        }

        if (quietRequests.Count > 0)
        {
            batch.BatchCommands.Add(CollectorObservedQuietRuns.CreateBatchCommand(quietRequests, windowStart));
        }

        if (batch.BatchCommands.Count == 0)
        {
            return (streaks, quietGaps);
        }

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        if (streakPairs.Count > 0)
        {
            streaks = await CollectorTrailingRuns.ReadRowsAsync(reader, cancellationToken);
            await reader.NextResultAsync(cancellationToken);
        }

        if (quietRequests.Count > 0)
        {
            quietGaps = await CollectorObservedQuietRuns.ReadRowsAsync(reader, cancellationToken);
        }

        return (streaks, quietGaps);
    }
}
