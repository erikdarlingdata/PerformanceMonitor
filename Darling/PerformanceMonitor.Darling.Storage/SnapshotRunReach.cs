/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// What the run behind one stored query snapshot did not read on a server that is read database by database (#13682, #13703): it can stop
/// for time (<paramref name="Stop"/>), and databases can fail (<paramref name="Failed"/> of <paramref name="Attempted"/>).
/// <paramref name="FailedNames"/> are the failed databases the note names for certain, so it can hold fewer than failed.
/// </summary>
internal sealed record SnapshotRunReach((int Reached, int Total)? Stop, int Failed, int Attempted, IReadOnlyList<string> FailedNames)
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

    /// <summary>The newest capture of server $1 in ($2, $3], the monitor's own statements counted only with $4.</summary>
    internal const string NewestCaptureSql = $"""
        SELECT MAX(collection_time)
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::boolean OR {MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        """;

    /// <summary>The reach a run's collection_log note tells, null when the note says nothing was left out.</summary>
    public static SnapshotRunReach? Parse(string? note)
    {
        var stop = PassBudget.ReadStopNote(note);
        if (!PartialDatabaseFailureNote.TryParse(note, out var failed, out var attempted))
        {
            return stop is null ? null : new SnapshotRunReach(stop, 0, 0, []);
        }

        /* A database name that holds the note's own separator reads as several names, so another count than the writer's proves none of them. */
        var names = PartialDatabaseFailureNote.NamedDatabases(note);
        return new SnapshotRunReach(stop, failed, attempted, names.Count == Math.Min(failed, EnumeratedCollectorDriver.MaxNamedFailedDatabases) ? names : []);
    }

    /// <summary>Reads the reach of the run behind the capture at <paramref name="captureTimeUtc"/>. Null also when no run can be tied to it.</summary>
    public static async Task<SnapshotRunReach?> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime captureTimeUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(RunNoteSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(captureTimeUtc, DateTimeKind.Unspecified) });
        return Parse(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) as string);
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

    /// <summary>The databases of <paramref name="picked"/> that the note names as failed.</summary>
    public IReadOnlyList<string> NotRead(IReadOnlyList<string> picked) =>
        picked.Where(name => FailedNames.Contains(name, StringComparer.OrdinalIgnoreCase)).ToList();

    /// <summary>
    /// How many databases failed, as text, when that can matter to <paramref name="picked"/> (empty = every database): null when none failed,
    /// or when every failed one is named and so each picked one is known.
    /// </summary>
    public string? FailedCountText(IReadOnlyList<string> picked) =>
        Failed > 0 && (picked.Count == 0 || (FailedNames.Count < Failed && NotRead(picked).Count < picked.Count))
            ? string.Create(CultureInfo.InvariantCulture, $"{Failed:N0} of {Attempted:N0} databases could not be read")
            : null;

    /// <summary>How far a run that stopped for time came, as text, else null.</summary>
    public string? StopText =>
        Stop is { } at ? string.Create(CultureInfo.InvariantCulture, $"its run reached {at.Reached:N0} of {at.Total:N0} databases") : null;

    /// <summary>What is missing for <paramref name="picked"/> (empty = every database), without a full stop. Null when nothing is.</summary>
    public string? MissingText(IReadOnlyList<string> picked)
    {
        var notRead = NotRead(picked);
        var parts = new[]
        {
            notRead.Count == 0 ? null : $"{string.Join(", ", notRead)} {(notRead.Count == 1 ? "was" : "were")} not read",
            FailedCountText(picked),
            StopText,
        }.OfType<string>().ToList();
        return parts.Count == 0 ? null : string.Join(", ", parts);
    }
}
