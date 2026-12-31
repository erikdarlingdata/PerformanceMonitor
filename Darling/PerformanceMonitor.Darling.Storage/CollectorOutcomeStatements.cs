/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #6861. The read statement for a collector's latest run, one definition for the service and the viewer. The service's get_* tools read it for
/// their <c>precondition</c> answer (<c>DarlingRuntimePrecondition.LatestCollectorOutcomeSql</c> aliases it, and its remarks hold the ordering
/// rationale) and the viewer reads it for the note an empty tab shows. Two pinned copies fail only after both have drifted.
/// </summary>
public static class CollectorOutcomeStatements
{
    /// <summary>
    /// The latest run of one collector for one server: its status, the runner's stored explanation and when it ran. Ordered by
    /// <c>collection_time DESC</c> first so <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c> serves the walk,
    /// with <c>log_id DESC</c> only as the tiebreak. $1 server_id, $2 collector.
    /// </summary>
    public const string LatestCollectorOutcomeSql = @"
SELECT status, error_message, collection_time
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>The same read for the runs inside a range that ends in the past (#13447). $3 (exclusive) and $4 are the range.</summary>
    public const string CollectorOutcomeInRangeSql = @"
SELECT status, error_message, collection_time
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   collection_time > $3
AND   collection_time <= $4
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// The run that explains an empty answer, or all null when there is none (#13447): the newest run inside <paramref name="range"/> when that
    /// ends in the past (<see cref="WatchedRange.EndsInThePast"/>), else the newest run of all. A refused run explains a past range unless the watch
    /// verdict outweighs it (<see cref="WatchVerdict.OutweighsRefusal"/>). The one rule for the service and the viewer.
    /// </summary>
    public static async Task<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)> ReadOutcomeAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, (DateTime StartUtc, DateTime EndUtc)? range, int commandTimeoutSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var past = WatchedRange.IsPast(range) ? range : null;
        await using var command = postgres.CreateCommand(past is null ? LatestCollectorOutcomeSql : CollectorOutcomeInRangeSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collectorName });
        if (past is { } bounds)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(bounds.StartUtc, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(bounds.EndUtc, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp });
        }

        (string? Status, string? ErrorMessage, DateTime? ObservedUtc) outcome = (null, null, null);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                outcome = (reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
            }
        }

        /* One refused run does not explain a past range that was watched in part or read back later. The caller's own watch verdict does. */
        return past is { } judged && CollectorRuntimePrecondition.IsNamedSkip(outcome.Status)
            && (await CollectorWatchReader.JudgeAsync(postgres, serverId, null, collectorName, judged.StartUtc, judged.EndUtc, cancellationToken: cancellationToken)).OutweighsRefusal
            ? (null, null, null)
            : outcome;
    }

    /// <summary>The same read up to the end of a window (#13242). $3 is the window's end.</summary>
    public const string CollectorOutcomeAsOfSql = @"
SELECT status, error_message, collection_time
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   collection_time <= $3
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// Why a collector that does not ask its source did not ask it at the end of a window, or null when it did, or when its newest run asks again (#13242).
    /// The window's own run decides for a past window, so today's reason is not given for a time when the source was read.
    /// </summary>
    public static async Task<string?> DidNotLookReasonAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime windowEndUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        return await ReasonAtEndAsync(postgres, serverId, collectorName, windowEndUtc, commandTimeoutSeconds,
            (_, note) => CollectorHealthClassifier.DidNotLookReason(note), null, cancellationToken);
    }

    /// <summary>
    /// Why the rows of a window can end before the window does: the setting that the collector needs is not set, or its run at the end of the window did
    /// not look, was refused or failed (#13242). Null when it read. A cloud whose failed runs are logged as PERMISSIONS or ERROR gets its reason here.
    /// </summary>
    public static async Task<string?> StoppedReasonAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime windowEndUtc, string? missingSetting, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        return await ReasonAtEndAsync(postgres, serverId, collectorName, windowEndUtc, commandTimeoutSeconds,
            (status, note) => CollectorHealthClassifier.DidNotLookReason(note) ?? status switch
            {
                "PERMISSIONS" when !string.IsNullOrWhiteSpace(note) => note,
                /* The text of an error is the provider's or a driver's, so it stays in the log. */
                "PERMISSIONS" => $"The last run of the {collectorName} collector ended as {status}. The collection log names the failure.",
                "ERROR" => $"The last run of the {collectorName} collector ended as {status}. The next run tries again. The collection log names the failure.",
                _ => null,
            }, missingSetting, cancellationToken);
    }

    private static async Task<string?> ReasonAtEndAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime windowEndUtc, int commandTimeoutSeconds,
        Func<string?, string?, string?> reasonOf, string? missingSetting, CancellationToken cancellationToken)
    {
        var end = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified);
        var (reason, at) = await ReadAsync(LatestCollectorOutcomeSql, false);
        if (at <= end)
        {
            return missingSetting ?? reason;
        }

        return reason is null && missingSetting is null ? null : (await ReadAsync(CollectorOutcomeAsOfSql, true)).Reason;

        async Task<(string? Reason, DateTime At)> ReadAsync(string sql, bool bounded)
        {
            await using var command = postgres.CreateCommand(sql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collectorName });
            if (bounded)
            {
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end, NpgsqlDbType = NpgsqlDbType.Timestamp });
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await reader.ReadAsync(cancellationToken)
                ? (reasonOf(reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1)), reader.GetDateTime(2))
                : default;
        }
    }

    /// <summary>
    /// #12137, #12277: the newest clean run of one collector for one server inside a window, one definition for the service and the viewer (the index candidates read both). A clean run is
    /// <c>SUCCESS</c> with no note. Bounded by the window on both sides, so an <c>as_of</c> replay is not answered by a run after it. $1 server_id, $2 collector, $3 window start, $4 window end.
    /// </summary>
    public const string CleanRunInWindowSql = @"
SELECT collection_time
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   status = 'SUCCESS'
AND   (error_message IS NULL OR error_message = '')
AND   collection_time > $3
AND   collection_time <= $4
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>The successful runs of one collector in the window, or no row when none of them stored a row (#12963). A run logged without a count may have. $1 server_id,
    /// $2 collector_name, $3/$4 window (naive UTC).</summary>
    public const string RunsOfAWindowWithRowsSql = @"
SELECT count(*)
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   status = 'SUCCESS'
AND   collection_time > $3
AND   collection_time <= $4
HAVING bool_or(COALESCE(rows_collected, 1) > 0)";

    /// <summary>The engine facts the not-collected gate asks (#12027): edition, kind, the Amazon RDS flags, the SQL Server and PostgreSQL majors, the stored role and the stored collector addresses (#12875). $1 server_id.</summary>
    public const string ServerEngineGateSql = $@"
SELECT s.sql_engine_edition, s.engine_kind, s.is_aws_rds, s.is_aws_rds_web_or_express, s.sql_major_version, s.postgres_major_version, s.is_in_recovery, {CollectorAddresses.Columns}
FROM servers AS s
LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id
WHERE s.server_id = $1";
}
