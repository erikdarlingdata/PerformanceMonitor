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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12188: decides whether recovery conflicts cancelled queries on a standby inside the window, from the cumulative
/// <c>confl_*</c> counters <c>pg_standby_stats</c> stores. <see cref="DarlingPgStandbyStatsReader"/> differences neighbouring
/// samples and drops a step that fell (a stats reset, a restart, or a dropped database lowering the sum), so the steps either
/// side of a reset still count.
/// </summary>
public static class StandbyConflictsFinding
{
    /// <summary>How many cancelled queries in the window make the finding. CHOSEN, not measured: every cancel is a query that failed for its user, and no bar is known
    /// below which a standby's cancels are noise, so one fires it.</summary>
    public const long MinCancels = 1;

    /// <summary>
    /// The fact for the window's cancels, or <c>null</c> when none were counted. <paramref name="hotStandbyFeedback"/> is 1 or 0,
    /// the delays are in milliseconds (-1 waits forever), and each is <c>null</c> when the config snapshot lacks the setting, in
    /// which case the advice states no value.
    /// </summary>
    public static Fact? ToFact(
        DarlingPgStandbyStatsReader.PgStandbyRow row, int serverId, double windowHours,
        double? hotStandbyFeedback, double? maxStandbyStreamingDelayMs, double? maxStandbyArchiveDelayMs)
    {
        ArgumentNullException.ThrowIfNull(row);

        var total = (row.CancelsTablespace ?? 0) + (row.CancelsLock ?? 0) + (row.CancelsSnapshot ?? 0)
            + (row.CancelsBufferpin ?? 0) + (row.CancelsDeadlock ?? 0) + (row.CancelsLogicalSlot ?? 0);
        if (total < MinCancels)
            return null;

        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.StandbyConflicts,
            Value = total,
            ServerId = serverId,
        };
        fact.Metadata[PgTargetAdvice.ConflictTablespaceKey] = row.CancelsTablespace ?? 0;
        fact.Metadata[PgTargetAdvice.ConflictLockKey] = row.CancelsLock ?? 0;
        fact.Metadata[PgTargetAdvice.ConflictSnapshotKey] = row.CancelsSnapshot ?? 0;
        fact.Metadata[PgTargetAdvice.ConflictBufferpinKey] = row.CancelsBufferpin ?? 0;
        fact.Metadata[PgTargetAdvice.ConflictDeadlockKey] = row.CancelsDeadlock ?? 0;
        fact.Metadata[PgTargetAdvice.ConflictLogicalSlotKey] = row.CancelsLogicalSlot ?? 0;
        fact.Metadata[PgTargetAdvice.ConflictWindowHoursKey] = Math.Round(windowHours, 1);
        if (hotStandbyFeedback is { } feedback) fact.Metadata[PgTargetAdvice.HotStandbyFeedbackKey] = feedback;
        if (maxStandbyStreamingDelayMs is { } streaming) fact.Metadata[PgTargetAdvice.MaxStandbyStreamingDelayMsKey] = streaming;
        if (maxStandbyArchiveDelayMs is { } archive) fact.Metadata[PgTargetAdvice.MaxStandbyArchiveDelayMsKey] = archive;
        return fact;
    }

    /// <summary>One stored <c>pg_settings</c> value as a number: <c>on</c> and <c>off</c> as 1 and 0, the rest as the integer the snapshot holds, <c>null</c> when absent or not a number.</summary>
    public static double? SettingNumber(string? setting) => setting?.Trim() switch
    {
        null or "" => null,
        var text when string.Equals(text, "on", StringComparison.OrdinalIgnoreCase) || text == "true" => 1,
        var text when string.Equals(text, "off", StringComparison.OrdinalIgnoreCase) || text == "false" => 0,
        var text when double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var number) => number,
        _ => null,
    };
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12188: <c>PG_STANDBY_CONFLICTS</c>. Reads the standby's cancels through <see cref="DarlingPgStandbyStatsReader"/>
    /// (<c>get_pg_standby_stats</c>) and the three settings its advice names from the newest config snapshot. A primary, an Aurora
    /// target and a standby with no cancels emit nothing.
    /// </summary>
    private async Task ReadStandbyConflictsFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var row = await DarlingPgStandbyStatsReader.GetPgStandbyStatsAsync(
                _postgres, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd, context.CancellationToken);
            if (row is null) return;

            var total = (row.CancelsTablespace ?? 0) + (row.CancelsLock ?? 0) + (row.CancelsSnapshot ?? 0)
                + (row.CancelsBufferpin ?? 0) + (row.CancelsDeadlock ?? 0) + (row.CancelsLogicalSlot ?? 0);
            if (total < StandbyConflictsFinding.MinCancels) return;

            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            var (_, settings) = await ReadNamedSettingsAsync(
                connection, context, ["hot_standby_feedback", "max_standby_streaming_delay", "max_standby_archive_delay"]);

            double? Setting(string name) => settings.TryGetValue(name, out var value) ? StandbyConflictsFinding.SettingNumber(value) : null;
            var fact = StandbyConflictsFinding.ToFact(
                row, context.ServerId, (context.TimeRangeEnd - context.TimeRangeStart).TotalHours,
                Setting("hot_standby_feedback"), Setting("max_standby_streaming_delay"), Setting("max_standby_archive_delay"));
            if (fact is not null) facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// The named settings from the newest server-wide <c>pg_server_config</c> snapshot at or before the window end, bounded below as
    /// the other config reads are (#3928), with the unbounded fallback only when the bound found no snapshot.
    /// <c>AnySnapshot</c> is false when none was found, so "no snapshot stored" differs from "a snapshot without the setting". An
    /// unset setting's value is the empty string.
    /// </summary>
    private async Task<(bool AnySnapshot, Dictionary<string, string?> Settings)> ReadNamedSettingsAsync(
        NpgsqlConnection connection, AnalysisContext context, string[] names)
    {
        var settings = new Dictionary<string, string?>(StringComparer.Ordinal);
        foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
        {
            using var cmd = new NpgsqlCommand(PgTargetNamedSettingsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(lowerBound);
            cmd.Parameters.AddWithValue(names);

            var anySnapshot = false;
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                /* The MAX() CTE always yields a row: its time is NULL when the bound held no snapshot, and only then does the unbounded pass run. */
                anySnapshot = !reader.IsDBNull(2);
                if (reader.IsDBNull(0))
                    continue;
                settings[reader.GetString(0)] = reader.IsDBNull(1) ? null : reader.GetString(1);
            }

            if (anySnapshot)
                return (true, settings);
        }

        return (false, settings);
    }

    /// <summary>
    /// #12188: the named settings in $4 from the newest server-wide <c>pg_server_config</c> snapshot for server $1 at or before $2,
    /// bounded below by $3 as <see cref="PgTargetCapacityLimitSql"/> is (#3928). One row with NULL name and setting when the
    /// snapshot holds none of them. Column 2 is the snapshot time, NULL when the bound found no snapshot, so "a snapshot without
    /// them" differs from "no snapshot in the bound".
    /// </summary>
    public const string PgTargetNamedSettingsSql = @"
WITH snap AS (
    SELECT MAX(collection_time) AS collection_time
    FROM pg_server_config
    WHERE server_id = $1
    AND   collection_time >= $3
    AND   collection_time <= $2
)
SELECT
    c.name,
    c.setting,
    snap.collection_time
FROM snap
LEFT JOIN pg_server_config AS c
  ON  c.server_id = $1
  AND c.collection_time = snap.collection_time
  AND c.collection_time >= $3
  AND c.name = ANY($4)
  AND coalesce(c.source, '') NOT IN ('client', 'session', 'override')";
}
