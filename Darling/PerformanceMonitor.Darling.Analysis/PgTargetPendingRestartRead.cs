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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12094: the decision behind <see cref="PgTargetFactKeys.PendingRestart"/>. Every server-wide setting the newest config snapshot marks
/// <c>pending_restart</c> becomes one entry, with the value the server is running now.
/// </summary>
public static class PgPendingRestartFinding
{
    /// <summary>The most settings the fact's <c>ObjectName</c> lists, the rest counted.</summary>
    public const int ListedSettings = 8;

    /// <summary>One setting waiting for a restart and the value the server runs now (<c>pg_settings.setting</c>, in <paramref name="Unit"/> when it has one).</summary>
    public sealed record Pending(string Name, string? Running, string? Unit);

    /// <summary>The fact for <paramref name="pending"/>, or null when none are pending. Value is the count, the list rides in <c>ObjectName</c>.</summary>
    public static Fact? ToFact(IReadOnlyList<Pending> pending, int serverId)
    {
        ArgumentNullException.ThrowIfNull(pending);
        if (pending.Count == 0)
            return null;

        var ordered = pending.OrderBy(p => p.Name, StringComparer.Ordinal).ToList();
        var parts = ordered.Take(ListedSettings)
            .Select(p => p.Running is null ? p.Name : $"{p.Name} running {p.Running}{(string.IsNullOrEmpty(p.Unit) ? string.Empty : p.Unit)}")
            .ToList();
        if (ordered.Count > ListedSettings)
            parts.Add($"and {(ordered.Count - ListedSettings).ToString(CultureInfo.InvariantCulture)} more");

        return new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.PendingRestart,
            Value = ordered.Count,
            ServerId = serverId,
            ObjectName = string.Join(", ", parts),
        };
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12094: <c>CONFIG_PG_PENDING_RESTART</c>. Reads the settings the newest <c>pg_server_config</c> snapshot at or before the window's end marks
    /// <c>pending_restart</c>, through the same lower bounds and server-wide filter the config facts use. No snapshot, or none pending, emits nothing.
    /// </summary>
    private async Task ReadPendingRestartFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var pending = new List<PgPendingRestartFinding.Pending>();
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
            {
                var anySnapshot = false;
                using var cmd = new NpgsqlCommand(PgTargetPendingRestartSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                cmd.Parameters.AddWithValue(lowerBound);

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    anySnapshot = true;
                    if (reader.IsDBNull(0))
                        continue;
                    pending.Add(new PgPendingRestartFinding.Pending(
                        reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
                }

                if (anySnapshot)
                    break;
            }

            if (PgPendingRestartFinding.ToFact(pending, context.ServerId) is { } fact)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// #12094: the settings marked pending a restart in the newest server-wide snapshot at or before $2, bounded below by $3 as
    /// <see cref="PgTargetConfigSnapshotSql"/> is (#3928). It returns one all-NULL row when the snapshot has no pending setting, so the caller
    /// can tell "a snapshot with nothing pending" from "no snapshot in the bound" and skip the unbounded fallback only for the first.
    /// </summary>
    public const string PgTargetPendingRestartSql = @"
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
    c.unit
FROM snap
LEFT JOIN pg_server_config AS c
  ON  c.server_id = $1
  AND c.collection_time = snap.collection_time
  AND c.collection_time >= $3
  AND coalesce(c.pending_restart, false)
  AND coalesce(c.source, '') NOT IN ('client', 'session', 'override')
  AND c.database_name IS NULL
  AND c.role_name IS NULL
WHERE snap.collection_time IS NOT NULL";
}
