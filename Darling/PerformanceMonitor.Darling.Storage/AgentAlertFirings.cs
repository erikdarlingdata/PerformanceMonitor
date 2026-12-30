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
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What one Agent alert is matched on from capture to capture. The server name is the stored one, so an edited host starts again.</summary>
public readonly record struct AgentAlertIdentity(string ServerName, int AlertId, string? AlertName);

/// <summary>
/// One Agent alert in one stored capture (#14043). <paramref name="EarlierCount"/> and <paramref name="EarlierReset"/> are the newest stored count
/// at or before the start of the read, null when there is none. <paramref name="Alert"/> is null for a capture of an instance with no alert.
/// </summary>
public sealed record AgentAlertCount(
    DateTime CapturedAt, AgentAlertIdentity? Alert, bool? Enabled, int? MessageId, int? Severity, string? PerformanceCondition,
    DateTime? LastOccurrence, int? OccurrenceCount, DateTime? CountReset, int? EarlierCount, DateTime? EarlierReset);

/// <summary>The new firings of one Agent alert over the captures read (#14043).</summary>
/// <param name="Newest">The newest capture whose count rose.</param>
/// <param name="Firings">How much the count rose over those captures.</param>
/// <param name="AtLeast">The count was reset between two of them, so firings before the reset are not in it.</param>
public sealed record AgentAlertFiring(AgentAlertIdentity Alert, AgentAlertCount Newest, long Firings, bool AtLeast);

/// <summary>
/// #14043: which Agent alerts fired since the last capture judged, from the counts in <c>collect.agent_alerts</c>. Unlike
/// <see cref="AgentAlertStatus.Fired"/>, a lower count is a new starting point and never a firing.
/// </summary>
public static class AgentAlertFirings
{
    /// <summary>
    /// Every capture after $2 up to $3 for server $1, oldest first, each alert beside its newest count at or before $2. That count may be of any
    /// age, so a missed capture or a service stop compares with the last one stored.
    /// </summary>
    public const string ReadSql = @"
SELECT n.collection_time, n.server_name, n.alert_id, n.alert_name, n.enabled, n.message_id, n.severity, n.performance_condition,
       n.last_occurrence, n.occurrence_count, n.count_reset, e.occurrence_count, e.count_reset
FROM collect.agent_alerts AS n
LEFT JOIN LATERAL (
    SELECT p.occurrence_count, p.count_reset
    FROM collect.agent_alerts AS p
    WHERE p.server_id = $1
    AND   p.collection_time <= $2
    AND   p.server_name = n.server_name
    AND   p.alert_id = n.alert_id
    AND   p.alert_name IS NOT DISTINCT FROM n.alert_name
    AND   p.occurrence_count IS NOT NULL
    ORDER BY p.collection_time DESC
    LIMIT 1
) AS e ON TRUE
WHERE n.server_id = $1
AND   n.collection_time > $2
AND   n.collection_time <= $3
ORDER BY n.collection_time, n.alert_id";

    /// <summary>The newest capture stored for server $1 after $2 up to $3. The lower bound keeps a server with no rows from probing every chunk.</summary>
    public const string NewestCaptureSql =
        "SELECT MAX(collection_time) FROM collect.agent_alerts WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3";

    /// <summary>Whether an alert counts as switched on. An unknown flag does, for the alert and for <see cref="AgentAlertStatus"/> alike.</summary>
    public static bool IsOn(bool? enabled) => enabled != false;

    /// <summary>
    /// The alerts whose count rose over <paramref name="captures"/> (oldest first). A rise counts only when the alert is on in the capture that
    /// shows it. An alert with no earlier count, or a lower one, starts again from the count it has.
    /// </summary>
    /// <param name="announcedThrough">The capture up to which an alert's firings were already sent, or null.</param>
    public static IReadOnlyList<AgentAlertFiring> Judge(
        IReadOnlyList<AgentAlertCount> captures, Func<AgentAlertIdentity, DateTime?> announcedThrough)
    {
        ArgumentNullException.ThrowIfNull(captures);
        ArgumentNullException.ThrowIfNull(announcedThrough);
        var previous = new Dictionary<AgentAlertIdentity, (int Count, DateTime? Reset)>();
        var fired = new Dictionary<AgentAlertIdentity, AgentAlertFiring>();
        foreach (var row in captures)
        {
            if (row.Alert is not { } alert || row.OccurrenceCount is not int count)
            {
                continue;
            }

            if (!previous.TryGetValue(alert, out var before))
            {
                before = (row.EarlierCount ?? count, row.EarlierCount is null ? row.CountReset : row.EarlierReset);
            }

            previous[alert] = (count, row.CountReset);
            if (count <= before.Count || !IsOn(row.Enabled) || row.CapturedAt <= announcedThrough(alert))
            {
                continue;
            }

            var sofar = fired.GetValueOrDefault(alert);
            fired[alert] = new AgentAlertFiring(
                alert, row, (sofar?.Firings ?? 0) + count - before.Count, (sofar?.AtLeast ?? false) || row.CountReset != before.Reset);
        }

        return [.. fired.Values];
    }

    /// <summary>The captures of one server after <paramref name="after"/>, for <see cref="Judge"/>.</summary>
    public static async Task<IReadOnlyList<AgentAlertCount>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime after, DateTime until, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(ReadSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Unspecified(after));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Unspecified(until));
        var rows = new List<AgentAlertCount>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        int? Int(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
        string? Text(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
        DateTime? Time(int i) => reader.IsDBNull(i) ? null : reader.GetDateTime(i);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new AgentAlertCount(
                reader.GetDateTime(0), Int(2) is int id ? new AgentAlertIdentity(reader.GetString(1), id, Text(3)) : null,
                reader.IsDBNull(4) ? null : reader.GetBoolean(4), Int(5), Int(6), Text(7), Time(8), Int(9), Time(10), Int(11), Time(12)));
        }

        return rows;
    }

    /// <summary>The time of the server's newest capture after <paramref name="after"/> up to <paramref name="until"/>, or null when it has none.</summary>
    public static async Task<DateTime?> ReadNewestCaptureAsync(
        NpgsqlDataSource postgres, int serverId, DateTime after, DateTime until, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(NewestCaptureSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Unspecified(after));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Unspecified(until));
        return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
