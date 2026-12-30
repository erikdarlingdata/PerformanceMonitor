/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The alert on a missing, stopped or changed agent activity session (#14086). The collector compares the session on the server and stores
/// what it found. The announcement is stamped in the store as the agent identity alerts do it. It has no switch: it needs a marked login.
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    internal const string AgentActivityStoppedMetric = "Agent Activity Capture Stopped";
    internal const string AgentActivityReadName = "agent-activity self-alert";

    /// <summary>How often a session that Darling cannot repair is repeated.</summary>
    internal static readonly TimeSpan AgentActivityRepeat = TimeSpan.FromDays(1);

    private const string AgentActivityMark = "activity";

    private readonly ConcurrentDictionary<string, DateTime> _lastAgentActivityPass = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastAgentActivityStopped = new();

    internal async Task CheckAgentActivityAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        var key = Key(serverId);
        var now = _utcNow();
        if (!_settings.AlertsEnabled || IsStaleSweep(serverId, sweepGeneration)
            || (_lastAgentActivityPass.TryGetValue(key, out var last) && now - last < s_agentPassInterval && now >= last))
        {
            return;
        }

        _lastAgentActivityPass[key] = now;
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        var (finding, announced) = await ReadAgentActivityFindingAsync(connection, serverId, cancellationToken);
        if (finding is null
            || (announced is { } at && finding.FoundUtc <= at && !(finding.IsStanding && now - at >= AgentActivityRepeat)))
        {
            return;
        }

        var text = $"{finding.Text} Found at {finding.FoundUtc:yyyy-MM-dd HH:mm} UTC."
            + (finding.IsStanding ? string.Empty : " Darling repaired it. Statements that ran in between are not recorded.");
        if (await FireAgentAlertAsync(
            AgentActivityStoppedMetric, _lastAgentActivityStopped, key, serverName,
            [new(finding.IsStanding ? "The session is still not in line" : "The session was repaired", text)],
            "The session runs as Darling created it", AlertSeverityLevel.Critical, "capture problem", now, cancellationToken))
        {
            await StampAgentMarksAsync(connection, serverId, [AgentActivityMark], now, cancellationToken);
        }
    }

    /// <summary>The stored finding and when it was last announced. No finding on a server with no marked login.</summary>
    private static async Task<(AgentActivityFinding? Finding, DateTime? Announced)> ReadAgentActivityFindingAsync(
        NpgsqlConnection connection, int serverId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(@"
SELECT cs.state_value, am.alerted_at
FROM collect.collector_state AS cs
LEFT JOIN collect.agent_alert_marks AS am
  ON  am.server_id = cs.server_id
  AND am.mark_key = $4
WHERE cs.server_id = $1
AND   cs.collector_name = $2
AND   cs.state_key = $3
AND   EXISTS
      (
          SELECT 1
          FROM config.agent_identities AS ai
          WHERE ai.kind = $5
          AND   (ai.server_id = $1 OR ai.server_id IS NULL)
      )", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(AgentActivityCollector.Instance.Name);
        command.Parameters.AddWithValue(AgentActivityCollector.FindingStateKey);
        command.Parameters.AddWithValue(AgentActivityMark);
        command.Parameters.AddWithValue(AgentIdentity.Login);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? (AgentActivityFinding.Parse(reader.GetString(0)), reader.IsDBNull(1) ? null : reader.GetDateTime(1))
            : (null, null);
    }
}
