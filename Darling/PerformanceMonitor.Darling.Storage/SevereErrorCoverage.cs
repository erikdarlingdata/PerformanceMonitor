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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11361: whether the Severe Error alert would page for a server now, so the Agent alerts check can count what it covers
/// (<see cref="AgentAlertStatus.Evaluate(IReadOnlyList{AgentAlertFact}, bool)"/>). The one resolver every caller uses: the Agent Alert Gaps
/// alert, the fleet card, <c>get_agent_alerts</c>, the Agent Alerts tab and the Viewer chip. It reads only the store, so the Viewer and the
/// service answer the same.
///
/// <para>A server is covered only when all of these hold, the conditions under which the engine's Severe Error check runs and pages:
/// the master alerts switch (<c>enabled</c>) and the global <c>severe_error_enabled</c> switch are both on, the server is not an Azure SQL Database (it has no system_health session), its
/// system_health collector is enabled (the alert reads what that collector stores), and no mute rule matches the Severe Error alert for it.
/// The engine's own "suppressed" input is always false in Darling, so there is nothing to read for it.</para>
///
/// <para>Any matching mute rule removes coverage, even a narrow one: a rule limited to one database is read as if it named every database.
/// Showing the gap is the safe side. The rule is judged by <see cref="MuteRule.MatchesAt"/>, the matcher the engine uses.</para>
/// </summary>
public static class SevereErrorCoverage
{
    /// <summary>The collector the Severe Error alert reads.</summary>
    public const string CollectorName = "system_health_events";

    /// <summary>The metric name a mute rule must name (or leave open) to mute the Severe Error alert.</summary>
    public const string MetricName = AlertEngine.SevereErrorMetric;

    /// <summary>
    /// The two switches the engine checks before the Severe Error alert can page: the master alerts switch (<c>enabled</c>, which
    /// <c>AlertEngine.EvaluateServerAsync</c> checks before any alert) and the alert's own <c>severe_error_enabled</c>. A store older than
    /// V328 has no second column, which reads as off.
    /// </summary>
    public const string SwitchSql = "SELECT enabled AND severe_error_enabled FROM config.config_alert_settings WHERE id = 1";

    /// <summary>
    /// The servers that can be covered before mutes: not Azure SQL Database (edition 5) and with the system_health collector enabled, by the
    /// same layering the scheduler uses (the server's own row, then the fleet row, then the shipped default). $1 is one server id, or NULL
    /// for every server.
    /// </summary>
    public static readonly string CandidateServersSql = $@"
SELECT s.server_id, COALESCE(s.display_name, s.server_name)
FROM servers AS s
WHERE ($1::int IS NULL OR s.server_id = $1)
AND   s.sql_engine_edition IS DISTINCT FROM 5
AND   COALESCE(
          (SELECT cs.enabled FROM config.config_collector_schedules AS cs WHERE cs.collector_name = '{CollectorName}' AND cs.server_id = s.server_id),
          (SELECT cs.enabled FROM config.config_collector_schedules AS cs WHERE cs.collector_name = '{CollectorName}' AND cs.server_id IS NULL),
          {(CollectorScheduleDefaults.All[CollectorName].DefaultEnabled ? "TRUE" : "FALSE")})";

    /// <summary>The enabled rules that can reach the Severe Error alert: no metric, or its metric. The matcher decides the rest. $1 is the metric name.</summary>
    public const string MuteRulesSql = @"
SELECT " + MuteRuleRows.Columns + @"
FROM config_mute_rules
WHERE enabled AND (metric_name IS NULL OR lower(metric_name) = lower($1))";

    /// <summary>The ids of the servers the Severe Error alert covers now, among <paramref name="serverId"/> or, when null, every server.</summary>
    public static async Task<IReadOnlySet<int>> ReadCoveredServerIdsAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, int? serverId = null,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var covered = new HashSet<int>();
        if (!await ReadSwitchAsync(postgres, commandTimeoutSeconds, cancellationToken))
        {
            return covered;
        }

        var candidates = new List<(int ServerId, string Name)>();
        await using (var command = postgres.CreateCommand(CandidateServersSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int?> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                candidates.Add((reader.GetInt32(0), reader.IsDBNull(1) ? "" : reader.GetString(1)));
            }
        }

        if (candidates.Count == 0)
        {
            return covered;
        }

        var rules = await ReadMuteRulesAsync(postgres, commandTimeoutSeconds, cancellationToken);
        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc);
        foreach (var (id, name) in candidates)
        {
            var context = new AlertMuteContext { ServerName = name, ServerId = id, MetricName = MetricName };
            if (!rules.Exists(rule => rule.MatchesAt(context, now)))
            {
                covered.Add(id);
            }
        }

        return covered;
    }

    /// <summary>Whether the Severe Error alert covers <paramref name="serverId"/> now.</summary>
    public static async Task<bool> IsCoveredAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default) =>
        (await ReadCoveredServerIdsAsync(postgres, nowUtc, serverId, commandTimeoutSeconds, cancellationToken)).Contains(serverId);

    private static async Task<bool> ReadSwitchAsync(NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(SwitchSql);
            command.CommandTimeout = commandTimeoutSeconds;
            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedColumn)
        {
            // A Viewer on a store older than V328 has no switch, so the alert does not exist there.
            return false;
        }
    }

    private static async Task<List<MuteRule>> ReadMuteRulesAsync(NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var rules = new List<MuteRule>();
        await using var command = postgres.CreateCommand(MuteRulesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(MetricName);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var rule = MuteRuleRows.Read(reader);
            // The alert carries a database only when every error of a number is in one, so a database-scoped rule mutes some of its pages.
            // Any such rule removes coverage (#11361), so the pattern is dropped before the matcher judges the rest.
            rule.DatabasePattern = null;
            rules.Add(rule);
        }

        return rules;
    }
}
