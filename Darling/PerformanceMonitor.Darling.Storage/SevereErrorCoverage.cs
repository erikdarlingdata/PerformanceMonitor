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
/// the global <c>severe_error_enabled</c> switch is on, the server is not an Azure SQL Database (it has no system_health session), its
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

    /// <summary>The switch. A store older than V328 has no column, which reads as off.</summary>
    public const string SwitchSql = "SELECT severe_error_enabled FROM config.config_alert_settings WHERE id = 1";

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
SELECT id, enabled, created_at_utc, expires_at_utc, reason, server_name, metric_name, database_pattern,
       query_text_pattern, wait_type_pattern, job_name_pattern, server_id, client_app_pattern, external_source, starts_at_utc,
       recur_days, recur_start_time, recur_end_time, recur_time_zone, action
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
            rules.Add(new MuteRule
            {
                Id = reader.GetString(0),
                Enabled = reader.GetBoolean(1),
                CreatedAtUtc = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
                ExpiresAtUtc = reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
                Reason = reader.IsDBNull(4) ? null : reader.GetString(4),
                ServerName = reader.IsDBNull(5) ? null : reader.GetString(5),
                MetricName = reader.IsDBNull(6) ? null : reader.GetString(6),
                // The alert carries a database only when every error of a number is in one, so a database-scoped rule mutes some of its pages.
                // Any such rule removes coverage (#11361), so the pattern is dropped before the matcher judges the rest.
                DatabasePattern = null,
                QueryTextPattern = reader.IsDBNull(8) ? null : reader.GetString(8),
                WaitTypePattern = reader.IsDBNull(9) ? null : reader.GetString(9),
                JobNamePattern = reader.IsDBNull(10) ? null : reader.GetString(10),
                ServerId = reader.IsDBNull(11) ? null : reader.GetInt32(11),
                ClientAppPattern = reader.IsDBNull(12) ? null : reader.GetString(12),
                ExternalSource = reader.IsDBNull(13) ? null : reader.GetString(13),
                StartsAtUtc = reader.IsDBNull(14) ? null : DateTime.SpecifyKind(reader.GetDateTime(14), DateTimeKind.Utc),
                RecurDays = reader.IsDBNull(15) ? null : reader.GetInt16(15),
                RecurStartTime = reader.IsDBNull(16) ? null : reader.GetFieldValue<TimeOnly>(16),
                RecurEndTime = reader.IsDBNull(17) ? null : reader.GetFieldValue<TimeOnly>(17),
                RecurTimeZone = reader.IsDBNull(18) ? null : reader.GetString(18),
                Action = MuteRuleActions.Normalize(reader.GetString(19)),
            });
        }

        return rules;
    }
}
