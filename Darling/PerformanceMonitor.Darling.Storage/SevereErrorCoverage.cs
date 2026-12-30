/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What Darling's own alerts report on a server now, so the Agent alerts check does not call it a gap (#11361, #14043).</summary>
/// <param name="SevereErrors">The sources the Severe Error alert pages from.</param>
/// <param name="FiredAlert">The Agent Alert Fired alert reports the firings of the server's enabled Agent alerts.</param>
public readonly record struct AgentAlertCoverage(SevereErrorSources SevereErrors, bool FiredAlert);

/// <summary>
/// #11361: which severe errors the Severe Error alert would page on for a server now, for the Agent alerts check
/// (<see cref="AgentAlertStatus.Evaluate(IReadOnlyList{AgentAlertFact}, SevereErrorSources)"/>). The one resolver shared by the Agent Alert Gaps alert,
/// fleet card, <c>get_agent_alerts</c>, Agent Alerts tab and Viewer chip. Reads only the store, so Viewer and service agree.
/// <para>Covered only when <c>enabled</c> and <c>severe_error_enabled</c> are both on, the server is not Azure SQL Database (no
/// system_health and no default trace) and no mute rule matches. Each source then counts by its own collector: system_health while that
/// collector is enabled, the default trace (#14009) while its collector is enabled and its newest success in the last day did not find the
/// trace off. Darling's engine "suppressed" input is always false.</para>
/// <para>Any matching mute rule (<see cref="MuteRule.MatchesAt"/>) removes coverage, even a database-limited one: showing the gap is the
/// safe side.</para>
/// <para>#14043: the same resolver answers for the Agent Alert Fired alert, which needs its own switch, an enabled server and a running
/// <c>agent_alerts</c> collector. It never names a database, so a database-limited mute rule leaves it covered.</para>
/// </summary>
public static class SevereErrorCoverage
{
    /// <summary>The collector behind <see cref="SevereErrorSources.SystemHealth"/>.</summary>
    public const string SystemHealthCollectorName = "system_health_events";

    /// <summary>The collector behind <see cref="SevereErrorSources.DefaultTrace"/>.</summary>
    public const string DefaultTraceCollectorName = "default_trace_events";

    /// <summary>The collector whose counts the Agent Alert Fired alert compares (#14043).</summary>
    public const string AgentAlertsCollectorName = "agent_alerts";

    /// <summary>The Agent Alert Fired alert's metric name (#14043).</summary>
    public const string FiredMetricName = "Agent Alert Fired";

    /// <summary>The metric name a mute rule must name (or leave open) to mute the Severe Error alert.</summary>
    public const string MetricName = AlertEngine.SevereErrorMetric;

    /// <summary>
    /// The two switches the engine checks before the Severe Error alert can page: the master alerts switch (<c>enabled</c>, checked
    /// by <c>AlertEngine.EvaluateServerAsync</c> before any alert) and <c>severe_error_enabled</c>. A store older than V328 has no
    /// second column, which reads as off.
    /// </summary>
    public const string SwitchSql = "SELECT enabled AND severe_error_enabled FROM config.config_alert_settings WHERE id = 1";

    /// <summary><see cref="SwitchSql"/>'s answer, then the same for the Agent Alert Fired alert (#14043).</summary>
    public const string SwitchesSql =
        "SELECT enabled AND severe_error_enabled, enabled AND " + AgentAlertFiredSwitch.Column + " FROM config.config_alert_settings WHERE id = 1";

    /// <summary>
    /// The servers that can be covered before mutes, not Azure SQL Database (edition 5): whether system_health is collected, whether the
    /// default trace is collected and had a success in the day before $2, and that run's note. $1 is one server id, or NULL for all. $2 is now.
    /// The newest success, not the newest run, so one failed run or a restart does not make the gap come and go. Last, whether the Agent alerts
    /// are collected: not on Managed Instance (edition 8), Amazon RDS or PostgreSQL.
    /// </summary>
    public static readonly string CandidateServersSql = $@"
SELECT s.server_id, COALESCE(s.display_name, s.server_name),
       {EnabledSql(SystemHealthCollectorName)} AS system_health_collected,
       {EnabledSql(DefaultTraceCollectorName)} AND run.collection_time IS NOT NULL AS default_trace_collected,
       run.error_message,
       {EnabledSql(AgentAlertsCollectorName)} AND s.is_enabled AND s.sql_engine_edition IS DISTINCT FROM 8
           AND s.is_aws_rds IS NOT TRUE AS agent_alerts_collected,
       s.engine_kind
FROM servers AS s
LEFT JOIN LATERAL (
    SELECT cl.collection_time, cl.error_message
    FROM collection_log AS cl
    WHERE cl.server_id = s.server_id
    AND   cl.collector_name = '{DefaultTraceCollectorName}'
    AND   cl.status = '{CollectorRuntimePrecondition.CollectorSuccessStatus}'
    AND   cl.collection_time > $2::timestamp - INTERVAL '1 day'
    AND   cl.collection_time <= $2::timestamp
    ORDER BY cl.collection_time DESC
    LIMIT 1
) AS run ON TRUE
WHERE ($1::int IS NULL OR s.server_id = $1)
AND   s.sql_engine_edition IS DISTINCT FROM 5";

    /// <summary>Whether a collector is enabled for server <c>s</c>, by the scheduler's layering: the server's own row, the fleet row, the shipped default.</summary>
    private static string EnabledSql(string collectorName) => $@"COALESCE(
          (SELECT cs.enabled FROM config.config_collector_schedules AS cs WHERE cs.collector_name = '{collectorName}' AND cs.server_id = s.server_id),
          (SELECT cs.enabled FROM config.config_collector_schedules AS cs WHERE cs.collector_name = '{collectorName}' AND cs.server_id IS NULL),
          {(CollectorScheduleDefaults.All[collectorName].DefaultEnabled ? "TRUE" : "FALSE")})";

    /// <summary>The enabled rules that can reach one alert: no metric, or its metric. The matcher decides the rest. $1 is the metric name.</summary>
    public const string MuteRulesSql = @"
SELECT " + MuteRuleRows.Columns + @"
FROM config_mute_rules
WHERE enabled AND (metric_name IS NULL OR lower(metric_name) = lower($1))";

    /// <summary>The Severe Error sources that cover each server now, for <paramref name="serverId"/> or, when null, every server. A server not covered is absent.</summary>
    public static async Task<IReadOnlyDictionary<int, SevereErrorSources>> ReadCoverageAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, int? serverId = null,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default) =>
        (await ReadAgentAlertCoverageAsync(postgres, nowUtc, serverId, commandTimeoutSeconds, cancellationToken))
            .Where(c => c.Value.SevereErrors != SevereErrorSources.None)
            .ToDictionary(c => c.Key, c => c.Value.SevereErrors);

    /// <summary>What covers each server now (#14043), for <paramref name="serverId"/> or, when null, every server. A server not covered is absent.</summary>
    public static async Task<IReadOnlyDictionary<int, AgentAlertCoverage>> ReadAgentAlertCoverageAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, int? serverId = null,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var covered = new Dictionary<int, AgentAlertCoverage>();
        var (severeErrorOn, firedOn) = await ReadSwitchesAsync(postgres, commandTimeoutSeconds, cancellationToken);
        if (!severeErrorOn && !firedOn)
        {
            return covered;
        }

        var candidates = new List<(int ServerId, string Name, AgentAlertCoverage Coverage)>();
        await using (var command = postgres.CreateCommand(CandidateServersSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int?> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified) });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var sources = reader.GetBoolean(2) ? SevereErrorSources.SystemHealth : SevereErrorSources.None;
                if (reader.GetBoolean(3) && !DefaultTraceOffNote.TryParse(reader.IsDBNull(4) ? null : reader.GetString(4)))
                {
                    sources |= SevereErrorSources.DefaultTrace;
                }

                var coverage = new AgentAlertCoverage(severeErrorOn ? sources : SevereErrorSources.None,
                    firedOn && reader.GetBoolean(5) && !MonitoredEngineKind.IsPostgres(reader.IsDBNull(6) ? null : reader.GetString(6)));
                if (coverage != default)
                {
                    candidates.Add((reader.GetInt32(0), reader.IsDBNull(1) ? "" : reader.GetString(1), coverage));
                }
            }
        }

        if (candidates.Count == 0)
        {
            return covered;
        }

        var severeErrorRules = severeErrorOn ? await ReadMuteRulesAsync(postgres, MetricName, commandTimeoutSeconds, cancellationToken) : [];
        foreach (var rule in severeErrorRules)
        {
            // The alert carries a database only when every error of a number is in one, so a database-scoped rule mutes some of its pages.
            // Any such rule removes coverage (#11361), so the pattern is dropped before the matcher judges the rest.
            rule.DatabasePattern = null;
        }

        var firedRules = firedOn ? await ReadMuteRulesAsync(postgres, FiredMetricName, commandTimeoutSeconds, cancellationToken) : [];
        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc);
        foreach (var (id, name, coverage) in candidates)
        {
            bool Muted(List<MuteRule> rules, string metric)
            {
                var context = new AlertMuteContext { ServerName = name, ServerId = id, MetricName = metric };
                return rules.Exists(rule => rule.MatchesAt(context, now));
            }

            var left = new AgentAlertCoverage(
                Muted(severeErrorRules, MetricName) ? SevereErrorSources.None : coverage.SevereErrors,
                coverage.FiredAlert && !Muted(firedRules, FiredMetricName));
            if (left != default)
            {
                covered.Add(id, left);
            }
        }

        return covered;
    }

    /// <summary>What covers <paramref name="serverId"/> now (#14043).</summary>
    public static async Task<AgentAlertCoverage> ReadAgentAlertCoverageForServerAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default) =>
        (await ReadAgentAlertCoverageAsync(postgres, nowUtc, serverId, commandTimeoutSeconds, cancellationToken)).GetValueOrDefault(serverId);

    /// <summary>The sources that cover <paramref name="serverId"/> now.</summary>
    public static async Task<SevereErrorSources> ReadSourcesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default) =>
        (await ReadCoverageAsync(postgres, nowUtc, serverId, commandTimeoutSeconds, cancellationToken)).GetValueOrDefault(serverId);

    private static async Task<(bool SevereError, bool Fired)> ReadSwitchesAsync(NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(SwitchesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await reader.ReadAsync(cancellationToken) ? (reader.GetBoolean(0), reader.GetBoolean(1)) : (false, false);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedColumn)
        {
            // A Viewer on a store older than V422 has no Agent Alert Fired alert, and its Severe Error alert still covers.
            return (await ReadSwitchAsync(postgres, commandTimeoutSeconds, cancellationToken), false);
        }
    }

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

    private static async Task<List<MuteRule>> ReadMuteRulesAsync(NpgsqlDataSource postgres, string metricName, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var rules = new List<MuteRule>();
        await using var command = postgres.CreateCommand(MuteRulesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(metricName);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rules.Add(MuteRuleRows.Read(reader));
        }

        return rules;
    }
}
