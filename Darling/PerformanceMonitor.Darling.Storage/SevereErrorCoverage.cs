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
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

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
/// </summary>
public static class SevereErrorCoverage
{
    /// <summary>The collector behind <see cref="SevereErrorSources.SystemHealth"/>.</summary>
    public const string SystemHealthCollectorName = "system_health_events";

    /// <summary>The collector behind <see cref="SevereErrorSources.DefaultTrace"/>.</summary>
    public const string DefaultTraceCollectorName = "default_trace_events";

    /// <summary>The metric name a mute rule must name (or leave open) to mute the Severe Error alert.</summary>
    public const string MetricName = AlertEngine.SevereErrorMetric;

    /// <summary>
    /// The two switches the engine checks before the Severe Error alert can page: the master alerts switch (<c>enabled</c>, checked
    /// by <c>AlertEngine.EvaluateServerAsync</c> before any alert) and <c>severe_error_enabled</c>. A store older than V328 has no
    /// second column, which reads as off.
    /// </summary>
    public const string SwitchSql = "SELECT enabled AND severe_error_enabled FROM config.config_alert_settings WHERE id = 1";

    /// <summary>
    /// The servers that can be covered before mutes, not Azure SQL Database (edition 5): whether system_health is collected, whether the
    /// default trace is collected and had a success in the day before $2, and that run's note. $1 is one server id, or NULL for all. $2 is now.
    /// The newest success, not the newest run, so one failed run or a restart does not make the gap come and go.
    /// </summary>
    public static readonly string CandidateServersSql = $@"
SELECT s.server_id, COALESCE(s.display_name, s.server_name),
       {EnabledSql(SystemHealthCollectorName)} AS system_health_collected,
       {EnabledSql(DefaultTraceCollectorName)} AND run.collection_time IS NOT NULL AS default_trace_collected,
       run.error_message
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

    /// <summary>The enabled rules that can reach the Severe Error alert: no metric, or its metric. The matcher decides the rest. $1 is the metric name.</summary>
    public const string MuteRulesSql = @"
SELECT " + MuteRuleRows.Columns + @"
FROM config_mute_rules
WHERE enabled AND (metric_name IS NULL OR lower(metric_name) = lower($1))";

    /// <summary>The sources that cover each server now, for <paramref name="serverId"/> or, when null, every server. A server not covered is absent.</summary>
    public static async Task<IReadOnlyDictionary<int, SevereErrorSources>> ReadCoverageAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, int? serverId = null,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var covered = new Dictionary<int, SevereErrorSources>();
        if (!await ReadSwitchAsync(postgres, commandTimeoutSeconds, cancellationToken))
        {
            return covered;
        }

        var candidates = new List<(int ServerId, string Name, SevereErrorSources Sources)>();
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

                if (sources != SevereErrorSources.None)
                {
                    candidates.Add((reader.GetInt32(0), reader.IsDBNull(1) ? "" : reader.GetString(1), sources));
                }
            }
        }

        if (candidates.Count == 0)
        {
            return covered;
        }

        var rules = await ReadMuteRulesAsync(postgres, commandTimeoutSeconds, cancellationToken);
        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc);
        foreach (var (id, name, sources) in candidates)
        {
            var context = new AlertMuteContext { ServerName = name, ServerId = id, MetricName = MetricName };
            if (!rules.Exists(rule => rule.MatchesAt(context, now)))
            {
                covered.Add(id, sources);
            }
        }

        return covered;
    }

    /// <summary>The sources that cover <paramref name="serverId"/> now.</summary>
    public static async Task<SevereErrorSources> ReadSourcesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds, CancellationToken cancellationToken = default) =>
        (await ReadCoverageAsync(postgres, nowUtc, serverId, commandTimeoutSeconds, cancellationToken)).GetValueOrDefault(serverId);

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
