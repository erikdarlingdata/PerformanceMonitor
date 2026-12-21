/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Gets alert history from the config_alert_log table, newest first. Excludes dismissed alerts unless
    /// <paramref name="includeDismissed"/> is set.
    ///
    /// <para><b>The <c>dismissed = FALSE</c> filter is a caller's choice rather than a hidden one (#3541 A3).</b>
    /// Dismissal is the operator's acknowledgement — "I have seen this row, hide it from the grid" — and
    /// hiding it is the right default for the Alerts History tab. It is NOT a fact about whether the alert
    /// fired, and an agent reconstructing an incident through <c>get_alert_history</c> was handed a window
    /// with its acknowledged criticals silently removed, under a field that called the remainder
    /// <c>total_alerts</c>. The default stays the grid's, and the MCP tool can switch the filter off. Spelled
    /// <c>(dismissed = FALSE OR $N)</c> so the two scopes stay two statements rather than four.</para>
    ///
    /// <para>On this SKU the flag reaches only the LIVE table's dismissed rows. Alerts that have aged into the
    /// parquet archive and were dismissed there are removed by <c>v_config_alert_log</c> itself (the
    /// <c>dismissed_archive_alerts</c> sidecar the v23 schema migration added), so no read through the view can return or count them;
    /// the MCP tool's description says so.</para>
    /// </summary>
    public async Task<List<AlertHistoryRow>> GetAlertHistoryAsync(int hoursBack = 24, int limit = 500, int? serverId = null, DateTime? asOfUtc = null, bool includeDismissed = false,
        string? metricName = null, string? family = null)
    {
        /* Both edges, not just the lower one: the row cap is applied by the database, so trimming
           after the read would spend the whole LIMIT on rows newer than an as_of anchor and hand back an
           empty window that looks exactly like a quiet one. */
        var (cutoff, until) = GetTimeRange(hoursBack, null, null, asOfUtc);
        return await ReadAlertHistoryAsync(cutoff, ">", until, "<=", limit, serverId, includeDismissed, metricName, family);
    }

    /// <summary>The metric and family predicate of an alert history read (#6074), with its parameter appended when one is needed.
    /// Applied in the SQL so the row cap counts only rows of the filtered population. <paramref name="metricName"/> is an exact,
    /// case-insensitive match on the stored name; <paramref name="family"/> goes through the census
    /// (<see cref="AlertFamily.SqlFamilyPredicate"/>). Empty when neither is set. <paramref name="nextParameter"/> is the
    /// first free positional parameter number.</summary>
    private static string AlertFilterClause(string? metricName, string? family, int nextParameter, DuckDBCommand command)
    {
        var clause = string.Empty;
        if (!string.IsNullOrWhiteSpace(metricName))
        {
            clause += $"\nAND   lower(metric_name) = lower(${nextParameter})";
            command.Parameters.Add(new DuckDBParameter { Value = metricName.Trim() });
        }

        if (!string.IsNullOrWhiteSpace(family))
        {
            clause += "\nAND   " + AlertFamily.SqlFamilyPredicate("metric_name", family.Trim());
        }

        return clause;
    }

    /// <summary>
    /// <see cref="GetAlertHistoryAsync"/> over a window that may END before now (#5562), the Alert History tab's read: the rows
    /// from <paramref name="sinceUtc"/> up to but not including <paramref name="untilUtc"/>, which is <c>null</c> for a window
    /// that runs to now. The end is applied in the SQL, ahead of the row cap, so a finished range is never shown the alerts
    /// raised after its end and a busy fleet's cap is not spent on them. Dismissed alerts stay hidden. The Darling Viewer's
    /// Alert History reads the same way (<c>GetAlertHistoryWindowAsync</c>).
    /// </summary>
    public Task<List<AlertHistoryRow>> GetAlertHistoryWindowAsync(DateTime sinceUtc, DateTime? untilUtc, int? serverId = null, int limit = 500)
        => untilUtc is { } end
            ? ReadAlertHistoryAsync(sinceUtc, ">=", end, "<", limit, serverId, includeDismissed: false)
            : ReadAlertHistoryAsync(sinceUtc, ">=", DateTime.UtcNow, "<=", limit, serverId, includeDismissed: false);

    private async Task<List<AlertHistoryRow>> ReadAlertHistoryAsync(
        DateTime cutoff, string sinceOperator, DateTime until, string untilOperator, int limit, int? serverId, bool includeDismissed,
        string? metricName = null, string? family = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        if (serverId.HasValue)
        {
            command.CommandText = $@"
SELECT
    alert_time,
    server_id,
    server_name,
    metric_name,
    current_value,
    threshold_value,
    alert_sent,
    notification_type,
    send_error,
    muted,
    detail_text,
    source,
    context_json,
    dismissed
FROM v_config_alert_log
WHERE alert_time {sinceOperator} $1
AND   alert_time {untilOperator} $2
AND   server_id = $3
AND   (dismissed = FALSE OR $5)" + "{FILTER}" + @"
ORDER BY alert_time DESC
LIMIT $4";
            command.Parameters.Add(new DuckDBParameter { Value = cutoff });
            command.Parameters.Add(new DuckDBParameter { Value = until });
            command.Parameters.Add(new DuckDBParameter { Value = serverId.Value });
            command.Parameters.Add(new DuckDBParameter { Value = limit });
            command.Parameters.Add(new DuckDBParameter { Value = includeDismissed });
            command.CommandText = command.CommandText.Replace("{FILTER}", AlertFilterClause(metricName, family, 6, command), StringComparison.Ordinal);
        }
        else
        {
            command.CommandText = $@"
SELECT
    alert_time,
    server_id,
    server_name,
    metric_name,
    current_value,
    threshold_value,
    alert_sent,
    notification_type,
    send_error,
    muted,
    detail_text,
    source,
    context_json,
    dismissed
FROM v_config_alert_log
WHERE alert_time {sinceOperator} $1
AND   alert_time {untilOperator} $2
AND   (dismissed = FALSE OR $4)" + "{FILTER}" + @"
ORDER BY alert_time DESC
LIMIT $3";
            command.Parameters.Add(new DuckDBParameter { Value = cutoff });
            command.Parameters.Add(new DuckDBParameter { Value = until });
            command.Parameters.Add(new DuckDBParameter { Value = limit });
            command.Parameters.Add(new DuckDBParameter { Value = includeDismissed });
            command.CommandText = command.CommandText.Replace("{FILTER}", AlertFilterClause(metricName, family, 5, command), StringComparison.Ordinal);
        }

        var items = new List<AlertHistoryRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new AlertHistoryRow
            {
                AlertTime = reader.GetDateTime(0),
                ServerId = (int)ToInt64(reader.GetValue(1)),
                ServerName = reader.GetString(2),
                MetricName = reader.GetString(3),
                CurrentValue = Convert.ToDouble(reader.GetValue(4)),
                ThresholdValue = Convert.ToDouble(reader.GetValue(5)),
                AlertSent = reader.GetBoolean(6),
                NotificationType = reader.GetString(7),
                SendError = reader.IsDBNull(8) ? null : reader.GetString(8),
                Muted = !reader.IsDBNull(9) && reader.GetBoolean(9),
                DetailText = reader.IsDBNull(10) ? null : reader.GetString(10),
                Source = reader.IsDBNull(11) ? "live" : reader.GetString(11),
                ContextJson = reader.IsDBNull(12) ? null : reader.GetString(12),
                Dismissed = !reader.IsDBNull(13) && reader.GetBoolean(13)
            });
        }

        ApplyDisplayNames(items);
        return items;
    }

    /// <summary>
    /// The findings attached to an engine alert, one display line each, oldest first (#7084 part 4; the Viewer's
    /// <c>GetAttachedFindingsAsync</c> twin): read when the alert's detail opens, by the alert's own identity (server, metric,
    /// time) through <c>v_config_alert_log</c> so a finding that ordinary archival moved to Parquet still lists. Empty for a metric
    /// no finding attaches to, with no read. A line is the finding's time on the alert's clock, then its metric name (its story).
    /// </summary>
    public async Task<IReadOnlyList<string>> GetAttachedFindingsAsync(AlertHistoryRow alert)
    {
        var lines = new List<string>();
        if (!OpenEngineAlerts.IsAttachable(alert.MetricName)) return lines;

        var alertUtc = DateTime.SpecifyKind(alert.AlertTime, DateTimeKind.Utc);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = OpenEngineAlerts.AttachedFindingsSql("v_config_alert_log");
        command.Parameters.Add(new DuckDBParameter { Value = alert.ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(alert.AlertTime, DateTimeKind.Unspecified) });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(OpenEngineAlerts.AttachedUntil(alertUtc), DateTimeKind.Unspecified) });
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (OpenEngineAlerts.Names(
                    AlertContextSerializer.TryReadAttachedTo(reader.IsDBNull(2) ? null : reader.GetString(2)), alert.MetricName, alertUtc))
            {
                lines.Add(alert.FormatSameZone(reader.GetDateTime(0)) + "  " + reader.GetString(1));
            }
        }

        return lines;
    }

    /// <summary>
    /// #6261: the streak of each row of <paramref name="page"/>, aligned with it, from one read of the alert log for the whole
    /// page (Darling's <c>GetAlertStreaksAsync</c> twin; the rule is <see cref="InvestigationAlertStreak"/>). Muted and dismissed
    /// rows are in: they fired. The history is read through <c>v_config_alert_log</c>, so rows ordinary archival moved to Parquet
    /// still count. Null on a resolution row (a recovery is not a fire).
    /// </summary>
    public async Task<int?[]> GetAlertStreaksAsync(IReadOnlyList<AlertHistoryRow> page)
    {
        var streaks = new int?[page.Count];
        var firing = page.Where(r => !AlertMetricClassifier.IsResolution(r.MetricName)).ToList();
        if (firing.Count == 0) return streaks;

        var servers = firing.Select(r => r.ServerId).Distinct().ToList();
        var metrics = firing.Select(r => r.MetricName).Distinct(StringComparer.Ordinal).ToList();
        /* One day more than the look-back, so a fire a DST change moved an hour past it is read; DaysAgo applies the exact bound. */
        var since = firing.Min(r => r.AlertTime).AddDays(-(InvestigationAlertRecurrence.Days + 1));
        var until = firing.Max(r => r.AlertTime);

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT server_id, metric_name, alert_time
FROM v_config_alert_log
WHERE alert_time >= $1
AND   alert_time <= $2
AND   server_id IN ({string.Join(", ", servers.Select((_, i) => "$" + (i + 3).ToString(CultureInfo.InvariantCulture)))})
AND   metric_name IN ({string.Join(", ", metrics.Select((_, i) => "$" + (i + 3 + servers.Count).ToString(CultureInfo.InvariantCulture)))})";
        command.Parameters.Add(new DuckDBParameter { Value = since });
        command.Parameters.Add(new DuckDBParameter { Value = until });
        foreach (var server in servers) command.Parameters.Add(new DuckDBParameter { Value = server });
        foreach (var metric in metrics) command.Parameters.Add(new DuckDBParameter { Value = metric });

        var fires = new Dictionary<(int, string), List<DateTime>>();
        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                var key = ((int)ToInt64(reader.GetValue(0)), reader.GetString(1));
                if (!fires.TryGetValue(key, out var list)) fires[key] = list = new List<DateTime>();
                list.Add(reader.GetDateTime(2));
            }
        }

        /* Each server's own clock, so a schedule kept in its local time keeps its streak across a DST change; a server with no
           stored clock is read in UTC. */
        var zones = new Dictionary<int, TimeZoneInfo?>();
        foreach (var server in servers)
            zones[server] = (await GetServerClockAsync(server))?.AsTimeZone();

        for (var i = 0; i < page.Count; i++)
        {
            if (AlertMetricClassifier.IsResolution(page[i].MetricName)) continue;
            streaks[i] = fires.TryGetValue((page[i].ServerId, page[i].MetricName), out var list)
                ? InvestigationAlertStreak.ForAlert(page[i].AlertTime, list, zones[page[i].ServerId])
                : 0;
        }

        return streaks;
    }

    /// <summary>
    /// Maps each server id to the name the operator gave the server (its display name, else its address), from the
    /// registered servers. Analysis alerts are stored under the storage name (<c>host:database</c>) and engine alerts
    /// under the display name, so the history read uses this to show one spelling per server.
    /// </summary>
    public static Dictionary<int, string> BuildDisplayNameMap(IEnumerable<ServerConnection> servers)
    {
        var map = new Dictionary<int, string>();
        foreach (var server in servers)
        {
            var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
            map[id] = ServerManager.NameForMessage(server);
        }
        return map;
    }

    /// <summary>Supplies the server-id to display-name map the history read shows. Null shows the stored names.
    /// Set once at MainWindow init (before the MCP host starts); the MCP host is handed this same instance, so
    /// the history it serves shows the same names.</summary>
    public Func<IReadOnlyDictionary<int, string>>? DisplayNames { get; set; }

    /// <summary>
    /// Shows each row under its server's display name, found by server id, and keeps the name the row was stored with
    /// in <see cref="AlertHistoryRow.StoredServerName"/>. A server no longer registered keeps its stored name. Display
    /// only: nothing written to the alert log changes.
    /// </summary>
    private void ApplyDisplayNames(List<AlertHistoryRow> items)
    {
        var names = DisplayNames?.Invoke();
        foreach (var item in items)
        {
            item.StoredServerName = item.ServerName;
            if (names != null && names.TryGetValue(item.ServerId, out var display) && !string.IsNullOrWhiteSpace(display))
                item.ServerName = display;
        }
    }

    /// <summary>#12401: the newest alert time per metric name, one read for every name at once, over the live table and the archive
    /// (<c>v_config_alert_log</c>). The router compares a route's match to an alert's metric without regard to case, so both sides
    /// are lower-cased and the result is keyed without regard to case. A name no retained alert carries is absent.</summary>
    public async Task<IReadOnlyDictionary<string, DateTime>> GetAlertMetricLastSeenAsync(IReadOnlyCollection<string> metricNames)
    {
        var seen = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
        if (metricNames.Count == 0)
            return seen;

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var placeholders = new List<string>();
        foreach (var name in metricNames)
        {
            placeholders.Add("$" + (placeholders.Count + 1).ToString(CultureInfo.InvariantCulture));
            command.Parameters.Add(new DuckDBParameter { Value = name.ToLowerInvariant() });
        }

        command.CommandText = @"
SELECT lower(metric_name), MAX(alert_time)
FROM v_config_alert_log
WHERE lower(metric_name) IN (" + string.Join(", ", placeholders) + @")
GROUP BY lower(metric_name)";
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
            seen[reader.GetString(0)] = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);

        return seen;
    }

    /// <summary>
    /// How many dismissed rows the window (and optional server scope) holds — the rows the default
    /// <see cref="GetAlertHistoryAsync"/> hides. The count is what turns "dismissed rows are excluded" from a
    /// disclaimer into a measurement: zero means the filter hid nothing. Reads the same view as the history
    /// read, so it counts exactly the rows that read COULD have returned with the filter off — which on this
    /// SKU excludes archived-and-dismissed rows the view has already removed.
    /// </summary>
    public async Task<long> CountDismissedAlertsAsync(int hoursBack, int? serverId, DateTime? asOfUtc, string? metricName = null, string? family = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (cutoff, until) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var serverClause = serverId.HasValue ? "\nAND   server_id = $3" : string.Empty;

        /* CAST to BIGINT: DuckDB's COUNT(*) is already BIGINT, but the cast is written so a HUGEINT can never
           arrive here as System.Numerics.BigInteger, which Convert.ToInt64 cannot convert (see the blocking
           reads above for the episode that taught it). */
        command.CommandText = @"
SELECT CAST(COUNT(*) AS BIGINT)
FROM v_config_alert_log
WHERE alert_time > $1
AND   alert_time <= $2" + serverClause + @"
AND   dismissed = TRUE";
        command.Parameters.Add(new DuckDBParameter { Value = cutoff });
        command.Parameters.Add(new DuckDBParameter { Value = until });
        if (serverId.HasValue)
            command.Parameters.Add(new DuckDBParameter { Value = serverId.Value });
        command.CommandText += AlertFilterClause(metricName, family, serverId.HasValue ? 4 : 3, command);

        var result = await command.ExecuteScalarAsync();
        return result is null || result is DBNull ? 0L : ToInt64(result);
    }

    /// <summary>
    /// Dismisses specific alerts by marking them as dismissed in DuckDB.
    /// Uses a single batched UPDATE with an exclusive write lock and transaction
    /// to prevent race conditions with archival and ensure all-or-nothing semantics.
    /// If alerts only exist in archived parquet, inserts into dismissed_archive_alerts instead.
    /// Logs structured telemetry and verifies dismissal success.
    /// </summary>
    public async Task<int> DismissAlertsAsync(List<AlertHistoryRow> alerts, string action = "DismissSelected")
    {
        if (alerts.Count == 0) return 0;

        var sw = System.Diagnostics.Stopwatch.StartNew();

        if (App.LogAlertDismissals)
            AppLogger.Info("AlertDismiss", $"Action={action}, Requested={alerts.Count}");

        using var connection = await OpenUserWriteConnectionAsync();
        PreservedTableRestore.ThrowIfRestorePending(_duckDb.ArchivePath, "dismissed_archive_alerts");
        int archivedDismissed = 0;

        using var beginCmd = connection.CreateCommand();
        beginCmd.CommandText = "BEGIN TRANSACTION";
        await beginCmd.ExecuteNonQueryAsync();

        try
        {
            // Build a single batched UPDATE using VALUES list
            var valuesClauses = new System.Text.StringBuilder();
            var parameters = new List<DuckDBParameter>();
            for (int i = 0; i < alerts.Count; i++)
            {
                if (i > 0) valuesClauses.Append(", ");
                var p1 = $"${i * 3 + 1}";
                var p2 = $"${i * 3 + 2}";
                var p3 = $"${i * 3 + 3}";
                valuesClauses.Append($"({p1}, {p2}, {p3})");
                parameters.Add(new DuckDBParameter { Value = alerts[i].AlertTime });
                parameters.Add(new DuckDBParameter { Value = alerts[i].ServerId });
                parameters.Add(new DuckDBParameter { Value = alerts[i].MetricName });
            }

            using var command = connection.CreateCommand();
            command.CommandText = $@"
UPDATE config_alert_log
SET    dismissed = TRUE
WHERE  dismissed = FALSE
AND    (alert_time, server_id, metric_name) IN (VALUES {valuesClauses})";
            foreach (var p in parameters)
                command.Parameters.Add(p);

            var totalAffected = await command.ExecuteNonQueryAsync();

            // Sidecar fallback for alerts that weren't in the live table (archived to parquet)
            if (totalAffected < alerts.Count)
            {
                foreach (var alert in alerts)
                {
                    using var sidecarCmd = connection.CreateCommand();
                    sidecarCmd.CommandText = @"
INSERT INTO dismissed_archive_alerts (alert_time, server_id, metric_name)
SELECT $1, $2, $3
WHERE NOT EXISTS (
    SELECT 1 FROM config_alert_log
    WHERE  alert_time = $1 AND server_id = $2 AND metric_name = $3
)
AND NOT EXISTS (
    SELECT 1 FROM dismissed_archive_alerts
    WHERE  alert_time = $1 AND server_id = $2 AND metric_name = $3
)";
                    sidecarCmd.Parameters.Add(new DuckDBParameter { Value = alert.AlertTime });
                    sidecarCmd.Parameters.Add(new DuckDBParameter { Value = alert.ServerId });
                    sidecarCmd.Parameters.Add(new DuckDBParameter { Value = alert.MetricName });
                    archivedDismissed += await sidecarCmd.ExecuteNonQueryAsync();
                }
            }

            using var commitCmd = connection.CreateCommand();
            commitCmd.CommandText = "COMMIT";
            await commitCmd.ExecuteNonQueryAsync();

            sw.Stop();

            if (App.LogAlertDismissals)
                AppLogger.Info("AlertDismiss", $"Action={action}, Result=Complete, Requested={alerts.Count}, LiveUpdated={totalAffected}, ArchivedDismissed={archivedDismissed}, Duration={sw.ElapsedMilliseconds}ms");

            // Post-dismiss verification: confirm the dismissed rows are no longer visible
            if (totalAffected > 0)
            {
                await VerifyDismissAsync(connection, alerts, totalAffected);
            }

            return totalAffected + archivedDismissed;
        }
        catch
        {
            try
            {
                using var rollbackCmd = connection.CreateCommand();
                rollbackCmd.CommandText = "ROLLBACK";
                await rollbackCmd.ExecuteNonQueryAsync();
            }
            catch (Exception rbEx)
            {
                AppLogger.Error("AlertDismiss", $"Rollback failed: {rbEx.Message}", rbEx);
            }
            throw;
        }
    }

    /// <summary>
    /// Dismisses all visible (non-dismissed) alerts over the window <see cref="GetAlertHistoryWindowAsync"/> shows (#5562): the
    /// alerts from <paramref name="sinceUtc"/> up to but not including <paramref name="untilUtc"/> (<c>null</c> = to now), so a
    /// finished range's Dismiss All touches exactly the rows its grid shows and none raised after its end. The Darling Viewer's
    /// <c>DismissAllVisibleAlertsWindowAsync</c> scopes the same way.
    /// </summary>
    public async Task<int> DismissAllVisibleAlertsWindowAsync(DateTime sinceUtc, DateTime? untilUtc, int? serverId = null)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();

        if (App.LogAlertDismissals)
            AppLogger.Info("AlertDismiss", $"Action=DismissAll, Since={sinceUtc:O}, Until={(untilUtc.HasValue ? untilUtc.Value.ToString("O") : "now")}, ServerId={serverId?.ToString() ?? "all"}");

        using var connection = await OpenUserWriteConnectionAsync();
        PreservedTableRestore.ThrowIfRestorePending(_duckDb.ArchivePath, "dismissed_archive_alerts");
        using var command = connection.CreateCommand();

        var cutoff = sinceUtc;

        /* The exclusive end is the last parameter of each statement ($3 with a server filter, $2 without). */
        var endParam = serverId.HasValue ? "$3" : "$2";
        var liveEnd = untilUtc.HasValue ? $"AND    alert_time < {endParam}" : string.Empty;
        var viewEnd = untilUtc.HasValue ? $"AND    v.alert_time < {endParam}" : string.Empty;

        if (serverId.HasValue)
        {
            command.CommandText = $@"
UPDATE config_alert_log
SET    dismissed = TRUE
WHERE  alert_time >= $1
AND    server_id = $2
{liveEnd}
AND    dismissed = FALSE";
            command.Parameters.Add(new DuckDBParameter { Value = cutoff });
            command.Parameters.Add(new DuckDBParameter { Value = serverId.Value });
        }
        else
        {
            command.CommandText = $@"
UPDATE config_alert_log
SET    dismissed = TRUE
WHERE  alert_time >= $1
{liveEnd}
AND    dismissed = FALSE";
            command.Parameters.Add(new DuckDBParameter { Value = cutoff });
        }

        if (untilUtc.HasValue)
        {
            command.Parameters.Add(new DuckDBParameter { Value = untilUtc.Value });
        }

        var liveAffected = await command.ExecuteNonQueryAsync();

        // Dismiss any remaining archived alerts that matched the filter
        using var sidecarCmd = connection.CreateCommand();
        if (serverId.HasValue)
        {
            sidecarCmd.CommandText = $@"
INSERT INTO dismissed_archive_alerts (alert_time, server_id, metric_name)
SELECT v.alert_time, v.server_id, v.metric_name
FROM   v_config_alert_log v
WHERE  v.alert_time >= $1
AND    v.server_id = $2
{viewEnd}
AND    v.dismissed = FALSE
AND    NOT EXISTS (
    SELECT 1 FROM config_alert_log l
    WHERE  l.alert_time = v.alert_time
    AND    l.server_id  = v.server_id
    AND    l.metric_name = v.metric_name
)
AND    NOT EXISTS (
    SELECT 1 FROM dismissed_archive_alerts d
    WHERE  d.alert_time = v.alert_time
    AND    d.server_id  = v.server_id
    AND    d.metric_name = v.metric_name
)";
            sidecarCmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
            sidecarCmd.Parameters.Add(new DuckDBParameter { Value = serverId.Value });
        }
        else
        {
            sidecarCmd.CommandText = $@"
INSERT INTO dismissed_archive_alerts (alert_time, server_id, metric_name)
SELECT v.alert_time, v.server_id, v.metric_name
FROM   v_config_alert_log v
WHERE  v.alert_time >= $1
{viewEnd}
AND    v.dismissed = FALSE
AND    NOT EXISTS (
    SELECT 1 FROM config_alert_log l
    WHERE  l.alert_time = v.alert_time
    AND    l.server_id  = v.server_id
    AND    l.metric_name = v.metric_name
)
AND    NOT EXISTS (
    SELECT 1 FROM dismissed_archive_alerts d
    WHERE  d.alert_time = v.alert_time
    AND    d.server_id  = v.server_id
    AND    d.metric_name = v.metric_name
)";
            sidecarCmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        }

        if (untilUtc.HasValue)
        {
            sidecarCmd.Parameters.Add(new DuckDBParameter { Value = untilUtc.Value });
        }

        var archivedAffected = await sidecarCmd.ExecuteNonQueryAsync();
        sw.Stop();

        if (App.LogAlertDismissals)
            AppLogger.Info("AlertDismiss", $"Action=DismissAll, Result=Complete, LiveUpdated={liveAffected}, ArchivedDismissed={archivedAffected}, Cutoff={cutoff:O}, Duration={sw.ElapsedMilliseconds}ms");

        // Post-dismiss verification: confirm no undismissed live rows remain
        if (liveAffected > 0)
        {
            await VerifyDismissAllAsync(connection, cutoff, untilUtc, serverId, liveAffected);
        }

        return liveAffected + archivedAffected;
    }

    /// <summary>
    /// Verifies that specific dismissed alerts are no longer in undismissed state.
    /// </summary>
    private static async System.Threading.Tasks.Task VerifyDismissAsync(LockedConnection connection, List<AlertHistoryRow> alerts, int expectedDismissed)
    {
        try
        {
            // Check how many of the targeted alerts are still undismissed
            int stillUndismissed = 0;
            foreach (var alert in alerts)
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = @"
SELECT COUNT(1) FROM config_alert_log
WHERE  alert_time = $1
AND    server_id = $2
AND    metric_name = $3
AND    dismissed = FALSE";
                cmd.Parameters.Add(new DuckDBParameter { Value = alert.AlertTime });
                cmd.Parameters.Add(new DuckDBParameter { Value = alert.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = alert.MetricName });
                var count = Convert.ToInt64(await cmd.ExecuteScalarAsync());
                if (count > 0) stillUndismissed++;
            }

            if (stillUndismissed > 0)
                AppLogger.Warn("AlertDismiss", $"Action=DismissVerify, Result=Mismatch, StillUndismissed={stillUndismissed}, ExpectedDismissed={expectedDismissed}");
            else if (App.LogAlertDismissals)
                AppLogger.Info("AlertDismiss", $"Action=DismissVerify, Result=Verified, Confirmed={expectedDismissed}");
        }
        catch (Exception ex)
        {
            AppLogger.Warn("AlertDismiss", $"Action=DismissVerify, Result=Error, Message={ex.Message}");
        }
    }

    /// <summary>
    /// How long a <c>dismissed_archive_alerts</c> row is kept, keyed on the <c>alert_time</c> of the
    /// alert it suppresses. The horizon MUST outlive the parquet archives, because suppressing an
    /// archived alert is the row's entire job: purge it while its alert is still readable through
    /// <c>v_config_alert_log</c> and an alert the user already dismissed reappears. Parquet is pruned
    /// at 3 months (<see cref="RetentionService.CleanupOldArchives"/>) on the FILE's date prefix, and
    /// a file's prefix is the archive date — always newer than the rows inside it, by 7 days in
    /// steady state and by however long the app was closed otherwise — so real parquet lifetime runs
    /// past 3 months from alert_time. 180 days clears that with room to spare while still bounding a
    /// table that previously had no purge path at all (#1651). Growth is user-paced (one row per
    /// dismissed archived alert), so a generous horizon costs nothing.
    /// </summary>
    internal const int DismissedArchiveAlertRetentionDays = 180;

    /// <summary>
    /// Purges <c>dismissed_archive_alerts</c> rows whose alert is older than
    /// <paramref name="retentionDays"/> — rows whose parquet has long since been pruned, so they can
    /// never match anything again. This is the table's ONLY delete path: it is deliberately in
    /// <see cref="ArchiveService"/>'s PreservedConfigTables (it must survive the 512 MB emergency
    /// reset, or every dismissal a user ever made comes back at once), which is exactly why it needs
    /// an age horizon of its own — nothing else ever shrinks it. Returns the rows removed.
    /// </summary>
    public async Task<int> PurgeOldDismissedArchiveAlertsAsync(int retentionDays = DismissedArchiveAlertRetentionDays)
    {
        /* Not refused while a restore is pending: it is a background retention sweep, and a row it deletes that
           the restart restores is aged out again on its next run. */
        using var connection = await OpenWriteConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "DELETE FROM dismissed_archive_alerts WHERE alert_time < $1";
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddDays(-retentionDays) });
        return await command.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// Verifies that no undismissed alerts remain in the dismissed time range.
    /// </summary>
    private static async System.Threading.Tasks.Task VerifyDismissAllAsync(LockedConnection connection, DateTime cutoff, DateTime? untilUtc, int? serverId, int expectedDismissed)
    {
        try
        {
            using var cmd = connection.CreateCommand();
            var endClause = untilUtc.HasValue ? $"AND    alert_time < {(serverId.HasValue ? "$3" : "$2")}" : string.Empty;
            if (serverId.HasValue)
            {
                cmd.CommandText = $@"
SELECT COUNT(1) FROM config_alert_log
WHERE  alert_time >= $1
AND    server_id = $2
{endClause}
AND    dismissed = FALSE";
                cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId.Value });
            }
            else
            {
                cmd.CommandText = $@"
SELECT COUNT(1) FROM config_alert_log
WHERE  alert_time >= $1
{endClause}
AND    dismissed = FALSE";
                cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
            }

            if (untilUtc.HasValue)
            {
                cmd.Parameters.Add(new DuckDBParameter { Value = untilUtc.Value });
            }

            var remaining = Convert.ToInt64(await cmd.ExecuteScalarAsync());
            if (remaining > 0)
                AppLogger.Warn("AlertDismiss", $"Action=DismissAllVerify, Result=Mismatch, StillUndismissed={remaining}, ExpectedDismissed={expectedDismissed}");
            else if (App.LogAlertDismissals)
                AppLogger.Info("AlertDismiss", $"Action=DismissAllVerify, Result=Verified, Confirmed={expectedDismissed}");
        }
        catch (Exception ex)
        {
            AppLogger.Warn("AlertDismiss", $"Action=DismissAllVerify, Result=Error, Message={ex.Message}");
        }
    }
}

public class AlertHistoryRow
{
    public DateTime AlertTime { get; set; }
    public int ServerId { get; set; }
    /// <summary>The name shown for the server: its display name, else the name the row was stored with.</summary>
    public string ServerName { get; set; } = "";

    /// <summary>The server name exactly as stored in the alert log (analysis rows: <c>host:database</c>). Mute rules match on it.</summary>
    public string StoredServerName { get; set; } = "";
    public string MetricName { get; set; } = "";
    public double CurrentValue { get; set; }
    public double ThresholdValue { get; set; }
    public bool AlertSent { get; set; }
    public string NotificationType { get; set; } = "";
    public string? SendError { get; set; }
    public bool Muted { get; set; }
    public string? DetailText { get; set; }
    public string Source { get; set; } = "live";
    public string? ContextJson { get; set; }

    /// <summary>The operator's Viewer acknowledgement (#3541 A3): a row hidden from the Alerts History tab.
    /// Always false on the default read, which excludes those rows; carried so a read that INCLUDES them can
    /// label each one.</summary>
    public bool Dismissed { get; set; }

    public bool IsArchived => string.Equals(Source, "archive", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The clock of the server this row belongs to (#4766), stamped by the list that shows the row after the read: the
    /// server's own collected clock, else its open tab's, else the machine's (<see cref="ServerTimeHelper.ClockForServer(ServerClock?, ServerClock?)"/>).
    /// <see cref="TimeLocal"/> converts on it in Server mode, so two rows of two servers each read their own server's
    /// wall clock. Null on a row nothing stamped (a read outside the tab, such as the MCP tools'), which then takes the
    /// active server's clock. Not part of what the MCP tools return: they name the fields they serialize.
    /// </summary>
    public ServerClock? Clock { get; set; }

    /// <summary>
    /// <see cref="AlertTime"/> (naive UTC) in the selected display mode (#4766): UTC as stored, this machine's zone, or
    /// the row's server's own clock. This used to be the machine's local time in every mode, so a grid in UTC or Server
    /// mode showed local times under a header the rest of the app read in the chosen mode. An alert in the repeated
    /// hour after a fall-back reads the same wall time in both of its occurrences, so it takes a space and its UTC
    /// offset ("2026-11-01 01:30:00 -05:00"), as <see cref="ServerTimeHelper.FormatServerTime(DateTime, string)"/> does
    /// for the other grids.
    /// </summary>
    public string TimeLocal => ServerTimeHelper.FormatInstant(
        AlertTime, ServerTimeHelper.DisplayZoneFor(
            PerformanceMonitor.Ui.MultiServerTime.EffectiveMode(ServerTimeHelper.CurrentDisplayMode, MixedServers),
            Clock ?? ServerTimeHelper.ActiveServerClock),
        "yyyy-MM-dd HH:mm:ss");

    /// <summary>A stored naive-UTC instant of another row on this row's server, in the same display zone as <see cref="TimeLocal"/>
    /// (#7084 part 4: the attached findings of an engine alert read on the alert's own clock).</summary>
    public string FormatSameZone(DateTime storedUtc) => ServerTimeHelper.FormatInstant(
        storedUtc, ServerTimeHelper.DisplayZoneFor(
            PerformanceMonitor.Ui.MultiServerTime.EffectiveMode(ServerTimeHelper.CurrentDisplayMode, MixedServers),
            Clock ?? ServerTimeHelper.ActiveServerClock),
        "yyyy-MM-dd HH:mm:ss");

    /// <summary>True when the list this row sits in holds rows of several servers (#6137), stamped with <see cref="Clock"/>. Server
    /// time cannot apply across servers, so such a row reads in this machine's time like every other row of the list.</summary>
    public bool MixedServers { get; set; }
    public string CurrentValueDisplay => AlertMetricClassifier.FormatHistoryValue(MetricName, CurrentValue);
    public string ThresholdValueDisplay => AlertMetricClassifier.FormatHistoryValue(MetricName, ThresholdValue);

    /// <summary>
    /// The operator-facing delivery status, from the one shared renderer both SKUs use. Lite passes
    /// <c>trayChannelPresent: true</c> because <c>LiteAlertDeliverer.DeliverAsync</c> really does show a
    /// styled balloon for every non-muted alert, so a stored <c>tray</c> is a truthful "Shown" here. The
    /// Darling Viewer passes false; see <see cref="AlertDeliveryStatus.Describe"/>.
    /// </summary>
    public string StatusDisplay =>
        AlertDeliveryStatus.Describe(AlertSent, NotificationType, SendError, producerHadTrayChannel: true);

    public bool IsResolved => AlertMetricClassifier.IsResolution(MetricName);

    /* #3539 A8e: the row's emphasis is the tier the alert FIRED at, read off the persisted context, and the
       by-name classifier only for rows that carry none (written before the member existed, or fired with no
       grade). The two arms live in AlertHistoryRowSeverity — one decision for this grid, the Darling
       Viewer's, the web page and get_alert_history — and its summary is where the fallback's reasons are. */
    public bool IsCritical => AlertHistoryRowSeverity.IsCritical(MetricName, ContextJson);
    public bool IsWarning => AlertHistoryRowSeverity.IsWarning(MetricName, ContextJson);

    /// <summary>#10092: the row's severity in words, so the tint is not the only thing that says it. An archived row says so too,
    /// as the gray text and its hover tooltip did: "Warning, archived".</summary>
    public string SeverityDisplay => SeverityWord + (IsArchived ? ", archived" : "");

    /* The word comes off the context JSON, and the Severity column is sortable and filterable, so the grid reads it about n log n
       times per sort and again after every refresh. Parse once per row, like RoutingReason below. Source has a public setter, so
       the archived suffix stays out of the cache and is appended on each read. */
    private string? _severityWord;
    private string SeverityWord => _severityWord ??= AlertHistoryRowSeverity.Word(MetricName, ContextJson);

    /* #7124: why the alert was held for the digest or paged, the status text's tooltip (Lite's Alert Detail window shows the same text).
       The tooltip binding is read when the grid realizes the row, not on hover, so the parse is cached: a row parses its
       context at most once, however often scrolling realizes it again. */
    private bool _routingReasonRead;
    private string? _routingReason;

    public string? RoutingReason
    {
        get
        {
            if (!_routingReasonRead)
            {
                _routingReason = AlertDetailText.RoutingReasonFromJson(ContextJson);
                _routingReasonRead = true;
            }
            return _routingReason;
        }
    }

    /* #5642: how old the newest sample was when the alert FIRED, read off the context the row persisted. The engine
       computed the age once at fire time and the history store kept it; this reads it back and never works it out
       from the clock now, so a row opened a day later still says what the alert knew when it went out. Null on a
       row written before the carrier existed, or one whose source had no sample time: no line then. */
    /* Reads the one property (TryReadNewestSample, the way the route field reads TryReadRoute) rather than rehydrating the
       whole context: a grid row or a 500-row get_alert_history page needs one nullable record, not every detail item and
       incident roster. Cheap enough per read that the reference-keyed cache it replaces is gone. */
    public AlertNewestSample? NewestSample => AlertContextSerializer.TryReadNewestSample(ContextJson);

    /// <summary>The one-line sample age the shared formatter prints everywhere else, or empty when the row has none.</summary>
    public string NewestSampleDisplay => AlertDetailText.SampleAgeLine(NewestSample) ?? "";
}
