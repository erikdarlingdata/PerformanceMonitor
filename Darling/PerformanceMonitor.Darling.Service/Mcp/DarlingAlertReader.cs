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
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side stored reads for the alerts MCP tools (<see cref="DarlingMcpAlertTools"/>): <c>config_alert_log</c>, the
/// single <c>config_alert_settings</c> row, and the delivery cooldown on <c>config_notification</c>. Each SQL is reproduced
/// from the viewer's read (<c>ViewerDataService.AlertHistory.cs</c> / <c>.AlertSettings.cs</c>) because the MCP host
/// cannot reference the WPF Viewer, as in <see cref="DarlingConfigHistoryReader"/>. The SQL sits in public constants so
/// Darling.Tests can pin it without a live Postgres.
/// <para>Alert history has two shapes, one per server and one across all servers, both excluding dismissed rows, newest
/// first, windowed on naive-UTC <c>alert_time</c>. The settings read is the id=1 row the service hot-swaps into
/// <c>DarlingAlertSettings</c>, or null when the store has not seeded it.</para>
/// <para>The cooldown is on a different table, so it has its own read. See <see cref="DeliveryCooldownSelectSql"/> for
/// why that SELECT is one column wide.</para>
/// </summary>
internal static class DarlingAlertReader
{
    /* ─────────────────────────── alert history ─────────────────────────── */

    /// <summary><paramref name="Dismissed"/> is the operator's Viewer acknowledgement (#3541): a row hidden from the Alert
    /// History grid. Always false on the default read, which excludes those rows.
    /// <para><paramref name="ContextJson"/> (#3539) is the persisted context, read so the tool reports the tier the alert fired
    /// at through <c>AlertHistoryRowSeverity</c>. Null on resolution rows and rows written with no context.</para></summary>
    public sealed record AlertHistoryReadRow(
        DateTime AlertTime, int ServerId, string ServerName, string MetricName,
        double CurrentValue, double ThresholdValue, bool AlertSent, string NotificationType,
        string? SendError, bool Muted, string? DetailText, bool Dismissed, string? ContextJson = null, string? StoredServerName = null)
    {
        /// <summary>#5825 (V187): when a resolution's send delivered (UTC); null on every other row.</summary>
        public DateTime? ResolutionSentAt { get; init; }

        /// <summary>#5825: the channels a resolution went to, or would have gone to when muted, comma-separated.</summary>
        public string? ResolutionChannels { get; init; }

        /// <summary>#5825: <c>sent</c>, <c>failed: ...</c>, <c>muted</c> or <c>route deleted or disabled: ...</c>.</summary>
        public string? ResolutionOutcome { get; init; }
    }

    private const string AlertHistorySelectColumns = @"
    a.alert_time,
    a.server_id,
    COALESCE(s.display_name, a.server_name) AS server_name,
    a.metric_name,
    a.current_value,
    a.threshold_value,
    a.alert_sent,
    a.notification_type,
    a.send_error,
    a.muted,
    a.detail_text,
    a.context_json,
    a.server_name AS stored_server_name,
    a.resolution_sent_at,
    a.resolution_channels,
    a.resolution_outcome,
    a.dismissed";

    /// <summary>Per-server alert history, the viewer's <c>AlertHistorySql</c>. $1 window start, $2 window end, $3 server_id,
    /// $4 limit, $5 include-dismissed (naive UTC / naive UTC / int / int / bool).
    /// <para>The upper edge is bounded (#2495) because the database applies the row cap, so trimming after the read would
    /// spend the LIMIT on rows newer than the anchor and return an empty window that looks quiet.</para>
    /// <para>The <c>dismissed = FALSE</c> filter is the caller's choice (#3541). Dismissal is a Viewer operator hiding a row
    /// from the grid, not a fact about whether the alert fired, and an agent reconstructing an incident was handed a window
    /// with its acknowledged criticals removed. The default stays the grid's, the payload says the filter applied and how many
    /// rows it removed, and <c>$5 = TRUE</c> switches it off. It is <c>(dismissed = FALSE OR $5)</c> so the pinned exclusion
    /// literal stays one string.</para></summary>
    public const string AlertHistorySql = @"
SELECT" + AlertHistorySelectColumns + @"
FROM config_alert_log a
LEFT JOIN servers s ON s.server_id = a.server_id
WHERE a.alert_time > $1
AND   a.alert_time <= $2
AND   a.server_id = $3
AND   (a.dismissed = FALSE OR $5)
AND   ($6::text IS NULL OR lower(a.metric_name) = lower($6))
AND   ($7::integer[] IS NULL OR a.server_id = ANY($7))
AND   TRUE /* family */
ORDER BY a.alert_time DESC
LIMIT $4";

    /// <summary>All-servers alert history (the fleet default) — the viewer's <c>AlertHistoryAllServersSql</c>.
    /// $1 window start, $2 window end, $3 limit, $4 include-dismissed (naive UTC / naive UTC / int / bool).</summary>
    public const string AlertHistoryAllServersSql = @"
SELECT" + AlertHistorySelectColumns + @"
FROM config_alert_log a
LEFT JOIN servers s ON s.server_id = a.server_id
WHERE a.alert_time > $1
AND   a.alert_time <= $2
AND   (a.dismissed = FALSE OR $4)
AND   ($5::text IS NULL OR lower(a.metric_name) = lower($5))
AND   ($6::integer[] IS NULL OR a.server_id = ANY($6))
AND   TRUE /* family */
ORDER BY a.alert_time DESC
LIMIT $3";

    /// <summary>How many rows in the window the default read's <c>dismissed = FALSE</c> filter removes, per
    /// server. $1 window start, $2 window end, $3 server_id. The count is what turns "dismissed rows are
    /// excluded" from a disclaimer into a measurement: zero means the filter hid nothing, and a caller can
    /// decide whether the hidden rows matter before re-reading with them included.</summary>
    public const string DismissedAlertCountSql = @"
SELECT COUNT(*)
FROM config_alert_log
WHERE alert_time > $1
AND   alert_time <= $2
AND   server_id = $3
AND   dismissed = TRUE
AND   ($4::text IS NULL OR lower(metric_name) = lower($4))
AND   ($5::integer[] IS NULL OR server_id = ANY($5))
AND   TRUE /* family */";

    /// <summary>The fleet-wide twin of <see cref="DismissedAlertCountSql"/>. $1 window start, $2 window end.</summary>
    public const string DismissedAlertCountAllServersSql = @"
SELECT COUNT(*)
FROM config_alert_log
WHERE alert_time > $1
AND   alert_time <= $2
AND   dismissed = TRUE
AND   ($3::text IS NULL OR lower(metric_name) = lower($3))
AND   ($4::integer[] IS NULL OR server_id = ANY($4))
AND   TRUE /* family */";

    /// <summary>#8551: what the web sidebar's alert badge needs: the actionable rows (not muted, not dismissed) of the window,
    /// one group per server, metric and fired tier, with size and newest time. $1 window start, $2 window end (naive UTC), $3
    /// the caller's server grant (null = every server). No row cap, so a busy window still counts every row, and no
    /// detail_text or context_json leaves the store. The tier is read off the stored context's <c>Severity</c> member (written
    /// compact, as a name, with no nested member of that name). A row with none is decided by its metric name, as
    /// <see cref="PerformanceMonitor.Alerting.AlertHistoryRowSeverity.DescribeFired"/> does. Negative server ids are real ids.</summary>
    public const string AlertBadgeGroupsSql = @"
SELECT a.server_id,
       a.metric_name,
       CASE WHEN a.context_json LIKE '%""Severity"":""Critical""%' THEN 2
            WHEN a.context_json LIKE '%""Severity"":""Warning""%' THEN 1
            ELSE 0 END AS fired_tier,
       COUNT(*) AS alert_count,
       MAX(a.alert_time) AS latest_alert_time
FROM config_alert_log a
WHERE a.alert_time > $1
AND   a.alert_time <= $2
AND   a.muted = FALSE
AND   a.dismissed = FALSE
AND   ($3::integer[] IS NULL OR a.server_id = ANY($3))
GROUP BY a.server_id, a.metric_name, 3";

    /// <summary>One group of <see cref="AlertBadgeGroupsSql"/>: <see cref="FiredTier"/> is 2 (fired Critical), 1 (fired Warning) or 0 (the row stored none).</summary>
    public sealed record AlertBadgeGroup(int ServerId, string MetricName, int FiredTier, long Count, DateTime LatestAlertTime);

    /// <summary>#8551: the groups of <see cref="AlertBadgeGroupsSql"/> for the window, limited to <paramref name="allowedServerIds"/>
    /// when the caller holds a grant (the same ids <c>get_alert_history</c> binds), every server otherwise.</summary>
    public static async Task<List<AlertBadgeGroup>> GetAlertBadgeGroupsAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, DateTime untilUtc, IReadOnlyList<int>? allowedServerIds, CancellationToken cancellationToken = default)
    {
        var groups = new List<AlertBadgeGroup>();
        await using var command = postgres.CreateCommand(AlertBadgeGroupsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, sinceUtc);
        DarlingMcpReadParameters.AddTimestamp(command, untilUtc);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Integer, (object?)allowedServerIds?.ToArray() ?? DBNull.Value);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            groups.Add(new AlertBadgeGroup(reader.GetInt32(0), reader.GetString(1), reader.GetInt32(2), reader.GetInt64(3), reader.GetDateTime(4)));
        }

        return groups;
    }

    /// <summary>
    /// Recent alerts newest first, excluding dismissed rows: the Alert History grid's read, mirroring the viewer's
    /// <c>GetAlertHistoryAsync</c>. With no <paramref name="serverId"/> it covers all servers. The MCP tool reads through
    /// <see cref="GetAlertHistoryPageAsync"/> so it can also ask for dismissed rows.
    /// </summary>
    public static Task<List<AlertHistoryReadRow>> GetAlertHistoryAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, DateTime untilUtc, int? serverId, int limit, CancellationToken cancellationToken = default) =>
        GetAlertHistoryPageAsync(postgres, sinceUtc, untilUtc, serverId, limit, includeDismissed: false, cancellationToken: cancellationToken);

    /// <summary>The optional metric and family filters of <c>get_alert_history</c> (#6074). Both apply in the SQL, ahead of
    /// the row cap, so a filtered page is the newest <c>limit</c> rows OF THAT METRIC and not a trim of an unfiltered page.
    /// <see cref="MetricName"/> matches the stored name exactly, case-insensitively; <see cref="Family"/> is a canonical family
    /// (<see cref="AlertFamily.NormalizeFamily"/>), matched through <see cref="AlertFamily.Of"/>'s census.</summary>
    public sealed record AlertHistoryFilter(string? MetricName, string? Family)
    {
        public static readonly AlertHistoryFilter None = new(null, null);
        internal IReadOnlyList<int>? AllowedServerIds { get; init; }

        internal void BindServerScope(NpgsqlCommand command) =>
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer,
                (object?)AllowedServerIds?.ToArray() ?? DBNull.Value);

        public bool IsSet => MetricName is not null || Family is not null;

        /// <summary>The statement with the family placeholder replaced by the family predicate over <paramref name="column"/>.</summary>
        internal string Apply(string sql, string column) =>
            Family is null
                ? sql
                : sql.Replace("TRUE /* family */", AlertFamily.SqlFamilyPredicate(column, Family), StringComparison.Ordinal);
    }

    /// <summary>
    /// <see cref="GetAlertHistoryAsync"/> with the dismissed filter as a parameter. Callers detecting
    /// truncation pass <c>limit + 1</c> and read the extra row as the signal.
    /// </summary>
    public static async Task<List<AlertHistoryReadRow>> GetAlertHistoryPageAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, DateTime untilUtc, int? serverId, int limit, bool includeDismissed,
        AlertHistoryFilter? filter = null, CancellationToken cancellationToken = default)
    {
        var rows = new List<AlertHistoryReadRow>();
        filter ??= AlertHistoryFilter.None;

        await using var command = postgres.CreateCommand(filter.Apply(serverId.HasValue ? AlertHistorySql : AlertHistoryAllServersSql, "a.metric_name"));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, sinceUtc);
        DarlingMcpReadParameters.AddTimestamp(command, untilUtc);
        if (serverId.HasValue)
        {
            DarlingMcpReadParameters.AddInt(command, serverId.Value);
        }
        DarlingMcpReadParameters.AddInt(command, limit);
        /* Typed bool so Npgsql binds a boolean rather than inferring from an object — the predicate is
           `(dismissed = FALSE OR $N)` and an untyped parameter there is a runtime type error, not a compile one. */
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = includeDismissed });
        DarlingMcpReadParameters.AddNullableText(command, filter.MetricName);
        filter.BindServerScope(command);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadHistoryRow(reader));
        }

        return rows;
    }

    /// <summary>#6261: every fire of the page's (server, metric) pairs in the span its streaks look at: $1 server ids, $2 metric
    /// names (parallel arrays, one entry per pair), $3 window start (oldest row's time minus
    /// <see cref="InvestigationAlertRecurrence.Days"/> days), $4 window end (newest row's time), naive UTC. Muted and dismissed
    /// rows are in because they fired. Exact metric name, so a resolution row ("X Resolved") never matches. The
    /// <c>(server_id, metric_name, alert_time)</c> index serves it, one seek per pair.</summary>
    public const string AlertStreakFiresSql = @"
SELECT a.server_id, a.metric_name, a.alert_time
FROM unnest($1::int[], $2::text[]) AS p(server_id, metric_name)
JOIN config_alert_log AS a ON a.server_id = p.server_id AND a.metric_name = p.metric_name
WHERE a.alert_time > $3
AND   a.alert_time <= $4";

    /// <summary>#6261: the streak of each row of <paramref name="page"/>, aligned with it, in one read for the whole page. Null on
    /// a resolution row (a recovery is not a fire). See <see cref="InvestigationAlertStreak"/>.</summary>
    public static async Task<int?[]> GetAlertStreaksAsync(
        NpgsqlDataSource postgres, IReadOnlyList<AlertHistoryReadRow> page, CancellationToken cancellationToken = default)
    {
        var streaks = new int?[page.Count];
        var firing = page.Where(r => !AlertMetricClassifier.IsResolution(r.MetricName)).ToList();
        if (firing.Count == 0) return streaks;

        var pairs = firing.Select(r => (r.ServerId, r.MetricName)).Distinct().ToList();
        /* One day more than the look-back, so a fire a DST change moved an hour past it is read; DaysAgo applies the exact bound. */
        var since = firing.Min(r => r.AlertTime).AddDays(-(InvestigationAlertRecurrence.Days + 1));
        var until = firing.Max(r => r.AlertTime);

        var fires = new Dictionary<(int, string), List<DateTime>>();
        await using var command = postgres.CreateCommand(AlertStreakFiresSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = pairs.Select(p => p.ServerId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = pairs.Select(p => p.MetricName).ToArray() });
        DarlingMcpReadParameters.AddTimestamp(command, since);
        DarlingMcpReadParameters.AddTimestamp(command, until);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = (reader.GetInt32(0), reader.GetString(1));
                if (!fires.TryGetValue(key, out var list)) fires[key] = list = new List<DateTime>();
                list.Add(reader.GetDateTime(2));
            }
        }

        /* Each server's own clock, so a schedule kept in its local time keeps its streak across a DST change; a server with no
           stored clock is read in UTC. */
        var clocks = await DarlingServerClocksReader.GetAsync(postgres, null, McpCommandDeadlines.ReadSeconds, cancellationToken);

        for (var i = 0; i < page.Count; i++)
        {
            if (AlertMetricClassifier.IsResolution(page[i].MetricName)) continue;
            streaks[i] = fires.TryGetValue((page[i].ServerId, page[i].MetricName), out var list)
                ? InvestigationAlertStreak.ForAlert(page[i].AlertTime, list, DarlingServerClocksReader.ClockFor(clocks, page[i].ServerId).AsTimeZone())
                : 0;
        }

        return streaks;
    }

    /// <summary>The stored context of one alert by the page's row identity (#5241): $1 server_id, $2 metric_name (exact),
    /// $3 alert_time (naive UTC). <c>config_alert_log</c> has no surrogate key and the <c>(server_id, metric_name, alert_time)</c>
    /// index serves this. Dismissed rows are included, since their advice may still be open. The key is not unique in the
    /// schema and any match carries the same advice.</summary>
    public const string AlertContextByKeySql = @"
SELECT context_json
FROM config_alert_log
WHERE server_id = $1
AND   metric_name = $2
AND   alert_time = $3
ORDER BY alert_time
LIMIT 1";

    /// <summary>The <c>context_json</c> of the alert with this identity, or null when there is no such row or it
    /// stored no context (#5241).</summary>
    public static async Task<string?> GetAlertContextJsonAsync(
        NpgsqlDataSource postgres, int serverId, string metricName, DateTime alertTimeUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(AlertContextByKeySql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, metricName);
        DarlingMcpReadParameters.AddTimestamp(command, alertTimeUtc);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0) ? reader.GetString(0) : null;
    }

    /// <summary>One analysis finding held because an engine alert was open (#7084 part 4): its own row's time and metric,
    /// and the routing reason it carries.</summary>
    public sealed record AttachedFindingRead(DateTime AlertTimeUtc, string MetricName, string? Reason);

    /// <summary>
    /// The findings attached to one engine alert, oldest first (#7084), read when the alert's detail opens. A finding is a
    /// digest row on the same server inside the window after the fire whose stored context names that metric and time
    /// (<see cref="OpenEngineAlerts.Names"/>). Empty, with no read, for a metric no finding attaches to.
    /// </summary>
    public static async Task<List<AttachedFindingRead>> GetAttachedFindingsAsync(
        NpgsqlDataSource postgres, int serverId, string metricName, DateTime alertTimeUtc, CancellationToken cancellationToken = default)
    {
        var found = new List<AttachedFindingRead>();
        if (!OpenEngineAlerts.IsAttachable(metricName))
        {
            return found;
        }

        await using var command = postgres.CreateCommand(OpenEngineAlerts.AttachedFindingsSql("config_alert_log"));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, alertTimeUtc);
        DarlingMcpReadParameters.AddTimestamp(command, OpenEngineAlerts.AttachedUntil(alertTimeUtc));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var contextJson = reader.IsDBNull(2) ? null : reader.GetString(2);
            if (OpenEngineAlerts.Names(AlertContextSerializer.TryReadAttachedTo(contextJson), metricName, alertTimeUtc))
            {
                found.Add(new AttachedFindingRead(
                    DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.GetString(1),
                    AlertContextSerializer.TryReadRouting(contextJson)?.Reason));
            }
        }

        return found;
    }

    /// <summary>One <see cref="AlertHistoryReadRow"/> from a reader positioned on a row of
    /// <see cref="AlertHistorySelectColumns"/> (both the page read and the first-row-after reads use it, so the
    /// two can never disagree about a column).</summary>
    private static AlertHistoryReadRow ReadHistoryRow(NpgsqlDataReader reader) =>
        new(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
            reader.IsDBNull(2) ? "" : reader.GetString(2),
            reader.IsDBNull(3) ? "" : reader.GetString(3),
            reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
            reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
            !reader.IsDBNull(6) && reader.GetBoolean(6),
            reader.IsDBNull(7) ? "" : reader.GetString(7),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            !reader.IsDBNull(9) && reader.GetBoolean(9),
            reader.IsDBNull(10) ? null : reader.GetString(10),
            /* context_json sits at ordinal 11, the stored server_name (the spelling the producer's mute context
               carries, as opposed to the display name at ordinal 2) at 12, the three #5825 resolution columns at 13-15,
               and dismissed stays the LAST column at 16. */
            !reader.IsDBNull(16) && reader.GetBoolean(16),
            reader.IsDBNull(11) ? null : reader.GetString(11),
            reader.IsDBNull(12) ? null : reader.GetString(12))
        {
            ResolutionSentAt = reader.IsDBNull(13) ? null : DateTime.SpecifyKind(reader.GetDateTime(13), DateTimeKind.Utc),
            ResolutionChannels = reader.IsDBNull(14) ? null : reader.GetString(14),
            ResolutionOutcome = reader.IsDBNull(15) ? null : reader.GetString(15),
        };

    /* ─────────── the first row after an alert (#4755) ─────────── */

    /// <summary>The fixed head of the two "first row after an alert" reads (#4755): rows strictly after the anchor ($1), no
    /// later than the read's now ($2), whose <c>metric_name</c> is in $3 (<c>text[]</c>, exact). Dismissed rows are included
    /// because the viewer's "Dismiss all" also dismisses resolution rows, which the grid's <c>dismissed = FALSE</c> would hide.</summary>
    private const string FirstAlertAfterHead = @"
SELECT" + AlertHistorySelectColumns + @"
FROM config_alert_log a
LEFT JOIN servers s ON s.server_id = a.server_id
WHERE a.alert_time > $1
AND   a.alert_time <= $2
AND   a.metric_name = ANY($3)";

    /// <summary>The tail of the "first row after an alert" reads: the EARLIEST match, one row. There is no
    /// window and no shared row cap, so the row is found wherever it sits (a resolution 30 hours later, or
    /// behind hundreds of other servers' newer rows).</summary>
    private const string FirstAlertAfterTail = @"
ORDER BY alert_time
LIMIT 1";

    /// <summary>The "first row after an alert" read (#4755): $1 anchor (exclusive), $2 now (inclusive), $3 metric names, then
    /// <c>server_id = $4</c> when <paramref name="serverScoped"/> (a fleet-level alert has no server id), then
    /// <c>alert_time &lt;&gt; $N</c> (next free number) when <paramref name="excludesAlertTime"/>, so the re-fire read skips
    /// the matched row. The <c>(server_id, metric_name, alert_time)</c> index serves the server-scoped shape.</summary>
    public static string FirstAlertAfterSql(bool serverScoped, bool excludesAlertTime)
    {
        var sql = FirstAlertAfterHead;
        var next = 4;
        if (serverScoped)
        {
            sql += "\nAND   a.server_id = $" + next.ToString(System.Globalization.CultureInfo.InvariantCulture);
            next++;
        }

        if (excludesAlertTime)
        {
            sql += "\nAND   a.alert_time <> $" + next.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        return sql + FirstAlertAfterTail;
    }

    /// <summary>A row of the same <c>alert_key</c> as the row named by parameters $n to $n+2 (server_id, metric_name,
    /// alert_time). The store-wide alerts keyed by job or policy share one metric name, and the key tells them apart. A row
    /// with no key, on either side, matches.</summary>
    private static string SameAlertKeyClause(int first)
    {
        var culture = System.Globalization.CultureInfo.InvariantCulture;
        return "\nAND   (a.alert_key IS NULL OR a.alert_key = COALESCE((SELECT k.alert_key FROM config_alert_log k WHERE k.server_id = $"
            + first.ToString(culture) + " AND k.metric_name = $" + (first + 1).ToString(culture) + " AND k.alert_time = $"
            + (first + 2).ToString(culture) + " AND k.alert_key IS NOT NULL LIMIT 1), a.alert_key))";
    }

    private static void BindSameAlertKey(NpgsqlCommand command, AlertHistoryReadRow row)
    {
        DarlingMcpReadParameters.AddInt(command, row.ServerId);
        DarlingMcpReadParameters.AddText(command, row.MetricName);
        DarlingMcpReadParameters.AddTimestamp(command, row.AlertTime);
    }

    /// <summary>The first row after an alert that resolves a metric: $1 anchor (exclusive), $2 now (inclusive), $3 the
    /// <c>"Resolves":"metric"</c> text of that metric, $4 the resolution names that count for a row with no such member, then
    /// <c>server_id = $5</c> when <paramref name="serverScoped"/>, then the alert key of the fired row.</summary>
    private static string FirstResolutionSql(bool serverScoped, bool sameKey)
    {
        var sql = @"
SELECT" + AlertHistorySelectColumns + @"
FROM config_alert_log a
LEFT JOIN servers s ON s.server_id = a.server_id
WHERE a.alert_time > $1
AND   a.alert_time <= $2
AND
(
    strpos(lower(COALESCE(a.context_json, '')), lower($3)) > 0
    OR (a.metric_name = ANY($4) AND strpos(COALESCE(a.context_json, ''), '""Resolves"":') = 0)
)";
        var next = 5;
        if (serverScoped)
        {
            sql += "\nAND   a.server_id = $5";
            next++;
        }

        if (sameKey)
        {
            sql += SameAlertKeyClause(next);
        }

        return sql + FirstAlertAfterTail;
    }

    /// <summary>
    /// The first resolution row after an alert (#4755): the earliest row after <paramref name="anchorUtc"/> and no later than
    /// <paramref name="untilUtc"/> whose context says it resolves <paramref name="firingMetricName"/>, or, for a row that
    /// states no resolved metric, whose name is in <paramref name="resolutionNames"/>. Dismissed rows included, scoped to
    /// <paramref name="serverId"/> only when known, and to the alert key of <paramref name="fired"/> when it has one. Null when
    /// none. A fixed 24-hour, 200-row, dismissed-excluded window would miss a late, buried or dismissed resolution.
    /// </summary>
    public static async Task<AlertHistoryReadRow?> GetFirstResolutionAfterAsync(
        NpgsqlDataSource postgres, DateTime anchorUtc, DateTime untilUtc, int? serverId, string firingMetricName,
        IReadOnlyList<string> resolutionNames, AlertHistoryReadRow? fired = null, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(FirstResolutionSql(serverId.HasValue, fired is not null));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, anchorUtc);
        DarlingMcpReadParameters.AddTimestamp(command, untilUtc);
        DarlingMcpReadParameters.AddText(command,
            "\"" + PerformanceMonitor.Alerting.AlertResolutionRecords.ResolvesMember + "\":"
            + System.Text.Json.JsonSerializer.Serialize(firingMetricName));
        var names = new string[resolutionNames.Count];
        for (var i = 0; i < names.Length; i++)
        {
            names[i] = resolutionNames[i];
        }

        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names });
        if (serverId.HasValue)
        {
            DarlingMcpReadParameters.AddInt(command, serverId.Value);
        }

        if (fired is not null)
        {
            BindSameAlertKey(command, fired);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadHistoryRow(reader) : null;
    }

    /// <summary>The one server a link's <c>server</c> text names exactly, for a server the enabled registry does not resolve
    /// (disabled or removed): a registry row, or a stored history row in the match window, whose name or id is that text.
    /// Null when none, or when more than one server carries it. $1 the text, $2 window start, $3 window end.</summary>
    private const string LinkedServerSql = @"
SELECT linked.server_id
FROM
(
    SELECT server_id
    FROM servers
    WHERE lower(server_name) = lower($1)
    OR    lower(display_name) = lower($1)
    OR    server_id::text = $1
    UNION
    SELECT server_id
    FROM config_alert_log
    WHERE alert_time > $2
    AND   alert_time <= $3
    AND   server_id <> 0
    AND  (lower(server_name) = lower($1) OR server_id::text = $1)
) AS linked
LIMIT 2";

    public static async Task<int?> FindLinkedServerIdAsync(
        NpgsqlDataSource postgres, string linkServer, DateTime sinceUtc, DateTime untilUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LinkedServerSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddText(command, linkServer.Trim());
        DarlingMcpReadParameters.AddTimestamp(command, sinceUtc);
        DarlingMcpReadParameters.AddTimestamp(command, untilUtc);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var serverId = reader.GetInt32(0);
        return await reader.ReadAsync(cancellationToken) ? null : serverId;
    }

    /// <summary>
    /// The first later firing of a metric (#4755): the earliest row after <paramref name="anchorUtc"/> named exactly
    /// <paramref name="firingMetricName"/> and not at <paramref name="matchedAlertTimeUtc"/> (an alert is not its own re-fire).
    /// Same unwindowed, dismissed-included shape as <see cref="GetFirstResolutionAfterAsync"/>.
    /// </summary>
    public static Task<AlertHistoryReadRow?> GetFirstRefireAfterAsync(
        NpgsqlDataSource postgres, DateTime anchorUtc, DateTime untilUtc, int? serverId,
        string firingMetricName, DateTime? matchedAlertTimeUtc, CancellationToken cancellationToken = default) =>
        ReadFirstAlertAfterAsync(postgres, anchorUtc, untilUtc, serverId, new[] { firingMetricName }, matchedAlertTimeUtc, cancellationToken);

    /// <summary>The "newest firing at or before an alert" read (#8095): the LATEST row no later than the anchor ($1) whose stored
    /// <c>metric_name</c> is exactly $2, dismissed rows included, then <c>server_id = $3</c> when the server is known. The notebook
    /// reads it for a row that is itself a resolution, to name the firing that row closed.</summary>
    private const string NewestFiringAtOrBeforeHead = @"
SELECT" + AlertHistorySelectColumns + @"
FROM config_alert_log a
LEFT JOIN servers s ON s.server_id = a.server_id
WHERE a.alert_time <= $1
AND   a.metric_name = $2";

    private const string NewestFiringAtOrBeforeTail = @"
ORDER BY alert_time DESC
LIMIT 1";

    /// <summary>
    /// The newest firing of a metric at or before an alert (#8095): the latest row no later than <paramref name="anchorUtc"/>
    /// named exactly <paramref name="firingMetricName"/>, dismissed rows included, scoped to <paramref name="serverId"/> only
    /// when known. Null when none. Used for a row that is itself a resolution ("Blocking Cleared", "Server Restored"), where
    /// the firing it closed is the row of interest.
    /// </summary>
    public static async Task<AlertHistoryReadRow?> GetNewestFiringAtOrBeforeAsync(
        NpgsqlDataSource postgres, DateTime anchorUtc, int? serverId, string firingMetricName, CancellationToken cancellationToken = default,
        AlertHistoryReadRow? resolution = null)
    {
        var sql = NewestFiringAtOrBeforeHead
            + (serverId.HasValue ? "\nAND   a.server_id = $3" : "")
            + (resolution is null ? "" : SameAlertKeyClause(serverId.HasValue ? 4 : 3))
            + NewestFiringAtOrBeforeTail;
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, anchorUtc);
        DarlingMcpReadParameters.AddNullableText(command, firingMetricName);
        if (serverId.HasValue)
        {
            DarlingMcpReadParameters.AddInt(command, serverId.Value);
        }

        if (resolution is not null)
        {
            BindSameAlertKey(command, resolution);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadHistoryRow(reader) : null;
    }

    private static async Task<AlertHistoryReadRow?> ReadFirstAlertAfterAsync(
        NpgsqlDataSource postgres, DateTime anchorUtc, DateTime untilUtc, int? serverId,
        IReadOnlyList<string> metricNames, DateTime? excludedAlertTimeUtc, CancellationToken cancellationToken)
    {
        if (metricNames.Count == 0)
        {
            return null;
        }

        await using var command = postgres.CreateCommand(FirstAlertAfterSql(serverId.HasValue, excludedAlertTimeUtc.HasValue));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, anchorUtc);
        DarlingMcpReadParameters.AddTimestamp(command, untilUtc);
        var names = new string[metricNames.Count];
        for (var i = 0; i < names.Length; i++)
        {
            names[i] = metricNames[i];
        }

        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names });
        if (serverId.HasValue)
        {
            DarlingMcpReadParameters.AddInt(command, serverId.Value);
        }

        if (excludedAlertTimeUtc.HasValue)
        {
            DarlingMcpReadParameters.AddTimestamp(command, excludedAlertTimeUtc.Value);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ReadHistoryRow(reader) : null;
    }

    /// <summary>How many dismissed rows the window (and server scope) holds — the rows the default read hides.
    /// See <see cref="DismissedAlertCountSql"/>.</summary>
    public static async Task<long> CountDismissedAlertsAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, DateTime untilUtc, int? serverId, AlertHistoryFilter? filter = null, CancellationToken cancellationToken = default)
    {
        filter ??= AlertHistoryFilter.None;
        await using var command = postgres.CreateCommand(filter.Apply(serverId.HasValue ? DismissedAlertCountSql : DismissedAlertCountAllServersSql, "metric_name"));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, sinceUtc);
        DarlingMcpReadParameters.AddTimestamp(command, untilUtc);
        if (serverId.HasValue)
        {
            DarlingMcpReadParameters.AddInt(command, serverId.Value);
        }
        DarlingMcpReadParameters.AddNullableText(command, filter.MetricName);
        filter.BindServerScope(command);

        var count = await command.ExecuteScalarAsync(cancellationToken);
        return count is long l ? l : Convert.ToInt64(count, System.Globalization.CultureInfo.InvariantCulture);
    }

    /* ─────────────────────────── alert settings ─────────────────────────── */

    /// <summary>The single global alert-settings row the service hot-swaps into <c>DarlingAlertSettings</c> —
    /// the alert engine toggles/thresholds, delivery mode, and scheduled-analysis cadence. Mirror of the
    /// viewer's <c>AlertSettingsRow</c> (only the store-honored fields).</summary>
    public sealed record AlertSettingsReadRow(
        bool Enabled, bool CpuEnabled, int CpuThresholdPercent, string CpuMode,
        bool BlockingEnabled, int BlockingCountThreshold, bool DeadlockEnabled, int DeadlockCountThreshold,
        bool PoisonWaitEnabled, int PoisonWaitThresholdMs, bool LongRunningQueryEnabled, int LongRunningQueryThresholdMinutes,
        bool TempDbSpaceEnabled, int TempDbSpaceThresholdPercent, bool LowDiskEnabled, int LowDiskThresholdPercent, int LowDiskThresholdGb,
        bool LongRunningJobEnabled, int LongRunningJobMultiplier, bool FailedJobEnabled, int FailedJobLookbackMinutes,
        int CooldownMinutes, IReadOnlyList<string> ExcludedDatabases, bool AnalysisEnabled, int AnalysisIntervalMinutes,
        bool AnalysisNotificationsEnabled, double AnalysisNotifySeverity, string DeliveryMode, int PerEventMax,
        int LongRunningQueryMaxResults, bool LongRunningQueryExcludeSpServerDiagnostics, bool LongRunningQueryExcludeWaitFor,
        bool LongRunningQueryExcludeBackups, bool LongRunningQueryExcludeMiscWaits, bool LongRunningQueryExcludeCdc,
        bool NotifyConnectionChanges,
        bool NotifyConnectionDownAtStartup,
        int ConnectionRefireMinutes,
        bool NotifyAgHealth,
        int AgLagAlertSeconds,
        long AgRedoQueueAlertKb,
        int AgDisconnectRefireMinutes,
        int BlockingWaitSecondsThreshold,
        bool PvsEnabled,
        int PvsThresholdPercent,
        int PvsFloorGb,
        bool DatabaseStateEnabled,
        int SelfDiskFreeWarnPercent,
        int CollectionStaleMinutes,
        int CollectionFailureThreshold,
        int DiskCriticalFreePercent,
        int DiskCriticalFreeGb,
        int AnalysisNotifyCooldownMinutes,
        int StoreJobCadenceWarnPercent,
        /* #2391 (V79, #2349's knobs): APPENDED, never inserted — every field above is positional and read
           by ordinal, so placing these anywhere but the end would silently re-map all of them. */
        bool FileGrowthEnabled,
        int FileGrowthRiseMb,
        int FileGrowthVolumePercent,
        int FileGrowthLookbackMinutes,
        /* #3297 (V119): the Retention Held tiers. APPENDED for the reason stated above. */
        double RetentionHoldWarnRatio,
        double RetentionHoldCriticalRatio,
        /* #3368 (V120): the deadlock health band's tiers, in deadlocks per hour. APPENDED, same reason. */
        double DeadlockWarnPerHour,
        double DeadlockCriticalPerHour,
        /* #3444 (V122): the PostgreSQL Deadlocks/Blocking count thresholds. APPENDED, same reason. These
           are NOT BlockingCountThreshold/DeadlockCountThreshold above — those are the SQL Server figures,
           and the two engines carry separate calibrations on purpose (see the V122 rung). */
        int PgDeadlockCountThreshold,
        int PgBlockingCountThreshold,
        /* #3466 (V124): the fleet sweep's cadence knobs. APPENDED, same reason. Darling-only: Lite has
           no fleet to sweep, so McpAlertSettingsKeyTests records the omitted group as a decision. */
        bool FleetSweepEnabled,
        int FleetSweepIntervalMinutes,
        /* #3528 (V126): the Store Disk Pressure warning's GB floor. APPENDED, same reason. */
        int SelfDiskFreeWarnGb,
        /* #3653 (A5, Q5): the Long-Running Query opt-out knob's two lists — program_name PREFIXES and exact
           logins (text[], the excluded_databases shape; V135, DEFAULT the production read's seeds). APPENDED,
           same reason. */
        IReadOnlyList<string> LongRunningQueryExcludedProgramNamePrefixes,
        IReadOnlyList<string> LongRunningQueryExcludedLogins,
        /* #3712 (V137): the uncorroborated-finding route knob's STORE half — the raw column, nullable, where
           NULL means "not set in the store; darling.json's analysis.uncorroboratedRoute governs". APPENDED,
           same reason. Carried RAW rather than resolved so the payload builder can say which of the knob's two
           homes decided (DarlingAlertSettings.ResolveUncorroboratedRoute takes this beside the published file
           value) and so a store whose CHECK was dropped reports the same fall-through the service applied. */
        string? AnalysisUncorroboratedRoute,
        /* #5641 (V177): the Runnable Queue alert's switch and its two bars (runnable tasks per scheduler, averaged over the
           last 5 minutes' collections, or the newest 3 inside 10 minutes), NOT NULL in the store. APPENDED, same reason. Carried as stored: the payload reports them
           through RunnableQueueEvaluator.ClampBars, the way the engine reads them. */
        bool RunnableQueueEnabled,
        int RunnableQueueWarningPerScheduler,
        int RunnableQueueCriticalPerScheduler,
        /* #5640 (V179): the Client Timeouts alert's switch (ON by default since V216) and its two bars (client attentions per minute over the
           attention collector's last runs), NOT NULL in the store. APPENDED, same reason. Carried as stored: the payload reports the
           bars through AttentionEvaluator.ClampBars, the way the engine reads them. */
        bool ClientTimeoutsEnabled,
        int ClientTimeoutsWarningPerMinute,
        int ClientTimeoutsCriticalPerMinute,
        /* #6098 (V200): the Volume Free Space alert's fleet-wide excluded mount points (text[] NOT NULL, the excluded_databases
           shape). APPENDED, same reason. */
        IReadOnlyList<string> ExcludedVolumes,
        /* #5736 (V211): the relative Client Timeouts bars' two multiples (integer NOT NULL, defaults 3 and 10). APPENDED, same reason. */
        int ClientTimeoutsWarningMultiple,
        int ClientTimeoutsCriticalMultiple,
        /* #6874 (V222): the Agent Alert Gaps switch (boolean NOT NULL, default off). APPENDED, same reason. */
        bool AgentAlertGapsEnabled,
        /* #6873 (V223): the three database protection alert switches (boolean NOT NULL, default off). APPENDED, same reason. */
        bool BackupOverdueEnabled,
        bool LogBackupOverdueEnabled,
        bool CheckDbOverdueEnabled,
        /* #6875 (V224): the Identity Capacity switch (boolean NOT NULL, default off) and its warning and critical bars (integer NOT NULL, 70 and 90). APPENDED, same reason. */
        bool IdentityCapacityEnabled,
        int IdentityCapacityWarningPercent,
        int IdentityCapacityCriticalPercent,
        /* #6927 (V228): the four blocking band tiers (double precision NOT NULL, 5, 20 waits per hour and 10, 60 seconds). */
        double BlockingWarnPerHour,
        double BlockingCriticalPerHour,
        double BlockingWarnWaitSeconds,
        double BlockingCriticalWaitSeconds,
        /* #7028 (V230): the two blocking band snapshot wait tiers (double precision NOT NULL, 0 means the tier is off). */
        double BlockingWarnSnapshotWaitSeconds,
        double BlockingCriticalSnapshotWaitSeconds,
        /* #7041 (V232): the Daily Health Report's switch (boolean NOT NULL, default off), send time (time NOT NULL, 07:00, carried as HH:mm), zone (text, NULL = the service host's zone) and title (text, NULL = the shipped title). */
        bool DailyReportEnabled,
        string DailyReportSendAt,
        string? DailyReportTimeZone,
        string? DailyReportTitle,
        /* #7611 (V245): the three Database Protection ages (integer NOT NULL: 168 hours, 60 minutes, 336 hours). APPENDED, same reason. */
        int BackupOverdueThresholdHours,
        int LogBackupOverdueThresholdMinutes,
        int CheckDbOverdueThresholdHours,
        /* #8881 (V269): the TempDB Log Space switch and bar. APPENDED, same reason. */
        bool TempDbLogSpaceEnabled,
        int TempDbLogSpaceThresholdPercent,
        /* #8882 (V270): the TempDB Growth Fit switch (boolean NOT NULL DEFAULT TRUE). APPENDED, same reason. */
        bool TempDbGrowthFitEnabled,
        /* #8884 (V271): the Instance Restarted and Memory Dumps switches (boolean NOT NULL, default on). APPENDED, same reason. */
        bool InstanceRestartedEnabled,
        bool MemoryDumpsEnabled,
        /* #9000 (V276): the Store Growth switch and its two floors in GB. APPENDED, same reason. */
        bool SelfStoreGrowthEnabled,
        int SelfStoreGrowthFloorGb,
        int SelfStoreGrowthObjectFloorGb,
        /* #8890 (V328): the Severe Error switch (boolean NOT NULL DEFAULT FALSE). APPENDED, same reason. */
        bool SevereErrorEnabled,
        /* #10153 (V342): the Wait Pile-up switch, its two bars (active requests on one wait type in every collection of the window) and the
           window in minutes, NOT NULL in the store. APPENDED, same reason. Carried as stored: the payload reports them the way the engine reads them. */
        bool WaitPileupEnabled,
        int WaitPileupWarningRequests,
        int WaitPileupCriticalRequests,
        int WaitPileupWindowMinutes,
        /* #10165 (V352): the Long-Running Job alert's absolute limit in minutes, 0 off. APPENDED, same reason. */
        int LongRunningJobMaxMinutes = 0,
        /* #1119 (V363): the Report Failure switch and its lookback in minutes, NOT NULL in the store. APPENDED, same reason. Carried as stored. */
        bool ReportFailureEnabled = false,
        int ReportFailureLookbackMinutes = ReportFailureAlert.DefaultLookbackMinutes);

    /// <summary>The single global alert-settings row (id=1), the viewer's <c>AlertSettingsSelectSql</c>. Columns are in the
    /// order the service reads them (<c>StoreConfigProvider</c>). <c>AlertSettingsColumnReadLiveTests</c>
    /// checks each column against the positional read, so no numeral is kept here.</summary>
    public const string AlertSettingsSelectSql = @"
SELECT enabled, cpu_enabled, cpu_threshold_percent, cpu_mode, blocking_enabled, blocking_count_threshold,
       deadlock_enabled, deadlock_count_threshold, poison_wait_enabled, poison_wait_threshold_ms,
       long_running_query_enabled, long_running_query_threshold_minutes, tempdb_space_enabled,
       tempdb_space_threshold_percent, low_disk_enabled, low_disk_threshold_percent, low_disk_threshold_gb,
       long_running_job_enabled, long_running_job_multiplier, failed_job_enabled, failed_job_lookback_minutes,
       cooldown_minutes, excluded_databases, analysis_enabled, analysis_interval_minutes,
       analysis_notifications_enabled, analysis_notify_severity, delivery_mode, per_event_max,
       long_running_query_max_results, long_running_query_exclude_sp_server_diagnostics,
       long_running_query_exclude_wait_for, long_running_query_exclude_backups,
       long_running_query_exclude_misc_waits, long_running_query_exclude_cdc, notify_connection_changes,
       notify_connection_down_at_startup, connection_refire_minutes,
       notify_ag_health, ag_lag_alert_seconds, ag_redo_queue_alert_kb,
       ag_disconnect_refire_minutes, blocking_wait_seconds_threshold, pvs_enabled, pvs_threshold_percent,
       pvs_floor_gb, database_state_enabled,
       self_disk_free_warn_percent, collection_stale_minutes, collection_failure_threshold,
       disk_critical_free_percent, disk_critical_free_gb, analysis_notify_cooldown_minutes,
       store_job_cadence_warn_percent,
       file_growth_enabled, file_growth_rise_mb, file_growth_volume_percent, file_growth_lookback_minutes,
       retention_hold_warn_ratio, retention_hold_critical_ratio,
       deadlock_warn_per_hour, deadlock_critical_per_hour,
       pg_deadlock_count_threshold, pg_blocking_count_threshold,
       fleet_sweep_enabled, fleet_sweep_interval_minutes,
       self_disk_free_warn_gb,
       long_running_query_excluded_program_name_prefixes, long_running_query_excluded_logins,
       analysis_uncorroborated_route,
       runnable_queue_enabled, runnable_queue_warning_per_scheduler, runnable_queue_critical_per_scheduler,
       client_timeouts_enabled, client_timeouts_warning_per_minute, client_timeouts_critical_per_minute,
       excluded_volumes,
       client_timeouts_warning_multiple, client_timeouts_critical_multiple,
       agent_alert_gaps_enabled, backup_overdue_enabled, log_backup_overdue_enabled, checkdb_overdue_enabled,
       identity_capacity_enabled, identity_capacity_warning_percent, identity_capacity_critical_percent,
       blocking_warn_per_hour, blocking_critical_per_hour, blocking_warn_wait_seconds, blocking_critical_wait_seconds,
       blocking_warn_snapshot_wait_seconds, blocking_critical_snapshot_wait_seconds,
       daily_report_enabled, daily_report_send_at, daily_report_time_zone, daily_report_title,
       backup_overdue_threshold_hours, log_backup_overdue_threshold_minutes, checkdb_overdue_threshold_hours,
       tempdb_log_space_enabled, tempdb_log_space_threshold_percent,
       tempdb_growth_fit_enabled,
       instance_restarted_enabled, memory_dumps_enabled,
       self_store_growth_enabled, self_store_growth_floor_gb, self_store_growth_object_floor_gb,
       severe_error_enabled,
       wait_pileup_enabled, wait_pileup_warning_requests, wait_pileup_critical_requests, wait_pileup_window_minutes,
       long_running_job_max_minutes,
       report_failure_enabled, report_failure_lookback_minutes
FROM config_alert_settings
WHERE id = 1";

    /// <summary>Reads the single global alert-settings row, or null when the store has not seeded it yet
    /// (a pre-control-plane store, or the service has not started). Takes the caller's connection and
    /// transaction rather than the data source, so it cannot be invoked outside the shared snapshot
    /// <see cref="GetAlertConfigurationAsync"/> establishes — see there for why that matters.</summary>
    private static async Task<AlertSettingsReadRow?> ReadAlertSettingsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        await using var command = new NpgsqlCommand(AlertSettingsSelectSql, connection) { Transaction = transaction };
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new AlertSettingsReadRow(
            reader.GetBoolean(0), reader.GetBoolean(1), reader.GetInt32(2), reader.GetString(3),
            reader.GetBoolean(4), reader.GetInt32(5), reader.GetBoolean(6), reader.GetInt32(7),
            reader.GetBoolean(8), reader.GetInt32(9), reader.GetBoolean(10), reader.GetInt32(11),
            reader.GetBoolean(12), reader.GetInt32(13), reader.GetBoolean(14), reader.GetInt32(15), reader.GetInt32(16),
            reader.GetBoolean(17), reader.GetInt32(18), reader.GetBoolean(19), reader.GetInt32(20),
            reader.GetInt32(21), reader.IsDBNull(22) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(22),
            reader.GetBoolean(23), reader.GetInt32(24), reader.GetBoolean(25), reader.GetDouble(26),
            reader.GetString(27), reader.GetInt32(28), reader.GetInt32(29), reader.GetBoolean(30),
            reader.GetBoolean(31), reader.GetBoolean(32), reader.GetBoolean(33), reader.GetBoolean(34),
            reader.GetBoolean(35),
            /* V33 (#1659) at 36-37, V35 (#991) at 38-40, V37 (#1696) at 41, V40 (#1839) at 42,
               V48 (#1984) at 43-45, database-state alert master switch (V49) at 46. */
            reader.GetBoolean(36), reader.GetInt32(37),
            reader.GetBoolean(38), reader.GetInt32(39), reader.GetInt64(40),
            reader.GetInt32(41),
            reader.GetInt32(42),
            reader.GetBoolean(43), reader.GetInt32(44), reader.GetInt32(45),
            reader.GetBoolean(46),
            /* #2107 threshold knobs (V55) at 47–52; #2136 cadence-warn knob (V57) at 53. */
            reader.GetInt32(47), reader.GetInt32(48), reader.GetInt32(49),
            reader.GetInt32(50), reader.GetInt32(51), reader.GetInt32(52),
            reader.GetInt32(53),
            /* #2391: V79 file-growth knobs at 54–57. */
            reader.GetBoolean(54), reader.GetInt32(55), reader.GetInt32(56), reader.GetInt32(57),
            /* #3297: V119 Retention Held tiers at 58–59. */
            reader.GetDouble(58), reader.GetDouble(59),
            /* #3368: V120 deadlock-rate band tiers at 60–61. */
            reader.GetDouble(60), reader.GetDouble(61),
            /* #3444: V122 PostgreSQL Deadlocks/Blocking count thresholds at 62–63. */
            reader.GetInt32(62), reader.GetInt32(63),
            /* #3466: V124 fleet-sweep cadence knobs at 64–65. */
            reader.GetBoolean(64), reader.GetInt32(65),
            /* #3528: V126 store-disk-warn GB floor at 66. */
            reader.GetInt32(66),
            /* #3653 (A5, Q5): the Long-Running Query opt-out lists at 67–68. */
            reader.IsDBNull(67) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(67),
            reader.IsDBNull(68) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(68),
            /* #3712 (V137): the route knob's store half at 69 — NULL is the expected reading on every store that
               has not had a route written, not a mid-migration guard. */
            reader.IsDBNull(69) ? null : reader.GetString(69),
            /* #5641 (V177): the Runnable Queue switch and bars at 70-72. */
            reader.GetBoolean(70), reader.GetInt32(71), reader.GetInt32(72),
            /* #5640 (V179): the Client Timeouts switch and bars at 73-75. */
            reader.GetBoolean(73), reader.GetInt32(74), reader.GetInt32(75),
            /* #6098 (V200): the excluded mount points at 76. */
            reader.IsDBNull(76) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(76),
            /* #5736 (V211): the multiples at 77-78. */
            reader.GetInt32(77), reader.GetInt32(78),
            /* #6874 (V222): the Agent Alert Gaps switch at 79. #6873 (V223): the three database protection switches at 80-82. */
            reader.GetBoolean(79), reader.GetBoolean(80), reader.GetBoolean(81), reader.GetBoolean(82),
            /* #6875 (V224): the Identity Capacity switch and bars at 83-85. */
            reader.GetBoolean(83), reader.GetInt32(84), reader.GetInt32(85),
            /* #6927 (V228): the four blocking band tiers at 86-89. */
            reader.GetDouble(86), reader.GetDouble(87), reader.GetDouble(88), reader.GetDouble(89),
            /* #7028 (V230): the two blocking band snapshot wait tiers at 90-91. */
            reader.GetDouble(90), reader.GetDouble(91),
            /* #7041 (V232): the Daily Health Report switch, send time, zone and title at 92-95. */
            reader.GetBoolean(92),
            PerformanceMonitor.Darling.Service.Reports.DailyHealthReportSettings.FormatSendAt(TimeOnly.FromTimeSpan(reader.GetTimeSpan(93))),
            reader.IsDBNull(94) ? null : reader.GetString(94),
            reader.IsDBNull(95) ? null : reader.GetString(95),
            /* #7611 (V245): the three Database Protection ages at 96-98. */
            reader.GetInt32(96), reader.GetInt32(97), reader.GetInt32(98),
            /* #8881 (V269): the TempDB Log Space switch and bar at 99-100. */
            reader.GetBoolean(99), reader.GetInt32(100),
            /* #8882 (V270): the TempDB Growth Fit switch at 101. */
            reader.GetBoolean(101),
            /* #8884 (V271): the Instance Restarted and Memory Dumps switches at 102-103. */
            reader.GetBoolean(102), reader.GetBoolean(103),
            /* #9000 (V276): the Store Growth switch and its two floors at 104-106. */
            reader.GetBoolean(104), reader.GetInt32(105), reader.GetInt32(106),
            /* #8890 (V328): the Severe Error switch at 107. */
            reader.GetBoolean(107),
            /* #10153 (V342): the Wait Pile-up switch, bars and window at 108-111. */
            reader.GetBoolean(108), reader.GetInt32(109), reader.GetInt32(110), reader.GetInt32(111), reader.GetInt32(112),
            /* #1119 (V363): the Report Failure switch and lookback at 113-114. */
            reader.GetBoolean(113), reader.GetInt32(114));
    }

    /* ─────────────────────── delivery cooldown (a SECOND config table) ─────────────────────── */

    /// <summary>The per-fingerprint delivery cooldown the notification paths throttle on (<c>WebhookAlertService</c> and
    /// <c>EmailSendCore</c> pass it to <c>IncidentCooldown</c>), stored as <c>config_notification.email_cooldown_minutes</c>.
    /// Reported and accepted as <c>delivery.cooldown_minutes</c>: one number governs every channel, so a headless deployment
    /// with no SMTP is still throttled by it.
    /// <para>A separate read because this is the one alert-control-plane column not on <c>config_alert_settings</c>. The SELECT
    /// is exactly one non-secret column, deliberately: <c>config_notification</c> holds the SMTP password and bearer URLs, the
    /// section-6 ACL (<c>DarlingManagedRoles.ViewerRestrictedConfigTables</c>) carves them from <c>mcp</c>, and column-level
    /// denial fails the whole TABLE read with 42501 if one carved column is named (#2293/#2298).
    /// <c>McpConfigReadAvoidsSecretColumnsTests</c> pins that this SELECT names no carved column.</para></summary>
    public const string DeliveryCooldownSelectSql = @"
SELECT email_cooldown_minutes,
       slack_send_resolutions, teams_send_resolutions, generic_send_resolutions, email_send_resolutions
FROM config_notification
WHERE id = 1";

    /// <summary>The four per-channel "send resolutions" flags (V187, #5825), as get_alert_settings reports them under
    /// <c>delivery.send_resolutions</c>. Non-secret columns of the same row, granted to the read roles.</summary>
    public sealed record SendResolutionsRead(bool Slack, bool Teams, bool Webhook, bool Email);

    /// <summary>The delivery half of the alert configuration: the delivery cooldown and the resolution flags.</summary>
    public sealed record DeliveryRead(int CooldownMinutes, SendResolutionsRead SendResolutions);

    /// <summary>Reads the delivery cooldown, or null when the store has no notification row. Null is a
    /// distinct answer rather than the shipped 15: the service seeds this row and
    /// <c>config_alert_settings</c> in ONE pass, so "settings present, notification absent" is not a state
    /// the product produces, and reporting a number nobody wrote would claim a reading never taken.</summary>
    private static async Task<DeliveryRead?> ReadDeliveryAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        await using var command = new NpgsqlCommand(DeliveryCooldownSelectSql, connection) { Transaction = transaction };
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
        {
            return null;
        }

        return new DeliveryRead(
            reader.GetInt32(0),
            new SendResolutionsRead(reader.GetBoolean(1), reader.GetBoolean(2), reader.GetBoolean(3), reader.GetBoolean(4)));
    }

    /// <summary>Both halves of the alert configuration, read in ONE snapshot: the settings row and the
    /// delivery cooldown that lives on the other table. Either may be null when the store has not seeded
    /// that singleton yet.</summary>
    public sealed record AlertConfigurationRead(AlertSettingsReadRow? Settings, DeliveryRead? Delivery);

    /// <summary>
    /// The alert configuration across both config tables under one snapshot.
    /// <para>Two independent reads would let an <c>update_alert_settings</c> commit land between them and return a payload mixing
    /// pre- and post-update state, such as a stale <c>cooldown_minutes</c> beside a fresh <c>delivery.cooldown_minutes</c>.</para>
    /// <para>REPEATABLE READ is the whole mechanism: under READ COMMITTED PostgreSQL takes a fresh snapshot per statement, so a
    /// default transaction around two SELECTs changes nothing. The two single-table reads are private and take this method's
    /// connection and transaction, so the split cannot return by calling one alone.</para>
    /// <para>Read-only, so the transaction is disposed rather than committed.</para>
    /// </summary>
    public static async Task<AlertConfigurationRead> GetAlertConfigurationAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(
            System.Data.IsolationLevel.RepeatableRead, cancellationToken);

        var settings = await ReadAlertSettingsAsync(connection, transaction, cancellationToken);
        var delivery = await ReadDeliveryAsync(connection, transaction, cancellationToken);

        return new AlertConfigurationRead(settings, delivery);
    }

    /// <summary>
    /// The same two-table read over a transaction the caller owns (#6403): <c>update_alert_settings</c> reads inside its own
    /// write transaction after locking the rows it updates, so the <c>previous</c> it reports is exactly what the write replaced.
    /// <para>This is not one snapshot: the caller's transaction is READ COMMITTED, so the two reads can see different commits.
    /// That is correct only because the caller locks (FOR UPDATE) the tables it writes and projects only fields from what it
    /// updates. A caller reporting a field from a table it did not lock breaks that.</para>
    /// </summary>
    public static async Task<AlertConfigurationRead> GetAlertConfigurationAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken = default)
    {
        var settings = await ReadAlertSettingsAsync(connection, transaction, cancellationToken);
        var delivery = await ReadDeliveryAsync(connection, transaction, cancellationToken);

        return new AlertConfigurationRead(settings, delivery);
    }
}
