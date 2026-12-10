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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One Alerts-tab row over <c>config_alert_log</c>, mirroring Lite's <c>AlertHistoryRow</c>
/// (Lite/Services/LocalDataService.AlertHistory.cs): the same metric-keyed value formatting
/// (#1134), the same shared <see cref="AlertDeliveryStatus.Describe"/> behind
/// <see cref="StatusDisplay"/> (differing only in the tray answer each SKU gives it), and the shared
/// <see cref="AlertHistoryRowSeverity"/> / <see cref="AlertMetricClassifier"/> pair for critical/warning/resolved
/// row emphasis (the tier the alert fired at where the row carries it, the name otherwise). Carries
/// <see cref="ServerId"/> + <see cref="ServerName"/> so the all-servers Alert History surface (W2a)
/// can show a Server column and key the dismiss write on (alert_time, server_id, metric_name).
/// Darling has no parquet archive tier, so there is no <c>Source</c>/<c>IsArchived</c> split — every
/// row is live and dismissable.
/// </summary>
public sealed class ViewerAlertRow
{
    /// <summary>Stored naive-UTC alert time.</summary>
    public required DateTime AlertTime { get; init; }

    /// <summary>The server the alert fired for (dismiss keys on it; the Server column shows the name).</summary>
    public int ServerId { get; init; }

    /// <summary>The server's registry display name where the row's server is registered, else the stored name
    /// (the Server column).</summary>
    public string ServerName { get; init; } = "";

    /// <summary>The spelling the alert log STORED for the server (an analysis alert stores the storage name,
    /// an engine alert the display name). Mute rules are authored from and judged against this spelling, so
    /// <see cref="ToMuteContext"/> uses it, not <see cref="ServerName"/>.</summary>
    public string StoredServerName { get; init; } = "";

    public required string MetricName { get; init; }

    public required double CurrentValue { get; init; }

    public required double ThresholdValue { get; init; }

    public required bool AlertSent { get; init; }

    public required string NotificationType { get; init; }

    public string? SendError { get; init; }

    public required bool Muted { get; init; }

    public string? DetailText { get; init; }

    public string? ContextJson { get; init; }

    /// <summary>#5825 (V187): when a resolution's send delivered (UTC); null on every other row.</summary>
    public DateTime? ResolutionSentAt { get; init; }

    /// <summary>#5825: the channels a resolution went to, or would have gone to when muted; null on every other row.</summary>
    public string? ResolutionChannels { get; init; }

    /// <summary>#5825: <c>sent</c>, <c>failed: ...</c>, <c>muted</c> or <c>route deleted or disabled: ...</c>; null on every
    /// other row.</summary>
    public string? ResolutionOutcome { get; init; }

    /// <summary>The resolution's send in one cell (#5825): "sent (Slack,Email)", "muted (Slack)"; blank on any other row.</summary>
    public string ResolutionDisplay => ResolutionOutcome is null
        ? ""
        : string.IsNullOrEmpty(ResolutionChannels) ? ResolutionOutcome : $"{ResolutionOutcome} ({ResolutionChannels})";

    /// <summary>The resolution's send time for the details window, in UTC; blank when nothing delivered.</summary>
    public string ResolutionSentAtDisplay =>
        ResolutionSentAt is { } sent ? sent.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + " UTC" : "";

    /// <summary>This row's own server's clock (its time zone where one is known, else its UTC offset; the viewer
    /// machine's offset while none is collected), set by <see cref="ViewerDataService.GetAlertHistoryAsync"/>
    /// from the fleet's clocks, which it reads at most once per <see cref="ViewerDataService.AlertClockLifetime"/>
    /// (#4766). The all-servers list holds rows of many servers, so each converts on
    /// its own clock and not on the active server tab's. Null (a row built without one) falls back to the active
    /// server's clock.</summary>
    public ServerClock? Clock { get; init; }

    /// <summary>Stored naive-UTC; shown in the viewer's time display mode (Server/Local/UTC), Server on this row's
    /// own server's clock (<see cref="Clock"/>). An alert in the repeated hour after a fall-back reads the same wall
    /// time in both of its occurrences, so it takes a space and its UTC offset ("2026-11-01 01:30:00 -05:00"), as
    /// Lite's alert row and <see cref="ViewerTimeHelper.FormatForDisplay(DateTime, string)"/> do for the other
    /// grids (#4766).</summary>
    public string TimeLocal => ViewerTimeHelper.FormatForDisplay(
        AlertTime, ViewerTimeHelper.DisplayZoneFor(
            MultiServerTime.EffectiveMode(ViewerTimeHelper.CurrentDisplayMode, MixedServers), Clock ?? ViewerTimeHelper.ActiveServerClock),
        "yyyy-MM-dd HH:mm:ss");

    /// <summary>A stored naive-UTC instant of another row on this row's server, in the same display zone as <see cref="TimeLocal"/>
    /// (#7084 part 4: the attached findings of an engine alert read on the alert's own clock).</summary>
    public string FormatSameZone(DateTime storedUtc) => ViewerTimeHelper.FormatForDisplay(
        storedUtc, ViewerTimeHelper.DisplayZoneFor(
            MultiServerTime.EffectiveMode(ViewerTimeHelper.CurrentDisplayMode, MixedServers), Clock ?? ViewerTimeHelper.ActiveServerClock),
        "yyyy-MM-dd HH:mm:ss");

    /// <summary>True when the list this row sits in holds rows of several servers (#6137), set by
    /// <see cref="ViewerDataService.GetAlertHistoryWindowAsync"/>. Server time cannot apply across servers, so the row then
    /// reads in the viewer's local time like every other row of the list (<see cref="MultiServerTime"/>).</summary>
    public bool MixedServers { get; set; }

    public string CurrentValueDisplay => AlertMetricClassifier.FormatHistoryValue(MetricName, CurrentValue);

    public string ThresholdValueDisplay => AlertMetricClassifier.FormatHistoryValue(MetricName, ThresholdValue);

    /// <summary>
    /// The operator-facing delivery status, from the one shared renderer both SKUs use.
    /// <c>producerHadTrayChannel: false</c>: this store is written by the HEADLESS service, which has no
    /// tray and no toast code, so a stored <c>tray</c> asserts nothing that happened and must not read as
    /// "Shown". The copy this replaces did read it that way, and with no SMTP configured its email arm
    /// never ran — so every fired alert showed as "Shown" and every resolution as "Delivered", neither of
    /// which had occurred.
    ///
    /// <para>The answer is about the PRODUCER, not this app: the viewer has its own
    /// <c>AlertToastCoordinator</c> and does raise toasts, but it did not write these rows.</para>
    /// </summary>
    public string StatusDisplay =>
        AlertDeliveryStatus.Describe(AlertSent, NotificationType, SendError, producerHadTrayChannel: false);

    public bool IsResolved => AlertMetricClassifier.IsResolution(MetricName);

    /* #3539 A8e: the emphasis is the tier the alert FIRED at, read off ContextJson, with the by-name
       classifier only for rows that carry none — Lite's row, the web alerts page and get_alert_history make
       the same call through AlertHistoryRowSeverity, whose summary states why the fallback still exists. */
    public bool IsCritical => AlertHistoryRowSeverity.IsCritical(MetricName, ContextJson);

    public bool IsWarning => AlertHistoryRowSeverity.IsWarning(MetricName, ContextJson);

    /// <summary>#10092: the row's severity in words, so the tint is not the only thing that says it.</summary>
    public string SeverityDisplay => _severityDisplay ??= AlertHistoryRowSeverity.Word(MetricName, ContextJson);

    /* The Severity column is sortable and filterable, so the grid reads the word about n log n times per sort and again after
       every refresh. It comes off the context JSON, so parse once per row, like RoutingReason below. */
    private string? _severityDisplay;

    /* #7124: why the alert was held for the digest or paged, the status text's tooltip (the web's alerts.js does the same).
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

    /* #5642: how old the newest sample was when the alert FIRED, the Newest Sample column. Read off the persisted context
       (the carrier the engine stamped), never measured against the clock now; empty on a row without one, as Lite's row. */
    public AlertNewestSample? NewestSample => AlertContextSerializer.TryReadNewestSample(ContextJson);

    public string NewestSampleDisplay =>
        AlertDetailText.SampleAgeLine(NewestSample) ?? "";

    /// <summary>
    /// This row as the <see cref="AlertMuteContext"/> a <see cref="MuteRule"/> is judged against — the SAME
    /// server name and metric name the row carries (so a rule keyed on them matches this row by construction,
    /// whatever spelling the producing family used for <c>server_name</c>), plus the Database / Wait Type /
    /// Job Name / Query dimensions parsed out of the stored <see cref="DetailText"/> by
    /// <see cref="AlertMuteContext.PopulateFromDetailText"/>.
    ///
    /// <para>The ONE definition of "what does this alert row look like to a mute rule" on the viewer side
    /// (#3570). Both viewer consumers go through it: the Alert History tab's "Mute This Alert" pre-fill, which
    /// builds the rule an operator authors FROM a row, and the tray-toast filter in
    /// <see cref="AlertToastCoordinator"/>, which decides whether a rule already in force covers a row. Two
    /// hand-built contexts could drift — one parsing the detail text and one not — and then a rule authored
    /// from a row would suppress the service's channels but not the very toast it was authored from.</para>
    ///
    /// <para>The metric name is passed to the detail-text parse so a custom alert (<c>"Custom:&lt;id&gt;"</c>)
    /// skips it (#3309): its detail text is a user-authored name, not DMV label/value lines, and must not be
    /// able to forge a label line.</para>
    /// </summary>
    public AlertMuteContext ToMuteContext()
    {
        var context = new AlertMuteContext
        {
            /* Ids are signed hashes: only 0 means "no id". */
            ServerId = ServerId != 0 ? ServerId : null,
            ServerName = StoredServerName.Length > 0 ? StoredServerName : ServerName,
            MetricName = MetricName,
            /* An external alert's source rides its metric name (#5654), so a rule that names a source covers the toast too. */
            ExternalSource = AlertMuteContext.ExternalSourceOf(MetricName),
        };
        context.PopulateFromDetailText(DetailText, MetricName);
        return context;
    }
}

public sealed partial class ViewerDataService
{
    /* The alert-history reads — Lite's GetAlertHistoryAsync query adapted to Darling's config_alert_log
       (no source column and no archive tier, so no v_config_alert_log union; Darling rows are always
       "live"). Same dismissed = FALSE filter, newest first, windowed on alert_time. Two shapes mirror
       Lite: one scoped to a server, one across ALL servers (the Alert History default). Both SELECT
       server_id + server_name so the grid's Server column and the dismiss key have them. */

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
    a.resolution_outcome";

    /// <summary>Per-server read. $1 window start, $2 server_id, $3 limit, $4 window end, exclusive (naive UTC / int / int / naive UTC).
    /// The end (#5562) is what a finished calendar period or a typed range needs; a live window passes a far-future instant.</summary>
    public const string AlertHistorySql = @"
SELECT" + AlertHistorySelectColumns + @"
FROM config_alert_log a
LEFT JOIN servers s ON s.server_id = a.server_id
WHERE a.alert_time >= $1
AND   a.server_id = $2
AND   a.alert_time < $4
AND   a.dismissed = FALSE
ORDER BY a.alert_time DESC
LIMIT $3";

    /// <summary>All-servers read (the Alert History default). $1 window start, $2 limit, $3 window end, exclusive (naive UTC / int / naive UTC).</summary>
    public const string AlertHistoryAllServersSql = @"
SELECT" + AlertHistorySelectColumns + @"
FROM config_alert_log a
LEFT JOIN servers s ON s.server_id = a.server_id
WHERE a.alert_time >= $1
AND   a.alert_time < $3
AND   a.dismissed = FALSE
ORDER BY a.alert_time DESC
LIMIT $2";

    /// <summary>The "no end" instant a live window passes: far past any alert, inside the timestamp type's range.</summary>
    internal static readonly DateTime AlertWindowOpenEnd = new(9999, 12, 31, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>Window dismiss with an end (#5562), per server: $1 window start, $2 server_id, $3 window end (exclusive).
    /// The shared dismiss-all statement has no end, which is right for a window that runs to now; a finished period must
    /// dismiss only the rows it shows.</summary>
    internal const string DismissWindowForServerSql = @"
UPDATE config_alert_log
SET    dismissed = TRUE
WHERE  alert_time >= $1
AND    server_id = $2
AND    alert_time < $3
AND    dismissed = FALSE";

    /// <summary>Window dismiss with an end (#5562), every server: $1 window start, $2 window end (exclusive).</summary>
    internal const string DismissWindowAllServersSql = @"
UPDATE config_alert_log
SET    dismissed = TRUE
WHERE  alert_time >= $1
AND    alert_time < $2
AND    dismissed = FALSE";

    /// <summary>How long the alert-history reads serve the fleet's server clocks before reading them again
    /// (#4766). The shell polls the history on every refresh tick (30s by default, 10s at the fastest), and a
    /// server's clock only changes with a new <c>server_properties</c> row, which lands when the server connects
    /// and once a day after that. Five minutes is the longest a server added since the last read shows the
    /// viewer machine's offset in Server mode.</summary>
    internal static readonly TimeSpan AlertClockLifetime = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Recent alerts newest first, excluding dismissed rows — the Alert History tab's read. With no
    /// <paramref name="serverId"/> it aggregates ALL servers (the tab's default); with one it scopes to
    /// that server (the Server filter combo). Mirrors Lite's optional-serverId GetAlertHistoryAsync.
    /// </summary>
    public Task<List<ViewerAlertRow>> GetAlertHistoryAsync(
        DateTime sinceUtc, int? serverId = null, int limit = 500, CancellationToken cancellationToken = default)
        => GetAlertHistoryWindowAsync(sinceUtc, null, serverId, limit, cancellationToken);

    /// <summary><see cref="GetAlertHistoryAsync"/> over a window that may END before now (#5562): <paramref name="untilUtc"/> is
    /// exclusive, and null means the window runs to now.</summary>
    public async Task<List<ViewerAlertRow>> GetAlertHistoryWindowAsync(
        DateTime sinceUtc, DateTime? untilUtc, int? serverId = null, int limit = 500, CancellationToken cancellationToken = default)
    {
        var rows = new List<ViewerAlertRow>();

        /* One clock read for the whole list (#4766): each row is stamped with its own server's clock, or the
           viewer machine's offset where none is collected, so the list's times are each server's own hour in
           Server mode. The read is the fleet's, held for AlertClockLifetime (see ServerClockCache): this method
           runs on every refresh tick, and re-sorting server_properties' whole retained history each time gave the
           same answer each time. A server filter reads the same fleet snapshot and looks its rows up in it. */
        var clocks = await _alertClocks.GetAsync(cancellationToken);
        var nowUtc = DateTime.UtcNow;

        await using var command = _dataSource.CreateCommand(serverId.HasValue ? AlertHistorySql : AlertHistoryAllServersSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified),
        });
        if (serverId.HasValue)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId.Value });
        }
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(untilUtc ?? AlertWindowOpenEnd, DateTimeKind.Unspecified),
        });

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            var rowServerId = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            rows.Add(new ViewerAlertRow
            {
                AlertTime = reader.GetDateTime(0),
                ServerId = rowServerId,
                Clock = ViewerTimeHelper.ClockForServerOrMachine(clocks, rowServerId, TimeZoneInfo.Local, nowUtc),
                ServerName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                MetricName = reader.IsDBNull(3) ? "" : reader.GetString(3),
                CurrentValue = reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                ThresholdValue = reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
                AlertSent = !reader.IsDBNull(6) && reader.GetBoolean(6),
                NotificationType = reader.IsDBNull(7) ? "" : reader.GetString(7),
                SendError = reader.IsDBNull(8) ? null : reader.GetString(8),
                Muted = !reader.IsDBNull(9) && reader.GetBoolean(9),
                DetailText = reader.IsDBNull(10) ? null : reader.GetString(10),
                ContextJson = reader.IsDBNull(11) ? null : reader.GetString(11),
                StoredServerName = reader.IsDBNull(12) ? "" : reader.GetString(12),
                /* #5825 (V187): what a resolution row's send did; null on every other row. */
                ResolutionSentAt = reader.IsDBNull(13) ? null : DateTime.SpecifyKind(reader.GetDateTime(13), DateTimeKind.Utc),
                ResolutionChannels = reader.IsDBNull(14) ? null : reader.GetString(14),
                ResolutionOutcome = reader.IsDBNull(15) ? null : reader.GetString(15),
            });
        }

        StampMixedServers(rows);
        return rows;
    }

    /// <summary>
    /// The findings attached to an engine alert, one display line each, oldest first (#7084 part 4): read when the alert's detail
    /// opens, by the alert's own identity (server, metric, time). Empty for a metric no finding attaches to, with no read.
    /// A line is the finding's time on the alert's clock, then its metric name (its story).
    /// </summary>
    public async Task<IReadOnlyList<string>> GetAttachedFindingsAsync(ViewerAlertRow alert, CancellationToken cancellationToken = default)
    {
        var lines = new List<string>();
        if (!OpenEngineAlerts.IsAttachable(alert.MetricName))
        {
            return lines;
        }

        var alertUtc = DateTime.SpecifyKind(alert.AlertTime, DateTimeKind.Utc);
        await using var command = _dataSource.CreateCommand(OpenEngineAlerts.AttachedFindingsSql("config_alert_log"));
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = alert.ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(alert.AlertTime, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(OpenEngineAlerts.AttachedUntil(alertUtc), DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (OpenEngineAlerts.Names(
                    AlertContextSerializer.TryReadAttachedTo(reader.IsDBNull(2) ? null : reader.GetString(2)), alert.MetricName, alertUtc))
            {
                lines.Add(alert.FormatSameZone(reader.GetDateTime(0)) + "  " + reader.GetString(1));
            }
        }

        return lines;
    }

    /// <summary>Marks every row of a list that holds several servers (#6137), so each reads on the one clock the header names.</summary>
    internal static void StampMixedServers(List<ViewerAlertRow> rows)
    {
        var mixed = MultiServerTime.IsMixed(rows.Select(r => r.ServerId));
        foreach (var row in rows)
        {
            row.MixedServers = mixed;
        }
    }

    /* ── Dismiss write path (W2a) ──────────────────────────────────────────────────────────────────
       Ports Lite's DismissAlertsAsync / DismissAllVisibleAlertsWindowAsync UPDATE semantics (mark
       dismissed = TRUE so the row drops out of the default read). Lite wrapped the update in a
       transaction because it also wrote a dismissed_archive_alerts sidecar for rows that had aged into
       parquet; Darling is a single Postgres store with NO archive tier, so the sidecar is dropped and
       the two-phase live+sidecar dismiss collapses to one atomic UPDATE — no explicit transaction
       needed. Every match is keyed the same way Lite keyed it: (alert_time, server_id, metric_name). */

    /// <summary>The keyed dismiss UPDATE; the statement lives in <see cref="AlertDismissStore"/>, the one copy the web route shares.</summary>
    public const string DismissAlertsSql = AlertDismissStore.DismissAlertsSql;

    /// <summary>Dismiss all visible rows in the window across every server. $1 window start.</summary>
    public const string DismissAllAlertsSql = AlertDismissStore.DismissAllAlertsSql;

    /// <summary>Dismiss all visible rows in the window for one server. $1 window start, $2 server_id.</summary>
    public const string DismissAllAlertsForServerSql = AlertDismissStore.DismissAllAlertsForServerSql;

    /// <summary>
    /// Marks the given alerts dismissed. Returns how many live rows the UPDATE actually changed
    /// (already-dismissed or unknown rows count 0). See <see cref="DismissAlertsSql"/>.
    /// </summary>
    public async Task<int> DismissAlertsAsync(IReadOnlyList<ViewerAlertRow> alerts, CancellationToken cancellationToken = default)
    {
        if (alerts is null)
        {
            throw new ArgumentNullException(nameof(alerts));
        }

        if (alerts.Count == 0)
        {
            return 0;
        }

        var keys = new AlertDismissKey[alerts.Count];
        for (var i = 0; i < alerts.Count; i++)
        {
            keys[i] = new AlertDismissKey(alerts[i].AlertTime, alerts[i].ServerId, alerts[i].MetricName);
        }

        await using var command = AlertDismissStore.CreateDismissCommand(
            _dataSource, keys, ViewerCommandDeadlines.CurrentInteractiveReadSeconds);

        return await ExecuteWriteAsync(command, cancellationToken);
    }

    /// <summary>
    /// Marks every visible (non-dismissed) alert in the window dismissed — scoped to one server when
    /// <paramref name="serverId"/> is set, otherwise across all servers (matching the current filter).
    /// Returns the number of rows changed.
    /// </summary>
    public Task<int> DismissAllVisibleAlertsAsync(
        DateTime sinceUtc, int? serverId = null, CancellationToken cancellationToken = default)
        => DismissAllVisibleAlertsWindowAsync(sinceUtc, null, serverId, cancellationToken);

    /// <summary><see cref="DismissAllVisibleAlertsAsync"/> over a window that may END before now (#5562): only the rows the
    /// grid shows for that window. <paramref name="untilUtc"/> is exclusive; null means the window runs to now.</summary>
    public async Task<int> DismissAllVisibleAlertsWindowAsync(
        DateTime sinceUtc, DateTime? untilUtc, int? serverId = null, CancellationToken cancellationToken = default)
    {
        if (untilUtc is { } until)
        {
            /* #5562: a window that ended in the past dismisses only the rows it shows. */
            await using var bounded = _dataSource.CreateCommand(serverId.HasValue ? DismissWindowForServerSql : DismissWindowAllServersSql);
            bounded.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            bounded.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified) });
            if (serverId.HasValue)
            {
                bounded.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId.Value });
            }

            bounded.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(until, DateTimeKind.Unspecified) });
            return await ExecuteWriteAsync(bounded, cancellationToken);
        }

        await using var command = AlertDismissStore.CreateDismissAllCommand(
            _dataSource, sinceUtc, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds);

        return await ExecuteWriteAsync(command, cancellationToken);
    }
}
