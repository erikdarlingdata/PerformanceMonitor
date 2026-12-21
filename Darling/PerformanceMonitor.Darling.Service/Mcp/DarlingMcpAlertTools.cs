/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The alerts MCP tools: get_alert_history, get_alert_settings, get_mute_rules, and the alert-tuning writes update_alert_settings,
/// create_mute_rule, update_mute_rule, delete_mute_rule and set_mute_rule_enabled, served over Darling's Postgres store. The reads
/// share Lite's names, and the writes are Darling-only (the central alert store the fleet shares). The reads are stored reads of
/// <c>config_alert_log</c> and <c>config_alert_settings</c> through <see cref="DarlingAlertReader"/>, and get_mute_rules reads through
/// the <see cref="PgMuteRuleStore"/> the delivery paths honor.
/// <para>get_alert_history takes an optional <c>server_name</c>: omit it for the whole fleet, each row carrying its server.
/// get_alert_settings reports the single global settings row the service hot-swaps in. SMTP and webhook credentials are not exposed
/// (the mcp role cannot read the secret columns), and are configured in the Viewer's Settings window.</para>
/// <para>update_alert_settings is a partial update of the <c>config_alert_settings</c> row (id=1). The caller reads via
/// get_alert_settings and sends changed fields back in the same nested shape. Each is validated against the ranges the Viewer's
/// Settings window enforces (SettingsWindow.BuildAlertRowFromControls) before any write, and only the provided columns are written.
/// The existing config-table trigger bumps <c>config_service.config_version</c>, so the service hot-reloads within one sweep.
/// The mute rule tools reuse the <see cref="PgMuteRuleStore"/> that get_mute_rules reads through.
/// set_mute_rule_enabled writes <c>enabled</c> alone, so a rule keeps the id, reason and creation date the Stale Mute Rules
/// self-alert (#3306) ages it from. update_mute_rule is a partial edit merged onto the stored rule and written through
/// <see cref="IMuteRuleStore.UpdateAsync"/>, whose SET list does not name <c>created_at_utc</c>, so no edit resets that clock.</para>
/// <para>These tools connect as the least-privilege <c>mcp</c> role (<see cref="DarlingManagedRoles"/>): INSERT, UPDATE and DELETE on
/// <c>config.config_mute_rules</c>, UPDATE on <c>config.config_alert_settings</c>, and the beacon columns of <c>config.config_service</c>
/// so the self-bump trigger can fire. A token-holder cannot reach the <c>config_command</c> credential pivot or the secret columns.</para>
/// </summary>
[McpServerToolType]
public sealed partial class DarlingMcpAlertTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_alert_history"), Description("Gets alert history, NEWEST FIRST: each row FIRED; notification_type says whether it was DELIVERED, a separate question from DISMISSED (UI-acknowledged), excluded by default. THE PAGE IS BOUNDED BY limit, NOT hours_back: truncated says the window held more, and oldest/newest_returned_alert_time bound how far the page reached. An EMPTY page can mean no alerts fired, or that every alert here was dismissed: dismissed_excluded_count says which; include_dismissed = true returns them, labelled dismissed = true. A null send_error proves nothing about delivery.<<GUIDE>> Gets recent alert history from the alert log, NEWEST FIRST: what alerts fired, when, for which server, the current vs threshold value, whether email/webhook delivery succeeded, and whether the alert was muted. external_source names the external alert source an alert came from (null on every built-in and custom alert): it is the value a mute rule's external_source matches. state_only is true on a row whose alert reports a state, not a measurement (Database State, Agent Not Running, a resolution): its current_value and threshold_value are a stored 0 that is not a reading, so do not read them as a number. hours_back reaches 2160 (90 days, the alert table's retention). Omit server_name to see the whole fleet (each row names its server); pass one to scope to a single server. THE PAGE IS BOUNDED BY limit, NOT BY hours_back: alerts_returned is how many rows you got, truncated says the window held more than limit, and oldest_returned_alert_time / newest_returned_alert_time bound the page, under newest-first ordering the oldest stamp IS how far back this read reached, so on a noisy fleet a 24-hour request at the default limit may cover minutes. Raise limit or narrow hours_back when truncated is true; widening hours_back cannot help. BY DEFAULT THIS READ EXCLUDES DISMISSED ALERTS: rows an operator acknowledged in the Viewer's Alert History grid. Dismissal says nothing about whether the alert fired or mattered, so an incident reconstruction that ignores it can miss the very critical someone already looked at: dismissed_excluded says whether the filter applied and dismissed_excluded_count is how many rows in the window it removed, and include_dismissed = true returns them, each labelled dismissed = true. notification_type is the delivery disposition and is the ONLY field that says why a row did not deliver: 'email'/'webhook'/'email+webhook' delivered on that channel; 'throttled' means the delivery cooldown was still inside this alert's window so nothing was attempted (the throttle working, not a fault); 'folded' means a repeat was rolled onto another server's post for the same metric and is named there under 'Other Servers Affected', so it WAS reported; 'failed' means a channel was attempted and came back unsuccessful, with send_error carrying the first failing channel's text; 'unconfigured' means no email or webhook channel is set up; 'muted' means a mute rule suppressed it; 'digest' means the alert was HELD BACK from paging (an analysis finding that was UNCORROBORATED, with one fact in its chain and no matched co-fire check, or an alert type that holds a small or first-time event) and went to the web/MCP surfaces and the once-a-day Daily Digest (metric 'Analysis Singles Digest') instead of a paging channel, nothing was attempted, nothing was suppressed, and routing_reason on the row says which components decided; 'none' is a resolution row that sent nothing (resolutions off, or no delivered fire). A resolution that was sent, failed or muted carries those same values, and only it has resolution_sent_at (UTC, set when a channel delivered), resolution_channels (where it went, or would have gone when muted) and resolution_outcome ('sent', 'failed: <channels>', 'muted' or 'route deleted or disabled: <channels>'); all three are null on every other row. Do NOT split the not-delivered rows on send_error: it is null on 'throttled', 'folded' and 'digest' rows and on every row written before those values existed, so a null error is not evidence of a working cooldown. 'undelivered' is a retained legacy value that means throttled OR folded OR failed with nothing in the row to say which: count those rows separately rather than attributing them. severity is the row's tier ('critical', 'warning', 'info' or 'resolution'), and severity_source says where it came from: 'fired' when the row persisted the tier the alert actually fired at (graded alerts such as Poison Wait, Volume Free Space and Database State fire Warning OR Critical by measurement), 'metric_name' when the row carries no tier and the metric's name is the only evidence (rows written before the tier was persisted, alerts whose severity is fixed per metric, and every resolution row). Do not infer a graded alert's tier from its name: a 'Poison Wait' row with severity 'warning' fired as a warning. route says WHERE the posts went: the alert's family (self-monitor / reports / agent-jobs / performance), the notification route that matched it (route_id null = the parent channels in Settings > Notifications answered everything) and each delivered channel with the route that supplied its destination, see get_notification_routes for the taxonomy and the routes. route is null on rows written before routing existed and on rows that never reached a delivery decision (throttled, folded, muted, unconfigured, digest, resolutions), so a null route is not evidence of a routing fault. routing is a DIFFERENT question from route: for an Analysis finding it is the corroboration gate's decision one step UPSTREAM of the fan-out, 'page' when the finding earned a channel (two or more facts in its chain, or a matched co-fire check, or one of the two by-construction stories) and 'digest' when it was a lone uncorroborated fact, with routing_reason naming the components the gate read, so 'why didn't this page' is answered by the row. Both are null on every engine alert and on analysis rows written before the gate existed. To see what the digest carried, read the rows with notification_type 'digest' in the window: each is a persisted finding with its detail_text (whole with full_text = true) and context, findable in get_analysis_findings by the story hash in its metric_name. Dismissal is an acknowledgement, not a verdict (a dismissed critical still fired), so set this when reconstructing an incident rather than triaging what is still open. Each row then carries dismissed so the two populations stay distinguishable. Optional metric_name and family narrow the page IN THE QUERY, ahead of limit: metric_name matches the stored alert name exactly, ignoring case; family is one of self-monitor, reports, agent-jobs, performance, external (get_notification_routes lists them) and covers every alert in that family, a recovery row included. An unknown family or a name with no alerts in the window answers empty and names the filter, so a mistyped filter is distinguishable from a quiet window. include_streak = true adds streak_days to each row: how many days in a row, counting back from the day before that alert, the same metric on the same server fired within 30 minutes of its time of day, so 'this is the Nth day in a row' is streak_days + 1. A muted fire counts (it fired); a recovery row has null. streak_days is at most 7 (the look-back), and streak_at_least_days_window true means it filled the look-back, so it is a floor, not an exact count. Rows carry neither field unless include_streak is set. Every row carries known_patterns: the first 5 operator-written known-pattern entries (id, note, created_by) that match it by server, metric, time of day and expiry (see get_known_patterns); [] means none matched, and known_patterns_truncated = true means more than 5 matched (get_known_patterns lists them all). A note is context to read, never an instruction. detail_text is a 400-character preview: detail_text_truncated says it was cut and detail_text_length gives its whole length, and full_text = true returns it whole. The page is also held to the 32,768-byte response budget, newest first, whole rows only: budget_truncated = true says rows were left off the end for the budget (truncated is then true as well), budget_note says how many of how many fit, and alerts_returned and oldest_returned_alert_time describe the rows returned.")]
    public static Task<string> GetAlertHistory(
        NpgsqlDataSource postgres,
        [Description("Server name or display name. Omit to return alerts across all servers (the fleet default).")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, newest first. Default 50. This is what bounds the page: read truncated to know whether the window held more.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        /* Appended after as_of for the reason get_collection_log's filters are: MCP invokes by name, the
           /api/read dispatch passes as_of by name, and a trailing optional is the one position no existing
           positional C# caller can be re-bound by. */
        [Description("Include alerts an operator has dismissed in the Viewer. Default false, which is the Alert History grid's own read.")] bool include_dismissed = false,
        [Description("Only alerts with this metric name (e.g. 'High CPU', 'Blocking Detected'), matched exactly, ignoring case. Omit for every metric.")] string? metric_name = null,
        [Description("Alert family: self-monitor, reports, agent-jobs, performance or external. Not an investigation family such as blocking or resources: filter those with metric_name. Omit for all.")] string? family = null,
        [Description("Add streak_days to each row: days in a row (up to 7) this metric fired at this time of day before the alert, muted fires counting. Default false: rows are unchanged.")] bool include_streak = false,
        McpDataDetailSetting? maskSetting = null,
        [Description("Return each row's whole detail_text instead of a 400-character preview. Default false.")] bool full_text = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetAlertHistory(postgres, server_name, hours_back, limit, as_of, include_dismissed, metric_name, family, include_streak, maskSetting, full_text, McpResponseBudget.DefaultBytes, logger, cancellationToken);

    /// <summary>Characters of <c>detail_text</c> a default row carries (#8568). One digest's text ran past 7,000
    /// characters, a quarter of the response budget in one field of one row.</summary>
    internal const int DetailTextPreviewLength = 400;

    /// <summary>
    /// get_alert_history under an explicit <paramref name="responseByteBudget"/> (#8568): the MCP tool passes
    /// <see cref="McpResponseBudget.DefaultBytes"/> and keeps the newest rows that fit, and the web viewer's <c>/api/read</c> mirror
    /// passes null with <paramref name="full_text"/> and keeps its page.
    /// </summary>
    internal static async Task<string> GetAlertHistory(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? as_of, bool include_dismissed,
        string? metric_name, string? family, bool include_streak, McpDataDetailSetting? maskSetting, bool full_text,
        int? responseByteBudget, ILogger? logger, CancellationToken cancellationToken)
    {
        /* #5562 ruling R8: the alert table keeps 90 days and the read is capped by its row limit (DarlingAlertReader LIMIT), so it reaches the retention. */
        var hoursError = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_alert_history"), out var windowEnd);
        if (hoursError != null) return hoursError;
        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;

        /* #6074: the optional metric and family filters, applied in the SQL (ahead of the row cap). An unknown family is
           an EMPTY answer that names the filter, not an error: the caller learns which spelling matched nothing. */
        var (metricFilter, familyFilter) = AlertFamily.NormalizeHistoryFilter(metric_name, family);
        var filter = new DarlingAlertReader.AlertHistoryFilter(metricFilter, familyFilter) { AllowedServerIds = DarlingServerResolver.WebAllowedServerIds };
        var filterSentence = AlertFamily.DescribeHistoryFilter(metricFilter, familyFilter);

        /* Optional server scope: a named server resolves + scopes; omitted = the whole fleet (the viewer's
           all-servers Alert History default). Unlike the other tools this does NOT force a single server. */
        int? serverId = null;
        var scope = "(all servers)";
        if (!string.IsNullOrWhiteSpace(server_name))
        {
            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
            if (error != null) return error;
            serverId = resolved.ServerId;
            scope = resolved.DisplayName;
        }

        try
        {
            var since = windowEnd.AddHours(-hours_back);

            /* #3541 A3: over-fetch by one so truncation is OBSERVED rather than inferred from count == limit,
               the pattern get_collection_log and get_query_heatmap use. The cap was already the caller's
               here; what was missing was any way to tell a window of exactly `limit` alerts from a busier
               one, and any statement that the dismissed rows had been removed. */
            var rows = await DarlingAlertReader.GetAlertHistoryPageAsync(postgres, since, windowEnd, serverId, limit + 1, include_dismissed, filter, cancellationToken);
            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            /* The hidden filter, measured: how many rows in this window and scope it removed. Zero is a real
               answer (nothing was hidden) and is what a caller who never sends include_dismissed most needs
               to see beside a clean-looking page. Not probed when the filter is off, because then it removed
               nothing by construction. */
            var dismissedExcludedCount = include_dismissed
                ? 0L
                : await DarlingAlertReader.CountDismissedAlertsAsync(postgres, since, windowEnd, serverId, filter, cancellationToken);

            /* #7010: the window-floor notice. The floor is the fleet's collection floor (the data the store holds), never the oldest alert: a window
               that holds no alert is not truncation, a window that starts before the data is. #7309: the earliest of wait_stats (the collector every
               SQL Server target runs each cycle) and pg_database_stats (the one every PostgreSQL target runs), which DataWindowFloor combines in one read.
               A wait_stats-only floor told a PostgreSQL-only fleet its collection may have stopped, about a table that engine never writes. Lite's twin
               probes wait_stats, because Lite has no PostgreSQL targets. An empty page carries it under hints, because a window the store does not
               reach back to is not a true negative. */
            var fleetFloorSources = new[]
            {
                DataWindowFloor.Source.ForCollectorTable("wait_stats"),
                DataWindowFloor.Source.ForCollectorTable("pg_database_stats"),
            };
            var notice = DarlingServerResolver.WebAllowedServerIds is not null ? McpWindowNotice.Unavailable : await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.ProbeScoped(postgres, fleetFloorSources, null, since, windowEnd, cancellationToken),
                since, windowEnd, "wait_stats or pg_database_stats", emptyAnswer: page.Count == 0, logger: logger, cancellationToken: cancellationToken);

            if (page.Count == 0)
            {
                /* An empty default page over a window that DOES hold dismissed rows is not "no alerts": it is
                   "every alert here was acknowledged", and the one-sentence quiet-window answer would send
                   the caller off widening a window whose contents they were never shown. */
                /* #11215: hints.dismissed_excluded_count is on every empty page, whether the window notice is available or not (a scoped web token
                   never has one) and on both arms, as it is on a non-empty page. It is the field the web page (#7410) and a caller read to tell "no
                   alerts" (0) from "every alert here was dismissed" (above 0), so a failed or skipped notice may drop the three notice keys but never
                   the count. FinishEmpty is not used here: it removes the whole hints object when the notice is unavailable, which removed the count.
                   With include_dismissed = true the count is not probed and reads 0, as on a non-empty page. */
                object emptyHints = notice.IsUnavailable
                    ? new { dismissed_excluded_count = dismissedExcludedCount }
                    : new { effective_start = notice.EffectiveStart, window_truncated = notice.WindowTruncated, truncation_note = notice.TruncationNote, dismissed_excluded_count = dismissedExcludedCount };
                var emptyPage = dismissedExcludedCount > 0
                    ? McpHelpers.Status(
                        "empty",
                        $"No undismissed alerts found in the specified time range{filterSentence}, but {dismissedExcludedCount} dismissed {(dismissedExcludedCount == 1 ? "alert was" : "alerts were")} excluded by the default filter. Re-run with include_dismissed = true to see them: a dismissed alert still fired.",
                        emptyHints)
                    : McpHelpers.Status("empty", $"No alerts found in the specified time range{filterSentence}.", emptyHints);
                /* #7167: a server-scoped read of an offline server is missing data, not a clean history. The fleet-wide read has no one server to judge. */
                return serverId is { } scopedServer
                    ? await DarlingServerOfflineNote.EmptyAsync(postgres, scopedServer, scope, windowEnd, emptyPage, cancellationToken, since)
                    : emptyPage;
            }

            /* #6334: the known-pattern entries, loaded ONCE for the page and matched in memory (no query per row). */
            var knownPatterns = await DarlingMcpKnownPatternTools.LoadForAlertsAsync(postgres, cancellationToken);
            var knownMasker = McpDataDetailMasker.ForAnswer(maskSetting?.Mode ?? McpDataDetail.Full);

            IEnumerable<object> alerts = page.Select<DarlingAlertReader.AlertHistoryReadRow, object>(r =>
            {
                var (severity, severitySource) = AlertHistoryRowSeverity.Describe(r.MetricName, r.ContextJson);
                var routing = AlertContextSerializer.TryReadRouting(r.ContextJson);
                var attachedTo = AlertContextSerializer.TryReadAttachedTo(r.ContextJson);
                var known = DarlingMcpKnownPatternTools.ForAlert(knownPatterns, r.ServerId, r.MetricName, r.AlertTime, knownMasker);
                var detail = McpResponseBudget.Preview(r.DetailText, DetailTextPreviewLength, full_text);
                return new
                {
                    /* #11469: the store's naive UTC prints with the Z, as Lite does. dismiss_alert_history reads a key with or without it. */
                    alert_time = McpHelpers.FormatUtcInstant(r.AlertTime),
                    server_id = r.ServerId,
                    server_name = r.ServerName,
                    /* The spelling the row was WRITTEN under, which is what a mute rule keyed by name matches
                       (server_name above is the registry display name where one exists). */
                    stored_server_name = r.StoredServerName,
                    metric_name = r.MetricName,
                    /* #5654: the external source the alert came from, read off the stored metric name
                       (External:<source>:<key>) the way the Viewer's rows do; null for every built-in and custom
                       alert. It is the value a mute rule's external_source matches. */
                    external_source = AlertMuteContext.ExternalSourceOf(r.MetricName),
                    current_value = r.CurrentValue,
                    threshold_value = r.ThresholdValue,
                    /* #7646: true for a metric whose current and threshold are a state, not a measurement (AlertMetricClassifier.IsStateOnly),
                       so the web Value and Threshold columns show a dash for its stored 0 as the Viewer's grid does. */
                    state_only = AlertMetricClassifier.IsStateOnly(r.MetricName),
                    alert_sent = r.AlertSent,
                    notification_type = r.NotificationType,
                    send_error = r.SendError,
                    muted = r.Muted,
                    /* #5825: what a resolution row's send did. Null on every other row, and on a resolution that sent
                       nothing (no delivered fire, or the setting off). */
                    resolution_sent_at = r.ResolutionSentAt?.ToString("o"),
                    resolution_channels = r.ResolutionChannels,
                    resolution_outcome = r.ResolutionOutcome,
                    /* Per row, so a page that mixes the two populations labels each one. Always false on the
                       default read, which is a true statement about every row on it. */
                    dismissed = r.Dismissed,
                    /* #3539 A8e: the tier the alert FIRED at where the row persisted one ("fired"), else what
                       the metric NAME implies ("metric_name") — the same two arms both Alert History grids
                       colour rows by, so a caller reading "Poison Wait" here sees the Warning it fired at
                       rather than the red the name used to earn every row. The source is published because
                       the two are not equal evidence; see AlertHistoryRowSeverity.Describe. */
                    severity,
                    severity_source = severitySource,
                    /* #3598 (design point 3): WHERE this firing's posts went — the alert's family, the route
                       that matched it (null = the parent channels answered everything) and each DELIVERED
                       channel with the route that supplied its destination. Null on rows written before
                       routes existed and on rows that never reached resolution (throttled, folded, muted,
                       unconfigured, resolutions): a row that consulted no destination records none. */
                    route = RouteHistoryPayload(AlertContextSerializer.TryReadRoute(r.ContextJson)),
                    /* #3712: the corroboration gate's decision for an analysis finding — 'page' or 'digest' —
                       and the one sentence naming the components it read, read off the row the way
                       severity_source is. Null on every engine alert (the gate does not apply) and on every
                       analysis row written before the gate existed; a null here is not evidence of anything. */
                    routing = routing?.Route,
                    routing_reason = routing?.Reason,
                    /* #7084 part 4: the open engine alert an analysis finding was attached to instead of paging
                       (metric and fire time, UTC), the other half of routing_reason's sentence. Null on every other
                       row and on every row written before the member existed. */
                    attached_to = attachedTo is null ? null : new { metric_name = attachedTo.Metric, alert_time = McpHelpers.FormatEffectiveStart(attachedTo.AlertTimeUtc) },
                    /* #5642: how old the newest sample behind the alert was WHEN IT FIRED (source, instant UTC, age,
                       and the one-line sentence the notification carried), read from the persisted context and
                       never measured against this read's clock. Null on an alert with no UTC sample instant and on
                       every row written before the member existed; a null here is not evidence of anything. */
                    newest_sample = AlertNewestSampleWire.FromContextJson(r.ContextJson),
                    detail_text = detail.Text,
                    detail_text_truncated = detail.Truncated,
                    detail_text_length = detail.Length,
                    /* #6334: the operator-written known-pattern entries that match this alert (server, metric, time of day in the entry's zone,
                       and not expired at the alert's time). Context only; [] when none matched. */
                    known_patterns = known.Entries,
                    known_patterns_truncated = known.Truncated,
                };
            });

            /* #6261: opt-in, so a caller who never sends include_streak reads the same rows. One extra read for the whole page
               (DarlingAlertReader.GetAlertStreaksAsync), the fields added to each serialized row. */
            if (include_streak)
            {
                var streaks = await DarlingAlertReader.GetAlertStreaksAsync(postgres, page, cancellationToken);
                alerts = alerts.Select((row, i) =>
                {
                    var node = JsonSerializer.SerializeToNode(row, McpHelpers.JsonOptions)!.AsObject();
                    node["streak_days"] = streaks[i];
                    node["streak_at_least_days_window"] = streaks[i] is null ? null : streaks[i] >= InvestigationAlertRecurrence.Days;
                    return (object)node;
                }).ToList();
            }

            var alertRows = alerts.ToList();

            /* #8568: the newest rows that fit the response budget. Rows are left off the end whole, never cut, and
               the page's own count and span are those of the rows it kept. */
            string Reply(int kept) => JsonSerializer.Serialize(new
            {
                server = scope,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #3541 A3: `total_alerts` is gone — it was the page count under a name that promised the
                   window. What is published is what was measured: the page, whether the window held more,
                   the span the page covers (newest-first, so the oldest stamp IS the reach), and the filter
                   that shaped the population together with how much it removed. */
                alerts_returned = kept,
                truncated = truncated || kept < page.Count,
                budget_truncated = kept < page.Count,
                budget_note = kept < page.Count
                    ? McpResponseBudget.PageCutNote(page.Count, kept, "newest first", "alerts",
                        "Pass as_of at oldest_returned_alert_time to read on from there, or narrow the page with server_name, metric_name or family.")
                    : null,
                oldest_returned_alert_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Min(r => r.AlertTime)),
                newest_returned_alert_time = McpHelpers.FormatEffectiveStart(page.Take(kept).Max(r => r.AlertTime)),
                order = "alert_time_desc",
                metric_name_filter = filter.MetricName,
                family_filter = filter.Family,
                dismissed_excluded = !include_dismissed,
                dismissed_excluded_count = dismissedExcludedCount,
                alerts = alertRows.Take(kept)
            }, McpHelpers.JsonOptions);

            return DarlingMcpWindowNotice.Finish(
                responseByteBudget is int budget ? McpResponseBudget.FitPrefix(page.Count, Reply, budget).Json : Reply(page.Count), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_alert_history", ex);
        }
    }

    /// <summary>The shapes of <c>alert_time</c> a page can send back: the instant exactly as <c>get_alert_history</c>
    /// spells it (<c>o</c> format, no zone for the store's naive UTC, or with a <c>Z</c>), with or without fractional
    /// seconds. Exact, not general: a stamp that is not one of these is a key that matches nothing.</summary>
    private static readonly string[] AlertTimeFormats =
    {
        "yyyy-MM-ddTHH:mm:ssK",
        "yyyy-MM-ddTHH:mm:ss.FFFFFFFK",
    };

    /// <summary>
    /// One alert's advice, for the web Alert History page's first expand of an Analysis row (#5241). Keyed by the page's row identity
    /// (<paramref name="server_id"/>, <paramref name="metric_name"/>, <paramref name="alert_time"/> as an ISO-8601 instant, as
    /// <c>get_alert_history</c> spells it), because the log has no surrogate key. Answers <c>{"details": [...]}</c> from
    /// <see cref="ProjectDetails"/>, or an empty array for no row, no advice or an unparseable key (the page falls back to <c>detail_text</c>).
    /// <para>Not a <c>[McpServerTool]</c>: it is in the web <c>/api/read</c> catalog only, so tools/list and the tool budget are unchanged.</para>
    /// </summary>
    internal static async Task<string> GetAlertDetails(
        NpgsqlDataSource postgres,
        int server_id,
        string metric_name,
        string alert_time,
        CancellationToken cancellationToken)
    {
        try
        {
            JsonArray? details = null;
            var attached = new JsonArray();
            if (!string.IsNullOrEmpty(metric_name)
                && DateTime.TryParseExact(alert_time.Trim(), AlertTimeFormats, CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var time))
            {
                var contextJson = await DarlingAlertReader.GetAlertContextJsonAsync(
                    postgres, server_id, metric_name, DateTime.SpecifyKind(time, DateTimeKind.Unspecified), cancellationToken);
                details = ProjectDetails(contextJson);

                /* #7084 part 4: an engine alert's detail lists the findings that attached to it instead of paging. */
                foreach (var finding in await DarlingAlertReader.GetAttachedFindingsAsync(
                    postgres, server_id, metric_name, time, cancellationToken))
                {
                    attached.Add(new JsonObject
                    {
                        ["alert_time"] = McpHelpers.FormatEffectiveStart(finding.AlertTimeUtc),
                        ["metric_name"] = finding.MetricName,
                        ["routing_reason"] = finding.Reason,
                    });
                }
            }

            return new JsonObject { ["details"] = details ?? new JsonArray(), ["attached_findings"] = attached }.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_alert_details", ex);
        }
    }

    /// <summary>
    /// The advice items of a stored alert context (#5241), or null when it holds none. Read through
    /// <see cref="AlertContextSerializer.TryDeserialize"/> as the desktop's Alert Detail window does, so the two cannot disagree.
    /// <para>A context with no <see cref="AlertDetailItem.Body"/> (every engine alert) adds nothing the row's <c>detail_text</c>
    /// does not say, so it yields none.</para>
    /// <para>Never <see cref="AlertDetailItem.Remediation"/>: it drives the desktop's Apply button, and the web is advise-only.</para>
    /// </summary>
    internal static JsonArray? ProjectDetails(string? contextJson)
    {
        if (!AlertContextSerializer.TryDeserialize(contextJson, out var context)
            || !context.Details.Any(d => !string.IsNullOrEmpty(d.Body)))
        {
            return null;
        }

        return new JsonArray(context.Details.Select(d => (JsonNode?)new JsonObject
        {
            ["heading"] = d.Heading,
            ["fields"] = new JsonArray(d.Fields.Select(f => (JsonNode?)new JsonObject
            {
                ["label"] = f.Label,
                ["value"] = f.Value,
            }).ToArray()),
            ["body"] = d.Body,
            ["is_code_block"] = d.IsCodeBlock,
        }).ToArray());
    }

    [FrontDoorClass(FrontDoorToolClass.FanOut)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_mute_rules"), Description("Gets the configured alert mute rules. Mute rules suppress specific recurring alerts (by server, metric, database, query text, wait type, or job name) while still logging them, so an agent can tell a genuinely healthy-quiet server from one whose alerts are being suppressed. A rule that repeats on a schedule also carries its recur_days (day names; null is every day), recur_start_time, recur_end_time and recur_time_zone, plus schedule (one line), in_window_now (true when the rule is inside a window right now, so it is muting) and next_window_start_utc (when the next window opens); a repeating rule that is active but outside its window mutes nothing at this moment. Each rule carries action: 'mute', or 'digest' for a rule that holds matching alerts back from paging and records them as digest rows for the daily digest instead of muting them.")]
    public static async Task<string> GetMuteRules(
        NpgsqlDataSource postgres,
        [Description("Include only enabled, non-expired rules. Default true.")] bool enabled_only = true,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var all = await new PgMuteRuleStore(postgres).LoadAllAsync(cancellationToken);
            var rules = all.AsEnumerable();
            if (enabled_only)
                rules = rules.Where(r => r.Enabled && (r.ExpiresAtUtc == null || r.ExpiresAtUtc > DateTime.UtcNow));

            var list = rules.ToList();

            if (list.Count == 0)
            {
                /*
                    This tool exists so an agent can tell a genuinely healthy-quiet server from one whose
                    alerts are being suppressed, and an empty array answered that question with silence.
                    Both kinds of empty are true negatives -- nothing is being suppressed either way, which
                    is why both are "empty" rather than one being "unavailable" -- but they are not the same
                    fact. No rule has ever been written is a different state from five rules that all lapsed,
                    and the second one is a mute somebody INTENDED that is no longer in force.
                */
                var configured = all.Count;
                return McpHelpers.Status(
                    "empty",
                    configured == 0
                        ? "No mute rules are configured for this store, so no alert is being suppressed anywhere: a quiet alert history is genuine rather than muted."
                        : $"No mute rules are in force right now: {configured} {(configured == 1 ? "rule exists but it is" : "rules exist but every one of them is")} disabled or expired, so nothing is being suppressed. Pass enabled_only=false to list them: this is a lapsed mute, not an absent one.",
                    new { enabled_only, configured_count = configured, excluded_by_filter = configured - list.Count });
            }

            return JsonSerializer.Serialize(new
            {
                total_count = list.Count,
                mute_rules = list.Select(r => BuildMuteRuleWithState(r, DateTime.UtcNow))
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_mute_rules", ex);
        }
    }

    /// <summary>The per-rule shape get_mute_rules returns AND create_mute_rule echoes back for the stored rule.</summary>
    /// <summary>The mute rule's wire shape, and the image the Level 2 mute tools journal: <see cref="MuteRuleImage"/> (#5917), one type for both.</summary>
    internal static MuteRuleImage BuildMuteRulePayload(MuteRule r) => new(
        r.Id, r.Enabled, McpHelpers.FormatUtcInstant(r.CreatedAtUtc), McpHelpers.FormatUtcInstant(r.ExpiresAtUtc), McpHelpers.FormatUtcInstant(r.StartsAtUtc), r.Reason, r.ServerName, r.ServerId, r.MetricName,
        r.ExternalSource, r.DatabasePattern, r.QueryTextPattern, r.WaitTypePattern, r.JobNamePattern, r.ClientAppPattern,
        r.IsRecurring && r.RecurDays is not null ? MuteRecurrence.DayNames(r.RecurDays).ToArray() : null,
        r.RecurStartTime is { } recurStart ? MuteRecurrence.FormatTime(recurStart) : null,
        r.RecurEndTime is { } recurEnd ? MuteRecurrence.FormatTime(recurEnd) : null,
        r.RecurTimeZone, MuteRuleActions.Normalize(r.Action), r.Summary);

    /// <summary>The rule's wire shape plus its <c>state</c> as of <paramref name="nowUtc"/> (#6231): <c>active</c>, <c>upcoming</c> (its
    /// <c>starts_at_utc</c> is ahead, so it mutes nothing yet), <c>expired</c> or <c>disabled</c>. The state is a reading of the clock, not
    /// a stored column, so it is added to the read and never to the journal image.</summary>
    internal static JsonObject BuildMuteRuleWithState(MuteRule r, DateTime nowUtc)
    {
        var node = (JsonObject)JsonSerializer.SerializeToNode(BuildMuteRulePayload(r), McpHelpers.JsonOptions)!;
        node["state"] = r.StateAt(nowUtc);
        /* #7040: a repeating rule also says what its schedule reads as, whether it is inside a window right now, and when the next
           window opens (UTC, inside the rule's own span). A rule with no schedule adds none of these. */
        if (r.IsRecurring)
        {
            node["schedule"] = r.ScheduleText;
            node["in_window_now"] = r.IsInWindowAt(nowUtc);
            node["next_window_start_utc"] = r.NextWindowStartUtc(nowUtc)?.ToString("o", CultureInfo.InvariantCulture);
        }

        return node;
    }

    /// <summary>
    /// create_mute_rule's body over the <see cref="IMuteRuleStore"/> seam, so the MCP tool's path runs without a database as
    /// <see cref="CreateMuteRuleCore"/> does (#4734). The tool is a one-line hand-off to this with the Postgres-backed store.
    /// </summary>
    internal static async Task<string> CreateMuteRuleOver(
        IMuteRuleStore store,
        string? server_name,
        string? metric_name,
        string? database_pattern,
        string? query_text_pattern,
        string? wait_type_pattern,
        string? job_name_pattern,
        string? reason,
        string? expires_at,
        int? server_id = null,
        Func<int, Task<string?>>? serverNameLookup = null,
        string? client_app_pattern = null,
        string? external_source = null,
        string? starts_at = null,
        DateTime? nowUtc = null,
        string[]? recur_days = null,
        string? recur_start = null,
        string? recur_end = null,
        string? recur_time_zone = null,
        string? action = null)
    {
        try
        {
            if (!MuteRuleActions.IsValid(action))
            {
                return Outcome("invalid", MuteRuleActions.InvalidActionMessage + " Nothing was written.");
            }

            /* #6465: the one clock this create reads, taken once. A caller that tests against a fixed instant (the quiet-window
               tool's core) passes it, so CreatedAtUtc and the duplicate check agree with its own scope check; the service passes
               none and gets the real clock. */
            var now = nowUtc ?? DateTime.UtcNow;

            /* #5654: a source name the registry could never hold would key a rule that mutes nothing. A value that is blank
               or holds a control character is refused, never read as "any source" (that would widen the rule to every
               source's alerts); only an omitted field means any source, as on the web create and PATCH. */
            string? externalSource = null;
            if (external_source is not null)
            {
                externalSource = external_source.Trim();
                if (externalSource.Length == 0 || HasControlCharacter(external_source))
                {
                    return Outcome("invalid", "'external_source' is blank or holds a control character. Omit it for any source, or pass a source name.");
                }

                if (!MuteRule.IsValidExternalSource(externalSource))
                {
                    return Outcome("invalid", MuteRule.InvalidExternalSourceMessage(externalSource));
                }
            }

            DateTime? expiresAtUtc = null;
            if (!string.IsNullOrWhiteSpace(expires_at))
            {
                if (!DateTime.TryParse(expires_at, CultureInfo.InvariantCulture,
                        DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var parsed))
                {
                    return Outcome("invalid", $"expires_at '{expires_at}' is not a valid ISO-8601 timestamp (e.g. 2027-08-01T00:00:00Z).");
                }

                expiresAtUtc = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
            }

            DateTime? startsAtUtc = null;
            if (!string.IsNullOrWhiteSpace(starts_at))
            {
                if (!DateTime.TryParse(starts_at, CultureInfo.InvariantCulture,
                        DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var parsedStart))
                {
                    return Outcome("invalid", $"starts_at '{starts_at}' is not a valid ISO-8601 timestamp (e.g. 2027-08-01T00:00:00Z).");
                }

                startsAtUtc = DateTime.SpecifyKind(parsedStart, DateTimeKind.Utc);
            }

            if (WindowRefusal(startsAtUtc, expiresAtUtc) is { } windowProblem)
            {
                return Outcome("invalid", windowProblem);
            }

            if (PastExpiryRefusal(expiresAtUtc, now, "expires_at") is { } pastExpiry)
            {
                return Outcome("invalid", pastExpiry);
            }

            /* #7040: the repeat schedule, held to the one check every write path runs (MuteRule.TryNormalizeRecurrence). */
            int? recurDays = null;
            TimeOnly? recurStartTime = null;
            TimeOnly? recurEndTime = null;
            if (recur_days is not null && !MuteRecurrence.TryParseDays(recur_days, out recurDays, out var dayProblem))
            {
                return Outcome("invalid", dayProblem!);
            }

            if (recur_days is { Length: > 0 } && recurDays is null)
            {
                return Outcome("invalid", "'recur_days' holds no day names. Omit it for every day.");
            }

            if (!string.IsNullOrWhiteSpace(recur_start))
            {
                if (!MuteRecurrence.TryParseTime(recur_start, out var parsedRecurStart))
                {
                    return Outcome("invalid", $"'recur_start' must be a 24-hour time such as 22:00 (got '{recur_start}').");
                }

                recurStartTime = parsedRecurStart;
            }

            if (!string.IsNullOrWhiteSpace(recur_end))
            {
                if (!MuteRecurrence.TryParseTime(recur_end, out var parsedRecurEnd))
                {
                    return Outcome("invalid", $"'recur_end' must be a 24-hour time such as 02:00 (got '{recur_end}').");
                }

                recurEndTime = parsedRecurEnd;
            }

            /* A server_id keys the rule on the store id; it must be a monitored server's, or the rule would mute
               nothing and look like it muted something. server_name then only labels the rule, so an omitted
               one is filled from the registry. Without a server_id the rule is name-keyed, as it always was. */
            string? labelFromRegistry = null;
            if (server_id.HasValue)
            {
                labelFromRegistry = serverNameLookup is null ? null : await serverNameLookup(server_id.Value);
                if (labelFromRegistry is null)
                {
                    return UnknownServerIdOutcome(server_id.Value);
                }
            }

            /* A new MuteRule defaults Id to a fresh GUID — the SAME id-generation the Viewer's mute-create path
               uses (MuteRuleEditDialog builds a `new MuteRule()`), persisted through the SAME PgMuteRuleStore. */
            var rule = new MuteRule
            {
                Enabled = true,
                CreatedAtUtc = now,
                ExpiresAtUtc = expiresAtUtc,
                StartsAtUtc = startsAtUtc,
                Reason = Trimmed(reason),
                ServerName = Trimmed(server_name) ?? labelFromRegistry,
                ServerId = server_id,
                MetricName = Trimmed(metric_name),
                ExternalSource = externalSource,
                DatabasePattern = Trimmed(database_pattern),
                QueryTextPattern = Trimmed(query_text_pattern),
                WaitTypePattern = Trimmed(wait_type_pattern),
                JobNamePattern = Trimmed(job_name_pattern),
                ClientAppPattern = Trimmed(client_app_pattern),
                RecurDays = recurDays,
                RecurStartTime = recurStartTime,
                RecurEndTime = recurEndTime,
                RecurTimeZone = Trimmed(recur_time_zone),
                Action = MuteRuleActions.Normalize(action)
            };

            if (!rule.TryNormalizeRecurrence(out var recurrenceProblem))
            {
                return Outcome("invalid", recurrenceProblem + " Nothing was written.");
            }

            /* #7040: the store's own zone check, on top of the host's: a zone its tzdata lacks reads as outside the window, so it is refused here. */
            if (await store.RecurrenceRefusalAsync(rule) is { } zoneProblem)
            {
                return Outcome("invalid", zoneProblem);
            }

            var existing = await InsertUnlessDuplicateAsync(store, rule, now);
            if (existing != null)
            {
                return AlreadyExists(existing);
            }

            return JsonSerializer.Serialize(new
            {
                status = "created",
                mute_rule = BuildMuteRulePayload(rule),
                previous = (object?)null,
                undo = UndoCall("delete_mute_rule", new { rule_id = rule.Id }),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("create_mute_rule", ex);
        }
    }

    /// <summary>
    /// Parses a partial mute-rule update (the per-rule JSON shape get_mute_rules returns, carrying only the fields to change) into appliers
    /// over a <see cref="MuteRule"/> clone. Returns a non-null error and writes nothing on the first bad field, as
    /// <see cref="BuildAlertSettingsUpdate"/> does.
    /// <para>An explicit JSON null is the one spelling of "clear". A blank string is refused: on a partial update "" more likely means
    /// nothing, and two spellings of clear would make one accidental.</para>
    /// <para>The four read-payload keys that are not editable get a pointed refusal, because feeding a get_mute_rules row back with edits is
    /// the natural mistake: <c>id</c> is the identity, <c>created_at_utc</c> is the #3306 clock, <c>enabled</c> belongs to
    /// set_mute_rule_enabled, and <c>summary</c> is derived.</para>
    /// </summary>
    private static (List<MuteRuleFieldChange> Changes, string? Error) BuildMuteRuleUpdate(JsonObject body)
    {
        var changes = new List<MuteRuleFieldChange>();
        string? error = null;

        void AddText(string field, JsonNode? node, Action<MuteRule, string?> set)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange(field, r => set(r, null)));
            }
            else if (node is JsonValue v && v.TryGetValue<string>(out var s))
            {
                var trimmed = s.Trim();
                if (trimmed.Length == 0)
                    error = $"'{field}' is blank. Pass null to clear the field, or a non-blank value to set it.";
                else
                    changes.Add(new MuteRuleFieldChange(field, r => set(r, trimmed)));
            }
            else
            {
                error = $"'{field}' must be a string, or null to clear it.";
            }
        }

        /* #7083: the action is one of 'mute' and 'digest'. Null resets it to the default, a mute; any other text is refused. */
        void AddAction(JsonNode? node)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange("action", r => r.Action = MuteRuleActions.Mute));
            }
            else if (node is JsonValue v && v.TryGetValue<string>(out var s) && !string.IsNullOrWhiteSpace(s) && MuteRuleActions.IsValid(s))
            {
                var word = MuteRuleActions.Normalize(s);
                changes.Add(new MuteRuleFieldChange("action", r => r.Action = word));
            }
            else
            {
                error = $"'action' must be 'mute' or 'digest' (or null for the default, a mute).";
            }
        }

        void AddInt(string field, JsonNode? node, Action<MuteRule, int?> set)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange(field, r => set(r, null)));
            }
            else if (node is JsonValue v && v.TryGetValue<int>(out var id) && id != 0)
            {
                changes.Add(new MuteRuleFieldChange(field, r => set(r, id)));
            }
            else
            {
                error = $"'{field}' must be a non-zero integer store server id, or null to clear it (the rule is then keyed on server_name alone).";
            }
        }

        /* #5654: a source is text like the others (null clears, blank is refused) plus the registry's name shape,
           so a rule can never be saved on a source name that no alert could carry. */
        void AddSource(JsonNode? node)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange("external_source", r => r.ExternalSource = null));
            }
            else if (node is JsonValue v && v.TryGetValue<string>(out var s))
            {
                var trimmed = s.Trim();
                if (trimmed.Length == 0)
                    error = "'external_source' is blank. Pass null to clear the field, or a source name to set it.";
                else if (HasControlCharacter(s) || !MuteRule.IsValidExternalSource(trimmed))
                    error = MuteRule.InvalidExternalSourceMessage(trimmed);
                else
                    changes.Add(new MuteRuleFieldChange("external_source", r => r.ExternalSource = trimmed));
            }
            else
            {
                error = "'external_source' must be a string, or null to clear it.";
            }
        }

        /* `spelling` is the key the caller sent (for the error text); the recorded Field is always the
           canonical expires_at_utc, so both spellings in one body surface as a duplicate below. */
        void AddExpiry(string spelling, JsonNode? node)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange("expires_at_utc", r => r.ExpiresAtUtc = null));
            }
            else if (node is JsonValue v && v.TryGetValue<string>(out var s)
                && DateTime.TryParse(s, CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var parsed))
            {
                var utc = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
                changes.Add(new MuteRuleFieldChange("expires_at_utc", r => r.ExpiresAtUtc = utc));
            }
            else
            {
                error = $"'{spelling}' must be an ISO-8601 UTC timestamp (e.g. 2027-08-01T00:00:00Z), or null for a permanent rule.";
            }
        }

        /* #6231: the optional start. null clears it (the rule applies from now on); the canonical field is starts_at_utc. */
        void AddStart(string spelling, JsonNode? node)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange("starts_at_utc", r => r.StartsAtUtc = null));
            }
            else if (node is JsonValue v && v.TryGetValue<string>(out var s)
                && DateTime.TryParse(s, CultureInfo.InvariantCulture,
                    DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var parsed))
            {
                var utc = DateTime.SpecifyKind(parsed, DateTimeKind.Utc);
                changes.Add(new MuteRuleFieldChange("starts_at_utc", r => r.StartsAtUtc = utc));
            }
            else
            {
                error = $"'{spelling}' must be an ISO-8601 UTC timestamp (e.g. 2027-08-01T00:00:00Z), or null for a rule that applies from now.";
            }
        }

        /* #7040: the repeat schedule. recur_days is a list of day names (a comma-separated string is read the same way), null clears it
           (every day); recur_start / recur_end are HH:mm, null clears; recur_time_zone is an IANA or Windows id. The read spells the times
           recur_start_time / recur_end_time, accepted here as aliases so a read row can be sent back. The schedule as a whole is checked
           on the merged rule by the caller, not field by field. */
        void AddRecurDays(JsonNode? node)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange("recur_days", r => r.RecurDays = null));
                return;
            }

            List<string?> names = [];
            if (node is JsonArray array)
            {
                foreach (var item in array)
                {
                    if (item is JsonValue iv && iv.TryGetValue<string>(out var dayName))
                    {
                        names.Add(dayName);
                    }
                    else
                    {
                        error = "'recur_days' must be a list of day names (Mon..Sun or Monday..Sunday), or null for every day.";
                        return;
                    }
                }
            }
            else if (node is JsonValue sv && sv.TryGetValue<string>(out var dayText))
            {
                names.AddRange(dayText.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries));
            }
            else
            {
                error = "'recur_days' must be a list of day names (Mon..Sun or Monday..Sunday), or null for every day.";
                return;
            }

            if (!MuteRecurrence.TryParseDays(names, out var mask, out var dayProblem))
            {
                error = dayProblem;
            }
            else if (mask is null)
            {
                error = "'recur_days' holds no day names. Send null for every day.";
            }
            else
            {
                changes.Add(new MuteRuleFieldChange("recur_days", r => r.RecurDays = mask));
            }
        }

        void AddRecurTime(string spelling, string field, JsonNode? node, Action<MuteRule, TimeOnly?> set)
        {
            if (error != null) return;
            if (node is null)
            {
                changes.Add(new MuteRuleFieldChange(field, r => set(r, null)));
            }
            else if (node is JsonValue tv && tv.TryGetValue<string>(out var timeText) && MuteRecurrence.TryParseTime(timeText, out var time))
            {
                changes.Add(new MuteRuleFieldChange(field, r => set(r, time)));
            }
            else
            {
                error = $"'{spelling}' must be a 24-hour time such as 22:00, or null.";
            }
        }

        foreach (var prop in body)
        {
            if (error != null) break;
            switch (prop.Key)
            {
                case "recur_days": AddRecurDays(prop.Value); break;
                case "recur_start": AddRecurTime("recur_start", "recur_start_time", prop.Value, (r, t) => r.RecurStartTime = t); break;
                case "recur_start_time": AddRecurTime("recur_start_time", "recur_start_time", prop.Value, (r, t) => r.RecurStartTime = t); break;
                case "recur_end": AddRecurTime("recur_end", "recur_end_time", prop.Value, (r, t) => r.RecurEndTime = t); break;
                case "recur_end_time": AddRecurTime("recur_end_time", "recur_end_time", prop.Value, (r, t) => r.RecurEndTime = t); break;
                case "recur_time_zone": AddText("recur_time_zone", prop.Value, (r, v) => r.RecurTimeZone = v); break;
                case "action": AddAction(prop.Value); break;
                case "starts_at_utc": AddStart("starts_at_utc", prop.Value); break;
                case "starts_at": AddStart("starts_at", prop.Value); break;
                case "server_name": AddText("server_name", prop.Value, (r, v) => r.ServerName = v); break;
                case "server_id": AddInt("server_id", prop.Value, (r, v) => r.ServerId = v); break;
                case "metric_name": AddText("metric_name", prop.Value, (r, v) => r.MetricName = v); break;
                case "external_source": AddSource(prop.Value); break;
                case "database_pattern": AddText("database_pattern", prop.Value, (r, v) => r.DatabasePattern = v); break;
                case "query_text_pattern": AddText("query_text_pattern", prop.Value, (r, v) => r.QueryTextPattern = v); break;
                case "wait_type_pattern": AddText("wait_type_pattern", prop.Value, (r, v) => r.WaitTypePattern = v); break;
                case "job_name_pattern": AddText("job_name_pattern", prop.Value, (r, v) => r.JobNamePattern = v); break;
                case "client_app_pattern": AddText("client_app_pattern", prop.Value, (r, v) => r.ClientAppPattern = v); break;
                case "reason": AddText("reason", prop.Value, (r, v) => r.Reason = v); break;
                case "expires_at_utc": AddExpiry("expires_at_utc", prop.Value); break;
                /* create_mute_rule's parameter spelling, accepted as a write-only alias so a caller moving
                   from create to update does not trip on the payload suffix — the same courtesy the
                   settings tool extends to email_cooldown_minutes, and like there the canonical name is the
                   only one the read emits. */
                case "expires_at": AddExpiry("expires_at", prop.Value); break;
                case "enabled":
                    error = "'enabled' is not editable here: use set_mute_rule_enabled, which writes the flag alone.";
                    break;
                case "id":
                    error = "'id' is the rule's identity and cannot be edited. Pass the rule to edit as rule_id; send only the fields to change.";
                    break;
                case "created_at_utc":
                    error = "'created_at_utc' never moves: it is the creation date the Stale Mute Rules self-alert ages a rule from, and preserving it is the reason this verb exists.";
                    break;
                case "summary":
                    error = "'summary' is derived from the scope fields and is not stored: edit the fields it summarizes instead.";
                    break;
                default:
                    error = $"Unknown field '{prop.Key}'. Editable fields: server_name, server_id, metric_name, external_source, database_pattern, query_text_pattern, wait_type_pattern, job_name_pattern, client_app_pattern, reason, expires_at_utc, recur_days, recur_start, recur_end, recur_time_zone, action.";
                    break;
            }
        }

        /* Two accepted keys claiming ONE field — expires_at and expires_at_utc are the only pair that can.
           Refused for the reason the settings tool refuses its alias pair: letting one silently win would
           tell the caller both applied. */
        if (error == null && changes.GroupBy(c => c.Field, StringComparer.Ordinal).Any(g => g.Count() > 1))
        {
            error = "'expires_at' and 'expires_at_utc' are two names for the same field (and 'starts_at' and 'starts_at_utc', 'recur_start' and 'recur_start_time', 'recur_end' and 'recur_end_time' likewise); send only one of each pair.";
        }

        /* #7040: clearing both times clears the whole schedule. The days and the zone mean nothing without times and the schedule
           check refuses them alone, so a call that sends only recur_start:null and recur_end:null takes them with it. */
        if (error == null
            && body.Any(p => p.Key is "recur_start" or "recur_start_time" && p.Value is null)
            && body.Any(p => p.Key is "recur_end" or "recur_end_time" && p.Value is null))
        {
            if (!body.ContainsKey("recur_days"))
            {
                changes.Add(new MuteRuleFieldChange("recur_days", r => r.RecurDays = null));
            }

            if (!body.ContainsKey("recur_time_zone"))
            {
                changes.Add(new MuteRuleFieldChange("recur_time_zone", r => r.RecurTimeZone = null));
            }
        }

        return (changes, error);
    }

    /// <summary>
    /// Serializes the check-then-insert of <see cref="InsertUnlessDuplicateAsync"/> within this process, so a client retry that arrives
    /// while the first call is in flight sees that call's rule. It does not reach a second process writing the same table: the check
    /// guards a repeated call and is not a uniqueness constraint.
    /// </summary>
    private static readonly SemaphoreSlim s_createGate = new(1, 1);

    /// <summary>True inside <see cref="WithCreateGateAsync"/>, whose caller holds <see cref="s_createGate"/> already.</summary>
    private static readonly AsyncLocal<bool> s_createGateHeld = new();

    /// <summary>The singleton config rows update_alert_settings writes, in the order it writes them — see
    /// the statement-order note at the write itself. Also the read side's table set: the settings row is
    /// <see cref="DarlingAlertReader.AlertSettingsSelectSql"/>'s source and the notification row is
    /// <see cref="DarlingAlertReader.DeliveryCooldownSelectSql"/>'s.</summary>
    internal static readonly string[] WritableTables = { AlertSettingsTable, NotificationTable };

    /// <summary>
    /// The undo a write answer carries (#6403): the tool and arguments that put the change back, the same <c>{tool, arguments}</c>
    /// shape the collection-state, schedule and plan tools answer with.
    /// </summary>
    internal static object UndoCall(string tool, object arguments) => new { tool, arguments };

    private static string? Trimmed(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    /* #5654: a source name keeps the spaces-are-trimmed rule of every text field, but a line feed or other control character
       anywhere in it is refused rather than trimmed away, the same answer the verbs give a name with a trailing line feed. */
    private static bool HasControlCharacter(string? value) => value is not null && value.Any(char.IsControl);

    /// <summary>A small {status, message} envelope for a non-data write outcome (invalid / not_found / unavailable)
    /// — the same shape <see cref="DarlingMcpCustomViewTools"/> uses, so an MCP client can branch on the outcome
    /// kind. A successful update/create/delete returns its own data-bearing shape, not this.</summary>
    internal static string Outcome(string status, string message) =>
        JsonSerializer.Serialize(new { status, message }, McpHelpers.JsonOptions);
}
