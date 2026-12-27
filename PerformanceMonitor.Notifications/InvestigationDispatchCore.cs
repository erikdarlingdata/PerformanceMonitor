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
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Product-neutral Level 1 investigation dispatch (#5632, #5820): resolves an alert's agent route and hands it to
/// <see cref="IInvestigationRequestStore.OpenOrJoinAsync"/> (open, join a recent same-family request, or refuse at the route's limit).
/// <para>Never started by a muted alert, a metric with no <see cref="InvestigationFamily.Of"/> family, or no agent route.</para>
/// <para>The request's alert row carries the history row's time, server, metric and values (#5821) and the dedup keys. The keys are
/// only a link and never decide a join: the send path's key is constant for an alert with no incidents.</para>
/// <para>The <c>opened</c> delegate runs only on <see cref="InvestigationOpenOutcome.Opened"/> (#5822). Never throws, cancellation
/// included: a caller's catch would report a sent page as not delivered.</para>
/// </summary>
public sealed class InvestigationDispatchCore
{
    private readonly Func<InvestigationAlert, CancellationToken, Task<InvestigationOpenResult>> _openOrJoin;
    private readonly IAlertSettings _settings;
    private readonly ILogger _logger;
    private readonly Action<int>? _opened;
    private readonly Func<string, string, CancellationToken, Task<bool>>? _agentGate;
    private readonly IPseudonymKeySource? _keys;
    private readonly Func<InvestigationAlert, CancellationToken, Task>? _recurringSkipped;

    /// <param name="openOrJoin">The store's open-or-join (<see cref="IInvestigationRequestStore.OpenOrJoinAsync"/>).</param>
    /// <param name="settings">Live alert settings, read per call.</param>
    /// <param name="logger">Where a failure is logged.</param>
    /// <param name="opened">Gets the route id when a request opens (#5822), optional.</param>
    /// <param name="keys">#6066: pseudonym key for masking a webhook brief at <c>metadataOnly</c>, null numbers per answer.</param>
    /// <param name="recurringSkipped">#6596: journals an alert skipped as recurring at this hour, optional.</param>
    public InvestigationDispatchCore(
        Func<InvestigationAlert, CancellationToken, Task<InvestigationOpenResult>> openOrJoin,
        IAlertSettings settings,
        ILogger logger,
        Action<int>? opened = null,
        Func<string, string, CancellationToken, Task<bool>>? agentGate = null,
        IPseudonymKeySource? keys = null,
        Func<InvestigationAlert, CancellationToken, Task>? recurringSkipped = null)
    {
        _agentGate = agentGate;
        _recurringSkipped = recurringSkipped;
        _keys = keys;
        _openOrJoin = openOrJoin ?? throw new ArgumentNullException(nameof(openOrJoin));
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _opened = opened;
    }

    /// <summary>
    /// Opens or joins an investigation request for one written alert row, when its route sends it to an agent. Call it after
    /// <c>RecordAlertAsync</c> with the record that call wrote and the context the row was written from. Never throws.
    /// A finding page passes its lead finding's full story path hash (the metric name holds only eight characters of it), an engine
    /// alert passes null.
    /// </summary>
    public async Task<InvestigationOpenOutcome?> DispatchAsync(
        AlertHistoryRecord record, AlertContext? context, string? storyPathHash = null, bool recurringAtThisHour = false,
        CancellationToken cancellationToken = default)
    {
        if (record is null)
        {
            return null;
        }

        var result = await OpenOrJoinAsync(
            record.ServerId, record.ServerName, record.MetricName, record.Muted,
            record.AlertTimeUtc ?? AlertHistoryEscalationSeed.TruncateToMicroseconds(DateTime.UtcNow),
            context, storyPathHash,
            Facts(record.CurrentValueText, record.NumericCurrentValue, record.ThresholdValueText, record.NumericThresholdValue,
                record.Muted, record.DetailText, record.ContextJson),
            cancellationToken, recurringAtThisHour: recurringAtThisHour);
        return result?.Outcome;
    }

    /// <summary>
    /// #6003: the alert's severity word for the request's <c>max_severity</c>: the tier graded at the fire site when it carries
    /// one, else the metric's own tier (red is critical; every other tier is warning).
    /// </summary>
    public static string SeverityOf(string metricName, AlertContext? context) =>
        context?.SeverityOverride switch
        {
            AlertSeverityLevel.Critical => InvestigationEvents.Critical,
            AlertSeverityLevel.Warning => InvestigationEvents.Warning,
            _ => AlertSeverity.ForMetric(metricName).HexColor == "#DC2626" ? InvestigationEvents.Critical : InvestigationEvents.Warning,
        };

    /// <summary>
    /// #5821: the values an alert's history row stores, for its link rows: the two numbers resolved from the numeric value or
    /// its display text exactly as the history store resolves them (<see cref="AlertValueParser.ResolveStoredValue"/>).
    /// </summary>
    public static InvestigationAlertFacts Facts(
        string currentValueText, double? numericCurrentValue, string thresholdValueText, double? numericThresholdValue,
        bool muted, string? detailText, string? contextJson) =>
        new(AlertValueParser.ResolveStoredValue(numericCurrentValue, currentValueText),
            AlertValueParser.ResolveStoredValue(numericThresholdValue, thresholdValueText),
            muted, detailText, contextJson);

    /// <summary>
    /// #5821: whether the generic webhook this alert posts to has <c>{{investigation_json}}</c> in its body template, resolved
    /// through the same router the send uses. Only then is the request read back: the token is in no shipped template.
    /// </summary>
    public bool GenericPostCarriesToken(string serverId, string metricName, AlertSeverityLevel? severity = null) =>
        WebhookAlertService.TemplateCarriesInvestigationToken(_settings.GenericWebhookBodyTemplate)
        && NotificationRouter.Resolve(metricName, _settings.NotificationRoutes, _settings, NotificationRouter.ParseServerId(serverId), severity)
            .Generic.Destination is not null;

    /// <summary>
    /// Opens or joins one alert's request when its route sends it to an agent. Never throws.
    /// </summary>
    /// <param name="recurringAtThisHour">#6596: the story is "recurring at this hour", so no request opens or joins and the skip is
    /// journaled.</param>
    /// <returns>The store's answer, or null when nothing was asked of it or it failed.</returns>
    public async Task<InvestigationOpenResult?> OpenOrJoinAsync(
        string serverId, string serverName, string metricName, bool muted, DateTime alertTimeUtc, AlertContext? context,
        string? storyPathHash, InvestigationAlertFacts? facts, CancellationToken cancellationToken,
        string triggerKind = InvestigationTriggerKinds.Alert, IReadOnlyList<string>? dedupKeys = null, Action<Exception>? failed = null,
        bool recurringAtThisHour = false, long? heldWindowId = null)
    {
        if (muted)
        {
            return null;
        }

        try
        {
            var family = InvestigationFamily.Of(metricName);
            if (family is null)
            {
                return null;
            }

            var routeServerId = NotificationRouter.ParseServerId(serverId);
            var route = NotificationRouter.ResolveAgent(metricName, _settings.NotificationRoutes, routeServerId,
                AlertSeverity.RouteTierOf(metricName, context));
            if (route is null)
            {
                return null;
            }

            /* #6005, D13: a host's agent gate (Darling's deadlock gate; null in Lite) may hold an agent request back. It sits
               after the route is resolved and before the store is asked, so it touches only the agent request: the page
               (the alert row and the send) is written by the caller whatever this answers. */
            if (_agentGate is not null && !await _agentGate(serverId, metricName, cancellationToken))
            {
                _logger.LogDebug("Investigation request for {Metric} on {Server} held back by the agent gate", metricName, serverName);
                return null;
            }

            var alert = new InvestigationAlert(
                route.RouteId,
                AlertHistoryServerIdentity.StorageId(serverId),
                serverName,
                family,
                metricName,
                alertTimeUtc,
                dedupKeys ?? DedupKeys(serverId, serverName, metricName, context, _settings),
                storyPathHash,
                route.AgentMaxPerHour,
                route.AgentMaxPerDay,
                route.AgentLeaseMinutes,
                route.AgentExpiryMinutes,
                facts)
            {
                /* #5912: the route's level is stamped on the request; the store lowers it to 1 for an alert of a custom rule
                   an agent last wrote, and to the lowest level on a join. */
                AutonomyLevel = route.AgentLevel ?? NotificationRoute.AgentLevelInvestigate,
                /* #6003, D6: a join above the request's max_severity is an event. */
                Severity = SeverityOf(metricName, context),
                /* #6234: a change watch's request goes through this same route, gate and store call; only its kind differs. */
                TriggerKind = triggerKind,
                /* #10246: the window that held every change of a change watch, for a request that opens after the window's tail. */
                HeldWindowId = heldWindowId,
            };

            /* #6596 (Erik's option 1, for the request only): a story the analysis pass labelled "recurring at this hour" fired
               in this hour and weekday slot for three weeks running, which is a scheduled job's signature. An agent would spend
               a claim and about ten tool calls to report that, every week. So no request is opened or joined. The skip is
               journaled so a person can see it. The alert row, its severity and its send are the caller's and stay as they are:
               ruling Q3 (#3653) is "label, not discount". */
            if (recurringAtThisHour)
            {
                _logger.LogInformation(
                    "Investigation request for {Metric} on {Server} not opened: its story is recurring at this hour (route {RouteId})",
                    metricName, serverName, route.RouteId);
                if (_recurringSkipped is not null)
                {
                    await _recurringSkipped(alert, cancellationToken);
                }

                return null;
            }

            var result = await _openOrJoin(alert, cancellationToken);
            switch (result.Outcome)
            {
                case InvestigationOpenOutcome.Opened:
                    _logger.LogInformation(
                        "Investigation request {RequestId} opened for {Metric} on {Server} (family {Family}, route {RouteId})",
                        result.RequestId, metricName, serverName, family, route.RouteId);
                    /* #9485: a request opened inside a change window is held, not handed to the request runner. */
                    if (!result.Held)
                    {
                        _opened?.Invoke(route.RouteId);
                    }

                    break;
                case InvestigationOpenOutcome.LimitReached:
                    _logger.LogWarning(
                        "Investigation not opened for {Metric} on {Server}: route {RouteId} reached its limit ({PerHour} an hour, {PerDay} a day)",
                        metricName, serverName, route.RouteId, route.AgentMaxPerHour, route.AgentMaxPerDay);
                    break;
                default:
                    _logger.LogDebug(
                        "Alert {Metric} on {Server} joined investigation request {RequestId}",
                        metricName, serverName, result.RequestId);
                    /* #6003: a join that brought a new metric or a higher severity is an event, and wakes the long-poll. */
                    if (result.Evented)
                    {
                        _opened?.Invoke(route.RouteId);
                    }

                    break;
            }

            return result;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(
                "Investigation dispatch failed for {Metric} on {Server}; the alert's delivery and record go on: {Message}",
                metricName, serverName, ex.Message);
            failed?.Invoke(ex);
            return null;
        }
    }

    /// <summary>
    /// #6234: opens the request for a change watch whose measures moved, through the alert path. Null when nothing was opened.
    /// <paramref name="requestKey"/> (the watch id) is the dedup key: a unique index admits one request per key, so a replay opens no
    /// second. <paramref name="failed"/> gets the exception when the open threw.
    /// </summary>
    public Task<InvestigationOpenResult?> OpenChangeWatchAsync(
        string serverId, string serverName, DateTime alertTimeUtc, InvestigationAlertFacts facts, CancellationToken cancellationToken,
        string? requestKey = null, Action<Exception>? failed = null, long? heldWindowId = null) =>
        OpenOrJoinAsync(serverId, serverName, InvestigationTriggerKinds.ChangeWatchMetric, false, alertTimeUtc, null, null, facts,
            cancellationToken, InvestigationTriggerKinds.ChangeWatch, requestKey is null ? null : new[] { requestKey }, failed,
            heldWindowId: heldWindowId);

    /// <summary>
    /// #5821, #5820: opens or joins the request for an alert about to be sent and returns the generic webhook's
    /// <c>{{investigation_json}}</c> value (<see cref="InvestigationWebhookToken"/>), or null when none was opened or joined.
    /// The request is read back only when the template has the token (<see cref="GenericPostCarriesToken"/>), else only the id is named.
    /// Never throws, and a failed read-back still renders the id.
    /// </summary>
    /// <param name="readRequest">The product's read of one request and brief, null reads nothing.</param>
    /// <param name="dataDetail">The <c>mcp.dataDetail</c> level the brief is masked at.</param>
    public async Task<string?> OpenForWebhookAsync(
        string serverId, string serverName, string metricName, bool muted, DateTime alertTimeUtc, AlertContext? context,
        string? storyPathHash, InvestigationAlertFacts? facts,
        Func<Guid, CancellationToken, Task<(InvestigationRequestRow Row, string? Brief)?>>? readRequest,
        McpDataDetail dataDetail, bool recurringAtThisHour = false, CancellationToken cancellationToken = default)
    {
        var result = await OpenOrJoinAsync(
            serverId, serverName, metricName, muted, alertTimeUtc, context, storyPathHash, facts, cancellationToken,
            recurringAtThisHour: recurringAtThisHour);
        if (result is not { RequestId: Guid requestId } || result.Outcome == InvestigationOpenOutcome.LimitReached)
        {
            return null;
        }

        var opened = result.Outcome == InvestigationOpenOutcome.Opened;
        try
        {
            (InvestigationRequestRow Row, string? Brief)? read = null;
            if (readRequest is not null && GenericPostCarriesToken(serverId, metricName, AlertSeverity.RouteTierOf(metricName, context)))
            {
                try
                {
                    read = await readRequest(requestId, cancellationToken);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(
                        "Investigation request {RequestId} could not be read back for the webhook; it carries the id only: {Message}",
                        requestId, ex.Message);
                }
            }

            var key = await PseudonymKeySources.KeyForAsync(_keys, dataDetail, cancellationToken);
            return InvestigationWebhookToken.Render(requestId, opened, read?.Row, read?.Brief, dataDetail, key);
        }
        catch (Exception ex)
        {
            /* The render parses and masks the stored brief; whatever fails there, the page still goes, carrying the id. The
               id-only render parses nothing. */
            _logger.LogWarning(
                "Investigation request {RequestId} could not be rendered for the webhook; it carries the id only: {Message}",
                requestId, ex.Message);
            return InvestigationWebhookToken.Render(requestId, opened, null, null, dataDetail);
        }
    }

    /// <summary>
    /// The PagerDuty-style dedup key the send path derives for this row, then every incident's own key: the store records a
    /// link row per distinct key, so the request names each incident of the alert and not only the first.
    /// </summary>
    internal static IReadOnlyList<string> DedupKeys(AlertHistoryRecord record, AlertContext? context, IAlertSettings settings) =>
        DedupKeys(record.ServerId, record.ServerName, record.MetricName, context, settings);

    private static List<string> DedupKeys(
        string serverId, string serverName, string metricName, AlertContext? context, IAlertSettings settings)
    {
        var keyServer = string.IsNullOrEmpty(serverId) ? serverName : serverId;
        var keys = new List<string>
        {
            WebhookAlertService.DerivePagerDutyDedupKeyForSend(keyServer, metricName, context, settings),
        };

        if (context?.Incidents is { Count: > 0 } incidents)
        {
            foreach (var incident in incidents)
            {
                if (!string.IsNullOrEmpty(incident.DedupKey) && !keys.Contains(incident.DedupKey))
                {
                    keys.Add(incident.DedupKey);
                }
            }
        }

        return keys;
    }

    /// <summary>
    /// One pass of the expiry sweep (#5632): <see cref="IInvestigationRequestStore.SweepAsync"/> expires lapsed leases and old
    /// requests, and a pass that changed anything is logged. The caller's loop owns the interval, pause and failure handling, so this
    /// throws what the store throws. A step that failed on its own is logged here (#13433).
    /// </summary>
    public static async Task<InvestigationSweepResult> SweepOnceAsync(
        IInvestigationRequestStore store, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(logger);
        var swept = await store.SweepAsync(cancellationToken);
        foreach (var failure in swept.Failures)
        {
            logger.LogWarning(failure.Error, "Investigation sweep: {Step} failed; it is tried again next pass", failure.Step);
        }

        if (swept.LeasesLapsed > 0 || swept.Expired > 0 || swept.Resolved > 0 || swept.FollowUps > 0 || swept.ChangeWindowsClosed > 0)
        {
            logger.LogInformation(
                "Investigation sweep: {Lapsed} lapsed lease(s) journaled, {Expired} request(s) expired, {Resolved} request(s) resolved, {FollowUps} follow-up(s) opened, {Windows} change window(s) closed",
                swept.LeasesLapsed, swept.Expired, swept.Resolved, swept.FollowUps, swept.ChangeWindowsClosed);
        }

        return swept;
    }
}
