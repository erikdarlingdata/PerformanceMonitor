/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The dispatch hook of Level 1 investigations (#5632 Phase A): for an alert about to be sent, or whose history row was just written, it
/// resolves the alert's agent route and hands it to <see cref="InvestigationRequestStore.OpenOrJoinAsync"/>, which opens a request, joins the
/// alert to an open or claimed one of the same server and family while its alerts keep firing (within 30 minutes of its latest alert, up to
/// 4 hours after its first), or refuses at the route's limit.
///
/// <para>Call sites: <see cref="DarlingAlertDeliverer"/> per row (a Per-event split writes a row per incident) and
/// <see cref="DarlingFindingAlertSender.SendFindingAlertAsync"/> for a single page (never a digest, which is a batch) call
/// <see cref="OpenForWebhookAsync"/> before the send and before <c>RecordAlertAsync</c>. <see cref="DarlingFindingAlertSender.SendFindingSummaryAsync"/>
/// calls <see cref="DispatchAsync"/> per held page it names, after its row is written. The other <c>RecordAlertAsync</c> callers write resolution
/// rows only, which are not alerts.</para>
///
/// <para>Never starts one: a muted alert, an alert whose metric has no family in <see cref="InvestigationFamily.Of"/> (daily reports,
/// recovery alerts), or an alert no route sends to an agent (<see cref="NotificationRouter.ResolveAgent"/> answers null).</para>
///
/// <para>The request's alert row carries the history row's <see cref="AlertHistoryRecord.AlertTimeUtc"/> (written into
/// <c>config_alert_log.alert_time</c>), its server and metric, the values the history row stores (<see cref="InvestigationAlertFacts"/>, #5821),
/// and the dedup key the send path derives (<see cref="WebhookAlertService.DerivePagerDutyDedupKeyForSend"/>) followed by every incident's own
/// key. The keys are the link only and never decide a join (#5632), since the send path's key is the constant <c>{server}:{metric}</c> for an
/// alert with no incidents.</para>
///
/// <para>#5821: <see cref="OpenForWebhookAsync"/> runs before the channels post and before the row is written, with the instant the row will
/// carry, so the generic webhook's <c>{{investigation_json}}</c> token can name the request. Only an alert with an agent route waits on the
/// store there. The wait is the open or join, plus one read-back only when the webhook's body template has the token, each under the store's
/// command timeout. The finding summary still dispatches after its row, because one page naming several alerts is no one request's own.</para>
///
/// <para>The brief is not composed here: it is built when an agent claims the request (<see cref="InvestigationRequestStore.SetBriefAsync"/>
/// needs the claim id), so the dispatcher leaves <c>brief</c> NULL.</para>
///
/// <para>Long-poll wake-up (#5822, #6003): when the store answers <see cref="InvestigationOpenOutcome.Opened"/>, or a join it journaled as
/// <c>joined</c> (a new metric or a higher severity), the dispatcher fires <see cref="InvestigationOpenSignal.Opened"/> through the
/// <c>opened</c> delegate, waking every <c>wait_for_investigation_requests</c> call on the route. The signal carries nothing: the woken call
/// reads the committed request.</para>
///
/// <para>Never throws: a failure, cancellation included, is logged and the delivery goes on, because the callers' catch would turn a throw
/// into a null delivery that misreports a sent page. Store connections carry a 5-second <c>lock_timeout</c> (<see cref="WithLockTimeout"/>);
/// a slow store is bounded by the command timeout.</para>
///
/// <para>Shared core (#5820): the rules live in <see cref="InvestigationDispatchCore"/> in <c>PerformanceMonitor.Notifications</c> so Lite runs
/// the same ones. This wrapper adds the PostgreSQL store, the lock timeout, the process's open signal, and the webhook token read-back.</para>
/// </summary>
public sealed class InvestigationDispatcher
{
    /// <summary>The <c>lock_timeout</c> on the dispatcher's store connections, in milliseconds.</summary>
    public const int LockTimeoutMilliseconds = 5000;

    private readonly InvestigationDispatchCore _core;
    private readonly Func<Guid, CancellationToken, Task<(InvestigationRequestRow Row, string? Brief)?>>? _readRequest;
    private readonly McpDataDetail _dataDetail;

    /// <param name="store">The store, over a data source built from <see cref="WithLockTimeout"/>.</param>
    /// <param name="settings">The live alert settings: the route list and the PagerDuty auto-resolve flag are read per call.</param>
    /// <param name="logger">Where a failure is logged.</param>
    /// <param name="dataDetail">#5821: the <c>mcp.dataDetail</c> level the webhook token's brief is masked at. The default is the strictest.</param>
    /// <param name="openSignal">Fired when a request opens (#5822); null fires nothing.</param>
    /// <param name="keys">#6066: the store's pseudonym key source, read over the owner connection when the token's brief is masked at <c>metadataOnly</c>; null numbers per answer.</param>
    /// <param name="agentGate">#6005: asked with the server id and metric before an agent request is opened or joined. False holds the agent
    /// request back and nothing else. Null (every caller but the worker) holds nothing back.</param>
    public InvestigationDispatcher(InvestigationRequestStore store, IAlertSettings settings, ILogger logger,
        McpDataDetail dataDetail = McpDataDetail.MetadataOnly, InvestigationOpenSignal? openSignal = null,
        Func<string, string, CancellationToken, Task<bool>>? agentGate = null, IPseudonymKeySource? keys = null)
        : this((store ?? throw new ArgumentNullException(nameof(store))).OpenOrJoinAsync, settings, logger,
            store.ReadRequestAsync, dataDetail, openSignal, agentGate, keys, store.RecordRecurringSkipAsync)
    {
    }

    /// <summary>The seam a test uses to stand a failing store in.</summary>
    internal InvestigationDispatcher(
        Func<InvestigationAlert, CancellationToken, Task<InvestigationOpenResult>> openOrJoin,
        IAlertSettings settings,
        ILogger logger,
        Func<Guid, CancellationToken, Task<(InvestigationRequestRow Row, string? Brief)?>>? readRequest = null,
        McpDataDetail dataDetail = McpDataDetail.MetadataOnly,
        InvestigationOpenSignal? openSignal = null,
        Func<string, string, CancellationToken, Task<bool>>? agentGate = null,
        IPseudonymKeySource? keys = null,
        Func<InvestigationAlert, CancellationToken, Task>? recurringSkipped = null)
    {
        ArgumentNullException.ThrowIfNull(logger);
        _core = new InvestigationDispatchCore(openOrJoin, settings, logger, openSignal is null ? null : openSignal.Opened, agentGate, keys,
            recurringSkipped);
        _readRequest = readRequest;
        _dataDetail = dataDetail;
    }

    /// <summary>
    /// <paramref name="connectionString"/> with <c>-c lock_timeout=5000</c> appended to its <c>Options</c>, for the data source the dispatcher
    /// and the expiry sweep share. Connection-level, so it holds on every pooled connection of that data source and no other.
    /// </summary>
    public static string WithLockTimeout(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        var option = "-c lock_timeout=" + LockTimeoutMilliseconds.ToString(CultureInfo.InvariantCulture);
        builder.Options = string.IsNullOrWhiteSpace(builder.Options) ? option : builder.Options + " " + option;
        return builder.ConnectionString;
    }

    /// <summary>
    /// Opens or joins an investigation request for one written alert row, when its route sends it to an agent. Call it after
    /// <c>RecordAlertAsync</c> with the record that call wrote and the context the row was written from. Never throws.
    /// A finding page passes its lead finding's full story path hash (the metric name holds only eight characters of it). An engine alert passes null.
    /// </summary>
    public Task<InvestigationOpenOutcome?> DispatchAsync(
        AlertHistoryRecord record, AlertContext? context, string? storyPathHash = null, bool recurringAtThisHour = false,
        CancellationToken cancellationToken = default) =>
        _core.DispatchAsync(record, context, storyPathHash, recurringAtThisHour, cancellationToken);

    /// <summary>The shared core, for the change watch's pass (#6234).</summary>
    internal InvestigationDispatchCore Core => _core;

    /// <summary>
    /// #5821: the values an alert's history row stores, for its link rows (<see cref="InvestigationDispatchCore.Facts"/>).
    /// </summary>
    public static InvestigationAlertFacts Facts(
        string currentValueText, double? numericCurrentValue, string thresholdValueText, double? numericThresholdValue,
        bool muted, string? detailText, string? contextJson) =>
        InvestigationDispatchCore.Facts(
            currentValueText, numericCurrentValue, thresholdValueText, numericThresholdValue, muted, detailText, contextJson);

    /// <summary>
    /// #5821: opens or joins the request for an alert about to be sent and recorded, and returns the generic webhook's
    /// <c>{{investigation_json}}</c> value (<see cref="InvestigationWebhookToken"/>), or null when no request was opened or joined.
    /// Call it before the send, with the exact <paramref name="alertTimeUtc"/> the history row will carry and <paramref name="facts"/> holding the
    /// values it will store, and do not also call <see cref="DispatchAsync"/> for that row. The request is read back only when the webhook's
    /// body template has the token (<see cref="WebhookAlertService.TemplateCarriesInvestigationToken"/>), otherwise the value names the id only.
    /// Never throws: a failed read-back or an unrenderable brief still renders the request id.
    /// </summary>
    public Task<string?> OpenForWebhookAsync(
        string serverId, string serverName, string metricName, bool muted, DateTime alertTimeUtc, AlertContext? context,
        string? storyPathHash = null, InvestigationAlertFacts? facts = null, bool recurringAtThisHour = false,
        CancellationToken cancellationToken = default)
    {
        return _core.OpenForWebhookAsync(
            serverId, serverName, metricName, muted, alertTimeUtc, context, storyPathHash, facts,
            _readRequest, _dataDetail, recurringAtThisHour, cancellationToken);
    }
}
