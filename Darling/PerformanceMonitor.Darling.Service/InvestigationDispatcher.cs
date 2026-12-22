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
/// The dispatch hook of Level 1 investigations (#5632): resolves an alert's agent route and hands it to
/// <see cref="InvestigationRequestStore.OpenOrJoinAsync"/>, which opens a request, joins an open one of the same server
/// and family, or refuses at the route's limit.
///
/// <para>Per-row deliveries and single finding pages call <see cref="OpenForWebhookAsync"/> before the send and before
/// <c>RecordAlertAsync</c>. A finding summary calls <see cref="DispatchAsync"/> per page after its row is written.</para>
///
/// <para>Never starts one for a muted alert, a metric with no <see cref="InvestigationFamily.Of"/> family, or an alert no
/// route sends to an agent (<see cref="NotificationRouter.ResolveAgent"/>).</para>
///
/// <para>The dedup keys are a link only and never decide a join: an alert with no incidents has the constant
/// <c>{server}:{metric}</c> (#5632).</para>
///
/// <para>Only an alert with an agent route waits on the store before the send, so the webhook's
/// <c>{{investigation_json}}</c> token can name the request (#5821). The brief stays NULL until an agent claims it.</para>
///
/// <para>A new request, or a journaled join, fires <see cref="InvestigationOpenSignal.Opened"/> to wake long-polls (#5822,
/// #6003).</para>
///
/// <para>Never throws, cancellation included: a caller's catch would report a sent page as undelivered. A slow store is
/// bounded by the command timeout and <see cref="WithLockTimeout"/>.</para>
///
/// <para>The rules live in <see cref="InvestigationDispatchCore"/>, shared with Lite (#5820).</para>
/// </summary>
public sealed class InvestigationDispatcher
{
    /// <summary>The <c>lock_timeout</c> on the dispatcher's store connections, in milliseconds.</summary>
    public const int LockTimeoutMilliseconds = 5000;

    private readonly InvestigationDispatchCore _core;
    private readonly Func<Guid, CancellationToken, Task<(InvestigationRequestRow Row, string? Brief)?>>? _readRequest;
    private readonly McpDataDetail _dataDetail;

    /// <param name="store">The store, over a data source built from <see cref="WithLockTimeout"/>.</param>
    /// <param name="settings">Live alert settings, read per call.</param>
    /// <param name="logger">Where a failure is logged.</param>
    /// <param name="dataDetail">The <c>mcp.dataDetail</c> level the webhook token's brief is masked at (#5821). Defaults to the
    /// strictest.</param>
    /// <param name="openSignal">Fired when a request opens (#5822). Null fires nothing.</param>
    /// <param name="keys">Pseudonym key source, read over the owner connection when masking at <c>metadataOnly</c> (#6066).
    /// Null numbers per answer.</param>
    /// <param name="agentGate">Asked with server id and metric before opening or joining (#6005). False holds back only the
    /// agent request. Null holds nothing back.</param>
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
    /// Opens or joins the request for an alert about to be sent, and returns the webhook's <c>{{investigation_json}}</c> value
    /// (<see cref="InvestigationWebhookToken"/>), or null when none opened or joined (#5821). Call it before the send with the
    /// exact <paramref name="alertTimeUtc"/> and <paramref name="facts"/> the history row will carry, and do not also call
    /// <see cref="DispatchAsync"/> for that row. Never throws: a failed read-back still renders the request id.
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
