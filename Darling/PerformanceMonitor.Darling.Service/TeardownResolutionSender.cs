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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Sends the resolution of an alert whose rule was deleted or whose external source was removed. Both can happen where no channel is
/// at hand (the Viewer, the web page, MCP, the command line), so they leave a closing history row and this sends it.
/// </summary>
internal sealed class TeardownResolutionSender
{
    private readonly TeardownResolutionStore _store;
    private readonly Func<bool> _alertsEnabled;
    private readonly IAlertResolutionSender _sender;
    private readonly Func<string, string, string, string?, IReadOnlyCollection<AlertSeverityLevel?>, CancellationToken, Task<AlertChannelOutcome>> _resolvePagerDuty;
    private readonly ILogger _logger;

    public TeardownResolutionSender(
        TeardownResolutionStore store,
        Func<bool> alertsEnabled,
        IAlertResolutionSender sender,
        Func<string, string, string, string?, IReadOnlyCollection<AlertSeverityLevel?>, CancellationToken, Task<AlertChannelOutcome>> resolvePagerDuty,
        ILogger logger)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _alertsEnabled = alertsEnabled ?? throw new ArgumentNullException(nameof(alertsEnabled));
        _sender = sender ?? throw new ArgumentNullException(nameof(sender));
        _resolvePagerDuty = resolvePagerDuty ?? throw new ArgumentNullException(nameof(resolvePagerDuty));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>The context of a removed source's closing row: where the alert came from, and the key and severities its fires went out with.</summary>
    internal static string ExternalContext(string source, string alertKey, string serverKey, string? firedSeverities)
    {
        var node = JsonNode.Parse(AlertContextSerializer.Serialize(
            new AlertContext { External = new AlertExternalOrigin(source, alertKey, 0) })!)!.AsObject();
        node[TeardownResolutionStore.ContextMember] = new JsonObject { ["ServerKey"] = serverKey, ["Severities"] = firedSeverities };
        return node.ToJsonString();
    }

    /// <summary>One pass. With alerts off nothing is sent and the rows wait, as a firing alert does.</summary>
    public async Task SendAsync(CancellationToken cancellationToken)
    {
        if (!_alertsEnabled())
        {
            return;
        }

        IReadOnlyList<UnsentTeardown> rows;
        try
        {
            rows = await _store.ListUnsentAsync(DateTime.UtcNow, AlertFamily.ExternalMetricPrefix, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning("Could not read the closed alerts whose resolution is not sent yet: {Message}", ex.Message);
            return;
        }

        foreach (var row in rows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                if (row.CustomMetric is { } metric)
                {
                    await TakeAndSendAsync(row, row.ServerId.ToString(CultureInfo.InvariantCulture), metric, AlertResolutionSendOptions.Default, cancellationToken);
                }
                else
                {
                    await SendExternalAsync(row, cancellationToken);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogWarning("Could not send the resolution {Title} on {Server}: {Message}", row.Title, row.ServerName, ex.Message);
            }
        }
    }

    private async Task SendExternalAsync(UnsentTeardown row, CancellationToken cancellationToken)
    {
        AlertContextSerializer.TryDeserialize(row.ContextJson, out var context);
        var node = JsonNode.Parse(row.ContextJson!)!.AsObject();
        if (context?.External is not { } origin || node[TeardownResolutionStore.ContextMember] is not JsonObject teardown)
        {
            return;
        }

        var serverKey = (string?)teardown["ServerKey"] ?? string.Empty;
        if (await _store.FiresAgainAsync(row, serverKey, AlertFamily.ExternalMetricPrefix, cancellationToken))
        {
            return;
        }

        var metric = ExternalAlertDrain.MetricNameFor(origin.Source, origin.Key);

        /* PagerDuty first and by severity, as the drain's clear does it. When it fails the row waits for the next pass. */
        var pagerDuty = await _resolvePagerDuty(
            metric, row.ServerName, serverKey, row.DetailText,
            ExternalAlertDrain.SeveritiesOfFired((string?)teardown["Severities"]), cancellationToken);
        if (pagerDuty == AlertChannelOutcome.Failed)
        {
            return;
        }

        node.Remove(TeardownResolutionStore.ContextMember);
        await TakeAndSendAsync(
            row, serverKey, metric, new AlertResolutionSendOptions(origin.Source, ClosePagerDuty: false, node.ToJsonString()), cancellationToken);
    }

    private async Task TakeAndSendAsync(
        UnsentTeardown row, string serverKey, string metric, AlertResolutionSendOptions options, CancellationToken cancellationToken)
    {
        if (await _store.TakeAsync(row, cancellationToken))
        {
            /* Not cancelled from here: the send writes the closing row that was taken out. */
            await _sender.DeliverResolutionAsync(
                new AlertResolution(serverKey, row.ServerName, metric, row.Title, row.DetailText), options, CancellationToken.None);
        }
    }
}
