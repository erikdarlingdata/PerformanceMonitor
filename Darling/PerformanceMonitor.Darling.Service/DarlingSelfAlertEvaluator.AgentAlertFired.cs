/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// "Agent Alert Fired" (#14043): an enabled SQL Server Agent alert whose occurrence count rose since the last capture judged, one message per
/// Agent alert. Reads the captures the <c>agent_alerts</c> collector stored and never the monitored server.
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /// <summary>The alert's metric name. A webhook automation key, so it stays the same.</summary>
    internal const string AgentAlertFiredMetric = SevereErrorCoverage.FiredMetricName;

    /// <summary>
    /// The <c>collect.agent_alert_marks</c> key of the newest capture whose firings were all handled. Its <c>alerted_at</c> is that capture's
    /// <c>collection_time</c>, not the time of a send.
    /// </summary>
    internal const string AgentAlertFiredMark = "agent_alert_fired";

    /// <summary>A capture older than this is not announced, so a long outage does not end in a page about last week.</summary>
    internal static readonly TimeSpan AgentAlertFiredReach = TimeSpan.FromHours(24);

    /// <summary>How long a send that the delivery cooldown refused, or folded into another, waits before the next try.</summary>
    internal static readonly TimeSpan AgentAlertFiredRetry = TimeSpan.FromMinutes(5);

    /// <summary>How far the clock may be behind the mark, as after a time sync, before the pass takes a new starting point instead of waiting.</summary>
    internal static readonly TimeSpan AgentAlertFiredClockStep = TimeSpan.FromMinutes(5);

    private readonly Func<bool> _agentAlertFiredEnabled;

    private readonly ConcurrentDictionary<string, AgentAlertFiredState> _agentAlertFired = new();

    /// <summary>The servers whose stored mark this process has already deleted while the alert is off.</summary>
    private readonly ConcurrentDictionary<string, bool> _agentAlertFiredForgotten = new();

    /// <summary>When each Agent alert was last sent, keyed by <see cref="AgentAlertStampKey"/>.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastAgentAlertFired = new();

    /// <summary>What one server's pass remembers between captures.</summary>
    private sealed class AgentAlertFiredState
    {
        public DateTime? Mark { get; set; }

        /// <summary>
        /// The alerts already sent, or named in another server's message, up to a capture the mark has not reached, because another alert or a newer
        /// firing still waits. In memory only: a restart in that time can send one of them again, and loses none.
        /// </summary>
        public Dictionary<AgentAlertIdentity, DateTime> SentThrough { get; } = [];

        /// <summary>When a refused or folded send was tried.</summary>
        public Dictionary<AgentAlertIdentity, DateTime> RefusedAt { get; } = [];

        /// <summary>Each folded send, with the newest capture its firing was judged at. In memory only: after a restart the firing is tried again.</summary>
        public Dictionary<AgentAlertIdentity, (AlertDelivery Delivery, DateTime Through)> Folded { get; } = [];
    }

    private bool AgentAlertFiredOn => _settings.AlertsEnabled && _agentAlertFiredEnabled();

    private static string AgentAlertStampKey(string key, AgentAlertIdentity alert) =>
        string.Create(CultureInfo.InvariantCulture, $"{key}|{alert.AlertId}|{alert.AlertName}");

    /// <summary>
    /// Deletes the stored mark of a server while the alert is off, so turning it on again starts from the newest capture. Runs ahead of the master
    /// switch and the connection checks, because those return before the pass. Once per server and process.
    /// </summary>
    internal async Task ForgetAgentAlertFiredWhileOffAsync(NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        var key = Key(serverId);
        if (AgentAlertFiredOn)
        {
            _agentAlertFiredForgotten.TryRemove(key, out _);
            return;
        }

        if (_agentAlertFiredForgotten.ContainsKey(key))
        {
            return;
        }

        ForgetAgentAlertFired(key);
        try
        {
            await using var command = postgres.CreateCommand("DELETE FROM collect.agent_alert_marks WHERE server_id = $1 AND mark_key = $2");
            command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(AgentAlertFiredMark);
            await command.ExecuteNonQueryAsync(cancellationToken);
            _agentAlertFiredForgotten[key] = true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* A write, not a condition read, so the swallowed-read counter does not count it. The next pass tries again. */
            _logger?.LogWarning(ex, "[{Server}] The Agent Alert Fired mark could not be deleted: {Message}", serverName, ex.Message);
        }
    }

    /// <summary>Drops the server's in-memory state. The stored mark stays.</summary>
    private void ForgetAgentAlertFired(string key)
    {
        _agentAlertFired.TryRemove(key, out _);
        foreach (var stamp in _lastAgentAlertFired.Keys.Where(k => k.StartsWith(key + "|", StringComparison.Ordinal)))
        {
            _lastAgentAlertFired.TryRemove(stamp, out _);
        }
    }

    /// <summary>
    /// One pass for one server. With no mark, the newest capture becomes the starting point and nothing is sent. Otherwise every capture after the
    /// mark is judged, and the mark moves only when no firing is left to send again.
    /// </summary>
    internal async Task CheckAgentAlertsFiredAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        if (!AgentAlertFiredOn || IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();
        var state = _agentAlertFired.GetOrAdd(key, static _ => new AgentAlertFiredState());
        state.Mark ??= await ReadWithOneRetryAsync(
            token => ReadAgentAlertFiredMarkAsync(postgres, serverId, token), serverId, AgentAlertFiredReadName, cancellationToken);

        /* The clock stepped back a little: a new starting point would send the last firing again (#14043), and the clock soon passes the mark. */
        if (state.Mark > now && state.Mark - now <= AgentAlertFiredClockStep)
        {
            return;
        }

        /* A mark far ahead of the clock would hide every capture until the clock passes it. */
        if (state.Mark is not { } mark || mark > now)
        {
            var newest = await ReadWithOneRetryAsync(
                token => AgentAlertFirings.ReadNewestCaptureAsync(
                    postgres, serverId, now - AgentAlertFiredReach, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, token),
                serverId, AgentAlertFiredReadName, cancellationToken);
            if (newest is { } start && !IsStaleSweep(serverId, sweepGeneration))
            {
                await MoveAgentAlertFiredMarkAsync(postgres, serverId, state, start, cancellationToken);
            }

            return;
        }

        var after = mark > now - AgentAlertFiredReach ? mark : now - AgentAlertFiredReach;
        var captures = await ReadWithOneRetryAsync(
            token => AgentAlertFirings.ReadAsync(postgres, serverId, after, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, token),
            serverId, AgentAlertFiredReadName, cancellationToken);
        if (captures.Count == 0)
        {
            return;
        }

        var newestCapture = captures[^1].CapturedAt;
        SettleNamedElsewhere(state);
        var waiting = false;
        foreach (var firing in AgentAlertFirings.Judge(captures, a => state.SentThrough.TryGetValue(a, out var sent) ? sent : null))
        {
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            if (await FireAgentAlertFiredAsync(key, serverId, serverName, firing, newestCapture, state, now, cancellationToken))
            {
                state.SentThrough[firing.Alert] = newestCapture;
            }
            else
            {
                waiting = true;
            }
        }

        if (!waiting && !IsStaleSweep(serverId, sweepGeneration))
        {
            await MoveAgentAlertFiredMarkAsync(postgres, serverId, state, newestCapture, cancellationToken);
        }
    }

    /// <summary>
    /// Closes each folded firing that a message has named since, up to the capture it was judged at. A firing captured after that stays open.
    /// </summary>
    private static void SettleNamedElsewhere(AgentAlertFiredState state)
    {
        foreach (var (alert, (_, through)) in state.Folded.Where(static f => f.Value.Delivery.NamedElsewhere).ToList())
        {
            state.SentThrough[alert] = through;
            state.Folded.Remove(alert);
            state.RefusedAt.Remove(alert);
        }
    }

    /// <summary>
    /// Sends one Agent alert's firings. False when nothing reached a reader (the alert cooldown holds it, or every channel failed, refused or
    /// folded it), so the firing waits. A muted or digest-held firing, also inside the cooldown, or one with no channel configured, is done.
    /// </summary>
    private async Task<bool> FireAgentAlertFiredAsync(
        string key, int serverId, string serverName, AgentAlertFiring firing, DateTime newestCapture, AgentAlertFiredState state, DateTime now,
        CancellationToken cancellationToken)
    {
        var stamp = AgentAlertStampKey(key, firing.Alert);

        /* Judged before the cooldown: a firing that waited through the mute would be sent after it. */
        var silenced = MuteJudgment.Judge(_isAlertMuted, _digestWindowReason, new AlertMuteContext
        {
            ServerName = serverName,
            ServerId = serverId,
            MetricName = AgentAlertFiredMetric
        }).Silenced;
        if (!silenced
            && (!CooldownElapsed(_lastAgentAlertFired, stamp, now)
                || (state.RefusedAt.TryGetValue(firing.Alert, out var refused) && refused <= now && now - refused < AgentAlertFiredRetry)))
        {
            return false;
        }

        state.RefusedAt.Remove(firing.Alert);
        state.Folded.Remove(firing.Alert);
        var context = AgentAlertFiredCard.BuildContext(serverName, serverId, firing, SensitiveStatements.Text);
        context = AlertSampleAge.Stamp(context, "SQL Server Agent alert history", DateTime.SpecifyKind(firing.Newest.CapturedAt, DateTimeKind.Utc), now)!;
        var summary = AgentAlertFiredCard.Summary(firing);
        if (!silenced)
        {
            /* Only a send starts the cooldown, so a silenced firing leaves the one of an earlier send running. */
            _lastAgentAlertFired[stamp] = now;
        }

        var delivery = await FireAsync(
            key, serverName, AgentAlertFiredMetric, AgentAlertFiredCard.CurrentValue(firing), AgentAlertFiredCard.ThresholdText,
            detail: AlertContextBuilders.ContextToDetailText(context) ?? summary,
            severity: AgentAlertFiredCard.Severity(firing),
            shortMessage: summary,
            numericCurrentValue: firing.Firings,
            numericThresholdValue: null,
            cancellationToken,
            context: context);
        if (AfterSelfFire(AgentAlertFiredMetric, _lastAgentAlertFired, stamp, now, SharedCooldown, delivery))
        {
            return false;
        }

        if (delivery is { Sent: false, Channel: AlertDelivery.ChannelFailed or AlertDelivery.ChannelThrottled or AlertDelivery.ChannelFolded })
        {
            /* Nothing went out, so the alert cooldown does not start. The retry interval paces the next try. */
            _lastAgentAlertFired.TryRemove(stamp, out _);
            state.RefusedAt[firing.Alert] = now;
            if (delivery.Channel == AlertDelivery.ChannelFolded)
            {
                state.Folded[firing.Alert] = (delivery, newestCapture);
            }

            return false;
        }

        return true;
    }

    private static async Task<DateTime?> ReadAgentAlertFiredMarkAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        var marks = await ReadAgentMarksAsync(connection, serverId, cancellationToken);
        return marks.TryGetValue(AgentAlertFiredMark, out var mark) ? mark : null;
    }

    private static async Task MoveAgentAlertFiredMarkAsync(
        NpgsqlDataSource postgres, int serverId, AgentAlertFiredState state, DateTime capturedAt, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await StampAgentMarksAsync(connection, serverId, [AgentAlertFiredMark], capturedAt, cancellationToken);
        state.Mark = capturedAt;
        state.SentThrough.Clear();
        state.RefusedAt.Clear();
        state.Folded.Clear();
    }
}
