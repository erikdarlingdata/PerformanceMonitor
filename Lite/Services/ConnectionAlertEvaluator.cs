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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>The alert settings one connection check reads.</summary>
/// <param name="NoticesOn">Alerts and connection notices are both on. Off, the state is still tracked and nothing is sent.</param>
/// <param name="NotifyDownAtStartup">Announce a server that is already down at its first reading (#1659).</param>
/// <param name="RefireMinutes">Repeat a standing outage every this many minutes, or 0 for never (#1659).</param>
public readonly record struct ConnectionAlertSettings(bool NoticesOn, bool NotifyDownAtStartup, int RefireMinutes);

/// <summary>One connection notice to send. Every down notice has the same metric name, because webhook automation matches on it.</summary>
public sealed record ConnectionNotice(string MetricName, string CurrentValue, string DetailText)
{
    /// <summary>True when the outage ended long before this start (<see cref="AlertHistoryStanding.OldOpenFireAge"/>): the row is written,
    /// and nobody gets a message.</summary>
    public bool HistoryOnly { get; init; }

    public bool IsRestored => MetricName == ConnectionAlertEvaluator.RestoredMetric;
}

/// <summary>What one reading of a server means.</summary>
/// <param name="StateChanged">The first reading of the server, or a different answer than the last one.</param>
/// <param name="Notice">The notice to send now, or null.</param>
/// <param name="AskHistory">Call <see cref="ConnectionAlertEvaluator.EndedWhileClosedAsync"/> for this server.</param>
public readonly record struct ConnectionCheck(
    ConnectionAlertDecision Decision, bool StateChanged, ConnectionNotice? Notice, bool AskHistory);

/// <summary>
/// Decides Lite's "Server Unreachable" and "Server Restored" notices from each server's readings. WPF-free: the window reads
/// the servers and delivers what this returns. Not thread-safe, so every call comes from the UI thread.
/// </summary>
public sealed class ConnectionAlertEvaluator
{
    public const string UnreachableMetric = "Server Unreachable";
    public const string RestoredMetric = "Server Restored";

    private readonly IAlertHistoryStore? _history;
    private readonly Func<TimeSpan> _alertCooldown;
    private readonly Func<DateTime> _utcNow;

    /// <summary>History rows at or after this instant are this run's own.</summary>
    private readonly DateTime _startUtc;

    private readonly Dictionary<string, bool> _previousStates = new();

    /// <summary>When the last down notice was sent per server, whatever the send reported: the re-fire clock (#1659).</summary>
    private readonly Dictionary<string, DateTime> _lastDownNoticeUtc = new();

    /// <summary>When a "Server Unreachable" that no channel delivered is due again (#4795).</summary>
    private readonly FailedSendRetryTracker _retries = new();

    /// <summary>The servers whose "Server Unreachable" send has not answered yet, which holds their retry back (#4795).</summary>
    private readonly ConnectionAlertSendsInFlight _sends = new();

    /// <summary>The history ids whose earlier run needs no more asking: the history answered, or this run saw the outage itself.
    /// Kept through <see cref="Forget"/>, so a server that is removed and added again is not restored twice.</summary>
    private readonly HashSet<int> _historySettled = new();

    /// <summary>The running history read per server. An offline reading or a removal takes it out, and its answer is then dropped.</summary>
    private readonly Dictionary<string, object> _historyReads = new();

    /// <param name="history">The alert history, or null to never look for an outage of an earlier run.</param>
    /// <param name="alertCooldown">The longest wait before a failed send is tried again, read when the send answers.</param>
    public ConnectionAlertEvaluator(IAlertHistoryStore? history, Func<TimeSpan> alertCooldown, Func<DateTime>? utcNow = null)
    {
        _history = history;
        _alertCooldown = alertCooldown;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _startUtc = _utcNow();
    }

    /// <summary>
    /// Judges one reading. The caller sends the notice and then calls <see cref="Store"/>, so a check that throws in
    /// between finds the same edge again.
    /// </summary>
    /// <param name="historyServerId">The server id the notices are written to the alert history under.</param>
    public ConnectionCheck Judge(
        string serverId, int historyServerId, bool isOnline, string? errorMessage, ConnectionAlertSettings settings)
    {
        /* Null: never observed, a silent baseline. */
        bool? previouslyOnline = _previousStates.TryGetValue(serverId, out var previous) ? previous : null;

        /* #4732: one clock reading for the policy and for both stamps, so a clock that stepped back is not waited out. */
        var nowUtc = _utcNow();
        var decision = ConnectionAlertPolicy.Decide(
            previouslyOnline,
            isOnline,
            settings.NotifyDownAtStartup,
            settings.RefireMinutes > 0 ? TimeSpan.FromMinutes(settings.RefireMinutes) : null,
            LastFiredStamp.TryGet(_lastDownNoticeUtc, serverId, nowUtc, out var lastDown) ? lastDown : null,
            nowUtc,
            _sends.RetryDueUtc(serverId, _retries, nowUtc));

        /* #4795: a restore ends the outage and its pending retry, whether or not a notice goes out. */
        if (decision == ConnectionAlertDecision.Restored)
        {
            _retries.Clear(serverId);
        }

        if (!isOnline)
        {
            /* This run saw the outage itself, so its own edge reports the end. */
            _historySettled.Add(historyServerId);
            _historyReads.Remove(serverId);
        }

        ConnectionNotice? notice = null;
        if (settings.NoticesOn)
        {
            notice = NoticeFor(decision, errorMessage ?? "unknown error", settings.RefireMinutes);
            if (decision == ConnectionAlertDecision.Restored)
            {
                _lastDownNoticeUtc.Remove(serverId);
            }
        }

        var askHistory = isOnline && settings.NoticesOn && _history is not null
            && !_historySettled.Contains(historyServerId) && !_historyReads.ContainsKey(serverId);
        return new ConnectionCheck(decision, previouslyOnline != isOnline, notice, askHistory);
    }

    /// <summary>Stores the reading as the server's last known state.</summary>
    public void Store(string serverId, bool isOnline) => _previousStates[serverId] = isOnline;

    private static ConnectionNotice? NoticeFor(ConnectionAlertDecision decision, string reason, int refireMinutes) => decision switch
    {
        ConnectionAlertDecision.Lost => new(UnreachableMetric, reason, reason),
        ConnectionAlertDecision.AlreadyDownAtFirstSight =>
            new(UnreachableMetric, reason, $"Already unreachable when monitoring started: {reason}"),
        /* #4795: with re-fire off a StillDown can only be the retry of an alert no channel delivered. */
        ConnectionAlertDecision.StillDown when refireMinutes <= 0 =>
            new(UnreachableMetric, reason, $"Still unreachable (the previous alert reached no channel, so it is sent again): {reason}"),
        ConnectionAlertDecision.StillDown =>
            new(UnreachableMetric, reason, $"Still unreachable (re-alerting every {refireMinutes} min): {reason}"),
        ConnectionAlertDecision.Restored => Restored(),
        _ => null
    };

    private static ConnectionNotice Restored() => new(RestoredMetric, "Online", "Connection restored");

    /// <summary>
    /// The "Server Restored" an earlier run still owes this server, or null. Reads the alert history off the calling thread.
    /// A failed read is logged and the next online reading asks again. Never throws.
    /// </summary>
    /// <param name="stillOnline">Asked after the read: the server still exists, is enabled and online, and notices are on.</param>
    public async Task<ConnectionNotice?> EndedWhileClosedAsync(string serverId, int historyServerId, Func<bool> stillOnline)
    {
        if (_history is not { } history)
        {
            return null;
        }

        var read = new object();
        _historyReads[serverId] = read;
        try
        {
            var standing = await history.GetStandingAsync(
                historyServerId.ToString(CultureInfo.InvariantCulture), UnreachableMetric, new[] { RestoredMetric }, null, _startUtc);

            if (!IsCurrent(serverId, read) || !stillOnline())
            {
                return null;
            }

            _historySettled.Add(historyServerId);
            return standing.NewestOpen() is { } open
                ? Restored() with { HistoryOnly = _utcNow() - open.FireAtUtc > AlertHistoryStanding.OldOpenFireAge }
                : null;
        }
        catch (Exception ex)
        {
            AppLogger.Warn("ConnectionAlerts",
                $"Could not read the open {UnreachableMetric} alert of server {historyServerId} from the alert history, trying again at the next check: {ex.Message}");
            return null;
        }
        finally
        {
            if (IsCurrent(serverId, read))
            {
                _historyReads.Remove(serverId);
            }
        }
    }

    private bool IsCurrent(string serverId, object read) =>
        _historyReads.TryGetValue(serverId, out var current) && ReferenceEquals(current, read);

    /// <summary>
    /// Marks a "Server Unreachable" as sent and records its answer when it comes (#4795), so the check never waits on SMTP or a
    /// webhook. If every channel failed, the notice is due again after the failed-send delay while the server stays down.
    /// </summary>
    public async Task NoteUnreachableSentAsync(string serverId, Task<AlertDelivery?> send)
    {
        _lastDownNoticeUtc[serverId] = _utcNow();
        /* The retry is not cleared here: that would end the failed-send streak and its growing delay. */
        _sends.Begin(serverId);
        try
        {
            /* The caller stores this check's state before the answer is judged against it. */
            await Task.Yield();
            var delivery = await send;
            if (!_previousStates.TryGetValue(serverId, out var onlineNow) || onlineNow)
            {
                return;
            }

            if (_retries.Record(serverId, delivery, _utcNow(), _alertCooldown(), out var delay, out var failures))
            {
                AppLogger.Info("ConnectionAlerts",
                    $"Every channel failed for the Server Unreachable alert (failure {failures}); trying again in {delay}");
            }
        }
        catch (Exception ex)
        {
            AppLogger.Error("ConnectionAlerts", $"Recording the Server Unreachable delivery failed: {ex.Message}", ex);
        }
        finally
        {
            _sends.End(serverId);
        }
    }

    /// <summary>When the server's failed "Server Unreachable" is due again, or null.</summary>
    internal DateTime? RetryStampUtc(string serverId) => _retries.StampedDueUtc(serverId);

    /// <summary>Drops a removed server's state. A send or a history read still running then finds no state and does nothing.</summary>
    public void Forget(string serverId)
    {
        _retries.Clear(serverId);
        _previousStates.Remove(serverId);
        _lastDownNoticeUtc.Remove(serverId);
        _historyReads.Remove(serverId);
    }
}
