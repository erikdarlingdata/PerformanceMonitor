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
using System.Linq;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Lite's distributed availability group alert state machine (#12342), the twin of Darling's
/// <c>DarlingSelfAlertEvaluator</c> DAG section, over the SAME <see cref="DagAlertPolicy"/> judgements, wording and metric names.
///
/// <para>Three standing conditions per LINK (DAG + member AG): "Distributed AG Link Disconnected", "Distributed AG Link Not Healthy"
/// and "Distributed AG Lag", each with a recovery notice. State is keyed by the link alone, never by server, and one monitored
/// server judges each DAG (<see cref="DagAlertPolicy.ClassifyVantage"/>), so the global primary's and the forwarder's views of one
/// link alert once. The disconnect alert repeats on the AG disconnect re-fire interval, the other two on the connection re-fire
/// interval, and a repeat of an alert no channel took is the failed-send retry (#4795), as for the AG alerts.</para>
///
/// <para>The result is returned for the caller to deliver, as <see cref="AgAlertEvaluator"/> does; the caller hands each
/// delivery's answer back through <see cref="NoteSent"/>, which is what opens the re-fire window (#2426). WPF-free and clock-injected for tests.</para>
/// </summary>
public sealed class DagAlertEvaluator
{
    /// <summary>A snapshot older than this is no signal, and a claim on a DAG that old passes to any server still reporting it.</summary>
    public static readonly TimeSpan SnapshotFreshness = TimeSpan.FromMinutes(30);

    private readonly Dictionary<string, (int ServerId, AgVantage Vantage, DateTime SeenUtc)> _authority = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastDisconnect = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastNotHealthy = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastLag = new(StringComparer.Ordinal);
    private readonly HashSet<string> _activeDisconnected = new(StringComparer.Ordinal);
    private readonly HashSet<string> _activeNotHealthy = new(StringComparer.Ordinal);
    private readonly HashSet<string> _activeLag = new(StringComparer.Ordinal);
    private readonly FailedSendRetryTracker _retries = new();
    private readonly Func<DateTime> _utcNow;

    public DagAlertEvaluator(Func<DateTime>? utcNow = null)
    {
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    /// <summary>The link grain: disconnected and not-healthy alerts and their recoveries for one server's newest link snapshot.</summary>
    /// <param name="disconnectRefire">How often to repeat a still-disconnected link. Null is once per outage.</param>
    /// <param name="stateRefire">How often to repeat a still-not-healthy link. Null is once per occurrence.</param>
    public List<AgAlert> EvaluateLinks(
        int serverId,
        IReadOnlyList<DagLinkReading> links,
        TimeSpan? disconnectRefire,
        TimeSpan? stateRefire,
        DateTime? snapshotUtc = null)
    {
        var alerts = new List<AgAlert>();
        if (links is null)
        {
            return alerts;
        }

        var now = _utcNow();
        foreach (var link in links)
        {
            if (!IsAuthoritative(serverId, link.DagName, links, snapshotUtc ?? now))
            {
                continue;
            }

            var key = DagAlertPolicy.LinkKey(link.DagName, link.MemberAgName);

            if (!string.IsNullOrEmpty(link.ConnectedStateDesc))
            {
                if (DagAlertPolicy.IsDisconnected(link.ConnectedStateDesc))
                {
                    var markedActive = _activeDisconnected.Add(key);
                    var retryKey = RetryKey(DagAlertPolicy.LinkDisconnectedMetric, key);
                    var decision = Decide(_lastDisconnect, key, retryKey, disconnectRefire, now);
                    if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                    {
                        bool still = decision == ConnectionAlertDecision.StillDown;
                        int minutes = disconnectRefire is TimeSpan every && every > TimeSpan.Zero ? (int)every.TotalMinutes : 0;
                        alerts.Add(new AgAlert(
                            DagAlertPolicy.LinkDisconnectedMetric,
                            link.ConnectedStateDesc!,
                            "CONNECTED",
                            DagAlertPolicy.DisconnectDetail(link, DagAlertPolicy.DisconnectOpening(link, still, minutes)),
                            IsResolution: false,
                            Context: Context(link.DagName, link.MemberAgName),
                            RefireStampKey: key,
                            RetryKey: retryKey)
                        { MarkedActive = markedActive });
                    }
                }
                else
                {
                    _lastDisconnect.Remove(key);
                    _retries.Clear(RetryKey(DagAlertPolicy.LinkDisconnectedMetric, key));
                    if (_activeDisconnected.Remove(key))
                    {
                        alerts.Add(new AgAlert(
                            DagAlertPolicy.LinkReconnectedMetric, link.ConnectedStateDesc!, "CONNECTED",
                            DagAlertPolicy.ReconnectedDetail(key), IsResolution: true,
                            Context: Context(link.DagName, link.MemberAgName)));
                    }
                }
            }

            var health = DagAlertPolicy.JudgeHealth(link.SynchronizationHealthDesc);
            if (health == DagHealthJudgement.Unhealthy)
            {
                var markedActive = _activeNotHealthy.Add(key);
                var retryKey = RetryKey(DagAlertPolicy.LinkNotHealthyMetric, key);
                var decision = Decide(_lastNotHealthy, key, retryKey, stateRefire, now);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    alerts.Add(new AgAlert(
                        DagAlertPolicy.LinkNotHealthyMetric,
                        link.SynchronizationHealthDesc!,
                        "HEALTHY",
                        DagAlertPolicy.NotHealthyDetail(link, decision == ConnectionAlertDecision.StillDown, Minutes(stateRefire)),
                        IsResolution: false,
                        Context: Context(link.DagName, link.MemberAgName),
                        RefireStampKey: key,
                        RetryKey: retryKey)
                    { MarkedActive = markedActive });
                }
            }
            else if (health == DagHealthJudgement.Healthy)
            {
                _lastNotHealthy.Remove(key);
                _retries.Clear(RetryKey(DagAlertPolicy.LinkNotHealthyMetric, key));
                if (_activeNotHealthy.Remove(key))
                {
                    alerts.Add(new AgAlert(
                        DagAlertPolicy.LinkHealthyMetric, "HEALTHY", "HEALTHY",
                        DagAlertPolicy.HealthyAgainDetail(key), IsResolution: true,
                        Context: Context(link.DagName, link.MemberAgName)));
                }
            }
        }

        return Stamp(alerts, serverId);
    }

    /// <summary>The database grain: "Distributed AG Lag" for the worst database of each link, against <paramref name="lagThresholdSeconds"/>
    /// (the AG lag threshold, 0 = off). Defers to the server the link grain chose.</summary>
    public List<AgAlert> EvaluateLag(
        int serverId,
        IReadOnlyList<DagLagReading> databases,
        int lagThresholdSeconds,
        TimeSpan? stateRefire,
        DateTime? snapshotUtc = null)
    {
        var alerts = new List<AgAlert>();
        if (databases is null)
        {
            return alerts;
        }

        var now = _utcNow();
        foreach (var group in databases.GroupBy(d => DagAlertPolicy.LinkKey(d.DagName, d.MemberAgName), StringComparer.Ordinal))
        {
            var first = group.First();
            if (!ClaimsAtDatabaseGrain(serverId, first.DagName, snapshotUtc ?? now))
            {
                continue;
            }

            var key = group.Key;
            var judgement = DagAlertPolicy.JudgeLag(group, lagThresholdSeconds, out var worst);
            if (judgement == AgSyncJudgement.Behind)
            {
                var markedActive = _activeLag.Add(key);
                var retryKey = RetryKey(DagAlertPolicy.LagMetric, key);
                var decision = Decide(_lastLag, key, retryKey, stateRefire, now);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    var reason = DagAlertPolicy.LagReason(worst, lagThresholdSeconds);
                    alerts.Add(new AgAlert(
                        DagAlertPolicy.LagMetric,
                        reason,
                        "caught up",
                        DagAlertPolicy.LagDetail(reason, decision == ConnectionAlertDecision.StillDown, Minutes(stateRefire)),
                        IsResolution: false,
                        Context: Context(first.DagName, first.MemberAgName, ("Database", worst.DatabaseName)),
                        RefireStampKey: key,
                        RetryKey: retryKey)
                    { MarkedActive = markedActive });
                }
            }
            else if (judgement == AgSyncJudgement.CaughtUp)
            {
                _lastLag.Remove(key);
                _retries.Clear(RetryKey(DagAlertPolicy.LagMetric, key));
                if (_activeLag.Remove(key))
                {
                    alerts.Add(new AgAlert(
                        DagAlertPolicy.LagRecoveredMetric, "caught up", "caught up",
                        DagAlertPolicy.LagRecoveredDetail(key) + ".", IsResolution: true,
                        Context: Context(first.DagName, first.MemberAgName)));
                }
            }
        }

        return Stamp(alerts, serverId);
    }

    /// <summary>Records a send's answer, the way <see cref="AgAlertEvaluator.NoteSent"/> does (#2426, #4795). The re-fire window of a
    /// link alert opens HERE, on delivery, never when the alert is decided: a silenced server still evaluates every
    /// sweep and sends nothing, and a window (or an "already announced" mark) taken by an alert nobody received would leave it
    /// unannounced when the server comes back, with re-fire off for good. When every channel failed the window stays closed and the
    /// alert is held back until its retry is due. Resolution notices carry no stamp key and are not retried.</summary>
    public void NoteSent(AgAlert alert, AlertDelivery? delivery, TimeSpan cap)
    {
        if (alert.RetryKey is string retryKey && _retries.Record(retryKey, delivery, _utcNow(), cap))
        {
            return;
        }

        if (alert.RefireStampKey is string key && StampsFor(alert.MetricName) is { } stamps)
        {
            stamps[key] = _utcNow();
        }
    }

    /// <summary>What the sweep calls, in place of <see cref="NoteSent"/>, for an alert it did not send because the server is
    /// silenced (#12638). A condition that ends before it is announced raises no recovery.</summary>
    public void NoteSuppressed(AgAlert alert)
    {
        if (alert.MarkedActive && alert.RefireStampKey is string key)
        {
            ActiveFor(alert.MetricName)?.Remove(key);
        }
    }

    private HashSet<string>? ActiveFor(string metric) => metric switch
    {
        DagAlertPolicy.LinkDisconnectedMetric => _activeDisconnected,
        DagAlertPolicy.LinkNotHealthyMetric => _activeNotHealthy,
        DagAlertPolicy.LagMetric => _activeLag,
        _ => null,
    };

    private Dictionary<string, DateTime>? StampsFor(string metric) => metric switch
    {
        DagAlertPolicy.LinkDisconnectedMetric => _lastDisconnect,
        DagAlertPolicy.LinkNotHealthyMetric => _lastNotHealthy,
        DagAlertPolicy.LagMetric => _lastLag,
        _ => null,
    };

    /// <summary>Releases the DAGs a removed server judged, so a surviving node takes over on its next sweep. The link state stays,
    /// because the DAG outlives any one of its monitored nodes.</summary>
    public void Forget(int serverId)
    {
        foreach (var dag in _authority.Where(e => e.Value.ServerId == serverId).Select(e => e.Key).ToList())
        {
            _authority.Remove(dag);
        }
    }

    private ConnectionAlertDecision Decide(
        Dictionary<string, DateTime> stamps, string key, string retryKey, TimeSpan? refire, DateTime now)
    {
        /* The stamp is the last DELIVERY (NoteSent), so a link with none is announced again on every sweep until a send gets
           through. While a failed send waits for its retry (#4795) the due time alone governs, as AgAlertPolicy.DecideConnection
           does: the stamp is old or absent and the re-fire window must not bring the alert back ahead of the failed-send delay. */
        var retryDue = _retries.DueUtc(retryKey, now);
        if (retryDue is not null)
        {
            return ConnectionAlertPolicy.Decide(
                previousOnline: false,
                online: false,
                alertWhenAlreadyDownAtFirstSight: false,
                refireInterval: null,
                lastDownAlertUtc: null,
                nowUtc: now,
                retryDueUtc: retryDue);
        }

        var hadStamp = LastFiredStamp.TryGet(stamps, key, now, out var last);
        return ConnectionAlertPolicy.Decide(
            previousOnline: !hadStamp,
            online: false,
            alertWhenAlreadyDownAtFirstSight: false,
            refireInterval: refire > TimeSpan.Zero ? refire : null,
            lastDownAlertUtc: hadStamp ? last : null,
            nowUtc: now);
    }

    private bool IsAuthoritative(int serverId, string dagName, IReadOnlyList<DagLinkReading> snapshot, DateTime seenUtc)
    {
        var vantage = DagAlertPolicy.ClassifyVantage(snapshot, dagName);
        if (!_authority.TryGetValue(dagName, out var current) || current.ServerId == serverId || vantage > current.Vantage
            || IsAbandoned(current.SeenUtc))
        {
            /* The judging server keeps its newest snapshot time, as Darling's Claim does. */
            var seen = current.ServerId == serverId && current.SeenUtc > seenUtc ? current.SeenUtc : seenUtc;
            _authority[dagName] = (serverId, vantage, seen);
            return true;
        }

        return false;
    }

    /// <summary>The database grain keeps the link grain's choice, and claims at the weakest vantage when nobody holds the DAG.</summary>
    private bool ClaimsAtDatabaseGrain(int serverId, string dagName, DateTime seenUtc)
    {
        if (!_authority.TryGetValue(dagName, out var current) || (current.ServerId != serverId && IsAbandoned(current.SeenUtc)))
        {
            _authority[dagName] = (serverId, AgVantage.Remote, seenUtc);
            return true;
        }

        if (current.ServerId != serverId)
        {
            return false;
        }

        if (seenUtc > current.SeenUtc)
        {
            _authority[dagName] = (serverId, current.Vantage, seenUtc);
        }

        return true;
    }

    private bool IsAbandoned(DateTime seenUtc) => _utcNow() - seenUtc >= SnapshotFreshness;

    private static int Minutes(TimeSpan? interval) =>
        interval is TimeSpan every && every > TimeSpan.Zero ? (int)every.TotalMinutes : 0;

    private static string RetryKey(string metric, string key) => key + DagAlertPolicy.KeySeparator + metric;

    private static AlertContext Context(string dagName, string memberAgName, params (string, string)[] extras)
    {
        var fields = new List<(string, string)>
        {
            ("Distributed Availability Group", dagName),
            ("Member Availability Group", memberAgName),
        };
        fields.AddRange(extras);
        var context = new AlertContext();
        context.Details.Add(new AlertDetailItem { Heading = dagName, Fields = fields });
        return context;
    }

    private static List<AgAlert> Stamp(List<AgAlert> alerts, int serverId)
    {
        for (var i = 0; i < alerts.Count; i++)
        {
            alerts[i] = alerts[i] with { ServerId = serverId };
        }

        return alerts;
    }
}
