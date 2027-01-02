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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Lite's distributed AG alert state machine (#12342), the twin of the DAG section of Darling's <c>DarlingSelfAlertEvaluator</c>,
/// over the same <see cref="DagAlertPolicy"/> judgements, wording and metric names.
/// <para>Three standing conditions per LINK: Disconnected, Not Healthy and Lag, each with a recovery notice. State is
/// keyed by link (<see cref="DagLinkKeys"/>), never by server, and one server judges each link (<see cref="DagAlertPolicy.ClassifyVantage"/>), so the global primary's
/// and forwarder's views alert once. Disconnect repeats on the AG disconnect re-fire interval, the others on the
/// connection one. A repeat of an alert no channel took is the failed-send retry (#4795).</para>
/// <para>The caller delivers the result and reports each answer through <see cref="NoteSent"/>, which opens the re-fire window
/// (#2426).</para>
/// </summary>
public sealed class DagAlertEvaluator
{
    /// <summary>A snapshot older than this is no signal, and a claim on a link that old passes to any server still reporting it.</summary>
    public static readonly TimeSpan SnapshotFreshness = TimeSpan.FromMinutes(30);

    private readonly DagLinkKeys _keys = new();
    private readonly Dictionary<string, (int ServerId, AgVantage Vantage, DateTime SeenUtc)> _authority = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastDisconnect = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastNotHealthy = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTime> _lastLag = new(StringComparer.Ordinal);
    private readonly HashSet<string> _activeDisconnected = new(StringComparer.Ordinal);
    private readonly HashSet<string> _activeNotHealthy = new(StringComparer.Ordinal);
    private readonly HashSet<string> _activeLag = new(StringComparer.Ordinal);

    /// <summary>The time of the newest lag snapshot that was behind, per link. A role read before it does not end the lag.</summary>
    private readonly Dictionary<string, DateTime> _lagBehindUtc = new(StringComparer.Ordinal);
    private readonly FailedSendRetryTracker _retries = new();
    private readonly OpenAlertServers _openAlertServers = new();
    private readonly Dictionary<int, int> _generations = new();
    private readonly Func<DateTime> _utcNow;
    private readonly IAlertHistoryStore? _history;

    /// <summary>When this evaluator started: only rows from before it come from an earlier run.</summary>
    private readonly DateTime _startUtc;

    /// <summary>The history's rows from before the start, by server and metric.</summary>
    private readonly Dictionary<(int ServerId, string Metric), AlertHistoryStanding> _standing = new();

    /// <summary>The links whose open history row was looked for, by metric, server and <see cref="AgAlertContexts.LinkSubject"/>.</summary>
    private readonly HashSet<(string Metric, int ServerId, string Subject)> _historyRead = new();

    /// <summary>The alerts this process has judged, by <see cref="RetryKey"/>.</summary>
    private readonly HashSet<string> _judged = new(StringComparer.Ordinal);

    /// <summary>The servers' old open alerts whose trouble this process never saw. Their recovery is not sent.</summary>
    private readonly HashSet<(string Metric, string Key, int ServerId)> _endedLongAgo = new();

    /// <param name="history">Where <see cref="SeedAsync"/> finds the alerts an earlier run left open. Null means none is looked for.</param>
    public DagAlertEvaluator(Func<DateTime>? utcNow = null, IAlertHistoryStore? history = null)
    {
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _history = history;
        _startUtc = _utcNow();
    }

    /// <summary>How often the server was forgotten. A sweep takes it before its first read, and a sweep that outlives its server keeps
    /// nothing.</summary>
    public int GenerationOf(int serverId) => _generations.GetValueOrDefault(serverId);

    private bool IsStale(int serverId, int? sweepGeneration) =>
        sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId);

    /// <summary>Reads the server's rows of the three alerts from before this start, once each, for <see cref="EvaluateLinks"/> and
    /// <see cref="EvaluateLag"/> to take over. Await it before either. A failed read is tried again by the next call.</summary>
    public async Task SeedAsync(int serverId, int? sweepGeneration = null, CancellationToken cancellationToken = default)
    {
        foreach (var (metric, endMetric) in new[]
        {
            (DagAlertPolicy.LinkDisconnectedMetric, DagAlertPolicy.LinkReconnectedMetric),
            (DagAlertPolicy.LinkNotHealthyMetric, DagAlertPolicy.LinkHealthyMetric),
            (DagAlertPolicy.LagMetric, DagAlertPolicy.LagRecoveredMetric),
        })
        {
            if (_history is null || IsStale(serverId, sweepGeneration) || _standing.ContainsKey((serverId, metric)))
            {
                continue;
            }

            try
            {
                var rows = await _history.GetStandingAsync(
                    serverId.ToString(CultureInfo.InvariantCulture), metric, new[] { endMetric }, null, _startUtc);
                if (!IsStale(serverId, sweepGeneration))
                {
                    _standing[(serverId, metric)] = rows;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                AppLogger.Warn("AgAlerts", $"Could not read the open {metric} incidents for server {serverId} from alert history. A standing one may be announced again after this restart, and the read is tried again at the next check: {ex.Message}");
            }
        }
    }

    /// <summary>At a server's first judgement of a link, takes over the alert an earlier run left open under that server: it is active,
    /// and its last send counts unless this process judged the link before.</summary>
    /// <param name="stands">True when this look found the trouble.</param>
    private void TakeOver(string metric, string key, int serverId, string serverName, string dagName, string memberAgName, bool stands)
    {
        if (stands)
        {
            _endedLongAgo.Remove((metric, key, serverId));
        }

        var firstJudgement = _judged.Add(RetryKey(metric, key));
        if (!_standing.TryGetValue((serverId, metric), out var rows)
            || !_historyRead.Add((metric, serverId, AgAlertContexts.LinkSubject(dagName, memberAgName)))
            || rows.OpenFor(
                fire => AgAlertContexts.OwnsLinkFire(fire.ContextJson, dagName, memberAgName),
                clear => AgAlertContexts.OwnsLinkClear(clear.DetailText, dagName, memberAgName)) is not { } open)
        {
            return;
        }

        /* After a late history read, an alert this process sent itself must not be taken for the old one. */
        if (!stands && _utcNow() - open.FireAtUtc > AlertHistoryStanding.OldOpenFireAge && !_openAlertServers.IsOpen(metric, key, serverId))
        {
            _endedLongAgo.Add((metric, key, serverId));
        }

        ActiveFor(metric)?.Add(key);
        _openAlertServers.Fired(metric, key, serverId, serverName);
        if (firstJudgement)
        {
            StampsFor(metric)?.TryAdd(key, open.FireAtUtc);
        }

        /* The history has no snapshot time, so the send time stands in for it. */
        if (metric == DagAlertPolicy.LagMetric)
        {
            NoteLagBehind(key, open.FireAtUtc);
        }
    }

    /// <summary>The link grain: disconnected and not-healthy alerts and their recoveries for one server's newest link snapshot.</summary>
    /// <param name="disconnectRefire">How often to repeat a still-disconnected link. Null is once per outage.</param>
    /// <param name="stateRefire">How often to repeat a still-not-healthy link. Null is once per occurrence.</param>
    public List<AgAlert> EvaluateLinks(
        int serverId,
        IReadOnlyList<DagLinkReading> links,
        TimeSpan? disconnectRefire,
        TimeSpan? stateRefire,
        DateTime? snapshotUtc = null,
        string serverName = "",
        int? sweepGeneration = null)
    {
        var alerts = new List<AgAlert>();
        if (links is null || IsStale(serverId, sweepGeneration))
        {
            return alerts;
        }

        var now = _utcNow();
        ReleaseUnreported(serverId, links);
        foreach (var link in links)
        {
            var key = _keys.For(serverId, link.DagName, link.MemberAgName, link.EndpointUrl);
            if (!IsAuthoritative(serverId, key, link.DagName, links, snapshotUtc ?? now))
            {
                continue;
            }

            if (!string.IsNullOrEmpty(link.ConnectedStateDesc))
            {
                TakeOver(
                    DagAlertPolicy.LinkDisconnectedMetric, key, serverId, serverName, link.DagName, link.MemberAgName,
                    DagAlertPolicy.IsDisconnected(link.ConnectedStateDesc));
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
                            Context: Context(serverId, DagAlertPolicy.LinkDisconnectedMetric, link.DagName, link.MemberAgName),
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
                        alerts.AddRange(Recoveries(
                            DagAlertPolicy.LinkDisconnectedMetric, key, serverId, serverName, link.DagName, link.MemberAgName,
                            DagAlertPolicy.LinkReconnectedMetric, link.ConnectedStateDesc!, "CONNECTED",
                            DagAlertPolicy.ReconnectedDetail(link.DagName, link.MemberAgName)));
                    }
                }
            }

            var health = DagAlertPolicy.JudgeHealth(link.SynchronizationHealthDesc);
            if (health is DagHealthJudgement.Unhealthy or DagHealthJudgement.Healthy)
            {
                TakeOver(
                    DagAlertPolicy.LinkNotHealthyMetric, key, serverId, serverName, link.DagName, link.MemberAgName,
                    health == DagHealthJudgement.Unhealthy);
            }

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
                        Context: Context(serverId, DagAlertPolicy.LinkNotHealthyMetric, link.DagName, link.MemberAgName),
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
                    alerts.AddRange(Recoveries(
                        DagAlertPolicy.LinkNotHealthyMetric, key, serverId, serverName, link.DagName, link.MemberAgName,
                        DagAlertPolicy.LinkHealthyMetric, "HEALTHY", "HEALTHY",
                        DagAlertPolicy.HealthyAgainDetail(link.DagName, link.MemberAgName)));
                }
            }

            if (DagAlertPolicy.IsOwnGlobalPrimary(link))
            {
                alerts.AddRange(EndLag(key, serverId, serverName, link.DagName, link.MemberAgName, snapshotUtc ?? now));
            }
        }

        return Stamp(alerts, serverId, serverName);
    }

    /// <summary>The database grain: "Distributed AG Lag" for the worst database of each link, against <paramref name="lagThresholdSeconds"/>
    /// (the AG lag threshold, 0 = off). Defers to the server the link grain chose.</summary>
    public List<AgAlert> EvaluateLag(
        int serverId,
        IReadOnlyList<DagLagReading> databases,
        int lagThresholdSeconds,
        TimeSpan? stateRefire,
        DateTime? snapshotUtc = null,
        string serverName = "",
        int? sweepGeneration = null)
    {
        var alerts = new List<AgAlert>();
        if (databases is null || IsStale(serverId, sweepGeneration))
        {
            return alerts;
        }

        var now = _utcNow();
        foreach (var group in databases.GroupBy(d => DagAlertPolicy.LinkKey(d.DagName, d.MemberAgName), StringComparer.Ordinal))
        {
            var first = group.First();
            var key = _keys.Last(serverId, first.DagName, first.MemberAgName);
            if (!ClaimsAtDatabaseGrain(serverId, key, snapshotUtc ?? now))
            {
                continue;
            }

            var judgement = DagAlertPolicy.JudgeLag(group, lagThresholdSeconds, out var worst);
            if (judgement == AgSyncJudgement.Behind)
            {
                TakeOver(DagAlertPolicy.LagMetric, key, serverId, serverName, first.DagName, first.MemberAgName, stands: true);
                var markedActive = _activeLag.Add(key);
                NoteLagBehind(key, snapshotUtc ?? now);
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
                        Context: Context(serverId, DagAlertPolicy.LagMetric, first.DagName, first.MemberAgName, ("Database", worst.DatabaseName)),
                        RefireStampKey: key,
                        RetryKey: retryKey)
                    { MarkedActive = markedActive });
                }
            }
            else if (judgement == AgSyncJudgement.CaughtUp)
            {
                alerts.AddRange(EndLag(key, serverId, serverName, first.DagName, first.MemberAgName, roleUtc: null));
            }
        }

        return Stamp(alerts, serverId, serverName);
    }

    /// <summary>Keeps the newest time a link was known to be behind.</summary>
    private void NoteLagBehind(string key, DateTime behindUtc)
    {
        if (!_lagBehindUtc.TryGetValue(key, out var known) || known < behindUtc)
        {
            _lagBehindUtc[key] = behindUtc;
        }
    }

    /// <summary>Ends a link's lag alert, with its recoveries when one is open.</summary>
    /// <param name="roleUtc">When the server's role as global primary was read, which must not be before the newest lag. Null when the
    /// lag itself was measured under the threshold.</param>
    private IEnumerable<AgAlert> EndLag(
        string key, int serverId, string serverName, string dagName, string memberAgName, DateTime? roleUtc)
    {
        TakeOver(DagAlertPolicy.LagMetric, key, serverId, serverName, dagName, memberAgName, stands: false);

        /* The link and the lag collector run apart, so the role can be from before the failover that made this side lag. */
        if (_lagBehindUtc.TryGetValue(key, out var behindUtc) && roleUtc < behindUtc)
        {
            return [];
        }

        _lagBehindUtc.Remove(key);
        _lastLag.Remove(key);
        _retries.Clear(RetryKey(DagAlertPolicy.LagMetric, key));
        return _activeLag.Remove(key)
            ? Recoveries(
                DagAlertPolicy.LagMetric, key, serverId, serverName, dagName, memberAgName,
                DagAlertPolicy.LagRecoveredMetric, "caught up", "caught up",
                DagAlertPolicy.LagRecoveredDetail(dagName, memberAgName) + ".")
            : [];
    }

    /// <summary>Records a send's answer, the way <see cref="AgAlertEvaluator.NoteSent"/> does (#2426, #4795). The re-fire window of a
    /// link alert opens HERE, on delivery, never when the alert is decided: a silenced server still evaluates every
    /// sweep and sends nothing, and a window (or an "already announced" mark) taken by an alert nobody received would leave it
    /// unannounced when the server comes back, with re-fire off for good. When every channel failed the window stays closed and the
    /// alert is held back until its retry is due. Resolution notices carry no stamp key and are not retried.</summary>
    public void NoteSent(AgAlert alert, AlertDelivery? delivery, TimeSpan cap)
    {
        if (!alert.IsResolution && alert.RefireStampKey is string open)
        {
            _openAlertServers.Fired(alert.MetricName, open, alert.ServerId, alert.ServerName);
        }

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

    /// <summary>Releases the links a removed server judged, so a surviving node takes over on its next sweep. The link state stays,
    /// because the DAG outlives any one of its monitored nodes.</summary>
    public void Forget(int serverId)
    {
        _generations[serverId] = GenerationOf(serverId) + 1;
        foreach (var key in _authority.Where(e => e.Value.ServerId == serverId).Select(e => e.Key).ToList())
        {
            _authority.Remove(key);
        }
    }

    /// <summary>Gives up this server's claims on links its newest snapshot no longer has. After a failover the old global primary reports
    /// only its own member, and its old claim on the other one would keep the new primary from judging it (#13882).</summary>
    private void ReleaseUnreported(int serverId, IReadOnlyList<DagLinkReading> links)
    {
        var reported = new HashSet<string>(StringComparer.Ordinal);
        foreach (var link in links)
        {
            var key = _keys.For(serverId, link.DagName, link.MemberAgName, link.EndpointUrl, out var replacedKey);
            reported.Add(key);
            /* Another server's alert under the old key can be about a different link of the same names, so only its judge takes it along. */
            if (replacedKey is not null && (!_authority.TryGetValue(replacedKey, out var judge) || judge.ServerId == serverId))
            {
                MoveState(_activeDisconnected, _lastDisconnect, DagAlertPolicy.LinkDisconnectedMetric, replacedKey, key);
                MoveState(_activeNotHealthy, _lastNotHealthy, DagAlertPolicy.LinkNotHealthyMetric, replacedKey, key);
                MoveState(_activeLag, _lastLag, DagAlertPolicy.LagMetric, replacedKey, key);
                if (_lagBehindUtc.Remove(replacedKey, out var behindUtc))
                {
                    NoteLagBehind(key, behindUtc);
                }
            }
        }

        foreach (var gone in _authority.Where(e => e.Value.ServerId == serverId && !reported.Contains(e.Key)).Select(e => e.Key).ToList())
        {
            _authority.Remove(gone);
        }
    }

    /// <summary>Gives a link's open alert to the key the link has now, so its recovery is still sent.</summary>
    private void MoveState(HashSet<string> active, Dictionary<string, DateTime> stamps, string metric, string from, string to)
    {
        if (active.Remove(from))
        {
            active.Add(to);
        }

        if (stamps.Remove(from, out var sent))
        {
            stamps.TryAdd(to, sent);
        }

        _retries.Clear(RetryKey(metric, from));
        _openAlertServers.Move(metric, from, to);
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

    private bool IsAuthoritative(int serverId, string key, string dagName, IReadOnlyList<DagLinkReading> snapshot, DateTime seenUtc)
    {
        var vantage = DagAlertPolicy.ClassifyVantage(snapshot, dagName);
        if (!_authority.TryGetValue(key, out var current) || current.ServerId == serverId || vantage > current.Vantage
            || IsAbandoned(current.SeenUtc))
        {
            /* The judging server keeps its newest snapshot time, as Darling's Claim does. */
            var seen = current.ServerId == serverId && current.SeenUtc > seenUtc ? current.SeenUtc : seenUtc;
            _authority[key] = (serverId, vantage, seen);
            return true;
        }

        return false;
    }

    /// <summary>The database grain keeps the link grain's choice, and claims at the weakest vantage when nobody holds the link.</summary>
    private bool ClaimsAtDatabaseGrain(int serverId, string key, DateTime seenUtc)
    {
        if (!_authority.TryGetValue(key, out var current) || (current.ServerId != serverId && IsAbandoned(current.SeenUtc)))
        {
            _authority[key] = (serverId, AgVantage.Remote, seenUtc);
            return true;
        }

        if (current.ServerId != serverId)
        {
            return false;
        }

        if (seenUtc > current.SeenUtc)
        {
            _authority[key] = (serverId, current.Vantage, seenUtc);
        }

        return true;
    }

    private bool IsAbandoned(DateTime seenUtc) => _utcNow() - seenUtc >= SnapshotFreshness;

    private static int Minutes(TimeSpan? interval) =>
        interval is TimeSpan every && every > TimeSpan.Zero ? (int)every.TotalMinutes : 0;

    private static string RetryKey(string metric, string key) => key + DagAlertPolicy.KeySeparator + metric;

    private static AlertContext Context(
        int serverId, string metric, string dagName, string memberAgName, params (string, string)[] extras) =>
        AgAlertEvaluator.Keyed(
            AgAlertContexts.ForLink(dagName, memberAgName, extras), serverId, metric, AgAlertContexts.LinkSubject(dagName, memberAgName));

    /// <summary>One recovery for every server the link's alert went out under (#14114).</summary>
    private IEnumerable<AgAlert> Recoveries(
        string firedMetric, string key, int serverId, string serverName, string dagName, string memberAgName,
        string metric, string currentValue, string thresholdValue, string detail)
    {
        var fired = _openAlertServers.Take(firedMetric, key, serverId, serverName);

        /* The recovery also closes the row from before the start, so a read that failed until now must not find it open. */
        _historyRead.UnionWith(fired.Select(f => (firedMetric, f.ServerId, AgAlertContexts.LinkSubject(dagName, memberAgName))));
        return fired.Select(f => new AgAlert(
            metric, currentValue, thresholdValue, detail, IsResolution: true,
            Context: Context(f.ServerId, metric, dagName, memberAgName))
        {
            ServerId = f.ServerId,
            ServerName = f.ServerName,
            HistoryOnly = _endedLongAgo.Remove((firedMetric, key, f.ServerId)),
        }).ToList();
    }

    /// <summary>Names the judging server on its alerts. A recovery already names the server its alert went out under.</summary>
    private static List<AgAlert> Stamp(List<AgAlert> alerts, int serverId, string serverName)
    {
        for (var i = 0; i < alerts.Count; i++)
        {
            if (!alerts[i].IsResolution)
            {
                alerts[i] = alerts[i] with { ServerId = serverId, ServerName = serverName };
            }
        }

        return alerts;
    }
}
