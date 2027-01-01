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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The state and the decisions of the PostgreSQL "Blocking Detected" alert. The worker does the reads and handles their failures.
/// The watermark, the two covered-wait marks and whether a paged alert's clear waits are saved in the alert state store, the rest is in memory.
/// </summary>
internal sealed class PgBlockingAlert
{
    /// <summary>Ends the open alert of a server once its collector looked again. It clears the active flag when it did.</summary>
    public delegate Task ResolveWhenRechecked(
        ConcurrentDictionary<string, bool> active, ConcurrentDictionary<string, DateTime> newestReading,
        AlertServerSnapshot snapshot, int serverId, string message, DateTime now, CancellationToken cancellationToken);

    private readonly Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> _deliver;
    private readonly ResolveWhenRechecked _resolveWhenRechecked;
    private readonly Func<AlertMuteContext, MuteJudgment> _judgeMute;
    private readonly FailedSendBackoff _failedSends;
    private readonly ILogger _logger;

    private readonly ConcurrentDictionary<string, DateTime> _lastPgBlockingAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activePgBlockingAlert = new(StringComparer.Ordinal);
    /* #7083: the held row has a stamp of its own, so it never delays a page. The observation is the newest capture it was written for. */
    private readonly ConcurrentDictionary<string, DateTime> _lastPgBlockingHold = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _lastPgBlockingHoldObservation = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> _lastAlertedPgBlockingCount = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> _pagedPgBlockingLongWait = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> _pagedPgBlockingCountWait = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _newestPgBlockingReading = new(StringComparer.Ordinal);
    /* A paged alert that is still open at a watermark of 0: the window is clean and no collector run has confirmed it. */
    private readonly ConcurrentDictionary<string, bool> _clearWaiting = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _pgBlockingWatermarkSeeded = new(StringComparer.Ordinal);

    public PgBlockingAlert(
        Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> deliver, ResolveWhenRechecked resolveWhenRechecked,
        Func<AlertMuteContext, MuteJudgment> judgeMute, FailedSendBackoff failedSends, ILogger logger)
    {
        _deliver = deliver;
        _resolveWhenRechecked = resolveWhenRechecked;
        _judgeMute = judgeMute;
        _failedSends = failedSends;
        _logger = logger;
    }

    public bool IsSeeded(string key) => _pgBlockingWatermarkSeeded.ContainsKey(key);

    /// <summary>
    /// Marks the server seeded, with the saved count watermark when there is one. A saved watermark above 0 or a waiting clear is a page
    /// that no Cleared followed, so the alert is open again, and its clear needs a collector run after <paramref name="now"/>.
    /// </summary>
    public void Seed(string key, int? savedWatermark, DateTime now)
    {
        if (!_pgBlockingWatermarkSeeded.TryAdd(key, true))
        {
            return;
        }

        if (savedWatermark.HasValue)
        {
            _lastAlertedPgBlockingCount[key] = savedWatermark.Value;
        }

        if (savedWatermark > 0 || _clearWaiting.GetValueOrDefault(key))
        {
            _activePgBlockingAlert[key] = true;
            DarlingWorker.RememberPgReading(_newestPgBlockingReading, key, now);
        }
    }

    private async Task SaveClearWaitingAsync(IAlertStateStore stateStore, string key, bool waiting, Action restartReadClock)
    {
        if (_clearWaiting.GetValueOrDefault(key) != waiting)
        {
            _clearWaiting[key] = waiting;
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingClearWaitingMetric, waiting ? 1 : 0);
            restartReadClock();
        }
    }

    /// <summary>The PostgreSQL blocking alert's four saved rows, loaded together so they share one failed-read count. Returns the
    /// count watermark and keeps the two covered-wait marks and the waiting clear.</summary>
    public async Task<int?> LoadSeedAsync(IAlertStateStore stateStore, string key, Action restartReadClock)
    {
        var count = await stateStore.LoadEdgeTriggerWatermarkAsync(key, OpenEngineAlerts.BlockingDetectedMetric);
        restartReadClock();
        var longWait = await stateStore.LoadEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingLongWaitMetric);
        if (longWait.HasValue)
        {
            _pagedPgBlockingLongWait[key] = longWait.Value;
        }

        restartReadClock();
        var countWait = await stateStore.LoadEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingCountWaitMetric);
        if (countWait.HasValue)
        {
            _pagedPgBlockingCountWait[key] = countWait.Value;
        }

        restartReadClock();
        _clearWaiting[key] = await stateStore.LoadEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingClearWaitingMetric) > 0;
        return count;
    }

    /// <summary>Judges one answered read: the worst sample of each root blocker in the rolling window.</summary>
    public async Task ApplyAsync(
        AlertServerSnapshot snapshot, int serverId, IReadOnlyList<DarlingPgBlockingReader.PgBlockingChainRow> worstPerRoot,
        int threshold, int waitBarSeconds, TimeSpan cooldown, DateTime now, IAlertStateStore stateStore,
        Action restartReadClock, CancellationToken cancellationToken)
    {
        const string metricName = OpenEngineAlerts.BlockingDetectedMetric;
        var key = snapshot.ServerKey;
        var count = worstPerRoot.Count;

        var watermark = _lastAlertedPgBlockingCount.TryGetValue(key, out var wm) ? wm : 0;
        var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgBlockingAlert, key, now, out var last) || now - last >= cooldown;

        var worstWaitMs = worstPerRoot.Count == 0 ? 0 : worstPerRoot.Max(r => r.WorstVictimWaitMs);
        var wasActiveBefore = _activePgBlockingAlert.TryGetValue(key, out var activeNow) && activeNow;
        var longWaitMark = _pagedPgBlockingLongWait.TryGetValue(key, out var paged) ? paged : 0;
        var countWaitMark = _pagedPgBlockingCountWait.TryGetValue(key, out var pagedCount) ? pagedCount : 0;
        /* #12630: a root's wait is new only when it started after the newest one of its kind that a page covered. */
        int NewestWaitStamp(long floorMs) => worstPerRoot.Where(r => r.WorstVictimWaitMs >= floorMs)
            .Select(r => BlockingPageRule.LongWaitStamp(r.CapturedAt.AddMilliseconds(-r.WorstVictimWaitMs)))
            .DefaultIfEmpty(0).Max();
        var decision = BlockingPageRule.Evaluate(
            count, threshold, worstWaitMs, waitBarSeconds, watermark, cooldownElapsed, suppressed: false, wasActiveBefore,
            waitBarSeconds > 0 ? NewestWaitStamp(waitBarSeconds * 1000L) : 0, longWaitMark,
            NewestWaitStamp(BlockingPageRule.CountArmWorstWaitFloorMs), countWaitMark);
        var pageStands = watermark > 0 || _clearWaiting.GetValueOrDefault(key);
        /* Saved before the watermark goes to 0, so a stop between the two, or a run log that cannot be read, keeps the alert open. */
        if (wasActiveBefore && pageStands && decision.Watermark == 0)
        {
            await SaveClearWaitingAsync(stateStore, key, waiting: true, restartReadClock);
        }

        _lastAlertedPgBlockingCount[key] = decision.Watermark;
        if (decision.Watermark != watermark)
        {
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, metricName, decision.Watermark);
            restartReadClock();
        }

        _pagedPgBlockingLongWait[key] = decision.LongWaitMark;
        if (decision.LongWaitMark != longWaitMark)
        {
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingLongWaitMetric, decision.LongWaitMark);
            restartReadClock();
        }

        _pagedPgBlockingCountWait[key] = decision.CountWaitMark;
        if (decision.CountWaitMark != countWaitMark)
        {
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingCountWaitMetric, decision.CountWaitMark);
            restartReadClock();
        }

        var wasActive = wasActiveBefore;
        _activePgBlockingAlert[key] = decision.Active || wasActive;
        if (decision.Active)
        {
            DarlingWorker.RememberPgReading(_newestPgBlockingReading, key, worstPerRoot.Max(r => (DateTime?)r.CapturedAt));
        }

        if (decision.Fire)
        {
            _lastPgBlockingAlert[key] = now;

            var mute = _judgeMute(new AlertMuteContext
            {
                ServerName = snapshot.ServerName,
                ServerId = snapshot.ServerId,
                MetricName = metricName,
                Events = worstPerRoot.Select(r => new AlertMuteEvent(
                    r.Databases.Length > 0 ? string.Join(", ", r.Databases) : null,
                    new[] { r.RootQuery, r.WorstVictimQuery })).ToList(), /* #12626 */
            });

            /* #3653 (A8e, the PostgreSQL host): an explicit tier in place of Severity: null, so the row
               carries what it fired at (through the deliverer's #2090 fold, as the deadlock arm above
               explains) rather than leaving #3635's by-name replay arm to imply it. Warning, and only
               Warning — PgBlockingFireSeverity's doc says which bars were considered and why none
               qualifies as a Critical tier tonight. */
            var pgBlockingContext = AlertSampleAge.Stamp(
                DarlingWorker.BuildPgBlockingContext(worstPerRoot),
                "blocking capture", AlertSampleAge.Newest(worstPerRoot.Select(r => r.CapturedAt)), now);
            var delivery = await _deliver(
                new AlertOutcome(
                    key,
                    snapshot.ServerName,
                    metricName,
                    count.ToString(CultureInfo.InvariantCulture),
                    threshold.ToString(CultureInfo.InvariantCulture),
                    Context: pgBlockingContext,
                    DetailText: AlertContextBuilders.ContextToDetailText(pgBlockingContext),
                    NumericCurrentValue: count,
                    NumericThresholdValue: threshold,
                    Muted: mute.Muted, Hold: mute.Hold,
                    Severity: DarlingWorker.PgBlockingFireSeverity,
                    ShortMessage: $"{count} blocking {(count == 1 ? "session" : "sessions")}"),
                cancellationToken);
            restartReadClock();

            /* #4795: the deadlock arm explains it — the stamp is back-dated and the count watermark put
               back to its pre-fire value (in memory and saved) when no channel delivered, so the retry
               sweep fires again at the same count. A page that the channel cooldown held keeps its stamp. */
            if (DarlingWorker.AfterPgFireCore(_failedSends, _logger, metricName, _lastPgBlockingAlert, key, now, cooldown, delivery)
                || FailedSendBackoff.HeldByCooldown(delivery))
            {
                var unannouncedWatermark = DarlingWorker.PgUnannouncedWatermark(watermark, count);
                _lastAlertedPgBlockingCount[key] = unannouncedWatermark;
                if (unannouncedWatermark != decision.Watermark)
                {
                    await stateStore.SaveEdgeTriggerWatermarkAsync(key, metricName, unannouncedWatermark);
                    restartReadClock();
                }

                _pagedPgBlockingLongWait[key] = longWaitMark;
                if (decision.LongWaitMark != longWaitMark)
                {
                    await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingLongWaitMetric, longWaitMark);
                    restartReadClock();
                }

                _pagedPgBlockingCountWait[key] = countWaitMark;
                if (decision.CountWaitMark != countWaitMark)
                {
                    await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.BlockingCountWaitMetric, countWaitMark);
                    restartReadClock();
                }
            }
        }
        else if (!decision.Active && wasActive)
        {
            await _resolveWhenRechecked(
                _activePgBlockingAlert, _newestPgBlockingReading, snapshot, serverId,
                BlockingPageRule.ClearedMessage(snapshot.ServerName, threshold, waitBarSeconds), now, cancellationToken);
            restartReadClock();
        }
        else if (BlockingPageRule.IsHeldBack(count, threshold, worstWaitMs, waitBarSeconds, wasActive, suppressed: false))
        {
            /* #7083 part 2: the count reached the bar and nothing pages. One held row for the digest per cooldown, and only when the window holds a
               capture newer than the last held row's (one burst is one row), on its own stamp (never _lastPgBlockingAlert), with no escalation tier, so a real page right after goes out at once. A mute rule
               still wins: a muted server gets no digest line. */
            var holdMute = _judgeMute(new AlertMuteContext
            {
                ServerName = snapshot.ServerName,
                ServerId = snapshot.ServerId,
                MetricName = metricName,
            });
            if (!holdMute.Muted
                && BlockingPageRule.TryHold(_lastPgBlockingHold, _lastPgBlockingHoldObservation, key, now, cooldown,
                    worstPerRoot.Max(r => r.CapturedAt), count, threshold, worstWaitMs, waitBarSeconds, wasActive, suppressed: false))
            {
                await _deliver(
                    DarlingWorker.PgBlockingHoldOutcome(key, snapshot.ServerName, worstPerRoot, threshold, now), cancellationToken);
                restartReadClock();
            }
        }

        await SaveClearWaitingAsync(
            stateStore, key, pageStands && _activePgBlockingAlert[key] && _lastAlertedPgBlockingCount[key] == 0, restartReadClock);
    }
}
