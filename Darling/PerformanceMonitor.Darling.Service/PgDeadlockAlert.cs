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
/// The state and the decisions of the PostgreSQL "Deadlocks Detected" alert. The worker does the reads and handles their failures.
/// The count watermark and the pairs that wait for a page are saved in the alert state store, the rest is in memory.
/// </summary>
internal sealed class PgDeadlockAlert
{
    private const string MetricName = OpenEngineAlerts.DeadlocksDetectedMetric;

    private readonly Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> _deliver;
    private readonly PgBlockingAlert.ResolveWhenRechecked _resolveWhenRechecked;
    private readonly Func<AlertMuteContext, MuteJudgment> _judgeMute;
    private readonly FailedSendBackoff _failedSends;
    private readonly ILogger _logger;

    private readonly ConcurrentDictionary<string, DateTime> _lastPgDeadlockAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _activePgDeadlockAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, int> _lastAlertedPgDeadlockCount = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTime> _newestPgDeadlockReading = new(StringComparer.Ordinal);

    /* #7082: the reports already counted into the signature store, so a report that every sweep reads again is counted once. */
    private readonly ConcurrentDictionary<string, Dictionary<string, DateTime>> _pgDeadlockCounted = new(StringComparer.Ordinal);
    /* #7082: the statement pairs that were new and that no page has announced. The signature store already counts them, so only this set knows. */
    private readonly ConcurrentDictionary<string, HashSet<string>> _pgDeadlockUnannouncedNew = new(StringComparer.Ordinal);
    /* #7295: the pairs a seed put back that the agent gate has not been told about. The next count tells it about those it keeps. */
    private readonly ConcurrentDictionary<string, HashSet<string>> _pgDeadlockRestoredForGate = new(StringComparer.Ordinal);

    /* #7295: each half is marked only after a load that worked. Until the pairs are read, the saved pairs are never replaced or cleared. */
    private readonly ConcurrentDictionary<string, bool> _pgDeadlockWatermarkSeeded = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _pgDeadlockPairsSeeded = new(StringComparer.Ordinal);

    public PgDeadlockAlert(
        Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> deliver, PgBlockingAlert.ResolveWhenRechecked resolveWhenRechecked,
        Func<AlertMuteContext, MuteJudgment> judgeMute, FailedSendBackoff failedSends, ILogger logger)
    {
        _deliver = deliver;
        _resolveWhenRechecked = resolveWhenRechecked;
        _judgeMute = judgeMute;
        _failedSends = failedSends;
        _logger = logger;
    }

    public bool IsWatermarkSeeded(string key) => _pgDeadlockWatermarkSeeded.ContainsKey(key);

    public bool ArePairsSeeded(string key) => _pgDeadlockPairsSeeded.ContainsKey(key);

    public Dictionary<string, DateTime> Counted(string key) =>
        _pgDeadlockCounted.GetOrAdd(key, _ => new Dictionary<string, DateTime>(StringComparer.Ordinal));

    public HashSet<string> UnannouncedNew(string key) =>
        _pgDeadlockUnannouncedNew.GetOrAdd(key, _ => new HashSet<string>(StringComparer.Ordinal));

    public HashSet<string> RestoredForGate(string key) =>
        _pgDeadlockRestoredForGate.GetOrAdd(key, _ => new HashSet<string>(StringComparer.Ordinal));

    /// <summary>Marks the halves of the seed that were read, with the saved count watermark when there is one.</summary>
    public void Seed(string key, DarlingWorker.PgDeadlockSeed seed)
    {
        if (seed.PairsRead)
        {
            _pgDeadlockPairsSeeded.TryAdd(key, true);
        }

        _pgDeadlockWatermarkSeeded.TryAdd(key, true);
        if (seed.Watermark.HasValue)
        {
            _lastAlertedPgDeadlockCount[key] = seed.Watermark.Value;
        }
    }

    /// <summary>Judges one answered read: the distinct reports of the rolling window and the statement pairs they hold.</summary>
    public async Task ApplyAsync(
        AlertServerSnapshot snapshot, int serverId, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows,
        DarlingWorker.PgDeadlockPatterns patterns, int threshold, DeadlockRateThresholds rateTiers, TimeSpan cooldown, DateTime now,
        IAlertStateStore stateStore, Func<string, Task> clearSavedPairs, Action restartReadClock, CancellationToken cancellationToken)
    {
        var key = snapshot.ServerKey;
        var count = rows.Count;
        var watermark = _lastAlertedPgDeadlockCount.TryGetValue(key, out var wm) ? wm : 0;
        var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgDeadlockAlert, key, now, out var last) || now - last >= cooldown;
        var pageWorthy = DarlingWorker.PgDeadlockPagesNow(count, patterns.NewKeys.Count, patterns.StoreOk);

        /* #7295: the watermark may already sit at this count, so a restored pair that waits for its page runs the gate from 0. */
        if (patterns.RestoredPairKept)
        {
            watermark = 0;
        }

        /* A hold does not use the page cooldown (it never stamps it), so it is decided with the cooldown open: every
           new report of a known pair writes its own held row, even right after a page. */
        var decision = RollingCountAlertGate.Evaluate(
            count, threshold, watermark, cooldownElapsed || !pageWorthy, suppressed: false);
        _lastAlertedPgDeadlockCount[key] = decision.Watermark;
        if (decision.Watermark != watermark)
        {
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, MetricName, decision.Watermark);
            restartReadClock();
        }

        var wasActive = _activePgDeadlockAlert.TryGetValue(key, out var activeBefore) && activeBefore;
        _activePgDeadlockAlert[key] = decision.Active || wasActive;
        if (decision.Active)
        {
            DarlingWorker.RememberPgReading(_newestPgDeadlockReading, key, rows.Max(r => (DateTime?)r.OccurredAtUtc));
        }

        if (decision.Fire)
        {
            if (pageWorthy)
            {
                _lastPgDeadlockAlert[key] = now;
            }

            var delivery = await _deliver(
                FireOutcome(snapshot, rows, patterns, threshold, rateTiers, pageWorthy, now), cancellationToken);
            restartReadClock();

            /* A held row is not a page: no cooldown stamp, no failed-send backoff, no unannounced-pair reset. */
            if (pageWorthy)
            {
                await AfterPageAsync(key, delivery, watermark, decision.Watermark, count, cooldown, now, stateStore, clearSavedPairs, restartReadClock);
            }
        }
        else if (!decision.Active && wasActive)
        {
            await _resolveWhenRechecked(
                _activePgDeadlockAlert, _newestPgDeadlockReading, snapshot, serverId,
                $"{snapshot.ServerName}: No deadlocks in the last hour", now, cancellationToken);
        }
    }

    private AlertOutcome FireOutcome(
        AlertServerSnapshot snapshot, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows, DarlingWorker.PgDeadlockPatterns patterns,
        int threshold, DeadlockRateThresholds rateTiers, bool pageWorthy, DateTime now)
    {
        var count = rows.Count;
        var mute = _judgeMute(new AlertMuteContext
        {
            ServerName = snapshot.ServerName,
            ServerId = snapshot.ServerId,
            MetricName = MetricName,
            /* #12626: one event per report, so a rule naming a statement covers all of them or none. */
            Events = rows.Select(r => new AlertMuteEvent(Queries: new[] { r.VictimStatement })).ToList(),
        });
        var heldDeadlock = pageWorthy
            ? null
            : new AlertHold(
                $"known deadlock pair, {count} {(count == 1 ? "report" : "reports")} in the last hour "
                + $"(pages at {DarlingWorker.PgDeadlockPageReports} reports or a new pair): "
                + DarlingWorker.PgDeadlockPairText(rows.Count > 0 ? patterns.KeyOf(rows[0]) : null));

        return new AlertOutcome(
            snapshot.ServerKey,
            snapshot.ServerName,
            MetricName,
            count.ToString(CultureInfo.InvariantCulture),
            threshold.ToString(CultureInfo.InvariantCulture),
            Context: AlertSampleAge.Stamp(
                new AlertContext
                {
                    Incidents = rows.Select(DarlingWorker.BuildPgDeadlockIncident).ToList(),
                },
                "deadlock", AlertSampleAge.Newest(rows.Select(r => r.OccurredAtUtc)), now),
            DetailText: DarlingWorker.BuildPgDeadlockDetailText(rows, patterns),
            NumericCurrentValue: count,
            NumericThresholdValue: threshold,
            Muted: mute.Muted,
            /* #3653: graded on the count the message quotes, not on the pg_stat_database counter the fleet card bands on. */
            Severity: AlertEngine.GradeDeadlockFire(count, rateTiers),
            ShortMessage: $"{count} {(count == 1 ? "deadlock" : "deadlocks")} in the last hour",
            /* A mute rule's digest action (#7083) holds the row the same as a known pair does. */
            Hold: mute.Hold ?? heldDeadlock);
    }

    /* #4795: when no channel delivered, the stamp is back-dated and the watermark goes back to its value before the fire, in memory
       and saved, so the retry sweep fires again at the same count. */
    private async Task AfterPageAsync(
        string key, AlertDelivery? delivery, int watermark, int firedWatermark, int count, TimeSpan cooldown, DateTime now,
        IAlertStateStore stateStore, Func<string, Task> clearSavedPairs, Action restartReadClock)
    {
        if (!FailedSendBackoff.EveryChannelFailed(delivery))
        {
            _pgDeadlockUnannouncedNew.TryRemove(key, out _);
            /* #7295: a clear before the saved pairs were read would delete a pair that no page has announced. */
            if (ArePairsSeeded(key))
            {
                await clearSavedPairs(key);
            }

            restartReadClock();
        }

        if (DarlingWorker.AfterPgFireCore(_failedSends, _logger, MetricName, _lastPgDeadlockAlert, key, now, cooldown, delivery))
        {
            var unannouncedWatermark = DarlingWorker.PgUnannouncedWatermark(watermark, count);
            _lastAlertedPgDeadlockCount[key] = unannouncedWatermark;
            if (unannouncedWatermark != firedWatermark)
            {
                await stateStore.SaveEdgeTriggerWatermarkAsync(key, MetricName, unannouncedWatermark);
                restartReadClock();
            }
        }
    }
}
