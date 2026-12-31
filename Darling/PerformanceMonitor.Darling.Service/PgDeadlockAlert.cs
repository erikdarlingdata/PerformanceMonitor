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
/// The count watermark, the pairs that wait for a page and whether the alert's clear waits are saved in the alert state store, the rest is in memory.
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

    /* An open alert at a watermark of 0 that a page or a digest row carried: the window is clean and no collector run has confirmed it. */
    private readonly ConcurrentDictionary<string, bool> _clearWaiting = new(StringComparer.Ordinal);

    /* #7082: the reports already counted into the signature store, so a report that every sweep reads again is counted once. */
    private readonly ConcurrentDictionary<string, Dictionary<string, DateTime>> _pgDeadlockCounted = new(StringComparer.Ordinal);
    /* #7082: the statement pairs that were new and that no page has announced. The signature store already counts them, so only this set knows. */
    private readonly ConcurrentDictionary<string, HashSet<string>> _pgDeadlockUnannouncedNew = new(StringComparer.Ordinal);
    /* The reports the last delivered page counted while the signature store could not be read: the store calls their pairs new when it answers. */
    private readonly ConcurrentDictionary<string, HashSet<string>> _pagedWithoutStore = new(StringComparer.Ordinal);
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

    public async Task LoadClearWaitingAsync(IAlertStateStore stateStore, string key) =>
        _clearWaiting[key] = await stateStore.LoadEdgeTriggerWatermarkAsync(key, AlertEngine.DeadlockClearWaitingMetric) > 0;

    /// <summary>
    /// Marks the halves of the seed that were read. A saved watermark above 0 or a waiting clear is an alert that no Cleared followed,
    /// so it is open again, and its clear needs a collector run after <paramref name="now"/>.
    /// </summary>
    public void Seed(string key, DarlingWorker.PgDeadlockSeed seed, DateTime now)
    {
        if (seed.PairsRead)
        {
            _pgDeadlockPairsSeeded.TryAdd(key, true);
        }

        if (!_pgDeadlockWatermarkSeeded.TryAdd(key, true))
        {
            return;
        }

        if (seed.Watermark.HasValue)
        {
            _lastAlertedPgDeadlockCount[key] = seed.Watermark.Value;
        }

        if (seed.Watermark > 0 || _clearWaiting.GetValueOrDefault(key))
        {
            _activePgDeadlockAlert[key] = true;
            DarlingWorker.RememberPgReading(_newestPgDeadlockReading, key, now);
        }
    }

    private async Task SaveClearWaitingAsync(IAlertStateStore stateStore, string key, bool waiting, Action restartReadClock)
    {
        if (_clearWaiting.GetValueOrDefault(key) != waiting)
        {
            _clearWaiting[key] = waiting;
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, AlertEngine.DeadlockClearWaitingMetric, waiting ? 1 : 0);
            restartReadClock();
        }
    }

    /// <summary>Takes the pairs whose reports were all in a page sent without the signature store out of the unannounced ones, in memory and saved.</summary>
    private async Task<DarlingWorker.PgDeadlockPatterns> DropPagedPairsAsync(
        string key, DarlingWorker.PgDeadlockPatterns patterns, Func<string, IReadOnlyCollection<string>, Task> replaceSavedPairs, Action restartReadClock)
    {
        if (patterns.NewKeys.Count == 0 || !_pagedWithoutStore.TryGetValue(key, out var paged))
        {
            return patterns;
        }

        var announced = patterns.ByReport.GroupBy(r => r.Value.Value, r => r.Key, StringComparer.Ordinal)
            .Where(pair => pair.All(paged.Contains)).Select(pair => pair.Key).ToHashSet(StringComparer.Ordinal);
        var left = patterns.NewKeys.Where(pair => !announced.Contains(pair)).ToArray();
        if (left.Length == patterns.NewKeys.Count)
        {
            return patterns;
        }

        var unannounced = UnannouncedNew(key);
        lock (unannounced)
        {
            unannounced.ExceptWith(announced);
        }

        if (ArePairsSeeded(key))
        {
            await replaceSavedPairs(key, left);
            restartReadClock();
        }

        return new DarlingWorker.PgDeadlockPatterns { ByReport = patterns.ByReport, NewKeys = left, StoreOk = patterns.StoreOk };
    }

    /// <summary>Judges one answered read: the distinct reports of the rolling window and the statement pairs they hold.</summary>
    public async Task ApplyAsync(
        AlertServerSnapshot snapshot, int serverId, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows,
        DarlingWorker.PgDeadlockPatterns patterns, int threshold, DeadlockRateThresholds rateTiers, TimeSpan cooldown, DateTime now,
        IAlertStateStore stateStore, Func<string, IReadOnlyCollection<string>, Task> replaceSavedPairs, Action restartReadClock, CancellationToken cancellationToken)
    {
        var key = snapshot.ServerKey;
        patterns = await DropPagedPairsAsync(key, patterns, replaceSavedPairs, restartReadClock);
        var count = rows.Count;
        var watermark = _lastAlertedPgDeadlockCount.TryGetValue(key, out var wm) ? wm : 0;
        var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgDeadlockAlert, key, now, out var last) || now - last >= cooldown;
        var pageWorthy = DarlingWorker.PgDeadlockPagesNow(count, patterns.NewKeys.Count, patterns.StoreOk);

        /* A hold does not use the page cooldown (it never stamps it), so it is decided with the cooldown open: every
           new report of a known pair writes its own held row, even right after a page. */
        /* A new pair that no page has announced runs the gate from 0: older reports that left the hour can hide it from the count. */
        var decision = RollingCountAlertGate.Evaluate(
            count, threshold, patterns.NewKeys.Count > 0 ? 0 : watermark, cooldownElapsed || !pageWorthy, suppressed: false);
        var newWatermark = decision.Active && !decision.Fire ? Math.Min(watermark, count) : decision.Watermark;
        var wasActive = _activePgDeadlockAlert.TryGetValue(key, out var activeBefore) && activeBefore;
        var alertStands = watermark > 0 || _clearWaiting.GetValueOrDefault(key);
        /* Saved before the watermark goes to 0, so a stop between the two, or a run log that cannot be read, keeps the alert open. */
        if (wasActive && alertStands && newWatermark == 0)
        {
            await SaveClearWaitingAsync(stateStore, key, waiting: true, restartReadClock);
        }

        _lastAlertedPgDeadlockCount[key] = newWatermark;
        if (newWatermark != watermark)
        {
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, MetricName, newWatermark);
            restartReadClock();
        }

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
                if (!patterns.StoreOk && !FailedSendBackoff.EveryChannelFailed(delivery))
                {
                    _pagedWithoutStore[key] = rows.Select(r => r.DeadlockHash).ToHashSet(StringComparer.Ordinal);
                }

                await AfterPageAsync(key, delivery, watermark, newWatermark, count, cooldown, now, stateStore, replaceSavedPairs, restartReadClock);
            }
        }
        else if (!decision.Active && wasActive)
        {
            await _resolveWhenRechecked(
                _activePgDeadlockAlert, _newestPgDeadlockReading, snapshot, serverId,
                AlertEngine.DeadlocksClearedText(snapshot.ServerName, count, threshold), now, cancellationToken);
            restartReadClock();
            if (!_activePgDeadlockAlert[key])
            {
                _pagedWithoutStore.TryRemove(key, out _);
            }
        }

        await SaveClearWaitingAsync(
            stateStore, key, alertStands && _activePgDeadlockAlert[key] && _lastAlertedPgDeadlockCount[key] == 0, restartReadClock);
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
        IAlertStateStore stateStore, Func<string, IReadOnlyCollection<string>, Task> replaceSavedPairs, Action restartReadClock)
    {
        if (!FailedSendBackoff.EveryChannelFailed(delivery))
        {
            _pgDeadlockUnannouncedNew.TryRemove(key, out _);
            /* #7295: a clear before the saved pairs were read would delete a pair that no page has announced. */
            if (ArePairsSeeded(key))
            {
                await replaceSavedPairs(key, []);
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
