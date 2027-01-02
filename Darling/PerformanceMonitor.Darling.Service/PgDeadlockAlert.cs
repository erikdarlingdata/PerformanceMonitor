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
/// The rises of the deadlock counter in the rolling hour, one for each database, whether the newest run read the server log, and the
/// message it stored. The alert counts them when the hour holds no report (#14431).
/// </summary>
internal sealed record PgDeadlockCounter(IReadOnlyList<DarlingPgDeadlockReader.CounterRise> Databases, bool LogWasRead, string? Reason)
{
    public int Count => (int)Math.Min(int.MaxValue, Databases.Sum(d => d.Deadlocks));

    public DateTime? LastRiseUtc => Databases.Count == 0 ? null : Databases.Max(d => d.LastRiseUtc);
}

/// <summary>
/// The state and the decisions of the PostgreSQL "Deadlocks Detected" alert. The worker does the reads and handles their failures.
/// The count watermark, the pairs that wait for a page, whether the alert's clear waits and the last counter rise it sent are saved in the
/// alert state store, the rest is in memory.
/// </summary>
internal sealed class PgDeadlockAlert
{
    private const string MetricName = OpenEngineAlerts.DeadlocksDetectedMetric;

    /* The saved value is a whole number of seconds after CounterEpoch, and 0 when the watermark counts reports. */
    private const string CounterSentMetric = "Deadlocks Counter Sent";
    private static readonly DateTime CounterEpoch = new(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    private readonly Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> _deliver;
    private readonly PgBlockingAlert.ResolveWhenRechecked _resolveWhenRechecked;
    private readonly PgBlockingAlert.ResolveWhenRechecked _resolveWhenCounterRechecked;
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
    /* Server key to the time of the last counter rise that a page or a digest row counted. While it is here the watermark counts rises, not reports. */
    private readonly ConcurrentDictionary<string, DateTime> _counterSent = new(StringComparer.Ordinal);

    /* The reports a delivered page already counted although the signature store calls their pairs new: the page went out while the store
       could not be read, or it counted them as rises of the deadlock counter. */
    private readonly ConcurrentDictionary<string, HashSet<string>> _pagedWithoutStore = new(StringComparer.Ordinal);
    /* #7295: the pairs a seed put back that the agent gate has not been told about. The next count tells it about those it keeps. */
    private readonly ConcurrentDictionary<string, HashSet<string>> _pgDeadlockRestoredForGate = new(StringComparer.Ordinal);

    /* #7295: each half is marked only after a load that worked. Until the pairs are read, the saved pairs are never replaced or cleared. */
    private readonly ConcurrentDictionary<string, bool> _pgDeadlockWatermarkSeeded = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _pgDeadlockPairsSeeded = new(StringComparer.Ordinal);

    public PgDeadlockAlert(
        Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> deliver, PgBlockingAlert.ResolveWhenRechecked resolveWhenRechecked,
        PgBlockingAlert.ResolveWhenRechecked resolveWhenCounterRechecked,
        Func<AlertMuteContext, MuteJudgment> judgeMute, FailedSendBackoff failedSends, ILogger logger)
    {
        _deliver = deliver;
        _resolveWhenRechecked = resolveWhenRechecked;
        _resolveWhenCounterRechecked = resolveWhenCounterRechecked;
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

    /// <summary>Whether the last deadlocks this alert sent were counted from the counter.</summary>
    public bool CountsFromCounter(string key) => _counterSent.ContainsKey(key);

    public bool IsOpen(string key) => _activePgDeadlockAlert.TryGetValue(key, out var active) && active;

    /// <summary>Loads what the alert saves beside its watermark. Nothing is kept in memory when one of the loads fails.</summary>
    public async Task LoadSavedStateAsync(IAlertStateStore stateStore, string key)
    {
        var waiting = await stateStore.LoadEdgeTriggerWatermarkAsync(key, AlertEngine.DeadlockClearWaitingMetric) > 0;
        var counterSent = await stateStore.LoadEdgeTriggerWatermarkAsync(key, CounterSentMetric) ?? 0;
        _clearWaiting[key] = waiting;
        if (counterSent > 0)
        {
            _counterSent[key] = CounterEpoch.AddSeconds(counterSent);
        }
    }

    private async Task SaveCounterSentAsync(IAlertStateStore stateStore, string key, DateTime? riseUtc, Action restartReadClock)
    {
        var seconds = 0;
        if (riseUtc is { } rise)
        {
            /* Rounded up, so a report from the second of the rise is covered after a restart too. */
            seconds = (int)Math.Ceiling((rise - CounterEpoch).TotalSeconds);
            _counterSent[key] = CounterEpoch.AddSeconds(seconds);
        }
        else
        {
            _counterSent.TryRemove(key, out _);
        }

        await stateStore.SaveEdgeTriggerWatermarkAsync(key, CounterSentMetric, seconds);
        restartReadClock();
    }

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

    /// <summary>Takes the pairs whose reports were all in an earlier page (<see cref="_pagedWithoutStore"/>) out of the unannounced ones, in memory and saved.</summary>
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

    /// <summary>Whether a page or a digest row of the alert still waits for its Cleared.</summary>
    private bool AlertStands(string key) =>
        _lastAlertedPgDeadlockCount.GetValueOrDefault(key) > 0 || _clearWaiting.GetValueOrDefault(key);

    private async Task SaveWatermarkAsync(IAlertStateStore stateStore, string key, int watermark, Action restartReadClock)
    {
        var saved = _lastAlertedPgDeadlockCount.GetValueOrDefault(key);
        /* Saved before the watermark goes to 0, so a stop between the two, or a run log that cannot be read, keeps the alert open. */
        if (IsOpen(key) && watermark == 0 && AlertStands(key))
        {
            await SaveClearWaitingAsync(stateStore, key, waiting: true, restartReadClock);
        }

        _lastAlertedPgDeadlockCount[key] = watermark;
        if (watermark != saved)
        {
            await stateStore.SaveEdgeTriggerWatermarkAsync(key, MetricName, watermark);
            restartReadClock();
        }
    }

    /// <summary>
    /// A rise that waits for the log keeps the alert open. The watermark still follows what has left the hour, or the rise would not be
    /// above it when its turn comes.
    /// </summary>
    public Task KeepOpenAsync(IAlertStateStore stateStore, string key, PgDeadlockCounter counter, Action restartReadClock) =>
        SaveWatermarkAsync(
            stateStore, key, Math.Min(_lastAlertedPgDeadlockCount.GetValueOrDefault(key), CountsFromCounter(key) ? counter.Count : 0), restartReadClock);

    /// <summary>A count at the threshold clears only when no run of the log collector looked for the reports of the counted deadlocks.</summary>
    private static string ClearedText(string serverName, int count, int threshold) =>
        count >= threshold
            ? $"{serverName}: No deadlock report in the last hour, but the deadlock counter rose by {count} and no run of the log collector looked for the reports"
            : AlertEngine.DeadlocksClearedText(serverName, count, threshold);

    /// <summary>
    /// Judges one answered read: the distinct reports of the rolling window and the statement pairs they hold, or
    /// <paramref name="counter"/> with no reports. <paramref name="risesOfHour"/> only goes into the text of the clear.
    /// <paramref name="readRises"/> gives what the counter says about the same window, or null, and runs only when reports send an alert.
    /// </summary>
    public async Task ApplyAsync(
        AlertServerSnapshot snapshot, int serverId, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows,
        DarlingWorker.PgDeadlockPatterns patterns, PgDeadlockCounter? counter, int? risesOfHour,
        Func<Task<DarlingPgDeadlockReader.CounterAnswer?>> readRises, int threshold, DeadlockRateThresholds rateTiers, TimeSpan cooldown, DateTime now,
        IAlertStateStore stateStore, Func<string, IReadOnlyCollection<string>, Task> replaceSavedPairs, Action restartReadClock, CancellationToken cancellationToken)
    {
        var key = snapshot.ServerKey;
        var count = counter?.Count ?? rows.Count;
        var savedWatermark = _lastAlertedPgDeadlockCount.TryGetValue(key, out var wm) ? wm : 0;
        var watermark = savedWatermark;
        var reportsTakeOver = false;
        if (counter is not null)
        {
            /* A watermark of reports says nothing about the counter's rises: none of them was sent. */
            watermark = CountsFromCounter(key) ? savedWatermark : 0;
        }
        else if (_counterSent.TryGetValue(key, out var sentUntil))
        {
            /* The hour holds reports again: those the counter's alert already counted are announced, a later one is not. */
            reportsTakeOver = true;
            var covered = rows.Where(r => r.OccurredAtUtc <= sentUntil).Select(r => r.DeadlockHash).ToHashSet(StringComparer.Ordinal);
            watermark = covered.Count;
            _pagedWithoutStore[key] = covered;
        }

        patterns = await DropPagedPairsAsync(key, patterns, replaceSavedPairs, restartReadClock);
        var cooldownElapsed = !LastFiredStamp.TryGet(_lastPgDeadlockAlert, key, now, out var last) || now - last >= cooldown;
        /* The counter knows no statement pairs, so the first rise after a quiet hour pages in the place of a new pair. */
        var pageWorthy = counter is not null
            ? watermark == 0 || count >= DarlingWorker.PgDeadlockPageReports
            : DarlingWorker.PgDeadlockPagesNow(count, patterns.NewKeys.Count, patterns.StoreOk);

        /* A hold does not use the page cooldown (it never stamps it), so it is decided with the cooldown open: every
           new report of a known pair writes its own held row, even right after a page. */
        /* A new pair that no page has announced runs the gate from 0: older reports that left the hour can hide it from the count. */
        var decision = RollingCountAlertGate.Evaluate(
            count, threshold, patterns.NewKeys.Count > 0 ? 0 : watermark, cooldownElapsed || !pageWorthy, suppressed: false);
        var newWatermark = decision.Active && !decision.Fire ? Math.Min(watermark, count) : decision.Watermark;
        var wasActive = IsOpen(key);
        var alertStands = AlertStands(key);
        await SaveWatermarkAsync(stateStore, key, newWatermark, restartReadClock);

        if (reportsTakeOver)
        {
            await SaveCounterSentAsync(stateStore, key, riseUtc: null, restartReadClock);
        }

        _activePgDeadlockAlert[key] = decision.Active || wasActive;
        if (decision.Active)
        {
            DarlingWorker.RememberPgReading(_newestPgDeadlockReading, key, counter is null ? rows.Max(r => (DateTime?)r.OccurredAtUtc) : counter.LastRiseUtc);
        }

        if (decision.Fire)
        {
            if (pageWorthy)
            {
                _lastPgDeadlockAlert[key] = now;
            }

            string? database = null;
            if (counter is null)
            {
                database = DatabaseOfReports(rows, await readRises());
                restartReadClock();
            }

            var delivery = await _deliver(
                FireOutcome(snapshot, rows, patterns, counter, database, threshold, rateTiers, pageWorthy, now), cancellationToken);
            restartReadClock();
            if (counter is not null && (!pageWorthy || !FailedSendBackoff.EveryChannelFailed(delivery)))
            {
                await SaveCounterSentAsync(stateStore, key, counter.LastRiseUtc, restartReadClock);
            }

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
            await (counter is null ? _resolveWhenRechecked : _resolveWhenCounterRechecked)(
                _activePgDeadlockAlert, _newestPgDeadlockReading, snapshot, serverId,
                ClearedText(snapshot.ServerName, risesOfHour ?? count, threshold), now, cancellationToken);
            restartReadClock();
            if (!_activePgDeadlockAlert[key])
            {
                _pagedWithoutStore.TryRemove(key, out _);
            }
        }

        await SaveClearWaitingAsync(
            stateStore, key, alertStands && _activePgDeadlockAlert[key] && _lastAlertedPgDeadlockCount[key] == 0, restartReadClock);
    }

    /// <summary>
    /// The database of the reports, which name none themselves: the only one whose counter rose in the window. A deadlock of another
    /// database can be one that the counter does not show. So it is null unless the counter did not break, its samples reach from
    /// before the oldest report to a rise after the newest one, and it rose at least as often as there are reports.
    /// </summary>
    private static string? DatabaseOfReports(
        IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows, DarlingPgDeadlockReader.CounterAnswer? counter) =>
        counter is { Verdict: DarlingPgDeadlockReader.CounterVerdict.Counted, Coverage.FirstUtc: { } firstUtc, Rises: [{ Database: { } database } rise] }
        && !string.IsNullOrWhiteSpace(database)
        && rows.All(r => r.OccurredAtUtc >= firstUtc && r.OccurredAtUtc <= rise.LastRiseUtc)
        && rise.Deadlocks >= rows.Sum(r => (long)r.TimesSeen)
            ? database
            : null;

    private AlertOutcome FireOutcome(
        AlertServerSnapshot snapshot, IReadOnlyList<DarlingPgDeadlockReader.PgDeadlockRow> rows, DarlingWorker.PgDeadlockPatterns patterns,
        PgDeadlockCounter? counter, string? database, int threshold, DeadlockRateThresholds rateTiers, bool pageWorthy, DateTime now)
    {
        var count = counter?.Count ?? rows.Count;
        var mute = _judgeMute(new AlertMuteContext
        {
            ServerName = snapshot.ServerName,
            ServerId = snapshot.ServerId,
            MetricName = MetricName,
            /* #12626: one event per report, so a rule naming a statement covers all of them or none. */
            Events = counter is null
                ? rows.Select(r => DarlingWorker.PgDeadlockMuteEvent(r, database)).ToList()
                : CounterMuteEvents(counter),
        });
        var heldDeadlock = pageWorthy
            ? null
            : counter is not null
            ? new AlertHold(
                $"{count} {(count == 1 ? "deadlock" : "deadlocks")} in the last hour, the alert was already sent "
                + $"(pages again at {DarlingWorker.PgDeadlockPageReports} deadlocks)")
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
                    Incidents = counter is null ? rows.Select(r => DarlingWorker.BuildPgDeadlockIncident(r, database)).ToList() : [CounterIncident(counter)],
                },
                "deadlock", counter is null ? AlertSampleAge.Newest(rows.Select(r => r.OccurredAtUtc)) : counter.LastRiseUtc, now),
            DetailText: counter is null ? DarlingWorker.BuildPgDeadlockDetailText(rows, patterns, database) : CounterDetailText(counter),
            NumericCurrentValue: count,
            NumericThresholdValue: threshold,
            Muted: mute.Muted,
            /* #3653: graded on the count the message quotes, not on the pg_stat_database counter the fleet card bands on. */
            Severity: AlertEngine.GradeDeadlockFire(count, rateTiers),
            ShortMessage: $"{count} {(count == 1 ? "deadlock" : "deadlocks")} in the last hour",
            /* A mute rule's digest action (#7083) holds the row the same as a known pair does. */
            Hold: mute.Hold ?? heldDeadlock);
    }

    private static List<string> CounterLines(PgDeadlockCounter counter)
    {
        var lines = counter.Databases.OrderByDescending(d => d.Deadlocks).ThenBy(d => d.Database, StringComparer.Ordinal).Take(3)
            .Select(d => string.Create(CultureInfo.InvariantCulture,
                $"{d.Database ?? "(no database)"}: {d.Deadlocks} {(d.Deadlocks == 1 ? "deadlock" : "deadlocks")}")).ToList();
        if (counter.Databases.Count > lines.Count)
        {
            lines.Add(string.Create(CultureInfo.InvariantCulture, $"and {counter.Databases.Count - lines.Count} more databases"));
        }

        return lines;
    }

    private static string LastRiseText(PgDeadlockCounter counter) =>
        string.Create(CultureInfo.InvariantCulture, $"{counter.LastRiseUtc:yyyy-MM-dd HH:mm:ss} UTC");

    private static string StatementsText(PgDeadlockCounter counter) =>
        counter.LogWasRead
            ? "not known. The server log was read and holds no report of them. They were caught inside the database, for example by an "
                + "exception handler in a function, or the language or the verbosity of the log hides them."
            : "not known, because Darling cannot read the server log"
                + (string.IsNullOrWhiteSpace(counter.Reason) ? "." : $": {counter.Reason.Trim()}");

    private static List<AlertMuteEvent> CounterMuteEvents(PgDeadlockCounter counter) =>
        counter.Databases.Select(d => new AlertMuteEvent(d.Database)).ToList();

    /// <summary>One incident for all databases. Its key moves with each rise, so the channel's cooldown holds only a rise it already sent.</summary>
    private static AlertIncident CounterIncident(PgDeadlockCounter counter) =>
        new(
            string.Create(CultureInfo.InvariantCulture, $"pg-deadlock-counter-{counter.LastRiseUtc:yyyyMMddHHmmssfff}"),
            CounterLines(counter),
            DetailFields:
            [
                new AlertIncidentField("Last rise", LastRiseText(counter)),
                new AlertIncidentField("Statements", StatementsText(counter)),
            ],
            MuteEvents: CounterMuteEvents(counter));

    private static string CounterDetailText(PgDeadlockCounter counter) =>
        string.Join("\n", CounterLines(counter).Select(line => "  " + line))
        + $"\n  Last rise: {LastRiseText(counter)}\n  Statements: {StatementsText(counter)}";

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
