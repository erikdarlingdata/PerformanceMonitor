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
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

public sealed partial class AlertEngine
{
    /// <summary>
    /// Consecutive breaching blocking snapshots needed before a total blocked wait at or above
    /// <see cref="IAlertEngineSettings.BlockingWaitSecondsThreshold"/> is an incident, unless one snapshot clears
    /// <see cref="BlockingWaitSingleSnapshotMultiplier"/> times the bar (#3653 A5). Counted per collection, not per sweep.
    ///
    /// <para><c>dmv_blocking_snapshot</c> writes rows only while something is blocked, so a snapshot more than
    /// <see cref="BlockingWaitEpisodeGapFactor"/> cadences after the last counted one restarts a partial streak. An open
    /// incident holds until a fresh snapshot under the bar or a stale one resolves it. On Azure SQL Database a run that did not
    /// read the blocked databases does not count either way (<see cref="BlockingWaitStreakWaits"/>).</para>
    /// </summary>
    public const int BlockingWaitBreachSamples = 3;

    /// <summary>
    /// Consecutive clearing blocking observations required to resolve an open Blocking Wait Time incident (#3653 A5). A clear
    /// is a fresh snapshot under the bar or a stale one (the #1812 rule, see <see cref="CurrentBlockingWaitResult"/>). A stale
    /// clear has no collection time to key on, so it is observed per sweep.
    /// </summary>
    public const int BlockingWaitClearSamples = 1;

    /// <summary>
    /// The single-snapshot arm's multiplier (#3653 A5): one fresh snapshot at or above this many times
    /// <see cref="IAlertEngineSettings.BlockingWaitSecondsThreshold"/> fires immediately. It still goes through the gate with a
    /// bar of one sample, so one Cleared follows one page.
    /// </summary>
    public const int BlockingWaitSingleSnapshotMultiplier = 3;

    /// <summary>
    /// How many collector cadences may separate two breaching snapshots before the second is a new episode (#3653 A5, see
    /// <see cref="BlockingWaitBreachSamples"/>). 1.5 sits between a skipped quiet cycle (2.0 x) and a slow collector (about 1.2 x).
    /// </summary>
    public const double BlockingWaitEpisodeGapFactor = 1.5;

    /// <summary>
    /// The (server, metric) key the Blocking Wait Time gate's state is persisted under (see <see cref="CpuPersistenceMetric"/>).
    /// A new metric name is a new row in the existing table (V118), so it needs no rung.
    /// </summary>
    public const string BlockingWaitPersistenceMetric = OpenEngineAlerts.BlockingWaitTimeMetric;

    /// <summary>
    /// Row budget for the #3495 fire-time active-session probe. Bounded because the probe runs inside a paging alert's fire
    /// branch. The read orders by elapsed DESC, so maintenance shapes sort to the front.
    /// </summary>
    public const int ActiveMaintenanceProbeMaxRows = 50;

    /* ---------------- the clear of an event alert (#13784) ---------------- */

    /* The blocking snapshot is the fallback of the blocked process reports, so either one can end a Blocking Detected alert. */
    private static readonly string[] BlockingCollectors = ["blocked_process_report", EventAlertStanding.BlockingSnapshotCollector];

    private static readonly string[] BlockingWaitCollectors = [EventAlertStanding.BlockingSnapshotCollector];

    private static readonly string[] DeadlockCollectors = ["deadlocks"];

    /// <summary>Remembers what an alert over its bar is about, for <see cref="JudgeEventClear"/>.</summary>
    private void EventAlertStands(string key, string metric, IEnumerable<AlertEventSource> seen, DateTime now)
    {
        var quietFrom = _eventClearDueSince.TryRemove((key, metric), out var due) ? due : now;
        _openEventSources[(key, metric)] = EventAlertStanding.Merge(_openEventSources.GetValueOrDefault((key, metric)), seen, quietFrom);
    }

    /// <summary>
    /// Whether one of <paramref name="collectedAt"/> is newer than the events the open alert counted. True when that cannot be told:
    /// after a restart, or for an event without a collection time.
    /// </summary>
    private bool HasNewEvents(string key, string metric, IEnumerable<DateTime?> collectedAt)
    {
        var newest = _openEventSources.GetValueOrDefault((key, metric), [])
            .Where(s => !s.Unknown)
            .Select(s => s.Newest)
            .DefaultIfEmpty(DateTime.MinValue)
            .Max();
        return newest == DateTime.MinValue || collectedAt.Any(at => at is null || at > newest);
    }

    /// <summary>
    /// A saved watermark above 0 is a page that no Cleared followed, so a restart opens that alert again. Its events and their databases are
    /// not saved: they count as one unknown source, seen now.
    /// </summary>
    private void ReopenEventAlert(
        ConcurrentDictionary<string, bool> active, string key, string metric, int watermark, string waitingMetric, bool clearWaiting)
    {
        if (clearWaiting)
        {
            _savedClearWaiting[(key, waitingMetric)] = true;
            _eventClearDueSince[(key, metric)] = _utcNow();
        }

        if (watermark > 0)
        {
            active[key] = true;
            _openEventSources[(key, metric)] = [new AlertEventSource([], watermark, DateTime.MinValue, _utcNow(), WorstWaitMs: long.MaxValue, Unknown: true)];
        }
    }

    /// <summary>Stores whether the clear of <paramref name="metric"/> waits, when that changed.</summary>
    private async Task SaveClearWaitingAsync(string key, string metric, string waitingMetric)
    {
        var waiting = _eventClearDueSince.ContainsKey((key, metric))
            || _unpagedEpisode.ContainsKey((key, metric));
        if (_savedClearWaiting.GetValueOrDefault((key, waitingMetric)) != waiting)
        {
            _savedClearWaiting[(key, waitingMetric)] = waiting;
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, waitingMetric, waiting ? 1 : 0);
        }
    }

    private void ForgetEventAlert(string key, string metric)
    {
        _openEventSources.TryRemove((key, metric), out _);
        _eventClearDueSince.TryRemove((key, metric), out _);
    }

    /// <summary>
    /// Judges a quiet reading of an open alert. <paramref name="stillCounts"/> drops the sources an exclusion or a mute took out since, and
    /// <paramref name="holdsBar"/> says whether the rest reach the bar as it is set now: when not, the settings ended the alert.
    /// </summary>
    private EventAlertStanding.Verdict JudgeEventClear(
        string key, string metric, IReadOnlyList<string> collectors, DateTime now, string subject,
        Func<AlertEventSource, bool> stillCounts, Func<IReadOnlyList<AlertEventSource>, bool> holdsBar,
        bool readsEachDatabase = false, IReadOnlyList<string>? excludedDatabases = null, IReadOnlyList<CollectorReads>? reads = null)
    {
        var sources = _openEventSources.GetValueOrDefault((key, metric), []).Where(stillCounts).ToList();
        if (sources.Count == 0 || !holdsBar(sources))
        {
            return new EventAlertStanding.Verdict(false, null);
        }

        return EventAlertStanding.Judge(
            sources, reads ?? _readAdapter.GetCollectorReads(key, collectors), _eventClearDueSince.GetOrAdd((key, metric), now), now, subject,
            readsEachDatabase, d => DatabaseNamePattern.MatchesAny(excludedDatabases ?? [], d));
    }

    /// <summary>
    /// True when a partial Blocking Wait Time streak waits because no run read a database of its last counted snapshot since (#13667), for at
    /// most <see cref="EventAlertStanding.StaleIncidentMinutes"/> up to <paramref name="until"/>. <paramref name="snapshot"/> is the snapshot over
    /// the bar that is judged now, or null for a quiet or stale one.
    /// </summary>
    private bool BlockingWaitStreakWaits(string key, CollectorReads? reads, DateTime? snapshot, DateTime until) =>
        reads is not null
        && _blockingWaitPersistence.TryGetValue(key, out var record) && !record.State.Firing && record.State.ConsecutiveBreaches > 0
        && _lastBlockingWaitBreach.TryGetValue(key, out var last) && last.SnapshotTime == record.LastObservedSampleUtc
        && last.Databases.Count > 0
        && until - last.SnapshotTime <= TimeSpan.FromMinutes(EventAlertStanding.StaleIncidentMinutes)
        && last.Databases.All(d => EventAlertStanding.NotReadSince(reads, d, last.SnapshotTime, snapshot, last.Restored));

    /// <summary>
    /// True when a run after the snapshot found nothing to store. On Azure SQL Database it must have read every blocked database. Both times
    /// are the run's start in whole microseconds, so the run that wrote the snapshot is never later than it.
    /// </summary>
    private static bool BlockingEndedAfter(CurrentBlockingWaitResult snapshot, IReadOnlyList<CollectorReads> reads, bool isAzureSqlDb) =>
        isAzureSqlDb
            ? snapshot.BlockedDatabases.Count > 0
                && snapshot.BlockedDatabases.All(d => EventAlertStanding.ReadAfter(reads, d, snapshot.SnapshotTime))
            : EventAlertStanding.ReadAfter(reads, string.Empty, snapshot.SnapshotTime);

    /// <summary>The name the blocked databases of a partial streak are saved under, in the per-server incident table.</summary>
    private const string BlockingWaitDatabasesMetric = "Blocking Wait Streak Databases";

    /// <summary>
    /// Remembers the blocked databases of the snapshot over the bar, and saves those of a partial streak until one of them was read
    /// again, so that a run that missed them does not restart the count after a restart either.
    /// </summary>
    private async Task RememberBlockedDatabasesAsync(
        string key, CurrentBlockingWaitResult current, CollectorReads? reads, bool incidentOpen)
    {
        var last = _lastBlockingWaitBreach.GetValueOrDefault(key);
        if (last?.SnapshotTime != current.SnapshotTime)
        {
            _lastBlockingWaitBreach[key] = new BlockingWaitBreach(current.SnapshotTime, current.BlockedDatabases, Saved: !incidentOpen);
            if (!incidentOpen)
            {
                await SaveOccurrencesAsync(key, BlockingWaitDatabasesMetric, current.BlockedDatabases.Distinct(StringComparer.Ordinal)
                    .ToDictionary(d => d, _ => new IncidentOccurrenceState(1, 1, current.SnapshotTime, current.SnapshotTime), StringComparer.Ordinal));
            }
        }
        else if (last.Saved && last.Databases.Any(d => reads?.DatabaseReads?.GetValueOrDefault(d) > last.SnapshotTime))
        {
            _lastBlockingWaitBreach[key] = last with { Saved = false };
            await ClearOccurrencesAsync(key, BlockingWaitDatabasesMetric);
        }
    }

    /* ---------------- blocking (Lite AlertEngine.cs:116-194) ---------------- */

    private async Task CheckBlockingAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed,
        IReadOnlyList<string> excludedDatabases, bool isAzureSqlDb, CancellationToken ct)
    {
        /* #7295: without the saved count watermark the gate would run from 0 and page counts a page already carried. Read again next sweep. */
        if (!_countWatermarksSeeded.ContainsKey(key))
        {
            return;
        }

        List<BlockedProcessAlertRow>? blockingRows = null;
        int effectiveBlockingCount = 0;
        long worstBlockingWaitMs = 0;
        IReadOnlyList<BlockedProcessAlertRow> blockingEvents = Array.Empty<BlockedProcessAlertRow>();

        if (_settings.BlockingEnabled)
        {
            var readClock = Stopwatch.StartNew();
            try
            {
                /* ONE fetch serves the rolling count, the excluded-database recount (:118-133),
                   and the fired alert's context (:172) — see class remarks adaptation (1). */
                blockingRows = await _readAdapter.GetRecentBlockedProcessReportsAsync(key, hoursBack: RollingCountWindowHours, ct);

                /* #5644 W1/W2: the value is the number of blocking WAITS, not blocked-process reports.
                   SQL Server reports a still-blocked session every threshold seconds, so a one-minute wait
                   is about eleven report rows; counting rows alerted on one wait eleven times over. One
                   event is one blocked session, blocker and wait start, with its longest wait time.
                   BlockingWaitRows is the one place that set is built, and the card's "Blocking chain (xN)"
                   groups are drawn from the SAME list, so the value is the sum of the chain counts. It also
                   carries Lite's overview semantics (LocalDataService.Overview.cs:74-77): the XE
                   blocked-process-report waits when there are any, else the DMV-snapshot waits (AWS RDS /
                   unset blocked-process threshold), and the excluded-database filter (:118-127), whose rows
                   with no database always pass. The XE-or-DMV choice is made on the rows BEFORE the excluded
                   filter, as before: XE reports that sit only in excluded databases count zero and
                   do not fall back to DMV waits. The old shape counted every row, then recounted outside
                   the excluded set only once the raw count reached the threshold; filtering before counting
                   keeps that fire decision and gives a watermark that tracks the filtered count throughout. */
                var blockingWaits = AlertContextBuilders.BlockingWaitRows(blockingRows, excludedDatabases);
                effectiveBlockingCount = blockingWaits.Count;
                blockingEvents = blockingWaits;
                /* #7083: the page rule needs the longest wait among these events (BlockingPageRule). */
                worstBlockingWaitMs = blockingWaits.Count == 0 ? 0 : blockingWaits.Max(w => w.WaitTimeMs);
                _checkFailures.Succeeded((key, "blocking"));
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                /* :129-132 shape — log and skip this check for the sweep (class remarks
                   adaptation (2)): never run the gate on a fabricated zero count. */
                LogCheckFailure(key, "blocking", ex, "Failed to check blocking for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "blocking", readClock.ElapsedMilliseconds);
                return;
            }
        }

        /* Edge-trigger the rolling 1-hour count (#1091) — :135-150. */
        int savedBlockingWatermark = _lastAlertedBlockingCount.TryGetValue(key, out var labc) ? labc : 0; /* :138 */
        /* #13784: events that arrive while a clear waits are a new episode. The run that brought them has read past the old ones. */
        bool blockingNewEpisode = _settings.BlockingEnabled
            && (_eventClearDueSince.ContainsKey((key, BlockingWatermarkMetric)) || _unpagedEpisode.ContainsKey((key, BlockingWatermarkMetric)));
        int blockingWatermark = blockingNewEpisode ? 0 : savedBlockingWatermark;
        bool blockingCooldownElapsed = CooldownElapsed(_lastBlockingAlert, key, now, alertCooldown); /* :139 */
        int blockingThreshold = Threshold(AlertThresholdKey.BlockingCountThreshold, key);
        int blockingWaitBarSeconds = Threshold(AlertThresholdKey.BlockingWaitSecondsThreshold, key);
        bool wasBlockingActiveBefore = _activeBlockingAlert.TryGetValue(key, out var wasBlockingBefore) && wasBlockingBefore;
        int blockingLongWaitMark = _pagedBlockingLongWait.TryGetValue(key, out var pagedMark) ? pagedMark : 0;
        int blockingCountWaitMark = _pagedBlockingCountWait.TryGetValue(key, out var pagedCountMark) ? pagedCountMark : 0;
        int newestLongWaitStamp = BlockingPageRule.NewestLongWaitStamp(blockingEvents, blockingWaitBarSeconds);
        int newestCountWaitStamp = BlockingPageRule.NewestCountWaitStamp(blockingEvents);
        /* #7083: pages on the count arm (threshold events AND a 15 s worst wait) or on an unpaged event at the wait bar. */
        var blockingDecision = _settings.BlockingEnabled
            ? BlockingPageRule.Evaluate(effectiveBlockingCount, blockingThreshold, worstBlockingWaitMs, blockingWaitBarSeconds,
                blockingWatermark, blockingCooldownElapsed, suppressed, wasBlockingActiveBefore,
                newestLongWaitStamp, blockingLongWaitMark, newestCountWaitStamp, blockingCountWaitMark)
            : new BlockingPageRule.Decision(false, false, 0, 0, 0);                    /* :140-142 */
        string? blockingUnread = null;
        if (blockingDecision.Active)
        {
            if (blockingNewEpisode && !blockingDecision.Fire)
            {
                blockingDecision = blockingDecision with { Watermark = Math.Min(savedBlockingWatermark, effectiveBlockingCount) };
                _unpagedEpisode[(key, BlockingWatermarkMetric)] = true;
            }
            else
            {
                _unpagedEpisode.TryRemove((key, BlockingWatermarkMetric), out _);
            }

            var blockingCountedAt = _utcNow();
            EventAlertStands(key, BlockingWatermarkMetric, blockingEvents
                .GroupBy(e => (Database: e.DatabaseName, FromSnapshot: e.Source == BlockedProcessAlertRow.DmvSnapshotSource))
                .Select(g => new AlertEventSource(
                    string.IsNullOrEmpty(g.Key.Database) ? [] : [g.Key.Database], g.Count(), g.Max(e => e.EventTime ?? DateTime.MinValue), blockingCountedAt,
                    WorstWaitMs: g.Max(e => e.WaitTimeMs), FromSnapshot: g.Key.FromSnapshot)), now);
        }
        else
        {
            if (wasBlockingActiveBefore && _settings.BlockingEnabled)
            {
                var clear = JudgeEventClear(key, BlockingWatermarkMetric, BlockingCollectors, now, "blocking",
                    s => !s.IsIn(excludedDatabases),
                    sources => EventAlertStanding.ReachesBar(sources, blockingThreshold)
                        || (blockingWaitBarSeconds > 0 && sources.Max(s => s.WorstWaitMs) >= blockingWaitBarSeconds * 1000L),
                    isAzureSqlDb, excludedDatabases);
                if (clear.StaysOpen)
                {
                    /* The alert keeps its watermark, wait marks and occurrence counts. The wait gate below judges its own snapshot. */
                    await SaveClearWaitingAsync(key, BlockingWatermarkMetric, BlockingClearWaitingMetric);
                    await CheckBlockingWaitAsync(key, serverName, serverId, fingerprintServer, now, alertCooldown, suppressed, blockingRows, excludedDatabases, isAzureSqlDb, ct);
                    return;
                }

                blockingUnread = clear.Reason;
            }

            ForgetEventAlert(key, BlockingWatermarkMetric);
            _unpagedEpisode.TryRemove((key, BlockingWatermarkMetric), out _);
        }

        _lastAlertedBlockingCount[key] = blockingDecision.Watermark;                /* :143 */
        if (blockingDecision.Watermark != savedBlockingWatermark)                        /* :147 — persist on change (#1145) */
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingWatermarkMetric, blockingDecision.Watermark); /* :149 */
        }

        await SaveClearWaitingAsync(key, BlockingWatermarkMetric, BlockingClearWaitingMetric);
        _pagedBlockingLongWait[key] = blockingDecision.LongWaitMark;
        if (blockingDecision.LongWaitMark != blockingLongWaitMark)
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingLongWaitMetric, blockingDecision.LongWaitMark);
        }

        _pagedBlockingCountWait[key] = blockingDecision.CountWaitMark;
        if (blockingDecision.CountWaitMark != blockingCountWaitMark)
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingCountWaitMetric, blockingDecision.CountWaitMark);
        }

        bool wasBlockingActive = _activeBlockingAlert.TryGetValue(key, out var wasBlocking) && wasBlocking; /* :152 */
        _activeBlockingAlert[key] = blockingDecision.Active;                        /* :153 */

        /* #2216: observe THIS sweep's fingerprints, whether or not an alert is delivered. Outside the Fire
           branch deliberately — see ObserveOccurrencesAsync: counting only at delivery time lets an event
           that ages out during a cooldown mask an arrival, and the total undercounts by exactly the number
           of events the window retired while nobody was looking. Skipped when the gate is disabled or the
           fetch failed (blockingRows null), because there is no observation to make. */
        var blockingOccurrences = default(OccurrenceTotals);
        if (blockingRows is not null)
        {
            blockingOccurrences = await ObserveOccurrencesAsync(
                key, BlockingWatermarkMetric,
                AlertContextBuilders.BlockingIncidents(fingerprintServer, blockingRows, excludedDatabases),
                now);
        }

        if (blockingDecision.Fire)                                                  /* :155 */
        {
            var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = BlockingWatermarkMetric }; /* :157 */
            muteCtx.Events = AlertContextBuilders.BlockingMuteEvents(blockingRows, excludedDatabases);
            var mute = JudgeMute(muteCtx);                                  /* :158 */
            _lastBlockingAlert[key] = now;                                          /* :159 */

            /* :172-173 — Lite's BuildBlockingContextAsync refetches the same rows; the engine
               reuses this sweep's fetch (identical query/window). */
            var blockingContext = AlertContextBuilders.BuildBlockingContext(
                fingerprintServer, blockingRows, excludedDatabases, blockingOccurrences.Decorate);
            blockingContext = AlertSampleAge.Stamp(blockingContext, "blocked process", AlertSampleAge.Newest(blockingRows!.Select(r => r.EventTime)), now);
            var detailText = AlertContextBuilders.ContextToDetailText(blockingContext);

            /* :175-183 — SendDetectedAlertAsync's #1141/#1236 delivery-mode fan-out is an
               IAlertDeliverer concern; the engine emits one outcome. ShortMessage = the toast body
               of :167. Numerics carried explicitly (#1830): the count text happens to parse today,
               but the stored value must not depend on parse luck. */
            var delivery = await FireAsync(new AlertOutcome(
                key, serverName, BlockingWatermarkMetric,
                effectiveBlockingCount.ToString(),
                blockingThreshold.ToString(),
                blockingContext, detailText,
                NumericCurrentValue: effectiveBlockingCount, NumericThresholdValue: blockingThreshold,
                Muted: mute.Muted, Hold: mute.Hold, Severity: blockingContext?.SeverityOverride,
                ShortMessage: $"{effectiveBlockingCount} blocking {(effectiveBlockingCount == 1 ? "session" : "sessions")}"), ct);
            AfterFire(BlockingWatermarkMetric, _lastBlockingAlert, key, now, alertCooldown, delivery);

            /* #4752: the gate saves the watermark and wait marks before delivery. When nobody was told, put them back so a later
               check fires again: after the retry delay for a failed send, after the alert's own cooldown for a held one. */
            if (EveryChannelFailed(delivery) || FailedSendBackoff.HeldByCooldown(delivery))
            {
                var unannouncedWatermark = Math.Min(savedBlockingWatermark, effectiveBlockingCount);
                _lastAlertedBlockingCount[key] = unannouncedWatermark;
                await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingWatermarkMetric, unannouncedWatermark);
                if (blockingNewEpisode)
                {
                    _unpagedEpisode[(key, BlockingWatermarkMetric)] = true;
                    await SaveClearWaitingAsync(key, BlockingWatermarkMetric, BlockingClearWaitingMetric);
                }

                _pagedBlockingLongWait[key] = blockingLongWaitMark;
                if (blockingDecision.LongWaitMark != blockingLongWaitMark)
                {
                    await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingLongWaitMetric, blockingLongWaitMark);
                }

                _pagedBlockingCountWait[key] = blockingCountWaitMark;
                if (blockingDecision.CountWaitMark != blockingCountWaitMark)
                {
                    await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingCountWaitMetric, blockingCountWaitMark);
                }
            }
        }
        else if (!blockingDecision.Active && wasBlockingActive)                     /* :185 */
        {
            /* #2216: the incident is over, so its per-fingerprint counters are too — the next incident's
               total should start from 1 with a start time that says so. When this sweep OBSERVED (rows
               fetched), the observation above already recorded that: an empty window yields an empty state
               set, which the replace-the-set contract writes as a delete. Rows are null only when the gate
               is DISABLED — a fetch failure returns before reaching here — and turning the alert off should
               still drop the counters rather than leave them for the staleness horizon. */
            if (blockingRows is null)
            {
                await ClearOccurrencesAsync(key, BlockingWatermarkMetric);
            }

            if (_settings.BlockingEnabled)
            {
                await ClearAsync(new AlertResolution(
                    key, serverName, BlockingWatermarkMetric,
                    OpenEngineAlerts.BlockingClearedTitle,                                            /* :190 */
                    blockingUnread is null
                        ? BlockingPageRule.ClearedMessage(serverName, blockingThreshold, blockingWaitBarSeconds)  /* :191, #7083 */
                        : $"{serverName}: Blocking alert resolved - {blockingUnread}",
                    NotRechecked: blockingUnread is not null), suppressed, now, ct);
            }
        }
        else if (_settings.BlockingEnabled && blockingRows is not null
            && BlockingPageRule.IsHeldBack(effectiveBlockingCount, blockingThreshold, worstBlockingWaitMs, blockingWaitBarSeconds,
                wasBlockingActive, suppressed))
        {
            /* #7083 part 2: the count reached the bar and nothing pages (every wait under the 15 s floor, none at the one-event
               bar, no Blocking Detected incident open). Record one held row for the digest per cooldown, and only when the window holds a
               wait newer than the last held row's (one burst is one row, not one per cooldown for the hour it stays in the window). It stamps
               _lastBlockingHold, never _lastBlockingAlert, and records no escalation tier, so a real page right after goes out at once.
               A mute rule still wins: a muted server gets no digest line. */
            var holdMute = JudgeMute(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = BlockingWatermarkMetric });
            if (!holdMute.Muted
                && BlockingPageRule.TryHold(_lastBlockingHold, _lastBlockingHoldObservation, key, now, alertCooldown,
                    BlockingPageRule.NewestWaitStart(blockingEvents), effectiveBlockingCount, blockingThreshold,
                    worstBlockingWaitMs, blockingWaitBarSeconds, wasBlockingActive, suppressed))
            {
                var holdContext = AlertContextBuilders.BuildBlockingContext(
                    fingerprintServer, blockingRows, excludedDatabases, blockingOccurrences.Decorate);
                holdContext = AlertSampleAge.Stamp(holdContext, "blocked process", AlertSampleAge.Newest(blockingRows.Select(r => r.EventTime)), now);
                var chain = BlockingPageRule.LongestChain(blockingEvents.Select(e => (e.SessionScope, e.BlockedSpid, e.BlockingSpid)));
                var holdReason = BlockingPageRule.HoldReason(effectiveBlockingCount, worstBlockingWaitMs, chain);
                await FireAsync(new AlertOutcome(
                    key, serverName, "Blocking Detected",
                    effectiveBlockingCount.ToString(),
                    blockingThreshold.ToString(),
                    holdContext, AlertContextBuilders.ContextToDetailText(holdContext),
                    NumericCurrentValue: effectiveBlockingCount, NumericThresholdValue: blockingThreshold,
                    Muted: false, Hold: new AlertHold(holdReason), Severity: holdContext?.SeverityOverride,
                    ShortMessage: holdReason), ct);
            }
        }

        /* #1839 — the second, independent blocking gate, evaluated here so it can reuse THIS sweep's
           blocked-process rows for its content instead of refetching them. Deliberately downstream of
           the count gate's fetch-failure `return` above: when the store can't answer for blocked
           processes it can't answer for blocking snapshots either, and firing a wait alert with no
           incident content is worse than skipping the sweep (state untouched, same as every other
           check's failure shape). */
        await CheckBlockingWaitAsync(key, serverName, serverId, fingerprintServer, now, alertCooldown, suppressed, blockingRows, excludedDatabases, isAzureSqlDb, ct);
    }

    /* ---------------- blocking wait time (#1839) ---------------- */

    /// <summary>
    /// The total-blocked-wait gate: level-triggered on the sum of <c>wait_time_ms</c> in the latest blocking snapshot, with its
    /// own metric name, mute rules, history and cooldown, since a count cannot tell an hour's block from a second's. It sits
    /// under <see cref="IAlertEngineSettings.BlockingEnabled"/>, and at threshold 0 the adapter read never happens. #3653 A5:
    /// one snapshot at the multiplier fires at once, lower must hold (<see cref="BlockingWaitBreachSamples"/>).
    /// </summary>
    private async Task CheckBlockingWaitAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed,
        List<BlockedProcessAlertRow>? blockingRows, IReadOnlyList<string> excludedDatabases, bool isAzureSqlDb, CancellationToken ct)
    {
        int thresholdSeconds = Threshold(AlertThresholdKey.BlockingWaitSecondsThreshold, key);
        bool enabled = _settings.BlockingEnabled && thresholdSeconds > 0;

        if (!enabled)
        {
            /* Not an observation (the CPU arm's rule): switching blocking alerts off, or zeroing this
               threshold, is not the blocking clearing. The gate is left exactly as it stands — an open
               incident stays open and un-announced, a partial streak keeps its count — and re-enabling
               resumes from there. The pre-gate arm reached the same silence through its `!suppressed &&
               enabled` guard on the resolve, but forgot the incident while doing so; the persisted record
               does not. */
            return;
        }

        /* #7295: without the saved blocking wait persistence record this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, BlockingWaitSeedStep))
        {
            return;
        }

        /* Taken before the snapshot is read: a run that ends in between is then in the snapshot and not in the reads, never the reverse. */
        var readsBeforeSnapshot = _readAdapter.GetCollectorReads(key, BlockingWaitCollectors);
        var snapshotReads = isAzureSqlDb ? readsBeforeSnapshot[0] : null;
        CurrentBlockingWaitResult? current;
        var readClock = Stopwatch.StartNew();
        try
        {
            current = await _readAdapter.GetCurrentBlockingWaitAsync(key, ct);
            _checkFailures.Succeeded((key, "blocking wait time"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Log and skip for the sweep — state untouched, so a transient store error neither
               fires nor resolves (the same adaptation (2) shape as the count gate). */
            LogCheckFailure(key, "blocking wait time", ex, "Failed to check blocking wait time for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "blocking wait time", readClock.ElapsedMilliseconds);
            return;
        }

        if (current is null)
        {
            /* NO-DATA FREEZES THE GATE — never a breach, never a clear (#3653 A5, the tempdb arm's rule). A
               store with no blocking snapshot for this server at all is the shipped state of a server that
               has never blocked, and for one with an open incident it means the rows went away (a retention
               pass, a reset store) — an absence of evidence either way. The pre-gate arm read null as "not
               above" and would have announced a Cleared off it; resolving on absent evidence fabricates a
               recovery exactly as firing on it would fabricate an alert. Distinct from a STALE snapshot,
               which is evidence and is handled below. */
            return;
        }

        await DropRestoredCooldownIfUnsentAsync(key, BlockingWaitPersistenceMetric, OpenEngineAlerts.BlockingWaitClearedTitle, _lastBlockingWaitAlert, ct);
        if (!_lastBlockingWaitAlert.ContainsKey(key))
        {
            _blockingWaitAnnounced.TryRemove(key, out _);
        }

        long thresholdMs = (long)thresholdSeconds * 1000L;
        bool breaching = current.TotalWaitMs >= thresholdMs;

        /* On Azure SQL Database one run can miss the database that was blocked, so a quiet snapshot clears only after each database of the
           last snapshots over the bar was read again (#13667). On every other engine one run reads the whole server. */
        string? unread = null;
        bool judgedByDatabase = false;
        if ((!current.SnapshotIsFresh || !breaching)
            && _blockingWaitPersistence.TryGetValue(key, out var openRecord) && openRecord.State.Firing
            && _openEventSources.GetValueOrDefault((key, BlockingWaitPersistenceMetric), []).Any(s => isAzureSqlDb || !s.Unknown))
        {
            var clear = JudgeEventClear(key, BlockingWaitPersistenceMetric, BlockingWaitCollectors, now, "blocked wait",
                s => isAzureSqlDb || !s.Unknown, sources => sources.Any(s => s.WorstWaitMs >= thresholdMs), isAzureSqlDb,
                reads: snapshotReads is null ? null : [snapshotReads]);
            if (clear.StaysOpen)
            {
                return;
            }

            unread = clear.Reason;
            judgedByDatabase = true;
        }

        if ((!current.SnapshotIsFresh || !breaching) && BlockingWaitStreakWaits(key, snapshotReads, snapshot: null, now))
        {
            return;
        }

        /* The snapshot collector writes rows only while something is blocked, so a snapshot older than three cycles ends the blocking once
           a later run found nothing to store (#13784). It has no sample time of its own, so it is observed with none, and only for a
           partial streak or an open incident: a server that never breached has nothing to clear. */
        if (!current.SnapshotIsFresh)
        {
            if (!_blockingWaitPersistence.TryGetValue(key, out var stalePrior)
                || (!stalePrior.State.Firing && stalePrior.State.ConsecutiveBreaches == 0))
            {
                return;
            }

            /* The clear is due from the moment the snapshot went stale, which needs no state of its own across a restart. */
            if (!judgedByDatabase && stalePrior.State.Firing && breaching)
            {
                var verdict = EventAlertStanding.Judge(
                    [new AlertEventSource([], current.BlockedSessionCount, current.SnapshotTime, current.SnapshotTime)],
                    _readAdapter.GetCollectorReads(key, BlockingWaitCollectors),
                    current.SnapshotTime + CurrentBlockingWaitResult.MaxSnapshotAge(current.CadenceMinutes ?? 1), now, "blocked wait");
                if (verdict.StaysOpen)
                {
                    return;
                }

                unread = verdict.Reason;
            }

            var (staleOutcome, _) = await ObservePersistenceAsync(
                _blockingWaitPersistence, BlockingWaitPersistenceMetric, key, sampleUtc: null, breaching: false,
                BlockingWaitBreachSamples, BlockingWaitClearSamples);

            if (staleOutcome == PersistenceOutcome.Resolve)
            {
                await ResolveAsync();
            }

            return;
        }

        bool singleSnapshot = breaching && current.TotalWaitMs >= thresholdMs * BlockingWaitSingleSnapshotMultiplier;

        /* CONSECUTIVE MEANS ADJACENT. A breaching snapshot that lands more than BlockingWaitEpisodeGapFactor
           cadences after the last one this gate counted had at least one quiet collection between them — a
           cycle in which the collector found nothing to write — so it starts a NEW episode and the partial
           streak restarts at this sample. Only a streak that has not fired is restarted: an OPEN incident
           holds across a short gap exactly as the level-triggered arm always held it (its clears are a fresh
           sub-bar snapshot or a stale one, above), so a sustained event with one quiet minute inside it is
           still one incident. Reset in place rather than through the gate because the gate has no "start
           over" primitive and adding one for a rule only this collector's row shape needs would be the
           general mechanism bending to one arm. The record's LastObservedSampleUtc is kept so the freshness
           rule below still sees THIS snapshot as new. A host that supplies no cadence never restarts, and
           the streak degrades to "breaching snapshots inside the freshness window" — stated, not silent. */
        if (breaching
            && current.CadenceMinutes is int cadenceMinutes && cadenceMinutes > 0
            && _blockingWaitPersistence.TryGetValue(key, out var priorRecord)
            && !priorRecord.State.Firing
            && priorRecord.State.ConsecutiveBreaches > 0
            && priorRecord.LastObservedSampleUtc is DateTime lastCounted
            && current.SnapshotTime - lastCounted > TimeSpan.FromMinutes(cadenceMinutes * BlockingWaitEpisodeGapFactor)
            && !BlockingWaitStreakWaits(key, snapshotReads, current.SnapshotTime, current.SnapshotTime))
        {
            _blockingWaitPersistence[key] = new AlertPersistenceRecord(PersistenceState.Initial, priorRecord.LastObservedSampleUtc);
        }

        /* THE DISJUNCTION, through one gate: the bar handed to the gate is ONE sample when this snapshot alone
           is at or above the single-snapshot multiple and BlockingWaitBreachSamples otherwise. A one-sample bar
           fires on the first fresh breaching observation and opens the incident on the same record the
           consecutive arm would have opened it on, so the clear that follows is the same clear — the
           "still RECORDS the observation" half of the ruling. The gate caps the running breach count at the
           bar it was handed, so a 3× fire leaves ConsecutiveBreaches at 1 in the persisted row; the count is
           the gate's working memory and nothing renders it, and the Firing bit is what a restart reads. */
        var (outcome, incidentOpen) = await ObservePersistenceAsync(
            _blockingWaitPersistence, BlockingWaitPersistenceMetric, key, current.SnapshotTime, breaching,
            singleSnapshot ? 1 : BlockingWaitBreachSamples, BlockingWaitClearSamples);
        if (breaching && isAzureSqlDb)
        {
            await RememberBlockedDatabasesAsync(key, current, snapshotReads, incidentOpen);
        }

        if (incidentOpen && breaching)
        {
            if (current.BlockedDatabases.Count > 0)
            {
                /* The run's reads carry the snapshot's own time, so that time is the one a later read must pass. */
                EventAlertStands(key, BlockingWaitPersistenceMetric, current.BlockedDatabases.Select(d => new AlertEventSource(
                    [d], current.BlockedSessionCount, current.SnapshotTime, current.SnapshotTime, WorstWaitMs: current.TotalWaitMs)), now);
            }

            /* A later run that found nothing to store means the blocking is over, so an announced incident is not repeated (#14416). */
            var repeatsEndedBlocking = _blockingWaitAnnounced.ContainsKey(key)
                && BlockingEndedAfter(current, readsBeforeSnapshot, isAzureSqlDb);
            if (!suppressed && !repeatsEndedBlocking && CooldownElapsed(_lastBlockingWaitAlert, key, now, alertCooldown))
            {
                var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = BlockingWaitPersistenceMetric };
                muteCtx.Events = AlertContextBuilders.BlockingMuteEvents(blockingRows, excludedDatabases);
                var mute = JudgeMute(muteCtx);
                _lastBlockingWaitAlert[key] = now;                                  /* stamped even when muted */

                /* Same incident content the count gate ships, built from the rows this sweep already
                   fetched — an operator who gets this alert gets today's Blocking Detected detail. The gate
                   item is PREPENDED so the first thing a reader of the card or of get_alert_history's
                   context_json sees is which arm admitted this delivery and the numbers it was judged on;
                   the blocked-process rows may be absent (a DMV-only episode has no report), and the item
                   exists regardless, so the context is never null on a fire from this arm. */
                var blockingContext = AlertContextBuilders.BuildBlockingContext(fingerprintServer, blockingRows, excludedDatabases)
                    ?? new AlertContext();
                blockingContext.Details.Insert(0, AlertContextBuilders.BuildBlockingWaitGateItem(
                    current, thresholdSeconds, singleSnapshot ? BlockingWaitFiredBySingleSnapshot : BlockingWaitFiredByConsecutive));
                AlertSampleAge.Stamp(blockingContext, "blocking wait", current.SnapshotTime, now);
                var detailText = AlertContextBuilders.ContextToDetailText(blockingContext);

                /* REAL numerics (#1830): the display text is prose ("745s across 3 blocked sessions"),
                   which no history-store parser could turn back into a number — the value has to travel
                   as a number or every history row lands at 0, which is the defect #1830 just fixed. */
                double totalWaitSeconds = current.TotalWaitSeconds;
                var delivery = await FireAsync(new AlertOutcome(
                    key, serverName, BlockingWaitPersistenceMetric,
                    $"{totalWaitSeconds:F0}s across {current.BlockedSessionCount} blocked {(current.BlockedSessionCount == 1 ? "session" : "sessions")}",
                    $"{thresholdSeconds}s",
                    blockingContext, detailText,
                    NumericCurrentValue: totalWaitSeconds, NumericThresholdValue: thresholdSeconds,
                    Muted: mute.Muted, Hold: mute.Hold, Severity: blockingContext.SeverityOverride,
                    ShortMessage: $"{totalWaitSeconds:F0}s total blocked wait across {current.BlockedSessionCount} {(current.BlockedSessionCount == 1 ? "session" : "sessions")} (threshold: {thresholdSeconds}s)"), ct);
                if (!AfterFire(BlockingWaitPersistenceMetric, _lastBlockingWaitAlert, key, now, alertCooldown, delivery)
                    && !FailedSendBackoff.HeldByCooldown(delivery))
                {
                    _blockingWaitAnnounced[key] = true;
                }
            }
        }
        else if (outcome == PersistenceOutcome.Resolve)
        {
            /* The falling edge, from the gate: produced exactly once, on the first fresh snapshot under the
               bar while an incident is open (BlockingWaitClearSamples). `enabled` is true here by
               construction (the disabled arm returned above). */
            await ResolveAsync();
        }

        async Task ResolveAsync()
        {
            ForgetEventAlert(key, BlockingWaitPersistenceMetric);
            _blockingWaitAnnounced.TryRemove(key, out _);
            await ClearAsync(new AlertResolution(
                key, serverName, BlockingWaitPersistenceMetric,
                OpenEngineAlerts.BlockingWaitClearedTitle,
                unread is null
                    ? $"{serverName}: Total blocked wait back under {thresholdSeconds}s"
                    : $"{serverName}: Blocking Wait Time alert resolved - {unread}",
                NotRechecked: unread is not null), suppressed, now, ct);
        }
    }

    /* ---------------- deadlocks (Lite AlertEngine.cs:196-271) ---------------- */

    private async Task CheckDeadlocksAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed,
        IReadOnlyList<string> excludedDatabases, CancellationToken ct)
    {
        /* #7295: same skip as CheckBlockingAsync. */
        if (!_countWatermarksSeeded.ContainsKey(key))
        {
            return;
        }

        List<DeadlockAlertRow>? deadlockRows = null;
        int deadlockThreshold = Threshold(AlertThresholdKey.DeadlockCountThreshold, key);
        int effectiveDeadlockCount = 0;

        if (_settings.DeadlockEnabled)
        {
            var readClock = Stopwatch.StartNew();
            try
            {
                /* ONE fetch serves the rolling count, the excluded-database recount (:198-211),
                   and the fired alert's context (:249) — class remarks adaptation (1). */
                deadlockRows = await _readAdapter.GetRecentDeadlocksAsync(key, hoursBack: RollingCountWindowHours, ct);

                /* #7086: a deadlock whose VICTIM is the monitor's own session (its collectors connect as the Darling or
                   Lite application name) is stored and shown but is not the operator's to act on. It leaves the
                   count, the rollup, the occurrence tally and the card. A deadlock where a user session was the
                   victim stays in, even with a monitor session in the graph: the monitor cost the operator work. */
                deadlockRows = deadlockRows
                    .Where(r => !r.IsMonitorVictim)
                    .ToList();
                effectiveDeadlockCount = deadlockRows.Count;

                /* :198-205 — recount excluding deadlocks whose processes ALL ran in excluded
                   databases (graph-XML parse via the shared IsDeadlockExcluded). Below the threshold only an open
                   alert needs the number, for its Cleared text, so the parse is skipped without one. */
                if (excludedDatabases.Count > 0
                    && (effectiveDeadlockCount >= deadlockThreshold || _activeDeadlockAlert.GetValueOrDefault(key)))
                {
                    effectiveDeadlockCount = deadlockRows
                        .Count(r => !AlertContextBuilders.IsDeadlockExcluded(r, excludedDatabases));
                }
                _checkFailures.Succeeded((key, "deadlocks"));
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                /* :207-210 shape — log and skip (class remarks adaptation (2)). */
                LogCheckFailure(key, "deadlocks", ex, "Failed to check deadlocks for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "deadlocks", readClock.ElapsedMilliseconds);
                return;
            }
        }

        /* #6005: the daily rollup of per-graph signatures, written on every sweep that read the window (not only a fire), so
           the counts the agent gate and the digest read are the day's. A failure is the sink's own to absorb. */
        /* #12630: the count takes every row. The rollup, the incidents and the card take the newest, which kept their graph. */
        var deadlockGraphRows = deadlockRows?.Where(r => !r.GraphDropped).ToList();

        if (deadlockGraphRows is not null && _deadlockRollup is not null)
        {
            try
            {
                var counted = excludedDatabases.Count == 0
                    ? deadlockGraphRows
                    : deadlockGraphRows.Where(r => !AlertContextBuilders.IsDeadlockExcluded(r, excludedDatabases)).ToList();
                await _deadlockRollup.RecordAsync(key, counted, now, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("The deadlock rollup failed for {Server}: {Message}", serverName, ex.Message);
            }
        }

        /* Edge-trigger the rolling 1-hour count (#1091) — :213-227. */
        int savedDeadlockWatermark = _lastAlertedDeadlockCount.TryGetValue(key, out var ladc) ? ladc : 0; /* :216 */
        /* #13784: events that arrive while a clear waits are a new episode. The run that brought them has read past the old ones.
           A lower threshold can put the old ones over the bar again, and they are not new. */
        bool deadlockNewEpisode = _settings.DeadlockEnabled
            && (_unpagedEpisode.ContainsKey((key, DeadlockWatermarkMetric))
                || (_eventClearDueSince.ContainsKey((key, DeadlockWatermarkMetric))
                    && HasNewEvents(key, DeadlockWatermarkMetric, deadlockRows!
                        .Where(r => excludedDatabases.Count == 0 || !AlertContextBuilders.IsDeadlockExcluded(r, excludedDatabases))
                        .Select(r => r.NewestSampleUtc))));
        int deadlockWatermark = deadlockNewEpisode ? 0 : savedDeadlockWatermark;
        /* Without a page in this episode, a tier in memory or from the history belongs to an earlier one. */
        if (savedDeadlockWatermark == 0 || (deadlockNewEpisode && effectiveDeadlockCount >= deadlockThreshold))
        {
            _deadlockEscalation.Close(key);
        }

        /* #5715: graded BEFORE the gate (GradeDeadlockFire is pure) and that one value is the fire's tier, so the
           escalation test and the card cannot disagree. A Warning incident now graded Critical is a fire past the
           cooldown. The gate's own new-event test stays: a Critical rate is a higher count than the Warning's, so
           the watermark the Warning fire left is below it. */
        var deadlockTier = GradeDeadlockFire(effectiveDeadlockCount, _settings.DeadlockRateThresholds);
        var deadlockEscalation = _settings.DeadlockEnabled && _deadlockEscalation.IsEscalation(key, deadlockTier);
        bool deadlockCooldownElapsed = EscalationOpensGate(DeadlockWatermarkMetric, key, deadlockEscalation, _lastDeadlockAlert, now, alertCooldown); /* :217 */
        var deadlockDecision = _settings.DeadlockEnabled
            ? RollingCountAlertGate.Evaluate(effectiveDeadlockCount, deadlockThreshold, deadlockWatermark, deadlockCooldownElapsed, suppressed)
            : new RollingCountAlertGate.Decision(false, false, 0);                  /* :218-220 */
        /* #7086: one page per episode. A watermark above zero means this episode already took its page (the gate
           moves it only on a fire and resets it to zero when the count falls below the threshold, the "Cleared"
           below), so a further count increase inside the episode is not a page. A tier escalation still is. The
           watermark follows the count so the rise is consumed. */
        if (deadlockDecision.Fire && deadlockWatermark > 0 && !deadlockEscalation)
        {
            deadlockDecision = deadlockDecision with { Fire = false, Watermark = effectiveDeadlockCount };
        }
        string? deadlockUnread = null;
        if (deadlockDecision.Active)
        {
            if (deadlockNewEpisode && !deadlockDecision.Fire)
            {
                deadlockDecision = deadlockDecision with { Watermark = Math.Min(savedDeadlockWatermark, effectiveDeadlockCount) };
                _unpagedEpisode[(key, DeadlockWatermarkMetric)] = true;
            }
            else
            {
                _unpagedEpisode.TryRemove((key, DeadlockWatermarkMetric), out _);
            }

            var deadlocksCountedAt = _utcNow();
            EventAlertStands(key, DeadlockWatermarkMetric, deadlockRows!
                .Where(r => excludedDatabases.Count == 0 || !AlertContextBuilders.IsDeadlockExcluded(r, excludedDatabases))
                .Select(r => (Row: r, Databases: r.Databases.Distinct(StringComparer.OrdinalIgnoreCase).OrderBy(d => d, StringComparer.OrdinalIgnoreCase).ToList()))
                .GroupBy(d => string.Join('\u001f', d.Databases), StringComparer.OrdinalIgnoreCase)
                .Select(g => new AlertEventSource(g.First().Databases, g.Count(), g.Max(d => d.Row.NewestSampleUtc ?? DateTime.MinValue), deadlocksCountedAt)), now);
        }
        else
        {
            if (_settings.DeadlockEnabled && _activeDeadlockAlert.GetValueOrDefault(key))
            {
                var clear = JudgeEventClear(key, DeadlockWatermarkMetric, DeadlockCollectors, now, "deadlocks",
                    s => !s.IsIn(excludedDatabases), sources => EventAlertStanding.ReachesBar(sources, deadlockThreshold), excludedDatabases: excludedDatabases);
                if (clear.StaysOpen)
                {
                    /* The alert keeps its watermark, tier and occurrence counts. */
                    await SaveClearWaitingAsync(key, DeadlockWatermarkMetric, DeadlockClearWaitingMetric);
                    return;
                }

                deadlockUnread = clear.Reason;
            }

            ForgetEventAlert(key, DeadlockWatermarkMetric);
            _unpagedEpisode.TryRemove((key, DeadlockWatermarkMetric), out _);
        }

        _lastAlertedDeadlockCount[key] = deadlockDecision.Watermark;                /* :221 */
        if (deadlockDecision.Watermark != savedDeadlockWatermark)                        /* :224 — persist on change (#1145) */
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, DeadlockWatermarkMetric, deadlockDecision.Watermark); /* :226 */
        }

        await SaveClearWaitingAsync(key, DeadlockWatermarkMetric, DeadlockClearWaitingMetric);
        bool wasDeadlockActive = _activeDeadlockAlert.TryGetValue(key, out var wasDeadlock) && wasDeadlock; /* :229 */
        _activeDeadlockAlert[key] = deadlockDecision.Active;                        /* :230 */
        if (!deadlockDecision.Active)
        {
            /* #5715: the window emptied (or the alert was switched off): the incident is over, announced or not. */
            _deadlockEscalation.Close(key);
        }

        /* #2216: observe every sweep — see the blocking twin above for why this cannot sit inside Fire. */
        var deadlockOccurrences = default(OccurrenceTotals);
        if (deadlockRows is not null)
        {
            deadlockOccurrences = await ObserveOccurrencesAsync(
                key, DeadlockWatermarkMetric,
                AlertContextBuilders.DeadlockIncidents(fingerprintServer, deadlockGraphRows!, excludedDatabases),
                now);
        }

        if (deadlockDecision.Fire)                                                  /* :232 */
        {
            var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = DeadlockWatermarkMetric }; /* :234 */
            muteCtx.Events = AlertContextBuilders.DeadlockMuteEvents(deadlockGraphRows, excludedDatabases);
            var mute = JudgeMute(muteCtx);                                  /* :235 */
            _lastDeadlockAlert[key] = now;                                          /* :236 */
            var priorDeadlockTier = _deadlockEscalation.Highest(key);
            _deadlockEscalation.Record(key, deadlockTier);

            /* :249-250 — context from this sweep's fetch. */
            var deadlockContext = AlertContextBuilders.BuildDeadlockContext(
                fingerprintServer, deadlockGraphRows, excludedDatabases, deadlockOccurrences.Decorate);

            /* #3653 (A8e): GRADE the fire the gate already decided on. Until now this alert carried no tier,
               so every row rendered by NAME — red for one deadlock and red for a hundred — while the fleet
               card beside it banded the same hour Healthy / Warning / Critical on the measured rate tiers
               (#3368: 5/hr is the 99.94th percentile of 14,448 measured server-hours; 20/hr sits inside the
               empty interval between the routine mode's ceiling of 15 and the smallest storm's 90). One
               instrument, both surfaces: the same classifier, the same window the count was taken over
               (RollingCountWindowHours — one hour, so count and rate are one number here and the band's
               one-hour minimum window is met by construction), the same store-tunable pair. The COUNT knob
               still decides WHETHER it fires; the rate tiers decide only how it is coloured, so an operator
               with a count threshold of 1 keeps every fire and a run of 25 in an hour finally reads as the
               storm it is. Warning is the floor rather than the band's Healthy: a fire the operator asked
               for is never rendered as nothing. The tier rides on the context (the #3635 row projection the
               grids and get_alert_history read) AND on the outcome (Lite's deliverer does not fold the
               outcome's severity into the context; Darling's does — setting both makes the two SKUs agree
               by construction, the Poison Wait precedent). */
            deadlockContext ??= new AlertContext();
            deadlockContext.SeverityOverride = deadlockTier;
            deadlockContext.EscalationBypassesCooldown = deadlockEscalation;
            AlertSampleAge.Stamp(deadlockContext, "deadlock", AlertSampleAge.Newest(deadlockRows!.Select(r => r.NewestSampleUtc)), now);
            var detailText = AlertContextBuilders.ContextToDetailText(deadlockContext);

            /* :252-260 — ShortMessage = the toast body of :244. Numerics carried explicitly (#1830):
               the count text happens to parse today, but the stored value must not depend on parse luck. */
            var delivery = await FireAsync(new AlertOutcome(
                key, serverName, DeadlockWatermarkMetric,
                effectiveDeadlockCount.ToString(),
                deadlockThreshold.ToString(),
                deadlockContext, detailText,
                NumericCurrentValue: effectiveDeadlockCount, NumericThresholdValue: deadlockThreshold,
                Muted: mute.Muted, Hold: mute.Hold, Severity: deadlockContext.SeverityOverride,
                ShortMessage: $"{effectiveDeadlockCount} {(effectiveDeadlockCount == 1 ? "deadlock" : "deadlocks")} in the last hour"), ct);
            AfterFire(DeadlockWatermarkMetric, _lastDeadlockAlert, key, now, alertCooldown, delivery);

            /* #4752: the blocking twin above explains it — the watermark moved to this count, and was saved,
               before delivery, so a fire whose every channel failed goes back to the decayed pre-fire value
               and the retry sweep fires again at the same count. */
            if (EveryChannelFailed(delivery))
            {
                /* #5715: the tier goes back with the watermark, so the retry is still the escalation. */
                _deadlockEscalation.Restore(key, priorDeadlockTier);
                var unannouncedWatermark = Math.Min(savedDeadlockWatermark, effectiveDeadlockCount);
                _lastAlertedDeadlockCount[key] = unannouncedWatermark;
                await _stateStore.SaveEdgeTriggerWatermarkAsync(key, DeadlockWatermarkMetric, unannouncedWatermark);
                if (deadlockNewEpisode)
                {
                    _unpagedEpisode[(key, DeadlockWatermarkMetric)] = true;
                    await SaveClearWaitingAsync(key, DeadlockWatermarkMetric, DeadlockClearWaitingMetric);
                }
            }
        }
        else if (!deadlockDecision.Active && wasDeadlockActive)                     /* :262 */
        {
            /* #2216: the falling edge — see the blocking twin above for why this is only the disabled-gate
               case; an observed empty window already cleared itself. */
            if (deadlockRows is null)
            {
                await ClearOccurrencesAsync(key, DeadlockWatermarkMetric);
            }

            if (_settings.DeadlockEnabled)
            {
                await ClearAsync(new AlertResolution(
                    key, serverName, DeadlockWatermarkMetric,
                    EscalationSeed.DeadlocksClearedTitle,                                            /* :267 */
                    deadlockUnread is null
                        ? DeadlocksClearedText(serverName, effectiveDeadlockCount, deadlockThreshold)
                        : $"{serverName}: Deadlock alert resolved - {deadlockUnread}",
                    NotRechecked: deadlockUnread is not null), suppressed, now, ct);
            }
        }
    }

    /* ---------------- poison waits (Lite AlertEngine.cs:273-339; reshaped by #3539 A4) ---------------- */

    /// <summary>
    /// The SQL Server Poison Wait alert (#3539 A4): collector deltas summed over <see cref="PoisonWaitEvaluator.WindowMinutes"/>
    /// per poison wait type. One alert per server, severity and mute key the worst type's.
    ///
    /// <para>A standing alert clears when the window holds a poison-type row and none is over the bar, so up to a window late.
    /// An empty read means the collector is not delivering, so the alert holds (#3282).</para>
    /// </summary>
    private async Task CheckPoisonWaitsAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.PoisonWaitEnabled)                                           /* :274 */
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var accumulated = await _readAdapter.GetPoisonWaitAccumulationAsync(key, PoisonWaitEvaluator.WindowMinutes, ct);
            readClock.Restart();

            var findings = PoisonWaitEvaluator.EvaluateSqlServer(accumulated);

            var stateKnown = _activePoisonWaitAlert.ContainsKey(key);
            if (accumulated.Count > 0 && !stateKnown)
            {
                stateKnown = await TakeOverPoisonWaitAlertAsync(key, over: findings.Count > 0, ct);
                readClock.Restart();
            }

            if (findings.Count > 0)
            {
                /* An unread history is asked again on the next check, unless this one sends. */
                if (stateKnown)
                {
                    _activePoisonWaitAlert[key] = true;                             /* :282 */
                }

                /* The read adapter's window can hand back the SAME newest row across multiple sweeps when
                   the collector lags the cooldown — see the field's own doc comment. Only a collection_time
                   newer than the one last fired on counts as a fresh observation; a cooldown-elapsed re-ask
                   against an unrefreshed window must wait for the NEXT collector row rather than re-fire on
                   a sum it already reported. Taken over the FIRING types only, as before: a quiet type's
                   newer row is not a new observation of the type that is over the bar. */
                var newestCollectionTime = findings.Max(f => f.NewestCollectionTime);
                bool hadCollection = _lastPoisonWaitCollectionTime.TryGetValue(key, out var lastCollectionTime);
                bool hasFreshCollection = !hadCollection || newestCollectionTime > lastCollectionTime;

                /* #5715: the worst finding's tier (findings[0], worst-first from the evaluator) is read before the gate and is
                   the fire's tier. A Warning incident now graded Critical is delivered past the cooldown; the fresh-collection
                   guard still applies, so the escalation rests on a reading newer than the one the Warning went out on. */
                var worst = findings[0];                                            /* :285 — worst-first from the evaluator */
                var escalation = _poisonWaitEscalation.IsEscalation(key, worst.Severity);

                if (!suppressed && hasFreshCollection && EscalationOpensGate("Poison Wait", key, escalation, _lastPoisonWaitAlert, now, alertCooldown)) /* :283 */
                {
                    var allWaitNames = string.Join(", ", findings.ConvertAll(f => f.CurrentValueClause)); /* :286 */

                    /* :288-293 — mute keys on the worst (highest severity, then most accumulated wait)
                       firing wait type; same documented limitation as Lite. */
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Poison Wait", WaitType = worst.WaitType };
                    muteCtx.Events = findings.ConvertAll(f => new AlertMuteEvent(WaitType: f.WaitType)); /* #12626 */
                    var mute = JudgeMute(muteCtx);
                    _lastPoisonWaitAlert[key] = now;                                /* :294 */
                    _lastPoisonWaitCollectionTime[key] = newestCollectionTime;
                    _activePoisonWaitAlert[key] = true;
                    var priorTier = _poisonWaitEscalation.Highest(key);
                    _poisonWaitEscalation.Record(key, worst.Severity);

                    /* One detail item per firing type, no incidents — the shape IncidentDeliveryFilter
                       documents for this metric (metric-level cooldown fallback). The severity rides on the
                       context's override as well as the outcome, because the channel builders read the
                       context (the #1136 low-disk grading path) while Darling's deliverer folds the outcome's
                       in only when the context has none (#2090); setting both makes the two agree by
                       construction on both SKUs. */
                    /* #4223: the worst-graded wait type as structured data, the same value the mute
                       context above already keys on — an alert-notebook reader can branch on it without
                       parsing the detail heading or the prose. */
                    var poisonContext = new AlertContext { SeverityOverride = worst.Severity, WaitType = worst.WaitType, EscalationBypassesCooldown = escalation };
                    AlertSampleAge.Stamp(poisonContext, "wait stats", newestCollectionTime, now);
                    foreach (var finding in findings)
                    {
                        poisonContext.Details.Add(new AlertDetailItem
                        {
                            Heading = finding.WaitType,
                            Fields = new()
                            {
                                ("Accumulated wait", string.Create(CultureInfo.InvariantCulture,
                                    $"{finding.AccumulatedSeconds:N0} s over the last {PoisonWaitEvaluator.WindowMinutes} min")),
                                ("Avg tasks stuck", string.Create(CultureInfo.InvariantCulture, $"{finding.AvgWaiters:N2}")),
                                ("Waits completed", string.Create(CultureInfo.InvariantCulture, $"{finding.AccumulatedWaits:N0}")),
                                ("Severity", finding.Severity == AlertSeverityLevel.Critical ? "CRITICAL" : "WARNING"),
                                ("Remedy", PoisonWaitEvaluator.SqlServerRemedyFor(finding.WaitType)),
                            }
                        });
                    }
                    var detailText = AlertContextBuilders.ContextToDetailText(poisonContext);   /* :308 */

                    /* :310-320. ShortMessage = the toast body of :302. Numerics are the worst type's
                       accumulated milliseconds against the bar it crossed, also in milliseconds — the unit
                       the history formatter already renders this metric in, and the PostgreSQL twin's
                       exact numeric pair. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Poison Wait",
                        allWaitNames,
                        worst.ThresholdValue,
                        poisonContext, detailText,
                        NumericCurrentValue: worst.AccumulatedWaitMs,
                        NumericThresholdValue: worst.NumericThresholdValue,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: worst.Severity,
                        ShortMessage: worst.ShortMessage), ct);
                    AfterFire("Poison Wait", _lastPoisonWaitAlert, key, now, alertCooldown, delivery);

                    /* #4752: the retry must see this collection as fresh. The one that an earlier fire reported stays
                       reported, because the type that failed to send can fall under the bar before the retry. */
                    if (EveryChannelFailed(delivery))
                    {
                        if (hadCollection)
                        {
                            _lastPoisonWaitCollectionTime[key] = lastCollectionTime;
                        }
                        else
                        {
                            _lastPoisonWaitCollectionTime.TryRemove(key, out _);
                        }

                        _poisonWaitEscalation.Restore(key, priorTier);
                    }
                    readClock.Restart();
                }
            }
            else if (accumulated.Count > 0                                          /* observed AND quiet — see the doc comment */
                && _activePoisonWaitAlert.TryGetValue(key, out var wasPoisonWait) && wasPoisonWait) /* :323 */
            {
                _activePoisonWaitAlert[key] = false;                                /* :325 */
                _poisonWaitEscalation.Close(key);                                   /* #5715 */
                await ClearAsync(new AlertResolution(
                    key, serverName, "Poison Wait",
                    EscalationSeed.PoisonWaitsClearedTitle,                                     /* :329 */
                    string.Create(CultureInfo.InvariantCulture,
                        $"{serverName}: Poison wait accumulated over the last {PoisonWaitEvaluator.WindowMinutes} minutes back below threshold")), suppressed, now, ct); /* :330 */
                readClock.Restart();
            }
            _checkFailures.Succeeded((key, "poison waits"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "poison waits", ex, "Failed to check poison waits for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :337 */
            _readFailures?.RecordReadFailure(key, "poison waits", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// The first check with rows of this process takes an open alert from the history, with its cooldown and its reported
    /// collection. False: the read failed. <see cref="EnsureEscalationSeededAsync"/> restores the tier.
    /// </summary>
    private async Task<bool> TakeOverPoisonWaitAlertAsync(string key, bool over, CancellationToken ct)
    {
        const string metric = "Poison Wait";
        var read = true;
        AlertHistoryFire? standing = null;
        if (!EndedBeforeThisSweep(key, metric))
        {
            (read, standing) = await ReadStandingFireAsync(key, metric, EscalationSeed.PoisonWaitsClearedTitle, ct);
            if (standing is not null)
            {
                _lastPoisonWaitAlert[key] = standing.FireAtUtc;
                /* A collection can be stored after the alert read its rows and still be older than the send. */
                _lastPoisonWaitCollectionTime[key] =
                    AlertContextSerializer.TryReadNewestSample(standing.ContextJson)?.InstantUtc ?? standing.FireAtUtc;
            }

            /* A failed send that Lite showed as a toast is not a standing fire, but its end is still news. */
            if (read && standing is null && !over && _openFireReader is not null)
            {
                var reached = await ReadStandingAsync(key, metric, EscalationSeed.PoisonWaitsClearedTitle, ct, countMuted: false, onlyReached: true);
                (read, standing) = (reached is not null, reached?.NewestOpen());
            }
        }

        if (read)
        {
            _activePoisonWaitAlert[key] = over || standing is not null;
        }

        return read;
    }
}
