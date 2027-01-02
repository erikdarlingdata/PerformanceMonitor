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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The collection and server-health self-alerts: Collection Stopped, Capture Down, the SQL Server Agent alerts, database protection, identity capacity, the connect edge, and Availability Group health (#12489).
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /// <summary>#2107: the staleness window the sweep actually uses — store-backed, clamped on
    /// read; <see cref="StaleWindow"/> remains only as the shipped default.</summary>
    private TimeSpan SettingsStaleWindow => TimeSpan.FromMinutes(_settings.CollectionStaleMinutes);

    /// <summary>
    /// Pure collection-stopped decision from the three store signals (no I/O). A NEVER-succeeded server
    /// (<paramref name="lastSuccessUtc"/> null) is not flagged by the staleness backstop, since the connection-lost alert
    /// covers it. The consecutive-failure path still flags one that ran and failed N times.
    /// </summary>
    internal static bool IsCollectionStopped(
        DateTime? lastSuccessUtc, int recentRunCount, int recentSuccessCount, DateTime nowUtc, out string reason)
        => IsCollectionStopped(lastSuccessUtc, recentRunCount, recentSuccessCount, nowUtc, StaleWindow, ConsecutiveFailureThreshold, out reason);

    /// <summary>#2107: the configurable form — the sweep passes the store-backed window and
    /// threshold; the constant overload keeps the shipped defaults for the tests pinning them.</summary>
    internal static bool IsCollectionStopped(
        DateTime? lastSuccessUtc, int recentRunCount, int recentSuccessCount, DateTime nowUtc,
        TimeSpan staleWindow, int consecutiveFailureThreshold, out string reason,
        DateTime? reportedLastSuccessUtc = null)
    {
        /* Fast path: the most-recent N runs all failed. */
        if (recentRunCount >= consecutiveFailureThreshold && recentSuccessCount == 0)
        {
            reason = $"The last {recentRunCount.ToString(CultureInfo.InvariantCulture)} collector runs all failed. No data is landing.";
            return true;
        }

        /* Backstop: a server that HAS collected before but hasn't succeeded within the staleness window. */
        if (lastSuccessUtc.HasValue && nowUtc - lastSuccessUtc.Value >= staleWindow)
        {
            /* The firing basis (lastSuccessUtc) may be the service's watch start rather than the store's last
               success (#4757); the TEXT counts from the store's own last success when the caller has one, so a
               restart does not reset "how long" to zero for a server that has been dark for days (#5489). */
            var silent = nowUtc - (reportedLastSuccessUtc ?? lastSuccessUtc.Value);
            reason = $"No successful collection in {FormatSilence(silent)}. The collectors are failing or the server is unreachable.";
            return true;
        }

        reason = "";
        return false;
    }

    /// <summary>
    /// How long a server has gone without a successful collection, as the Collection Stopped text says it: minutes up to two
    /// hours, whole hours up to two days, then days plus leftover hours ("12 days 3 hours").
    /// </summary>
    internal static string FormatSilence(TimeSpan silent)
    {
        if (silent < TimeSpan.Zero)
        {
            silent = TimeSpan.Zero;
        }

        static string Unit(long n, string one) =>
            n.ToString(CultureInfo.InvariantCulture) + " " + one + (n == 1 ? "" : "s");

        if (silent < TimeSpan.FromHours(2))
        {
            return Unit((long)silent.TotalMinutes, "minute");
        }

        if (silent < TimeSpan.FromDays(2))
        {
            return Unit((long)silent.TotalHours, "hour");
        }

        var days = (long)silent.TotalDays;
        var hours = silent.Hours;
        return hours == 0 ? Unit(days, "day") : Unit(days, "day") + " " + Unit(hours, "hour");
    }

    /// <summary>
    /// The collection-stopped decision with a staleness basis the service's own downtime cannot spoil (#4757): the later
    /// of the last success and when the service began watching. A never-succeeded server stays null. The
    /// consecutive-failure arm stays off (<see cref="int.MaxValue"/>) until the first successful connect.
    /// </summary>
    internal bool JudgeCollectionStopped(
        int serverId, DateTime? lastSuccessUtc, int recentRunCount, int recentSuccessCount, out string reason)
    {
        var key = Key(serverId);
        var now = _utcNow();
        var watchStart = WatchStartFor(key, now);

        var staleBasis = lastSuccessUtc.HasValue && lastSuccessUtc.Value < watchStart
            ? watchStart
            : lastSuccessUtc;
        var failureThreshold = _hasBeenOnline.ContainsKey(key)
            ? _settings.CollectionFailureThreshold
            : int.MaxValue;

        return IsCollectionStopped(
            staleBasis, recentRunCount, recentSuccessCount, now, SettingsStaleWindow, failureThreshold, out reason,
            reportedLastSuccessUtc: lastSuccessUtc);
    }

    /// <summary>
    /// When collection-stopped began watching this server: the service start, unless <see cref="Forget"/> left a tombstone,
    /// in which case the first call since stamps <paramref name="now"/> and later calls return it.
    /// </summary>
    private DateTime WatchStartFor(string key, DateTime now)
    {
        if (!_collectionWatchStart.TryGetValue(key, out var stamped))
        {
            return _serviceStartUtc;
        }

        return stamped != Unstamped
            ? stamped
            : _collectionWatchStart.AddOrUpdate(key, now, (_, current) => current == Unstamped ? now : current);
    }

    /// <summary>Judges the collection signals of one sweep and applies the answer.</summary>
    /// <param name="sweepGeneration">As on <see cref="ApplyCollectionStoppedAsync"/>.</param>
    internal async Task JudgeAndApplyCollectionStoppedAsync(
        int serverId, string serverName, DateTime? lastSuccessUtc, int recentRunCount, int recentSuccessCount,
        CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        var stopped = JudgeCollectionStopped(serverId, lastSuccessUtc, recentRunCount, recentSuccessCount, out var reason);
        /* Until a run succeeds after the service began watching, "not stopped" only means that the stale window is still open. It
           neither ends an outage nor proves that one is over, so an alert from before a restart stays open. */
        if (!stopped && !(lastSuccessUtc >= WatchStartFor(Key(serverId), _utcNow())))
        {
            return;
        }

        await ApplyCollectionStoppedAsync(serverId, serverName, stopped, reason, cancellationToken, sweepGeneration);
    }

    /// <summary>
    /// <see cref="SeedStandingStateAsync"/> for an alert with one state per server. When the server was forgotten during the
    /// history read, the seed is taken back, and the caller sends nothing and writes no state.
    /// </summary>
    private async Task<(AlertHistoryFire? Seeded, bool Forgotten)> SeedServerStateAsync(
        ConcurrentDictionary<string, DateTime> stamps, string stampKey, int serverId, string metric, int? sweepGeneration,
        CancellationToken cancellationToken, bool ranked = false)
    {
        var key = Key(serverId);
        var seeded = await SeedStandingStateAsync(stamps, stampKey, key, key, metric, cancellationToken, ranked);
        if (!IsStaleSweep(serverId, sweepGeneration))
        {
            return (seeded, false);
        }

        /* Only its own seed: a stamp it did not write belongs to the server's next registration. */
        if (seeded is not null)
        {
            stamps.TryRemove(stampKey, out _);
            if (ranked)
            {
                _stateSeverityRank.TryRemove(StateRetryKey(metric, key), out _);
            }
        }

        return (null, true);
    }

    /// <summary>
    /// Edge-applies the collection-stopped state alert (#5489): fires on entry, repeats only if
    /// <c>connection_refire_minutes</c> is above 0 or no channel took it (#4795), and writes one recovery row.
    /// </summary>
    /// <param name="sweepGeneration">#4795: the <see cref="GenerationOf"/> captured before reading. If stale, the server
    /// was forgotten since, so nothing is sent and no state is left for a later add. Null evaluates anyway.</param>
    internal async Task ApplyCollectionStoppedAsync(
        int serverId, string serverName, bool stopped, string reason, CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        /* #4795: before any state is read or written and before any send; see the parameter. */
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();

        /* #7068: an open "Collection Stopped" fire in the history is an outage announced before the restart. While it lasts only
           the repeat interval announces it again, and when collection runs again it gets its recovery row. */
        var (seeded, forgotten) = await SeedServerStateAsync(
            _lastCollectionStoppedAlert, key, serverId, "Collection Stopped", sweepGeneration, cancellationToken);
        if (forgotten)
        {
            return;
        }

        if (seeded is not null)
        {
            _activeCollectionStopped[key] = true;
        }

        if (stopped)
        {
            /* #5489: a state alert, decided by the same shared policy "Server Unreachable" uses. The first stopped sweep
               is the entry, unless the seed above found the outage already announced. A standing outage repeats only per
               connection_refire_minutes, or to send again an alert that reached no channel (#4795). */
            var wasStopped = _activeCollectionStopped.TryGetValue(key, out var standing) && standing;
            _activeCollectionStopped[key] = true;
            var hold = LookAtHold(_collectionStoppedRetries, key, (serverId, serverName));
            if (hold == HoldLook.Held)
            {
                return;
            }

            var refire = _connectionRefireMinutes();
            var decision = ConnectionAlertPolicy.Decide(
                previousOnline: !wasStopped || hold == HoldLook.Due,
                online: false,
                alertWhenAlreadyDownAtFirstSight: false,
                refireInterval: refire > 0 ? TimeSpan.FromMinutes(refire) : null,
                /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading. */
                lastDownAlertUtc: LastFiredStamp.TryGet(_lastCollectionStoppedAlert, key, now, out var lastStopped)
                    ? lastStopped : null,
                nowUtc: now,
                retryDueUtc: _collectionStoppedRetries.DueUtc(key, now));
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastCollectionStoppedAlert[key] = now;
                var repeatNote = decision == ConnectionAlertDecision.Lost
                    ? string.Empty
                    : refire > 0
                        ? $"Still stopped (re-alerting every {refire} min). "
                        : "Still stopped (the previous alert reached no channel, so it is sent again). ";
                var delivery = await FireAsync(
                    key, serverName, "Collection Stopped", reason, "collecting",
                    detail: repeatNote + reason + " A headless service has no dashboard to watch, so this is the primary " +
                        "signal that a server's data has gone stale. Check the service log and the server's " +
                        "reachability, credentials, and collector permissions.",
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: reason,
                    /* #1881: a prose diagnosis, not a measurement — and the two branches' sentences lead
                       with different units (a run count, or minutes). See AlertMetricClassifier.IsStateOnly. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                /* #4795: the server was forgotten while this was sending; Forget cleared the stamp and the
                   retry, so writing the answer now would hand them to the next registration. */
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                /* #4795: every channel failed -> due again after the failed-send back-off (a minute, doubling,
                   never more than the shared cooldown), with re-fire off too. Any other answer clears it. */
                var toldBefore = decision == ConnectionAlertDecision.StillDown && lastStopped != default;
                NoteRetrySend(_collectionStoppedRetries, key, "Collection Stopped", delivery, toldBefore);
                if (toldBefore && delivery?.HeldFor is not null)
                {
                    /* The re-fire clock counts from the alert that went out, not from the held one. */
                    _lastCollectionStoppedAlert[key] = lastStopped;
                }
            }
        }
        else if (_activeCollectionStopped.TryRemove(key, out var was) && was)
        {
            /* #5489: the outage is over; the next one is a new entry with its own alert. */
            _lastCollectionStoppedAlert.TryRemove(key, out _);
            EndRetries(_collectionStoppedRetries, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, "Collection Stopped",
                "Collection Resumed", $"{serverName}: Data collection is running again"), cancellationToken);
        }
    }

    /// <summary>
    /// Edge-applies the capture-down state alert (#5493), gated on blocking or deadlock alerts. Fires on entry, repeats per
    /// <c>connection_refire_minutes</c>, writes one "Capture Restored" row on recovery.
    /// </summary>
    /// <param name="sweepGeneration">#4795: as on <see cref="ApplyCollectionStoppedAsync"/>.</param>
    /// <param name="ensure">#8528: the service's session ensure result. A capture just started or transiently failed is held
    /// out until its collector reads again. One with its collector off is not judged. Null is an empty report.</param>
    internal async Task ApplyCaptureDownAsync(
        int serverId, string serverName, IReadOnlyList<string> missing, IReadOnlyList<string> notRunOnEngine, CancellationToken cancellationToken,
        int? sweepGeneration = null, CaptureSessionEnsureReport? ensure = null)
    {
        /* #4795: before any state is read or written and before any send. */
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        if (!_settings.BlockingEnabled && !_settings.DeadlockEnabled)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();
        ensure ??= CaptureSessionEnsureReport.Empty;

        /* #8528: a capture whose collector is turned off writes no new row, so its last SESSION_MISSING row is not a reading of now: it
           is judged neither as down nor as awaiting a read. Of the rest, a capture whose newest row is SESSION_MISSING but whose session
           the service started since with no read yet, or whose ensure failed transiently and awaits its retry, is held. */
        var (down, awaitingRead) = SplitCapturesAwaitingRead(CapturesBeingCollected(missing, ensure), ensure);
        missing = down;

        if (missing.Count > 0)
        {
            _activeCaptureDown[key] = true;
            var list = string.Join(" and ", missing);
            /* #7068: an open Capture Down fire in the history is this same condition, announced before the restart. */
            var seed = await SeedServerStateAsync(
                _lastCaptureDownAlert, key, serverId, CaptureDownMetric, sweepGeneration, cancellationToken);
            if (seed.Forgotten)
            {
                return;
            }

            _standingCaptureDown.TryGetValue(key, out var before);
            if (seed.Seeded is { } seededFrom)
            {
                before = CaptureDownFromBeforeRestart(seededFrom);
            }

            var standing = CaptureDownAfterLook(before, missing, ensure);
            /* Until a send names the captures, those tracked before this look stand in for the announced ones. */
            var stillAnnounced = standing.Names is { } current ? (before?.Announced ?? before?.Names)?.Intersect(current).ToArray() : null;
            if (stillAnnounced is { Length: 0 })
            {
                /* #14374: every capture the alert named is settled, so the captures down now are a new outage with its own alert. */
                EndStateAlert(_lastCaptureDownAlert, key, CaptureDownMetric, key);
                standing = CaptureDownAfterLook(null, missing, ensure);
            }

            _standingCaptureDown[key] = standing;

            /* #5493: a state alert, the same policy as "Collection Stopped" (#5489): one alert on entry, a repeat
               only per connection_refire_minutes, a send again only for an alert no channel took (#4795). */
            var decision = DecideStateAlert(_lastCaptureDownAlert, key, CaptureDownMetric, key, now, out var refire, server: (serverId, serverName));
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastCaptureDownAlert[key] = now;
                var announced = standing.Names is null ? null : missing.Union(stillAnnounced ?? Array.Empty<string>()).ToList();
                var delivery = await FireAsync(
                    key, serverName, CaptureDownMetric, list, "session running",
                    detail: StateRepeatNote(decision, refire) + $"The {list} Extended Events {(missing.Count == 1 ? "session is" : "sessions are")} missing. " +
                        CaptureDownCause(missing, ensure) + " " + CaptureDownConsequence(missing),
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: $"{list} capture is not running. XE {(missing.Count == 1 ? "session" : "sessions")} missing",
                    /* Which capture is missing ("Blocking and Deadlock") against "session running". */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken,
                    context: announced is null ? null : new AlertContext { StandingFor = announced });
                /* #4795: the server was forgotten while this was sending; Forget cleared the stamp and the retry. */
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                if (!NoteStateSend(CaptureDownMetric, key, delivery))
                {
                    _standingCaptureDown[key] = standing with { Announced = announced };
                }
            }
        }
        else if (awaitingRead.Count > 0)
        {
            /* #8528: every capture the read named has a session the service started since its newest row and no read yet, or an ensure
               that failed transiently and awaits its retry. The verdict
               waits for the collector's next row: nothing fires, nothing is seeded, and an active Capture Down neither repeats nor writes
               its Capture Restored until the read says the session took (or did not). Debug, because the pass says it again every 30 s
               until that row lands; the ensure's own "Started ... XE session" line is the one Information record of the start. */
            _logger?.LogDebug(
                "[{Server}] The {Captures} capture session{Plural} started by the service, or its check did not complete, after the newest SESSION_MISSING run; Capture Down waits for the collector's next read or the service's next check",
                serverName, string.Join(" and ", awaitingRead), awaitingRead.Count == 1 ? " was" : "s were");
        }
        else
        {
            var offOnEngine = notRunOnEngine is { Count: > 0 };
            if (!_activeCaptureDown.ContainsKey(key))
            {
                if (offOnEngine || AllCaptures.All(capture => IsCaptureProven(capture, ensure)))
                {
                    SawStateClear(CaptureDownMetric, key);
                }

                if (await ReadFireLeftOpenAsync(key, CaptureDownMetric, key, cancellationToken, (serverId, sweepGeneration)) is not { } leftOpen)
                {
                    return;
                }

                /* #14374: an alert from before the restart stands until the captures it named are settled. It counts as sent, unless
                   this process already saw the condition clear. */
                _activeCaptureDown[key] = true;
                _standingCaptureDown[key] = CaptureDownFromBeforeRestart(leftOpen);
                /* The episode has not ended, so neither history read is marked as done: a look after a Forget reads again. */
                _endedEpisodeChecked.TryRemove(StateRetryKey(CaptureDownMetric, key), out _);
                if (!_standingSeedDone.ContainsKey(StateRetryKey(CaptureDownMetric, key)))
                {
                    _lastCaptureDownAlert.TryAdd(key, leftOpen.FireAtUtc);
                }
            }

            if (!offOnEngine
                && _standingCaptureDown.TryGetValue(key, out var standing)
                && UnsettledCaptures(standing, ensure) is { Length: > 0 } unsettled)
            {
                /* #8528: nothing is known about the session of a capture the alert is about, so the alert stands as it is, with no
                   closing row and no repeat, until a run that read the session says whether it is running. */
                _logger?.LogDebug(
                    "[{Server}] No run has read the {Captures} capture session since it was down; Capture Down stays open until a run that does",
                    serverName, string.Join(" and ", unsettled));
                return;
            }

            SawStateClear(CaptureDownMetric, key);
            if (!await EpisodeEndedAsync(_activeCaptureDown, key, CaptureDownMetric, key, cancellationToken, (serverId, sweepGeneration)))
            {
                return;
            }

            EndStateAlert(_lastCaptureDownAlert, key, CaptureDownMetric, key);
            /* Null for an alert whose history row stores no names. */
            _standingCaptureDown.TryRemove(key, out var ended);
            var wasDown = ended?.Names;
            if (offOnEngine)
            {
                /* #6912: the session did not come back. What was down does not run on this server's engine, so
                   "restored" would be false: this one is a clear, not a recovery. */
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CaptureDownMetric,
                    "Capture Cleared",
                    $"{serverName}: The {string.Join(" and ", notRunOnEngine)} capture does not run on this server's engine, so it is no longer expected"), cancellationToken);
            }
            else if (CaptureDownClearedNotRestored(wasDown, ensure) is { } cleared)
            {
                /* #8528: a capture left the read without its session coming back: its collector's newest row is the PERMISSIONS of a
                   create the server refused, or its collector is turned off. "Restored" would be false for it. */
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CaptureDownMetric,
                    "Capture Cleared", $"{serverName}: {cleared}"), cancellationToken);
            }
            else if (wasDown is null && CaptureDownClearedNotRestored(AllCaptures, ensure) is not null)
            {
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CaptureDownMetric,
                    "Capture Cleared",
                    $"{serverName}: The Capture Down alert from before the service restarted is closed. No collected capture is missing its session, " +
                    "but at least one capture is turned off or was refused for permission, so the capture that was down may still not be running"), cancellationToken);
            }
            else
            {
                await RecordResolutionAsync(new AlertResolution(
                    key, serverName, CaptureDownMetric,
                    "Capture Restored",
                    wasDown is null
                        ? $"{serverName}: Every capture is running, so the one that was down before the service restarted is running again"
                        : $"{serverName}: The {string.Join(" and ", wasDown)} capture is running again"), cancellationToken);
            }
        }
    }

    /// <summary>The friendly names of the captures this alert judges.</summary>
    private static readonly string[] AllCaptures = { "Blocking", "Deadlock", "Client timeouts" };

    /// <summary>
    /// The captures a standing Capture Down is about. <paramref name="Names"/> is null when its history row stores none.
    /// <paramref name="Unproven"/> holds those known only from that row, which this process has not found down itself.
    /// <paramref name="Announced"/> holds those a sent alert named. It is null until one did.
    /// </summary>
    private sealed record StandingCaptureDown(
        IReadOnlyList<string>? Names, IReadOnlyList<string> Unproven, IReadOnlyList<string>? Announced);

    /// <summary>#14374: the standing alert that the open history row <paramref name="fire"/> describes.</summary>
    private static StandingCaptureDown CaptureDownFromBeforeRestart(AlertHistoryFire fire)
    {
        var names = AlertContextSerializer.TryReadStandingFor(fire.ContextJson) is { Count: > 0 } stored ? stored : null;
        return new StandingCaptureDown(names, names ?? AllCaptures, names);
    }

    /// <summary>
    /// #14374: the standing alert after a look that found <paramref name="missing"/> down. A capture it was about before stays in it
    /// while its state is unknown, so another capture coming back does not end the alert.
    /// </summary>
    private static StandingCaptureDown CaptureDownAfterLook(
        StandingCaptureDown? before, IReadOnlyList<string> missing, CaptureSessionEnsureReport ensure)
    {
        if (before is null)
        {
            return new StandingCaptureDown(missing, Array.Empty<string>(), null);
        }

        var waiting = (before.Names ?? AllCaptures).Except(missing).Where(capture => !IsCaptureProven(capture, ensure)).ToArray();
        return new StandingCaptureDown(
            before.Names is null && waiting.Length > 0 ? null : missing.Concat(waiting).ToArray(),
            before.Unproven.Intersect(waiting).ToArray(),
            before.Announced);
    }

    /// <summary>
    /// #14374: whether the capture's newest run, in this process, read its running session or was refused for permission. True too
    /// for a capture whose collector is turned off.
    /// </summary>
    private static bool IsCaptureProven(string capture, CaptureSessionEnsureReport ensure)
    {
        var collector = CaptureCollectorName(capture);
        return ensure.IsNotCollecting(collector)
            || (!ensure.IsHeld(collector) && ensure.LastRowStatusOf(collector) is "SUCCESS" or "PERMISSIONS");
    }

    /// <summary>#6912: the collector behind each friendly capture name <see cref="ReadMissingCaptureSessionsAsync"/> returns.</summary>
    private static string CaptureCollectorName(string capture) => capture switch
    {
        "Deadlock" => "deadlocks",
        "Client timeouts" => "attention",
        _ => "blocked_process_report",
    };

    /// <summary>
    /// #8528: splits the captures into those down and those held: session started by the ensure after their newest row with
    /// no read since, or ensure failed transiently and awaiting retry. The held group's SESSION_MISSING row does not yet say
    /// whether the capture is down, so it is out of both the fire and the restore.
    /// </summary>
    internal static (IReadOnlyList<string> Down, IReadOnlyList<string> AwaitingRead) SplitCapturesAwaitingRead(
        IReadOnlyList<string> missing, CaptureSessionEnsureReport ensure)
    {
        if (missing.Count == 0 || (ensure.RestartedAwaitingRead.Count == 0 && ensure.AwaitingRetry.Count == 0))
        {
            return (missing, Array.Empty<string>());
        }

        var down = new List<string>();
        var awaitingRead = new List<string>();
        foreach (var capture in missing)
        {
            (ensure.IsHeld(CaptureCollectorName(capture)) ? awaitingRead : down).Add(capture);
        }

        return (down, awaitingRead);
    }

    /// <summary>
    /// #8528: the captures the read named whose collector is turned on. A collector that is turned off writes no new row, so its last
    /// SESSION_MISSING row stays the newest for good and says nothing about the capture now.
    /// </summary>
    internal static IReadOnlyList<string> CapturesBeingCollected(IReadOnlyList<string> missing, CaptureSessionEnsureReport ensure) =>
        missing.Count == 0 || ensure.NotCollecting.Count == 0
            ? missing
            : missing.Where(capture => !ensure.IsNotCollecting(CaptureCollectorName(capture))).ToArray();

    /// <summary>
    /// #8528: the captures of a standing Capture Down whose session state is unknown: the newest run did not read the session
    /// (<see cref="CaptureSessionRestarts.StatusSettles"/> is false). A capture known only from the history row must be proven
    /// (<see cref="IsCaptureProven"/>), so one that has not run in this process counts too.
    /// </summary>
    private static string[] UnsettledCaptures(StandingCaptureDown standing, CaptureSessionEnsureReport ensure) =>
        (standing.Names ?? AllCaptures).Where(capture =>
        {
            if (standing.Unproven.Contains(capture))
            {
                return !IsCaptureProven(capture, ensure);
            }

            var collector = CaptureCollectorName(capture);
            return !ensure.IsNotCollecting(collector)
                && ensure.LastRowStatusOf(collector) is { } status
                && !CaptureSessionRestarts.StatusSettles(status);
        }).ToArray();

    /// <summary>
    /// #8528: one report that holds every capture either of two holds: the one taken before the pass's reads and the one taken
    /// after the capture read. Everything else comes from the later one.
    /// </summary>
    internal static CaptureSessionEnsureReport? HeldByEither(CaptureSessionEnsureReport? before, CaptureSessionEnsureReport? afterRead)
    {
        if (afterRead is null || before is null)
        {
            return afterRead ?? before;
        }

        return afterRead with
        {
            RestartedAwaitingRead = before.RestartedAwaitingRead.Union(afterRead.RestartedAwaitingRead, StringComparer.OrdinalIgnoreCase).ToArray(),
            AwaitingRetry = before.AwaitingRetry.Union(afterRead.AwaitingRetry, StringComparer.OrdinalIgnoreCase).ToArray(),
        };
    }

    /// <summary>
    /// #8528: closing text for a Capture Down whose captures left the read without all running again, or null. A
    /// PERMISSIONS row is not a restored session, so it says why. A capture whose newest row did not read the session
    /// stays open (<see cref="UnsettledCaptures"/>).
    /// </summary>
    internal static string? CaptureDownClearedNotRestored(IReadOnlyList<string>? wasDown, CaptureSessionEnsureReport ensure)
    {
        if (wasDown is null)
        {
            return null;
        }

        var sentences = new List<string>();
        var running = new List<string>();
        foreach (var capture in wasDown)
        {
            var collector = CaptureCollectorName(capture);
            if (ensure.IsNotCollecting(collector))
            {
                sentences.Add($"The {capture} capture is not running and is no longer reported as down: its collector is turned off, so no session is expected.");
            }
            else if (ensure.FailureOf(collector) is { IsPermission: true })
            {
                sentences.Add(
                    $"The {capture} capture is not running and is no longer reported as down: the monitoring login was refused the permission to create its session, " +
                    "which collection health reports as PERMISSIONS.");
            }
            else if (string.Equals(ensure.LastRowStatusOf(collector), "PERMISSIONS", StringComparison.Ordinal))
            {
                sentences.Add(
                    $"The {capture} capture is not running and is no longer reported as down: its collector's newest run was refused for permission, " +
                    "which collection health reports as PERMISSIONS.");
            }
            else
            {
                running.Add(capture);
            }
        }

        if (sentences.Count == 0)
        {
            return null;
        }

        if (running.Count > 0)
        {
            sentences.Add($"The {string.Join(" and ", running)} capture is running again.");
        }

        return string.Join(" ", sentences);
    }

    /// <summary>
    /// #8528: why each capture is down, from the service's own ensure, so the detail claims nothing it did not see. The
    /// permission sentence covers only the gap between a refused ensure and that collector's next PERMISSIONS row.
    /// </summary>
    internal static string CaptureDownCause(IReadOnlyList<string> missing, CaptureSessionEnsureReport ensure)
    {
        var sentences = new List<string>();
        var foundStopped = new List<string>();
        var foundStoppedAfterCheck = new List<string>();
        foreach (var capture in missing)
        {
            var collector = CaptureCollectorName(capture);
            var failure = ensure.FailureOf(collector);
            if (failure is { IsPermission: true })
            {
                sentences.Add(
                    $"The service could not create the {capture} session because the monitoring login lacks the permission to create Extended Events sessions " +
                    "(ALTER ANY EVENT SESSION on-premises, CREATE ANY DATABASE EVENT SESSION on Azure SQL Database)." + ServerSaid(failure));
            }
            else if (failure is not null)
            {
                sentences.Add($"The service found the {capture} session stopped or absent and could not start it." + ServerSaid(failure));
            }
            else if (ensure.WasTransientAtLastEnsure(collector))
            {
                sentences.Add(
                    $"The service's last check of the {capture} session did not complete (a timeout or a dropped connection), so it does not know whether the session can be started. " +
                    $"It checks again within {(int)DarlingXeSessions.TransientRetryInterval.TotalMinutes} minutes.");
            }
            else if (ensure.WasStartedAtLastEnsure(collector))
            {
                sentences.Add(
                    $"The service started the {capture} session at its last check, and its collector has found it stopped, absent or unreadable again since. " +
                    "The service starts it again at its next check (within the hour, and at once after a restart or failover it has seen).");
            }
            else
            {
                (ensure.WasCheckedAfterMissingRead(collector) ? foundStoppedAfterCheck : foundStopped).Add(capture);
            }
        }

        AddFoundStopped(sentences, foundStoppedAfterCheck, checkedInTheSameRun: true);
        AddFoundStopped(sentences, foundStopped, checkedInTheSameRun: false);
        return string.Join(" ", sentences);
    }

    /// <summary>The sentences for captures with no ensure finding of their own: what the collector found, and what the service does next.</summary>
    private static void AddFoundStopped(List<string> sentences, List<string> captures, bool checkedInTheSameRun)
    {
        if (captures.Count == 0)
        {
            return;
        }

        var one = captures.Count == 1;
        sentences.Add(
            $"The collector{(one ? "" : "s")} found the {string.Join(" and ", captures)} session{(one ? "" : "s")} stopped, absent or unreadable" +
            (checkedInTheSameRun ? ", and the service's check of the sessions in that same run found nothing to start. " : ". ") +
            "The service starts a stopped session at its next check (within the hour, and at once after a restart or failover it has seen), " +
            "and this alert clears when the collector reads the session again. The collection log's SESSION_MISSING detail has what the server said.");
    }

    /// <summary>The longest quote of the server's text in a Capture Down detail. Longer text is cut there and ends in an ellipsis.</summary>
    internal const int MaxQuotedServerText = 300;

    /// <summary>
    /// #8528: " The server said: ..." for the detail. The server's own text from the failed ensure, through
    /// <see cref="CustomAlertEvaluator.SanitizeDisplayText"/>: one line, no control or hidden or reordering code points, cut at
    /// <see cref="MaxQuotedServerText"/> and ended with a full stop. Empty when the failure carries no server text, so the
    /// service's own sentence is never quoted as the server's.
    /// </summary>
    internal static string ServerSaid(DarlingXeSessions.XeEnsureFailure failure)
    {
        var text = CustomAlertEvaluator.SanitizeDisplayText(failure.ServerText, MaxQuotedServerText);
        if (text.Length == 0)
        {
            return string.Empty;
        }

        if (CustomAlertEvaluator.SanitizeDisplayText(failure.ServerText, int.MaxValue).Length > text.Length)
        {
            text += "...";
        }
        else if (text[^1] is not ('.' or '!' or '?'))
        {
            text += ".";
        }

        return " The server said: " + text;
    }

    /// <summary>
    /// #6912: splits the captures the read named into those this server's engine can run and those it cannot, with the same
    /// gate that makes the collector's read answer not_collected (the engine kind, the edition and the Amazon RDS kind).
    /// </summary>
    internal static (IReadOnlyList<string> Running, IReadOnlyList<string> NotRunOnEngine) SplitCapturesByEngine(
        string serverName, IReadOnlyList<string> captures, int engineEdition, string? engineKind, AwsRdsKind awsRdsKind)
    {
        var running = new List<string>();
        var notRun = new List<string>();
        foreach (var capture in captures)
        {
            if (CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, CaptureCollectorName(capture), awsRdsKind) is null)
            {
                running.Add(capture);
            }
            else
            {
                notRun.Add(capture);
            }
        }

        return (running, notRun);
    }

    /// <summary>#6912: what the Capture Down detail says is not captured, built from the captures in the list.</summary>
    private static string CaptureDownConsequence(IReadOnlyList<string> missing)
    {
        var sentences = new List<string>();
        foreach (var capture in missing)
        {
            sentences.Add(capture switch
            {
                "Blocking" => "Blocking data is NOT being captured, so blocking alerts can never fire.",
                "Deadlock" => "Deadlock data is NOT being captured, so deadlock alerts can never fire.",
                _ => "The client timeouts and cancels capture is NOT recording.",
            });
        }

        return string.Join(" ", sentences);
    }

    /// <summary>Test seam (#6912): replaces the engine-facts read the capture-down pass makes when a capture is down.</summary>
    internal Func<NpgsqlDataSource, int, CancellationToken, Task<(int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind)>>? CaptureDownEngineReadOverride { get; set; }

    private Task<(int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind)> ReadCaptureDownEngineFactsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
        => ReadWithOneRetryAsync(
            async token =>
            {
                if (CaptureDownEngineReadOverride is { } overridden)
                {
                    return await overridden(postgres, serverId, token);
                }

                /* The three captures (blocking, deadlock, client timeouts) are not version-floored collectors (#9099), so the probed major the
                   read also returns is not needed here. */
                var (edition, kind, awsRdsKind, _) = await Mcp.DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, token);
                return (edition, kind, awsRdsKind);
            },
            serverId, CaptureDownEngineReadName, cancellationToken);

    /// <summary>
    /// Edge-applies "Agent Not Running" (#1433) from the newest fresh agent_status: fire on entry, re-fire after the
    /// cooldown, write one "Agent Restarted" row. A null <paramref name="agentRunningFresh"/> (no fresh reading) leaves
    /// the standing state alone.
    /// <para>Alerts only where Agent has been seen RUNNING (<paramref name="agentEverSeenRunning"/>), derived from history
    /// (<see cref="HasAgentEverBeenSeenRunningAsync"/>) so a restart keeps it. Without that, servers that never run Agent
    /// (Express, containers) would alert forever.</para>
    /// </summary>
    /// <param name="sweepGeneration">#4795: as on <see cref="ApplyCollectionStoppedAsync"/>.</param>
    internal async Task ApplyAgentNotRunningAsync(
        int serverId, string serverName, bool? agentRunningFresh, bool agentEverSeenRunning, CancellationToken cancellationToken,
        int? sweepGeneration = null)
    {
        /* #4795: before any state is read or written and before any send. */
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        if (!_settings.AlertsEnabled)
        {
            return;
        }

        /* No fresh reading — don't judge (neither fire nor clear a standing alert). */
        if (agentRunningFresh is not bool running)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();

        /* Never seen running: this server does not use Agent, so there is no workload signal to report. Stay
           silent WITHOUT recording a standing down-state, so a later first start is a plain baseline rather than
           a spurious "Agent Restarted" recovery for an alert that never fired. */
        if (!running && !agentEverSeenRunning)
        {
            return;
        }

        if (!running)
        {
            _activeAgentDown[key] = true;
            if ((await SeedServerStateAsync(
                    _lastAgentDownAlert, key, serverId, AgentDownMetric, sweepGeneration, cancellationToken)).Forgotten)
            {
                return;
            }

            /* #5493: a state alert (see ApplyCaptureDownAsync). */
            var decision = DecideStateAlert(_lastAgentDownAlert, key, AgentDownMetric, key, now, out var refire, server: (serverId, serverName));
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastAgentDownAlert[key] = now;
                var delivery = await FireAsync(
                    key, serverName, AgentDownMetric, "Stopped", "Running",
                    detail: StateRepeatNote(decision, refire) + "The SQL Server Agent service on this server is stopped. Scheduled jobs (backups, " +
                        "index and statistics maintenance, integrity checks, log shipping) will NOT run until it " +
                        "is restarted, and a headless service has no dashboard to warn you. Start the SQL Server " +
                        "Agent service and set its startup type to Automatic so it survives a host reboot.",
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: "SQL Server Agent service is stopped. Scheduled jobs will not run",
                    /* "Stopped" against "Running". */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(AgentDownMetric, key, delivery);
            }
        }
        else if (SawStateClear(AgentDownMetric, key)
            && await EpisodeEndedAsync(_activeAgentDown, key, AgentDownMetric, key, cancellationToken, (serverId, sweepGeneration)))
        {
            EndStateAlert(_lastAgentDownAlert, key, AgentDownMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, AgentDownMetric,
                "Agent Restarted", $"{serverName}: SQL Server Agent service is running again"), cancellationToken);
        }
    }

    /// <summary>How far back the Agent alert setup looks for a firing that told no operator (#6874).</summary>
    internal static readonly TimeSpan AgentAlertSetupWindow = TimeSpan.FromHours(24);

    /// <summary>
    /// The server's Agent alerts for the last <see cref="AgentAlertSetupWindow"/> (#6874), or null when there is no FRESH capture:
    /// none in the window, or the newest is older than the collection-stale window. A lagging feed is the collection-stopped
    /// alert's to report, so it neither fires nor clears this one.
    /// </summary>
    internal async Task<AgentAlertRead?> ReadAgentAlertSetupAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var now = _utcNow();
        var read = await ReadWithOneRetryAsync(
            token => DarlingAgentAlertReader.ReadAsync(
                postgres, serverId, now - AgentAlertSetupWindow, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, token),
            serverId, AgentAlertSetupReadName, cancellationToken);
        if (!read.HasCapture)
        {
            return null;
        }

        var newest = DateTime.SpecifyKind(read.NewestCapture!.Value, DateTimeKind.Utc);
        return now - newest < SettingsStaleWindow ? read : null;
    }

    /// <summary>
    /// Edge-applies "Agent Alert Gaps" (#6874) from <see cref="AgentAlertStatus.Evaluate"/>: fire, re-fire after the
    /// cooldown, one "Cleared" row. A null <paramref name="read"/> leaves state alone. Off unless
    /// <c>agent_alert_gaps_enabled</c>.
    /// </summary>
    internal async Task ApplyAgentAlertSetupAsync(
        int serverId, string serverName, AgentAlertRead? read, CancellationToken cancellationToken, int? sweepGeneration = null,
        AgentAlertCoverage coverage = default)
    {
        if (IsStaleSweep(serverId, sweepGeneration) || !_settings.AlertsEnabled || !_agentAlertSetupEnabled() || read is null)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();
        var status = AgentAlertStatus.Evaluate(read.Alerts, coverage);
        if (status.Gaps.Count > 0)
        {
            _activeAgentAlertGaps[key] = true;
            if ((await SeedServerStateAsync(
                    _lastAgentAlertGapAlert, key, serverId, AgentAlertSetupMetric, sweepGeneration, cancellationToken)).Forgotten)
            {
                return;
            }

            var decision = DecideStateAlert(_lastAgentAlertGapAlert, key, AgentAlertSetupMetric, key, now, out var refire, server: (serverId, serverName));
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastAgentAlertGapAlert[key] = now;
                var gapText = string.Join(" ", status.Gaps.Select(g => g.Alerts.Count > 0 ? $"{g.Message} ({string.Join(", ", g.Alerts)})" : g.Message));
                var delivery = await FireAsync(
                    key, serverName, AgentAlertSetupMetric, "Gaps", "Complete",
                    detail: StateRepeatNote(decision, refire) + "The SQL Server Agent alerts on this server have gaps. " + gapText +
                        " A server without these alerts says nothing when the engine reports corruption or a fatal error.",
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: $"SQL Server Agent alerts have {CountText.Plural(status.Gaps.Count, "gap")}: {string.Join(", ", status.Gaps.Select(g => g.Code))}",
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(AgentAlertSetupMetric, key, delivery);
            }
        }
        else if (SawStateClear(AgentAlertSetupMetric, key)
            && await EpisodeEndedAsync(_activeAgentAlertGaps, key, AgentAlertSetupMetric, key, cancellationToken, (serverId, sweepGeneration)))
        {
            EndStateAlert(_lastAgentAlertGapAlert, key, AgentAlertSetupMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, AgentAlertSetupMetric,
                "Agent Alert Gaps Cleared", $"{serverName}: the SQL Server Agent alerts have no gaps"), cancellationToken);
        }
    }

    /// <summary>
    /// The server's newest database protection capture (#6873), or null when there is no FRESH one: none within
    /// <see cref="DatabaseProtectionBands.CaptureFreshness"/>. A lagging feed is the collection-stopped alert's to report, so it
    /// neither fires nor clears these alerts.
    /// </summary>
    internal async Task<DatabaseProtectionRead?> ReadDatabaseProtectionAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var now = _utcNow();
        var read = await ReadWithOneRetryAsync(
            token => DarlingDatabaseProtectionReader.ReadAsync(
                postgres, serverId, now - DatabaseProtectionBands.CaptureFreshness, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, token),
            serverId, DatabaseProtectionReadName, cancellationToken);
        return read.HasCapture ? read : null;
    }

    /// <summary>
    /// Edge-applies the backup and CHECKDB overdue alerts (#6873), judged only by
    /// <see cref="DatabaseProtectionBands.OverdueFacts"/>. One alert per server and metric. A null
    /// <paramref name="read"/> leaves state alone. Each alert has its own setting, plus the master switch.
    /// </summary>
    internal async Task ApplyDatabaseProtectionAsync(
        int serverId, string serverName, DatabaseProtectionRead? read, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        if (IsStaleSweep(serverId, sweepGeneration) || !_settings.AlertsEnabled || read is null || read.NewestCapture is null)
        {
            return;
        }

        var capturedAt = DateTime.SpecifyKind(read.NewestCapture.Value, DateTimeKind.Utc);
        /* #7611: each database is judged against its own ages (database override, server override, global value), so the detail names each one's. */
        var serverKey = Key(serverId);
        var resolver = new DatabaseProtectionThresholdResolver(
            _protectionThresholds(), (wire, database, global) => _resolveThreshold(wire, serverKey, database, global));
        var overdue = DatabaseProtectionBands.OverdueFacts(read.Databases, capturedAt, resolver.ForDatabase);
        var databases = read.Databases;
        IReadOnlySet<string> Unread(string kind) => DatabaseProtectionBands.UnreadDatabases(databases, capturedAt, resolver.ForDatabase, kind);
        if (_backupOverdueEnabled())
        {
            await ApplyOverdueMetricAsync(serverId, serverName, BackupOverdueMetric, DatabaseProtectionBands.KindFullBackup, overdue, Unread(DatabaseProtectionBands.KindFullBackup),
                "last full backup",
                " A database without a recent full backup cannot be restored to a recent point.", sweepGeneration, cancellationToken);
        }

        if (_logBackupOverdueEnabled())
        {
            await ApplyOverdueMetricAsync(serverId, serverName, LogBackupOverdueMetric, DatabaseProtectionBands.KindLogBackup, overdue, Unread(DatabaseProtectionBands.KindLogBackup),
                "last log backup",
                " Point-in-time recovery stops at the last log backup, and the log cannot be reused until one runs.", sweepGeneration, cancellationToken);
        }

        if (_checkDbOverdueEnabled())
        {
            await ApplyOverdueMetricAsync(serverId, serverName, CheckDbOverdueMetric, DatabaseProtectionBands.KindCheckDb, overdue, Unread(DatabaseProtectionBands.KindCheckDb),
                "last good CHECKDB",
                " Corruption can sit unnoticed and be copied into every backup taken meanwhile.", sweepGeneration, cancellationToken);
        }
    }

    /// <summary>The most overdue databases one Backup, Log Backup or CHECKDB Overdue alert names; the rest are counted ("and N more").</summary>
    internal const int OverdueDetailDatabases = 10;

    /// <summary>The databases an open alert still waits for (#14256): those it named before that this read did not judge.</summary>
    private static HashSet<string> StillWaiting(ConcurrentDictionary<string, IReadOnlySet<string>> active, string key, Func<string, bool> unread) =>
        active.TryGetValue(key, out var alerted) ? alerted.Where(unread).ToHashSet(StringComparer.Ordinal) : new HashSet<string>(StringComparer.Ordinal);

    /// <summary>The databases the open alert row <paramref name="fire"/> named that this read did not judge. A row that stores no names has none.</summary>
    private static IEnumerable<string> NamedAndUnread(AlertHistoryFire fire, Func<string, bool> unread) =>
        (AlertContextSerializer.TryReadStandingFor(fire.ContextJson) ?? Array.Empty<string>()).Where(unread);

    private async Task ApplyOverdueMetricAsync(
        int serverId, string serverName, string metric, string kind, IReadOnlyList<DatabaseProtectionOverdue> overdue, IReadOnlySet<string> unread,
        string factName, string consequence, int? sweepGeneration, CancellationToken cancellationToken)
    {
        /* The server can be forgotten while the metric before this one was read or sent. */
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        var key = Key(serverId);
        var stateKey = StateRetryKey(metric, key);
        var now = _utcNow();
        /* #7202: the oldest first, a database never backed up or checked (no age) before any dated one, so the names the alert
           carries are the worst ones. OrderBy is stable, so equal ages keep the read's order. */
        var items = overdue.Where(o => o.Kind == kind).OrderBy(o => o.Age.HasValue).ThenByDescending(o => o.Age).ToList();
        var waiting = StillWaiting(_activeDatabaseProtection, stateKey, unread.Contains);
        if (items.Count > 0)
        {
            waiting.UnionWith(items.Select(i => i.Database));
            _activeDatabaseProtection[stateKey] = waiting;
            var seed = await SeedServerStateAsync(
                _lastDatabaseProtectionAlert, stateKey, serverId, metric, sweepGeneration, cancellationToken);
            if (seed.Forgotten)
            {
                return;
            }

            if (seed.Seeded is { } seededFrom)
            {
                waiting.UnionWith(NamedAndUnread(seededFrom, unread.Contains));
            }

            var decision = DecideStateAlert(_lastDatabaseProtectionAlert, stateKey, metric, key, now, out var refire, server: (serverId, serverName));
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastDatabaseProtectionAlert[stateKey] = now;
                /* #7202: capped like Identity Capacity. A server with hundreds of overdue databases would otherwise
                   put every one in the detail, and a Teams card past its ~28 KB ceiling is rejected on every repeat. */
                /* #7611: one age for every listed database reads as before ("older than 7 days"). Databases on different ages name their own
                   ("Sales (90 minutes old, limit 30 minutes)"), and the alert's threshold text says the range. */
                var limits = items.Select(i => i.Threshold ?? DatabaseProtectionThresholds.Default.FullBackup).Distinct().OrderBy(l => l).ToList();
                var mixed = limits.Count > 1;
                string Limit(TimeSpan l) => DatabaseProtectionThresholdResolver.LimitText(kind, l);
                var threshold = mixed ? $"{Limit(limits[0])} to {Limit(limits[^1])}, set per database" : Limit(limits[0]);
                var names = string.Join(", ", items.Take(OverdueDetailDatabases).Select(i =>
                        mixed && i.Threshold is { } own ? i.Text[..^1] + ", limit " + Limit(own) + ")" : i.Text)) +
                    (items.Count > OverdueDetailDatabases
                        ? string.Create(CultureInfo.InvariantCulture, $", and {items.Count - OverdueDetailDatabases} more")
                        : string.Empty);
                /* #8865: a CHECKDB that found errors is overdue whatever its age, so "older than" alone would misread it. */
                var lateness = items.Any(i => i.State == DatabaseProtectionBands.ErrorsFound)
                    ? $"The {factName} is older than {threshold}, or CHECKDB found errors,"
                    : $"The {factName} is older than {threshold}";
                var delivery = await FireAsync(
                    key, serverName, metric, string.Create(CultureInfo.InvariantCulture, $"{items.Count} overdue"), $"older than {threshold}",
                    detail: StateRepeatNote(decision, refire) + $"{lateness} on {CountText.Plural(items.Count, "database")}: {names}." + consequence,
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: string.Create(CultureInfo.InvariantCulture, $"{metric}: {CountText.Plural(items.Count, "database")}") + " - " + string.Join(", ", items.Take(5).Select(i => i.Database)) +
                        (items.Count > 5 ? ", ..." : string.Empty),
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken,
                    context: new AlertContext { StandingFor = waiting.Order(StringComparer.Ordinal).ToList() });
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(metric, key, delivery);
            }
        }
        else if (waiting.Count > 0)
        {
            _activeDatabaseProtection[stateKey] = waiting;
        }
        else
        {
            var standing = _activeDatabaseProtection.TryRemove(stateKey, out _);
            if (standing || unread.Count == 0)
            {
                SawStateClear(metric, stateKey);
            }

            if (standing)
            {
                _endedEpisodeChecked[stateKey] = true;
            }
            else
            {
                if (await ReadFireLeftOpenAsync(key, metric, key, cancellationToken, (serverId, sweepGeneration)) is not { } leftOpen)
                {
                    return;
                }

                /* An alert from before the restart stands while a database it named is not judged. It counts as sent, unless this
                   process already saw the condition clear. */
                var named = NamedAndUnread(leftOpen, unread.Contains).ToHashSet(StringComparer.Ordinal);
                if (named.Count > 0)
                {
                    _activeDatabaseProtection[stateKey] = named;
                    /* The episode has not ended, so neither history read is marked as done: a look after a Forget reads again. */
                    _endedEpisodeChecked.TryRemove(stateKey, out _);
                    if (!_standingSeedDone.ContainsKey(StateRetryKey(metric, stateKey)))
                    {
                        _lastDatabaseProtectionAlert.TryAdd(stateKey, leftOpen.FireAtUtc);
                    }

                    return;
                }

                _standingSeedDone.TryAdd(StateRetryKey(metric, stateKey), true);
            }

            EndStateAlert(_lastDatabaseProtectionAlert, stateKey, metric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, metric,
                metric + " Cleared", $"{serverName}: no database has an overdue {factName}"), cancellationToken);
        }
    }

    /// <summary>
    /// The 100 percent bar is the mute: a user sets a database's (or server's) warning bar to 100 to quiet it, and sets the critical bar to 100 to quiet
    /// only the critical page. The days-left grade (#8818) honors it the same way, so a muted bar is never raised by days. A days grade that would
    /// land on a muted bar drops to the next bar that is not muted. The tool and the cards keep the true band: only the alert is quieted.
    /// </summary>
    internal static IdentityBand MutedGrade(IdentityBand graded, double percent, int warning, int critical)
    {
        if (graded.Reason != IdentityCapacityMath.ReasonDays)
        {
            return graded;
        }

        if (warning >= 100)
        {
            return IdentityCapacityMath.Grade(percent, null, warning, critical);
        }

        if (graded.Band == IdentityCapacityMath.BandCritical && critical >= 100)
        {
            var byPercent = IdentityCapacityMath.Grade(percent, null, warning, critical);
            return byPercent.Band == IdentityCapacityMath.BandWarning ? byPercent : new IdentityBand(IdentityCapacityMath.BandWarning, IdentityCapacityMath.ReasonDays);
        }

        return graded;
    }

    /// <summary>The scans the Identity Capacity alert judges: seven days, the window <c>get_identity_capacity</c> reads by default, so a database
    /// the pass budget has not reached again keeps the answer of its last scan.</summary>
    internal static readonly TimeSpan IdentityCapacityWindow = TimeSpan.FromHours(168);

    /// <summary>Longest list of columns the alert's detail names before it says how many more there are.</summary>
    internal const int IdentityCapacityDetailColumns = 10;

    /// <summary>
    /// The newest scan of each database in the last <see cref="IdentityCapacityWindow"/> (#6875), or null when no database was scanned in it.
    /// A database is judged by its own newest marker. The narrow read: this runs every sweep per server and judges only the columns, so it
    /// skips the listing of databases waiting or skipped that <see cref="DarlingIdentityCapacityReader.ReadAsync"/> adds.
    /// </summary>
    internal async Task<IdentityCapacityRead?> ReadIdentityCapacityAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var now = _utcNow();
        var alerted = _activeIdentityCapacity.GetValueOrDefault(Key(serverId));
        var read = await ReadWithOneRetryAsync(
            token => DarlingIdentityCapacityReader.ReadNewestScansAsync(
                postgres, serverId, DatabaseFilter.All, now - IdentityCapacityWindow, now, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, logger: _logger, alerted: alerted, cancellationToken: token),
            serverId, IdentityCapacityReadName, cancellationToken);
        /* #10247: a read whose every scanned database was left out (set OFFLINE, or dropped) still judged them, and judged them clean, so an open
           alert for them clears. A window with no scan at all judges nothing. */
        return read.HasScan || read.Omitted.Count > 0 ? read : null;
    }

    /// <summary>
    /// Edge-applies "Identity Capacity" (#6875): the same <see cref="IdentityCapacityMath.Grade"/> the tool and Viewer use,
    /// with days-left bars (#8818). Fires on a new bar, again on warning to critical, re-fires after the cooldown, and
    /// writes one "Cleared" row. A null <paramref name="read"/> judges nothing. Off unless
    /// <c>identity_capacity_enabled</c>. Excluded columns are not judged (#10154).
    /// </summary>
    internal async Task ApplyIdentityCapacityAsync(
        int serverId, string serverName, IdentityCapacityRead? read, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        if (IsStaleSweep(serverId, sweepGeneration) || !_settings.AlertsEnabled || !_identityCapacityEnabled() || read is null)
        {
            return;
        }

        var key = Key(serverId);
        var now = _utcNow();
        var globalWarning = Math.Clamp(_identityCapacityWarningPercent(), 1, 100);
        var globalCritical = Math.Clamp(_identityCapacityCriticalPercent(), globalWarning, 100);
        var hits = new List<(IdentityColumnFact Column, double Percent, string Band, string? Reason, int Warning, int Critical)>();
        foreach (var column in read.Columns)
        {
            /* #10154: an excluded column is managed by hand (gaps reused with IDENTITY_INSERT, the negative side in use), so its percent does not say
               the table is running out. It is not judged, so a server whose only column at a bar is excluded clears. */
            if (column.PercentUsed is not double percent || column.IsExcluded)
            {
                continue;
            }

            var warning = Math.Clamp(_resolveThreshold(DarlingThresholdKeys.IdentityCapacityWarning, key, column.DatabaseName, globalWarning), 1, 100);
            var critical = Math.Max(warning, Math.Clamp(_resolveThreshold(DarlingThresholdKeys.IdentityCapacityCritical, key, column.DatabaseName, globalCritical), 1, 100));
            /* #8818: the percent grade against this scope's bars and the days-left grade against the fixed days bars, the worse winning. */
            var graded = MutedGrade(IdentityCapacityMath.Grade(percent, column.Exhaustion?.DaysLeft, warning, critical), percent, warning, critical);
            if (graded.Band != IdentityCapacityMath.BandOk)
            {
                hits.Add((column, percent, graded.Band, graded.Reason, warning, critical));
            }
        }

        var judged = read.Databases.Select(d => d.DatabaseName).Concat(read.Omitted).ToHashSet(StringComparer.Ordinal);
        bool Unread(string name) => !judged.Contains(name);
        var waiting = StillWaiting(_activeIdentityCapacity, key, Unread);
        if (hits.Count > 0)
        {
            /* The worst first: critical before warning, then the fullest. A column banded on days can be less full than one banded on percent. */
            hits.Sort((a, b) => IdentityCapacityMath.Rank(b.Band).CompareTo(IdentityCapacityMath.Rank(a.Band)) is var byBand and not 0 ? byBand : b.Percent.CompareTo(a.Percent));
            var isCritical = hits.Any(h => h.Band == IdentityCapacityMath.BandCritical);
            waiting.UnionWith(hits.Select(h => h.Column.DatabaseName));
            _activeIdentityCapacity[key] = waiting;
            var seed = await SeedServerStateAsync(
                _lastIdentityCapacityAlert, key, serverId, IdentityCapacityMetric, sweepGeneration, cancellationToken, ranked: true);
            if (seed.Forgotten)
            {
                return;
            }

            if (seed.Seeded is { } seededFrom)
            {
                waiting.UnionWith(NamedAndUnread(seededFrom, Unread));
            }

            var decision = DecideStateAlert(_lastIdentityCapacityAlert, key, IdentityCapacityMetric, key, now, out var refire, severityRank: isCritical ? 2 : 1, server: (serverId, serverName));
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastIdentityCapacityAlert[key] = now;
                var worst = hits[0];
                var worstBar = worst.Band == IdentityCapacityMath.BandCritical ? worst.Critical : worst.Warning;
                var worstOnDays = worst.Reason == IdentityCapacityMath.ReasonDays && worst.Column.Exhaustion is not null;
                var worstDays = worstOnDays ? worst.Column.Exhaustion!.Value.DaysLeft : 0;
                var worstDaysBar = worst.Band == IdentityCapacityMath.BandCritical ? IdentityCapacityMath.CriticalDays : IdentityCapacityMath.WarningDays;
                var lines = hits.Take(IdentityCapacityDetailColumns).Select(h =>
                    $"{h.Column.DatabaseName}.{h.Column.SchemaName}.{h.Column.TableName}.{h.Column.ColumnName}: {h.Percent.ToString("F1", CultureInfo.InvariantCulture)}% used ({h.Band}{(h.Reason == IdentityCapacityMath.ReasonDays ? " on days left" : "")}), " +
                    (h.Column.Exhaustion is { } e
                        ? $"about {e.DaysLeft.ToString("F0", CultureInfo.InvariantCulture)} days to exhaustion."
                        : "days to exhaustion unknown."));
                var more = hits.Count > IdentityCapacityDetailColumns ? $" And {hits.Count - IdentityCapacityDetailColumns} more." : "";
                var delivery = await FireAsync(
                    key, serverName, IdentityCapacityMetric,
                    worstOnDays ? $"{worstDays.ToString("F1", CultureInfo.InvariantCulture)} days" : $"{worst.Percent.ToString("F1", CultureInfo.InvariantCulture)}%",
                    worstOnDays ? $"{worstDaysBar.ToString("F0", CultureInfo.InvariantCulture)} days" : $"{worstBar.ToString(CultureInfo.InvariantCulture)}%",
                    detail: StateRepeatNote(decision, refire) +
                        $"{CountText.Plural(hits.Count, "identity column")} on this server {(hits.Count == 1 ? "is" : "are")} near the end of {(hits.Count == 1 ? "its" : "their")} type. An identity column that runs out stops every insert into its table. " +
                        string.Join(" ", lines) + more,
                    severity: isCritical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                    shortMessage: $"{CountText.Plural(hits.Count, "identity column")} near the end of {(hits.Count == 1 ? "its" : "their")} type, fullest {worst.Column.DatabaseName}.{worst.Column.TableName}.{worst.Column.ColumnName} at {worst.Percent.ToString("F1", CultureInfo.InvariantCulture)}% used",
                    numericCurrentValue: worstOnDays ? worstDays : worst.Percent,
                    numericThresholdValue: worstOnDays ? worstDaysBar : worstBar,
                    cancellationToken,
                    context: new AlertContext { StandingFor = waiting.Order(StringComparer.Ordinal).ToList() });
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                NoteStateSend(IdentityCapacityMetric, key, delivery);
            }
        }
        else if (waiting.Count > 0)
        {
            _activeIdentityCapacity[key] = waiting;
        }
        else
        {
            if (_activeIdentityCapacity.TryRemove(key, out _))
            {
                _endedEpisodeChecked[StateRetryKey(IdentityCapacityMetric, key)] = true;
            }
            else
            {
                if (await ReadFireLeftOpenAsync(key, IdentityCapacityMetric, key, cancellationToken, (serverId, sweepGeneration)) is not { } leftOpen)
                {
                    return;
                }

                /* An alert from before the restart stands while a database it named is not judged. The seed stays undone, so the next
                   look at the bar takes the sent time and the severity from the history. */
                var named = NamedAndUnread(leftOpen, Unread).ToHashSet(StringComparer.Ordinal);
                if (named.Count > 0)
                {
                    _activeIdentityCapacity[key] = named;
                    /* The episode has not ended: after a Forget the history is read again. */
                    _endedEpisodeChecked.TryRemove(StateRetryKey(IdentityCapacityMetric, key), out _);
                    return;
                }
            }

            SawStateClear(IdentityCapacityMetric, key);
            EndStateAlert(_lastIdentityCapacityAlert, key, IdentityCapacityMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                key, serverName, IdentityCapacityMetric,
                "Identity Capacity Cleared", $"{serverName}: no identity column is at its warning bar"), cancellationToken);
        }
    }

    /* ---------------- connection lost / restored (connect-edge driven) ---------------- */

    internal const string ServerUnreachableMetric = "Server Unreachable";

    /// <summary>
    /// Applies one connect outcome and fires the edge: "Server Unreachable" only online to offline, "Server Restored" only
    /// offline to online, and the first outcome is a silent baseline unless it is online and an earlier process left a
    /// "Server Unreachable" open in the history, which sends the one "Server Restored". State is tracked even with alerts off, and only
    /// delivery is gated (master switch and <see cref="DarlingAlertSettings.NotifyConnectionChanges"/>).
    /// Delivery is failure-isolated so a throw cannot stop the fleet sweep. State advances first.
    /// </summary>
    public async Task ApplyConnectionOutcomeAsync(
        int serverId, string serverName, bool online, string? error, CancellationToken cancellationToken)
    {
        /* #4795: the server's generation, read before anything else. A send to a dead mail host can take 30
           seconds to fail, and a removal lands on another thread while it does. The state advanced below went with
           the removal, and whatever the send's answer would write when it returns (the down stamp, the retry due
           time) would land on the registration that takes the server's place, which has the same id: it is a hash
           of the storage name. Both delivery branches check the generation after their send. Removal and add both
           bump it, so a send that spans either is stale. */
        var generation = GenerationOf(serverId);
        var key = Key(serverId);
        var previous = _connectionState.TryGetValue(key, out var s) ? s : ConnectionState.Unknown;
        _connectionState[key] = online ? ConnectionState.Online : ConnectionState.Offline;

        /* Record that collection is now possible for this server this run — arms the consecutive-failure arm
           of the collection-stopped check (tracked regardless of the alerts switch, so re-enabling has a
           correct baseline). The staleness arm needs no arming: see JudgeCollectionStopped. */
        var endedUntold = false;
        var downSinceStart = !_hasBeenOnline.ContainsKey(key);
        if (online)
        {
            _hasBeenOnline[key] = true;

            /* #4795: an online observation ends the outage, and with it any retry still pending for a down alert
               that no channel delivered. Cleared here rather than inside the delivery gate below so a restore
               seen while alerts were off cannot leave the old outage's due time to fire a StillDown in the next. */
            endedUntold = EndRetries(_connectionRetries, key);
        }
        else
        {
            /* This process saw the outage itself, so its own offline-to-online edge reports the end. */
            _endedEpisodeChecked[StateRetryKey(ServerUnreachableMetric, key)] = true;
        }

        /* The shared policy (#1659) replaces the inline edge machine: same edge-only semantics by default,
           plus the two OPT-INs — announce a server already down on its first-ever attempt, and re-announce a
           standing outage every N minutes. One definition with Lite (ConnectionAlertPolicy), the
           SqlErrorClassification discipline. */
        /* #4732: the clock is read once, and that reading is both the policy's "now" and the "now" the retry's due
           time is clamped against, so a backward clock step cannot leave the still-down retry waiting out the step. */
        var nowUtc = _utcNow();
        var decision = ConnectionAlertPolicy.Decide(
            previousOnline: previous switch
            {
                ConnectionState.Online => true,
                ConnectionState.Offline => false,
                _ => null,
            },
            online,
            _notifyConnectionDownAtStartup(),
            _connectionRefireMinutes() is int refire && refire > 0 ? TimeSpan.FromMinutes(refire) : null,
            /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading, not waited out. */
            LastFiredStamp.TryGet(_lastConnectionDownAlertUtc, key, nowUtc, out var lastDown) ? lastDown : null,
            nowUtc,
            _connectionRetries.DueUtc(key, nowUtc));

        /* Delivery is gated on the master switch AND the connection-change notify toggle (V20); the state
           machine above already advanced, so toggling either off then back on resumes from the correct
           baseline rather than replaying a stale edge — the same "track always, deliver conditionally"
           posture the master switch already had. (The re-fire clock is stamped only on DELIVERY, below, so a
           suppressed decision does not consume the window.) */
        if (!_settings.AlertsEnabled || !_notifyConnectionChanges())
        {
            return;
        }

        /* Isolate the DELIVERY portion (the state machine already advanced above, so wrapping only the fire can
           never corrupt the edge). FireAsync's pre-deliver mute-check seam (_isAlertMuted → a mute rule's
           Matches()) is NOT internally isolated, and this method is called straight from the un-guarded sweep
           loop (DarlingWorker.TryConnectAsync) — whose OWN catch RE-CALLS this with online:false — so a throwing
           mute-check here would propagate out of that catch and stop collection for the whole fleet. Same
           isolation the sibling self-alerts use (EvaluateStoreAlertsAsync / EvaluateDiskPressureAsync).
           Cancellation still propagates. */
        try
        {
            /* #14646: a down alert that a digest rule's window held stays quiet while the window is open, then pages as a first one. */
            var hold = online ? HoldLook.None : LookAtHold(_connectionRetries, key, (serverId, serverName));
            if (hold == HoldLook.Held)
            {
                return;
            }

            if (hold == HoldLook.Due)
            {
                decision = ConnectionAlertDecision.Lost;
            }

            if (endedUntold && downSinceStart && !IsStaleSweep(serverId, generation))
            {
                /* An earlier process may have paged this outage. Every offline look marks the history as read, so the mark is taken
                   back. A failed read leaves it off, and then the recovery goes out: better than an incident left open. */
                var checkedKey = StateRetryKey(ServerUnreachableMetric, key);
                _endedEpisodeChecked.TryRemove(checkedKey, out _);
                var paged = await ReadFireLeftOpenAsync(key, ServerUnreachableMetric, key, cancellationToken, (serverId, generation));
                if (IsStaleSweep(serverId, generation))
                {
                    return;
                }

                endedUntold = paged is null && _endedEpisodeChecked.ContainsKey(checkedKey);
                _endedEpisodeChecked[checkedKey] = true;
            }

            if (endedUntold)
            {
                _lastConnectionDownAlertUtc.TryRemove(key, out _);
                _logger?.LogInformation("{Server} is reachable again. Its down alert was only held for the digest, so no recovery is sent", serverName);
                return;
            }

            var leftOpen = online && decision != ConnectionAlertDecision.Restored && !IsStaleSweep(serverId, generation)
                ? await ReadFireLeftOpenAsync(key, ServerUnreachableMetric, key, cancellationToken, (serverId, generation))
                : null;
            /* A down stamp means this process announced an outage itself, and that one's end is news. */
            if (leftOpen is not null && nowUtc - leftOpen.FireAtUtc > AlertHistoryStanding.OldOpenFireAge
                && !_lastConnectionDownAlertUtc.ContainsKey(key))
            {
                await RecordResolutionAsync(
                    new AlertResolution(key, serverName, ServerUnreachableMetric, "Server Restored", $"{serverName}: connection restored")
                    { ReachedNobody = true, EndedLongAgo = true },
                    cancellationToken);
            }
            else if (decision == ConnectionAlertDecision.Restored || leftOpen is not null)
            {
                /* Severity null → the shared AlertSeverity map renders "Server Restored" green/RESOLVED. */
                await FireAsync(
                    key, serverName, "Server Restored", "Online", "Online",
                    detail: $"{serverName}: connection restored",
                    severity: null,
                    shortMessage: "connection restored",
                    /* "Online" both sides. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                /* #4795: the removal already dropped this server's down stamp. Clearing it now would clear the
                   stamp of a registration that took its place and went down while this notice was sending. */
                if (IsStaleSweep(serverId, generation))
                {
                    return;
                }

                _lastConnectionDownAlertUtc.TryRemove(key, out _);
            }
            else if (decision is ConnectionAlertDecision.Lost
                     or ConnectionAlertDecision.AlreadyDownAtFirstSight
                     or ConnectionAlertDecision.StillDown)
            {
                /* Every down flavor delivers under the SAME "Server Unreachable" metric name — downstream
                   automation (the #1659 reporter's webhook-driven auto-heal loop) matches on it, and a
                   re-fire exists precisely to re-trigger that match. The detail says which flavor. */
                var reason = string.IsNullOrWhiteSpace(error) ? "Connection failed" : error!;
                /* #4795: with re-fire off a StillDown can only be the retry of an alert no channel delivered, and
                   "re-alerting every 0 min" would be false. With re-fire on the text stays as it was. */
                var detail = decision switch
                {
                    ConnectionAlertDecision.AlreadyDownAtFirstSight =>
                        $"Already unreachable when monitoring started: {reason}",
                    ConnectionAlertDecision.StillDown when _connectionRefireMinutes() <= 0 =>
                        $"Still unreachable (the previous alert reached no channel, so it is sent again): {reason}",
                    ConnectionAlertDecision.StillDown =>
                        $"Still unreachable (re-alerting every {_connectionRefireMinutes()} min): {reason}",
                    _ => reason,
                };
                var delivery = await FireAsync(
                    key, serverName, ServerUnreachableMetric, reason, "Online",
                    detail: detail,
                    severity: AlertSeverityLevel.Critical,
                    shortMessage: reason,
                    /* #1881: the value is the DRIVER'S error message, whose numbers are error codes and
                       timeouts ("Login timeout expired", "error 10060"). Whatever the parser found in one
                       was never a measurement of this server's reachability. */
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken);
                /* #4795: the server was removed (or removed and added again) while this was sending. What the
                   answer would record, the down stamp and a retry due time, belongs to the registration that was
                   forgotten, and Forget has cleared both already. Written now, they would make the next
                   registration's still-down pass send "the previous alert reached no channel" for an alert it
                   never had, or hold back the announcement its re-fire is about to make. */
                if (IsStaleSweep(serverId, generation))
                {
                    /* #14650: the pass that ends a removed server's alerts can have run before this alert was stored. Any other
                       open alert can be of the same server added again. */
                    await EndServerAsync(serverId, serverName, _utcNow(), cancellationToken, ServerUnreachableMetric);
                    return;
                }

                NoteRetrySend(
                    _connectionRetries, key, ServerUnreachableMetric, delivery,
                    toldBefore: _toldAlerts.ContainsKey((_connectionRetries, key)));
                if (delivery?.HeldFor is null)
                {
                    _lastConnectionDownAlertUtc[key] = _utcNow();
                }
            }
            /* None → steady state or silent baseline. */
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the DELIVERY path, not a condition read. */
            _logger?.LogError(ex, "[{Server}] Connection-change self-alert delivery failed: {Message}", serverName, ex.Message);
        }
    }

    /* ---------------- Availability Group health (#991, store-polled) ---------------- */

    /* The readings, the AgSyncJudgement outcome and the pure decisions (IsFailover, DecideConnection,
       DecideSuspension, JudgeSync) all moved to PerformanceMonitor.Common.AgAlertPolicy so Lite judges by
       the identical rules (#1696). What stays here is what is genuinely Darling-shaped: the per-grain edge
       STATE, the store reads, the cooldown, and delivery through the shared deliverer. */

    /// <summary>
    /// The replica-grain AG conditions: failover (role_desc changed) and disconnected/reconnected. First sighting is a
    /// silent baseline, and a NULL state is skipped so WSFC quorum loss cannot alert every replica at once. Gated on the
    /// master switch and <c>notify_ag_health</c>.
    /// </summary>
    /// <param name="sweepGeneration">#4795: if stale, the server was forgotten since, so nothing is claimed or sent.</param>
    internal async Task ApplyAgReplicaHealthAsync(
        int serverId,
        string serverName,
        IReadOnlyList<AgReplicaReading> replicas,
        CancellationToken cancellationToken,
        int? sweepGeneration = null,
        DateTime? snapshotUtc = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        /* #13889: after a failover the old primary reports only itself, and its claims on the other replicas would keep the new
           primary from judging them. */
        ReleaseUnreported(
            _agAuthority, serverId, replicas.Select(r => AgClaimKey(serverId, r.AgName, r.GroupId, r.ReplicaServerName)).ToHashSet(StringComparer.Ordinal));

        foreach (var replica in replicas)
        {
            /* #4795: checked per replica, not once, because the loop waits on each delivery and the removal can
               land in between; the next replica would otherwise claim the group for a server that is gone. */
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            /* #1696 fleet-side de-dup: one monitored server judges each AG, so a fully-monitored 3-node AG
               reports a failover ONCE instead of once per node that can see it. A server with a strictly
               better vantage takes over — a secondary yielding to the primary, whose view is the only
               complete one. The state key drops serverId for the same reason: whoever is authoritative
               reads and writes the SAME edge state, so authority moving cannot re-baseline and lose an
               alert, and cannot double-fire one either. */
            if (!IsAuthoritativeFor(serverId, replica, replicas, snapshotUtc ?? _utcNow()))
            {
                continue;
            }

            var key = AgReplicaKey(serverId, replica);

            /* --- 1. Failover: the role changed since we last looked. --- */
            if (!string.IsNullOrEmpty(replica.RoleDesc))
            {
                _agReplicaRole.TryGetValue(key, out var previousRole);
                bool failover = AgAlertPolicy.IsFailover(previousRole, replica.RoleDesc);

                /* #4795: a failover is an edge, and the role marker moves to the new role before the send. When
                   every channel failed the marker goes back to the prior role (below), so the next sweep sees the
                   change again; until the failed-send delay is up the marker is left alone and the edge held back,
                   so a lasting channel failure is tried at 1, 2, 4 ... minutes rather than on every sweep. */
                var failoverRetryKey = AgRetryKey(AgFailoverMetric, key);
                bool failoverHeld = failover && _agRetries.RetryPending(failoverRetryKey, _utcNow());
                if (!failoverHeld)
                {
                    _agReplicaRole[key] = replica.RoleDesc;
                }

                if (!failover)
                {
                    _agRetries.Clear(failoverRetryKey);
                }

                /* #3653 A5 asked whether this edge should also forget the server's delta baselines
                   (_deltas.ClearServer), and the answer is no, deliberately. Two reasons, both about WHICH
                   server. First, this edge fires from the AUTHORITATIVE vantage for the AG (#1696 de-dup above),
                   which is a monitored connection that can SEE the role change — not necessarily the one whose
                   counters moved; `serverId` here names the observer. Second, a role change is a fact about a
                   replica, not about which instance a connection reaches: a registration pointed at a node
                   directly keeps reading that node's cumulative DMVs through the failover, the counters are
                   continuous, and forgetting them would throw one honest interval away on every replica of the
                   AG at the moment the charts matter most. The registration that DOES change instance — one
                   pointed at the listener — reports a different @@SERVERNAME and sqlserver_start_time after the
                   failover, and that pair is what the identity-epoch carrier (CpuUtilizationCollector ->
                   ServerEpoch) compares every minute against the persisted one; the forget happens there, on
                   the server whose counters actually moved, and this edge stays an alert about a role. */
                if (failover && !failoverHeld)
                {
                    var subject = AgAlertContexts.FailoverSubject(replica.AgName);
                    var failoverDelivery = await FireAsync(
                        Key(serverId), serverName, AgFailoverMetric, replica.RoleDesc, previousRole!,
                        detail: $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} changed " +
                            $"role from {previousRole} to {replica.RoleDesc}. A role change is either a failover somebody " +
                            "performed or an automatic one the cluster performed after a health-check timeout. If nobody " +
                            "initiated it, the previous primary had a problem worth finding. Confirm the new primary is the " +
                            "node you want serving the workload, check the WSFC cluster log for the failover reason, and " +
                            "verify that backups, index maintenance and integrity checks run against the new primary.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: $"{replica.ReplicaServerName} in AG {replica.AgName} changed role from " +
                            $"{previousRole} to {replica.RoleDesc}",
                        /* Role descs both sides ("SECONDARY" -> "PRIMARY"). */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: Keyed(new AlertContext(), serverId, AgFailoverMetric, subject),
                        subject: subject);
                    if (NoteRetrySend(_agRetries, failoverRetryKey, AgFailoverMetric, failoverDelivery))
                    {
                        /* IsFailover is true only with a known prior role, so this puts back a real value. */
                        _agReplicaRole[key] = previousRole!;
                    }
                }
            }

            /* --- 2. Disconnected / reconnected. --- */
            if (!string.IsNullOrEmpty(replica.ConnectedStateDesc))
            {
                _agReplicaConnectedState.TryGetValue(key, out var previousState);

                /* #12592: the last state is only in memory, so a replica that came back while the service was down reads as a
                   first sighting. An open disconnect in the history makes it the reconnect it is. #13872: one still
                   disconnected raises nothing here, and only the identity of its open incident is kept. */
                bool reconnectedUnseen = false;
                if (_agReplicaBaselined.TryAdd(key, true)
                    && previousState is null
                    && await OpenAgDisconnectIdentityAsync(serverId, replica) is { } openIdentity)
                {
                    _agOpenDisconnectIdentity[key] = openIdentity;
                    _toldAlerts[(_agRetries, AgRetryKey(AgReplicaDisconnectedMetric, key))] = true;
                    if (string.Equals(replica.ConnectedStateDesc, "CONNECTED", StringComparison.OrdinalIgnoreCase))
                    {
                        previousState = "DISCONNECTED";
                        reconnectedUnseen = true;
                    }
                }

                var incident = AgAlertContexts.ForReplica(replica.AgName, replica.ReplicaServerName, replica.GroupId);
                if (_agOpenDisconnectIdentity.TryGetValue(key, out var sentUnder))
                {
                    incident.AgReplicaIdentity = sentUnder;
                }

                /* #1696 (V37): "AG Replica Disconnected" was a pure edge, so a replica that stayed
                   disconnected for a week announced it ONCE. The #1659 treatment: re-announce every N
                   minutes while it is still down (0 = off, the shipped default, so nothing starts
                   re-alerting on upgrade). Re-fires deliver under the SAME metric name, because webhook
                   automation keyed on it is exactly what a re-fire exists to re-trigger.

                   #2426 moved the combined decision into the shared policy rather than leaving it as an
                   expression here: Lite grew the same knob, and the parts with sharp corners — a re-fire
                   must not double up with the edge that just fired, and an unrecognized state string must
                   not count as down — are precisely the parts that drift when written twice. What stays
                   here is what is genuinely this app's: the stamp, and the delivery it is stamped on. */
                int refireMinutes = _agDisconnectRefireMinutes();
                var disconnectRetryKey = AgRetryKey(AgReplicaDisconnectedMetric, key);
                /* #4732: one clock reading is the policy's "now" and the "now" the retry's due time is clamped against. */
                var nowUtc = _utcNow();
                var connection = AgAlertPolicy.DecideConnection(
                    previousState,
                    replica.ConnectedStateDesc,
                    refireMinutes > 0 ? TimeSpan.FromMinutes(refireMinutes) : null,
                    /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading, not waited out. */
                    LastFiredStamp.TryGet(_lastAgDisconnectAlert, key, nowUtc, out var lastDown) ? lastDown : (DateTime?)null,
                    nowUtc,
                    _agRetries.DueUtc(disconnectRetryKey, nowUtc));
                if (connection != AgConnectionDecision.Reconnected && LookAtHold(_agRetries, disconnectRetryKey, (serverId, serverName)) is var hold and not HoldLook.None
                    && string.Equals(replica.ConnectedStateDesc, "DISCONNECTED", StringComparison.OrdinalIgnoreCase))
                {
                    connection = hold == HoldLook.Due ? AgConnectionDecision.Disconnected : AgConnectionDecision.None;
                }

                _agReplicaConnectedState[key] = replica.ConnectedStateDesc;

                bool stillDisconnected = connection == AgConnectionDecision.StillDisconnected;

                if (connection == AgConnectionDecision.Disconnected || stillDisconnected)
                {
                    /* #2426: the re-fire says so in the DETAIL, not only in the short message. ShortMessage is
                       the interactive toast body and reaches neither the history row nor the email —
                       DarlingAlertDeliverer forwards DetailText — so an operator opening Alert Detail on the
                       sixth re-announcement read text byte-identical to the first notice, which is precisely
                       the "a week-long outage reads like a blip" problem this knob exists to end. The
                       connection re-fire above already bakes it into detail; this is its AG twin, worded to
                       match Lite's so the two SKUs' history rows say the same thing. */
                    /* #4795: with re-fire off a still-disconnected decision can only be the retry of an alert no
                       channel delivered, and "re-alerting every 0 min" would be false. */
                    var opening = stillDisconnected
                        ? refireMinutes <= 0
                            ? $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is STILL " +
                                "DISCONNECTED from the primary (the previous alert reached no channel, so it is sent again)."
                            : $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is STILL " +
                                $"DISCONNECTED from the primary (re-alerting every {refireMinutes.ToString(CultureInfo.InvariantCulture)} min)."
                        : $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is DISCONNECTED " +
                            "from the primary.";

                    _agOpenDisconnectIdentity[key] = incident.AgReplicaIdentity!;
                    var disconnectDelivery = await FireAsync(
                        Key(serverId), serverName, AgReplicaDisconnectedMetric, replica.ConnectedStateDesc, "CONNECTED",
                        detail: opening +
                            " A disconnected replica receives no log at all, so it falls " +
                            "further behind every second and cannot be failed over to without losing whatever the primary " +
                            "has committed since. If it is a synchronous-commit replica, the primary also loses its " +
                            "automatic-failover partner. Check the replica's SQL Server service, the availability endpoint " +
                            "(TCP 5022 by default) and its firewall rule, the WSFC quorum, and the network between the nodes.",
                        severity: AlertSeverityLevel.Critical,
                        shortMessage: stillDisconnected
                            ? $"{replica.ReplicaServerName} in AG {replica.AgName} is STILL disconnected from the primary"
                            : $"{replica.ReplicaServerName} in AG {replica.AgName} is disconnected from the primary",
                        /* Connected-state descs both sides ("DISCONNECTED" against "CONNECTED"). */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        /* The pair's incident identity rides BOTH edges, so a PagerDuty resolve lands on the
                           same per-replica key the firing's trigger opened. Trailing optional, so every other
                           FireAsync call site (and the tests that pin them) stays untouched. */
                        context: incident);
                    if (disconnectDelivery?.HeldFor is null)
                    {
                        _openAlertServers.Fired(AgReplicaDisconnectedMetric, key, serverId, serverName);
                    }

                    /* Stamped on DELIVERY, never on the decision: an alert suppressed by the master switch
                       must not consume the re-fire window (the #1659 discipline). #4795: nor one no channel
                       delivered — that alert is due again after the failed-send delay (the tracker, which also
                       holds it back until then), and the window opens on the send that gets through. */
                    if (!NoteRetrySend(
                            _agRetries, disconnectRetryKey, AgReplicaDisconnectedMetric, disconnectDelivery,
                            toldBefore: _toldAlerts.ContainsKey((_agRetries, disconnectRetryKey)))
                        && disconnectDelivery?.HeldFor is null)
                    {
                        _lastAgDisconnectAlert[key] = _utcNow();
                    }
                }
                else if (connection == AgConnectionDecision.Reconnected)
                {
                    /* #4795: the notice is not retried, and the outage it closes has nothing left to retry. */
                    var endedUntold = EndRetries(_agRetries, disconnectRetryKey);

                    /* Severity null → the shared AlertSeverity map renders the reconnect green/RESOLVED, the same
                       treatment "Server Restored" gets on the connect edge. */
                    foreach (var (firedId, firedName) in _openAlertServers.Take(AgReplicaDisconnectedMetric, key, serverId, serverName))
                    {
                        if (endedUntold)
                        {
                            continue;
                        }

                        await FireAsync(
                            Key(firedId), firedName, AgReplicaReconnectedMetric, replica.ConnectedStateDesc, "CONNECTED",
                            detail: $"Availability Group '{replica.AgName}': replica {replica.ReplicaServerName} is connected " +
                                "to the primary again. It is still behind by whatever accumulated while it was gone. Watch the " +
                                "send and redo queues until they drain before you count it as a failover target again." +
                                (reconnectedUnseen ? AgAlertContexts.ReconnectTimeUnknownNote : ""),
                            severity: null,
                            shortMessage: $"{replica.ReplicaServerName} in AG {replica.AgName} reconnected",
                            numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                            cancellationToken,
                            /* Same incident identity as the firing, on both edges: the pair is one incident. */
                            context: incident);
                    }

                    _agOpenDisconnectIdentity.TryRemove(key, out _);
                    _lastAgDisconnectAlert.TryRemove(key, out _);
                }
            }
        }
    }

    /// <summary>#12592: the identity the replica's unanswered "AG Replica Disconnected" in the history before this start was sent
    /// under, or null when there is none. The
    /// read covers every server, because a replica's state does not depend on which server reports it: one server can have written
    /// the disconnect and another be the first to report after the start. One bounded read per process start. A failed read is kept
    /// as empty (the silent baseline) and is not retried.</summary>
    private async Task<string?> OpenAgDisconnectIdentityAsync(int serverId, AgReplicaReading replica)
    {
        /* Servers are swept in parallel: the Lazy makes one read of it, and the others wait for that one. */
        var read = LazyInitializer.EnsureInitialized(
            ref _agDisconnectStanding, () => new Lazy<Task<AlertHistoryStanding>>(() => ReadAgDisconnectStandingAsync(serverId)));

        return AgAlertContexts.OpenReplicaDisconnectIdentity(
            await read.Value, replica.AgName, replica.ReplicaServerName, replica.GroupId);
    }

    /// <summary>#12592: the read behind <see cref="OpenAgDisconnectIdentityAsync"/>. <paramref name="serverId"/> is the server whose
    /// sweep asked, for the failure's log line and read-failure count.</summary>
    private async Task<AlertHistoryStanding> ReadAgDisconnectStandingAsync(int serverId)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            return await _historyStore.GetStandingAcrossServersAsync(
                AgReplicaDisconnectedMetric, new[] { AgReplicaReconnectedMetric },
                _serviceStartUtc - AgAlertContexts.ReplicaDisconnectLookBack, _serviceStartUtc);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open AG Replica Disconnected incidents from alert history, asked for server {ServerId}, after {ElapsedMs} ms; a replica that reconnected while the service was down is not announced: {Message}", serverId, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(Key(serverId), "AG replica disconnect seed self-alert", readClock.ElapsedMilliseconds);
            return AlertHistoryStanding.Empty;
        }
    }

    /// <summary>
    /// The database-grain AG conditions, per ag+database+replica: suspended (first sighting silent) and sync fell behind.
    /// Recovery fires only for a database measured as caught up (<see cref="AgSyncJudgement"/>), because a suspend or a
    /// quorum-loss NULL also stops a breach. An absent row is no signal. Gated on the master switch and
    /// <c>notify_ag_health</c>.
    /// </summary>
    /// <param name="sweepGeneration">#4795: as on <see cref="ApplyAgReplicaHealthAsync"/>.</param>
    internal async Task ApplyAgDatabaseHealthAsync(
        int serverId,
        string serverName,
        IReadOnlyList<AgDatabaseReading> databases,
        CancellationToken cancellationToken,
        int? sweepGeneration = null,
        DateTime? snapshotUtc = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        var now = _utcNow();
        int lagThresholdSeconds = _agLagAlertSeconds();
        long redoThresholdKb = _agRedoQueueAlertKb();
        var measuredCaughtUp = new Dictionary<string, AgDatabaseReading>(StringComparer.Ordinal);

        foreach (var database in databases)
        {
            /* #4795: checked per database, for the same reason as the replica grain's loop. */
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            /* Same #1696 de-dup as the replica grain: without it a fully-monitored 3-node AG reports the
               same database's lag once per node. */
            if (!IsAuthoritativeFor(serverId, database, snapshotUtc ?? _utcNow()))
            {
                continue;
            }

            var key = AgDatabaseKey(serverId, database);
            var subject = AgAlertContexts.DatabaseSubject(database.AgName, database.DatabaseName, database.ReplicaServerName);

            /* --- 3. Data movement suspended (edge). --- */
            if (database.IsSuspended is bool suspended)
            {
                bool seen = _agDatabaseSuspended.TryGetValue(key, out var wasSuspended);
                AlertHistoryFire? open = null;

                /* An open alert in the history makes the first reading after a start a continuation: a database that resumed while the
                   service was down still gets its end. The marker holds no time, so the seeded stamp is not kept. */
                if (!seen)
                {
                    open = await SeedStandingStateAsync(
                        new ConcurrentDictionary<string, DateTime>(), key, key, Key(serverId), AgDatabaseSuspendedMetric, cancellationToken,
                        ownsRow: context => AgAlertContexts.OwnsDatabaseFire(context, database.AgName, database.DatabaseName, database.ReplicaServerName),
                        ownsClear: clear => AgAlertContexts.OwnsResumedClear(clear.DetailText, database.AgName, database.DatabaseName, database.ReplicaServerName),
                        sweep: (serverId, sweepGeneration));
                    if (IsStaleSweep(serverId, sweepGeneration))
                    {
                        return;
                    }
                }

                if (open is not null)
                {
                    (seen, wasSuspended) = (true, true);
                    NoteIfEndedLongAgo(AgDatabaseSuspendedMetric, key, serverId, open, stands: suspended);
                    _openAlertServers.Fired(AgDatabaseSuspendedMetric, key, serverId, serverName);
                }

                var suspension = AgAlertPolicy.DecideSuspension(seen ? wasSuspended : null, suspended);

                /* #4795: the same put-back-and-hold as the failover edge above. The suspended marker moves
                   before the send; when every channel failed it goes back to the prior value, and until the
                   failed-send delay is up it is left alone and the edge held back. */
                var suspendedRetryKey = AgRetryKey(AgDatabaseSuspendedMetric, key);
                if (!suspended)
                {
                    EndRetries(_agRetries, suspendedRetryKey);
                }
                else if (LookAtHold(_agRetries, suspendedRetryKey, (serverId, serverName)) == HoldLook.Due)
                {
                    /* The window that held the alert is over, so this look is the edge, also for the marker a failed send puts back. */
                    wasSuspended = false;
                    suspension = AgSuspensionDecision.Suspended;
                }

                bool suspensionHeld = suspension == AgSuspensionDecision.Suspended
                    && _agRetries.RetryPending(suspendedRetryKey, now);
                if (!suspensionHeld)
                {
                    _agDatabaseSuspended[key] = suspended;
                }

                if (suspension != AgSuspensionDecision.Suspended)
                {
                    _agRetries.Clear(suspendedRetryKey);
                }

                if (suspension == AgSuspensionDecision.Suspended && !suspensionHeld)
                {
                    var suspendReason = string.IsNullOrWhiteSpace(database.SuspendReasonDesc)
                        ? "no reason reported"
                        : database.SuspendReasonDesc!;
                    var suspendedDelivery = await FireAsync(
                        Key(serverId), serverName, AgDatabaseSuspendedMetric, suspendReason, "SYNCHRONIZING",
                        detail: $"Availability Group '{database.AgName}': data movement for database " +
                            $"{database.DatabaseName} on replica {database.ReplicaServerName} is SUSPENDED " +
                            $"({suspendReason}). While movement is suspended the secondary receives nothing AND the " +
                            "primary cannot truncate its transaction log, so the primary's log grows until its disk " +
                            "fills. This is a primary-side outage risk, not just a secondary-side one. Fix the " +
                            "underlying cause, then resume it with ALTER DATABASE " +
                            $"[{database.DatabaseName.Replace("]", "]]")}] SET HADR RESUME.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: $"Data movement for {database.DatabaseName} in AG {database.AgName} is " +
                            $"suspended ({suspendReason})",
                        /* suspend_reason_desc against "SYNCHRONIZING". */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: Keyed(
                            AgDatabaseContext(database, ("Suspend Reason", suspendReason)), serverId, AgDatabaseSuspendedMetric, subject),
                        subject: subject);
                    if (NoteRetrySend(_agRetries, suspendedRetryKey, AgDatabaseSuspendedMetric, suspendedDelivery))
                    {
                        RestoreMarker(_agDatabaseSuspended, key, seen ? wasSuspended : (bool?)null);
                    }
                    else
                    {
                        _openAlertServers.Fired(AgDatabaseSuspendedMetric, key, serverId, serverName);
                    }
                }
                else if (suspension == AgSuspensionDecision.Resumed)
                {
                    await RecordRecoveryAsync(
                        AgDatabaseSuspendedMetric, key, serverId, serverName,
                        AgDataMovementResumedMetric,
                        $"data movement for {database.DatabaseName} in AG {database.AgName} on replica " +
                        $"{database.ReplicaServerName} has resumed",
                        subject, cancellationToken);
                }
            }

            /* --- 4. Sync fell behind (standing condition). --- */
            var judgement = AgAlertPolicy.JudgeSync(database, lagThresholdSeconds, redoThresholdKb, out var behindReason);
            if (judgement == AgSyncJudgement.CaughtUp)
            {
                measuredCaughtUp[key] = database;
            }
            else if (judgement == AgSyncJudgement.Behind)
            {
                /* #7068: seeded from the newest open row whose context names this AG, database and replica, and closed only by a
                   recovery that names them too: two databases behind on one server each stay quiet from their own row. */
                var open = await SeedStandingStateAsync(
                    _lastAgSyncBehindAlert, key, key, Key(serverId), AgSyncFellBehindMetric, cancellationToken,
                    ownsRow: context => AgAlertContexts.OwnsDatabaseFire(context, database.AgName, database.DatabaseName, database.ReplicaServerName),
                    ownsClear: clear => AgAlertContexts.OwnsSyncClear(clear.DetailText, database.AgName, database.DatabaseName, database.ReplicaServerName),
                    sweep: (serverId, sweepGeneration));
                if (IsStaleSweep(serverId, sweepGeneration))
                {
                    return;
                }

                _activeAgSyncBehind[key] = true;
                if (open is not null)
                {
                    _openAlertServers.Fired(AgSyncFellBehindMetric, key, serverId, serverName);
                }

                /* #5493: a state alert (see ApplyCaptureDownAsync); the grain's stamp is the AG database's key. */
                var syncDecision = DecideStateAlert(_lastAgSyncBehindAlert, key, AgSyncFellBehindMetric, key, now, out var syncRefire, server: (serverId, serverName));
                if (syncDecision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastAgSyncBehindAlert[key] = now;
                    var delivery = await FireAsync(
                        Key(serverId), serverName, AgSyncFellBehindMetric, behindReason, "caught up",
                        detail: StateRepeatNote(syncDecision, syncRefire) + behindReason + " A secondary that trails the primary is a data-loss window: an " +
                            "automatic failover cannot complete until it catches up, and a forced failover throws away " +
                            "everything still queued. Look at the network throughput between the replicas, the " +
                            "secondary's redo thread (it is single-threaded per database on older versions and is " +
                            "easily starved by CPU or storage latency on the secondary), and whether something on the " +
                            "primary (an index rebuild, a bulk load, a long transaction) is generating log faster " +
                            "than the secondary can consume it. Read the figures for what they measure: the lag " +
                            "seconds are how STALE the secondary's last hardened log is, not how much data is queued " +
                            "behind it, so on a quiet group a large value can simply mean nothing has been written " +
                            "recently. While data movement is suspended the redo queue is frozen at its last reading, " +
                            "and log_send_queue_size, the actual backlog measure, reports nothing at all.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: behindReason,
                        /* #1881: JudgeSync's reason is prose that breaches on EITHER lag seconds OR redo-queue
                           KB, so the number the parser lifted out of it meant seconds on some rows and
                           kilobytes on others — and on an AG or database whose name carries a digit
                           ("Sales2024"), neither. #1846 already classified this metric state-only for exactly
                           that reason; this is the write side finally agreeing with it. */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: Keyed(AgDatabaseContext(database), serverId, AgSyncFellBehindMetric, subject),
                        subject: subject);
                    NoteStateSend(AgSyncFellBehindMetric, key, delivery);
                    _openAlertServers.Fired(AgSyncFellBehindMetric, key, serverId, serverName);
                }
            }
        }

        /* Recovery is driven off the databases this sweep MEASURED as caught up — never off "everything tracked
           that did not breach". Those are different sets, and the difference is the bug: a lagging database that
           becomes SUSPENDED, or whose columns go NULL under quorum loss, stops breaching without recovering, so
           the looser rule would announce "has caught up with the primary" in the same sweep that reports it
           suspended. Iterating the measured set also makes cross-server resolution structurally impossible —
           every key in it came from THIS server's snapshot — rather than something a prefix check has to catch. */
        foreach (var (key, database) in measuredCaughtUp)
        {
            /* #12638: an open row for a database first seen caught up means it recovered while the service was down, so the
               recovery below is written to close the row. */
            var open = await SeedStandingStateAsync(
                _lastAgSyncBehindAlert, key, key, Key(serverId), AgSyncFellBehindMetric, cancellationToken,
                ownsRow: context => AgAlertContexts.OwnsDatabaseFire(context, database.AgName, database.DatabaseName, database.ReplicaServerName),
                ownsClear: clear => AgAlertContexts.OwnsSyncClear(clear.DetailText, database.AgName, database.DatabaseName, database.ReplicaServerName),
                sweep: (serverId, sweepGeneration));
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            if (open is not null)
            {
                _activeAgSyncBehind[key] = true;
                NoteIfEndedLongAgo(AgSyncFellBehindMetric, key, serverId, open, stands: false);
            }

            SawStateClear(AgSyncFellBehindMetric, key);
            EndStateAlert(_lastAgSyncBehindAlert, key, AgSyncFellBehindMetric, key);
            if (_activeAgSyncBehind.TryRemove(key, out _))
            {
                await RecordRecoveryAsync(
                    AgSyncFellBehindMetric, key, serverId, serverName,
                    "AG Sync Recovered",
                    $"database {database.DatabaseName} in AG {database.AgName} on replica " +
                    $"{database.ReplicaServerName} has caught up with the primary",
                    AgAlertContexts.DatabaseSubject(database.AgName, database.DatabaseName, database.ReplicaServerName),
                    cancellationToken);
            }
        }
    }

    /// <summary>
    /// The distributed AG link alerts (#12342), per link. Only the authoritative server judges a link
    /// (<see cref="IsDagAuthoritativeFor(int, string, string, IReadOnlyList{DagLinkReading}, DateTime)"/>), so each link alerts
    /// once. A NULL or unknown state neither fires nor clears. Gated on the master switch and <c>notify_ag_health</c>.
    /// </summary>
    internal async Task ApplyDagLinkHealthAsync(
        int serverId,
        string serverName,
        IReadOnlyList<DagLinkReading> links,
        CancellationToken cancellationToken,
        int? sweepGeneration = null,
        DateTime? snapshotUtc = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        ReleaseUnreportedDagLinks(serverId, links);

        foreach (var link in links)
        {
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            var key = _dagLinkKeys.For(serverId, link.DagName, link.MemberAgName, link.EndpointUrl);
            if (!IsDagAuthoritativeFor(serverId, key, link.DagName, links, snapshotUtc ?? _utcNow()))
            {
                continue;
            }

            var now = _utcNow();
            var subject = AgAlertContexts.LinkSubject(link.DagName, link.MemberAgName);

            /* --- 1. Disconnected. --- */
            if (!string.IsNullOrEmpty(link.ConnectedStateDesc))
            {
                if (!await TakeOverDagAlertAsync(
                        _activeDagDisconnected, _lastDagDisconnectAlert, DagLinkDisconnectedMetric, key, serverId, serverName, link.DagName, link.MemberAgName,
                        DagAlertPolicy.IsDisconnected(link.ConnectedStateDesc), sweepGeneration, cancellationToken))
                {
                    continue;
                }

                if (DagAlertPolicy.IsDisconnected(link.ConnectedStateDesc))
                {
                    _activeDagDisconnected[key] = true;
                    var decision = DecideStateAlert(
                        _lastDagDisconnectAlert, key, DagLinkDisconnectedMetric, key, now, out var refire,
                        refireMinutesOverride: Math.Max(0, _agDisconnectRefireMinutes()), server: (serverId, serverName));
                    if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                    {
                        _lastDagDisconnectAlert[key] = now;
                        bool still = decision == ConnectionAlertDecision.StillDown;
                        var delivery = await FireAsync(
                            Key(serverId), serverName, DagLinkDisconnectedMetric, link.ConnectedStateDesc!, "CONNECTED",
                            detail: DagAlertPolicy.DisconnectDetail(link, DagAlertPolicy.DisconnectOpening(link, still, refire)),
                            severity: AlertSeverityLevel.Critical,
                            shortMessage: DagAlertPolicy.DisconnectShort(link, still),
                            numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                            cancellationToken,
                            context: Keyed(AgAlertContexts.ForLink(link.DagName, link.MemberAgName), serverId, DagLinkDisconnectedMetric, subject),
                            subject: subject);
                        NoteStateSend(DagLinkDisconnectedMetric, key, delivery);
                        _openAlertServers.Fired(DagLinkDisconnectedMetric, key, serverId, serverName);
                    }
                }
                else
                {
                    EndStateAlert(_lastDagDisconnectAlert, key, DagLinkDisconnectedMetric, key);
                    if (_activeDagDisconnected.TryRemove(key, out _))
                    {
                        await RecordRecoveryAsync(
                            DagLinkDisconnectedMetric, key, serverId, serverName, DagAlertPolicy.LinkReconnectedMetric,
                            DagAlertPolicy.ReconnectedDetail(link.DagName, link.MemberAgName), subject, cancellationToken);
                    }
                }
            }

            /* --- 2. Synchronization health. --- */
            var health = DagAlertPolicy.JudgeHealth(link.SynchronizationHealthDesc);
            if (health is DagHealthJudgement.Unhealthy or DagHealthJudgement.Healthy
                && !await TakeOverDagAlertAsync(
                    _activeDagNotHealthy, _lastDagNotHealthyAlert, DagLinkNotHealthyMetric, key, serverId, serverName, link.DagName,
                    link.MemberAgName, health == DagHealthJudgement.Unhealthy, sweepGeneration, cancellationToken))
            {
                continue;
            }

            if (health == DagHealthJudgement.Unhealthy)
            {
                _activeDagNotHealthy[key] = true;
                var decision = DecideStateAlert(_lastDagNotHealthyAlert, key, DagLinkNotHealthyMetric, key, now, out var refire, server: (serverId, serverName));
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastDagNotHealthyAlert[key] = now;
                    var delivery = await FireAsync(
                        Key(serverId), serverName, DagLinkNotHealthyMetric, link.SynchronizationHealthDesc!, "HEALTHY",
                        detail: DagAlertPolicy.NotHealthyDetail(link, decision == ConnectionAlertDecision.StillDown, refire),
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: DagAlertPolicy.NotHealthyShort(link),
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: Keyed(AgAlertContexts.ForLink(link.DagName, link.MemberAgName), serverId, DagLinkNotHealthyMetric, subject),
                        subject: subject);
                    NoteStateSend(DagLinkNotHealthyMetric, key, delivery);
                    _openAlertServers.Fired(DagLinkNotHealthyMetric, key, serverId, serverName);
                }
            }
            else if (health == DagHealthJudgement.Healthy)
            {
                EndStateAlert(_lastDagNotHealthyAlert, key, DagLinkNotHealthyMetric, key);
                if (_activeDagNotHealthy.TryRemove(key, out _))
                {
                    await RecordRecoveryAsync(
                        DagLinkNotHealthyMetric, key, serverId, serverName, DagAlertPolicy.LinkHealthyMetric,
                        DagAlertPolicy.HealthyAgainDetail(link.DagName, link.MemberAgName), subject, cancellationToken);
                }
            }

            if (DagAlertPolicy.IsOwnGlobalPrimary(link))
            {
                await EndDagLagAsync(
                    key, serverId, serverName, link.DagName, link.MemberAgName, subject, snapshotUtc ?? now, sweepGeneration, cancellationToken);
            }
        }
    }

    /// <summary>
    /// The database grain of the distributed AG alerts (#12342): "Distributed AG Lag" fires when the worst
    /// <c>secondary_lag_seconds</c> on a link reaches <c>ag_lag_alert_seconds</c> (0 = off) and recovers once the link is measured
    /// under it. Only the newest snapshot counts. This defers to the incumbent the link grain chose, or claims the link at the
    /// weakest vantage when nothing has.
    /// </summary>
    internal async Task ApplyDagLagAsync(
        int serverId,
        string serverName,
        IReadOnlyList<DagLagReading> databases,
        CancellationToken cancellationToken,
        int? sweepGeneration = null,
        DateTime? snapshotUtc = null)
    {
        if (!_settings.AlertsEnabled || !_notifyAgHealth())
        {
            return;
        }

        int threshold = _agLagAlertSeconds();
        var now = _utcNow();
        foreach (var group in databases.GroupBy(d => DagAlertPolicy.LinkKey(d.DagName, d.MemberAgName), StringComparer.Ordinal))
        {
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return;
            }

            var first = group.First();
            var key = _dagLinkKeys.Last(serverId, first.DagName, first.MemberAgName);
            if (!IsDagAuthoritativeFor(serverId, key, snapshotUtc ?? _utcNow()))
            {
                continue;
            }

            var subject = AgAlertContexts.LinkSubject(first.DagName, first.MemberAgName);
            var judgement = DagAlertPolicy.JudgeLag(group, threshold, out var worst);
            if (judgement == AgSyncJudgement.Behind)
            {
                if (!await TakeOverDagAlertAsync(
                        _activeDagLag, _lastDagLagAlert, DagLagMetric, key, serverId, serverName, first.DagName, first.MemberAgName,
                        stands: true, sweepGeneration, cancellationToken))
                {
                    continue;
                }

                _activeDagLag[key] = true;
                NoteDagLagBehind(key, snapshotUtc ?? now);
                var decision = DecideStateAlert(_lastDagLagAlert, key, DagLagMetric, key, now, out var refire, server: (serverId, serverName));
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastDagLagAlert[key] = now;
                    var reason = DagAlertPolicy.LagReason(worst, threshold);
                    var delivery = await FireAsync(
                        Key(serverId), serverName, DagLagMetric, reason, "caught up",
                        detail: DagAlertPolicy.LagDetail(reason, decision == ConnectionAlertDecision.StillDown, refire),
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: reason,
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: Keyed(
                            AgAlertContexts.ForLink(first.DagName, first.MemberAgName, ("Database", worst.DatabaseName)), serverId, DagLagMetric, subject),
                        subject: subject);
                    NoteStateSend(DagLagMetric, key, delivery);
                    _openAlertServers.Fired(DagLagMetric, key, serverId, serverName);
                }
            }
            else if (judgement == AgSyncJudgement.CaughtUp)
            {
                await EndDagLagAsync(
                    key, serverId, serverName, first.DagName, first.MemberAgName, subject, roleUtc: null, sweepGeneration, cancellationToken);
            }
        }
    }

    /// <summary>Keeps the newest time a link was known to be behind.</summary>
    private void NoteDagLagBehind(string key, DateTime behindUtc) =>
        _dagLagBehindUtc.AddOrUpdate(key, behindUtc, (_, known) => known > behindUtc ? known : behindUtc);

    /// <summary>Ends a link's lag alert, with its recovery when one is open.</summary>
    /// <param name="roleUtc">When the server's role as global primary was read, which must not be before the newest lag. Null when the
    /// lag itself was measured under the threshold.</param>
    private async Task EndDagLagAsync(
        string key, int serverId, string serverName, string dagName, string memberAgName, string subject, DateTime? roleUtc,
        int? sweepGeneration, CancellationToken cancellationToken)
    {
        if (!await TakeOverDagAlertAsync(
                _activeDagLag, _lastDagLagAlert, DagLagMetric, key, serverId, serverName, dagName, memberAgName,
                stands: false, sweepGeneration, cancellationToken))
        {
            return;
        }

        /* The link and the lag collector run apart, so the role can be from before the failover that made this side lag. */
        if (_dagLagBehindUtc.TryGetValue(key, out var behindUtc) && roleUtc < behindUtc)
        {
            return;
        }

        _dagLagBehindUtc.TryRemove(key, out _);
        EndStateAlert(_lastDagLagAlert, key, DagLagMetric, key);
        if (_activeDagLag.TryRemove(key, out _))
        {
            await RecordRecoveryAsync(
                DagLagMetric, key, serverId, serverName, DagAlertPolicy.LagRecoveredMetric,
                DagAlertPolicy.LagRecoveredDetail(dagName, memberAgName), subject, cancellationToken);
        }
    }

    /// <summary>
    /// Before a server's first judgement of a link, takes over the alert an earlier process left open under that server: it is active, and
    /// its last send counts unless this process judged the link before. A failed read is tried again at the next judgement. False when
    /// the sweep became stale or another server took the link over meanwhile, and then nothing is kept for the link.
    /// </summary>
    /// <param name="stands">True when this look found the trouble.</param>
    private async Task<bool> TakeOverDagAlertAsync(
        ConcurrentDictionary<string, bool> active, ConcurrentDictionary<string, DateTime> stamps, string metric, string key,
        int serverId, string serverName, string dagName, string memberAgName, bool stands, int? sweepGeneration,
        CancellationToken cancellationToken)
    {
        AlertHistoryFire? open = null;
        var readKey = (metric, serverId, AgAlertContexts.LinkSubject(dagName, memberAgName));
        if (!_dagHistoryRead.ContainsKey(readKey))
        {
            var rows = await ReadDagHistoryAsync(metric, serverId, sweepGeneration, cancellationToken);
            if (IsStaleSweep(serverId, sweepGeneration)
                || !_dagAuthority.TryGetValue(key, out var judge) || judge.ServerId != serverId)
            {
                return false;
            }

            if (rows is not null)
            {
                _dagHistoryRead[readKey] = true;
                open = rows.OpenFor(
                    fire => AgAlertContexts.OwnsLinkFire(fire.ContextJson, dagName, memberAgName),
                    clear => AgAlertContexts.OwnsLinkClear(clear.DetailText, dagName, memberAgName));
            }
        }

        NoteIfEndedLongAgo(metric, key, serverId, open, stands);
        var firstJudgement = _standingSeedDone.TryAdd(StateRetryKey(metric, key), true);
        if (open is not null)
        {
            active[key] = true;
            _openAlertServers.Fired(metric, key, serverId, serverName);
            if (firstJudgement)
            {
                stamps.TryAdd(key, open.FireAtUtc);
            }

            /* The history has no snapshot time, so the send time stands in for it. */
            if (metric == DagLagMetric)
            {
                NoteDagLagBehind(key, open.FireAtUtc);
            }
        }

        return true;
    }

    /// <summary>One server's rows of a distributed AG alert from before this start, read once. Null when the read failed or the sweep
    /// became stale.</summary>
    private async Task<AlertHistoryStanding?> ReadDagHistoryAsync(
        string metric, int serverId, int? sweepGeneration, CancellationToken cancellationToken)
    {
        var cacheKey = StateRetryKey(metric, Key(serverId));
        if (_standingReads.TryGetValue(cacheKey, out var rows))
        {
            return rows;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            rows = await _historyStore.GetStandingAsync(Key(serverId), metric, StateAlertResolutionTitles[metric], null, _serviceStartUtc);
            if (IsStaleSweep(serverId, sweepGeneration))
            {
                return null;
            }

            _standingReads[cacheKey] = rows;
            return rows;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incidents for {Key} from alert history after {ElapsedMs} ms. A standing one may be announced again after this restart, and the read is tried again at the next check: {Message}", metric, Key(serverId), readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(Key(serverId), "distributed AG standing incident self-alert", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /* The servers' old open alerts whose trouble this process never saw. */
    private readonly ConcurrentDictionary<(string Metric, string Key, int ServerId), bool> _endedLongAgo = new();

    /// <summary>Marks a taken-over alert that ended long ago, so that <see cref="RecordRecoveryAsync"/> only writes its row. Call it before
    /// the alert is noted as open: after a late history read, an alert this process sent itself must not be taken for the old one.</summary>
    private void NoteIfEndedLongAgo(string metric, string key, int serverId, AlertHistoryFire? open, bool stands)
    {
        if (stands)
        {
            _endedLongAgo.TryRemove((metric, key, serverId), out _);
        }
        else if (open is not null && _utcNow() - open.FireAtUtc > AlertHistoryStanding.OldOpenFireAge
            && !_openAlertServers.IsOpen(metric, key, serverId))
        {
            _endedLongAgo[(metric, key, serverId)] = true;
        }
    }

    /// <summary>Records the recovery of a group's or link's alert under every server the alert went out under (#14114).</summary>
    private async Task RecordRecoveryAsync(
        string metric, string key, int serverId, string serverName, string title, string text, string subject, CancellationToken cancellationToken)
    {
        foreach (var (firedId, firedName) in _openAlertServers.Take(metric, key, serverId, serverName))
        {
            /* This recovery also closes the row from before the start, so a read that failed until now must not find it open. */
            _dagHistoryRead[(metric, firedId, subject)] = true;
            var endedLongAgo = _endedLongAgo.TryRemove((metric, key, firedId), out _);
            await RecordResolutionAsync(
                new AlertResolution(Key(firedId), firedName, metric, title, $"{firedName}: {text}", Subject: subject)
                { ReachedNobody = endedLongAgo, EndedLongAgo = endedLongAgo },
                cancellationToken);
        }
    }

    /// <summary>Gives an alert its own cooldown and incident per subject (#14102). The server id only feeds the key's hash.</summary>
    private static AlertContext Keyed(AlertContext context, int serverId, string metric, string subject)
    {
        AlertContextBuilders.KeyBySubject(context, Key(serverId), metric, subject);
        return context;
    }

    /// <summary>Gives up this server's claims on links its newest snapshot no longer has. After a failover the old global primary reports
    /// only its own member, and its old claim on the other one would keep the new primary from judging it (#13882).</summary>
    private void ReleaseUnreportedDagLinks(int serverId, IReadOnlyList<DagLinkReading> links)
    {
        var reported = new HashSet<string>(StringComparer.Ordinal);
        foreach (var link in links)
        {
            var key = _dagLinkKeys.For(serverId, link.DagName, link.MemberAgName, link.EndpointUrl, out var replacedKey);
            reported.Add(key);
            /* Another server's alert under the old key can be about a different link of the same names, so only its judge takes it along. */
            if (replacedKey is not null && (!_dagAuthority.TryGetValue(replacedKey, out var judge) || judge.ServerId == serverId))
            {
                MoveDagState(_activeDagDisconnected, _lastDagDisconnectAlert, DagLinkDisconnectedMetric, replacedKey, key);
                MoveDagState(_activeDagNotHealthy, _lastDagNotHealthyAlert, DagLinkNotHealthyMetric, replacedKey, key);
                MoveDagState(_activeDagLag, _lastDagLagAlert, DagLagMetric, replacedKey, key);
                if (_dagLagBehindUtc.TryRemove(replacedKey, out var behindUtc))
                {
                    NoteDagLagBehind(key, behindUtc);
                }
            }
        }

        ReleaseUnreported(_dagAuthority, serverId, reported);
    }

    /// <summary>Gives up this server's claims that are not among the keys its newest snapshot reports. Servers are judged in parallel, so
    /// a claim goes only while it is still this server's.</summary>
    private static void ReleaseUnreported(
        ConcurrentDictionary<string, (int ServerId, AgVantage Vantage, DateTime SeenUtc)> claims, int serverId, HashSet<string> reported)
    {
        foreach (var claim in claims)
        {
            if (claim.Value.ServerId == serverId && !reported.Contains(claim.Key))
            {
                claims.TryRemove(claim);
            }
        }
    }

    /// <summary>Gives a link's open alert to the key the link has now, so its recovery is still sent.</summary>
    private void MoveDagState(
        ConcurrentDictionary<string, bool> active, ConcurrentDictionary<string, DateTime> stamps, string metric, string from, string to)
    {
        if (active.TryRemove(from, out _))
        {
            active[to] = true;
        }

        /* The stamp of an alert that reached nobody stays behind with its retry or hold, so the alert is sent under the new key. */
        if (stamps.TryGetValue(from, out var sent) && _stateRetries.StampedDueUtc(StateRetryKey(metric, from)) is null
            && !(_heldAlerts.TryGetValue((_stateRetries, StateRetryKey(metric, from)), out var held) && held.Owed))
        {
            stamps.TryAdd(to, sent);
        }

        EndStateAlert(stamps, from, metric, from);
        _openAlertServers.Move(metric, from, to);
    }

    /// <summary>Whether <paramref name="serverId"/> judges the link <paramref name="key"/> right now (#12342): the first server to report
    /// it claims it, a strictly better vantage (the global primary) takes over, and a tie keeps the incumbent, as for an AG.</summary>
    private bool IsDagAuthoritativeFor(int serverId, string key, string dagName, IReadOnlyList<DagLinkReading> snapshot, DateTime seenUtc) =>
        Claim(_dagAuthority, key, serverId, DagAlertPolicy.ClassifyVantage(snapshot, dagName), seenUtc);

    /// <summary>The database-grain check: defers to the incumbent the link grain chose, or claims at the weakest vantage.</summary>
    private bool IsDagAuthoritativeFor(int serverId, string key, DateTime seenUtc) =>
        Claim(_dagAuthority, key, serverId, null, seenUtc);

    /// <summary>A claim carries the time of its server's last fresh snapshot, and any reporting server takes over once that is older
    /// than <see cref="SettingsStaleWindow"/>, so an offline claimant doesn't leave the group unjudged (#12638).
    /// A null <paramref name="vantage"/> is the database grain.</summary>
    private bool Claim(
        ConcurrentDictionary<string, (int ServerId, AgVantage Vantage, DateTime SeenUtc)> claims,
        string name,
        int serverId,
        AgVantage? vantage,
        DateTime seenUtc)
    {
        var now = _utcNow();
        var claimed = claims.AddOrUpdate(
            name,
            _ => (serverId, vantage ?? AgVantage.Remote, seenUtc),
            (_, current) =>
            {
                if (current.ServerId == serverId)
                {
                    return (serverId, vantage ?? current.Vantage, seenUtc > current.SeenUtc ? seenUtc : current.SeenUtc);
                }

                return vantage > current.Vantage || now - current.SeenUtc >= SettingsStaleWindow
                    ? (serverId, vantage ?? AgVantage.Remote, seenUtc)
                    : current;
            });

        return claimed.ServerId == serverId;
    }

    /// <summary>The server's newest <c>dag_link_states</c> snapshot and its time (#12342). Rows with no DAG or member name are dropped, as
    /// the AG reads drop rows they cannot key.</summary>
    internal async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<DagLinkReading> Links)> ReadLatestDagLinkStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var rows = await DarlingDagLinkReader.GetLinkStatesAsync(postgres, serverId, _utcNow(), cancellationToken);
        DateTime? newest = null;
        var links = new List<DagLinkReading>();
        foreach (var row in rows)
        {
            newest = newest is null || row.CollectionTime > newest ? row.CollectionTime : newest;
            if (row.DagName is null || row.MemberAgName is null)
            {
                continue;
            }

            links.Add(new DagLinkReading(
                row.DagName, row.MemberAgName, row.RoleDesc, row.ConnectedStateDesc, row.SynchronizationHealthDesc,
                row.IsLocal, row.LastConnectErrorDescription, row.EndpointUrl));
        }

        return (newest, links);
    }

    /// <summary>The server's newest <c>dag_link_db_states</c> snapshot and its time (#12342).</summary>
    internal async Task<(DateTime? CollectionTimeUtc, IReadOnlyList<DagLagReading> Databases)> ReadLatestDagDatabaseStatesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var rows = await DarlingDagLinkReader.GetLinkDatabaseStatesAsync(postgres, serverId, _utcNow(), cancellationToken);
        DateTime? newest = null;
        var databases = new List<DagLagReading>();
        foreach (var row in rows)
        {
            newest = newest is null || row.CollectionTime > newest ? row.CollectionTime : newest;
            if (row.DagName is null || row.MemberAgName is null || row.DatabaseName is null)
            {
                continue;
            }

            databases.Add(new DagLagReading(
                row.DagName, row.MemberAgName, row.DatabaseName, row.SecondaryLagSeconds, row.IsSuspended, row.IsLocal));
        }

        return (newest, databases);
    }

    /// <summary>The #2109 discrete-facts context for a database-scoped AG alert — the shared
    /// builder keyed off the reading, so the fact names cannot drift from Lite's.</summary>
    private static AlertContext AgDatabaseContext(AgDatabaseReading database, params (string, string)[] extras)
        => AgAlertContexts.ForDatabase(database.DatabaseName, database.AgName, database.ReplicaServerName, extras);

    /// <summary>What tells one Availability Group from another: its id, because two groups can share a name (#13872), or its name when the
    /// row has no id. A name is unique on one server, so a new id for it is the group created again: it keeps the old key, and an open
    /// alert still ends. The first report of an id settles its key for every server.</summary>
    private string AgGroupKey(int serverId, string agName, string? groupId)
    {
        if (string.IsNullOrEmpty(groupId))
        {
            return "name:" + agName;
        }

        var key = _agKeyOfGroupId.GetOrAdd(groupId, id => _agLastKeySeen.GetValueOrDefault((serverId, agName), "id:" + id));
        _agLastKeySeen[(serverId, agName)] = key;
        return key;
    }

    /* AG edge state is keyed by the AG GRAIN ALONE, deliberately without the serverId (#1696). An AG is one
       object no matter how many of its nodes we monitor, so whichever server is authoritative reads and
       writes the same state — which is what makes authority able to move (a secondary yielding to the
       primary) without re-baselining and losing an alert, or double-firing one. */
    private string AgReplicaKey(int serverId, AgReplicaReading replica) =>
        AgGroupKey(serverId, replica.AgName, replica.GroupId) + AgKeySeparator + replica.ReplicaServerName;

    private string AgDatabaseKey(int serverId, AgDatabaseReading database) =>
        AgGroupKey(serverId, database.AgName, database.GroupId) + AgKeySeparator + database.DatabaseName + AgKeySeparator + database.ReplicaServerName;

    /// <summary>What a server claims to judge: the whole group, or each replica of it when the group's id cannot tell two groups of one name
    /// apart (#13889). Unrelated groups have different replicas, and the servers of one group meet on the replicas they share.</summary>
    private string AgClaimKey(int serverId, string agName, string? groupId, string replicaServerName)
    {
        var group = AgGroupKey(serverId, agName, groupId);
        return AgAlertPolicy.IdSaysOnlyTheName(agName, groupId) ? group + AgKeySeparator + replicaServerName : group;
    }

    /// <summary>
    /// Whether <paramref name="serverId"/> judges the group of <paramref name="replica"/> (<see cref="AgClaimKey"/>). The first server to report claims it and a
    /// STRICTLY better vantage takes over. Ties keep the incumbent, so authority does not oscillate.
    /// </summary>
    private bool IsAuthoritativeFor(int serverId, AgReplicaReading replica, IReadOnlyList<AgReplicaReading> snapshot, DateTime seenUtc) =>
        Claim(_agAuthority, AgClaimKey(serverId, replica.AgName, replica.GroupId, replica.ReplicaServerName), serverId, AgAlertPolicy.ClassifyVantage(snapshot, replica.AgName), seenUtc);

    /// <summary>
    /// The database-grain check: defers to the incumbent the replica grain chose. When nothing has claimed the AG, the caller
    /// claims it at the weakest vantage, because judging once from a poor vantage beats silence.
    /// </summary>
    private bool IsAuthoritativeFor(int serverId, AgDatabaseReading database, DateTime seenUtc) =>
        Claim(_agAuthority, AgClaimKey(serverId, database.AgName, database.GroupId, database.ReplicaServerName), serverId, null, seenUtc);
}
