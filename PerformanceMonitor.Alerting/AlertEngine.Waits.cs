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
    /* ---------------- runnable queue (#5641) ---------------- */

    /// <summary>
    /// The Runnable Queue alert (#5641): runnable tasks per visible online scheduler, graded like Poison Wait. The bars are on
    /// <see cref="RunnableQueueEvaluator"/>.
    ///
    /// <para>A window that is not an observation neither fires nor clears, so a collection gap cannot announce "Cleared" (#3282).
    /// A standing alert clears on a reading under the Warning bar, or resolves with the reason once unevaluated for
    /// <see cref="RunnableQueueEvaluator.StaleIncidentMinutes"/>.</para>
    ///
    /// <para>Cooldown, mute, fresh-sample guard and resolution notice are Poison Wait's, plus <see cref="TierEscalation"/>: a
    /// Warning that worsens to Critical is delivered past the cooldown.</para>
    /// </summary>
    private async Task CheckRunnableQueueAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.RunnableQueueEnabled)
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            await SeedOpenRunnableQueueAsync(key, now, ct);
            readClock.Restart();

            var samples = await _readAdapter.GetRunnableQueueSamplesAsync(key, RunnableQueueEvaluator.ReadLookbackMinutes, ct);
            readClock.Restart();

            /* Neither 3 collections in 5 minutes nor the newest 3 inside the fallback window (10 minutes, or 4 times
               the collection cadence when longer): not an observation, so neither a fire nor a clear. The one
               exception is a standing alert that has gone unevaluated for 30 minutes (below). */
            var reading = RunnableQueueEvaluator.Read(samples, now);
            if (reading is null)
            {
                await EndUncheckedRunnableQueueAsync(key, serverName, readFailed: false, suppressed, now, ct);
                readClock.Restart();
                return;
            }

            _lastRunnableQueueEvaluation[key] = now;

            var finding = RunnableQueueEvaluator.Evaluate(
                reading, Threshold(AlertThresholdKey.RunnableQueueWarningPerScheduler, key), Threshold(AlertThresholdKey.RunnableQueueCriticalPerScheduler, key));

            if (finding is not null)
            {
                _activeRunnableQueueAlert[key] = true;
                ConfirmStanding(key, RunnableQueueEvaluator.MetricName);

                /* The reading is a rolling average, so a cooldown-elapsed re-ask against an unrefreshed store hands
                   back the SAME newest collection (Poison Wait's guard, same reasoning): a fire waits for a
                   collection newer than the one last fired on. The cadence-scaled fallback window keeps the guard right: a late
                   collector holds the same newest collection for minutes, and the standing alert stays standing
                   without re-firing until a new collection arrives. */
                bool hasFreshCollection = !_lastRunnableQueueCollectionTime.TryGetValue(key, out var lastCollectionTime)
                    || finding.NewestCollectionTime > lastCollectionTime;

                /* #5641: a Warning incident that is now graded Critical is delivered at once. The cooldown stamp it
                   leaves (set below, like any fire) restarts the clock, and queueContext carries the flag so the
                   email and webhook cooldowns let it through as well. A fresh collection is still required: the
                   escalation must rest on a reading newer than the one the Warning was delivered on. */
                var escalation = _runnableQueueEscalation.IsEscalation(key, finding.Severity);

                /* #7086: only Critical pages. All 23 field rows sat inside High CPU incidents, 8 of the 14 pages were Warnings
                   repeating a CPU incident that had already paged, and the 4 real pages were all Critical. A Warning is held:
                   recorded as a digest row with the reason, sent nowhere. */
                bool holdWarning = finding.Severity != AlertSeverityLevel.Critical;
                if (holdWarning && !suppressed)
                {
                    /* An earlier page, even one from before a restart, may still hold a channel's cooldown, and a Critical that
                       rises from this Warning passes it. */
                    _runnableQueueEscalation.Record(key, finding.Severity);
                }

                if (!suppressed && !holdWarning && hasFreshCollection
                    && EscalationOpensGate(RunnableQueueEvaluator.MetricName, key, escalation, _lastRunnableQueueAlert, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = RunnableQueueEvaluator.MetricName };
                    var mute = JudgeMute(muteCtx);
                    _lastRunnableQueueAlert[key] = now;
                    _lastRunnableQueueCollectionTime[key] = finding.NewestCollectionTime;

                    /* Severity rides on the context override as well as the outcome, for the reason the Poison Wait
                       site gives (the channel builders read the context; Darling's deliverer folds the outcome's in
                       only when the context has none). */
                    var queueContext = new AlertContext
                    {
                        SeverityOverride = finding.Severity,
                        EscalationBypassesCooldown = escalation,
                    };
                    /* The tier is recorded before the send (the history row of a muted fire must not be late), and put
                       back below when every channel failed: a fire nobody received has not delivered this tier. */
                    var priorTier = _runnableQueueEscalation.Highest(key);
                    _runnableQueueEscalation.Record(key, finding.Severity);
                    AlertSampleAge.Stamp(queueContext, "scheduler stats", finding.NewestCollectionTime, now);

                    /* #5641: the card's detail, in AlertContext.Details so every channel that renders another
                       alert's details (both email bodies, the webhook, the toast text, the history row) renders
                       it. CPU percent for the same minutes comes from the samples the snapshot already holds (the
                       5-minute window, or the longer span when the fallback window judged the queue, clamped to the 15 minutes
                       the CPU samples cover);
                       the top requests come from the newest query snapshot, through the same unfiltered
                       threshold-zero read the High CPU card's maintenance probe uses. ANNOTATION, NEVER
                       SUPPRESSION: the fire is decided before this read, a failed read costs the card its
                       request items and nothing else (logged and counted on the #3013 surface, Warning because
                       the condition was evaluated correctly), and the read sits inside the cooldown-bounded fire
                       branch, so a quiet sweep pays nothing. Taken for muted fires too, so the history row
                       carries the detail the delivered card would have. */
                    var cpuItem = AlertContextBuilders.BuildRunnableQueueCpuItem(
                        snapshot.RecentCpuSamples, snapshot.SqlCpuPercent, snapshot.TotalCpuPercent,
                        now, Math.Max(RunnableQueueEvaluator.WindowMinutes, finding.SpanMinutes));
                    if (cpuItem is not null)
                    {
                        queueContext.Details.Add(cpuItem);
                    }

                    await AddRunnableQueueRequestItemsAsync(queueContext, key, serverName, ct);
                    readClock.Restart();

                    var detailText = AlertContextBuilders.ContextToDetailText(queueContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, RunnableQueueEvaluator.MetricName,
                        finding.CurrentValueText,
                        finding.ThresholdText,
                        queueContext, detailText,
                        NumericCurrentValue: finding.AveragePerScheduler,
                        NumericThresholdValue: finding.BarCrossed,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: finding.Severity,
                        ShortMessage: finding.Summary), ct);
                    AfterFire(RunnableQueueEvaluator.MetricName, _lastRunnableQueueAlert, key, now, alertCooldown, delivery);

                    /* A fire nobody received forgets the sample marker, so the retry counts the window as fresh (#4752). */
                    if (EveryChannelFailed(delivery))
                    {
                        _lastRunnableQueueCollectionTime.TryRemove(key, out _);

                        /* Round 2 of #5709: the tier goes back too (AfterFire's note: a second "already reported" marker
                           is put back at the call site). Left at Critical, the retry a minute later would not be an
                           escalation, would go out without the bypass flag, and the email and webhook cooldowns the
                           Warning stamped would hold the Critical for the rest of their window. */
                        _runnableQueueEscalation.Restore(key, priorTier);
                    }
                    readClock.Restart();
                }
                else if (!suppressed && holdWarning
                    && (!_heldRunnableQueueCollectionTime.TryGetValue(key, out var lastHeldCollection)
                        || finding.NewestCollectionTime > lastHeldCollection)
                    && CooldownElapsed(_lastRunnableQueueHeld, key, now, alertCooldown))
                {
                    _lastRunnableQueueHeld[key] = now;
                    _heldRunnableQueueCollectionTime[key] = finding.NewestCollectionTime;

                    var heldContext = new AlertContext { SeverityOverride = finding.Severity };
                    AlertSampleAge.Stamp(heldContext, "scheduler stats", finding.NewestCollectionTime, now);
                    var heldCpuItem = AlertContextBuilders.BuildRunnableQueueCpuItem(
                        snapshot.RecentCpuSamples, snapshot.SqlCpuPercent, snapshot.TotalCpuPercent,
                        now, Math.Max(RunnableQueueEvaluator.WindowMinutes, finding.SpanMinutes));
                    if (heldCpuItem is not null)
                    {
                        heldContext.Details.Add(heldCpuItem);
                    }

                    var inCpuIncident = _cpuPersistence.TryGetValue(key, out var cpuRecord) && cpuRecord.State.Firing;
                    var heldReason = inCpuIncident
                        ? "inside a High CPU incident"
                        : "Warning: pages at Critical only";
                    var isHeldMuted = _isAlertMuted(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = RunnableQueueEvaluator.MetricName });

                    await FireAsync(new AlertOutcome(
                        key, serverName, RunnableQueueEvaluator.MetricName,
                        finding.CurrentValueText,
                        finding.ThresholdText,
                        heldContext, AlertContextBuilders.ContextToDetailText(heldContext),
                        NumericCurrentValue: finding.AveragePerScheduler,
                        NumericThresholdValue: finding.BarCrossed,
                        Muted: isHeldMuted, Severity: finding.Severity,
                        ShortMessage: finding.Summary,
                        Hold: new AlertHold(heldReason)), ct);
                    readClock.Restart();
                }
            }
            else if (_activeRunnableQueueAlert.TryGetValue(key, out var wasActive) && wasActive)
            {
                _activeRunnableQueueAlert[key] = false;
                _runnableQueueEscalation.Close(key);
                await ClearTakenOverAsync(new AlertResolution(
                    key, serverName, RunnableQueueEvaluator.MetricName,
                    EscalationSeed.RunnableQueueClearedTitle,
                    string.Create(CultureInfo.InvariantCulture,
                        $"{serverName}: Runnable tasks per scheduler averaged over the last {reading.SampleCount} collections are back below threshold")), suppressed, now, ct);
                readClock.Restart();
            }
            _checkFailures.Succeeded((key, "runnable queue"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "runnable queue", ex, "Failed to check runnable queue for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "runnable queue", readClock.ElapsedMilliseconds);
            await EndUncheckedRunnableQueueAsync(key, serverName, readFailed: true, suppressed, now, ct);
        }
    }

    /// <summary>
    /// Takes over the alert a restart left open, once per server. A failed history read is tried again on the next sweep. The 30
    /// minutes without a reading start here, because the time of the last one is not stored.
    /// </summary>
    private async Task SeedOpenRunnableQueueAsync(string key, DateTime now, CancellationToken ct)
    {
        if (_activeRunnableQueueAlert.ContainsKey(key)
            || await ReadStandingAsync(key, RunnableQueueEvaluator.MetricName, EscalationSeed.RunnableQueueClearedTitle, ct) is not { } standing)
        {
            return;
        }

        /* An alert that ended while the server was silenced has no clear row from before the start. */
        var fire = EndedBeforeThisSweep(key, RunnableQueueEvaluator.MetricName) ? null : standing.NewestOpen();
        var open = fire is not null;
        NoteIfOld(key, RunnableQueueEvaluator.MetricName, fire, now);
        _activeRunnableQueueAlert[key] = open;
        if (open)
        {
            _lastRunnableQueueEvaluation[key] = now;
            if (_runnableQueueEscalation.Highest(key) is null)
            {
                /* Only a Critical pages, so a dip to Warning and back is not a rise. */
                _runnableQueueEscalation.Record(key, AlertSeverityLevel.Critical);
            }
        }
    }

    /// <summary>
    /// Ends an alert that no usable reading has checked for <see cref="RunnableQueueEvaluator.StaleIncidentMinutes"/>, with the
    /// reason in the text: the collector is off, slow or failing, or its samples cannot be read.
    /// </summary>
    private async Task EndUncheckedRunnableQueueAsync(string key, string serverName, bool readFailed, bool suppressed, DateTime now, CancellationToken ct)
    {
        if (!_activeRunnableQueueAlert.TryGetValue(key, out var standing) || !standing
            || !_lastRunnableQueueEvaluation.TryGetValue(key, out var lastEvaluated)
            || now - lastEvaluated < TimeSpan.FromMinutes(RunnableQueueEvaluator.StaleIncidentMinutes))
        {
            return;
        }

        _activeRunnableQueueAlert[key] = false;
        _runnableQueueEscalation.Close(key);
        _lastRunnableQueueEvaluation.TryRemove(key, out _);
        await ClearTakenOverAsync(new AlertResolution(
            key, serverName, RunnableQueueEvaluator.MetricName,
            EscalationSeed.RunnableQueueClearedTitle,
            readFailed ? string.Create(CultureInfo.InvariantCulture,
                $"{serverName}: Runnable Queue alert resolved - the scheduler data could not be read, so the queue has not been re-checked for {RunnableQueueEvaluator.StaleIncidentMinutes} minutes")
            : string.Create(CultureInfo.InvariantCulture,
                $"{serverName}: Runnable Queue alert resolved - no fresh scheduler data for {RunnableQueueEvaluator.StaleIncidentMinutes} minutes, so the queue could not be re-checked (the cpu_scheduler_stats collector may be disabled, slow or failing)"),
            NotRechecked: true), suppressed, now, ct);
    }

    /* ---------------- wait pile-up (#10153) ---------------- */

    /// <summary>
    /// The Wait Pile-up alert (#10153): many active requests on the same wait type in every <c>query_snapshots</c> collection in
    /// the window. Off by default. The rule is on <see cref="WaitPileupEvaluator"/>.
    ///
    /// <para>One alert per server, severity the worst wait type's. A standing alert unevaluated for
    /// <see cref="WaitPileupEvaluator.StaleIncidentMinutes"/> resolves with the reason, and a fire waits for a newer collector
    /// run. There is no <see cref="TierEscalation"/> (#5641, #5715), so a worsened Warning waits for the cooldown.</para>
    ///
    /// <para>A database the runs could not read keeps its share of a standing alert open (#13775), up to the same limit.</para>
    ///
    /// <para>Turning the alert off forgets its state, so turning it on cannot announce a resolution for an incident it stopped
    /// watching. The cooldown stamp is kept.</para>
    /// </summary>
    private async Task CheckWaitPileupAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.WaitPileupEnabled)
        {
            _openWaitPileup.TryRemove(key, out _);
            _lastWaitPileupEvaluation.TryRemove(key, out _);
            _lastWaitPileupRunTime.TryRemove(key, out _);
            _waitPileupFromBefore.TryRemove(key, out _);
            NoteObservationClear(key, WaitPileupEvaluator.MetricName);
            return;
        }

        await SeedWaitPileupAsync(key, now, ct);

        var readClock = Stopwatch.StartNew();
        try
        {
            /* The read is handed this pass's time and window so its counts floor matches the runs Read judges (#10153). */
            var windowMinutes = Threshold(AlertThresholdKey.WaitPileupWindowMinutes, key);
            var window = await _readAdapter.GetWaitPileupWindowAsync(key, WaitPileupEvaluator.ReadLookbackMinutes, now, windowMinutes, ct);
            readClock.Restart();

            var reading = WaitPileupEvaluator.Read(window, now, windowMinutes, _settings.ExcludedDatabases);
            if (reading is null)
            {
                /* Not an observation: no fire and no clear, except a standing alert that has gone unevaluated for the stale limit
                   (the collector was disabled, slowed past the window or keeps failing), which resolves with the reason stated. */
                var isOpen = _openWaitPileup.TryGetValue(key, out var standing);
                var isFromBefore = _waitPileupFromBefore.ContainsKey(key);
                if ((isOpen || isFromBefore)
                    && !(isOpen && WaitPileupEvaluator.StaysOpen(standing!, null, 0, now))
                    && !(isFromBefore && !WaitPileupFromBeforeIsStale(key, now)))
                {
                    _openWaitPileup.TryRemove(key, out _);
                    _waitPileupFromBefore.TryRemove(key, out _);
                    /* Runs evaluated inside the limit did not read the database, so the missing snapshots are not the whole reason. */
                    var noSnapshots = !_lastWaitPileupEvaluation.TryRemove(key, out var lastEvaluated)
                        || now - lastEvaluated >= TimeSpan.FromMinutes(WaitPileupEvaluator.StaleIncidentMinutes);
                    await ClearTakenOverAsync(new AlertResolution(
                        key, serverName, WaitPileupEvaluator.MetricName,
                        WaitPileupEvaluator.ClearedTitle,
                        !noSnapshots ? UnreadWaitPileupMessage(serverName, standing ?? [], now) : string.Create(CultureInfo.InvariantCulture,
                            $"{serverName}: Wait Pile-up alert resolved - no fresh active query snapshots for {WaitPileupEvaluator.StaleIncidentMinutes} minutes, so the waits could not be re-checked (the query_snapshots collector may be disabled, slow or failing)"),
                        NotRechecked: true), suppressed, now, ct);
                    readClock.Restart();
                }

                _checkFailures.Succeeded((key, "wait pile-up"));
                return;
            }

            _lastWaitPileupEvaluation[key] = now;

            var warningRequests = Threshold(AlertThresholdKey.WaitPileupWarningRequests, key);
            var findings = WaitPileupEvaluator.Evaluate(reading, warningRequests, Threshold(AlertThresholdKey.WaitPileupCriticalRequests, key));

            var wasOpen = _openWaitPileup.TryGetValue(key, out var openBefore);
            var open = WaitPileupEvaluator.OpenShares(openBefore ?? [], reading, findings, warningRequests, now);

            /* An alert from before this process does not say which databases it was about, so any unread one can still hold it,
               also when a second pile-up fires meanwhile. */
            if (reading.UnreadDatabases.Count == 0 && findings.Count > 0)
            {
                _waitPileupFromBefore.TryRemove(key, out _);
            }

            var unreadFromBefore = reading.UnreadDatabases.Count > 0 && _waitPileupFromBefore.ContainsKey(key);

            if (findings.Count > 0)
            {
                _openWaitPileup[key] = open;
                ConfirmStanding(key, WaitPileupEvaluator.MetricName);

                /* A cooldown-elapsed re-ask against an unrefreshed store hands back the same newest run: a fire waits for a newer one. */
                bool hasFreshRun = !_lastWaitPileupRunTime.TryGetValue(key, out var lastRunTime) || reading.NewestRunTime > lastRunTime;
                var worst = findings[0];

                if (!suppressed && hasFreshRun && CooldownElapsed(_lastWaitPileupAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = WaitPileupEvaluator.MetricName, WaitType = worst.WaitType };
                    muteCtx.Events = findings.Select(f => new AlertMuteEvent(WaitType: f.WaitType)).ToList(); /* #12626 */
                    var mute = JudgeMute(muteCtx);
                    _lastWaitPileupAlert[key] = now;
                    _lastWaitPileupRunTime[key] = reading.NewestRunTime;

                    /* Severity rides on the context override as well as the outcome, for the reason the Poison Wait site gives. */
                    var pileupContext = new AlertContext { SeverityOverride = worst.Severity, WaitType = worst.WaitType };
                    AlertSampleAge.Stamp(pileupContext, "active query snapshots", reading.NewestCollectionTime ?? reading.NewestRunTime, now);

                    var requests = await ReadWaitPileupRequestsAsync(key, serverName, reading, findings, ct);
                    readClock.Restart();
                    foreach (var finding in findings)
                    {
                        pileupContext.Details.Add(AlertContextBuilders.BuildWaitPileupItem(
                            finding,
                            requests is null ? null : WaitPileupEvaluator.BuildDetail(finding.WaitType, requests, _settings.ExcludedDatabases)));
                    }

                    var detailText = AlertContextBuilders.ContextToDetailText(pileupContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, WaitPileupEvaluator.MetricName,
                        string.Join(", ", findings.Select(f => f.CurrentValueText)),
                        worst.ThresholdText,
                        pileupContext, detailText,
                        NumericCurrentValue: worst.FewestRequests,
                        NumericThresholdValue: worst.BarCrossed,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: worst.Severity,
                        ShortMessage: worst.Summary), ct);
                    AfterFire(WaitPileupEvaluator.MetricName, _lastWaitPileupAlert, key, now, alertCooldown, delivery);

                    /* #4752: a fire nobody received forgets the run marker, so the retry counts the window as fresh. */
                    if (EveryChannelFailed(delivery))
                    {
                        _lastWaitPileupRunTime.TryRemove(key, out _);
                    }

                    readClock.Restart();
                }
            }
            else if ((wasOpen && WaitPileupEvaluator.StaysOpen(open, reading, warningRequests, now))
                || (unreadFromBefore && !WaitPileupFromBeforeIsStale(key, now)))
            {
                /* #13775: the pile-up was in a database these runs could not read, so nobody saw it end. */
                if (wasOpen)
                {
                    _openWaitPileup[key] = open;
                }
            }
            else if (wasOpen || _waitPileupFromBefore.ContainsKey(key))
            {
                var unread = open.Count > 0 || unreadFromBefore;
                _openWaitPileup.TryRemove(key, out _);
                _waitPileupFromBefore.TryRemove(key, out _);
                await ClearTakenOverAsync(new AlertResolution(
                    key, serverName, WaitPileupEvaluator.MetricName,
                    WaitPileupEvaluator.ClearedTitle,
                    unread ? UnreadWaitPileupMessage(serverName, open, now) : string.Create(CultureInfo.InvariantCulture,
                        $"{serverName}: No wait type held the Wait Pile-up bar in every one of the last {reading.RunCount} collections"),
                    NotRechecked: unread), suppressed, now, ct);
                readClock.Restart();
            }

            _checkFailures.Succeeded((key, "wait pile-up"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "wait pile-up", ex, "Failed to check wait pile-up for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "wait pile-up", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// Takes over an alert that the history shows open from before this process: its cooldown goes on, and a later window clears it.
    /// A muted alert does not count, nor does one whose send failed, so that one is tried again at once.
    /// </summary>
    private async Task SeedWaitPileupAsync(string key, DateTime now, CancellationToken ct)
    {
        var standing = await ReadFirstAnsweredStandingAsync(key, WaitPileupEvaluator.MetricName, WaitPileupEvaluator.ClearedTitle, ct, countMuted: false);
        /* A clear that is owed, or was sent at this start, is not in what the history says about the time before it. */
        if (standing?.NewestOpen() is not { } fire
            || EndedBeforeThisSweep(key, WaitPileupEvaluator.MetricName))
        {
            return;
        }

        NoteIfOld(key, WaitPileupEvaluator.MetricName, fire, now);
        _waitPileupFromBefore[key] = now;
        _lastWaitPileupAlert.TryAdd(key, fire.FireAtUtc);
        _lastWaitPileupRunTime.TryAdd(key, fire.FireAtUtc);
    }

    private bool WaitPileupFromBeforeIsStale(string key, DateTime now) =>
        _waitPileupFromBefore.TryGetValue(key, out var since) && now - since >= TimeSpan.FromMinutes(WaitPileupEvaluator.StaleIncidentMinutes);

    /// <summary>
    /// The resolution text of an alert that unread databases held open up to the stale limit (#13775). It names those unread for all of it,
    /// and none when they took turns.
    /// </summary>
    private static string UnreadWaitPileupMessage(string serverName, IReadOnlyList<WaitPileupShare> shares, DateTime now)
    {
        static string Names(IEnumerable<string> names)
        {
            var all = names.Where(n => n.Length > 0).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
            var more = all.Count - WaitPileupEvaluator.DetailTopCount;
            return string.Join(", ", all.Take(WaitPileupEvaluator.DetailTopCount))
                + (more > 0 ? string.Create(CultureInfo.InvariantCulture, $" and {more} more") : "");
        }

        if (shares.Count == 0)
        {
            return string.Create(CultureInfo.InvariantCulture,
                $"{serverName}: Wait Pile-up alert resolved - too few active query snapshots read every database for {WaitPileupEvaluator.StaleIncidentMinutes} minutes, so the waits could not be re-checked");
        }

        var largest = shares.OrderByDescending(s => s.Requests).ToList();
        var unread = largest.Where(s => now - s.ReadAt >= TimeSpan.FromMinutes(WaitPileupEvaluator.StaleIncidentMinutes)).ToList();
        if (unread.Count == 0)
        {
            return string.Create(CultureInfo.InvariantCulture,
                $"{serverName}: Wait Pile-up alert resolved - too few active query snapshots read every database for {WaitPileupEvaluator.StaleIncidentMinutes} minutes, so the waits on {Names(largest.Select(s => s.WaitType))} could not be re-checked");
        }

        return string.Create(CultureInfo.InvariantCulture,
            $"{serverName}: Wait Pile-up alert resolved - too few active query snapshots read {Names(unread.Select(s => s.DatabaseName))} for {WaitPileupEvaluator.StaleIncidentMinutes} minutes, so the waits on {Names(unread.Select(s => s.WaitType))} could not be re-checked");
    }

    /// <summary>
    /// The Wait Pile-up card's requests (#10153): those of the newest judged run's collection, and those of a database that run did
    /// not read in its own last capture (#13698). Annotation only: a failed read is logged, counted on the #3013 surface and ends the
    /// list with what is read, null when nothing is.
    /// </summary>
    private async Task<IReadOnlyList<WaitPileupRequest>?> ReadWaitPileupRequestsAsync(
        string key, string serverName, WaitPileupReading reading, IReadOnlyList<WaitPileupEvaluator.Finding> findings, CancellationToken ct)
    {
        /* A finding needs requests in every judged run, the newest included, so the newest run has its collection here, its own or its record. */
        if (reading.NewestCollectionTime is not { } collectionTime)
        {
            return null;
        }

        IReadOnlyList<WaitPileupRequest>? requests = null;
        var requestClock = Stopwatch.StartNew();
        try
        {
            var waitTypes = findings.Select(f => f.WaitType).ToList();
            requests = await _readAdapter.GetWaitPileupRequestsAsync(
                key, collectionTime, waitTypes, _settings.ExcludedDatabases, WaitPileupEvaluator.DetailMaxRows, ct);
            requestClock.Restart();

            /* An older capture gives only the database and wait type pairs that were counted from it (#13775). */
            foreach (var capture in reading.LastCaptures
                .SelectMany(c => c.WaitTypes
                    .Where(w => waitTypes.Contains(w, StringComparer.OrdinalIgnoreCase))
                    .Select(w => (c.CollectionTime, Pair: new WaitPileupPair(w, c.DatabaseName))))
                .GroupBy(c => c.CollectionTime, c => c.Pair))
            {
                var earlier = await _readAdapter.GetWaitPileupCaptureRequestsAsync(
                    key, capture.Key, capture.ToList(), WaitPileupEvaluator.DetailMaxRows, ct);
                requestClock.Restart();
                requests = [.. requests, .. earlier];
            }

            return requests;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read all requests for the Wait Pile-up card on {Server} after {ElapsedMs} ms - the alert fires without them: {Message}",
                serverName, requestClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "wait pile-up requests", requestClock.ElapsedMilliseconds);
            return requests;
        }
    }

    /* ---------------- client timeouts (#5640) ---------------- */

    /// <summary>
    /// The Client Timeouts alert (#5640): client attentions per minute from <c>attention_events</c>, each bar the higher of its
    /// floor and a multiple of the server's baseline (#5736). See <see cref="AttentionEvaluator"/>.
    ///
    /// <para>The window rules are Runnable Queue's, with <see cref="AttentionEvaluator.StaleIncidentMinutes"/> and
    /// <see cref="TierEscalation"/>.</para>
    ///
    /// <para>Mutes apply per (database, client application) group inside <see cref="AttentionEvaluator.Evaluate"/>, since the
    /// judged count depends on them. A Muted finding starts no delivery cooldown or escalation tier and has its own (#5714).</para>
    ///
    /// <para>A crossing that only the built-in filters take under the Warning bar is a Filtered finding (#8971), handled as a
    /// reading under the bar.</para>
    /// </summary>
    private async Task CheckAttentionAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.ClientTimeoutsEnabled)
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            await SeedOpenAttentionAsync(key, now, ct);
            readClock.Restart();

            var window = await _readAdapter.GetAttentionWindowAsync(key, AttentionEvaluator.ReadLookbackMinutes, ct);
            readClock.Restart();

            var reading = AttentionEvaluator.Read(window, now);
            if (reading is null)
            {
                await EndUncheckedAttentionAsync(key, serverName, readFailed: false, suppressed, now, ct);
                readClock.Restart();
                return;
            }

            _lastAttentionEvaluation[key] = now;

            var warningFloor = Threshold(AlertThresholdKey.ClientTimeoutsWarningPerMinute, key);
            var criticalFloor = Threshold(AlertThresholdKey.ClientTimeoutsCriticalPerMinute, key);
            var multiples = AttentionBaselineMath.ClampMultiples(_settings.ClientTimeoutsWarningMultiple, _settings.ClientTimeoutsCriticalMultiple);

            /* #5736: a relative bar is never below its floor, so a rate under the Warning floor fires nothing and the baseline is not
               needed: the heavy read happens only for a server whose rate has reached the floor, and then at most once a day. */
            AttentionBaseline? baseline = null;
            if (AttentionEvaluator.ReachesFloor(reading, warningFloor))
            {
                readClock.Restart();
                var held = await GetAttentionBaselineAsync(key, now, ct);
                if (held.SkipEvaluation)
                {
                    /* A recent failed read is waiting out its back-off: no read happened this sweep, so it is not a fresh read failure
                       and the server is skipped (a noisy server must not be graded on the floors because the read failed). */
                    return;
                }

                baseline = held.Baseline;
                readClock.Restart();
            }

            /* #7083: a group a digest window covers counts as silenced, the way a mute does, so the count and the stamps agree. Whether
               the silence came from a mute rule or only from a window decides the row: a mute rule anywhere wins and records Muted,
               else the fire is a digest row. */
            var attentionMuteSeen = false;
            AlertHold? attentionWindowHold = null;
            MuteJudgment JudgeGroup(string? database, string? app) => JudgeMute(new AlertMuteContext
            {
                ServerName = serverName,
                ServerId = serverId,
                MetricName = AttentionEvaluator.MetricName,
                DatabaseName = database,
                ClientAppName = app,
            });
            var finding = AttentionEvaluator.Evaluate(
                reading, warningFloor, criticalFloor,
                (database, app) =>
                {
                    var groupJudgment = JudgeGroup(database, app);
                    attentionMuteSeen |= groupJudgment.Muted;
                    attentionWindowHold ??= groupJudgment.Hold;
                    return groupJudgment.Silenced;
                },
                new AttentionRelativeBars(baseline?.Rate, multiples.Warning, multiples.Critical) { NoBaselineReason = baseline?.NoBaselineReason });

            /* #8971: a crossing the built-in filters alone take under the bar is not a fire and not a mute. It is handled as a reading
               under the bar: no row and no standing alert, and a standing alert it follows resolves the usual way. */
            if (finding is { Filtered: true })
            {
                finding = null;
            }

            if (finding is not null)
            {
                _activeAttentionAlert[key] = true;
                ConfirmStanding(key, AttentionEvaluator.MetricName);
                _attentionStandingRate[key] = finding.RatePerMinute;

                /* #13784: the judged samples of the covered span, each group at its own newest run. */
                EventAlertStands(key, AttentionEvaluator.MetricName, AttentionEvaluator.JudgedSamples(window, reading)
                    .GroupBy(g => (g.DatabaseName, g.ClientAppName))
                    .Select(g => new AlertEventSource(
                        string.IsNullOrEmpty(g.Key.DatabaseName) ? [] : [g.Key.DatabaseName],
                        g.Sum(x => x.Samples), g.Max(x => x.CollectionTime), g.Max(x => x.CollectionTime), ClientApp: g.Key.ClientAppName)), now);

                /* The rate is a rolling reading, so a cooldown-elapsed re-ask against an unrefreshed store hands back the same
                   newest run: a fire waits for a run newer than the one last fired on (Runnable Queue's guard).

                   A Muted finding (round 2 of #5714, H1) is judged against its own stamp and run marker and is never an
                   escalation: it is recorded for the history, but it is not a delivery, so it neither starts the delivery
                   cooldown nor records a tier. An unmuted fire right after a Muted one goes out at once, and a later
                   Warning-to-Critical worsening keeps its bypass. (Runnable Queue's mute changes only when a user edits a
                   rule, so it keeps its single stamp.) */
                var stamps = finding.Muted ? _lastAttentionMutedAlert : _lastAttentionAlert;
                var runTimes = finding.Muted ? _lastAttentionMutedRunTime : _lastAttentionRunTime;
                bool hasFreshRun = !runTimes.TryGetValue(key, out var lastRun)
                    || finding.NewestRunTime > lastRun;

                var escalation = !finding.Muted && _attentionEscalation.IsEscalation(key, finding.Severity);

                if (!suppressed && hasFreshRun
                    && EscalationOpensGate(AttentionEvaluator.MetricName, key, escalation, stamps, now, alertCooldown))
                {
                    stamps[key] = now;
                    runTimes[key] = finding.NewestRunTime;

                    /* Severity rides on the context override as well as the outcome (the channel builders read the context). */
                    var attentionContext = new AlertContext
                    {
                        SeverityOverride = finding.Severity,
                        EscalationBypassesCooldown = escalation,
                    };
                    var priorTier = _attentionEscalation.Highest(key);
                    if (!finding.Muted)
                    {
                        _attentionEscalation.Record(key, finding.Severity);
                    }

                    AlertSampleAge.Stamp(attentionContext, "attention collector runs", finding.NewestRunTime, now);

                    foreach (var item in AlertContextBuilders.BuildClientTimeoutItems(finding, window))
                    {
                        attentionContext.Details.Add(item);
                    }

                    var detailText = AlertContextBuilders.ContextToDetailText(attentionContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, AttentionEvaluator.MetricName,
                        finding.CurrentValueText,
                        finding.ThresholdText,
                        attentionContext, detailText,
                        NumericCurrentValue: finding.RatePerMinute,
                        NumericThresholdValue: finding.BarCrossed,
                        Muted: finding.Muted && (attentionMuteSeen || attentionWindowHold is null),
                        Hold: finding.Muted && !attentionMuteSeen ? attentionWindowHold : null,
                        Severity: finding.Severity,
                        ShortMessage: finding.Summary), ct);
                    /* Final round of #5714 (L1): a Muted fire has no channel to back off, so it neither resets nor advances the
                       unmuted path's failed-send streak (same family and key). Its own stamp was set above. */
                    if (!finding.Muted)
                    {
                        AfterFire(AttentionEvaluator.MetricName, stamps, key, now, alertCooldown, delivery);
                    }

                    /* A fire nobody received forgets the run marker and puts the tier back, so the retry counts as fresh and
                       is still the escalation (Runnable Queue's reasoning, rounds 1 and 2 of #5709). */
                    if (EveryChannelFailed(delivery))
                    {
                        runTimes.TryRemove(key, out _);
                        _attentionEscalation.Restore(key, priorTier);
                    }

                    readClock.Restart();
                }
                else if (!suppressed && !finding.Muted && finding.Severity == AlertSeverityLevel.Warning && _lastAttentionAlert.ContainsKey(key))
                {
                    /* The cooldown of an earlier alert holds this Warning. A Critical that rises from it passes that cooldown. */
                    _attentionEscalation.Record(key, finding.Severity);
                }
            }
            else if (_activeAttentionAlert.TryGetValue(key, out var wasActive) && wasActive)
            {
                var clear = JudgeEventClear(key, AttentionEvaluator.MetricName, [AttentionWindowSql.CollectorName], now, "client timeouts",
                    s => !JudgeGroup(s.Databases.Count == 0 ? null : s.Databases[0], s.ClientApp).Silenced,
                    _ => _attentionStandingRate.GetValueOrDefault(key) >= warningFloor);
                if (clear.StaysOpen)
                {
                    _checkFailures.Succeeded((key, "client timeouts"));
                    return;
                }

                ForgetEventAlert(key, AttentionEvaluator.MetricName);
                _activeAttentionAlert[key] = false;
                _attentionEscalation.Close(key);
                await ClearTakenOverAsync(new AlertResolution(
                    key, serverName, AttentionEvaluator.MetricName,
                    EscalationSeed.ClientTimeoutsClearedTitle,
                    clear.Reason is { } unread
                        ? $"{serverName}: Client Timeouts alert resolved - {unread}"
                        : string.Create(CultureInfo.InvariantCulture,
                            $"{serverName}: Client timeouts over the last {reading.CoveredMinutes:N0} minutes are back below threshold"),
                    NotRechecked: clear.Reason is not null), suppressed, now, ct);
                readClock.Restart();
            }
            _checkFailures.Succeeded((key, "client timeouts"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "client timeouts", ex, "Failed to check client timeouts for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "client timeouts", readClock.ElapsedMilliseconds);
            await EndUncheckedAttentionAsync(key, serverName, readFailed: true, suppressed, now, ct);
        }
    }

    /// <summary>
    /// Takes over the alert a restart left open, once per server. A failed history read is tried again on the next sweep. Its events
    /// are not stored, so it clears after a run that read every database since the start, and the 30 minutes start here.
    /// </summary>
    private async Task SeedOpenAttentionAsync(string key, DateTime now, CancellationToken ct)
    {
        if (_activeAttentionAlert.ContainsKey(key)
            || await ReadStandingAsync(key, AttentionEvaluator.MetricName, EscalationSeed.ClientTimeoutsClearedTitle, ct) is not { } standing)
        {
            return;
        }

        var fire = EndedBeforeThisSweep(key, AttentionEvaluator.MetricName) ? null : standing.NewestOpen();
        _activeAttentionAlert[key] = fire is not null;
        NoteIfOld(key, AttentionEvaluator.MetricName, fire, now);
        if (fire is not null)
        {
            _lastAttentionEvaluation[key] = now;
            _attentionStandingRate[key] = fire.CurrentValue;
            _openEventSources[(key, AttentionEvaluator.MetricName)] = [new AlertEventSource([], 1, DateTime.MinValue, _engineStartUtc, Unknown: true)];
        }
    }

    /// <summary>
    /// Ends an alert that no usable reading has checked for <see cref="AttentionEvaluator.StaleIncidentMinutes"/>, with the reason in the
    /// text. A clear that already waits for an unread database keeps its own limit (#13784).
    /// </summary>
    private async Task EndUncheckedAttentionAsync(string key, string serverName, bool readFailed, bool suppressed, DateTime now, CancellationToken ct)
    {
        if (!_activeAttentionAlert.TryGetValue(key, out var standing) || !standing
            || !_lastAttentionEvaluation.TryGetValue(key, out var lastEvaluated))
        {
            return;
        }

        var overdue = _eventClearDueSince.ContainsKey((key, AttentionEvaluator.MetricName))
            ? JudgeEventClear(key, AttentionEvaluator.MetricName, [AttentionWindowSql.CollectorName], now, "client timeouts", _ => true, _ => true).Reason
            : null;
        if (overdue is null && now - lastEvaluated < TimeSpan.FromMinutes(AttentionEvaluator.StaleIncidentMinutes))
        {
            return;
        }

        ForgetEventAlert(key, AttentionEvaluator.MetricName);
        _activeAttentionAlert[key] = false;
        _attentionEscalation.Close(key);
        _lastAttentionEvaluation.TryRemove(key, out _);
        await ClearTakenOverAsync(new AlertResolution(
            key, serverName, AttentionEvaluator.MetricName,
            EscalationSeed.ClientTimeoutsClearedTitle,
            overdue is not null ? $"{serverName}: Client Timeouts alert resolved - {overdue}"
            : readFailed ? string.Create(CultureInfo.InvariantCulture,
                $"{serverName}: Client Timeouts alert resolved - the attention data could not be read, so the rate has not been re-checked for {AttentionEvaluator.StaleIncidentMinutes} minutes")
            : string.Create(CultureInfo.InvariantCulture,
                $"{serverName}: Client Timeouts alert resolved - no fresh attention collector runs for {AttentionEvaluator.StaleIncidentMinutes} minutes, so the rate could not be re-checked (the attention collector may be disabled, slow or failing)"),
            NotRechecked: true), suppressed, now, ct);
    }

    /// <summary>
    /// The server's Client Timeouts baseline (#5736), cached. No baseline (floors alone grade) is kept
    /// <see cref="AttentionBaselineMath.NoBaselineRefreshMinutes"/> minutes. A failed read throws, so nothing fires, and for
    /// <see cref="AttentionBaselineMath.RetryAfterFailureMinutes"/> the answer is the skip sentinel with no new failure.
    /// </summary>
    private async Task<(bool SkipEvaluation, AttentionBaseline? Baseline)> GetAttentionBaselineAsync(string key, DateTime now, CancellationToken ct)
    {
        if (_attentionBaselines.TryGetValue(key, out var held))
        {
            if (held.Failed && now - held.ReadAt < TimeSpan.FromMinutes(AttentionBaselineMath.RetryAfterFailureMinutes))
            {
                return (true, null);
            }

            var keptFor = held.Baseline?.Rate is null
                ? TimeSpan.FromMinutes(AttentionBaselineMath.NoBaselineRefreshMinutes)
                : TimeSpan.FromHours(AttentionBaselineMath.RefreshHours);
            if (!held.Failed && now - held.ReadAt < keptFor)
            {
                return (false, held.Baseline);
            }
        }

        try
        {
            var baseline = await _readAdapter.GetAttentionBaselineAsync(key, now, ct);
            _attentionBaselines[key] = new AttentionBaselineEntry(now, baseline, Failed: false);
            return (false, baseline);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch
        {
            _attentionBaselines[key] = new AttentionBaselineEntry(now, null, Failed: true);
            throw;
        }
    }

    /// <summary>
    /// Adds the Runnable Queue card's top-request items (#5641) from the newest query snapshot (the unfiltered, threshold-zero
    /// read the High CPU maintenance probe uses), ranked in <see cref="AlertContextBuilders.BuildRunnableQueueRequestItems"/>.
    /// Own clock, so a fault records when this read ran. Log-and-degrade: the fire is decided, so a failed read is a Warning
    /// counted on the #3013 surface and costs the card its request items.
    /// </summary>
    private async Task AddRunnableQueueRequestItemsAsync(
        AlertContext queueContext, string key, string serverName, CancellationToken ct)
    {
        var requestClock = Stopwatch.StartNew();
        try
        {
            var activeRequests = await _readAdapter.GetLongRunningQueriesAsync(
                key,
                thresholdMinutes: 0,
                maxResults: ActiveMaintenanceProbeMaxRows,
                excludeSpServerDiagnostics: false,
                excludeWaitFor: false,
                excludeBackups: false,
                excludeMiscWaits: false,
                excludeCdc: false,
                Array.Empty<string>(),
                LongRunningQueryExclusions.None,
                orderByCpu: true,
                cancellationToken: ct);
            /* The read is CPU-ranked ahead of its cap (round 1 of #5709), so the top 3 are the top 3 of the whole
               snapshot. A full page means rows beyond it exist, so the trailer says "at least N more". */
            foreach (var requestItem in AlertContextBuilders.BuildRunnableQueueRequestItems(
                activeRequests.Sessions, readHitCap: activeRequests.Sessions.Count >= ActiveMaintenanceProbeMaxRows))
            {
                queueContext.Details.Add(requestItem);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read active sessions for the Runnable Queue card's top requests on {Server} after {ElapsedMs} ms - the alert fires without them: {Message}",
                serverName, requestClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "runnable queue top requests", requestClock.ElapsedMilliseconds);
        }
    }
}
