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
    /// <summary>#7083: the one mute question every fire site asks. A mute rule wins; else a digest rule's window holds the fire back
    /// for the daily digest (Lite passes no digest delegate, so it never holds). See <see cref="MuteJudgment"/>.</summary>
    private MuteJudgment JudgeMute(AlertMuteContext context) => MuteJudgment.Judge(_isAlertMuted, _digestWindowReason, context);

    /// <summary>
    /// Advances one gated metric's persistence record by one observation and returns the edge it produced plus whether an incident
    /// is open afterwards. The one mechanism over <see cref="AlertPersistenceGate"/> for every gated arm (High CPU #3282, tempdb
    /// Space and Blocking Wait Time #3653 A5). The bar is per observation, so the blocking arm's disjunction rides one gate.
    ///
    /// <para>An observation counts only when it is a sample this subject has not counted yet. Sweeps run every 30 s
    /// (<c>s_alertSweepInterval</c>) but readings advance at the collector's cadence, so without <paramref name="sampleUtc"/> one
    /// row would advance the streak each sweep. A sample instant equal to <see cref="AlertPersistenceRecord.LastObservedSampleUtc"/>
    /// holds the streak and writes nothing, and the caller still learns whether an incident is open for the standing reminder.</para>
    ///
    /// <para>"Not counted yet" is equality, not order (#3744): the identity can only move earlier when a clock runs backwards,
    /// and both real cases are new samples that must count. One is the autumn fall-back (a local CPU sample_time repeats an hour,
    /// so <c>&gt;</c> would freeze the gate on every non-UTC server), the other the V134 frame change (#3730), where a record
    /// persisted with a local instant reads older east of UTC. Equality is frame-blind, so the switch costs at most one extra
    /// count per server and needs no persisted frame tag.</para>
    ///
    /// <para>A null sample instant counts every sweep: weaker persistence, but silence is the one failure a monitoring product
    /// cannot tell from health (see <see cref="AlertServerSnapshot.CpuSampleTimeUtc"/>, <see cref="TempDbSpaceInfo.CollectionTimeUtc"/>).</para>
    ///
    /// <para>Where two samples land between sweeps, the CPU arm feeds both, oldest first (#5642, <c>SelectCpuObservations</c>),
    /// because collector batches would otherwise make "three samples" mean three passes. The write is skipped when the record is
    /// value-equal.</para>
    ///
    /// <para>Not the gate for absent data: a caller with no reading must return first, because a null is neither a breach nor
    /// a clear.</para>
    /// </summary>
    /// <param name="records">The per-server record cache for this metric, seeded from the store at startup.</param>
    /// <param name="metricName">The <c>(server, metric)</c> key the record is persisted under.</param>
    /// <param name="sampleUtc">
    /// The observation's sample instant, the newest stored row's identity, compared for equality only, or null for a host that has
    /// none. Naive UTC for every arm, except the CPU arm on a row written before V134 (the target's local clock, see
    /// <see cref="AlertServerSnapshot.CpuSampleTimeUtc"/>).
    /// </param>
    /// <returns>The edge this observation produced, and whether the subject is firing after it.</returns>
    private async Task<(PersistenceOutcome Outcome, bool IncidentOpen)> ObservePersistenceAsync(
        ConcurrentDictionary<string, AlertPersistenceRecord> records, string metricName, string key,
        DateTime? sampleUtc, bool breaching, int breachSamples, int clearSamples)
    {
        var priorRecord = records.TryGetValue(key, out var cached) ? cached : AlertPersistenceRecord.Initial;

        /* != and not > — a different instant is a different sample whichever clock stamped it; the summary
           above says why order was the wrong test (#3744). */
        bool freshSample = !sampleUtc.HasValue
            || !priorRecord.LastObservedSampleUtc.HasValue
            || sampleUtc.Value != priorRecord.LastObservedSampleUtc.Value;

        if (!freshSample)
        {
            return (PersistenceOutcome.None, priorRecord.State.Firing);
        }

        var evaluation = AlertPersistenceGate.Evaluate(priorRecord.State, breaching, breachSamples, clearSamples);
        var nextRecord = new AlertPersistenceRecord(evaluation.State, sampleUtc ?? priorRecord.LastObservedSampleUtc);

        if (!nextRecord.Equals(priorRecord))
        {
            records[key] = nextRecord;
            await SavePersistenceAsync(key, metricName, nextRecord);
        }

        return (evaluation.Outcome, nextRecord.State.Firing);
    }

    /// <summary>
    /// Persists one server's gate record for one metric (#3282, #3653 A5), absorbing store failures: the gate already decided
    /// from the in-memory record, so a dropped write costs the streak across a restart and never an alert.
    /// </summary>
    private async Task SavePersistenceAsync(string key, string metricName, AlertPersistenceRecord record)
    {
        try
        {
            await _stateStore.SaveAlertPersistenceAsync(key, metricName, record);
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's counter, and Warning rather than Error — the same call
               SaveOccurrencesAsync makes for the same reason. That counter is about READS the alert pass
               performs and swallows, measured against a denominator of alert passes; a write in its
               numerator would read as the pass going blind on a condition when in fact the condition was
               evaluated correctly and only the memory of it was lost. The seed LOAD above is a read and is
               counted there. One catch block for every gated metric, so the census exemption is one entry. */
            _logger?.LogWarning("Could not persist the {Metric} persistence gate for {ServerKey}: {Message}", metricName, key, ex.Message);
        }
    }

    /* ---------------- per-fingerprint occurrence counters (#2216) ---------------- */

    /// <summary>
    /// Observes one sweep's incidents for a metric: loads the persisted per-fingerprint state, accumulates this sweep's window
    /// counts, persists when there is something to write, and returns the totals for the fired alert.
    ///
    /// <para>Called on every sweep that fetched rows, not only delivering ones: the accumulator keeps a mark separate from
    /// <see cref="RollingCountAlertGate"/>'s, and observing only at delivery would undercount events that age out during a
    /// cooldown. The grouping is uncapped because the render cap is a display budget.</para>
    ///
    /// <para>A store that cannot answer yields an empty map (first contact). A firing alert is never lost to bookkeeping.</para>
    /// </summary>
    private async Task<OccurrenceTotals> ObserveOccurrencesAsync(
        string key, string metricName, IReadOnlyList<AlertIncident> incidents, DateTime now)
    {
        IReadOnlyDictionary<string, IncidentOccurrenceState> persisted;
        try
        {
            persisted = await _stateStore.LoadIncidentOccurrencesAsync(key, metricName)
                ?? EmptyOccurrenceStates;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: an occurrence total is bookkeeping ABOUT an alert,
               not the condition read the alert is judged on. The check still fires or resolves on its own
               evidence when this fails, so alerting did not go blind — it lost a count. */
            _logger?.LogWarning("Could not load incident occurrences for {Metric}: {Message}", metricName, ex.Message);
            persisted = EmptyOccurrenceStates;
        }

        var result = IncidentOccurrenceAccumulator.Accumulate(incidents, persisted, now, OccurrenceStaleAfter);

        if (result.Changed)
        {
            await SaveOccurrencesAsync(key, metricName, result.States);
        }

        return new OccurrenceTotals(result.States);
    }

    /// <summary>
    /// Records the falling edge: the metric has no incidents left, so its counters are cleared and the next incident starts from 1
    /// with a fresh start time. An empty set is the clear (see <see cref="IAlertStateStore.SaveIncidentOccurrencesAsync"/>).
    /// </summary>
    private Task ClearOccurrencesAsync(string key, string metricName) =>
        SaveOccurrencesAsync(key, metricName, EmptyOccurrenceStates);

    private async Task SaveOccurrencesAsync(
        string key, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states)
    {
        try
        {
            await _stateStore.SaveIncidentOccurrencesAsync(key, metricName, states);
        }
        catch (Exception ex)
        {
            /* A dropped write costs accuracy on the next delivery's total — that fingerprint reads as new
               and restarts, with a start time saying so — never a missed or duplicated alert. */
            /* NOT counted by #3013's counter: a WRITE, and the counter is about reads the alert pass performs
               and swallows. Logged at Warning for the same reason. */
            _logger?.LogWarning("Could not persist incident occurrences for {Metric}: {Message}", metricName, ex.Message);
        }
    }

    /// <summary>
    /// This sweep's per-fingerprint totals for the fired alert's incidents. The accounting runs once per sweep, so
    /// <see cref="Decorate"/> is a pure lookup for every incident, including those past the render cap.
    /// </summary>
    private readonly struct OccurrenceTotals
    {
        private readonly IReadOnlyDictionary<string, IncidentOccurrenceState> _states;

        internal OccurrenceTotals(IReadOnlyDictionary<string, IncidentOccurrenceState> states) =>
            _states = states;

        /// <summary>
        /// The builder's pre-render hook. Attaches each incident's total. An incident with no state (a blank fingerprint, or a render
        /// grouping key the sweep did not produce) passes through carrying null, which reads as "no total available", not zero.
        /// </summary>
        internal IReadOnlyList<AlertIncident> Decorate(IReadOnlyList<AlertIncident> incidents)
        {
            if (_states is null || _states.Count == 0)
            {
                return incidents;
            }

            var decorated = new List<AlertIncident>(incidents.Count);
            foreach (var incident in incidents)
            {
                decorated.Add(
                    incident is not null
                    && !string.IsNullOrEmpty(incident.DedupKey)
                    && _states.TryGetValue(incident.DedupKey, out var state)
                        ? incident with
                        {
                            TotalOccurrences = state.TotalOccurrences,
                            IncidentStartedUtc = state.IncidentStartedUtc,
                            /* #2361: LastObservedUtc already exists on the state -- it is the value the
                               staleness horizon compares against so a flat incident does not expire itself.
                               It simply never reached the incident. This is a projection, not a new
                               measurement, which is why it rides the same hook as the two above it. */
                            LastEventUtc = state.LastObservedUtc,
                        }
                        : incident!);
            }

            return decorated;
        }
    }

    /* ---------------- helpers ---------------- */

    /// <summary>
    /// Lite's per-check cooldown test: no prior fire, or the cooldown has elapsed.
    ///
    /// <para>Generic in the key type (#2166) so a family scoped by more than one thing keys it structurally. The database-state
    /// family keys by (server, database, state), where a string key would need a delimiter no <c>sysname</c> can contain, and
    /// SQL Server permits <c>|</c>.</para>
    ///
    /// <para>#4732: a stamp ahead of <paramref name="now"/> (the wall clock stepped back) is replaced by <paramref name="now"/> in
    /// <paramref name="lastFired"/> by <see cref="LastFiredStamp.TryGet"/>. A cooldown of zero or less never holds.</para>
    /// </summary>
    private static bool CooldownElapsed<TKey>(
        ConcurrentDictionary<TKey, DateTime> lastFired, TKey key, DateTime now, TimeSpan cooldown)
        where TKey : notnull =>
        !LastFiredStamp.TryGet(lastFired, key, now, out var last) || now - last >= cooldown;

    /// <summary>
    /// The tier a "Deadlocks Detected" fire wears (#3653): Critical when the window's deadlock rate reaches the deadlock health
    /// band's Critical tier (<see cref="IAlertEngineSettings.DeadlockRateThresholds"/>), Warning otherwise. The window is one
    /// hour, so the count is the hourly rate. The band's Healthy and Warning both map to Warning, because the count knob already
    /// decided this fire was asked for.
    /// </summary>
    public static AlertSeverityLevel GradeDeadlockFire(int deadlockCount, DeadlockRateThresholds tiers) =>
        ServerHealthClassifier.DeadlockSeverity(deadlockCount, TimeSpan.FromHours(RollingCountWindowHours), tiers)
            == HealthSeverity.Critical
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    /// <summary>
    /// The tier a "High CPU" fire wears (#3653): Critical at the CPU health band's Critical bar
    /// (<see cref="ServerHealthThresholds.CpuCriticalPercent"/>), Warning otherwise. The band's (80, 95) ladder is shared with
    /// the fleet card, <c>get_fleet_overview</c>, <c>/api/fleet</c> and the Performance Calendar (#3539 A2), so the alert row and
    /// the card agree on the colour of the same minute.
    ///
    /// <para>The quantity is <c>alertCpuValue</c>, SQL Server's ring-buffer percent. This arm never sees a PostgreSQL target.
    /// <c>CpuThresholdPercent</c> still decides whether it fires, so an operator who set 97 sees every fire Critical.</para>
    /// </summary>
    public static AlertSeverityLevel GradeCpuFire(double cpuPercent) =>
        cpuPercent >= ServerHealthThresholds.CpuCriticalPercent
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    /// <summary>
    /// Delivers one fired alert and logs it (#1681). Every family routes through here, so no family can fire without a log line
    /// while its resolution is logged. Logged at Warning, with the wording of <see cref="AlertFiringLog"/>.
    ///
    /// <para>The log happens before delivery, because delivery does I/O and swallows its own failures, and an alert whose
    /// delivery hung or failed is the one an operator looks for.</para>
    ///
    /// <para>Returns the deliverer's <see cref="IAlertDeliverer.DeliverAndReportAsync"/> answer (#4752) so a family can retry when
    /// every channel failed (<see cref="AfterFire"/>). A per-event split reports the delivery
    /// <see cref="FailedSendBackoff.ReportForSplit"/> picks (#4822). <c>null</c> (no send attempted, or a throw outside the
    /// channels) is "unreported" and reads as delivered.</para>
    /// </summary>
    private async Task<AlertDelivery?> FireAsync(AlertOutcome outcome, CancellationToken ct)
    {
        /* #5320 (part of #4348): the statement filter runs on every fire, before the log line and before any
           deliverer sees the outcome. Mute rules were evaluated by the family on the RAW text and arrive as
           outcome.Muted, so a rule keyed on a statement still matches; only what leaves the process (the log,
           the channels, the history row) is filtered. Both deliverers re-derive their text from the context, so
           the context is rewritten, not just DetailText. */
        /* #5484: when the start-up warm-up is still running, wait for it here, asynchronously (Lite fires from its UI
           thread), so the filter's own blocking wait finds the warm-up done or the 3 s deadline passed. */
        await SensitiveStatements.WhenWarmAsync();
        outcome = AlertStatementFilter.MarkJudged(AlertStatementFilter.Apply(outcome));

        /* #10047: a recovery name is logged at Information as RESOLVED, every other firing at Warning as before. */
        var entry = AlertFiringLine.For(
            outcome.ServerName,
            outcome.MetricName,
            outcome.Severity?.ToString() ?? "Warning",
            outcome.ShortMessage,
            outcome.Muted,
            outcome.Hold is not null,
            recoveryMessage: outcome.ShortMessage ?? outcome.DetailText);
        if (entry.IsRecovery)
        {
            _logger?.LogInformation("{Line}", entry.Line);
        }
        else
        {
            _logger?.LogWarning("{Line}", entry.Line);
        }

        return await _deliverer.DeliverAndReportAsync(outcome, ct);
    }

    /// <summary>
    /// True when the send was attempted and nothing reached an operator (#4752). The rule is in
    /// <see cref="FailedSendBackoff.EveryChannelFailed"/>, shared with every other caller.
    /// </summary>
    private static bool EveryChannelFailed(AlertDelivery? delivery) =>
        FailedSendBackoff.EveryChannelFailed(delivery);

    /// <summary>
    /// How long to wait before retrying an alert whose <paramref name="consecutiveFailures"/>-th consecutive send failed
    /// (#4752): a minute, doubling each failure, never longer than <paramref name="cooldown"/>. The exponent is bounded so a
    /// channel down for days cannot overflow.
    /// </summary>
    public static TimeSpan ChannelFailureRetryDelay(int consecutiveFailures, TimeSpan cooldown)
    {
        var exponent = Math.Clamp(consecutiveFailures - 1, 0, 20);
        var delay = TimeSpan.FromMinutes(1L << exponent);
        return delay < cooldown ? delay : (cooldown < TimeSpan.Zero ? TimeSpan.Zero : cooldown);
    }

    /// <summary>
    /// The cooldown gate of a family that lets a Warning-to-Critical escalation (#5715) skip the cooldown, but only while the
    /// family and key have no open failure streak in <c>_failedSends</c> (#4752). During a streak the gate waits for
    /// <see cref="CooldownElapsed"/>, since <see cref="AfterFire"/> back-dated the stamp to the retry delay. Without it a Critical
    /// retries on every evaluation while every channel is down. <paramref name="family"/> is the string the site passes to
    /// <see cref="AfterFire"/>.
    /// </summary>
    private bool EscalationOpensGate<TKey>(
        string family, TKey key, bool escalation, ConcurrentDictionary<TKey, DateTime> stamps, DateTime now,
        TimeSpan cooldown)
        where TKey : notnull
    {
        if (escalation
            && !_failedSends.HasOpenStreak(family, Convert.ToString(key, CultureInfo.InvariantCulture) ?? string.Empty, now))
        {
            return true;
        }

        return CooldownElapsed(stamps, key, now, cooldown);
    }

    /// <summary>
    /// Runs after every family fire (#4752). Families stamp their cooldown before delivery, so an alert whose every channel
    /// failed (HTTP 429 or 5xx, timeout, unreachable mail server) would be silent for the whole cooldown. When
    /// <see cref="EveryChannelFailed"/>, this counts the failure in <c>_failedSends</c> and sets <c>last = now - cooldown + delay</c>
    /// so the cooldown opens <see cref="ChannelFailureRetryDelay"/> after this fire. Any other result ends the failure streak.
    /// </summary>
    private void AfterFire<TKey>(
        string family, ConcurrentDictionary<TKey, DateTime> stamps, TKey key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery)
        where TKey : notnull
    {
        /* Families with a second "already reported" marker (a count watermark, a collection time, a
           last-alerted level, a saved watermark) put it back at their own call site: this method only
           knows the cooldown. */
        var streakKey = Convert.ToString(key, CultureInfo.InvariantCulture) ?? string.Empty;
        if (!EveryChannelFailed(delivery))
        {
            _failedSends.RecordDelivered(family, streakKey);
            return;
        }

        var delay = _failedSends.RecordFailure(family, streakKey, now, cooldown, out var failures);
        stamps[key] = now - cooldown + delay;
        _logger?.LogInformation(
            "Every channel failed for {Family} on {Key} (failure {Failures}); trying again in {Delay}",
            family, streakKey, failures, delay);
    }

    /// <summary>
    /// Puts a worsening gate's last-alerted level back to what it was before a fire (#4752): the prior
    /// level when there was one, no entry when the failed fire was the first.
    /// </summary>
    private static void RestoreAlertedLevel(ConcurrentDictionary<string, double> levels, string key, double? prior)
    {
        if (prior is { } level)
        {
            levels[key] = level;
        }
        else
        {
            levels.TryRemove(key, out _);
        }
    }

    /// <summary>
    /// Reports a condition-recovered transition to the optional host callback. Callback failures
    /// are logged and swallowed — a broken toast/log hook must not abort the sweep.
    /// </summary>
    private async Task NotifyResolutionAsync(AlertResolution resolution, CancellationToken ct)
    {
        if (_resolutionCallback is null)
        {
            return;
        }

        try
        {
            await _resolutionCallback(resolution, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: this is the DELIVERY path, not a condition read.
               A failed delivery is a different fact with a different remedy, and #3013 deliberately left
               alerting on the alerting out of scope as its own decision. */
            _logger?.LogError(ex, "Alert resolution callback failed for {Server} / {Metric}: {Message}",
                resolution.ServerName, resolution.MetricName, ex.Message);
        }
    }
}
