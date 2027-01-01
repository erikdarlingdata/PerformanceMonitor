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
    /// Advances one gated metric's persistence record by one observation and returns the edge and whether an incident is open.
    /// The one mechanism over <see cref="AlertPersistenceGate"/> for every gated arm (#3282, #3653).
    /// <para>Count only a sample not counted yet: sweeps outpace collection, so an instant equal to
    /// <see cref="AlertPersistenceRecord.LastObservedSampleUtc"/> holds the streak and writes nothing. Test equality, not order
    /// (#3744): a clock can run backwards (fall back, V134 frame change #3730) and those are new samples.</para>
    /// <para>A null instant counts every sweep, since silence looks like health. When two CPU samples land between sweeps, both
    /// are fed oldest first (#5642). A caller with no reading must return first: a null is neither breach nor clear.</para>
    /// </summary>
    /// <param name="records">The per-server record cache for this metric, seeded from the store at startup.</param>
    /// <param name="metricName">The <c>(server, metric)</c> key the record is persisted under.</param>
    /// <param name="sampleUtc">
    /// The observation's sample instant, compared for equality only, or null. Naive UTC, except a pre-V134 CPU row in the
    /// target's local clock (<see cref="AlertServerSnapshot.CpuSampleTimeUtc"/>).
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
    /// Observes one sweep's incidents for a metric and returns the totals for the fired alert.
    /// <para>Call on every sweep that fetched rows, not only delivering ones, or events aging out during a cooldown are
    /// undercounted. Grouping is uncapped. An unreadable store yields an empty map: never lose a firing alert to bookkeeping.</para>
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
    /// Lite's per-check cooldown test. Generic in the key (#2166) because a string key would need a delimiter no <c>sysname</c>
    /// can contain. #4732: a stamp ahead of <paramref name="now"/> (clock stepped back) is replaced by
    /// <see cref="LastFiredStamp.TryGet"/>. A cooldown of zero or less never holds.
    /// </summary>
    private static bool CooldownElapsed<TKey>(
        ConcurrentDictionary<TKey, DateTime> lastFired, TKey key, DateTime now, TimeSpan cooldown)
        where TKey : notnull =>
        !LastFiredStamp.TryGet(lastFired, key, now, out var last) || now - last >= cooldown;

    public static string DeadlocksClearedText(string serverName, int count, int threshold) =>
        count == 0
            ? $"{serverName}: No deadlocks in the last hour"
            : $"{serverName}: {count} {(count == 1 ? "deadlock" : "deadlocks")} in the last hour, below the threshold of {threshold}";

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
    /// The tier a "High CPU" fire wears (#3653): Critical at <see cref="ServerHealthThresholds.CpuCriticalPercent"/>, the ladder
    /// the fleet card and calendar share (#3539). <c>CpuThresholdPercent</c> still decides whether it fires.
    /// </summary>
    public static AlertSeverityLevel GradeCpuFire(double cpuPercent) =>
        cpuPercent >= ServerHealthThresholds.CpuCriticalPercent
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    /// <summary>
    /// Delivers one fired alert and logs it (#1681). Every family routes through here. It logs before delivery, because
    /// delivery swallows its own failures.
    /// <para>Returns the deliverer's answer (#4752) so a family can retry when every channel failed (<see cref="AfterFire"/>). A
    /// split reports <see cref="FailedSendBackoff.ReportForSplit"/> (#4822). <c>null</c> reads as delivered.</para>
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

        var delivery = await _deliverer.DeliverAndReportAsync(outcome, ct);
        if (!outcome.Muted && outcome.Hold is null && (delivery is null || delivery.ReachedSomebody))
        {
            _reachedSomebody[(outcome.ServerKey, outcome.MetricName, outcome.Subject)] = true;
        }

        return delivery;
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
    /// The cooldown gate letting a Warning-to-Critical escalation (#5715) skip the cooldown, but not while <c>_failedSends</c>
    /// holds an open streak (#4752), or a Critical would retry every evaluation with all channels down.
    /// <paramref name="family"/> is the string passed to <see cref="AfterFire"/>.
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
    /// <para><paramref name="retryHeld"/> treats a send that the notification cooldown held the same way. That cooldown can end well
    /// before this one does: it started with another send. Returns true when the alert is to be tried again.</para>
    /// </summary>
    private bool AfterFire<TKey>(
        string family, ConcurrentDictionary<TKey, DateTime> stamps, TKey key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery, bool retryHeld = false)
        where TKey : notnull
    {
        /* Families with a second "already reported" marker (a count watermark, a collection time, a
           last-alerted level, a saved watermark) put it back at their own call site: this method only
           knows the cooldown. */
        var streakKey = Convert.ToString(key, CultureInfo.InvariantCulture) ?? string.Empty;
        var held = retryHeld && FailedSendBackoff.HeldByCooldown(delivery);
        if (!held && !EveryChannelFailed(delivery))
        {
            _failedSends.RecordDelivered(family, streakKey);
            return false;
        }

        var delay = _failedSends.RecordFailure(family, streakKey, now, cooldown, out var failures);
        stamps[key] = now - cooldown + delay;
        _logger?.LogInformation(
            "{Reason} for {Family} on {Key} (attempt {Failures}); trying again in {Delay}",
            held ? "The notification cooldown held the message" : "Every channel failed", family, streakKey, failures, delay);
        return true;
    }

    /// <summary>
    /// Reports a condition-recovered transition to the optional host callback. Checks call
    /// <see cref="ClearAsync"/>, which decides whether and when. Callback failures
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
