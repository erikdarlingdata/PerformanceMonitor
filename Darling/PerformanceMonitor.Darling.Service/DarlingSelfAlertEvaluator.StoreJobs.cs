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
/// The store maintenance job self-alerts: policy jobs, job cadence, retention holds, raw purge, compose, notification channels, toast and Slack, plan content and checkpointer pressure, with their episode recovery (#12489).
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /// <summary>
    /// Renders the (shortMessage, detail, currentValue) for a listener's TLS certificate alert. The subject and thumbprint match the
    /// host's startup log line. The descriptor (<c>tls</c>) supplies the two nouns.
    /// <para>Expired outranks not-yet-valid when both hold, because fixing the clock cannot bring an expired certificate back. A
    /// load refusal outranks both and is rendered from its reason alone, as it has no dates.</para>
    /// </summary>
    private static (string ShortMessage, string Detail, string CurrentValue) RenderListenerTlsCert(
        TlsListenerDescriptor tls, WebTlsCertReport report, DateTime now, bool expired, bool refusedNotYetValid,
        string? loadRefusal)
    {
        if (loadRefusal is not null)
        {
            /* The reason is the loader's own message: one line, capped, because it lands in the detail text the
               mute pre-fill parses line by line. */
            var reason = CustomAlertEvaluator.SanitizeDisplayText(loadRefusal, MaxTlsLoadRefusalLength);
            var because = reason.Length == 0 ? string.Empty : $" ({reason})";
            var refusedValue = "not loaded; not being served";
            var refusedShort =
                $"{tls.Surface} TLS certificate COULD NOT BE LOADED: {tls.Endpoint} is loopback-only";
            var refusedDetail =
                $"The {tls.Surface}'s configured TLS certificate could not be loaded when the service started{because}, "
                + $"so the host refused to expose the {tls.Endpoint}: it is bound LOOPBACK-ONLY. Unreachable from the "
                + "network, and it will not fall back to plain HTTP. Check the certificate file or files, the password, "
                + "and that the private key matches the certificate, then restart the service so the host loads it again.";
            return (refusedShort, refusedDetail, refusedValue);
        }

        var notAfter = report.NotAfterUtc.UtcDateTime;
        var certRef = $"Certificate: subject {report.Subject}, thumbprint {report.Thumbprint}.";

        if (refusedNotYetValid && !expired)
        {
            var notBefore = report.NotBeforeUtc.UtcDateTime;
            var currentValue = $"not valid until {notBefore:u}; not being served";
            var shortMessage =
                $"{tls.Surface} TLS certificate NOT YET VALID (valid from {notBefore:u}): {tls.Endpoint} is loopback-only";

            /* Two tenses, because the operator reads this on the alert channel at some later hour: while the
               window is still ahead, the clock is the likely culprit and the date is what to check it
               against; once the window has opened, the only thing still wrong is that this process decided
               before it did — and it will not re-decide without a restart, which is the one fact that would
               otherwise surprise them. */
            var clockLine = now < notBefore
                ? $"The window opens {notBefore:u}: if that is in the past by any wall clock you trust, this host's clock "
                  + "is behind; if it is genuinely ahead, the certificate installed is one issued for a future rotation."
                : $"The window opened {notBefore:u}, after the service started. The host judged the certificate once, at load, "
                  + "and stays loopback-only on that verdict until it is restarted.";
            var detail =
                $"The {tls.Surface}'s configured TLS certificate was not yet valid when the service started (not valid "
                + $"until {notBefore:u}), so the host refused to serve it and the {tls.Endpoint} is bound LOOPBACK-ONLY. "
                + $"Unreachable from the network, and it will not fall back to plain HTTP. The token is still required on the loopback listener. {clockLine} Correct the system "
                + "clock or install the currently-valid certificate, then restart the service so the host loads it "
                + $"again. {certRef}";
            return (shortMessage, detail, currentValue);
        }

        if (expired)
        {
            var agoDays = Math.Max(0, (int)Math.Floor((now - notAfter).TotalDays));
            var currentValue = $"expired {notAfter:u}";
            var shortMessage =
                $"{tls.Surface} TLS certificate EXPIRED {notAfter:u} ({agoDays} day{(agoDays == 1 ? string.Empty : "s")} ago)";
            var detail =
                $"The {tls.Surface}'s TLS certificate expired on {notAfter:u}. An expired certificate fails every TLS "
                + $"handshake, so the {tls.Endpoint} is unreachable now and binds loopback-only on the next service restart, with the token still required. "
                + $"Install a renewed certificate and restart the service. {certRef}";
            return (shortMessage, detail, currentValue);
        }

        var days = Math.Max(0, (int)Math.Ceiling((notAfter - now).TotalDays));
        var plural = days == 1 ? string.Empty : "s";
        var current = $"expires {notAfter:u} (in {days} day{plural})";
        var shortMsg = $"{tls.Surface} TLS certificate expires in {days} day{plural} ({notAfter:u})";
        var det =
            $"The {tls.Surface}'s TLS certificate expires on {notAfter:u}, in {days} day{plural}. When it lapses the {tls.Endpoint} "
            + "stops serving (it fails closed to loopback-only with the token still required, never plain HTTP), so renew it and restart the "
            + $"service before then. {certRef}";
        return (shortMsg, det, current);
    }

    /// <summary>
    /// Isolating entry point for the hourly store background-job health sweep, the fleet-level twin of
    /// <see cref="EvaluateDiskPressureAsync"/>. A throwing seam (the pre-deliver mute check or the re-arm delegate)
    /// must not escape into the un-guarded collection sweep loop. Cancellation still propagates.
    /// Takes the whole <see cref="StorePolicyJobHealth"/> because the census line and the failure arm cover healthy
    /// jobs too (#3816).
    /// </summary>
    public async Task EvaluatePolicyJobsAsync(
        StorePolicyJobHealth reading,
        Func<long, Task<bool>> rearmAsync,
        CancellationToken cancellationToken)
    {
        try
        {
            await ApplyPolicyJobsStuckAsync(reading, rearmAsync, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the reading is a parameter; the read that
               produces it is counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Store policy-job health self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Isolating entry point for the #2136 Store Job Over Cadence check, run on the hourly compression-job health sweep.
    /// Same failure isolation as <see cref="EvaluatePolicyJobsAsync"/>.
    /// </summary>
    public async Task EvaluateStoreJobCadenceAsync(
        IReadOnlyList<StoreJobCadenceReading> jobs, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyStoreJobCadenceAsync(jobs, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the readings are a parameter; the read that produces
               them is counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Store-job cadence self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Store Job Over Cadence condition (#2136): a job whose last successful run used at least
    /// the warning share of its schedule interval. WARNING at the store knob (V57, default 25), CRITICAL fixed at 100.
    /// A STANDING condition: fire once, re-fire after the cooldown, one "Store Job Cadence Recovered" row when a later
    /// run is under the warning threshold. A job with no interval or no completed run is skipped without touching
    /// its standing state.
    ///
    /// <para>"Extend the job's schedule_interval" is wrong for a continuous-aggregate refresh, whose interval is also
    /// its <c>end_offset</c>, so <see cref="TimescaleSupport.ScheduleIntervalDoublesAsEndOffset"/> branches the advice
    /// by policy proc (#3060).</para>
    ///
    /// <para>The query_stats io hourly policy (and its sample-count child) has an end offset of its own (#11477).
    /// Its advice names it through <see cref="TimescaleSupport.OwnRefreshEndOffsetOfLabel"/>, because widening the
    /// interval leaves that end offset where it is.</para>
    /// </summary>
    internal async Task ApplyStoreJobCadenceAsync(
        IReadOnlyList<StoreJobCadenceReading> jobs, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        int warnPercent = _storeJobCadenceWarnPercent();

        foreach (var job in jobs)
        {
            if (job.ScheduleIntervalMs <= 0 || job.LastRunDurationMs is not long durationMs)
            {
                continue;
            }

            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            double percent = 100.0 * durationMs / job.ScheduleIntervalMs;
            var label = string.IsNullOrEmpty(job.JobName) ? $"job {key}" : $"{job.JobName} [{key}]";

            if (percent >= warnPercent)
            {
                _activeJobOverCadence[key] = true;
                await SeedStandingStateAsync(
                    _lastJobOverCadenceAlert, key, key, StoreKey(JobCadenceKeyPrefix + key), JobCadenceMetric, cancellationToken, ranked: true);
                /* #5493: a state alert (see ApplyCaptureDownAsync). */
                var decision = DecideStateAlert(_lastJobOverCadenceAlert, key, JobCadenceMetric, key, now, out var refire,
                    severityRank: percent >= 100.0 ? 2 : 1);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastJobOverCadenceAlert[key] = now;
                    bool critical = percent >= 100.0;
                    var delivery = await FireAsync(
                        StoreKey(JobCadenceKeyPrefix + key), _storeLabel, JobCadenceMetric,
                        $"{percent:F0}% of schedule interval", $"{warnPercent}%",
                        detail: StateRepeatNote(decision, refire) + $"Store background {label} last ran for {durationMs / 1000.0:F0}s against a " +
                            $"{job.ScheduleIntervalMs / 1000.0:F0}s schedule interval ({percent:F0}%). " +
                            (critical
                                ? "The job now takes at least as long as its own cadence, so runs back up behind each " +
                                  "other and everything it maintains (continuous-aggregate freshness, compression, " +
                                  "retention) falls further behind every cycle. "
                                : "These runtimes scale with raw data volume, so this is the early warning that the " +
                                  "store is outgrowing its job schedule. An onboarding wave moves this number first. ") +
                            "Compare the job's duration series in collect.store_metrics (object_kind = " +
                            "'background_job') to see the trend, and " +
                            (TimescaleSupport.OwnRefreshEndOffsetOfLabel(job.JobName) is { } ownEndOffset
                                ? "either reduce raw volume or scale the store host. Do NOT widen this job's " +
                                  "schedule_interval: this continuous-aggregate refresh policy has its own " +
                                  $"end_offset ({ownEndOffset}), so widening the interval does not move it, it " +
                                  "only delays when each hour lands. Narrow the refresh window or re-phase the " +
                                  "grid instead."
                            : TimescaleSupport.ScheduleIntervalDoublesAsEndOffset(job.JobName)
                                ? "either reduce raw volume or scale the store host. Do NOT widen this job's " +
                                  "schedule_interval: on a continuous-aggregate refresh policy it is also the " +
                                  "aggregate's end_offset, so widening it changes what the refresh " +
                                  "materializes. A wider still-filling tail is left unmaterialized, and on " +
                                  "the hourly tier the Query Store backfill horizon derived from it shortens " +
                                  "too. Narrow the refresh window or re-phase the grid instead."
                                : "either reduce raw volume, extend the job's schedule_interval deliberately, " +
                                  "or scale the store host."),
                        severity: critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                        shortMessage: $"{label} ran {percent:F0}% of its schedule interval",
                        numericCurrentValue: Math.Round(percent, 1),
                        numericThresholdValue: critical ? 100 : warnPercent,
                        cancellationToken);
                    NoteStateSend(JobCadenceMetric, key, delivery);
                }
            }
            else if (SawStateClear(JobCadenceMetric, key) && await EpisodeEndedAsync(
                _activeJobOverCadence, key, JobCadenceMetric, StoreKey(JobCadenceKeyPrefix + key), cancellationToken))
            {
                EndStateAlert(_lastJobOverCadenceAlert, key, JobCadenceMetric, key);
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(JobCadenceKeyPrefix + key), _storeLabel, JobCadenceMetric,
                    "Store Job Cadence Recovered",
                    /* The message names the store through the label too (#3500): an opted-in store's
                       resolution prose must not call it by the constant its own rows no longer carry. */
                    $"{_storeLabel}: {label} is back under {warnPercent}% of its schedule interval"), cancellationToken);
            }
        }
    }

    /// <summary>
    /// Isolating entry point for the #2813 Retention Held check, run on the same hourly sweep as
    /// <see cref="EvaluateStoreJobCadenceAsync"/>. Same failure isolation.
    /// </summary>
    public async Task EvaluateRetentionHoldsAsync(
        IReadOnlyList<RetentionHoldReading> policies, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyRetentionHoldsAsync(policies, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the policies are a parameter; the read that produces
               them is counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Retention-held self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Retention Held condition (#2813): a retention policy the coverage gate (#1680, #1877)
    /// has PAUSED whose tier has grown past its own horizon by the warning ratio or more.
    ///
    /// <para>Both halves are required. Paused alone is normal, because
    /// <see cref="TimescaleSupport.EnsureRetentionPoliciesAsync"/> creates every policy paused. Over-horizon alone is
    /// normal, because retention drops whole chunks. A ratio replaces a hold duration because nothing records when a
    /// policy was paused.</para>
    ///
    /// <para>WARNING at <c>retention_hold_warn_ratio</c>, CRITICAL at <c>retention_hold_critical_ratio</c> (#3297, V119),
    /// read live through <see cref="_retentionHoldWarnRatio"/> / <see cref="_retentionHoldCriticalRatio"/> (defaults
    /// <see cref="RetentionHoldWarnRatio"/> / <see cref="RetentionHoldCriticalRatio"/>). Both are read once per pass so
    /// one pass judges every policy on one pair. A critical tier below the warning tier is not corrected.
    /// A STANDING condition: fire once, re-fire on the cooldown, one "Retention Hold Cleared" resolution when the policy
    /// arms or the tier is under the warning ratio. A policy with no chunks, no measurable horizon or an unreadable
    /// span is skipped without touching its standing state.</para>
    ///
    /// <para>This check never acts: arming a held policy drops history its short consumer has not materialized
    /// (#7114), so the release is an operator's backfill.</para>
    /// </summary>
    internal async Task ApplyRetentionHoldsAsync(
        IReadOnlyList<RetentionHoldReading> policies, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        /* #3297: read BOTH tiers ONCE per pass, not per policy. A store reload can hot-swap the settings row
           mid-pass, and re-reading per policy would let one pass judge some policies on the old pair and the
           rest on the new one — a mixed reading no configuration ever held. */
        var warnRatio = _retentionHoldWarnRatio();
        var criticalRatio = _retentionHoldCriticalRatio();

        foreach (var policy in policies)
        {
            var key = policy.JobId.ToString(CultureInfo.InvariantCulture);

            /* No ratio = no signal. An armed policy is the healthy case; a policy with no chunks, no
               horizon, or an unreadable span is unmeasured, not innocent — either way it must not touch
               the standing state, or an unreadable probe would silently "resolve" a real hold. */
            if (policy.OverHorizonRatio is not double ratio)
            {
                if (policy.Armed)
                {
                    await ClearRetentionHoldAsync(key, policy, warnRatio, cancellationToken);
                }

                continue;
            }

            var label = string.IsNullOrEmpty(policy.HypertableName)
                ? $"retention job {key}"
                : $"{policy.HypertableName} retention [{key}]";

            if (!policy.Armed && ratio >= warnRatio)
            {
                _activeRetentionHold[key] = true;
                await SeedStandingStateAsync(
                    _lastRetentionHoldAlert, key, key, StoreKey(RetentionHoldKeyPrefix + key), RetentionHoldMetric, cancellationToken, ranked: true);
                /* #5493: a state alert (see ApplyCaptureDownAsync). */
                var decision = DecideStateAlert(_lastRetentionHoldAlert, key, RetentionHoldMetric, key, now, out var refire,
                    severityRank: ratio >= criticalRatio ? 2 : 1);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastRetentionHoldAlert[key] = now;
                    bool critical = ratio >= criticalRatio;
                    double spanDays = (policy.SpanSeconds ?? 0) / 86400.0;
                    var delivery = await FireAsync(
                        StoreKey(RetentionHoldKeyPrefix + key), _storeLabel, RetentionHoldMetric,
                        $"{ratio:F1}x its {policy.DropAfter} horizon", $"{warnRatio:F1}x",
                        detail: StateRepeatNote(decision, refire) + $"Store {label} is HELD PAUSED by the rollup-coverage gate, and the tier now " +
                            $"holds {spanDays:F1} days across {policy.ChunkCount} {(policy.ChunkCount == 1 ? "chunk" : "chunks")} against a configured " +
                            $"{policy.DropAfter} horizon ({ratio:F1}x). " +
                            (critical
                                ? "The tier is now several times its intended depth and still growing, so this " +
                                  "is the dominant and still-compounding contributor to store size. "
                                : "The gate is working as designed - it will not let retention drop history a " +
                                  "rollup has never materialized - but the hold has lasted long enough to cost " +
                                  "real disk. ") +
                            "The policy arms ITSELF once its consumer covers everything raw holds: the coverage " +
                            "gate is re-judged at startup and on the running service's hourly maintenance tick " +
                            "(EnsureRetentionPoliciesAsync), so the remedy is one step: " +
                            RetentionHoldRemedy(OperatingSystem.IsWindows()) + ". The hold then clears by itself within about an " +
                            "hour of the backfill completing. Restart the service only if you want it armed " +
                            "immediately; this alert resolves on the tick after the one that arms it. Do NOT arm " +
                            "the policy by hand: arming drops history that the short consumer named in the service log's " +
                            "'HELD PAUSED' line has " +
                            "not materialized, which is precisely what the gate prevents - and the hourly pass re-holds a " +
                            "hand-armed policy whose coverage is still short. Check the service log for the " +
                            "'HELD PAUSED' line at startup naming every short consumer and the remedy for each " +
                            "(the service fills a small floor gap itself on the hourly pass; a larger one needs the verb), and for the hourly " +
                            "'Retention re-evaluation:' line, whose 'armed this pass' count is the confirmation.",
                        severity: critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                        shortMessage: $"{label} held at {ratio:F1}x its {policy.DropAfter} horizon",
                        numericCurrentValue: Math.Round(ratio, 2),
                        numericThresholdValue: critical ? criticalRatio : warnRatio,
                        cancellationToken);
                    NoteStateSend(RetentionHoldMetric, key, delivery);
                }
            }
            else
            {
                await ClearRetentionHoldAsync(key, policy, warnRatio, cancellationToken);
            }
        }
    }

    /// <summary>Drops one retention hold's standing state and records the resolution only if it was standing.
    /// <paramref name="warnRatio"/> is passed in so the resolution names the ratio that judged this pass, not a
    /// reloaded or default one.</summary>
    private async Task ClearRetentionHoldAsync(
        string key, RetentionHoldReading policy, double warnRatio, CancellationToken cancellationToken)
    {
        if (!SawStateClear(RetentionHoldMetric, key) || !await EpisodeEndedAsync(
            _activeRetentionHold, key, RetentionHoldMetric, StoreKey(RetentionHoldKeyPrefix + key), cancellationToken))
        {
            return;
        }

        EndStateAlert(_lastRetentionHoldAlert, key, RetentionHoldMetric, key);

        var label = string.IsNullOrEmpty(policy.HypertableName)
            ? $"retention job {key}"
            : $"{policy.HypertableName} retention [{key}]";
        var why = policy.Armed
            ? "is armed again - its consumer now covers everything the tier holds"
            : $"is back under {warnRatio:F1}x its {policy.DropAfter} horizon";

        await RecordResolutionAsync(new AlertResolution(
            StoreKey(RetentionHoldKeyPrefix + key), _storeLabel, RetentionHoldMetric,
            RetentionHoldClearedMetric,
            /* Label rather than the constant for the #3500 reason the cadence recovery gives. */
            $"{_storeLabel}: {label} {why}"), cancellationToken);
    }

    /// <summary>
    /// Isolating entry point for the #4299 Raw Purge Over Horizon check, run on the same hourly pass as
    /// <see cref="EvaluateRetentionHoldsAsync"/>. Same failure isolation.
    /// </summary>
    public async Task EvaluateRawPurgeOverHorizonAsync(
        IReadOnlyList<RawPurgeOverHorizonReading> readings, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyRawPurgeOverHorizonAsync(readings, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the readings are a parameter; the reads that
               produce them are counted in DarlingWorker.EvaluateCompressionJobHealthAsync. */
            _logger?.LogError(ex, "Raw-purge-over-horizon self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Raw Purge Over Horizon condition (#4299): for a raw relation whose
    /// <see cref="RetentionHoldReading.OverHorizonRatio"/> breaches the warn/critical pair
    /// <see cref="ApplyRetentionHoldsAsync"/> uses, fires whenever the last recorded trigger outcome
    /// (<see cref="TimescaleSupport.RecordRawLastPurgeOutcomeAsync"/>) is not <c>"ran"</c>, whatever
    /// <c>darling_armed</c> says. Armed only means the coverage gate would allow a purge, not that the separate hourly
    /// trigger ran one, which is the gap Retention Held (#2813) cannot see.
    ///
    /// <para>A relation with no recorded outcome is unmeasured and skipped without touching its standing state.</para>
    ///
    /// <para>The text names the outcome: "repair pending" (<c>epoch_stale</c>), "a hole in the range" (<c>hole</c>),
    /// "not covered" (<c>not_covered</c>), "the purge failed" with the SqlState (<c>run_failed</c>).
    /// A STANDING condition: fire once, re-fire on the cooldown, clear only on a reading that proves it (#12628): a
    /// current record says <c>"ran"</c> AND the ratio was measured and is under the warning tier, because retention drops
    /// whole chunks and the first successful run after a long hold does not instantly return to under-horizon. An
    /// unmeasured ratio, a tier still over, or a run that did not succeed leaves the alert as it is.</para>
    /// </summary>
    internal async Task ApplyRawPurgeOverHorizonAsync(
        IReadOnlyList<RawPurgeOverHorizonReading> readings, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        var warnRatio = _retentionHoldWarnRatio();
        var criticalRatio = _retentionHoldCriticalRatio();

        foreach (var reading in readings)
        {
            var key = reading.JobId.ToString(CultureInfo.InvariantCulture);

            if (reading.LastPurgeReadFailed)
            {
                _readFailures?.RecordReadFailure(null, RawPurgeOverHorizonReadName, 0);
                continue;
            }

            var label = string.IsNullOrEmpty(reading.HypertableName)
                ? $"raw retention job {key}"
                : $"{reading.HypertableName} raw retention [{key}]";

            var overHorizon = reading.OverHorizonRatio is double ratio && ratio >= warnRatio;
            var lastRan = string.Equals(reading.LastPurge?.Outcome, "ran", StringComparison.Ordinal);
            var recordStale = reading.LastPurge is { } rec && now - rec.At > RawPurgeRecordStaleAfter;

            if (overHorizon && (!lastRan || recordStale))
            {
                _activeRawPurgeOverHorizon[key] = true;
                await SeedStandingStateAsync(
                    _lastRawPurgeOverHorizonAlert, key, key, StoreKey(RawPurgeOverHorizonKeyPrefix + key), RawPurgeOverHorizonMetric, cancellationToken, ranked: true);
                /* #5493: a state alert (see ApplyCaptureDownAsync). */
                var decision = DecideStateAlert(_lastRawPurgeOverHorizonAlert, key, RawPurgeOverHorizonMetric, key, now, out var refire,
                    severityRank: reading.OverHorizonRatio!.Value >= criticalRatio ? 2 : 1);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastRawPurgeOverHorizonAlert[key] = now;
                    var ratioValue = reading.OverHorizonRatio!.Value;
                    bool critical = ratioValue >= criticalRatio;
                    var reasonText = recordStale
                        ? $"the purge trigger has not recorded a pass since {reading.LastPurge!.At:yyyy-MM-dd HH:mm} UTC"
                        : RawPurgeOutcomeReasonText(reading.LastPurge);
                    var delivery = await FireAsync(
                        StoreKey(RawPurgeOverHorizonKeyPrefix + key), _storeLabel, RawPurgeOverHorizonMetric,
                        $"{ratioValue:F1}x its {reading.DropAfter} horizon", $"{warnRatio:F1}x",
                        detail: StateRepeatNote(decision, refire) + $"Store {label} is {ratioValue:F1}x its configured {reading.DropAfter} horizon, " +
                            $"and the last recorded purge-trigger pass did not run it: {reasonText}. " +
                            (critical
                                ? "The tier is now several times its intended depth and still growing. "
                                : "") +
                            "This is the hourly Periodic trigger's own record, separate from the " +
                            "Retention Held coverage gate: the relation may already read covered and still " +
                            "not be purging if a hole or a run failure keeps blocking the trigger. Check the " +
                            "service log's 'Raw retention purge for' lines for this relation to see the gate " +
                            "the trigger is failing.",
                        severity: critical ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning,
                        shortMessage: $"{label} over horizon: {reasonText}",
                        numericCurrentValue: Math.Round(ratioValue, 2),
                        numericThresholdValue: critical ? criticalRatio : warnRatio,
                        cancellationToken);
                    NoteStateSend(RawPurgeOverHorizonMetric, key, delivery);
                }
            }
            else if (lastRan && !recordStale && reading.OverHorizonRatio is double measured && measured < warnRatio
                && SawStateClear(RawPurgeOverHorizonMetric, key) && await EpisodeEndedAsync(
                    _activeRawPurgeOverHorizon, key, RawPurgeOverHorizonMetric, StoreKey(RawPurgeOverHorizonKeyPrefix + key), cancellationToken))
            {
                EndStateAlert(_lastRawPurgeOverHorizonAlert, key, RawPurgeOverHorizonMetric, key);
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(RawPurgeOverHorizonKeyPrefix + key), _storeLabel, RawPurgeOverHorizonMetric,
                    RawPurgeOverHorizonClearedMetric,
                    $"{_storeLabel}: {label} measures {measured:F1}x its {reading.DropAfter} horizon, under {warnRatio:F1}x, and the last recorded purge-trigger pass ran ({reading.LastPurge!.At:yyyy-MM-dd HH:mm} UTC)"), cancellationToken);
            }
        }
    }

    /// <summary>
    /// Isolating entry point for the #5867 Compose Rollup Hours Stuck check, called after each compose tick with the
    /// failure record (<see cref="QueryStoreComposeStamp.ReadFailuresAsync"/>). Same failure isolation as
    /// <see cref="EvaluateRawPurgeOverHorizonAsync"/>.
    /// </summary>
    public async Task EvaluateComposeHoursStuckAsync(
        IReadOnlyList<QueryStoreComposeStamp.HourFailure> failures, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyComposeHoursStuckAsync(failures, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the failure record is a parameter; the read that produces it is
               isolated in DarlingWorker.BuildQueryStoreComposeStampAsync. */
            _logger?.LogError(ex, "Compose-rollup-hours-stuck self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Compose Rollup Hours Stuck condition (#5867): one WARNING while any hour of the Query
    /// Store compose rollup is in backoff (<see cref="QueryStoreComposeStamp.HourFailure.InBackoff"/>: failed
    /// <see cref="QueryStoreComposeStamp.ComposeFailuresBeforeBackoff"/> times in a row, or timed out under the
    /// extended timeout, and retried once a day). Hours still retried every tick do not fire it. A STANDING condition
    /// (the Raw Purge Over Horizon idiom): fire once, re-fire on the cooldown, one clearing resolution once no hour is
    /// in backoff. <c>get_store_metrics</c> lists every hour.
    /// </summary>
    internal async Task ApplyComposeHoursStuckAsync(
        IReadOnlyList<QueryStoreComposeStamp.HourFailure> failures, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();
        var key = ComposeHoursStuckKey;
        var stuck = failures.Where(f => f.InBackoff).OrderBy(f => f.Hour).ToList();
        if (stuck.Count > 0)
        {
            _activeComposeStuck[key] = true;
            await SeedStandingStateAsync(_lastComposeStuckAlert, key, key, StoreKey(ComposeHoursStuckKeyPrefix + key), ComposeHoursStuckMetric, cancellationToken);
            var decision = DecideStateAlert(_lastComposeStuckAlert, key, ComposeHoursStuckMetric, key, now, out var refire);
            if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
            {
                _lastComposeStuckAlert[key] = now;
                var oldest = stuck[0];
                var reason = string.IsNullOrEmpty(oldest.LastSqlState) ? oldest.LastReason : $"{oldest.LastSqlState}: {oldest.LastReason}";
                var delivery = await FireAsync(
                    StoreKey(ComposeHoursStuckKeyPrefix + key), _storeLabel, ComposeHoursStuckMetric,
                    $"{stuck.Count} {(stuck.Count == 1 ? "hour" : "hours")}", "0 hours",
                    detail: StateRepeatNote(decision, refire) +
                        $"{stuck.Count} {(stuck.Count == 1 ? "hour" : "hours")} of the Query Store compose rollup failed to build {QueryStoreComposeStamp.ComposeFailuresBeforeBackoff} times in a row " +
                        $"(or timed out under the longer timeout) and {(stuck.Count == 1 ? "is" : "are")} now retried once a day. " +
                        $"The oldest is {oldest.Hour:yyyy-MM-dd HH}:00 UTC: {oldest.Failures} {(oldest.Failures == 1 ? "failure" : "failures")}, last reason {reason}, next attempt {oldest.NextAttemptAt:yyyy-MM-dd HH:mm} UTC. " +
                        "get_store_metrics lists every such hour under query_store_compose; the service log's 'Query Store compose rollup: building hour' " +
                        "lines carry each failure.",
                    severity: AlertSeverityLevel.Warning,
                    shortMessage: $"{stuck.Count} Query Store compose {(stuck.Count == 1 ? "hour" : "hours")} retried once a day - {reason}",
                    numericCurrentValue: stuck.Count,
                    numericThresholdValue: 0,
                    cancellationToken);
                NoteStateSend(ComposeHoursStuckMetric, key, delivery);
            }
        }
        else if (SawStateClear(ComposeHoursStuckMetric, key) && await EpisodeEndedAsync(
            _activeComposeStuck, key, ComposeHoursStuckMetric, StoreKey(ComposeHoursStuckKeyPrefix + key), cancellationToken))
        {
            EndStateAlert(_lastComposeStuckAlert, key, ComposeHoursStuckMetric, key);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(ComposeHoursStuckKeyPrefix + key), _storeLabel, ComposeHoursStuckMetric,
                ComposeHoursStuckClearedMetric,
                $"{_storeLabel}: no Query Store compose hour is in daily backoff any more"), cancellationToken);
        }
    }

    /// <summary>Plain-words rendering of a <see cref="RawLastPurgeRecord"/>'s outcome: the alert names the
    /// reason, one of repair pending, a hole, not covered, or a failed run (with SqlState).
    /// <c>null</c> (never recorded yet) reads as "not covered" — the trigger has not recorded a run for this
    /// relation at all, which is the same unmeasured-as-not-covered posture the coverage gate itself takes.</summary>
    private static string RawPurgeOutcomeReasonText(RawLastPurgeRecord? lastPurge) => lastPurge?.Outcome switch
    {
        "epoch_stale" => "repair pending (the materialization-hole repair epoch is stale or missing)",
        "hole" => "a hole was found in the range about to be dropped",
        "not_covered" => "not covered (the coverage sweep measured Short or Unknown for it)",
        "no_chunks" => "no chunks to evaluate",
        "run_failed" => $"the purge failed (SqlState {lastPurge!.SqlState ?? "(none)"})",
        "gate_unknown" => "a successor rollup could not be resolved, so coverage could not be confirmed",
        "gate_error" => "the trigger's own gate check failed; the service log's 'Raw retention purge for' warning names the error",
        _ => "not covered (no purge-trigger pass has recorded an outcome for it yet)",
    };

    /// <summary>
    /// #4391: age past which a recorded <c>"ran"</c> outcome stops proving the trigger still runs. Twice the hourly
    /// tick (<see cref="DarlingWorker.TriggerRawPurgeCoreAsync"/>), so one missed tick does not fire and two do.
    /// </summary>
    internal static readonly TimeSpan RawPurgeRecordStaleAfter = TimeSpan.FromHours(2);

    /// <summary>
    /// Isolating entry point for the #4750 Notification Channel Failing check. It reads the webhook service's
    /// in-memory tallies, so it makes no store read and runs on every sweep tick. Same failure isolation as the
    /// fleet-level siblings.
    /// </summary>
    public async Task EvaluateNotificationChannelsAsync(CancellationToken cancellationToken)
    {
        try
        {
            await ApplyNotificationChannelsAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: the counts are read from memory, not the store. */
            _logger?.LogError(ex, "Notification-channel self-alert failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Applies the fleet-level Notification Channel Failing condition (#4750): a webhook channel that failed
    /// <see cref="WebhookAlertService.FailingChannelThreshold"/> times in a row.
    ///
    /// <para>Each destination (the settings-row one and each route's own) is judged by
    /// <see cref="WebhookChannelFailurePolicy"/>: one alert when its count first reaches the threshold, one
    /// <see cref="NotificationChannelRecoveredMetric"/> resolution when it is back at 0 or the destination is gone.
    /// An edge, not a standing condition, so no cooldown re-fire: the alert goes through the OTHER channels, because
    /// the broken one cannot carry its own notice.</para>
    ///
    /// <para>A destination that is not configured resolves as turned off, since turning a failing destination off is
    /// the expected response. A route's destination is gone when the route is deleted, disabled, cannot match, does not
    /// name the channel or has it off (<see cref="NotificationRouter.RouteConfiguresWebhookChannel"/>). A destination
    /// with nothing to send to is never raised.</para>
    ///
    /// <para>The text carries no error: a webhook error can carry the endpoint URL, and a Slack or Teams webhook URL
    /// is the credential. The seam hands over counts only.</para>
    /// </summary>
    internal async Task ApplyNotificationChannelsAsync(CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        /* One entry per destination: the channel's settings-row destination, and each route's own. The memory and the
           alert key are the entry's Key, so two routes pointing one channel at two destinations are two alerts, and the
           text names the route (Label), never the URL. */
        foreach (var channel in _webhookChannelFailures())
        {
            var name = channel.Channel;
            var key = channel.Key;
            var label = channel.Label;
            var count = channel.ConsecutiveFailures;
            var wasFailing = _activeNotificationChannelFailing.TryGetValue(key, out var active) && active;

            /* #8245: the Email entry is the SMTP relay, read from the same ledger. Its text names email and the email core's
               log lines, and never the relay or an address; the webhook entries keep their wording. */
            var isEmail = name == NotificationRouter.EmailChannel;
            var channelPhrase = isEmail ? "Email channel" : $"{label} webhook channel";

            switch (WebhookChannelFailurePolicy.Decide(wasFailing, count, channel.Configured))
            {
                case WebhookChannelNotice.Failing:
                    _activeNotificationChannelFailing[key] = true;
                    await FireAsync(
                        StoreKey(NotificationChannelKeyPrefix + key), _storeLabel, NotificationChannelFailingMetric,
                        $"{count} failures in a row", $"{WebhookAlertService.FailingChannelThreshold} failures in a row",
                        detail: $"The {channelPhrase} has failed {count} times in a row, so " +
                            (isEmail ? "alert emails are not arriving" : $"alerts sent to {label} are not arriving there") +
                            ". The other channels are not affected. The service log's " +
                            (isEmail ? "'ALERT EMAIL FAILED'" : $"'{name.ToUpperInvariant()} WEBHOOK FAILED'") +
                            " lines name the error for each failure. This " +
                            "is stated once; a 'Notification Channel Recovered' entry follows when the channel " +
                            "delivers again.",
                        severity: AlertSeverityLevel.Warning,
                        shortMessage: isEmail ? $"Alert email failed {count} times in a row" : $"{label} webhook failed {count} times in a row",
                        numericCurrentValue: count,
                        numericThresholdValue: WebhookAlertService.FailingChannelThreshold,
                        cancellationToken);
                    break;

                case WebhookChannelNotice.Recovered:
                    _activeNotificationChannelFailing.TryRemove(key, out _);
                    await RecordResolutionAsync(new AlertResolution(
                        StoreKey(NotificationChannelKeyPrefix + key), _storeLabel, NotificationChannelFailingMetric,
                        NotificationChannelRecoveredMetric,
                        $"{_storeLabel}: the {channelPhrase} is delivering again (failures in a row back to 0)"),
                        cancellationToken);
                    break;

                case WebhookChannelNotice.TurnedOff:
                    _activeNotificationChannelFailing.TryRemove(key, out _);
                    await RecordResolutionAsync(new AlertResolution(
                        StoreKey(NotificationChannelKeyPrefix + key), _storeLabel, NotificationChannelFailingMetric,
                        NotificationChannelRecoveredMetric,
                        $"{_storeLabel}: the {channelPhrase} was turned off (" +
                        (isEmail ? "SMTP is disabled or has no recipients" : "no destination is configured for it") + ")"),
                        cancellationToken);
                    break;
            }
        }
    }

    /// <summary>
    /// Isolating entry point for the #3783 Store TOAST Slack check, run on the hourly store self-metrics tick after the
    /// sweep that wrote its rows. It reads through the same reader as <c>get_store_metrics</c>, so the percentage judged
    /// is the one the tool shows. Same failure isolation as <see cref="EvaluateCollectorCostAsync"/>: a failed read
    /// logs, counts as a swallowed read (#3013) and skips the tick.
    /// </summary>
    public async Task EvaluateToastSlackAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        List<Mcp.DarlingStoreMetricsReader.StoreMetricRow> latest;
        var readClock = Stopwatch.StartNew();
        try
        {
            latest = await Mcp.DarlingStoreMetricsReader.GetLatestAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store TOAST slack evaluation failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store TOAST slack self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyToastSlackAsync(latest, cancellationToken);
    }

    /// <summary>
    /// Applies the fleet-level Store TOAST Slack condition (#3783): a payload dimension whose TOAST file is over
    /// <see cref="ToastSlackFileFloorBytes"/> and whose measured utilisation is under
    /// <see cref="ToastSlackUtilisationBarPercent"/> holds slack that VACUUM returns to the table and never to the OS.
    /// Only <c>--recompress-plan-dim --vacuum-full</c> compacts it. A STANDING condition (the Retention Held idiom),
    /// keyed per dimension table: re-fire after <see cref="ToastSlackRefire"/>, one "Store TOAST Slack Cleared" row
    /// when utilisation is back over the bar or the file is under the floor. INFORMATIONAL: fired with no severity
    /// override so the declared INFO arm styles it.
    ///
    /// <para>A NULL utilisation (<c>toast_live_bytes</c> unmeasured, as <c>pg_freespacemap</c> may not be installed)
    /// is "unmeasured", never "fine": <see cref="Mcp.DarlingStoreMetricsReader.ToastFacts.IsSlack"/> is false and the
    /// row neither fires nor resolves, so a store that lost the extension never announces a reclaim that did not run.</para>
    ///
    /// <para>This check never acts: <c>VACUUM FULL</c> takes an ACCESS EXCLUSIVE lock on the store's largest table and
    /// needs free disk for a full copy, so it runs at the maintainer's word in a maintenance window.</para>
    /// </summary>
    internal async Task ApplyToastSlackAsync(
        IReadOnlyList<Mcp.DarlingStoreMetricsReader.StoreMetricRow> latest, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        var now = _utcNow();

        foreach (var row in latest)
        {
            var facts = Mcp.DarlingStoreMetricsReader.ToastFacts.For(row);
            if (facts is null)
            {
                continue;
            }

            var key = row.ObjectName;

            /* Unmeasured is unmeasured: no fire, no resolve, standing state untouched. */
            if (facts.UtilisationPercent is not double pct || facts.ToastBytes is not long file)
            {
                continue;
            }

            if (Mcp.DarlingStoreMetricsReader.ToastFacts.IsSlack(file, pct))
            {
                _activeToastSlack[key] = true;
                if (!LastFiredStamp.TryGet(_lastToastSlackAlert, key, now, out var last) || now - last >= ToastSlackRefire)
                {
                    _lastToastSlackAlert[key] = now;
                    var live = facts.ToastLiveBytes ?? 0;
                    var slack = Math.Max(file - live, 0);
                    var delivery = await FireAsync(
                        StoreKey(ToastSlackKeyPrefix + key), _storeLabel, ToastSlackMetric,
                        $"{pct.ToString("0.0", CultureInfo.InvariantCulture)}% of {FormatGb(file)} TOAST file live",
                        $"{ToastSlackUtilisationBarPercent.ToString("0", CultureInfo.InvariantCulture)}% over {FormatGb(ToastSlackFileFloorBytes)}",
                        detail: $"Store dimension {key}'s TOAST file (where the plan XML / statement text actually lives) is " +
                            $"{FormatGb(file)} on disk and holds {FormatGb(live)} of live data " +
                            $"({pct.ToString("0.0", CultureInfo.InvariantCulture)}%); {FormatGb(slack)} is free space INSIDE the file. " +
                            "That slack is what a cycling delete pattern leaves behind: ordinary VACUUM (and autovacuum) returns " +
                            "those pages to the table for reuse but never to the operating system, so the file sits at its " +
                            "high-water mark until it is rebuilt, and pg_total_relation_size keeps reporting it as store size. " +
                            "The reclaim is the existing operator verb --recompress-plan-dim --vacuum-full, run at the " +
                            "maintainer's word in a maintenance window: VACUUM FULL takes an ACCESS EXCLUSIVE lock on the " +
                            "dimension for the whole rebuild (every write that references it waits) and needs free disk for a " +
                            "full copy of the live data while it runs. The service never runs it by itself; this alert re-states " +
                            "itself once a day while the file stays slack and clears when the rebuild lands. The series is " +
                            "collect.store_metrics (object_kind = 'dimension', toast_bytes / toast_live_bytes) and " +
                            "get_store_metrics publishes toast_utilisation_pct per dimension.",
                        /* No override: the per-metric map's declared INFO arm decides (the digest reasoning). */
                        severity: null,
                        shortMessage: $"{key} TOAST file at {pct.ToString("0.0", CultureInfo.InvariantCulture)}%: --recompress-plan-dim --vacuum-full reclaims the slack; maintenance window",
                        numericCurrentValue: pct,
                        numericThresholdValue: ToastSlackUtilisationBarPercent,
                        cancellationToken);
                    AfterSelfFire(ToastSlackMetric, _lastToastSlackAlert, key, now, ToastSlackRefire, delivery);
                }
            }
            else if (await EpisodeEndedAsync(_activeToastSlack, key, ToastSlackMetric, StoreKey(ToastSlackKeyPrefix + key), cancellationToken))
            {
                /* #12628: the next occurrence is a new entry, so it is not held back by this one's daily re-fire. */
                _lastToastSlackAlert.TryRemove(key, out _);
                var why = file <= ToastSlackFileFloorBytes
                    ? $"TOAST file is {FormatGb(file)}, under the {FormatGb(ToastSlackFileFloorBytes)} floor"
                    : $"TOAST file is back at {pct.ToString("0.0", CultureInfo.InvariantCulture)}% live, over the {ToastSlackUtilisationBarPercent.ToString("0", CultureInfo.InvariantCulture)}% bar";
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(ToastSlackKeyPrefix + key), _storeLabel, ToastSlackMetric,
                    ToastSlackClearedMetric,
                    /* Label rather than the constant for the #3500 reason the cadence recovery gives. */
                    $"{_storeLabel}: {key} {why}"), cancellationToken);
            }
        }
    }

    /// <summary>
    /// The plan content lifecycle's three self-alerts (#11516), read from <see cref="PlanContentLifecycleReadings"/> on the hourly store
    /// self-metrics tick. A reading that was never taken (null) leaves the standing state as it found it. Master-gated inside.
    /// </summary>
    public async Task EvaluatePlanContentLifecycleAsync(CancellationToken cancellationToken)
    {
        await ApplyPlanContentDefaultRowsAsync(PlanContentLifecycleReadings.DefaultHoldsRows, cancellationToken);
        await ApplyPlanContentExpiryHeldAsync(PlanContentLifecycleReadings.ExpiryHeld, cancellationToken);
        /* #12628: the count is used up only once the alert got out, so a send no channel took finds it again. */
        var dangling = PlanContentLifecycleReadings.DanglingDeleted;
        if (await ApplyPlanContentDanglingStampsAsync(dangling, cancellationToken) && dangling is int sent)
        {
            PlanContentLifecycleReadings.ConsumeDanglingDeleted(sent);
        }
    }

    /// <summary>
    /// Warning while DEFAULT holds rows after the create-ahead step. A STANDING condition (the Store TOAST Slack idiom):
    /// re-fire after <see cref="PlanContentRefire"/>, one Cleared resolution when a create-ahead step leaves DEFAULT empty.
    /// A null <paramref name="defaultHoldsRows"/> is an unread DEFAULT: neither fires nor resolves.
    /// </summary>
    internal async Task ApplyPlanContentDefaultRowsAsync(bool? defaultHoldsRows, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || defaultHoldsRows is not bool holds)
        {
            return;
        }

        var now = _utcNow();
        if (holds)
        {
            _activePlanContent[PlanContentDefaultKey] = true;
            if (!LastFiredStamp.TryGet(_lastPlanContentDefaultAlert, PlanContentDefaultKey, now, out var last) || now - last >= PlanContentRefire)
            {
                _lastPlanContentDefaultAlert[PlanContentDefaultKey] = now;
                var delivery = await FireAsync(
                    StoreKey(PlanContentDefaultKey), _storeLabel, PlanContentDefaultRowsMetric,
                    "rows in the DEFAULT partition",
                    "none after a create-ahead step",
                    detail: "collect.plan_content_default still holds rows after the create-ahead step ran. A plan content row lands there when its " +
                        "collection timestamp falls on a day with no partition. The step creates that day, moves the rows into it and attaches it " +
                        "in one transaction, so rows that remain mean the step failed or its lock waits keep timing out (5 s lock_timeout, retried " +
                        "every hour). The plans stay readable from DEFAULT, and a stamp keeps its day when its row moves, so nothing is lost; " +
                        "the day's partition cannot be dropped by expiry while rows sit outside it. Read the service log lines starting " +
                        "'Plan content partitions'. The alert re-states itself once a day and clears when DEFAULT is empty after a pass.",
                    severity: null,
                    shortMessage: "plan content rows are in the DEFAULT partition after the create-ahead step",
                    numericCurrentValue: 1,
                    numericThresholdValue: 0,
                    cancellationToken);
                AfterSelfFire(PlanContentDefaultRowsMetric, _lastPlanContentDefaultAlert, PlanContentDefaultKey, now, PlanContentRefire, delivery);
            }
        }
        else if (await EpisodeEndedAsync(_activePlanContent, PlanContentDefaultKey, PlanContentDefaultRowsMetric, StoreKey(PlanContentDefaultKey), cancellationToken))
        {
            _lastPlanContentDefaultAlert.TryRemove(PlanContentDefaultKey, out _);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(PlanContentDefaultKey), _storeLabel, PlanContentDefaultRowsMetric,
                PlanContentDefaultRowsClearedMetric,
                $"{_storeLabel}: the plan content DEFAULT partition is empty after the create-ahead step"), cancellationToken);
        }
    }

    /// <summary>
    /// The gated expiry held a partition past its edge this pass (Warning): <paramref name="heldPartitions"/> above 0. STANDING like
    /// Store TOAST Slack; a pass that holds none resolves it. Null (no expiry pass yet) leaves the standing state alone.
    /// </summary>
    internal async Task ApplyPlanContentExpiryHeldAsync(int? heldPartitions, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || heldPartitions is not int held)
        {
            return;
        }

        var now = _utcNow();
        if (held > 0)
        {
            _activePlanContent[PlanContentExpiryKey] = true;
            if (!LastFiredStamp.TryGet(_lastPlanContentExpiryAlert, PlanContentExpiryKey, now, out var last) || now - last >= PlanContentRefire)
            {
                _lastPlanContentExpiryAlert[PlanContentExpiryKey] = now;
                var delivery = await FireAsync(
                    StoreKey(PlanContentExpiryKey), _storeLabel, PlanContentExpiryHeldMetric,
                    $"{held.ToString(CultureInfo.InvariantCulture)} partition(s) held past their edge",
                    "0 held",
                    detail: $"The plan content expiry kept {held.ToString(CultureInfo.InvariantCulture)} day partition(s) past their expiry edge " +
                        "because the stamp GC of the retention pass did not finish (it stopped on its time budget or failed). A partition is " +
                        "copied forward and dropped only after that GC has finished, so a plan whose stamp the GC deletes next is not copied for " +
                        "nothing. The cost is disk: each held day stays on disk. A partition two days behind its edge is expired anyway, so " +
                        "no day is held for more than two daily passes, and that count is read from the store, so a service restart does " +
                        "not reset it. Read the retention pass lines starting 'Retention purge' for what stopped the GC. The alert " +
                        "re-states itself once a day and clears when a pass holds no partition.",
                    severity: null,
                    shortMessage: $"plan content expiry held {held.ToString(CultureInfo.InvariantCulture)} partition(s): the stamp GC did not finish",
                    numericCurrentValue: held,
                    numericThresholdValue: 0,
                    cancellationToken);
                AfterSelfFire(PlanContentExpiryHeldMetric, _lastPlanContentExpiryAlert, PlanContentExpiryKey, now, PlanContentRefire, delivery);
            }
        }
        else if (await EpisodeEndedAsync(_activePlanContent, PlanContentExpiryKey, PlanContentExpiryHeldMetric, StoreKey(PlanContentExpiryKey), cancellationToken))
        {
            _lastPlanContentExpiryAlert.TryRemove(PlanContentExpiryKey, out _);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(PlanContentExpiryKey), _storeLabel, PlanContentExpiryHeldMetric,
                PlanContentExpiryHeldClearedMetric,
                $"{_storeLabel}: the plan content expiry held no partition this pass"), cancellationToken);
        }
    }

    /// <summary>
    /// The daily sweep deleted dangling stamps (Info): <paramref name="deletedStamps"/> above 0. A sweep that finds none resolves it.
    /// Null (no sweep ran since the last read) leaves the standing state alone.
    /// </summary>
    /// <returns>True when the count was announced: a channel took the alert, or none is configured (#12628).</returns>
    internal async Task<bool> ApplyPlanContentDanglingStampsAsync(int? deletedStamps, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || deletedStamps is not int deleted)
        {
            return false;
        }

        var now = _utcNow();
        if (deleted > 0)
        {
            _activePlanContent[PlanContentDanglingKey] = true;
            if (!LastFiredStamp.TryGet(_lastPlanContentDanglingAlert, PlanContentDanglingKey, now, out var last) || now - last >= PlanContentRefire)
            {
                _lastPlanContentDanglingAlert[PlanContentDanglingKey] = now;
                var delivery = await FireAsync(
                    StoreKey(PlanContentDanglingKey), _storeLabel, PlanContentDanglingStampsMetric,
                    $"{deleted.ToString(CultureInfo.InvariantCulture)} stamp(s) deleted",
                    "0 stamps",
                    detail: $"The daily plan content sweep deleted {deleted.ToString(CultureInfo.InvariantCulture)} stamp(s) that routed to a day with no " +
                        "partition and had no content row in collect.plan_content. Expiry never leaves such a stamp, so the cause is a store " +
                        "restored from a partial backup or a partition dropped by hand. The next sighting of each plan writes its content " +
                        "again, so nothing needs doing.",
                    severity: null,
                    shortMessage: $"plan content sweep deleted {deleted.ToString(CultureInfo.InvariantCulture)} dangling stamp(s)",
                    numericCurrentValue: deleted,
                    numericThresholdValue: 0,
                    cancellationToken);
                return !AfterSelfFire(PlanContentDanglingStampsMetric, _lastPlanContentDanglingAlert, PlanContentDanglingKey, now, PlanContentRefire, delivery);
            }
        }
        else if (await EpisodeEndedAsync(_activePlanContent, PlanContentDanglingKey, PlanContentDanglingStampsMetric, StoreKey(PlanContentDanglingKey), cancellationToken))
        {
            _lastPlanContentDanglingAlert.TryRemove(PlanContentDanglingKey, out _);
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(PlanContentDanglingKey), _storeLabel, PlanContentDanglingStampsMetric,
                PlanContentDanglingStampsClearedMetric,
                $"{_storeLabel}: the plan content sweep found no dangling stamp"), cancellationToken);
        }

        return false;
    }

    /// <summary>
    /// Isolating entry point for the #3783 Store Checkpointer Pressure check, run on the same hourly store self-metrics
    /// tick as <see cref="EvaluateToastSlackAsync"/> after the sweep wrote the newest checkpointer row. It differences
    /// that row against the one before through the reader <c>get_store_metrics</c> publishes from. Same failure
    /// isolation and master gate.
    ///
    /// <para>The hour's longest single sync (#4823, stored on the row by #4834) is on the reading, so this check and
    /// <c>get_store_metrics</c> state one stored value.</para>
    ///
    /// <para><paramref name="harm"/> (#9549) is the tick's judgment of the same window from process memory. The worker
    /// judges it once and shares it with <c>get_store_metrics</c>. Null judges the requested arm alone.</para>
    /// </summary>
    public async Task EvaluateCheckpointerPressureAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken, CheckpointHarmVerdict? harm = null)
    {
        if (!_settings.AlertsEnabled)
        {
            return;
        }

        Mcp.DarlingStoreMetricsReader.CheckpointerReading reading;
        var readClock = Stopwatch.StartNew();
        try
        {
            reading = await Mcp.DarlingStoreMetricsReader.GetCheckpointerAsync(postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "store checkpointer pressure evaluation failed after {ElapsedMs} ms", readClock.ElapsedMilliseconds);
            _readFailures?.RecordReadFailure(null, "store checkpointer pressure self-alert", readClock.ElapsedMilliseconds);
            return;
        }

        await ApplyCheckpointerPressureAsync(reading, cancellationToken, harm);
    }

    /// <summary>
    /// Applies the fleet-level Store Checkpointer Pressure condition (#3783) from the last measured checkpointer
    /// interval. It fires on HARM, not on sync duration (#9549): at least one store operation suffered while a checkpoint
    /// sync of at least <see cref="CheckpointSyncBarMs"/> ran, OR at least one checkpoint was REQUESTED (WAL reaching
    /// <c>max_wal_size</c>, a base backup or a <c>CHECKPOINT</c> statement, rather than the clock). PostgreSQL's counters
    /// do not record which, so the text names all three causes and offers raising <c>max_wal_size</c> for the first
    /// only (#4758). A STANDING condition (the Store Job Over Cadence idiom): fire once, re-fire on the cooldown, one
    /// "Store Checkpointer Pressure Recovered" resolution when an interval reads clean. INFORMATIONAL, no severity
    /// override: the levers are configuration (#3802 WAL sizing, #3745 refresh slicing, the store host's disk), which
    /// the maintainer weighs, not a page.
    ///
    /// <para>Only an Observed interval is judged. Absent, <c>NoPrevious</c>, <c>Reset</c> (counters went backwards) and
    /// <see cref="Mcp.DarlingStoreMetricsReader.CheckpointerDeltaStatus.Restarted"/> carry no measurement, and a
    /// non-measurement neither fires nor resolves.</para>
    ///
    /// <para>Harm (#9549) is four kinds of store operation recorded in process memory with their time: an alert pass's
    /// store read that failed, one that crossed its deadline and was retried (both
    /// <see cref="AlertReadFailureCounter.RecentReads"/>), an MCP, web API or composed-panel read that ended at its
    /// deadline, and a collector store write that ended in a transport fault (both <see cref="StoreHarmLog"/>).
    /// <see cref="StoreHarmLog.Judge"/> pairs each with an overlapping sync of at least the bar
    /// (<see cref="StoreHarmLog.CanCarryHarm"/>). The worker hands the result in as <paramref name="harm"/>, and
    /// <see cref="Mcp.DarlingStoreMetricsReader.CheckpointerReading.WithHarm"/> applies it only when it describes this
    /// interval. A sync nothing suffered inside does not breach: where PostgreSQL cannot flush early (every
    /// <c>*_flush_after</c> is 0, as on Windows) a checkpoint's whole write lands on its fsync, so a long sync is normal.</para>
    ///
    /// <para>The average sync per checkpoint (#4037) and the hour's longest sync and its minute (#4823, #4834) are in
    /// every fire and recovery text as attribution. A null harm, or one for another hour (a service that started
    /// inside the interval), is no evidence and leaves the requested arm to decide alone.</para>
    ///
    /// <para>One harm, one alert: a failed or retried alert read and a deadline-cut served read raise no alert of their
    /// own (counted on <c>get_collection_health</c>, stored in <c>collect.slow_reads</c>). A collector whose store
    /// writes keep failing does (Collection Stopped, or Collection Falling Behind for the fleet), and while either
    /// stands those writes are left out of this condition's harm. An interval whose harm was all left out this way,
    /// with no requested checkpoint, neither fires nor recovers.</para>
    ///
    /// <para>An interval spanning a postmaster restart judges neither arm (#3955): PostgreSQL counts the shutdown
    /// checkpoint as requested and keeps the count across the restart, and its fast-shutdown sync cannot be separated
    /// from the live checkpoints'. The reader reports <c>Restarted</c> and states no delta.</para>
    /// </summary>
    internal async Task ApplyCheckpointerPressureAsync(
        Mcp.DarlingStoreMetricsReader.CheckpointerReading reading, CancellationToken cancellationToken,
        CheckpointHarmVerdict? harm = null)
    {
        if (reading is null)
        {
            throw new ArgumentNullException(nameof(reading));
        }

        if (!_settings.AlertsEnabled || reading.Status != Mcp.DarlingStoreMetricsReader.CheckpointerDeltaStatus.Observed)
        {
            return;
        }

        /* #9549: the harm arm. WithHarm keeps the verdict only when it describes this interval, so a null count below
           means the running service holds no judgment for it. */
        reading = reading.WithHarm(harm);
        IReadOnlyList<CheckpointHarmFinding> suffered = reading.HarmInsideSync is null || harm is null
            ? Array.Empty<CheckpointHarmFinding>()
            : harm.Findings;
        var harmJudged = reading.HarmInsideSync is not null;

        /* One harm, one alert: a collector store write that a standing collection alert already announced is not
           counted here a second time. */
        var harmLeftOut = false;
        if (suffered.Count > 0 && CollectionAlertStanding())
        {
            var kept = suffered.Where(finding => finding.Harm.Kind != StoreHarmKind.CollectorWriteStalled).ToList();
            harmLeftOut = kept.Count < suffered.Count;
            suffered = kept;
            reading = reading with { HarmInsideSync = suffered.Count };
        }

        var now = _utcNow();
        var syncMs = reading.SyncMs ?? 0;
        var writeMs = reading.WriteMs ?? 0;
        var requested = reading.Requested ?? 0;
        var checkpointCount = reading.CheckpointCount;
        var averageSyncMs = reading.AverageSyncMsPerCheckpoint;
        var intervalSeconds = reading.IntervalSeconds ?? 0;
        var intervalMinutes = (intervalSeconds / 60.0).ToString("0.0", CultureInfo.InvariantCulture);
        var barSeconds = (CheckpointSyncBarMs / 1000.0).ToString("0", CultureInfo.InvariantCulture);
        /* #4834: the hour's longest single sync, from the stored row - the reader hands both halves of the pair or neither. */
        CheckpointSyncMax? longestSync = reading.LongestSyncMs is long longestMs && reading.LongestSyncAtUtc is DateTime longestAt
            ? new CheckpointSyncMax(longestAt, longestMs)
            : null;

        if (reading.IsPressure)
        {
            _activeCheckpointerPressure[CheckpointerKey] = true;

            /* #7086 part 4: the check rides the hourly tick, so the hold is 3 evaluations in a row, not 30 minutes. The first
               breach of an episode writes one held row (no page, no cooldown stamp); the later held evaluations write nothing;
               the third pages, and after that the shared cooldown re-fires as it always did. */
            var hold = JudgeSelfHold(
                CheckpointerPressureMetric, CheckpointerKey, now, alreadyPaged: false, byEvaluations: true, out var firstOfEpisode);
            if (hold is null ? CooldownElapsed(_lastCheckpointerPressureAlert, CheckpointerKey, now) : firstOfEpisode)
            {
                if (hold is null)
                {
                    _lastCheckpointerPressureAlert[CheckpointerKey] = now;
                }

                var writeSeconds = (writeMs / 1000.0).ToString("0.0", CultureInfo.InvariantCulture);
                var averageSecondsText = averageSyncMs is double a ? (a / 1000.0).ToString("0.0", CultureInfo.InvariantCulture) : "unmeasured";

                /* Each arm that breached, harm first. One arm reads as itself, two as "a and b". */
                var armParts = new List<string>(2);
                if (suffered.Count > 0)
                {
                    armParts.Add($"{StoreHarmLog.CountText(suffered.Count)} suffered inside a checkpoint sync");
                }

                if (requested > 0 || armParts.Count == 0)
                {
                    armParts.Add($"{requested} requested {(requested == 1 ? "checkpoint" : "checkpoints")}");
                }

                var arms = string.Join(" and ", armParts);

                /* The attribution: what the minute samples saw is part of the evidence on every fire. Empty with no
                   sample, which keeps the text of an unsampled hour to the counters alone. */
                var longestDetail = longestSync is CheckpointSyncMax seen
                    ? $"The longest single checkpoint sync a once-a-minute sample of the counter saw in that interval was {FormatSyncSeconds(seen.SyncMs)}s, " +
                      $"in the minute ending {FormatSyncMinute(seen.SampledUtc)}. "
                    : "";

                /* What suffered and the sync it sat inside: up to three by name, the rest as a count. */
                var named = suffered.Take(MaxNamedHarm)
                    .Select(finding => $"{finding.Harm.Describe()}, inside the {FormatSyncSeconds(finding.Sync.SyncMs)}s sync " +
                                       $"that finished in the minute ending {FormatSyncMinute(finding.Sync.SampledUtc)}")
                    .ToList();
                var harmDetail = suffered.Count == 0
                    ? harmJudged
                        ? $"No store read or collector store write suffered while a checkpoint sync of {barSeconds}s or longer ran in this interval. "
                        : "Whether a store read or a collector store write suffered inside a sync is judged from the running service's " +
                          "own record, which does not cover this interval. "
                    : $"{StoreHarmLog.CountText(suffered.Count)} suffered while a checkpoint sync ran: {string.Join("; ", named)}" +
                      (suffered.Count > named.Count ? $"; and {suffered.Count - named.Count} more" : "") + ". " +
                      "A sync is an I/O stall every reader and writer on the store shares, which is why this alert names the sync. " +
                      $"Only a sync of {barSeconds}s or longer, the read deadline of an alert-pass read and of a read the MCP host serves, " +
                      "is counted: a shorter one cannot cut a read off by itself. " +
                      "How long a sync takes is a property of the store host's disk and of how much each checkpoint has to write. ";

                var thresholdText = "any store read or collector store write that failed, was retried, was cut off or stalled inside a " +
                                    "checkpoint sync, or any requested checkpoint";

                /* The value the alert carries: how many store operations suffered inside a sync, against the one that
                   breaches. A fire on the requested arm alone carries the interval's average sync per checkpoint
                   against the read deadline, as attribution. */
                long currentValue = suffered.Count > 0
                    ? suffered.Count
                    : averageSyncMs is double current ? (long)Math.Round(current) : syncMs;
                long thresholdValue = suffered.Count > 0 ? 1 : CheckpointSyncBarMs;

                var delivery = await FireAsync(
                    StoreKey(CheckpointerKey), _storeLabel, CheckpointerPressureMetric,
                    $"{arms} over {checkpointCount} {(checkpointCount == 1 ? "checkpoint" : "checkpoints")} in {intervalMinutes} min",
                    thresholdText,
                    detail: $"The store's own checkpointer ran {checkpointCount} {(checkpointCount == 1 ? "checkpoint" : "checkpoints")} over the {intervalMinutes} minutes " +
                        $"between the last two self-metrics sweeps, spending {(syncMs / 1000.0).ToString("0.0", CultureInfo.InvariantCulture)}s " +
                        $"total in its sync (fsync) phase and {writeSeconds}s in its write phase (an average of {averageSecondsText}s of sync " +
                        $"per checkpoint), and {requested} of those checkpoints were REQUESTED, meaning started by something other than " +
                        "checkpoint_timeout: WAL volume reaching max_wal_size, a base backup, or a CHECKPOINT statement. " +
                        longestDetail +
                        harmDetail +
                        (requested > 0
                            ? "PostgreSQL's counters do not say which of those started a requested checkpoint; the log_checkpoints " +
                              "lines do. Raising max_wal_size is the remedy only for the first cause: when WAL volume did it, the " +
                              "store wrote more WAL between checkpoints than max_wal_size allows, so the checkpointer ran early and " +
                              "the next one is closer. Checkpoint pressure compounds. "
                            : "") +
                        "The interval series is collect.store_metrics (object_kind = 'checkpointer'; the stored columns are the " +
                        "server's cumulative counters, and get_store_metrics' checkpointer block publishes the per-interval " +
                        "differences, the same per-checkpoint average and the same count of operations that suffered inside a sync). " +
                        "This alert re-fires on the alert cooldown while each new interval breaches and recovers when one reads clean.",
                    /* No override: the per-metric map's declared INFO arm decides (the digest reasoning). */
                    severity: null,
                    shortMessage: $"store checkpointer: {arms} over {checkpointCount} {(checkpointCount == 1 ? "checkpoint" : "checkpoints")} in the last {intervalMinutes} min",
                    numericCurrentValue: currentValue,
                    numericThresholdValue: thresholdValue,
                    cancellationToken,
                    hold: hold);
                if (hold is null)
                {
                    AfterSelfFire(CheckpointerPressureMetric, _lastCheckpointerPressureAlert, CheckpointerKey, now, SharedCooldown, delivery);
                }
            }
        }
        /* An interval whose harm was all left out above (collector store writes a standing collection alert announces)
           is not a clean one: it neither fires nor recovers. The standing flag and the hold count stay as found, and
           the next interval that reads clean writes the one Recovered row. */
        else if (!harmLeftOut && _activeCheckpointerPressure.TryRemove(CheckpointerKey, out var was) && was)
        {
            EndSelfHoldEpisode(CheckpointerPressureMetric, CheckpointerKey);
            var recoveredAverageText = averageSyncMs is double recoveredAvg
                ? (recoveredAvg / 1000.0).ToString("0.0", CultureInfo.InvariantCulture) + "s average sync per checkpoint"
                : "an unmeasured average sync per checkpoint";
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(CheckpointerKey), _storeLabel, CheckpointerPressureMetric,
                CheckpointerPressureRecoveredMetric,
                /* Label rather than the constant for the #3500 reason the cadence recovery gives. */
                $"{_storeLabel}: checkpointer {recoveredAverageText} and {requested} requested {(requested == 1 ? "checkpoint" : "checkpoints")} over {checkpointCount} " +
                $"{(checkpointCount == 1 ? "checkpoint" : "checkpoints")} in the last {intervalMinutes} min" +
                (longestSync is CheckpointSyncMax recoveredLongest ? $", longest single sync {FormatSyncSeconds(recoveredLongest.SyncMs)}s" : "") +
                (harmJudged ? $", and no store operation suffered inside a checkpoint sync of {barSeconds}s or longer" : "") +
                ". Clean again"), cancellationToken);
        }
    }

    /// <summary>(#9549) How many suffering operations the Store Checkpointer Pressure text names before it counts the rest.</summary>
    internal const int MaxNamedHarm = 3;

    /// <summary>(#9549) True while a collection alert stands that announces failing collector store writes on its own:
    /// Collection Stopped for any server, or the fleet's Collection Falling Behind.</summary>
    private bool CollectionAlertStanding() =>
        _activeCollectionStopped.Values.Any(standing => standing)
        || (_activeFleetGate.TryGetValue(FleetGateKey, out var gateActive) && gateActive);

    /// <summary>(#4823) Milliseconds as seconds to one decimal, invariant culture: the form every checkpointer figure in
    /// the alert text takes ("23.5s").</summary>
    internal static string FormatSyncSeconds(long syncMs) =>
        (syncMs / 1000.0).ToString("0.0", CultureInfo.InvariantCulture);

    /// <summary>(#4823) The minute a sync was seen in, as "HH:mm UTC": the time of the sample that saw it, which is when
    /// the checkpoint had finished by, to the minute.</summary>
    internal static string FormatSyncMinute(DateTime sampledUtc) =>
        sampledUtc.ToString("HH:mm", CultureInfo.InvariantCulture) + " UTC";

    /// <summary>
    /// Edge-applies the fleet-level policy-job self-heal machine (#1581, every family by #3816) from the jobs the
    /// worker's read flagged. Per job:
    /// <list type="bullet">
    /// <item><b>First detection</b>: re-arm ONCE (<paramref name="rearmAsync"/> → <c>alter_job</c>), then FIRE the
    /// family's "self-healed" alert. If the re-arm fails (usually a permission problem), go straight to Escalated and
    /// FIRE an "auto-re-arm FAILED" alert, so it neither loops alter_job nor stays silent.</item>
    /// <item><b>Re-hang</b> (stuck after a prior self-heal): ESCALATE with a "re-hung after self-heal" alert and STOP
    /// re-arming, since a job that re-hangs is a product-bug signal for a human.</item>
    /// <item><b>Already escalated</b>: never re-arm, re-fire only on the cooldown.</item>
    /// </list>
    /// A job that clears has RECOVERED: its state is dropped and one "… Recovered" resolution row is written under the
    /// family it fired as.
    ///
    /// <para>The band (<c>PolicyJobBand</c>) decides metric name, key prefix, severity and prose per family, so a mute on
    /// one condition is not a mute on the other. A HELD job is refused a re-arm here as well as by the reader. Every pass
    /// writes one unconditional summary line, and the <c>total_failures</c> arm reports a job that fails without ever
    /// going <c>-infinity</c> (#3816).</para>
    ///
    /// <para>This machine takes the reading's stuck list as settled fact: first sight re-arms and pages, absence an hour
    /// later posts Recovered, so one false row is three false messages (#3575). A healthy job once read as dead because
    /// TimescaleDB's <c>job_stats</c> view builds <c>job_status</c> from <c>pg_stat_activity</c> and <c>next_start</c>
    /// from the job-stat row, and for milliseconds at either edge of a run the two disagree in the dead-job shape. The
    /// guard is upstream: <c>TimescaleSupport.ReadStuckPolicyJobsAsync</c> confirms a <c>-infinity</c> trip with a second
    /// read five seconds later, and the worker pins its samples to <c>:30</c> past the minute, off the policies'
    /// <c>:MM:00</c> run instants. Hysteresis here would cost an hour of detection latency on a dead job.</para>
    ///
    /// <para>On TimescaleDB below 2.26.4 a persisted <c>next_start = -infinity</c> meant the scheduler never ran the job
    /// again, and the re-arm rescues it (#3591). Upstream #9360 (2.26.4 and every 2.27+,
    /// <c>TimescaleSupport.TimescaleNextStartSanitizedFrom</c>) removed that state. On a fixed store the only persistent
    /// <c>-infinity</c> is a crashed run, which the scheduler holds in a crash backoff (at least five minutes, about an
    /// hour for a default compression policy <c>retry_period</c>, with jitter) and then re-runs itself. Such rows arrive
    /// with <see cref="StuckPolicyJob.SchedulerRetries"/> set. Re-arming one RESETS the backoff, because
    /// <c>alter_job</c> refreshes the scheduler's job list and recomputes every crash row's backoff, and it overwrites
    /// the <c>-infinity</c> so the next read calls the job healthy before it ran. So the first sighting is logged at
    /// Information and remembered as <c>AwaitingSchedulerRetry</c>, neither re-armed nor paged. If the job is still on the
    /// arm an hour later (jittered backoff past the cadence, or it crashed again), it escalates: one Critical page that
    /// points at the PostgreSQL log, no re-arm, then cooldown re-fires. A job that clears while awaiting is dropped
    /// silently. Stores below 2.26.4, and stores whose version could not be read, keep the #1581 semantics, because the
    /// re-arm is the rescue on an old store.</para>
    /// </summary>
    internal async Task ApplyPolicyJobsStuckAsync(
        StorePolicyJobHealth reading,
        Func<long, Task<bool>> rearmAsync,
        CancellationToken cancellationToken)
    {
        if (reading is null)
        {
            throw new ArgumentNullException(nameof(reading));
        }

        var census = PolicyJobCensus.Of(reading);

        if (!_settings.AlertsEnabled)
        {
            /* #3756: the summary is unconditional, and "alerts are off" is the one thing it has to say
               differently — a pass that read twelve jobs and deliberately judged none of them must not read
               like a pass that judged twelve and found nothing wrong. */
            LogPolicyJobSummary(census, rearmed: 0, fired: 0, alertsEnabled: false);
            return;
        }

        if (!reading.Read)
        {
            /* #12628: "could not read" is not "no job is stuck". Every tracked state and open alert stays as it is. */
            LogPolicyJobSummary(census, rearmed: 0, fired: 0, alertsEnabled: true);
            return;
        }

        var now = _utcNow();
        var stillStuck = new HashSet<string>(StringComparer.Ordinal);
        var staleRollups = new HashSet<string>(StringComparer.Ordinal);
        var rearmed = 0;
        var fired = 0;

        foreach (var job in reading.Stuck)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);

            /* #8302: a daily rollup behind its source rides the same reading but is not a stuck job. Its refresh job is
               neither hung nor crashed, so a re-arm would run a job that is not stuck and the "re-hung" escalation would
               call a healthy job a product bug. It gets its own Warning, its own text, and a resolution when it catches
               up, and it never enters the stuck-job machine's state. */
            if (job.Arm == StuckPolicyJobArm.DailyRollupStale)
            {
                staleRollups.Add(key);
                if (await ApplyStaleDailyRollupAsync(job, key, now, cancellationToken))
                {
                    fired++;
                }

                continue;
            }

            stillStuck.Add(key);

            /* A family this vocabulary has no sentence for is NOT paged under another family's name (#3816).
               Unreachable from StuckPolicyJobsSql as written — every proc name it admits bands — so reaching
               this is a widening that outran the band table, which is a product defect and says so. Skipping
               is the conservative half of that: an operator who gets "Retention Job Stuck" about a reorder
               policy has been told something false, and a WARNING in the log about an unbanded job is
               findable and harmless. The census still counts it. */
            if (job.Family == TimescaleSupport.StorePolicyJobFamily.Other)
            {
                _logger?.LogWarning(
                    "TimescaleDB policy job {JobId}{Relation} was flagged as stuck ({Reason}) but its family is not one this service has alert text for — not re-armed, not alerted. The detection was widened past the band table; report it (#3816)",
                    key,
                    string.IsNullOrEmpty(job.HypertableName) ? "" : " on " + job.HypertableName,
                    job.Reason);
                continue;
            }

            var band = PolicyJobBand.For(job.Family);
            var label = string.IsNullOrEmpty(job.HypertableName)
                ? $"{band.Noun} {key}"
                : $"{band.Noun} {key} on {job.HypertableName}";

            /* THE SECOND GATE (#3816, guarding #1680/#1877). TimescaleSupport.ClassifyStuckPolicyJobs already
               dropped every HELD row, so this cannot fire today — and it is here because the action on the
               other side of it is DESTRUCTIVE. A held retention policy is paused on purpose until its tier's
               consumers cover it, its short consumer does not hold that history, and alter_job(next_start => now())
               on one drops exactly the chunks the coverage gate exists to protect. A regression upstream of
               here — a reader that stops projecting j.scheduled, an upstream view that starts reporting a real
               next_start for a paused job — must not be able to reach a re-arm. It gets a WARNING naming the
               job instead. */
            if (!job.Scheduled)
            {
                /* #4299: one of the three raw retention jobs (TimescaleSupport.RawRelations) is
                   permanently unscheduled by DESIGN, not by the #1680/#1877 coverage gate — its verdict
                   lives in config->>'darling_armed', not in j.scheduled, so reaching here for one of them
                   every hourly pass is expected, not a detector defect. */
                if (!string.IsNullOrEmpty(job.HypertableName) && TimescaleSupport.RawRelations.Contains(job.HypertableName))
                {
                    _logger?.LogDebug(
                        "TimescaleDB {Label} was reported as stuck while NOT scheduled — this is one of the three raw retention jobs, permanently unscheduled by design (#4299), not a #1680/#1877 coverage hold. Nothing re-armed, nothing alerted; no action needed",
                        label);
                    continue;
                }

                _logger?.LogWarning(
                    "TimescaleDB {Label} was reported as stuck while NOT scheduled — a paused policy is a HELD one, not an abandoned job, and re-arming it would drop history the #1680/#1877 coverage gate is protecting. Nothing re-armed, nothing alerted; this is a detector defect worth reporting (#3816)",
                    label);
                continue;
            }

            if (!_policyJobFirstPassDone && !_policyJobState.ContainsKey(key))
            {
                await SeedStandingPolicyJobAsync(band, job.Family, key, cancellationToken);
            }

            if (!_policyJobState.TryGetValue(key, out var episode))
            {
                if (job.SchedulerRetries)
                {
                    /* #3591 (and the #3629 measurement behind it): a crash-backoff row on a TimescaleDB whose
                       scheduler re-runs it by itself. Re-arming would RESET that backoff rather than shorten
                       it and would erase the evidence; paging would narrate a self-recovering condition as a
                       rescue. Remember it, say so in the log, and give the scheduler one check cadence.
                       Inherited UNCHANGED by every family #3816 added, and that is the point: the scheduler's
                       crash arm is proc-agnostic, so the argument that made this right for compression is the
                       same argument for a refresh or a retention job. */
                    _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.AwaitingSchedulerRetry, job.Family);
                    _logger?.LogInformation(
                        "TimescaleDB {Label} read {Reason}; the scheduler re-runs a crashed job by itself max(5 minutes, retry_period x consecutive_crashes) after its last job-list reload (about fifteen minutes on this service's retry period), and a re-arm would restart that wait rather than shorten it — not re-armed, not alerted; escalates if still there next check (#3591, #8302)",
                        label, job.Reason);
                    continue;
                }

                /* First detection this episode: re-arm ONCE, then alert on the outcome. */
                bool jobWasRearmed = await rearmAsync(job.JobId);
                _lastPolicyJobAlert[key] = now;
                fired++;
                if (jobWasRearmed)
                {
                    rearmed++;
                    _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.ReArmed, job.Family);
                    await FireAsync(
                        StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                        job.Reason, "running on schedule",
                        detail: $"TimescaleDB {label} was stuck ({job.Reason}) and has been automatically re-armed " +
                            $"(alter_job next_start => now). {band.Consequence} If it re-hangs the service will " +
                            "escalate and stop auto-re-arming. Investigate the TimescaleDB background-worker health. " +
                            "(A next_start of -infinity is permanent only below TimescaleDB 2.26.4; from 2.26.4 on, upstream " +
                            "the scheduler recovers it by itself and the service leaves such rows to it. If this store " +
                            "is on 2.26.4 or later, its extension version could not be read on this pass.)",
                        severity: band.Severity,
                        shortMessage: $"{label} was stuck, auto-re-armed",
                        /* #1881: job.Reason is elapsed minutes when a run HUNG and a scheduler state with no
                           duration at all when next_start is -infinity, so the stored number meant minutes on
                           some rows and nothing on others. The minutes stay in the reason text and the detail,
                           where the unit is spelled out. Threshold is the phrase "running on schedule". */
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepReArmed });
                }
                else
                {
                    /* The re-arm failed — usually the store login does not own the job. Treat as escalated so we
                       never loop alter_job on it, and page: a human must re-arm it (or grant ownership). */
                    _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.Escalated, job.Family);
                    var delivery = await FireAsync(
                        StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                        job.Reason, "running on schedule",
                        detail: $"TimescaleDB {label} is stuck ({job.Reason}) and the service could NOT re-arm it. " +
                            "The alter_job call failed, usually because the store login does not own the job. " +
                            $"{band.Stalled} Re-arm it manually as the store owner " +
                            "(SELECT alter_job(<job_id>, next_start => now())), or grant ownership, then investigate why it hung.",
                        severity: band.Severity,
                        shortMessage: $"{label} stuck, auto-re-arm FAILED",
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                    NoteStateSend(band.Metric, key, delivery);
                }
            }
            else if (episode.State == PolicyJobHealth.AwaitingSchedulerRetry)
            {
                /* #3591: an hour on and the scheduler's own retry has not cleared it. Either the jittered backoff
                   landed just past this check, or the job crashed AGAIN and its backoff grew by another retry period — both are worth a
                   human reading the PostgreSQL log, and neither is helped by alter_job (which would reset the
                   backoff once more). Escalate: page once now (#5493: a repeat only per connection_refire_minutes), never re-arm. */
                _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.Escalated, job.Family);
                _lastPolicyJobAlert[key] = now;
                fired++;
                var delivery = await FireAsync(
                    StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                    job.Reason, "running on schedule",
                    detail: $"TimescaleDB {label} has sat in the scheduler's crash backoff ({job.Reason}) since at least the previous " +
                        "hourly check, and the scheduler has not re-run it. A crashed background worker means the " +
                        "PostgreSQL cluster crash-restarted, failed over, or the worker was killed mid-run. Read the PostgreSQL log " +
                        "around the job's last_run_started_at for the cause. The scheduler re-runs a crashed job " +
                        "max(5 minutes, retry_period x consecutive_crashes) after it last reloaded its job list, and every alter_job on " +
                        "the store reloads that list, so a job whose retry_period is an hour or more is pushed out again by each hourly " +
                        $"pass and never runs. Every job this service schedules carries a {TimescaleSupport.PolicyJobRetryPeriod} retry_period " +
                        "and converges onto it at startup; a job still on a longer one runs again after SELECT alter_job(<job_id>, " +
                        $"retry_period => INTERVAL '{TimescaleSupport.PolicyJobRetryPeriod}'). The service did NOT re-arm it: " +
                        $"alter_job(next_start => now()) against a job in crash backoff restarts the wait instead of shortening it. {band.Stalled}",
                    severity: band.Severity,
                    shortMessage: $"{label} still in crash backoff an hour on, escalated",
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken,
                    context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                NoteStateSend(band.Metric, key, delivery);
            }
            else if (episode.State == PolicyJobHealth.ReArmed)
            {
                /* Still stuck after last check's self-heal = a RE-HANG. Escalate and STOP re-arming (looping
                   alter_job on a job that re-hangs just churns — it is a product-bug signal for a human). */
                _policyJobState[key] = new PolicyJobEpisode(PolicyJobHealth.Escalated, job.Family);
                _lastPolicyJobAlert[key] = now;
                fired++;
                var delivery = await FireAsync(
                    StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                    job.Reason, "running on schedule",
                    detail: $"TimescaleDB {label} is STILL stuck ({job.Reason}) after an automatic re-arm last cycle. It " +
                        "re-hung, so the service has STOPPED auto-re-arming it. This is a product-bug signal: the background " +
                        $"worker behind this policy is not making progress. {band.Stalled} Investigate the " +
                        "PostgreSQL/TimescaleDB logs and the background-worker settings.",
                    severity: band.Severity,
                    shortMessage: $"{label} re-hung after self-heal, escalated",
                    numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                    cancellationToken,
                    context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                NoteStateSend(band.Metric, key, delivery);
            }
            else
            {
                /* Already escalated: never re-arm again. #5493: the page for the escalation was the alert for this
                   occurrence, so a job that stays stuck is not paged again per cooldown; it repeats only per
                   connection_refire_minutes, or to send again an alert no channel took (#4795). */
                var decision = DecideStateAlert(_lastPolicyJobAlert, key, band.Metric, key, now, out var refire);
                if (decision is ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown)
                {
                    _lastPolicyJobAlert[key] = now;
                    fired++;
                    var delivery = await FireAsync(
                        StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
                        job.Reason, "running on schedule",
                        detail: StateRepeatNote(decision, refire) + $"TimescaleDB {label} remains stuck ({job.Reason}) after escalation. {band.Stalled} " +
                            "Manual intervention is required; the service will not auto-re-arm it.",
                        severity: band.Severity,
                        shortMessage: $"{label} still stuck after escalation",
                        numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                        cancellationToken,
                        context: new AlertContext { PolicyJobStep = AlertContextSerializer.PolicyJobStepEscalated });
                    NoteStateSend(band.Metric, key, delivery);
                }
            }
        }

        if (reading.StaleRollupsRead)
        {
            await ResolveCaughtUpDailyRollupsAsync(staleRollups, cancellationToken);
            await CloseEndedStaleRollupEpisodesAsync(reading, staleRollups, cancellationToken);
        }

        /* #12628: a job that was not judged keeps its state and its open row, as a stuck one does. */
        foreach (var jobId in reading.Unjudged)
        {
            stillStuck.Add(jobId.ToString(CultureInfo.InvariantCulture));
        }

        await CloseEndedPolicyJobEpisodesAsync(reading, stillStuck, cancellationToken);

        /* Recovery: any job we were tracking that is no longer stuck has recovered — drop its state and write
           one resolution row (the sibling conditions' edge shape). ToList() so the removal does not mutate the
           collection under enumeration. */
        foreach (var key in _policyJobState.Keys.ToList())
        {
            if (stillStuck.Contains(key))
            {
                continue;
            }

            _policyJobState.TryRemove(key, out var was);
            _lastPolicyJobAlert.TryRemove(key, out _);

            /* #3816: the resolution must be addressed to the metric name and key its FIRING used, so the
               episode remembers the family. Deriving the family from this pass's rows instead would be
               unanswerable in the one case that matters — the job is not in this pass's stuck list, which is
               why we are here at all — and a resolution under the wrong metric name resolves nothing and
               leaves the real alert row open. */
            var band = PolicyJobBand.For(was.Family);
            _stateRetries.Clear(StateRetryKey(band.Metric, key));
            if (was.State == PolicyJobHealth.AwaitingSchedulerRetry)
            {
                /* #3591: the scheduler's own retry cleared it and nothing was paged, so there is nothing to
                   resolve — a lone "Recovered" with no preceding alert would be the very message shape #3575
                   removed. The log carries the outcome instead. */
                _logger?.LogInformation(
                    "TimescaleDB {Noun} {JobId} is running on schedule again — the scheduler's own retry cleared its crash backoff; nothing was re-armed or alerted (#3591)",
                    band.Noun,
                    key);
                continue;
            }

            var tracked = reading.Jobs.FirstOrDefault(j => j.JobId.ToString(CultureInfo.InvariantCulture) == key);
            await RecordPolicyJobRecoveredAsync(band, key, PolicyJobEndedText(tracked), cancellationToken);
        }

        /* #12628: the restart seed stays on until a pass has judged everything, so a job first seen later is still seeded. */
        _policyJobFirstPassDone |= reading.StaleRollupsRead && reading.Unjudged.Count == 0;
        await ApplyPolicyJobFailuresAsync(reading.Jobs, now, cancellationToken);
        LogPolicyJobSummary(census, rearmed, fired, alertsEnabled: true);
    }

    /// <summary>
    /// The <c>total_failures</c> arm (#3816): a policy job whose failure count GREW since the previous hourly sample and
    /// whose last run reports <c>Failed</c>, fired at INFORMATION under <see cref="PolicyJobFailingMetric"/>.
    ///
    /// <para>Both halves are required. A grown count alone fires on a job whose retry worked.
    /// <c>last_run_status = 'Failed'</c> alone re-fires hourly about one failure forever, since the column is a state,
    /// not an event.</para>
    ///
    /// <para>The first pass after a start sets the baseline and cannot fire: <c>total_failures</c> is cumulative since the
    /// job was created, so an absent baseline read as 0 would page the store's whole history. A non-measurement neither
    /// fires nor resolves.</para>
    ///
    /// <para>A HELD policy is skipped: its counters are frozen, and the hold owns that sentence.</para>
    ///
    /// <para>One benign source (#5551): the sweeps that drop a retired continuous aggregate stop its jobs first, and the
    /// scheduler ends a running worker, which records ONE failed run. If the drop is skipped or fails, the job stays and
    /// carries that failure until its next success, so this arm can report it once at INFORMATION.</para>
    ///
    /// <para>Event-shaped: no standing state and no resolution row. The cooldown still gates the re-fire.</para>
    /// </summary>
    private async Task ApplyPolicyJobFailuresAsync(
        IReadOnlyList<PolicyJobRunReading> jobs, DateTime now, CancellationToken cancellationToken)
    {
        /* #3464: the master switch, consulted before the first store write like every sibling apply — the
           baseline below is still advanced so re-enabling alerts does not replay a quiet hour as new failures. */
        if (!_settings.AlertsEnabled)
        {
            foreach (var job in jobs)
            {
                _policyJobFailureBaseline[job.JobId.ToString(CultureInfo.InvariantCulture)] = job.TotalFailures;
            }
            return;
        }

        foreach (var job in jobs)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            var hadBaseline = _policyJobFailureBaseline.TryGetValue(key, out var previous);

            /* #4795: while this job's last alert reached no channel and its retry is not due yet, the baseline
               stays where the failed send put it back. A sweep that lands inside a retry delay longer than the
               hourly check would otherwise advance it, and the retry would find no new failures to report. A
               delivered alert (no pending retry) advances it exactly as before. */
            var retryWaiting = _policyJobRetryPending.ContainsKey(key)
                && !CooldownElapsed(_lastPolicyJobFailureAlert, key, now);
            if (!retryWaiting)
            {
                _policyJobFailureBaseline[key] = job.TotalFailures;
            }

            if (job.Held
                || !hadBaseline
                || job.TotalFailures <= previous
                || job.Family == TimescaleSupport.StorePolicyJobFamily.Other)
            {
                continue;
            }

            if (!string.Equals(job.LastRunStatus, "Failed", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (!CooldownElapsed(_lastPolicyJobFailureAlert, key, now))
            {
                continue;
            }

            _lastPolicyJobFailureAlert[key] = now;
            var band = PolicyJobBand.For(job.Family);
            var label = string.IsNullOrEmpty(job.RelationName)
                ? $"{band.Noun} {key}"
                : $"{band.Noun} {key} on {job.RelationName}";
            var grew = job.TotalFailures - previous;

            var delivery = await FireAsync(
                StoreKey(PolicyJobFailingKeyPrefix + key), _storeLabel, PolicyJobFailingMetric,
                $"{grew} new {(grew == 1 ? "failure" : "failures")}, {job.TotalFailures} total", "at least one new failure",
                detail: $"TimescaleDB {label} recorded {grew} more failed {(grew == 1 ? "run" : "runs")} since the previous hourly sample " +
                    $"({job.TotalFailures} failures total since the policy was created) and its last run reports Failed. " +
                    $"{band.Consequence} The job is still SCHEDULED: the scheduler is running it and it is failing, " +
                    "which is why neither the dead-job arm (next_start = -infinity) nor the cadence check (which " +
                    "reads only SUCCESSFUL runs, so it gets quieter as a job gets sicker) reports it. The cause is in the " +
                    "PostgreSQL log around the job's last_run_started_at; the counter series is collect.store_metrics " +
                    "(object_kind = 'background_job', total_failures). Information rather than a page: a job that fails " +
                    "and retries is alive, and a job the scheduler gives up on arrives under its family's own stuck alert.",
                /* No severity override: the DECLARED INFO arm in AlertSeverity.ForMetric decides, the
                   #3443/#3783 idiom. The value IS a measurement — how many more failures — so unlike the
                   stuck family this metric is deliberately not state-only. */
                severity: null,
                shortMessage: $"{label} failed {grew} more {(grew == 1 ? "time" : "times")} since the last sample",
                numericCurrentValue: grew,
                numericThresholdValue: 1,
                cancellationToken);
            if (AfterSelfFire(PolicyJobFailingMetric, _lastPolicyJobFailureAlert, key, now, SharedCooldown, delivery))
            {
                /* #4795: the failure count was taken as the baseline before the send. Put it back, so the retry
                   still sees these failures as new, and mark the retry pending so a sweep before it is due
                   leaves the baseline alone (above). */
                _policyJobFailureBaseline[key] = previous;
                _policyJobRetryPending[key] = true;
            }
            else
            {
                _policyJobRetryPending.TryRemove(key, out _);
            }
        }
    }

    /// <summary>
    /// The one unconditional INFORMATION line every store policy-job evaluation writes (#3816, #3756): what was read per
    /// family and what happened to it. Unconditional so a healthy pass is distinguishable from a pass that never ran
    /// (#3815 and #3812 write their own line on this tick for the same reason). HELD is reported and never acted on.
    /// <paramref name="fired"/> counts fires attempted, not delivered, since the mute check and the cooldown live
    /// downstream in <c>FireAsync</c>.
    /// </summary>
    private void LogPolicyJobSummary(PolicyJobCensus census, int rearmed, int fired, bool alertsEnabled)
        => _logger?.LogInformation(
            "Store job health: {Jobs} jobs read (compression {Compression}, refresh {Refresh}, retention {Retention}{Other}), {Dead} dead, {Hung} stuck, {Stale} stale, {Held} held, {Rearmed} re-armed, {Fired} alerted{Disabled} (#3816)",
            census.Total,
            census.Compression,
            census.Refresh,
            census.Retention,
            census.Other == 0 ? "" : ", other " + census.Other.ToString(CultureInfo.InvariantCulture),
            census.Dead,
            census.Hung,
            census.Stale,
            census.Held,
            rearmed,
            fired,
            alertsEnabled ? "" : " — alerts are DISABLED, so nothing was judged this pass");

    /// <summary>
    /// What one pass of <c>TimescaleSupport.StuckPolicyJobsSql</c> read, per family, and what the classifier made of it
    /// (#3816). Counted from the pass's own census rows, so the numbers a reader compares come from one statement.
    /// <see cref="Dead"/> and <see cref="Hung"/> come from the stuck list's arm, because the same <c>-infinity</c> row is
    /// a dead job or a run-instant edge depending on the confirming second read.
    /// </summary>
    internal readonly record struct PolicyJobCensus(
        int Total, int Compression, int Refresh, int Retention, int Other, int Held, int Dead, int Hung, int Stale)
    {
        /// <summary>Counts one pass. A reading with no census rows (the read failed) counts zeroes, which is
        /// how the summary line says "nothing was read" rather than "a store with no jobs".</summary>
        internal static PolicyJobCensus Of(StorePolicyJobHealth reading)
        {
            var jobs = reading.Jobs ?? Array.Empty<PolicyJobRunReading>();
            var stuck = reading.Stuck ?? Array.Empty<StuckPolicyJob>();

            return new PolicyJobCensus(
                jobs.Count,
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Compression),
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Refresh),
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Retention),
                jobs.Count(j => j.Family == TimescaleSupport.StorePolicyJobFamily.Other),
                jobs.Count(j => j.Held),
                stuck.Count(j => j.Arm == StuckPolicyJobArm.NextStartNegativeInfinity),
                stuck.Count(j => j.Arm == StuckPolicyJobArm.RunningPastBound),
                /* #8302: a stale daily rollup is neither dead nor hung; counted so a pass that reports one never logs "0 dead, 0 stuck" alone. */
                stuck.Count(j => j.Arm == StuckPolicyJobArm.DailyRollupStale));
        }
    }

    /// <summary>Which state a policy job's episode is in, and the family it fired under (#3816). The family
    /// is remembered because the RECOVERY has to address the metric name and key the firing used, and by then
    /// the job is (by definition) absent from the pass's rows.</summary>
    private readonly record struct PolicyJobEpisode(
        PolicyJobHealth State, TimescaleSupport.StorePolicyJobFamily Family);

    /// <summary>
    /// One family's band (#3816): metric identity, key prefix, resolution title, severity, label noun and the two
    /// sentences on what a stall of this family costs.
    /// <list type="bullet">
    /// <item><b>Refresh, CRITICAL.</b> The rollup stops advancing, so readers get silently STALE answers (the only family
    /// whose consequence is a wrong answer), the raw tier keeps filling, and the #1680/#1877 coverage gate holds that
    /// tier's retention. The named remedy (<c>--backfill-rollups</c>) fixes the symptom and leaves the cause running.</item>
    /// <item><b>Compression, CRITICAL.</b> An uncompressed archival tier grows until the disk fills and collection stops
    /// for the whole fleet (#1581).</item>
    /// <item><b>Retention, WARNING.</b> The store keeps history it was told to drop: disk only, and the slowest growth.
    /// It does not escalate by persisting, since <see cref="DiskPressureMetric"/> owns disk and pages for it.</item>
    /// </list>
    /// </summary>
    private readonly record struct PolicyJobBand(
        string Metric,
        string RecoveredMetric,
        string KeyPrefix,
        AlertSeverityLevel Severity,
        string Noun,
        string Consequence,
        string Stalled)
    {
        internal static PolicyJobBand For(TimescaleSupport.StorePolicyJobFamily family) => family switch
        {
            TimescaleSupport.StorePolicyJobFamily.Refresh => new PolicyJobBand(
                RefreshJobStuckMetric,
                RefreshJobRecoveredMetric,
                RefreshKeyPrefix,
                AlertSeverityLevel.Critical,
                "refresh job",
                "A rollup has stopped materializing, so every reader of that view is served silently stale " +
                "answers, the raw tier it summarizes keeps filling, and the coverage gate will " +
                "HOLD that tier's retention policy for as long as the rollup is short. The retention hold an " +
                "operator sees first is this job's SYMPTOM, and --backfill-rollups clears the symptom while " +
                "leaving this cause in place to do it again.",
                "The rollup stays where it stopped until the refresh runs."),

            TimescaleSupport.StorePolicyJobFamily.Retention => new PolicyJobBand(
                RetentionJobStuckMetric,
                RetentionJobRecoveredMetric,
                RetentionKeyPrefix,
                AlertSeverityLevel.Warning,
                "retention job",
                "The archival tier is stalled: this policy is ARMED and the scheduler has stopped running it, " +
                "so the tier keeps every chunk it was configured to drop and grows for as long as that lasts. " +
                "This is NOT the Retention Held condition: that one is a policy the rollup-coverage " +
                "gate paused on purpose, which reports scheduled = false and clears with a backfill. This one " +
                "is scheduled and abandoned, and no backfill affects it.",
                "The tier drops nothing until the job runs."),

            /* Compression is the default arm deliberately: it is #1581's family, its text and severity are
               unchanged, and a family added to the enum later that reached here would at worst wear the
               oldest and most conservative of the three sentences. StorePolicyJobFamily.Other never reaches
               this method — both call sites skip it with a WARNING rather than page under a name that does
               not fit. */
            _ => new PolicyJobBand(
                CompressionJobMetric,
                "Compression Job Recovered",
                CompressionKeyPrefix,
                AlertSeverityLevel.Critical,
                "compression job",
                "A stuck compression policy halts the store's archival tier, so uncompressed data grows " +
                "without bound until the disk fills and collection stops for the WHOLE fleet, and a headless " +
                "service has no dashboard to warn you.",
                "Compression stays halted for this relation until the job runs."),
        };
    }

    /// <summary>Drops all edge state for a server removed from the monitored set, so a later re-add starts at the
    /// Unknown baseline. Collection-stopped starts watching afresh too (#4757): the next pass judges it from that pass,
    /// not from the service start or from <c>collection_log</c> rows the server kept while out of the set.</summary>
    public void Forget(int serverId)
    {
        /* #4795: first, so a store-alert sweep that was reading for this server and resumes from here on finds
           itself out of date before it can claim a group's authority again, or send and stamp the state dropped
           below. */
        _generations.AddOrUpdate(serverId, 1, (_, generation) => generation + 1);

        var key = Key(serverId);
        _activeCollectionStopped.TryRemove(key, out _);
        _lastCollectionStoppedAlert.TryRemove(key, out _);
        _activeCaptureDown.TryRemove(key, out _);
        _lastCaptureDownAlert.TryRemove(key, out _);
        _lastCaptureDownList.TryRemove(key, out _);
        _activeAgentDown.TryRemove(key, out _);
        _lastAgentDownAlert.TryRemove(key, out _);
        _activeAgentAlertGaps.TryRemove(key, out _);
        _lastAgentAlertGapAlert.TryRemove(key, out _);
        _activeIdentityCapacity.TryRemove(key, out _);
        _lastIdentityCapacityAlert.TryRemove(key, out _);
        ForgetReportFailures(key);
        _stateRetries.Clear(StateRetryKey(IdentityCapacityMetric, key));
        _stateRetries.Clear(StateRetryKey(CaptureDownMetric, key));
        _stateRetries.Clear(StateRetryKey(AgentDownMetric, key));
        _stateRetries.Clear(StateRetryKey(AgentAlertSetupMetric, key));
        foreach (var protectionMetric in new[] { BackupOverdueMetric, LogBackupOverdueMetric, CheckDbOverdueMetric })
        {
            var protectionKey = StateRetryKey(protectionMetric, key);
            _activeDatabaseProtection.TryRemove(protectionKey, out _);
            _lastDatabaseProtectionAlert.TryRemove(protectionKey, out _);
            _stateRetries.Clear(protectionKey);
        }
        _connectionState.TryRemove(key, out _);
        _hasBeenOnline.TryRemove(key, out _);
        _collectionWatchStart[key] = Unstamped;

        /* #4795: the pending retry of a "Server Unreachable" that no channel delivered belongs to the connection
           state dropped above. Left behind, a re-add that is still down would pass its silent first pass and then
           be paged on the second, as "the previous alert reached no channel", for an outage the removed server had. */
        _connectionRetries.Clear(key);
        _collectionStoppedRetries.Clear(key);

        /* #4795: and so does its re-fire clock, the stamp of the last down alert delivered. Left behind, a re-add
           that is still down would find a down alert on record for an outage the removed server had, and the clock
           would hold back the announcement re-fire makes when it finds none. */
        _lastConnectionDownAlertUtc.TryRemove(key, out _);

        /* AG state is keyed by the AG GRAIN, not by server (#1696), so there is deliberately nothing here to
           drop: an Availability Group outlives any one of its monitored nodes, and another node may still be
           watching it. Dropping the edge state on removal would re-baseline a group that is still monitored
           and silently swallow the next failover. The same goes for the AG retries (#4795): they are keyed by
           metric and grain, so they are part of that state and stay with it.

           What DOES belong to the departing server is its claim to judge an AG. Releasing it lets a
           surviving node take over on its next sweep; the edge state it inherits is the same state, so the
           handover neither re-baselines nor double-fires. If the removed server was the group's only
           monitor, the state simply goes quiet — no snapshots arrive, so nothing fires. */
        foreach (var entry in _agAuthority)
        {
            if (entry.Value.ServerId == serverId)
            {
                _agAuthority.TryRemove(entry.Key, out _);
            }
        }

        /* #12342: the same release for a distributed AG this server judged; the link state stays, as the AG state does. */
        foreach (var entry in _dagAuthority)
        {
            if (entry.Value.ServerId == serverId)
            {
                _dagAuthority.TryRemove(entry.Key, out _);
            }
        }
    }

    /// <summary>How many times the server has been forgotten (#4795). The store-alert sweep captures it before its
    /// first read and passes it to <see cref="ApplyCollectionStoppedAsync"/>, <see cref="ApplyCaptureDownAsync"/>,
    /// <see cref="ApplyAgentNotRunningAsync"/>, <see cref="ApplyAgReplicaHealthAsync"/> and
    /// <see cref="ApplyAgDatabaseHealthAsync"/>, so a sweep still reading when its server leaves the set neither claims a group
    /// nor delivers, and leaves no state for a later add of the same server.</summary>
    public int GenerationOf(int serverId) => _generations.TryGetValue(serverId, out var generation) ? generation : 0;

    /// <summary>True when the sweep was started for an earlier generation of this server than the current one
    /// (#4795). No generation given means no sweep to tell apart, which is every caller before this existed.</summary>
    private bool IsStaleSweep(int serverId, int? sweepGeneration) =>
        sweepGeneration.HasValue && sweepGeneration.Value != GenerationOf(serverId);

    /// <summary>
    /// #8302: one daily rollup reported behind its source this pass. First sight fires one Warning under
    /// <see cref="DailyRollupStaleMetric"/> with the rollup, its newest buckets and the fix (the reason text the read
    /// built). A rollup that stays behind repeats only per <c>connection_refire_minutes</c> (#5493). Never re-arms: the
    /// job is not stuck, it has days to refresh that its window has moved past or is about to. Returns whether anything
    /// was sent.
    /// </summary>
    private async Task<bool> ApplyStaleDailyRollupAsync(StuckPolicyJob job, string key, DateTime now, CancellationToken cancellationToken)
    {
        /* #7068 shape: on the first pass of this process, an open fire row for this rollup in the history means it was
           already announced before the restart. Seeding the state from it keeps the restart from writing a second
           first-sight row, and lets the pass where the rollup catches up resolve the row it finds open. */
        if (!_policyJobFirstPassDone && !_staleRollupState.ContainsKey(key))
        {
            await SeedStandingStaleRollupAsync(key, cancellationToken);
        }

        var view = string.IsNullOrEmpty(job.HypertableName) ? "daily rollup" : job.HypertableName;
        var detail = $"TimescaleDB daily rollup {view} (refresh job {key}) is behind its source: {job.Reason}. The refresh policy " +
            "refreshes only the whole buckets inside its window, so a day the window has moved past is never refreshed by the " +
            $"policy on its own; refresh the missed days by hand with CALL refresh_continuous_aggregate('collect.{view}', " +
            "<its newest bucket end>, <its source's newest bucket end>), then check that the refresh job runs on schedule. " +
            "The job itself is not stuck, and the service has not altered it. Until the rollup catches up, every reader of it " +
            "is served answers that stop at its newest bucket.";

        if (_staleRollupState.TryAdd(key, true))
        {
            _lastStaleRollupAlert[key] = now;
            var delivery = await FireAsync(
                StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric,
                job.Reason, "level with its source",
                detail: detail,
                severity: AlertSeverityLevel.Warning,
                shortMessage: $"daily rollup {view} is behind its source",
                numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
                cancellationToken);
            NoteStateSend(DailyRollupStaleMetric, key, delivery);
            return true;
        }

        var decision = DecideStateAlert(_lastStaleRollupAlert, key, DailyRollupStaleMetric, key, now, out var refire);
        if (decision is not (ConnectionAlertDecision.Lost or ConnectionAlertDecision.StillDown))
        {
            return false;
        }

        _lastStaleRollupAlert[key] = now;
        var repeat = await FireAsync(
            StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric,
            job.Reason, "level with its source",
            detail: StateRepeatNote(decision, refire) + detail,
            severity: AlertSeverityLevel.Warning,
            shortMessage: $"daily rollup {view} is still behind its source",
            numericCurrentValue: StateOnlyValue, numericThresholdValue: StateOnlyValue,
            cancellationToken);
        NoteStateSend(DailyRollupStaleMetric, key, repeat);
        return true;
    }

    /// <summary>#8302, the #7068 seed for a stale rollup: the open <see cref="DailyRollupStaleMetric"/> row for this key written
    /// before this process started, if any, becomes the standing state, with its fire time as the last announcement.</summary>
    private async Task SeedStandingStaleRollupAsync(string key, CancellationToken cancellationToken)
    {
        var historyKey = StoreKey(RollupStaleKeyPrefix + key);
        var seedClock = Stopwatch.StartNew();
        try
        {
            var rows = await _historyStore.GetKeyedStandingAsync(
                historyKey, DailyRollupStaleMetric, new[] { DailyRollupRecoveredMetric }, null, _serviceStartUtc);
            if (rows.OpenFor(_ => true, null) is { } standing)
            {
                _staleRollupState[key] = true;
                _lastStaleRollupAlert[key] = standing.FireAtUtc;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; a rollup still behind its source may be announced again after this restart: {Message}",
                DailyRollupStaleMetric, historyKey, seedClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(null, "stale rollup standing seed self-alert", seedClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#8302: the daily refresh jobs whose stale-rollup row has been checked for an episode that ended while no process was watching.</summary>
    private readonly ConcurrentDictionary<string, bool> _staleRollupEndedChecked = new(StringComparer.Ordinal);

    /// <summary>
    /// #8302, the #7076 close for a stale rollup: a daily refresh job that is not behind, that no process tracks, and
    /// whose last <see cref="DailyRollupStaleMetric"/> row is still open in the history (the rollup was refreshed by hand
    /// while the service was down) gets its <see cref="DailyRollupRecoveredMetric"/> row here, once per job per process.
    /// A failed read is logged and counted, and the unchecked jobs are retried on the next pass.
    /// </summary>
    private async Task CloseEndedStaleRollupEpisodesAsync(StorePolicyJobHealth reading, HashSet<string> staleNow, CancellationToken cancellationToken)
    {
        foreach (var job in reading.Jobs)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            if (job.Family != TimescaleSupport.StorePolicyJobFamily.Refresh || staleNow.Contains(key) || _staleRollupEndedChecked.ContainsKey(key))
            {
                continue;
            }

            if (_staleRollupState.ContainsKey(key))
            {
                _staleRollupEndedChecked[key] = true;
                continue;
            }

            var historyKey = StoreKey(RollupStaleKeyPrefix + key);
            bool episodeStillOpen;
            var readClock = Stopwatch.StartNew();
            try
            {
                var rows = await _historyStore.GetKeyedStandingAsync(
                    historyKey, DailyRollupStaleMetric, new[] { DailyRollupRecoveredMetric }, null, _serviceStartUtc);
                _staleRollupEndedChecked[key] = true;
                episodeStillOpen = rows.OpenFor(_ => true, null) is not null;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; an ended incident may stay open until the next pass: {Message}",
                    DailyRollupStaleMetric, historyKey, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(null, "stale rollup ended-episode close self-alert", readClock.ElapsedMilliseconds);
                return;
            }

            if (episodeStillOpen)
            {
                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric, DailyRollupRecoveredMetric,
                    $"TimescaleDB daily rollup (refresh job {key}) is level with its source again"), cancellationToken);
            }
        }
    }

    /// <summary>#8302: every daily rollup reported behind its source on an earlier pass and not on this one has caught
    /// up: its state is dropped and one <see cref="DailyRollupRecoveredMetric"/> row is written under the key its firing used.</summary>
    private async Task ResolveCaughtUpDailyRollupsAsync(HashSet<string> staleNow, CancellationToken cancellationToken)
    {
        foreach (var key in _staleRollupState.Keys.ToList())
        {
            if (staleNow.Contains(key))
            {
                continue;
            }

            _staleRollupState.TryRemove(key, out _);
            _lastStaleRollupAlert.TryRemove(key, out _);
            _stateRetries.Clear(StateRetryKey(DailyRollupStaleMetric, key));
            await RecordResolutionAsync(new AlertResolution(
                StoreKey(RollupStaleKeyPrefix + key), _storeLabel, DailyRollupStaleMetric,
                DailyRollupRecoveredMetric,
                $"TimescaleDB daily rollup (refresh job {key}) is level with its source again"), cancellationToken);
        }
    }

    /// <summary>#12628: what a closing row may say about a job that left the stuck list: a paused or removed one is not running.</summary>
    private static string PolicyJobEndedText(PolicyJobRunReading? job) =>
        job is null ? "is no longer in the store's job list"
        : job.Held ? "is paused, so it is no longer judged as stuck"
        : "is running on schedule again";

    private Task RecordPolicyJobRecoveredAsync(PolicyJobBand band, string key, string outcome, CancellationToken cancellationToken) =>
        RecordResolutionAsync(new AlertResolution(
            StoreKey(band.KeyPrefix + key), _storeLabel, band.Metric,
            band.RecoveredMetric,
            $"TimescaleDB {band.Noun} {key} {outcome}"), cancellationToken);

    /// <summary>
    /// #7076: a job that is healthy but whose last fire row is still open in the alert history ended its episode while
    /// no process watched it (it cleared while the service was down), so no in-memory state exists for the recovery loop
    /// to resolve. Its resolution row is written here, once per job per process, so a later restart cannot seed a new
    /// stuck episode from the old row and skip the auto-re-arm. A job this process tracks is left to the recovery loop.
    /// A failed read is logged and counted, and the unchecked jobs are retried on the next pass.
    /// </summary>
    private async Task CloseEndedPolicyJobEpisodesAsync(
        StorePolicyJobHealth reading, HashSet<string> stillStuck, CancellationToken cancellationToken)
    {
        foreach (var job in reading.Jobs)
        {
            var key = job.JobId.ToString(CultureInfo.InvariantCulture);
            if (stillStuck.Contains(key) || job.Family == TimescaleSupport.StorePolicyJobFamily.Other || _policyJobEndedChecked.Contains(key))
            {
                continue;
            }

            if (_policyJobState.ContainsKey(key))
            {
                _policyJobEndedChecked.Add(key);
                continue;
            }

            var band = PolicyJobBand.For(job.Family);
            var historyKey = StoreKey(band.KeyPrefix + key);
            bool episodeStillOpen;
            var readClock = Stopwatch.StartNew();
            try
            {
                var rows = await _historyStore.GetKeyedStandingAsync(
                    historyKey, band.Metric, new[] { band.RecoveredMetric }, null, _serviceStartUtc);
                _policyJobEndedChecked.Add(key);
                episodeStillOpen = rows.OpenFor(_ => true, null) is not null;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; an ended incident may stay open until the next pass: {Message}", band.Metric, historyKey, readClock.ElapsedMilliseconds, ex.Message);
                /* The policy job store key is never a server, so it counts under the fleet bucket, the way the seed read does. */
                var countKey = int.TryParse(historyKey, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) ? historyKey : null;
                _readFailures?.RecordReadFailure(countKey, "policy job ended-episode close self-alert", readClock.ElapsedMilliseconds);
                return;
            }

            if (episodeStillOpen)
            {
                await RecordPolicyJobRecoveredAsync(band, key, PolicyJobEndedText(job), cancellationToken);
            }
        }
    }

    /// <summary>#12628: the state alerts whose end was looked for in the history this process, by <see cref="StateRetryKey"/>.</summary>
    private readonly ConcurrentDictionary<string, bool> _endedEpisodeChecked = new(StringComparer.Ordinal);

    /// <summary>
    /// #12628: called on a good reading that shows the condition gone. True when a resolution row is owed: this process's
    /// own standing alert, or, on the first such reading for this key, a fire row still open in the history from before the
    /// process started (the condition ended across the restart). A failed history read is logged and retried next pass.
    /// </summary>
    private async Task<bool> EpisodeEndedAsync(
        ConcurrentDictionary<string, bool> active, string key, string metric, string historyKey, CancellationToken cancellationToken)
    {
        var doneKey = StateRetryKey(metric, key);
        if (active.TryRemove(key, out var was) && was)
        {
            _endedEpisodeChecked[doneKey] = true;
            return true;
        }

        if (_endedEpisodeChecked.ContainsKey(doneKey) || !StateAlertResolutionTitles.TryGetValue(metric, out var titles))
        {
            return false;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var rows = await (KeyedFleetMetrics.Contains(metric)
                ? _historyStore.GetKeyedStandingAsync(historyKey, metric, titles, null, _serviceStartUtc)
                : _historyStore.GetStandingAsync(historyKey, metric, titles, null, _serviceStartUtc));
            _endedEpisodeChecked[doneKey] = true;
            return rows.OpenFor(_ => true, null) is not null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; an ended incident may stay open until the next pass: {Message}", metric, historyKey, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(null, "standing incident close self-alert", readClock.ElapsedMilliseconds);
            return false;
        }
    }

    /// <summary>
    /// #7076: a stuck policy job found on this process's first pass is seeded at its last announced step
    /// (<see cref="AlertContext.PolicyJobStep"/>) when the alert history holds an open fire row for its exact key. A job
    /// whose last row was the auto-re-arm page is seeded re-armed, so this pass sends the "re-hung" escalation it was
    /// owed. A job whose last row was the escalation or a repeat, or carries no step, is seeded escalated: no second
    /// auto-re-arm or page, and a repeat only per <c>connection_refire_minutes</c> from the row's time. With no open row
    /// (never announced, or a newer resolution row) or a failed read, nothing is seeded and the job is a new episode.
    /// </summary>
    private async Task SeedStandingPolicyJobAsync(
        PolicyJobBand band, TimescaleSupport.StorePolicyJobFamily family, string key, CancellationToken cancellationToken)
    {
        var historyKey = StoreKey(band.KeyPrefix + key);
        var seedClock = Stopwatch.StartNew();
        try
        {
            var rows = await _historyStore.GetKeyedStandingAsync(
                historyKey, band.Metric, new[] { band.RecoveredMetric }, null, _serviceStartUtc);
            if (rows.OpenFor(_ => true, null) is { } standing)
            {
                /* The step the row announced: a re-arm page that no escalation has followed leaves the job owed its "re-hung" page, which
                   the ReArmed state sends on this pass. A row with no step (written before it existed) is seeded escalated. */
                var step = AlertContextSerializer.TryReadPolicyJobStep(standing.ContextJson);
                _policyJobState[key] = new PolicyJobEpisode(
                    step == AlertContextSerializer.PolicyJobStepReArmed ? PolicyJobHealth.ReArmed : PolicyJobHealth.Escalated, family);
                _lastPolicyJobAlert[key] = standing.FireAtUtc;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; a stuck job may be announced again after this restart: {Message}", band.Metric, historyKey, seedClock.ElapsedMilliseconds, ex.Message);
            /* The policy job store key is never a server, so it counts under the fleet bucket, the way the state alerts' seed does. */
            var countKey = int.TryParse(historyKey, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) ? historyKey : null;
            _readFailures?.RecordReadFailure(countKey, "policy job standing seed self-alert", seedClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#7068: the state alerts whose seed has been decided this process, by <see cref="StateRetryKey"/>.</summary>
    private readonly ConcurrentDictionary<string, bool> _standingSeedDone = new(StringComparer.Ordinal);

    /// <summary>#7068: the history read of each state alert's server and metric, taken once per process start.</summary>
    private readonly ConcurrentDictionary<string, AlertHistoryStanding> _standingReads = new(StringComparer.Ordinal);

    /// <summary>
    /// #7068: the first sweep of this process that finds a state alert's condition standing seeds its "already
    /// announced" stamp from the open fire row in the history (see <see cref="IAlertHistoryStore.GetOpenFireAsync"/>), so
    /// a restart in the middle of a standing condition does not announce it again (the in-memory stamps read every start
    /// as a new entry). Once per alert and grain. The stamp becomes the fire's time, so a repeat follows
    /// <c>connection_refire_minutes</c> as it would without the restart. With severity bands
    /// (<paramref name="ranked"/>) the fired band is seeded too, so a rise still announces and the same band does not.
    /// A grain whose row is another grain's (<paramref name="ownsRow"/> says no) is not seeded. Nothing is seeded when
    /// this process saw the condition clear first (<see cref="SawStateClear"/>: a clear while the service was down writes
    /// no row), when no row is open, or when the read failed (logged, not retried each sweep).
    /// </summary>
    /// <returns>True when the stamp was seeded from an open fire row.</returns>
    private async Task<bool> SeedStandingStateAsync(
        ConcurrentDictionary<string, DateTime> stamps, string stampKey, string grainKey, string historyKey, string metric,
        CancellationToken cancellationToken, bool ranked = false, Func<string?, bool>? ownsRow = null,
        Func<AlertHistoryClear, bool>? ownsClear = null)
    {
        var doneKey = StateRetryKey(metric, stampKey);
        if (!_standingSeedDone.TryAdd(doneKey, true) || !StateAlertResolutionTitles.TryGetValue(metric, out var titles))
        {
            return false;
        }

        var readKey = StateRetryKey(metric, historyKey);
        var seedClock = Stopwatch.StartNew();
        try
        {
            /* The newest open row THIS grain owns: with several grains standing on one server (two AG databases behind) the newest
               row of the metric names only one of them. A clear that names another grain does not close this one. */
            /* One store read per server and metric per process start, shared by every grain of it. */
            if (!_standingReads.TryGetValue(readKey, out var standingRows))
            {
                /* #7076: a store-wide alert keyed by job is found by its exact key; every other alert by its server id. */
                var standingRead = KeyedFleetMetrics.Contains(metric)
                    ? _historyStore.GetKeyedStandingAsync(historyKey, metric, titles, null, _serviceStartUtc)
                    : _historyStore.GetStandingAsync(historyKey, metric, titles, null, _serviceStartUtc);
                standingRows = await standingRead;
                _standingReads[readKey] = standingRows;
            }

            var standing = standingRows.OpenFor(fire => ownsRow is null || ownsRow(fire.ContextJson), ownsClear);
            if (standing is null || !stamps.TryAdd(stampKey, standing.FireAtUtc))
            {
                return false;
            }

            if (ranked)
            {
                _stateSeverityRank[StateRetryKey(metric, grainKey)] =
                    AlertContextSerializer.TryReadSeverity(standing.ContextJson) == AlertSeverityLevel.Critical ? 2 : 1;
            }

            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Kept as empty so the other grains do not read a store that is down again: they announce, as before this seed. */
            _standingReads.TryAdd(readKey, AlertHistoryStanding.Empty);
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; a standing condition may be announced again after this restart: {Message}", metric, historyKey, seedClock.ElapsedMilliseconds, ex.Message);
            /* A server's key keeps its own count; a fleet-level family's store key is not a server, so it counts under the fleet bucket. */
            var countKey = int.TryParse(historyKey, NumberStyles.Integer, CultureInfo.InvariantCulture, out _) ? historyKey : null;
            _readFailures?.RecordReadFailure(countKey, "standing incident seed self-alert", seedClock.ElapsedMilliseconds);
            return false;
        }
    }
}
