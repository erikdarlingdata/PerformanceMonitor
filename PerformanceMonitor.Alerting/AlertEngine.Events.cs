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
    /// One forced plan the engine currently holds active (#2157), with the #3579 observation memory. Mutable: the pass updates it
    /// in place under the per-server evaluation gate.
    /// </summary>
    private sealed class ForcePlanActivePlan
    {
        public ForcePlanActivePlan(ForcePlanFailureInfo lastSeen)
        {
            LastSeen = lastSeen;
        }

        /// <summary>The row most recently returned for this plan — the identity the recovery message is
        /// named from. Refreshed every pass the plan appears.</summary>
        public ForcePlanFailureInfo LastSeen { get; set; }

        /// <summary>When a check last returned this plan (#13785). It stands for the collection of a row without a stamp.</summary>
        public DateTime LastSeenAt { get; set; }

        /// <summary>The first check in a row that did not return this plan (#13785), or null while it is returned.</summary>
        public DateTime? AbsentSince { get; set; }

        /// <summary>The <see cref="ForcePlanFailureInfo.ObservedAtUtc"/> of the row this plan last FIRED on
        /// (#3579), or null when it has not fired since it entered the active set or the adapter supplied no
        /// stamp. Set on fire only — including a muted fire, which stamps it exactly as it stamps the
        /// cooldown — never on a pass that merely saw the plan.</summary>
        public DateTime? LastAlertedObservedAtUtc { get; set; }

        /// <summary>#7086: true once a page went out for this plan (a muted fire counts, as it stamps the cooldown).
        /// A recovery is announced only for a plan somebody was told about.</summary>
        public bool Paged { get; set; }

        /// <summary>#7086: the observation this plan was last held on, so one held row is written per collection.</summary>
        public DateTime? LastHeldObservedAtUtc { get; set; }

        /// <summary>#7086: the newest observation judged for repetition, and the verdict, so a re-read of the same
        /// collection keeps the verdict instead of counting itself as a second failure.</summary>
        public DateTime? LastJudgedObservedAtUtc { get; set; }

        public bool IsRepeat { get; set; }
    }

    private static readonly string[] ForcePlanCollectors = ["query_store"];

    /* What follows the plan's name in its clear. The restart check finds a plan's clear by it. */
    private const string ForcePlanCleared = " no longer failing to force";
    private const string ForcePlanClearedUnread = " resolved - ";

    /* ---------------- anomalous Agent jobs (Lite AlertEngine.cs:557-632) ---------------- */

    private async Task CheckAnomalousJobsAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.LongRunningJobEnabled)                                       /* :558 */
        {
            return;
        }

        int jobMultiplier = Threshold(AlertThresholdKey.LongRunningJobMultiplier, key);
        /* #10165: the absolute limit, 0 off. */
        int jobMaxMinutes = Threshold(AlertThresholdKey.LongRunningJobMaxMinutes, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var jobsResult = await _readAdapter.GetAnomalousJobsAsync(key, jobMultiplier, jobMaxMinutes, ct); /* :562 */
            readClock.Restart();

            /* #1812: a stale latest snapshot is NO evidence, in either direction. Firing on it re-alerts
               a historical run every cooldown forever (the per-run cooldown key deliberately expires each
               pass below); resolving on it fabricates "jobs cleared" out of a collector that merely
               stopped reporting. Leave the active-state flag untouched — when a fresh snapshot returns,
               evaluation resumes and fires or resolves from real evidence. */
            if (!jobsResult.SnapshotIsFresh)
            {
                _logger?.LogDebug("Long-running-job check skipped for {Server}: the latest running_jobs snapshot is stale (no current evidence)", serverName);
                return;
            }

            var anomalousJobs = jobsResult.Jobs;

            /* :564-573 — the per-run cooldown dict grows without bound; drop entries aged past
               the cooldown each pass (scans ALL servers' entries, exactly like Lite). */
            foreach (var staleJobKey in _lastLongRunningJobAlert
                         .Where(kv => now - kv.Value >= alertCooldown)
                         .Select(kv => kv.Key)
                         .ToList())
            {
                _lastLongRunningJobAlert.TryRemove(staleJobKey, out _);
            }

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var jobOccurrences = await ObserveOccurrencesAsync(
                key, AnomalousJobWatermarkMetric, AlertContextBuilders.AnomalousJobIncidents(fingerprintServer, anomalousJobs), now);
            readClock.Restart();
            if (anomalousJobs.Count > 0)
            {
                _activeLongRunningJobAlert[key] = true;                             /* :577 */
                /* The alert is about the jobs that are not muted (#10165, #11170), in rank order. With every job muted it is about all. */
                var judged = anomalousJobs.Select(j => (Job: j, Mute: JudgeMute(LongRunningJobMuteContext(serverName, serverId, j)))).ToList();
                var about = judged.Exists(j => !j.Mute.Muted) ? judged.FindAll(j => !j.Mute.Muted) : judged;
                string RunKey(AnomalousJobInfo job) => $"{key}:{job.JobId}:{job.StartTime:O}";     /* :579 */

                bool IsDue(AnomalousJobInfo job) => CooldownElapsed(_lastLongRunningJobAlert, RunKey(job), now, alertCooldown);

                /* Any run that no alert covered within the cooldown makes an alert due and comes first in it, so a worse job does not hide it. */
                if (!suppressed && about.Exists(j => IsDue(j.Job)))                 /* :581 */
                {
                    var ranked = about.OrderByDescending(j => IsDue(j.Job)).ToList();
                    var (worst, mute) = ranked[0];
                    var jobKey = RunKey(worst);
                    var fireJobs = ranked.Select(j => j.Job).ToList();
                    var currentMinutes = worst.CurrentDurationSeconds / 60;         /* :583 — feeds ShortMessage (the toast body) */
                    _lastLongRunningJobAlert[jobKey] = now;                         /* :587 */

                    var jobContext = AlertContextBuilders.BuildAnomalousJobContext(fingerprintServer, fireJobs, jobOccurrences.Decorate); /* :600 */
                    jobContext = AlertSampleAge.Stamp(jobContext, "running job", AlertSampleAge.Newest(fireJobs.Select(j => j.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(jobContext);                     /* :601 */

                    /* #10165: a job that crossed the absolute limit and not the multiple is stated in minutes against the limit. The ratio
                       reads exactly as before for every other fire, and with the limit off the fire is the one the multiple always gave. */
                    var limitOnly = jobMaxMinutes > 0
                        && worst.CurrentDurationSeconds >= jobMaxMinutes * 60L
                        && !(worst.AvgDurationSeconds >= 60 && worst.PercentOfAverage >= jobMultiplier * 100);
                    var jobHeadline = jobMaxMinutes > 0
                        ? $"{fireJobs.Count} {(fireJobs.Count == 1 ? "job" : "jobs")} exceeding {jobMultiplier}x average or {jobMaxMinutes}m"
                        : $"{fireJobs.Count} {(fireJobs.Count == 1 ? "job" : "jobs")} exceeding {jobMultiplier}x average";
                    var jobThresholdText = jobMaxMinutes > 0 ? $"{jobMultiplier}x historical avg or {jobMaxMinutes}m" : $"{jobMultiplier}x historical avg";

                    /* :603-613. ShortMessage = the toast body of :595. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Long-Running Job",
                        jobHeadline,
                        jobThresholdText,
                        jobContext, detailText,
                        NumericCurrentValue: limitOnly ? worst.CurrentDurationSeconds / 60.0 : (double)(worst.PercentOfAverage ?? 0),
                        NumericThresholdValue: limitOnly ? jobMaxMinutes : jobMultiplier * 100,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: jobContext?.SeverityOverride,
                        ShortMessage: (limitOnly
                            ? (worst.PercentOfAverage.HasValue
                                ? $"{worst.JobName} running {currentMinutes}m (limit {jobMaxMinutes}m, {worst.PercentOfAverage:F0}% of avg)"
                                : $"{worst.JobName} running {currentMinutes}m (limit {jobMaxMinutes}m)")
                            : $"{worst.JobName} at {worst.PercentOfAverage:F0}% of avg ({currentMinutes}m)")
                            + (fireJobs.Count > 1 ? $", and {fireJobs.Count - 1} more slow {(fireJobs.Count == 2 ? "job" : "jobs")}" : "")), ct);

                    /* #4752: the cooldown is per RUN and there is no second marker to put back. The back-dated
                       stamp of a fire nobody received is dropped by the stale-entry pass above once
                       `delay` has gone by, which is when the gate opens for this run again. */
                    AfterFire("Long-Running Job", _lastLongRunningJobAlert, jobKey, now, alertCooldown, delivery);
                    /* The alert has an incident for every job, so each waits as long as the first one. */
                    foreach (var job in fireJobs)
                    {
                        _lastLongRunningJobAlert[RunKey(job)] = _lastLongRunningJobAlert[jobKey];
                    }

                    readClock.Restart();
                }
            }
            else if (_activeLongRunningJobAlert.TryGetValue(key, out var wasJob) ? wasJob : await LongRunningJobOpenAtStartAsync(key, ct)) /* :616 */
            {
                readClock.Restart();
                _activeLongRunningJobAlert[key] = false;
                await ClearOccurrencesAsync(key, AnomalousJobWatermarkMetric);                            /* :618 */
                readClock.Restart();
                await ClearAsync(new AlertResolution(
                    key, serverName, "Long-Running Job",
                    LongRunningJobsClearedTitle,                                /* :622 */
                    $"{serverName}: No jobs exceeding threshold"), suppressed, now, ct);         /* :623 */
            }
            _checkFailures.Succeeded((key, "anomalous jobs"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "anomalous jobs", ex, "Failed to check anomalous jobs for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :630 */
            _readFailures?.RecordReadFailure(key, "anomalous jobs", readClock.ElapsedMilliseconds);
        }
    }

    private const string LongRunningJobsClearedTitle = "Long-Running Jobs Cleared";

    /// <summary>
    /// Whether a restart left a delivered alert open, for the first sweep of this process that finds no slow job. A failed history
    /// read is tried again on the next sweep.
    /// </summary>
    private async Task<bool> LongRunningJobOpenAtStartAsync(string key, CancellationToken ct)
    {
        if (await ReadStandingAsync(key, "Long-Running Job", LongRunningJobsClearedTitle, ct, countMuted: false, onlyReached: true) is not { } standing)
        {
            return false;
        }

        _activeLongRunningJobAlert[key] = false;

        return !EndedBeforeThisSweep(key, "Long-Running Job") && standing.NewestOpen() is not null;
    }

    private static AlertMuteContext LongRunningJobMuteContext(string serverName, int? serverId, AnomalousJobInfo job) /* :585 */
        => new() { ServerName = serverName, ServerId = serverId, MetricName = "Long-Running Job", JobName = job.JobName };

    /* ---------------- failed Agent jobs (Lite AlertEngine.cs:634-717) ---------------- */

    /// <returns>
    /// True when the fetcher returned at least one failure in the lookback window (Lite's #749 tab badge), computed before the
    /// watermark, cooldown and suppression gates. False when the check is disabled, the server is offline or Azure SQL DB, or
    /// the fetch failed.
    /// </returns>
    private async Task<bool> CheckFailedJobsAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, string fingerprintServer,
        DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.FailedJobEnabled || _failedJobsFetcher is null)              /* :639 */
        {
            return false;
        }

        /* #7295: without the saved failed-job watermark this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, FailedJobSeedStep))
        {
            return false;
        }

        int failedJobLookbackMinutes = Threshold(AlertThresholdKey.FailedJobLookbackMinutes, key);
        bool conditionPresent = false;
        try
        {
            /* :649-653 — Lite gates on online + non-Azure-SQL-DB + HasMsdbAccess. The engine
               gates on the snapshot's online + IsAzureSqlDb flags; the msdb-access probe is
               deliberately NOT part of the seam (Phase-5 review F11) — hosts degrade a denied
               msdb read to an empty list inside the fetcher instead. Failures are point-in-time
               events: no "cleared" notification, watermark-dedup only (:634-638). */
            if (!snapshot.IsOnline || snapshot.IsAzureSqlDb)
            {
                return false;
            }

            /* #10162: a run is selected by when it FAILED (its outcome row is written at the end), not by when it started, so a
               run longer than the lookback is still read the moment it fails. The read also covers the cooldown, plus a minute for the
               sweep that lands just after it: a failure that ends while the cooldown is holding the alert must still be in the window
               when the cooldown ends, or a cooldown close to the lookback ages it out unreported. */
            int failedJobReadMinutes = Math.Max(failedJobLookbackMinutes, (int)Math.Ceiling(alertCooldown.TotalMinutes)) + 1;
            var fetchedJobs = await _failedJobsFetcher(key, failedJobReadMinutes, ct); /* :657 */
            var inLookback = fetchedJobs.Where(j => j.FailedWithin(now, failedJobLookbackMinutes)).ToList();
            conditionPresent = inLookback.Count > 0;                                /* :663 — feeds the sweep result */

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var failedJobOccurrences = await ObserveOccurrencesAsync(
                key, FailedJobWatermarkMetric, AlertContextBuilders.FailedJobIncidents(fingerprintServer, fetchedJobs), now);

            /* No ClearOccurrencesAsync counterpart, and that is not an omission: a failed job is an EVENT,
               not a condition that resolves, so this check has no else-branch to clear from. The accumulator's
               staleness horizon is the cleanup path here -- a fingerprint whose gauge stops moving for longer
               than the horizon expires itself, which is exactly the shape an event stream needs. */
            bool hasWatermark = _lastAlertedFailedJob.TryGetValue(key, out var lastReported) /* :666 */
                && !(fetchedJobs.Count > 0 && FailedJobWatermark.IsAhead(lastReported.FailureEnd, fetchedJobs[0].UtcOffsetMinutes, now));

            /* The list is the failures FailedJobWatermark.IsNew calls unreported, newest first (#10162, #14340). With no watermark
               (first run), or with one ahead of the server's clock, it is the whole lookback. */
            var failedJobs = (hasWatermark ? fetchedJobs.Where(j => lastReported.IsNew(j, now)) : inLookback)
                .OrderByDescending(j => j.FailureInstant)
                .ToList();
            /* The window the alert states is the window the list covers: with a watermark the list reaches back the whole read
               (the larger of the lookback and the cooldown, plus the minute for the sweep after it), so the title, the "last Nm" text and
               the Failure Window heading say that. Without one the list is the lookback. */
            int failedJobWindowMinutes = hasWatermark
                ? failedJobReadMinutes
                : failedJobLookbackMinutes;

            if (failedJobs.Count > 0)
            {
                /* The list holds only failures past the watermark, so a non-empty list is the new-failure test (:667). */
                if (!suppressed &&
                    CooldownElapsed(_lastFailedJobAlert, key, now, alertCooldown))  /* :669-670 */
                {
                    var mostRecent = failedJobs[0]; /* newest failure first — :672 */
                    var jobNames = string.Join(", ", failedJobs.Select(j => j.JobName).Distinct().Take(3)); /* :673 */

                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Failed Agent Job", JobName = mostRecent.JobName }; /* :675 */
                    muteCtx.Events = failedJobs.ConvertAll(j => new AlertMuteEvent(JobName: j.JobName)); /* #12626 */
                    var mute = JudgeMute(muteCtx);                          /* :676 */
                    FailedJobWatermark? priorWatermark = hasWatermark ? lastReported : null;   /* #4752: what a fire nobody received puts back in memory */
                    _lastFailedJobAlert[key] = now;                                 /* :677 */
                    var newWatermark = FailedJobWatermark.After(priorWatermark, fetchedJobs, now);
                    _lastAlertedFailedJob[key] = newWatermark;                      /* :678 */

                    var failedJobContext = AlertContextBuilders.BuildFailedJobContext(
                        fingerprintServer, failedJobs, failedJobOccurrences.Decorate,
                        windowEndUtc: now, lookbackMinutes: failedJobWindowMinutes); /* :695 */
                    var detailText = AlertContextBuilders.ContextToDetailText(failedJobContext);               /* :696 */

                    /* :698-708. ShortMessage = the toast body of :690. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Failed Agent Job",
                        $"{failedJobs.Count} job {(failedJobs.Count == 1 ? "failure" : "failures")} in last {failedJobWindowMinutes}m: {jobNames}",
                        $"last {failedJobWindowMinutes}m",
                        failedJobContext, detailText,
                        NumericCurrentValue: failedJobs.Count,
                        NumericThresholdValue: 0,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: failedJobContext?.SeverityOverride,
                        ShortMessage: $"{failedJobs.Count} job {(failedJobs.Count == 1 ? "failure" : "failures")}: {jobNames}"), ct);
                    AfterFire("Failed Agent Job", _lastFailedJobAlert, key, now, alertCooldown, delivery);

                    /* #4752: the in-memory watermark moved past the listed failures BEFORE the fire; the saved one
                       moves only AFTER it, and not at all when every channel failed. A fire nobody received
                       puts the in-memory entry back to the value the operator was last told about, or removes
                       it when there was none, so the retry sweep still sees a failure above it. The saved row
                       never received the new value, so there is nothing to put back there: it still holds the
                       prior value, or none, and a restart inside the retry delay reads the failure as not yet
                       announced instead of losing it. The gate is the failed delivery alone, not the mute: a
                       muted fire attempts no channel, is not "every channel failed", and saves as it always did.
                       The trade is that this family is at-least-once: a crash after a send and before this save
                       can send the same failure again after the restart, where saving first lost a failure no
                       channel had received. */
                    if (EveryChannelFailed(delivery))
                    {
                        if (priorWatermark is { } prior)
                        {
                            _lastAlertedFailedJob[key] = prior;
                        }
                        else
                        {
                            _lastAlertedFailedJob.TryRemove(key, out _);
                        }
                    }
                    else
                    {
                        /* :679-682 — persist the watermark on-change only (#1145 parity). */
                        await _stateStore.SaveFailedJobWatermarkAsync(key, newWatermark);
                    }
                }
            }
            else if (hasWatermark && lastReported.PastReportedDates(fetchedJobs, now) is var moved && moved != lastReported)
            {
                _lastAlertedFailedJob[key] = moved;
                await _stateStore.SaveFailedJobWatermarkAsync(key, moved);
            }
            _checkFailures.Succeeded((key, "failed jobs"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter, and the only counted-looking site that is
               deliberately not counted. Nothing reachable in this try is a STORE read. The fetcher reads
               the MONITORED SERVER's msdb over its own connection and timeout - the same population
               DarlingWorker.FetchFailedJobsAsync is exempted for, and counting it here while exempting it
               there would put a target-side outage into a number an operator reads as store contention.
               The one store operation in the block is SaveFailedJobWatermarkAsync, a WRITE, and both
               implementations swallow it (PgAlertStateStore and DuckDbAlertHistoryStore each log "Could
               not persist failed-job watermark" without rethrowing), so it cannot reach this catch at
               all. The write sitting inside this try where the blocking, deadlock and database-state
               checks keep theirs outside is a real asymmetry and an inert one. */
            LogCheckFailure(key, "failed jobs", ex, "Failed to check failed jobs for {Server}: {Message}", serverName, ex.Message); /* :715 */
        }

        return conditionPresent;
    }

    /* ---------------- database state (offline / unhealthy) ---------------- */

    /// <summary>
    /// Fires when a monitored database's state deviates from its expected one: the auto-seeded first observation or the operator's
    /// per-database override (a log-shipping secondary baselines at STANDBY, "ignore" opts out). The store computes the set, this
    /// method owns fire, cooldown, resolution and mutes. <see cref="IAlertEngineSettings.ExcludedDatabases"/> is honoured.
    /// A null read is no verdict, and the read has no freshness limit.
    /// </summary>
    private async Task CheckDatabaseStateAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.DatabaseStateEnabled)
        {
            return;
        }

        List<DatabaseStateInfo>? deviations;
        var readClock = Stopwatch.StartNew();
        try
        {
            deviations = await _readAdapter.GetDatabaseStatesAsync(key, ct);
            _checkFailures.Succeeded((key, "database state"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Log-and-skip, like the other collected reads: never resolve an active database on a
               failed fetch (that would fabricate a recovery), and never fire on absent evidence. */
            LogCheckFailure(key, "database state", ex, "Failed to check database state for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "database state", readClock.ElapsedMilliseconds);
            return;
        }

        if (deviations is null)
        {
            /* No verdict this pass (see IAlertReadAdapter.GetDatabaseStatesAsync): fire nothing, resolve nothing. */
            return;
        }

        var excluded = _settings.ExcludedDatabases;

        /* The store already filtered to deviations (current != expected, not ignored); here we only
           drop databases on the shared excluded list, for parity with the other database-scoped alerts.
           Per-database keys (this dict and the active set below) are ORDINAL — case-sensitive — to match
           the stores' case-sensitive expected-state joins, so a database can't key differently here than
           it does in the baseline table. The excluded-databases list stays case-insensitive, matching the
           other alerts' treatment of that user-facing list. */
        var current = new Dictionary<string, DatabaseStateInfo>(StringComparer.Ordinal);
        foreach (var db in deviations)
        {
            if (string.IsNullOrWhiteSpace(db.StateDesc) || string.IsNullOrWhiteSpace(db.DatabaseName))
            {
                continue;
            }

            if (excluded.Count > 0 && PerformanceMonitor.Common.DatabaseNamePattern.MatchesAny(excluded, db.DatabaseName))
            {
                continue;
            }

            current[db.DatabaseName] = db;
        }

        /* Inner set is only touched under this server's evaluation gate (see class remarks), so a
           plain HashSet is safe; the outer dictionary is concurrent across servers. */
        var active = _activeDatabaseStateAlerts.GetOrAdd(key, _ => new HashSet<string>(StringComparer.Ordinal));
        await SeedOpenDatabaseStatesAsync(key, active, ct);

        foreach (var (dbName, db) in current)
        {
            active.Add(dbName);
            /* Keyed per database AND per STATE (#2166). It used to be per database, which was survivable when
               every deviation re-fired every cooldown: a transition suppressed by the previous state's
               cooldown re-announced on the next tick anyway. Now that a chosen state goes quiet
               indefinitely, that suppression would be permanent for the length of a cooldown window — so a
               database going OFFLINE and then SUSPECT inside one window could have its SUSPECT transition
               swallowed, which is precisely the integrity case this alert must never go quiet about. Each
               state now rate-limits itself and cannot borrow another's clock. */
            var cooldownKey = (Server: key, Database: dbName, State: db.StateDesc);
            /* #2166: for the states an operator usually CHOSE (a parked OFFLINE, a secondary flickering
               RESTORING), repetition is noise — alert on the transition and stay quiet until the state
               changes. Compared against the PERSISTED last-alerted state, so a service restart cannot
               re-announce every parked database. The integrity states skip this entirely: nobody parks a
               database in SUSPECT, so their repetition is the signal and the cooldown still governs.

               A host that does not persist the memory (Lite today) reports empty here, every deviation
               reads as new, and behavior is exactly as it was before this change. */
            var alreadyAnnounced =
                DatabaseStateTokens.RepeatsAreNoise(db.StateDesc)
                && string.Equals(db.LastAlertedState, db.StateDesc, StringComparison.OrdinalIgnoreCase);

            if (!suppressed && !alreadyAnnounced && CooldownElapsed(_lastDatabaseStateAlert, cooldownKey, now, alertCooldown))
            {
                var severity = DatabaseStateTokens.SeverityFor(db.StateDesc);
                var stateText = DatabaseStateTokens.Humanize(db.StateDesc);
                /* An empty expected state means this database was first observed in a critical state and
                   has no accepted baseline yet (see IAlertReadAdapter.GetDatabaseStatesAsync) — surface it
                   as a first-observation alert rather than "expected UNKNOWN". */
                bool pending = string.IsNullOrEmpty(db.ExpectedState);
                var expectedText = pending ? "(no baseline yet)" : DatabaseStateTokens.Humanize(db.ExpectedState);
                var muteCtx = new AlertMuteContext
                {
                    ServerName = serverName,
                    ServerId = serverId,
                    MetricName = DatabaseStateTokens.MetricName,
                    DatabaseName = dbName
                };
                var mute = JudgeMute(muteCtx);
                _lastDatabaseStateAlert[cooldownKey] = now; /* stamped even when muted, like the others */

                var shortMessage = pending
                    ? $"{dbName} first observed {stateText} (no baseline yet)"
                    : $"{dbName} changed to {stateText} (expected {expectedText})";

                /* #2109: the same facts as discrete fields — this alert fired with Context: null, which
                   left the database name reachable only by parsing the title. These three fields are the
                   canonical copy and the detail text is their flattening, as at every other engine fire
                   site, so no channel receives the same fact under two labels. The no-baseline case needs
                   no field of its own: expectedText above IS "(no baseline yet)" whenever pending, and
                   ShortMessage says it too. */
                var stateContext = new AlertContext();
                stateContext.Details.Add(new AlertDetailItem
                {
                    Heading = dbName,
                    Fields = new()
                    {
                        ("Database", dbName),
                        ("Current State", stateText),
                        ("Expected State", expectedText)
                    }
                });

                AlertContextBuilders.KeyBySubject(stateContext, fingerprintServer, DatabaseStateTokens.MetricName, dbName);
                /* #13544: one incident per database, whatever its state, so the notification cooldown holds a second state
                   back. A change from the announced state skips it. cooldownKey still limits each state. */
                var announcedState = _announcedDatabaseState.TryGetValue((key, dbName), out var announced) ? announced : db.LastAlertedState;
                stateContext.EscalationBypassesCooldown = !string.IsNullOrEmpty(announcedState)
                    && !string.Equals(announcedState, db.StateDesc, StringComparison.OrdinalIgnoreCase);
                AlertSampleAge.Stamp(stateContext, "database state", db.NewestSampleUtc, now);
                var detailText = AlertContextBuilders.ContextToDetailText(stateContext);

                var delivery = await FireAsync(new AlertOutcome(
                    key, serverName, DatabaseStateTokens.MetricName,
                    $"{dbName}: {stateText}",
                    expectedText,
                    Context: stateContext, DetailText: detailText,
                    /* #7646: an explicit 0 for both, as the other state alerts pass (#1881). A null here let
                       AlertValueParser read the first digit out of "{dbName}: {stateText}", so a database named
                       Sales2024 stored 2024 as its current value. 0 is the state-only sentinel. */
                    NumericCurrentValue: 0, NumericThresholdValue: 0,
                    Muted: mute.Muted, Hold: mute.Hold, Severity: severity,
                    ShortMessage: shortMessage)
                {
                    Subject = dbName,
                }, ct);
                AfterFire(DatabaseStateTokens.MetricName, _lastDatabaseStateAlert, cooldownKey, now, alertCooldown, delivery);

                /* Stamped AFTER delivery so a fire whose every channel failed (#4752) is retried after the
                   backoff rather than silenced: it is not stamped, so the retry reads an edge-triggered state
                   as not yet announced. Written for every state rather than only the edge-triggered ones, so
                   that reclassifying a state later has correct history to work from.

                   NOT stamped when MUTED, which is the one place this memory and the cooldown beside it must
                   disagree. The cooldown is rate limiting and applies whether or not anyone was told; this
                   memory means "the operator has been told about this state", and under a mute they have not.
                   Stamping it anyway made a mute permanent: the four edge-triggered states gate all future
                   firing on this value, so muting a parked database, then REMOVING the mute, left
                   LastAlertedState equal to the current state forever and the alert never returned — the
                   operator's mute silently became irreversible for as long as the state held. Skipping the
                   stamp costs a repeat inside the mute (invisible by definition, and exactly the pre-#2166
                   cooldown behavior) and keeps unmuting meaningful. */
                /* #13544: nor when the notification cooldown held the send, because nobody was told. */
                if (!mute.Silenced && !FailedSendBackoff.EveryChannelFailed(delivery) && !FailedSendBackoff.HeldByCooldown(delivery))
                {
                    _announcedDatabaseState[(key, dbName)] = db.StateDesc;
                    await _stateStore.SaveDatabaseStateAlertedAsync(key, dbName, db.StateDesc);
                }
            }
        }

        /* Databases that were alerting but no longer deviate (state returned to expected, or the
           operator re-baselined / set the override to match) — announce a per-database recovery and
           drop their cooldown. Guarded by the master enable (we're past the early return), matching
           the other families' "only announce recovery while still enabled". */
        if (active.Count > 0)
        {
            var recovered = active.Where(d => !current.ContainsKey(d)).ToList();

            /* Every recovered database's clocks are dropped in ONE pass over the cooldown map, not one pass
               each (#2166). The key is per-state, so a single removal per database would leave its other
               states' stamps behind to rate-limit a future episode against a cooldown that started before the
               recovery — but the map holds every server's entries, so scanning it per database made the sweep
               O(recovered x everything tracked) where the old string key was an O(1) remove. Hoisting it back
               to one scan keeps the correctness and drops a factor. Matching on two tuple parts rather than a
               string prefix is what keeps a database named 'Foo|Bar' from being swept when 'Foo' recovers. */
            if (recovered.Count > 0)
            {
                /* ORDINAL, like `current` and `active` above and for the same reason: per-database keys here
                   must be case-SENSITIVE to match the stores' case-sensitive expected-state joins. A
                   case-insensitive set would let recovering `Foo` clear `foo`'s per-state stamps on a
                   case-sensitive collation where both exist — resetting the only quiet mechanism an integrity
                   state has, which is the same collision class the tuple key just removed for '|'. */
                var recoveredSet = new HashSet<string>(recovered, StringComparer.Ordinal);
                foreach (var stamped in _lastDatabaseStateAlert.Keys)
                {
                    if (string.Equals(stamped.Server, key, StringComparison.Ordinal)
                        && recoveredSet.Contains(stamped.Database))
                    {
                        _lastDatabaseStateAlert.TryRemove(stamped, out _);
                    }
                }
            }

            foreach (var dbName in recovered)
            {
                active.Remove(dbName);
                _announcedDatabaseState.TryRemove((key, dbName), out _);

                /* #2166 falling edge: forget the announced state as well as the in-memory cooldown, or the
                   edge only ever triggers once per database. Cleared even when suppressed — suppression
                   governs whether operators are TOLD about a transition, never whether the engine keeps
                   accurate state, and leaving a stale memory behind would swallow the next real episode. */
                await _stateStore.ClearDatabaseStateAlertedAsync(key, dbName);

                await ClearAsync(new AlertResolution(
                    key, serverName, DatabaseStateTokens.MetricName,
                    DatabaseStateResolvedTitle,
                    $"{serverName}: {dbName} back to expected state",
                    Subject: dbName), suppressed, now, ct);
            }
        }
    }

    private const string DatabaseStateResolvedTitle = "Database State Resolved";

    private readonly ConcurrentDictionary<string, bool> _databaseStatesSeeded = new();

    /// <summary>
    /// Takes over the databases whose alert a restart left open, once per server, so that their recovery is announced. A failed
    /// history read is tried again on the next sweep.
    /// </summary>
    private async Task SeedOpenDatabaseStatesAsync(string key, HashSet<string> active, CancellationToken ct)
    {
        if (_databaseStatesSeeded.ContainsKey(key)
            || await ReadStandingAsync(key, DatabaseStateTokens.MetricName, DatabaseStateResolvedTitle, ct, countMuted: false, onlyReached: true) is not { } standing)
        {
            return;
        }

        _databaseStatesSeeded[key] = true;
        _owedClears.TryGetValue(key, out var owed);
        foreach (var dbName in standing.Fires.Select(f => AlertResolutionRecords.ReadFiredSubject(f.ContextJson)).Distinct(StringComparer.Ordinal))
        {
            /* An alert that ended while the server was silenced has no clear row from before the start. */
            if (dbName is null
                || _clearedSinceStart.ContainsKey((key, DatabaseStateTokens.MetricName, dbName))
                || (owed?.Any(o => o.MetricName == DatabaseStateTokens.MetricName && o.Subject == dbName) ?? false))
            {
                continue;
            }

            if (standing.OpenFor(
                fire => AlertResolutionRecords.ReadFiredSubject(fire.ContextJson) == dbName,
                clear => AlertResolutionRecords.ReadResolvesSubject(clear.ContextJson) is not { } subject || subject == dbName) is not null)
            {
                active.Add(dbName);
            }
        }
    }

    /// <summary>The metric name of the Instance Restarted alert (#8884). A webhook automation key like every metric name.</summary>
    public const string InstanceRestartedMetric = "Instance Restarted";

    /// <summary>The metric name of the Memory Dumps alert (#8884).</summary>
    public const string MemoryDumpsMetric = "Memory Dumps";

    /// <summary>How old, in minutes, the collectors' persisted change may be and still fire (#8884). A restart or a dump the store recorded longer ago than this is
    /// history, so turning an alert on later, or starting the host, never announces an old event.</summary>
    public const int InstanceEventFreshMinutes = 15;

    /// <summary>Dumps created inside <see cref="MemoryDumpBurstMinutes"/> that make the Memory Dumps alert Critical (#8884).</summary>
    public const int MemoryDumpBurstCount = 3;

    /// <summary>The window, in minutes, the collector counts recent dumps in (#8884). It is <c>InstanceEvents.RecentWindowMinutes</c> in the collector project, which this
    /// project does not reference, so a test holds the two equal.</summary>
    public const int MemoryDumpBurstMinutes = 10;

    /// <summary>The edge-trigger watermark row that remembers the newest start time the Instance Restarted alert fired for (#8884), so a host restart does not repeat it.</summary>
    public const string InstanceRestartedFiredMetric = "Instance Restarted fired start";

    /// <summary>The edge-trigger watermark row that remembers the newest dump time the Memory Dumps alert fired for (#8884).</summary>
    public const string MemoryDumpsFiredMetric = "Memory Dumps fired newest";

    internal static int InstanceEventMark(DateTime instant) => (int)Math.Floor((instant - InstanceEventMarkBase).TotalSeconds);

    /// <summary>Per-server memory of what the instance-event checks fired for (#8884), as <see cref="InstanceEventMark"/> values.</summary>
    private sealed class InstanceEventFired
    {
        public bool Seeded;
        public int? RestartMark;
        public int? DumpMark;
    }

    /// <summary>
    /// The Instance Restarted and Memory Dumps alerts (#8884), from events in <c>collector_state</c>: a start time that moved later
    /// with the name unchanged is a restart, and <c>cpu_utilization</c> keeps the dump stamp. Fires only for a record no older than
    /// <see cref="InstanceEventFreshMinutes"/> (a late switch-on fires no old event), once per new start or dump time (mark saved
    /// through <see cref="IAlertStateStore"/>), never on a failover, rename or first observation.
    /// A send that reaches no channel leaves the mark alone and is retried while the record is fresh (<see cref="AfterFire"/>).
    /// Azure SQL Database is skipped. A failed read logs and skips the pass.
    /// </summary>
    private async Task CheckInstanceEventsAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        bool restartOn = _settings.InstanceRestartedEnabled;
        bool dumpsOn = _settings.MemoryDumpsEnabled;
        if ((!restartOn && !dumpsOn) || snapshot.IsAzureSqlDb)
        {
            return;
        }

        InstanceEventInfo info;
        var readClock = Stopwatch.StartNew();
        try
        {
            info = await _readAdapter.GetInstanceEventsAsync(key, ct);
            _checkFailures.Succeeded((key, "instance events"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "instance events", ex, "Failed to check instance restart and memory dumps for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "instance events", readClock.ElapsedMilliseconds);
            return;
        }

        var now = _utcNow();
        var fresh = TimeSpan.FromMinutes(InstanceEventFreshMinutes);
        var restartDue = restartOn && !suppressed && info.Restart is { } r0 && now - r0.ObservedAtUtc <= fresh;
        var dumpsDue = dumpsOn && !suppressed && info.MemoryDumps is { } d0 && now - d0.ObservedAtUtc <= fresh;
        if (!restartDue && !dumpsDue)
        {
            return;
        }

        /* What fired is read only when a fresh record is in hand, which is rare: an ordinary sweep reads the record and nothing else. */
        var fired = _instanceEventFired.GetOrAdd(key, _ => new InstanceEventFired());
        if (!fired.Seeded)
        {
            var seedClock = Stopwatch.StartNew();
            try
            {
                fired.RestartMark = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, InstanceRestartedFiredMetric);
                seedClock.Restart();
                fired.DumpMark = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, MemoryDumpsFiredMetric);
                fired.Seeded = true;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                LogCheckFailure(key, "instance events seed", ex, "Failed to read what the restart and memory dump alerts fired for {Server} after {ElapsedMs} ms: {Message}", serverName, seedClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "instance events seed", seedClock.ElapsedMilliseconds);
                return;
            }
        }

        if (restartDue
            && info.Restart is { } restart)
        {
            var mark = InstanceEventMark(restart.NewStartTime);
            if ((fired.RestartMark is not { } lastMark || mark > lastMark)
                && InstanceEventRetryDue((key, InstanceRestartedMetric, mark), now, alertCooldown))
            {
                var delivery = await FireInstanceRestartedAsync(key, serverName, serverId, restart, now, ct);
                if (!AfterFire(InstanceRestartedMetric, _instanceEventRetries, (key, InstanceRestartedMetric, mark), now, alertCooldown, delivery, retryHeld: true))
                {
                    fired.RestartMark = mark;
                    await SaveInstanceEventMarkAsync(key, InstanceRestartedFiredMetric, mark, ct);
                }
            }
        }

        if (dumpsDue
            && info.MemoryDumps is { } dumps)
        {
            var mark = InstanceEventMark(dumps.NewestDumpUtc);
            if ((fired.DumpMark is not { } lastMark || mark > lastMark)
                && InstanceEventRetryDue((key, MemoryDumpsMetric, mark), now, alertCooldown))
            {
                var delivery = await FireMemoryDumpsAsync(key, serverName, serverId, dumps, now, ct);
                if (!AfterFire(MemoryDumpsMetric, _instanceEventRetries, (key, MemoryDumpsMetric, mark), now, alertCooldown, delivery, retryHeld: true))
                {
                    fired.DumpMark = mark;
                    await SaveInstanceEventMarkAsync(key, MemoryDumpsFiredMetric, mark, ct);
                }
            }
        }
    }

    /// <summary>Whether this event's retry clock is open. The clock belongs to one event, so a newer one is tried at once.</summary>
    private bool InstanceEventRetryDue((string ServerKey, string Metric, int Mark) id, DateTime now, TimeSpan alertCooldown)
    {
        foreach (var other in _instanceEventRetries.Keys.Where(k => k.ServerKey == id.ServerKey && k.Metric == id.Metric && k.Mark != id.Mark))
        {
            _instanceEventRetries.TryRemove(other, out _);
        }

        return CooldownElapsed(_instanceEventRetries, id, now, alertCooldown);
    }

    /// <summary>Saves what an instance-event alert fired for. A failed save is logged and does not undo the alert: the in-memory mark still stops a repeat in this process,
    /// and a host restart inside the window is the only way the alert can then repeat.</summary>
    private async Task<bool> SaveInstanceEventMarkAsync(string key, string metric, int mark, CancellationToken ct)
    {
        try
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, metric, mark);
            return true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Could not save what the {Metric} alert fired for on {ServerKey}: {Message}", metric, key, ex.Message);
            return false;
        }
    }

    private async Task<AlertDelivery?> FireInstanceRestartedAsync(
        string key, string serverName, int? serverId, InstanceRestartInfo restart, DateTime now, CancellationToken ct)
    {
        const string format = "yyyy-MM-dd HH:mm:ss";
        /* #12098: a PostgreSQL restart seen against a sample written before the start time was recorded has no previous start to show. */
        string? oldStart = restart.PreviousStartTime?.ToString(format, CultureInfo.InvariantCulture);
        string newStart = restart.NewStartTime.ToString(format, CultureInfo.InvariantCulture);
        var context = new AlertContext { SeverityOverride = AlertSeverityLevel.Warning };
        context.Details.Add(new AlertDetailItem
        {
            Heading = "Instance restarted",
            Fields = new()
            {
                ("Previous Start Time", oldStart is null ? "not recorded" : oldStart + " (server clock)"),
                ("New Start Time", newStart + " (server clock)"),
            }
        });
        AlertSampleAge.Stamp(context, "instance identity", restart.ObservedAtUtc, now);
        var mute = JudgeMute(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = InstanceRestartedMetric });
        return await FireAsync(new AlertOutcome(
            key, serverName, InstanceRestartedMetric,
            oldStart is null ? $"Restarted at {newStart}, server clock" : $"Restarted at {newStart} (was up since {oldStart}), server clock",
            "Start time later than the last collection",
            context, AlertContextBuilders.ContextToDetailText(context),
            /* #9583: a state, not a measurement. Null here sent "Restarted at 2026-..." to the text scan, which stored 2026. */
            NumericCurrentValue: 0, NumericThresholdValue: 0,
            Muted: mute.Muted, Severity: AlertSeverityLevel.Warning,
            ShortMessage: oldStart is null
                ? $"Instance restarted at {newStart} (server clock)"
                : $"Instance restarted at {newStart} (server clock), was up since {oldStart}",
            Hold: mute.Hold), ct);
    }

    private async Task<AlertDelivery?> FireMemoryDumpsAsync(
        string key, string serverName, int? serverId, MemoryDumpInfo dumps, DateTime now, CancellationToken ct)
    {
        const string format = "yyyy-MM-dd HH:mm:ss";
        var severity = dumps.RecentCount >= MemoryDumpBurstCount ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
        string newest = dumps.NewestDumpUtc.ToString(format, CultureInfo.InvariantCulture) + " UTC";
        string total = dumps.TotalCount.ToString(CultureInfo.InvariantCulture);
        string recent = dumps.RecentCount.ToString(CultureInfo.InvariantCulture);
        var context = new AlertContext { SeverityOverride = severity };
        context.Details.Add(new AlertDetailItem
        {
            Heading = "Memory dumps",
            Fields = new()
            {
                ("Dump Count", total),
                ("Newest Dump Time", newest),
                ("Dumps In The Last 10 Minutes", recent),
            }
        });
        AlertSampleAge.Stamp(context, "memory dump record", dumps.ObservedAtUtc, now);
        var mute = JudgeMute(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = MemoryDumpsMetric });
        return await FireAsync(new AlertOutcome(
            key, serverName, MemoryDumpsMetric,
            $"{total} dumps, newest {newest}, {recent} in the last {MemoryDumpBurstMinutes} minutes",
            $"{MemoryDumpBurstCount} dumps in {MemoryDumpBurstMinutes} minutes is Critical",
            context, AlertContextBuilders.ContextToDetailText(context),
            NumericCurrentValue: dumps.RecentCount, NumericThresholdValue: MemoryDumpBurstCount,
            Muted: mute.Muted, Severity: severity,
            ShortMessage: $"New memory dump, {total} in total, newest {newest}, {recent} in the last {MemoryDumpBurstMinutes} minutes",
            Hold: mute.Hold), ct);
    }

    /// <summary>The metric name of the Severe Error alert (#8890). A webhook automation key like every metric name.</summary>
    public const string SevereErrorMetric = "Severe Error";

    /// <summary>How far back, in minutes, each pass reads the errors the system_health and default trace collectors STORED (#8890). Each runs every few
    /// minutes by default, so this covers several of their runs and a late one. An error stored longer ago than this is history: turning the alert on later, or starting
    /// the host, never announces an old error.</summary>
    public const int SevereErrorLookbackMinutes = 30;

    /// <summary>The most databases one message lists in its detail (#8890). The rest are named as a count; the count line still counts every error.</summary>
    public const int SevereErrorDetailDatabases = 10;

    /// <summary>The edge-trigger watermark row that remembers the newest collection time of the system_health errors the Severe Error alert judged (#8890), so
    /// a host restart does not repeat an error. The value is an <see cref="InstanceEventMark"/>.</summary>
    public const string SevereErrorFiredMetric = "Severe Error fired newest";

    /// <summary>The same watermark row for the default trace's errors (#14009).</summary>
    public const string SevereErrorTraceFiredMetric = "Severe Error fired newest trace";

    /// <summary>The sources of the Severe Error alert, each with its own watermark row (#14009). The two collectors store at different times, so one shared
    /// mark would pass over an error of one source stored just before a judged error of the other.</summary>
    private static readonly (SevereErrorSources Source, string FiredMetric)[] SevereErrorWatermarks =
    [
        (SevereErrorSources.SystemHealth, SevereErrorFiredMetric),
        (SevereErrorSources.DefaultTrace, SevereErrorTraceFiredMetric),
    ];

    /// <summary>Per server and source, the newest collection time the Severe Error check judged (#8890), as an <see cref="InstanceEventMark"/>.</summary>
    private sealed class SevereErrorFired
    {
        public bool Seeded;
        public int? Mark;

        /// <summary>#10179: per error number, the mark just below the collection time of a group whose every channel failed. The group stays held and the retry
        /// sends it. The saved mark never goes above the lowest of these, so a host restart before the retry reads the errors again.</summary>
        public readonly Dictionary<int, int> UnsentFloor = new();

        /// <summary>The value last written to (or read from) the state store, so a pass saves only when the value to save changed.</summary>
        public int? Saved;

        /// <summary>Per error number, the newest collection time already sent, kept while the saved mark is below it because another number is held.
        /// It has its own watermark row, so a host restart does not send that number again.</summary>
        public readonly Dictionary<int, (int Mark, bool Saved)> Sent = new();
    }

    /// <summary>The watermark row of <see cref="SevereErrorFired.Sent"/> for one error number.</summary>
    private static string SevereErrorNumberMetric(string firedMetric, int number) =>
        firedMetric + " " + number.ToString(CultureInfo.InvariantCulture);

    /// <summary>#10179: per source, saves <c>min(Mark, floors)</c> when it differs from what the store holds. Called at the end of every pass, so a floor that appears or
    /// clears with no new error is saved too, and a quiet pass writes nothing. A failed save leaves <see cref="SevereErrorFired.Saved"/> alone, so the next pass retries.</summary>
    private async Task SaveSevereErrorMarksIfChangedAsync(string key, CancellationToken ct)
    {
        foreach (var (source, firedMetric) in SevereErrorWatermarks)
        {
            if (!_severeErrorFired.TryGetValue((key, source), out var fired) || fired.Mark is not { } mark)
            {
                continue;
            }

            var save = fired.UnsentFloor.Count > 0 ? Math.Min(mark, fired.UnsentFloor.Values.Min()) : mark;
            if (fired.Saved != save && await SaveInstanceEventMarkAsync(key, firedMetric, save, ct))
            {
                fired.Saved = save;
            }

            foreach (var (number, sent) in fired.Sent.ToList())
            {
                if (fired.Saved >= sent.Mark)
                {
                    fired.Sent.Remove(number);
                }
                else if (!sent.Saved && await SaveInstanceEventMarkAsync(key, SevereErrorNumberMetric(firedMetric, number), sent.Mark, ct))
                {
                    fired.Sent[number] = (sent.Mark, true);
                }
            }
        }
    }

    /// <summary>Holds a number's errors for a later pass, and keeps each source's saved mark below its own errors among them (#10179, #14009).</summary>
    private void HoldSevereErrors(string key, int number, List<SevereErrorEventInfo> group)
    {
        _heldSevereErrors[(key, number)] = group;
        ClearSevereErrorFloors(key, number);
        foreach (var ofSource in group.GroupBy(e => e.Source))
        {
            _severeErrorFired[(key, ofSource.Key)].UnsentFloor[number] = ofSource.Min(e => InstanceEventMark(e.CollectedAtUtc)) - 1;
        }
    }

    private void ClearSevereErrorFloors(string key, int number)
    {
        foreach (var (source, _) in SevereErrorWatermarks)
        {
            if (_severeErrorFired.TryGetValue((key, source), out var fired))
            {
                fired.UnsentFloor.Remove(number);
            }
        }
    }

    /// <summary>
    /// The Severe Error alert (#8890), off by default: the severity 20 or higher errors (including 823 and 824) system_health stored,
    /// and the severity 19 errors the default trace stored (#14009).
    /// <list type="bullet">
    /// <item>Each pass keeps errors from the last <see cref="SevereErrorLookbackMinutes"/> stored after the newest collection
    /// already judged from the same source, the mark saved through <see cref="IAlertStateStore"/> so a restart does not repeat one.</item>
    /// <item>New errors group into one message per error number, whatever their source. A number in cooldown is held in memory and goes out with the
    /// next one or when the cooldown ends.</item>
    /// <item>823, 824 and severity 22 or higher are Critical, the rest Warning.</item>
    /// <item>A send reaching no channel is retried (#10179, <see cref="AfterFire"/>), and each saved mark stays below held errors
    /// until one lands. A switched-off alert or suppressed server drops held errors and saves the marks, so they never go out late.</item>
    /// </list>
    /// No resolution. Azure SQL Database is skipped. A failed read is logged and skips only its own source.
    /// </summary>
    private async Task CheckSevereErrorsAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.SevereErrorEnabled || suppressed || snapshot.IsAzureSqlDb)
        {
            /* #10179: errors held for a cooldown or a failed send do not wait out a switched-off alert. They would go out, however old, on the first pass
               after it is turned on again. Dropped, and with them the floor that kept the saved mark below them. */
            foreach (var heldKey in _heldSevereErrors.Keys.Where(k => k.ServerKey == key).ToList())
            {
                _heldSevereErrors.TryRemove(heldKey, out _);
            }

            foreach (var (source, _) in SevereErrorWatermarks)
            {
                if (_severeErrorFired.TryGetValue((key, source), out var off))
                {
                    off.UnsentFloor.Clear();
                }
            }

            await SaveSevereErrorMarksIfChangedAsync(key, ct);
            return;
        }

        var fresh = new List<SevereErrorEventInfo>();
        var bySource = new List<(SevereErrorFired Fired, List<SevereErrorEventInfo> Errors)>();
        foreach (var (source, firedMetric) in SevereErrorWatermarks)
        {
            /* A source that cannot be read keeps its mark, and the other source is judged. */
            var ofSource = await ReadSevereErrorsAsync(source, key, serverName, now.AddMinutes(-SevereErrorLookbackMinutes), ct);

            /* What was judged is read only when an error of the source is in hand, which is rare: an ordinary sweep reads the window and nothing else. */
            if (ofSource.Count == 0)
            {
                continue;
            }

            var fired = _severeErrorFired.GetOrAdd((key, source), _ => new SevereErrorFired());
            if (!fired.Seeded)
            {
                var seedClock = Stopwatch.StartNew();
                try
                {
                    var saved = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, firedMetric);
                    seedClock.Restart();
                    foreach (var number in ofSource.Where(e => !(InstanceEventMark(e.CollectedAtUtc) <= saved)).Select(e => e.ErrorNumber).Distinct())
                    {
                        if (await _stateStore.LoadEdgeTriggerWatermarkAsync(key, SevereErrorNumberMetric(firedMetric, number)) is { } sent)
                        {
                            fired.Sent[number] = (sent, true);
                        }

                        seedClock.Restart();
                    }

                    fired.Mark = saved;
                    fired.Saved = saved;
                    fired.Seeded = true;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    LogCheckFailure(key, "severe errors seed", ex, "Failed to read what the severe error alert fired for {Server} after {ElapsedMs} ms: {Message}", serverName, seedClock.ElapsedMilliseconds, ex.Message);
                    _readFailures?.RecordReadFailure(key, "severe errors seed", seedClock.ElapsedMilliseconds);
                    continue;
                }
            }

            bySource.Add((fired, ofSource));
        }

        /* No mark moves before every read is done: a cancel between them ends the pass, and an error already passed would never be sent.
           The mark is the collection time, not the error time: two collector runs can each store errors of the same second, so a mark in whole seconds
           of error time would pass over the second run's. */
        foreach (var (fired, ofSource) in bySource)
        {
            var lastMark = fired.Mark;
            var freshOfSource = ofSource.Where(e => lastMark is not { } m || InstanceEventMark(e.CollectedAtUtc) > m).ToList();
            if (freshOfSource.Count > 0)
            {
                fired.Mark = freshOfSource.Max(e => InstanceEventMark(e.CollectedAtUtc));
                fresh.AddRange(freshOfSource.Where(e =>
                    !fired.Sent.TryGetValue(e.ErrorNumber, out var sent) || InstanceEventMark(e.CollectedAtUtc) > sent.Mark));
            }
        }

        /* The numbers to judge: those of the new errors, and those held from an earlier cooldown, which go out once it ends even with no newer error. */
        var numbers = fresh.Select(e => e.ErrorNumber)
            .Concat(_heldSevereErrors.Keys.Where(k => k.ServerKey == key).Select(k => k.ErrorNumber))
            .Distinct()
            .ToList();
        var groups = new List<(int Number, List<SevereErrorEventInfo> Errors)>();
        foreach (var number in numbers)
        {
            var group = fresh.Where(e => e.ErrorNumber == number).ToList();
            if (_heldSevereErrors.TryGetValue((key, number), out var held))
            {
                group.InsertRange(0, held);
            }

            groups.Add((number, group));
        }

        foreach (var (number, group) in groups.OrderBy(g => g.Errors.Min(e => e.EventTimeUtc)))
        {
            var cooldownKey = (key, number);
            if (_lastSevereErrorAlert.TryGetValue(cooldownKey, out var lastAlert) && now - lastAlert < alertCooldown)
            {
                /* #10179: held in memory only, so the saved mark stays below it until it is sent. A restart in the cooldown reads it again. */
                HoldSevereErrors(key, number, group);
                continue;
            }

            var delivery = await FireSevereErrorAsync(key, serverName, serverId, fingerprintServer, number, group, now, ct);
            _lastSevereErrorAlert[cooldownKey] = now;
            if (AfterFire(SevereErrorMetric, _lastSevereErrorAlert, cooldownKey, now, alertCooldown, delivery, retryHeld: true))
            {
                /* #10179: nothing reached an operator, so the errors stay held for the retry and the saved mark stays below them. After a
                   restart the notification cooldown can hold a send that this engine's empty cooldown let through. */
                HoldSevereErrors(key, number, group);
                continue;
            }

            _heldSevereErrors.TryRemove(cooldownKey, out _);
            ClearSevereErrorFloors(key, number);
            foreach (var ofSource in group.GroupBy(e => e.Source))
            {
                _severeErrorFired[(key, ofSource.Key)].Sent[number] = (ofSource.Max(e => InstanceEventMark(e.CollectedAtUtc)), false);
            }
        }

        await SaveSevereErrorMarksIfChangedAsync(key, ct);
    }

    /// <summary>One source's stored errors. A failed read is logged and recorded, and returns none.</summary>
    private async Task<List<SevereErrorEventInfo>> ReadSevereErrorsAsync(
        SevereErrorSources source, string key, string serverName, DateTime collectedSinceUtc, CancellationToken ct)
    {
        var readClock = Stopwatch.StartNew();
        try
        {
            var errors = await (source == SevereErrorSources.DefaultTrace
                ? _readAdapter.GetSevereTraceErrorsAsync(key, collectedSinceUtc, ct)
                : _readAdapter.GetSevereErrorsAsync(key, collectedSinceUtc, ct));
            _checkFailures.Succeeded((key, source == SevereErrorSources.DefaultTrace ? "severe errors of the default trace" : "severe errors"));
            return errors;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (source == SevereErrorSources.DefaultTrace)
        {
            LogCheckFailure(key, "severe errors of the default trace", ex, "Failed to check severe errors of the default trace for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "severe errors of the default trace", readClock.ElapsedMilliseconds);
            return [];
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "severe errors", ex, "Failed to check severe errors for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "severe errors", readClock.ElapsedMilliseconds);
            return [];
        }
    }

    private async Task<AlertDelivery?> FireSevereErrorAsync(
        string key, string serverName, int? serverId, string fingerprintServer, int errorNumber, List<SevereErrorEventInfo> errors, DateTime now, CancellationToken ct)
    {
        const string format = "yyyy-MM-dd HH:mm:ss";
        var ordered = errors.OrderBy(e => e.EventTimeUtc).ToList();
        var newest = ordered[^1];
        var maxSeverity = ordered.Max(e => e.Severity);
        var severity = SevereErrorAlertRule.IsCritical(errorNumber, maxSeverity) ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
        var databases = ordered.Select(e => e.DatabaseName).Where(d => !string.IsNullOrEmpty(d)).Distinct(StringComparer.Ordinal).ToList();
        string number = errorNumber.ToString(CultureInfo.InvariantCulture);
        string count = ordered.Count.ToString(CultureInfo.InvariantCulture);
        string first = ordered[0].EventTimeUtc.ToString(format, CultureInfo.InvariantCulture) + " UTC";
        string last = newest.EventTimeUtc.ToString(format, CultureInfo.InvariantCulture) + " UTC";
        string message = string.IsNullOrWhiteSpace(newest.Message) ? "(no message)" : newest.Message.Trim();
        string databaseText = databases.Count == 0
            ? "(none)"
            : string.Join(", ", databases.Take(SevereErrorDetailDatabases))
                + (databases.Count > SevereErrorDetailDatabases
                    ? string.Format(CultureInfo.InvariantCulture, " (+{0} more)", databases.Count - SevereErrorDetailDatabases)
                    : "");

        var context = new AlertContext { SeverityOverride = severity };
        context.Details.Add(new AlertDetailItem
        {
            Heading = $"Error {number}",
            Fields = new()
            {
                ("Error Number", number),
                ("Severity", maxSeverity.ToString(CultureInfo.InvariantCulture)),
                ("State", newest.State?.ToString(CultureInfo.InvariantCulture) ?? ""),
                ("Count", count),
                ("First Seen", first),
                ("Last Seen", last),
                ("Databases", databaseText),
                ("Message", message),
            }
        });
        AlertContextBuilders.KeyBySubject(context, fingerprintServer, SevereErrorMetric, number);
        AlertSampleAge.Stamp(context, "severe error", newest.CollectedAtUtc, now);

        /* A database-scoped mute rule matches when every error of the number is in that one database. */
        var mute = JudgeMute(new AlertMuteContext
        {
            ServerName = serverName,
            ServerId = serverId,
            MetricName = SevereErrorMetric,
            DatabaseName = databases.Count == 1 && ordered.All(e => !string.IsNullOrEmpty(e.DatabaseName)) ? databases[0] : null,
        });
        return await FireAsync(new AlertOutcome(
            key, serverName, SevereErrorMetric,
            $"Error {number}, severity {maxSeverity}, {count}x, last {last}",
            $"Severity {SevereErrorAlertRule.DefaultTraceSeverity}+ or error 823/824",
            context, AlertContextBuilders.ContextToDetailText(context),
            NumericCurrentValue: ordered.Count, NumericThresholdValue: null,
            Muted: mute.Muted, Severity: severity,
            ShortMessage: $"Error {number} (severity {maxSeverity}) {count}x, last {last}: {AlertContextBuilders.TruncateStatement(message, 200)}",
            Hold: mute.Hold), ct);
    }

    /// <summary>
    /// Puts the plans whose page was open when this process started into <paramref name="active"/>, so that each one's old collection
    /// is not news and its clear is sent. A history that cannot be read is read again on the next check.
    /// </summary>
    private async Task SeedOpenForcePlansAsync(
        string key, DateTime now, Dictionary<string, ForcePlanActivePlan> active, Dictionary<string, ForcePlanFailureInfo> current, CancellationToken ct)
    {
        if (await ReadFirstAnsweredStandingAsync(key, ForcePlanTokens.MetricName, "Forced Plan Failing Resolved", ct) is not { } standing)
        {
            return;
        }

        var judged = new HashSet<string>(StringComparer.Ordinal);
        foreach (var fire in standing.Fires)
        {
            if (ReadForcePlan(fire) is not { } named)
            {
                continue;
            }

            /* The fires are newest first, and only a plan's newest one can be open. */
            var planKey = ForcePlanTokens.PlanKey(named.DatabaseName, named.QueryId, named.PlanId);
            if (!judged.Add(planKey))
            {
                continue;
            }

            /* The words after the plan id keep plan 22's clear from closing plan 2. */
            var planName = $": {named.DatabaseName} query {named.QueryId} plan {named.PlanId}";
            var isOpen = standing.OpenFor(
                f => ReferenceEquals(f, fire),
                clear => clear.DetailText is { } text
                    && (text.Contains(planName + ForcePlanCleared, StringComparison.Ordinal)
                        || text.Contains(planName + ForcePlanClearedUnread, StringComparison.Ordinal))) is not null;

            /* A clear that a silence held back is newer than every fire in the history. A quiet plan's page from before the
               repeat window is left alone, so an old row without a clear sends nothing. */
            var subject = (key, ForcePlanTokens.MetricName, (string?)planKey);
            if (!isOpen
                || _clearedSinceStart.ContainsKey(subject)
                || (_owedClears.TryGetValue(key, out var owed) && owed.Any(o => o.MetricName == ForcePlanTokens.MetricName && o.Subject == planKey))
                || (!current.ContainsKey(planKey) && now - fire.FireAtUtc > ForcePlanRepeatWindow))
            {
                continue;
            }

            if (!active.TryGetValue(planKey, out var plan))
            {
                plan = new ForcePlanActivePlan(named) { LastSeenAt = fire.FireAtUtc };
                active[planKey] = plan;
            }

            if (!plan.Paged)
            {
                plan.LastAlertedObservedAtUtc = fire.FireAtUtc;
                plan.Paged = true;
                _lastForcePlanAlert.TryAdd(key + "|" + planKey, fire.FireAtUtc);
            }
        }
    }

    /// <summary>The plan a stored fire names in its fields, or null. The time of the fire stands for its collection.</summary>
    private static ForcePlanFailureInfo? ReadForcePlan(AlertHistoryFire fire)
    {
        if (!AlertContextSerializer.TryDeserialize(fire.ContextJson, out var context))
        {
            return null;
        }

        foreach (var item in context.Details)
        {
            string? Field(string label) => item.Fields.FirstOrDefault(f => f.Item1 == label).Item2;
            if (Field("Database") is { Length: > 0 } database
                && long.TryParse(Field("Query ID"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var queryId)
                && long.TryParse(Field("Plan ID"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var planId))
            {
                return new ForcePlanFailureInfo { DatabaseName = database, QueryId = queryId, PlanId = planId, ObservedAtUtc = fire.FireAtUtc };
            }
        }

        return null;
    }

    /// <summary>
    /// Forced Query Store plans the engine is failing to reproduce (#2157): only plans whose <c>force_failure_count</c> rose since
    /// the previous collection. The query runs on another plan, and nothing else in the product witnesses it.
    /// <para>A plan fires once per observation (#3579): the same two rows outlive the cooldown, so a repeat of the last fired
    /// <see cref="ForcePlanFailureInfo.ObservedAtUtc"/> is declined. A newer stamp with a rise fires under cooldown, a plan that
    /// stops appearing announces a recovery, and a row without a stamp repeats on cooldown. Poison Wait has the same guard (#2704).</para>
    /// </summary>
    private async Task CheckForcePlanFailuresAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.ForcePlanFailureEnabled)
        {
            return;
        }

        List<ForcePlanFailureInfo> failures;
        var readClock = Stopwatch.StartNew();
        try
        {
            failures = await _readAdapter.GetForcePlanFailuresAsync(key, ct);
            _checkFailures.Succeeded((key, "forced-plan failures"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Log-and-skip, like every other collected read: never resolve an active plan on a failed
               fetch (that would fabricate a recovery), and never fire on absent evidence. */
            LogCheckFailure(key, "forced-plan failures", ex, "Failed to check forced-plan failures for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "forced-plan failures", readClock.ElapsedMilliseconds);
            return;
        }

        var excluded = _settings.ExcludedDatabases;

        /* Per-PLAN keys are ORDINAL for the same reason the database-state family's are: the stores compare
           database names case-sensitively, so a plan must not key differently here than it does there. The
           excluded-databases list stays case-insensitive, matching how every alert treats that user list. */
        var current = new Dictionary<string, ForcePlanFailureInfo>(StringComparer.Ordinal);
        foreach (var failure in failures)
        {
            if (string.IsNullOrWhiteSpace(failure.DatabaseName) || failure.PlanId <= 0)
            {
                continue;
            }

            if (excluded.Count > 0 && PerformanceMonitor.Common.DatabaseNamePattern.MatchesAny(excluded, failure.DatabaseName))
            {
                continue;
            }

            current[ForcePlanTokens.PlanKey(failure.DatabaseName, failure.QueryId, failure.PlanId)] = failure;
        }

        var active = _activeForcePlanAlerts.GetOrAdd(key, _ => new Dictionary<string, ForcePlanActivePlan>(StringComparer.Ordinal));

        await SeedOpenForcePlansAsync(key, now, active, current, ct);

        foreach (var (planKey, failure) in current)
        {
            if (active.TryGetValue(planKey, out var plan))
            {
                plan.LastSeen = failure;
            }
            else
            {
                plan = new ForcePlanActivePlan(failure);
                active[planKey] = plan;
            }

            plan.LastSeenAt = now;
            plan.AbsentSince = null;

            /* #3579: the observation guard. The row's stamp is the collection that produced the rise; if it
               is not NEWER than the one this plan last fired on, this pass is re-reading an observation the
               operator already has a card for, and no amount of elapsed cooldown makes it a second event.
               "Not newer" rather than "equal" so the contract reads as stated — fire once per NEW
               observation — and an older stamp (nothing produces one today; a deleted newest row or a clock
               step would) is not mistaken for news. A null on either side never matches: a stampless row
               keeps the cooldown-repeat, and a plan that has not fired yet is always eligible. */
            bool sameObservation =
                failure.ObservedAtUtc is { } observedAt
                && plan.LastAlertedObservedAtUtc is { } lastAlertedAt
                && observedAt <= lastAlertedAt;

            var cooldownKey = key + "|" + planKey;

            /* #7086: a plan pages when it fails AGAIN. All 5 field pages were automatically forced plans that failed once and
               recovered on their own. The first failure of a plan is held (a digest row, nothing sent); a second observation
               that shows a rise within 24 hours of the first (the next collection, or the same plan failing again after
               it recovered) pages. Judged once per collection. A row with no collection stamp cannot be judged and pages as
               it did before. */
            if (failure.ObservedAtUtc is { } judgedAt)
            {
                if (plan.LastJudgedObservedAtUtc is not { } judgedBefore || judgedAt > judgedBefore)
                {
                    plan.LastJudgedObservedAtUtc = judgedAt;
                    var firstFailureKey = key + "|" + planKey;
                    if (_forcePlanFirstFailure.TryGetValue(firstFailureKey, out var firstFailureAt)
                        && judgedAt > firstFailureAt && judgedAt - firstFailureAt <= ForcePlanRepeatWindow)
                    {
                        plan.IsRepeat = true;
                    }
                    else
                    {
                        plan.IsRepeat = false;
                        _forcePlanFirstFailure[firstFailureKey] = judgedAt;
                    }
                }
            }
            else
            {
                plan.IsRepeat = true;
            }

            /* An observation the plan's standing fire already covers (a restart seeded it from the open row) is neither
               held nor paged: that card is the operator's, and a second digest line for it would be noise. */
            if (!suppressed && !plan.IsRepeat && !sameObservation
                && (plan.LastHeldObservedAtUtc is not { } lastHeld || failure.ObservedAtUtc > lastHeld))
            {
                plan.LastHeldObservedAtUtc = failure.ObservedAtUtc;
                var heldReasonText = ForcePlanTokens.HumanizeReason(failure.FailureReason);
                var heldContext = new AlertContext();
                heldContext.Details.Add(new AlertDetailItem
                {
                    Heading = $"{failure.DatabaseName} query {failure.QueryId} plan {failure.PlanId}",
                    Fields = new()
                    {
                        ("Database", failure.DatabaseName),
                        ("Query ID", failure.QueryId.ToString(CultureInfo.InvariantCulture)),
                        ("Plan ID", failure.PlanId.ToString(CultureInfo.InvariantCulture)),
                        ("Forcing Type", string.IsNullOrWhiteSpace(failure.ForcingType) ? "unknown" : failure.ForcingType.Trim()),
                        ("Failure Reason", heldReasonText),
                        ("New Failures", failure.FailureDelta.ToString(CultureInfo.InvariantCulture)),
                        ("Total Failures", failure.TotalFailures.ToString(CultureInfo.InvariantCulture)),
                    }
                });
                AlertContextBuilders.KeyBySubject(heldContext, fingerprintServer, ForcePlanTokens.MetricName, planKey);
                AlertSampleAge.Stamp(heldContext, "query store", failure.ObservedAtUtc, now);

                await FireAsync(new AlertOutcome(
                    key, serverName, ForcePlanTokens.MetricName,
                    $"{failure.DatabaseName}: plan {failure.PlanId} failing to force ({heldReasonText})",
                    heldReasonText,
                    Context: heldContext, DetailText: AlertContextBuilders.ContextToDetailText(heldContext),
                    NumericCurrentValue: failure.FailureDelta, NumericThresholdValue: null,
                    Muted: _isAlertMuted(new AlertMuteContext
                    {
                        ServerName = serverName,
                        ServerId = serverId,
                        MetricName = ForcePlanTokens.MetricName,
                        DatabaseName = failure.DatabaseName
                    }),
                    Severity: ForcePlanTokens.SeverityFor(failure),
                    ShortMessage: $"{failure.DatabaseName} plan {failure.PlanId} failed to force {failure.FailureDelta}x ({heldReasonText})",
                    Hold: new AlertHold("failed once, pages if it fails again within 24 hours"))
                {
                    Subject = planKey,
                }, ct);
            }
            else if (!suppressed && !sameObservation && plan.IsRepeat && CooldownElapsed(_lastForcePlanAlert, cooldownKey, now, alertCooldown))
            {
                var reasonText = ForcePlanTokens.HumanizeReason(failure.FailureReason);
                var forcingText = string.IsNullOrWhiteSpace(failure.ForcingType) ? "unknown" : failure.ForcingType.Trim();
                var muteCtx = new AlertMuteContext
                {
                    ServerName = serverName,
                    ServerId = serverId,
                    MetricName = ForcePlanTokens.MetricName,
                    DatabaseName = failure.DatabaseName
                };
                var mute = JudgeMute(muteCtx);
                var priorObservedAtUtc = plan.LastAlertedObservedAtUtc; /* #4752: what a fire nobody received puts back */
                var priorPaged = plan.Paged;
                plan.Paged = true;
                _lastForcePlanAlert[cooldownKey] = now; /* stamped even when muted, like the others */
                plan.LastAlertedObservedAtUtc = failure.ObservedAtUtc; /* #3579: and so is the observation */

                /* #2109 discipline: the same facts the prose carries, as discrete fields, so a consumer
                   never has to parse the title to learn which plan this is about.
                   #3297: and the fields are now the only carrier — the detail text is their flattening, as
                   at every other engine fire site, rather than a hand-authored restatement that would
                   deliver the same facts twice on every channel. The consequence the prose stated and the
                   fields did not is a field now. */
                var context = new AlertContext();
                context.Details.Add(new AlertDetailItem
                {
                    Heading = $"{failure.DatabaseName} query {failure.QueryId} plan {failure.PlanId}",
                    Fields = new()
                    {
                        ("Database", failure.DatabaseName),
                        ("Query ID", failure.QueryId.ToString(CultureInfo.InvariantCulture)),
                        ("Plan ID", failure.PlanId.ToString(CultureInfo.InvariantCulture)),
                        ("Forcing Type", forcingText),
                        ("Failure Reason", reasonText),
                        ("New Failures", failure.FailureDelta.ToString(CultureInfo.InvariantCulture)),
                        ("Total Failures", failure.TotalFailures.ToString(CultureInfo.InvariantCulture)),
                        ("Effect", "the query is running on the optimizer's plan, not the forced one")
                    }
                });

                AlertContextBuilders.KeyBySubject(context, fingerprintServer, ForcePlanTokens.MetricName, planKey);
                AlertSampleAge.Stamp(context, "query store", failure.ObservedAtUtc, now);
                var detailText = AlertContextBuilders.ContextToDetailText(context);

                var delivery = await FireAsync(new AlertOutcome(
                    key, serverName, ForcePlanTokens.MetricName,
                    $"{failure.DatabaseName}: plan {failure.PlanId} failing to force ({reasonText})",
                    reasonText,
                    Context: context, DetailText: detailText,
                    NumericCurrentValue: failure.FailureDelta, NumericThresholdValue: null,
                    Muted: mute.Muted, Hold: mute.Hold, Severity: ForcePlanTokens.SeverityFor(failure),
                    ShortMessage: $"{failure.DatabaseName} plan {failure.PlanId} failed to force {failure.FailureDelta}x ({reasonText})")
                {
                    Subject = planKey,
                }, ct);
                AfterFire(ForcePlanTokens.MetricName, _lastForcePlanAlert, cooldownKey, now, alertCooldown, delivery);

                /* #4752: the observation was stamped before delivery. A fire nobody received puts back the
                   one this plan last fired on, so the retry reads the same observation as news rather than
                   as one the operator already has a card for. */
                if (EveryChannelFailed(delivery))
                {
                    plan.LastAlertedObservedAtUtc = priorObservedAtUtc;
                    plan.Paged = priorPaged;
                }
            }
        }

        /* Plans that were alerting and no longer are: the counter stopped rising, because the force was
           removed, the plan became reproducible again, or the query stopped running. All three mean "no
           longer failing", which is what the recovery says — deliberately not claiming it was fixed.
           #13785: a query_store run that stopped or missed the database also returns no row, so a paged plan needs a later read. */
        if (active.Count > 0)
        {
            var recovered = active.Where(p => !current.ContainsKey(p.Key)).ToList();
            IReadOnlyList<CollectorReads>? reads = null;
            foreach (var (planKey, recoveredPlan) in recovered)
            {
                var lastSeen = recoveredPlan.LastSeen;
                string? unreadReason = null;
                if (recoveredPlan.Paged && !DatabaseNamePattern.MatchesAny(excluded, lastSeen.DatabaseName))
                {
                    recoveredPlan.AbsentSince ??= now;
                    var seenAt = DateTime.SpecifyKind(lastSeen.ObservedAtUtc ?? recoveredPlan.LastSeenAt, DateTimeKind.Unspecified);
                    var verdict = EventAlertStanding.Judge(
                        [new AlertEventSource([lastSeen.DatabaseName], 1, seenAt, seenAt)],
                        reads ??= _readAdapter.GetCollectorReads(key, ForcePlanCollectors), recoveredPlan.AbsentSince.Value, now, "forced plan");
                    if (verdict.StaysOpen)
                    {
                        continue;
                    }

                    unreadReason = verdict.Reason;
                }

                /* Removing the plan drops its #3579 observation memory with it, deliberately: a plan that
                   recovers and later fails again is a new episode and starts with no memory, exactly as the
                   cooldown clock beside it does. */
                active.Remove(planKey);
                _lastForcePlanAlert.TryRemove(key + "|" + planKey, out _);
                /* #7086: the first-failure memory stays (see its field); a plan only ever held has no page to resolve. */
                if (recoveredPlan.Paged)
                {
                    /* Named from the identity we stored when it fired, never from the internal key: an
                       operator reads this in a toast, an email and a history row. */
                    await ClearAsync(new AlertResolution(
                        key, serverName, ForcePlanTokens.MetricName,
                        "Forced Plan Failing Resolved",
                        $"{serverName}: {lastSeen.DatabaseName} query {lastSeen.QueryId} plan {lastSeen.PlanId}{(unreadReason is null ? ForcePlanCleared : ForcePlanClearedUnread + unreadReason)}",
                        Subject: planKey,
                        NotRechecked: unreadReason is not null), suppressed, now, ct);
                }
            }
        }
    }
}
