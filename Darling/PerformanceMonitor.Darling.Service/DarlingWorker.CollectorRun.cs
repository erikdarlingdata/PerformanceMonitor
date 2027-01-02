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
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using ServerClock = PerformanceMonitor.Analysis.Baselines.ServerClock;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>
    /// Records a run that took its slot (#5033): the stamp moves to the next slot and the slot's last run is now. Done under the
    /// schedule lock against the slot as it is now, so a reload that changed the run time keeps it, one that cleared it leaves
    /// only a stamp one interval out, and one that disabled the collector leaves nothing.
    /// </summary>
    internal void RecordRunTimeHandOff(ServerLoopState server, int serverId, string name, RunTimeHandOff handOff)
    {
        var now = DateTime.UtcNow;
        lock (server.ScheduleLock)
        {
            if (!server.RunTimeSlots.TryGetValue(name, out var current))
            {
                /* No slot: a reload cleared the run time (or disabled the collector). When one edit clears the run time
                   and also changes the frequency, this branch stamps the hand-off's old interval for one cycle. That
                   cannot cause a second run: the reload has no handle on the in-flight hand-off, and the next reload
                   caps the stamp to the new interval. */
                if (server.NextDue.ContainsKey(name))
                {
                    var interval = handOff.Slot.IntervalMinutes;
                    server.NextDue[name] = ComputeSeededNextDue(now, interval, now, SeedJitter(serverId, interval * 60));
                }

                return;
            }

            if (current.RunAtMinute == handOff.Slot.RunAtMinute
                && current.IntervalMinutes == handOff.Slot.IntervalMinutes
                && string.Equals(current.ClockId, handOff.Slot.ClockId, StringComparison.Ordinal))
            {
                server.NextDue[name] = handOff.NextDue;
                server.RunTimeSlots[name] = handOff.Slot with { LastRunUtc = now };
                return;
            }

            MoveHeldSlot(server, serverId, name, current, now);
        }
    }

    /// <summary>
    /// #13585: a run the operator asked for, once its row is written, moves the held slot as a restart would from that row, so the
    /// reads name the slot the service holds. A failed run counts too, as a failed scheduled run does.
    /// </summary>
    private static void RecordOperatorRun(ServerLoopState server, int serverId, string name)
    {
        lock (server.ScheduleLock)
        {
            if (server.RunTimeSlots.TryGetValue(name, out var current) && server.NextDue.ContainsKey(name))
            {
                MoveHeldSlot(server, serverId, name, current, DateTime.UtcNow);
            }
        }
    }

    /// <summary>Counts a run at <paramref name="ranUtc"/> in the held slot and sets the next one. The caller holds the schedule lock.</summary>
    private static void MoveHeldSlot(ServerLoopState server, int serverId, string name, RunTimeSlot current, DateTime ranUtc)
    {
        server.RunTimeSlots[name] = current with { LastRunUtc = ranUtc };
        server.NextDue[name] = ComputeSeededNextDue(
            ranUtc, current.IntervalMinutes, ranUtc, SeedJitter(serverId, current.IntervalMinutes * 60),
            new RunTimeRule(current.RunAtMinute, serverId, server.Clock.ToUtc));
    }

    /// <summary>The later of two optional last-run times; null only when both are.</summary>
    internal static DateTime? Newer(DateTime? a, DateTime? b) => a is null ? b : b is null ? a : (a > b ? a : b);

    /// <summary>The run-time slot held for a collector, read under the server's schedule lock (#5033).</summary>
    private static RunTimeSlot? ReadRunTimeSlot(ServerLoopState server, string name)
    {
        lock (server.ScheduleLock)
        {
            server.RunTimeSlots.TryGetValue(name, out var slot);
            return slot;
        }
    }

    /// <summary>
    /// #6186: the collection_log write every <see cref="RunOneAsync"/> outcome goes through, then the repeat-failure backoff's
    /// record of it, so no arm can write its row and forget the backoff. <paramref name="timedOut"/> is set only by arms that
    /// know the statement ran out of time on the monitored server (#8891). The row is ERROR either way.
    /// </summary>
    private async Task LogRunAsync(
        ServerLoopState server, ServerRuntime runtime, string collectorName, string status, int rowsCollected,
        long sqlMs, long storageMs, string? errorMessage, FanoutCost? fanout, ServerPhaseCost? phases,
        DrainForensics? drain, FetchPhaseCost? fetchPhases, int? sweepPeerMaxMs, ILogger? logger, CancellationToken cancellationToken,
        string? readSource = null, bool timedOut = false)
    {
        var rowWritten = await DarlingObservability.LogCollectionAsync(
            _postgres!, runtime, collectorName, status, rowsCollected, sqlMs, storageMs, errorMessage, fanout, phases, drain,
            fetchPhases, sweepPeerMaxMs, logger, cancellationToken, readSource);
        RecordRunForBackoff(server, runtime, collectorName, status, errorMessage, timedOut);
        if (DarlingSnapshotScope.IsActive)
        {
            RecordOperatorRun(server, runtime.ServerId, collectorName);
        }

        /* #8528: a written row is the collector's own reading after any session start the ensure made, so the Capture Down
           self-alert judges it as it stands. Without the row the newest stored one is still from before the start (#13426). */
        server.CaptureSessionRestarts.RunEnded(collectorName, status, rowWritten);
    }

    /// <summary>
    /// Whether a fault reaching <see cref="RunOneAsync"/>'s general catch counts as a timeout for the backoff (#8891): a SQL Server
    /// command timeout (number -2) on a connection that stays, or an Azure Monitor, Google Cloud or AWS read that ran out of time or got no answer for its role, which holds a sweep slot
    /// the other servers need. A timeout that dropped the connection is not this collector's statement.
    /// </summary>
    internal static bool IsBackoffTimeout(Exception ex, bool dropped) =>
        ex is AzureMonitorTimeoutException or GoogleCloudTimeoutException or RdsRunTimeoutException || (!dropped && ex is SqlException { Number: -2 });

    /// <summary>
    /// #6186: feeds one run's status to the repeat-failure backoff. A PERMISSIONS run with the same answer as the last, or a
    /// timeout after a timed-out run (#8891, <paramref name="timedOut"/>), extends the streak and the collector is tried less
    /// often. A success, another error or a changed answer restarts from the normal interval. YIELDED, ABANDONED and SKIPPED
    /// leave the streak alone. Every timeout still writes its ERROR row.
    /// </summary>
    private void RecordRunForBackoff(
        ServerLoopState server, ServerRuntime runtime, string collectorName, string status, string? message, bool timedOut = false)
    {
        if (status is "YIELDED" or "SKIPPED" || status == EnumeratedCollectorDriver.AbandonedStatus)
        {
            return;
        }

        var effective = StoreConfigProvider.ResolveSchedule(collectorName, runtime.ServerId, _scheduleOverrides);
        var interval = TimeSpan.FromMinutes(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(effective.FrequencyMinutes));
        var timeout = timedOut && status == "ERROR";
        var streak = server.RefusedBackoff.Record(
            collectorName,
            status == "PERMISSIONS" || timeout,
            timeout ? RefusedCollectorBackoff.TimedOutAnswer : message,
            DateTime.UtcNow,
            interval);
        if (streak != RefusedCollectorBackoff.FreeRefusals + 1)
        {
            return;
        }

        if (timeout)
        {
            _logger.LogInformation(
                "  [{Server}] {Collector} timed out {Streak} times in a row: it is tried less often (up to every {Max}) until a run ends some other way (#8891)",
                server.Config.DisplayName, collectorName, streak, RefusedCollectorBackoff.MaxDelay);
        }
        else
        {
            _logger.LogInformation(
                "  [{Server}] {Collector} refused {Streak} times in a row with the same answer: it is tried less often (up to every {Max}) until the answer changes or it succeeds (#6186)",
                server.Config.DisplayName, collectorName, streak, RefusedCollectorBackoff.MaxDelay);
        }
    }

    /// <summary>
    /// Runs one collector for a server and logs the outcome to collection_log. Returns rows written (0 on skip, permissions
    /// or error).
    /// </summary>
    /// <param name="peerMaxAtDispatchMs">
    /// The sweep body's peer high-water mark as at dispatch (#2864), null outside a scheduled body. Not re-read at completion:
    /// fire-and-forget collectors outlive the body and would read an unrelated tick.
    /// </param>
    /// <param name="detachedDaily">
    /// #4938: a daily collector's detached scheduled run. It takes the (server, collector) single-flight slot, then a fleet
    /// daily-run permit, and does not fold into the peer mark (<see cref="FoldsIntoSweepPeerMark"/>).
    /// </param>
    /// <param name="runTimeHandOff">
    /// #4938: for a collector with a run time. Today's slot counts as served once the run holds its slot. A run that finds it
    /// held records nothing, so the slot stays due.
    /// </param>
    /// <param name="runOutcome">#4938: when given, set to whether this run succeeded.</param>
    /// <param name="dueUtc">
    /// The slot's due time, when known. A daily run refused because the previous one is unfinished counts the lost slot from
    /// it. Null counts from the refusal.
    /// </param>
    private async Task<int> RunOneAsync(
        ServerLoopState server, DarlingCollectorRunner runner, string collectorName, int? peerMaxAtDispatchMs, CancellationToken cancellationToken,
        bool detachedDaily = false, RunTimeHandOff? runTimeHandOff = null, RunOutcome? runOutcome = null, DateTime? dueUtc = null)
    {
        var runtime = server.Runtime;
        if (runtime is null || !s_dispatch.TryGetValue(collectorName, out var run))
        {
            return 0;
        }

        if (DispatchOverrideForTests is { } dispatchOverride)
        {
            run = (_, overrideRuntime, overrideToken) => dispatchOverride(collectorName, overrideRuntime, overrideToken);
        }

        /* #2165: the tick's Query Store pass and the backfill slice both do heavy QS text extraction, and
           they used to be free to run against the SAME server at once — measured as ~128 MB in flight on a
           4-core box, because a big catalog arriving triggers BOTH loops. Gated HERE because this is the one
           funnel that has the runtime and the collector name together. Never waits: see QueryStoreServerGate
           for why blocking a shared fleet loop would recreate the #2148 wedge through a lock. Skipping is safe
           for this collector because its window is watermark-driven (#1960) — the next pass resumes from the
           same boundary, so a skipped pass defers rows rather than dropping them. */
        using var queryStoreGate = IsQueryStoreCollector(collectorName)
            ? _queryStoreGates.GetOrAdd(runtime.ServerId, static _ => new QueryStoreServerGate()).TryAcquire()
            : QueryStoreServerGate.NotGated;

        if (queryStoreGate is null)
        {
            _logger.LogInformation(
                "  [{Server}] query_store skipped this tick — its Query Store backfill slice is mid-flight (#2165). " +
                "Resumes next tick from the same watermark; no rows are lost.",
                server.Config.DisplayName);
            return 0;
        }

        /* #2717: the generic sibling of the gate above, for collectors detached from the sequential body
           for the same bimodal-cost reason as query_store but with no second loop to exclude — see
           DetachedCollectorGate's own doc comment. Keyed by (server, collector name), so a future third
           collector detached this way needs only its own IsXCollector check added to this condition; the
           dictionary already generalizes. A held gate here means a previous detached tick for THIS
           collector on THIS server has not finished — skip is safe because every collector detached this
           way is picked specifically for having no wall-clock-derived window (plan_correction re-reads
           the live DMV set whole on every pass, so a skip just re-reads it, possibly refreshed, next time).
           NotGated (mirroring QueryStoreServerGate's) collapses this to a single null check below — a
           future third collector needs only its own IsXCollector check added to this one condition,
           never a second one to keep in sync. */
        using var detachedGate = IsPlanCorrectionCollector(collectorName) || IsPgWaitSamplingCollector(collectorName)
            || IsSchemaObjectsCollector(collectorName) || IsColumnStatsCollector(collectorName) || IsPgSchemaChangesCollector(collectorName)
            || detachedDaily
            ? _detachedCollectorGates.GetOrAdd((runtime.ServerId, collectorName), static _ => new DetachedCollectorGate()).TryAcquire()
            : DetachedCollectorGate.NotGated;

        if (detachedGate is null)
        {
            if (detachedDaily)
            {
                /* #4938: a daily run's skip costs a whole day for that collector on that server, not one tick, so
                   it says so rather than "re-reads next tick". It only happens when the previous run, which may
                   still be waiting for a permit, has not finished by the time this one comes due. On a fleet whose
                   daily runs need more permit time than a day holds, that is some collector every day, so the lost
                   day is counted where the fleet gate and the server's collection_cycle row (what
                   get_collection_health reads) see it. Only a daily on the interval grid reaches this skip (the pass
                   does not hand off a run-time daily whose slot is held), and the grid counted this slot as run when
                   it dispatched it, so that run is moved to skipped: the slot reads as one skipped slot and no run, as
                   a run-time collector's lost day does, and it is counted from the slot's due time, so the row's gap
                   starts where the slot was due. The line states the permit backlog beside the skip, how many daily
                   runs are waiting and for how long, without naming it as the cause: the gate cannot tell a previous
                   run that is waiting for a permit from one that is still executing. */
                var skippedAt = DateTime.UtcNow;
                _fleetGateStats?.MoveRunToSkipped();
                server.CycleSkips.AddDailyLost(collectorName, 1, dueUtc ?? skippedAt);
                _logger.LogWarning(
                    "  [{Server}] {Collector} skipped this run — its previous daily run has not finished (#4938). " +
                    "It runs again at its next daily interval. {Backlog}.",
                    server.Config.DisplayName, collectorName,
                    DailyRunLimiter.DescribeBacklog(_dailyRunPermits.Waiting, _dailyRunPermits.Cap, _dailyRunPermits.OldestWaitUtc, skippedAt));
                return 0;
            }

            _logger.LogInformation(
                "  [{Server}] {Collector} skipped this tick — a previous detached run has not finished (#2717). " +
                "Re-reads the live set next tick; no rows are lost.",
                server.Config.DisplayName, collectorName);
            return 0;
        }

        if (runTimeHandOff is not null)
        {
            _fleetGateStats?.RecordSlot(0);
            RecordRunTimeHandOff(server, runtime.ServerId, collectorName, runTimeHandOff);
        }

        /* #4938: a daily run waits here for one of the fleet's permits, holding its single-flight slot while it
           waits, so a run that has not yet started still counts as unfinished. The permit is held to the end of
           the run, through the store writes. The wait can last hours behind other daily runs, so what the run
           works on is read again after it: a server removed or reconnected in the meantime must not be run
           against the connection it had when this run was dispatched. #4999: and everything the dispatch checked
           is checked again (ReReadAfterPermitWait): a pause, a collector turned off, a target it no longer
           applies to. */
        using var dailyPermit = detachedDaily ? await AcquireDailyRunPermitAsync(server, collectorName, cancellationToken) : null;
        if (detachedDaily)
        {
            if (ReReadAfterPermitWait(server, collectorName) is not { } currentRuntime)
            {
                return 0;
            }

            runtime = currentRuntime;
        }

        /* #4999: from here a detached run is executing, so the hang watchdog watches it (WatchDailyRuns), until it
           ends: the watch is disposed with this scope. A daily run is watched from the moment it holds its permit
           and has re-read its runtime, and starts after the wait for a permit on purpose, because a run that is
           queued behind the cap is capacity pressure and is not stuck. A run detached by name (query_store,
           plan_correction, pg_wait_sampling) takes no permit, so its watch starts as it starts executing, here, past
           the single-flight gates above. Both are RanDetached; an inline run (the at-connect run of an on-load
           collector, a collector run by snapshot_now) is not watched, unless it is one of the three by name. The
           gates are what keep the watch's (server, collector) key to one run: a second run of the collector is
           skipped above, before it is watched, and this watch ends before those gates are released. It sits before
           the test seam below so a run a test holds open is watched the way a real one is. */
        using var dailyRunWatch = RanDetached(collectorName, detachedDaily)
            ? BeginDailyRunWatch(server.Config.DisplayName, runtime.ServerId, collectorName, holdsPermit: detachedDaily)
            : null;

        if (RunOneBodyOverride is { } bodyOverride)
        {
            var overrideRows = await bodyOverride(server, runtime, collectorName, cancellationToken);
            if (RunOneRefusalOverride?.Invoke(collectorName) is { } overrideRefusal)
            {
                /* Stands in for the PERMISSIONS arm: the same recorder the real run goes through (LogRunAsync). */
                RecordRunForBackoff(server, runtime, collectorName, "PERMISSIONS", overrideRefusal);
            }
            else if (RunOneTimeoutOverride?.Invoke(collectorName) is { } overrideTimeout)
            {
                /* Stands in for a timeout arm: an ERROR whose message carries the run's own elapsed time, as the real one does. */
                RecordRunForBackoff(server, runtime, collectorName, "ERROR", overrideTimeout, timedOut: true);
            }
            else
            {
                RecordRunForBackoff(server, runtime, collectorName, overrideRows >= 0 ? "SUCCESS" : "ERROR", null);
            }

            if (runOutcome is not null)
            {
                runOutcome.Succeeded = overrideRows >= 0;
            }

            if (overrideRows >= 0 && IsTransitionalCaptureCollector(collectorName))
            {
                await SettleTransitionalRecaptureAsync(server, runtime, collectorName, runOutcome, cancellationToken);
            }

            return Math.Max(overrideRows, 0);
        }

        /* #2997: wall clock for the whole run, read ONLY by the fault arms below. The success path
           keeps reporting the runner's own measured sql/storage split and never consults this — a
           wall clock that included dispatch overhead would quietly widen three published numbers
           (collection_log.duration_ms, sql_duration_ms and the collector_cost series) to satisfy a
           log line.

           The fault arms have no split to report, because a fault by definition interrupted whichever
           phase was running, and what they recorded instead was three literal zeros. That made a
           300-second death indistinguishable from an instant one and sent two separate investigations
           after a connection that dies at open. One honest total beats three precise zeros.

           WHICH SLOT each arm reads this into follows where the time was actually spent, not
           convenience: an arm whose fetch was refused, by the target or by the AWS API that reaches it,
           passes it as sqlMs, and an arm that only read the store passes it as storageMs. The RDS/PI
           refusal arms are the first kind, and take the accounting their own success paths use (#9523,
           DarlingCollectorRunner.RdsRunPhases): the AWS calls are the fetch, and storage time is the
           store's own. duration_ms is sqlMs + storageMs either way, so the wall clock is honest under
           both; only the decomposition differs. */
        var runClock = System.Diagnostics.Stopwatch.StartNew();

        try
        {
            /* #8528: the instance's identity moved since the capture sessions were last ensured: an earlier run saw it (wait_stats and
               cpu_utilization observe the identity, on a sweep where one of them is due and its read succeeds) and cleared the ensure
               stamp (ForgetLongQueryTraceLatch), after the sweep body's own ensure had already passed as not due. A restart or a failover
               leaves the sessions stopped, and the read of a stopped session records SESSION_MISSING, which the Capture Down self-alert
               fires on, although the next sweep's ensure starts it. So the ensure runs here, before the read, and the read sees the
               started session; the stamp it sets keeps the other capture collectors of this sweep from ensuring again. A capture run
               that comes before the identity is observed is covered at its read (CaptureReadThatStartsAStoppedSession). */
            var ensuredBeforeRead = false;
            if (IsCaptureSessionCollector(collectorName) && server.XeSessionsEnsuredAtUtc is null)
            {
                await EnsureAlwaysOnXeSessionsAsync(
                    server, runner, DateTime.UtcNow, _logger, cancellationToken, attentionEnabled: AttentionCollectorEnabled(server),
                    attentionKeepers: AttentionKeepersFor(server, runner));
                ensuredBeforeRead = true;
            }

            /* #3754: the long-query completion session is ensured by the per-sweep reconcile, not by this
               run, and until now nothing carried the reconcile's failure here. So on a target where the
               CREATE was refused in every database the collector still ran, its tolerant ring-buffer read
               found no session and returned zero rows - which is also what a quiet session returns - and
               the run recorded SUCCESS, sweep after sweep, while the service log said why it could not
               work. When the reconcile recorded that the session exists nowhere this collector would read,
               the honest run is SESSION_MISSING with the reconcile's message, and the read is not worth
               its connections: throwing the same exception RunXeTolerantAsync raises for a permission-
               denied session lands in the same arm below, so the row, the log line and the classification
               are the ones an operator already knows from the deadlock and blocked-process collectors. */
            if (IsLongQueryCompletionsCollector(collectorName) && server.LongQueryTraceFault is { } traceFault)
            {
                /* #5378: a denied create is a permission state, not a capture that broke: PERMISSIONS, as in Lite. */
                if (server.LongQueryTraceFaultIsPermission)
                {
                    throw new DarlingXeSessionDeniedException(traceFault);
                }

                throw new DarlingXeSessionMissingException(traceFault);
            }

            /* #5640 (H2): the client-timeout session's create was refused for permission. The read of a session that cannot exist
               would throw "not running" and record SESSION_MISSING, and the Capture Down self-alert reads that: a permanent alert on
               every server whose login lacks ALTER ANY EVENT SESSION (or whose engine refuses it). The same arm as the long-query
               session's denial (#5378), so the row is PERMISSIONS. A session dropped by hand on a login that may create one is not
               here: the ensure recreates it, and until then the read records SESSION_MISSING. */
            if (AttentionPermissionFaultFor(collectorName, server) is { } attentionFault)
            {
                throw new DarlingXeSessionDeniedException(attentionFault);
            }

            /* #6893: the deadlock and blocked-process sessions, the same two outcomes as the two above. The ensure that could not create the
               session left its failure on the server: PERMISSIONS for a denied create, SESSION_MISSING for anything else. Without this
               the read joined an absent session and returned zero rows, and the run recorded SUCCESS. */
            if (CaptureEnsureFaultFor(collectorName, server) is { } captureFault)
            {
                await RaiseCaptureEnsureFaultAsync(
                    collectorName, runtime.Target.IsAzureSqlDb, captureFault,
                    () => run(runner, runtime, cancellationToken), _logger, server.Config.DisplayName);
            }

            /* #8528: a capture run that finds its session stopped ensures the sessions once and reads again before any row is written,
               whichever collector ran first and whether or not the identity was observed. */
            if (IsCaptureSessionCollector(collectorName))
            {
                run = CaptureReadThatStartsAStoppedSession(server, collectorName, ensuredBeforeRead, run);
            }

            var result = await run(runner, runtime, cancellationToken);

            /* #4964: a run of this collector succeeded, so its run of missing-session failures is over: the next failure
               logs its line at Warning again (XeSessionMissingWarnings). */
            server.XeSessionMissingWarnings.Clear(collectorName);

            /* #11768: a run read its source, so a collector that was in the Performance Insights setup state is out of it: one line
               says so, and the next run in the state logs its entry again. */
            if (server.PerformanceInsightsOff.TryLeave(collectorName))
            {
                _logger.LogInformation(
                    "  [{Server}] {Collector} => Performance Insights is on again, so CPU and host memory are collected",
                    server.Config.DisplayName, collectorName);
            }

            /* #3754, the partial case: the Azure reconcile created the session in some databases and was
               refused in others. The run just read the survivors and its SUCCESS is a real success - but
               its row has to say that the refused databases are not in it, or a zero here reads as a quiet
               server. The #2623 partial note the reconcile composed rides the same channel every other
               partial loss uses (MergeNotes, so a probe-failure or per-database note the runner itself
               composed is kept beside it). HostNote rather than Note: Note is computed from HostNote plus
               the definition's measurements, and setting the composed value would lose the measurements. */
            if (IsLongQueryCompletionsCollector(collectorName) && server.LongQueryTracePartialNote is { } partialNote)
            {
                result = result with { HostNote = EnumeratedCollectorDriver.MergeNotes(result.HostNote, partialNote) };
            }

            /* #6893: the same partial case for the deadlock and blocked-process sessions on Azure SQL Database. */
            if (CaptureEnsurePartialNoteFor(collectorName, server) is { } captureNote)
            {
                result = result with { HostNote = EnumeratedCollectorDriver.MergeNotes(result.HostNote, captureNote) };
            }

            /* #4004 review, round 3: the first pg_log_events run after a start that replaced a discarded log-hash key
               carries that on its row, through the same HostNote channel; taking it clears it, so no later run does. */
            result = _logHashKeyRotation.ApplyTo(collectorName, result);

            /* #4046: a log read that skipped lines stamped outside the target's UTC log_timezone carries their count;
               this puts the sentence that names the setting and the issue beside it, on the same HostNote channel. */
            result = DarlingCollectorRunner.WithForeignZoneLinesNote(result);

            /* #4699: a log read that fell back or skipped bytes or files says so beside the count. An Aurora or RDS
               target reads its log through the AWS API, so its two measurements carry the RDS wording (#4708). */
            result = DarlingCollectorRunner.WithLogResumeNotes(result, runtime.Target.IsAurora || runtime.Target.IsAwsRds);

            /* #4058 L1: a plan-capture run that skipped forged captures (a NULL query id or duration out of
               the guarded CASE chain) carries their count; this puts the sentence that names the issue
               beside it, on the same HostNote channel, following the ForeignZoneLines pattern above. */
            result = DarlingCollectorRunner.WithForgedCaptureNote(result);

            /* #4058 item 1: a deadlock-capture run that skipped RAISE-shaped entries (not written by
               PostgreSQL's own DeadLockReport) carries their count; this puts the sentence that names the
               issue beside it, on the same HostNote channel, following the ForgedCapture pattern above. */
            result = DarlingCollectorRunner.WithRaiseShapedDeadlocksSkippedNote(result);

            result = DarlingCollectorRunner.WithCronJobsHiddenNote(result);

            /* #4046: the once-a-day nudge for a self-hosted target still on the text route, BEFORE it ever
               hits the 22021 byte — gated to pg_log_events alone so a target with all three log-tail
               collectors scheduled gets one note a day, not whichever of the three wins the 24-hour gate.
               Never fires for Aurora/RDS: they reach the log through the AWS API and never populate
               PgReadBinaryFileCapability's cache, so WithReadBinaryFileAdvisoryNote's cache read finds
               nothing for them. */
            if (string.Equals(collectorName, "pg_log_events", StringComparison.Ordinal))
            {
                result = DarlingCollectorRunner.WithReadBinaryFileAdvisoryNote(result, runtime);
            }

            /* #3102: Debug, which is BELOW the default filter's Information, for the same reason the
               per-database fault split takes its arm's level — see LogPerDatabaseFaultSplit's remarks. A
               timing on the default log with no reason beside it is the shape to avoid, and a run that
               SUCCEEDED has no reason beside it at all. The level is the whole of the choice: the message,
               its gates and its numbers are untouched, so the parsers outside this repo see the identical
               text the moment the level is turned up.

               Not deleted and not aggregated, because the sample IS the artifact here: attributing one
               server's one cycle needs that cycle's own numbers, and a periodic distribution cannot answer
               "what did this collector do at 04:12". Reachable per-namespace rather than all-or-nothing, so
               measuring the store-write path does not also turn on every other Debug line in the process
               (Darling/README.md, "Logs"). */
            _logger.LogDebug("  [{Server}] {Collector} => {Rows} rows (sql:{SqlMs}ms, pg:{PgMs}ms)",
                server.Config.DisplayName, collectorName, result.Rows, result.SqlMs, result.StorageMs);

            /* #3653 A5: the identity-epoch account, if this run's definition saw one. The definition has the
               row (old and new start time, old and new name) and no logger; this loop has the logger and
               no row; the calculator both hold is where the sentence waits (CollectorDeltaCalculator
               .DrainDiscontinuities). Information, not Debug: a forgotten baseline set is a measurement
               discontinuity an operator reading a flat minute on the charts needs to be able to find, and
               it happens on the order of once per restart or failover, never per cycle. Drained on every
               run — a dictionary probe — so the line lands beside the run that observed it and is never
               re-logged by the next. The same run's collection_log row carries the count
               (identity_epoch_changes=1 / statements_epoch_changes=1) as the marker in the store; Lite's
               twin is the same drain in RemoteCollectorService.RunCollectorAsync. Worded as "drained after"
               rather than "observed by": a carrier run that observed the epoch and then failed at its store
               write leaves the sentence queued for the next successful run on the server, whichever
               collector that is. */
            if (_deltas is not null)
            {
                foreach (var discontinuity in _deltas.DrainDiscontinuities(runtime.ServerId))
                {
                    _logger.LogInformation("  [{Server}] {Discontinuity} (#3653 A5; drained after {Collector})",
                        server.Config.DisplayName, discontinuity, collectorName);
                }

                /* #4428: the wait-stats-clear account, queued by WaitStatsCollector.ReadAsync when it
                   detects a server-wide DBCC SQLPERF(..., CLEAR)-shaped pass. Drained the same way as the
                   identity-epoch discontinuities just above — a dictionary probe beside the run that
                   observed it — but the calculator throttles it to once per server per day itself, so no
                   collector-name framing is added here; the sentence is already complete. */
                foreach (var clearWarning in _deltas.DrainWaitStatsClearWarnings(runtime.ServerId))
                {
                    _logger.LogInformation("  [{Server}] {ClearWarning}", server.Config.DisplayName, clearWarning);
                }
            }

            /* #4961: the instance's identity moved (a restart, or a failover to another instance). A restart stops the
               long-query trace's session, which is created stopped at startup, so the latch is cleared and the next
               sweep's reconcile starts it again. Without this the gap lasts until the hourly create pass. */
            if (ForgetLongQueryTraceLatchOnRestart(server, result.Measurements))
            {
                _logger.LogInformation(
                    "[{Server}] The instance's identity moved (a restart or a failover): the long-query trace is checked again on the next sweep",
                    server.Config.DisplayName);
            }

            /* #10166: the same signal re-reads the instance's on-load snapshots (build, CU, cores, memory, settings, trace flags). */
            if (RearmInstanceSnapshotsOnRestart(server, result.Measurements))
            {
                _logger.LogInformation(
                    "[{Server}] The instance's identity moved (a restart or a failover): its build, settings and trace flags are read again on the next pass",
                    server.Config.DisplayName);
                await RefreshIsHadrEnabledAsync(runtime, cancellationToken);
            }

            /* #2851: the server-scoped phase split rides its OWN line, for the same reason #2811's fetch
               sub-splits do — the line above is parsed by tooling outside this repo, and "don't break the
               parser" outranks "one line to grep". Gated on the MEASURED flag rather than on a value being
               non-zero: the enumerated path's `PerItemOpenMs > 0` gate cannot tell a genuinely instant open
               from a path that emits no split at all, and this one must.

               wm: sits OUTSIDE the sum and says so, because on this path it genuinely is outside: the
               watermark read runs before the sql: stopwatch starts. Printing it inside a `sql:N = ...`
               decomposition would have made it a permanent 0 and taught every future reader that a store
               read #2796 clocked at 50s cold is free. */
            if (result.ServerPhasesMeasured)
            {
                _logger.LogDebug(
                    "  [{Server}] {Collector} sql:{SqlMs}ms = open:{OpenMs}ms + drain:{DrainMs}ms + other:{OtherMs}ms (wm:{WatermarkMs}ms store-side, outside sql)",
                    server.Config.DisplayName, collectorName, result.SqlMs,
                    result.ServerOpenMs, result.ServerDrainMs, result.ServerOtherMs, result.ServerWatermarkMs);
            }

            /* result.Note is null for an ordinary run — the message column stays null as before. It is set
               only for a successful-but-empty run worth explaining (today: an enumeration that listed zero
               databases, #1837). The status stays SUCCESS, and every health/band read keys on status rather
               than on error_message, so the note is inert outside the Collection Log detail grid.

               The ONE exception is a cycle the #2673 whole-server wall-clock budget abandoned, which reaches
               here on the same path because it returns normally rather than throwing. It is not a successful
               empty run: it stored nothing and advanced no watermark, so recording it SUCCESS made it the
               newest success in ReadCollectionSignalsAsync's status IN ('SUCCESS', 'SKIPPED') — a collector
               abandoning every cycle read as perpetually fresh — and put its message in the #1837 note
               channel, whose whole claim is that the run succeeded. Same reasoning as the RDS/PI
               authorization arms below: nothing was read, so it must not be recorded as a successful empty
               read. */
            var status = EnumeratedCollectorDriver.ClassifyReturnedRun(result.Abandoned);

            await LogRunAsync(
                server, runtime, collectorName, status, result.Rows, result.SqlMs, result.StorageMs, result.Note,
                result.Fanout, result.ServerPhases, result.Drain, result.FetchPhases, peerMaxAtDispatchMs, _logger, cancellationToken,
                readSource: result.ReadSource);

            /* #2864 item 3: fold THIS run into the body's peer high-water mark, AFTER its own row is
               written so a collector is never its own peer. The mark answers the question that took
               manual cross-referencing of neighbouring rows to answer before: when a heavy collector
               blows its budget, were the ORDINARY collectors in that same body slow too?

               Population A - one genuinely large query - runs beside peers at or below their baseline;
               a measured sweep had wait_stats at 1ms and latch_stats at 1ms while query_store took
               71,977ms for 12,557 rows. Population B is sweep-wide degradation, where the same light
               collectors ran 34-47x their baseline BEFORE the heavy ones burned their budget. Same
               stored shape, opposite causes, and only the peers tell them apart.

               Budgeted collectors are excluded because they are the heavy ones being explained - a
               mark that included procedure_stats would be dominated by exactly the run in question.
               Asked of the catalog rather than a name list here: the list would be right until a fifth
               collector earned a budget and silently wrong after.

               #4999: and a run that ran DETACHED is excluded whatever its budget. It finishes after the body
               that dispatched it, so its duration would land in an unrelated body's mark; the budget rule
               alone left pg_wait_sampling's 30 s window folding in. */
            FoldIntoSweepPeerMark(server, collectorName, detachedDaily, result.SqlMs);

            /* #2674: record this run's cost for the hourly collector_cost aggregate — the same numbers that
               go to collection_log, kept as a compact per-(server, collector) series for the cost panel. */
            _collectorCost.Record(runtime.ServerId, collectorName, result.Rows, result.SqlMs, result.StorageMs);

            /* #4938: a run that has just written this server's clock to the store (server_properties on SQL Server,
               pg_server_config on PostgreSQL) refreshes the clock the worker holds for it: the first row of a new server
               replaces the UTC it started with, and a zone change replaces the old zone. The pass computes the slot of a
               collector that has a run time again when the clock's identity differs from the one its stamp was computed
               with. One read per run of these two collectors, none on a tick, and a failed read keeps the held clock. */
            if (CarriesServerClock(collectorName, runtime.Target.Engine)
                && await TryReadServerClockAsync(_postgres!, runtime.ServerId, runtime.Target.Engine, _logger, cancellationToken) is { } refreshedClock)
            {
                server.Clock = refreshedClock;
            }

            /* #2219: statement TEXT rides alongside the statement stats, on its own hourly cadence. Hung off the
               stats collector's success rather than given its own loop because it is meaningless without those
               rows and must never run against a server whose stats collection is failing — one less loop that
               can be independently wrong. Best-effort: a text fetch that fails leaves the statistics collected
               and logs, because unreadable text is a degraded read while a failed collection is lost data. */
            if (IsPgStatementStatsCollector(collectorName))
            {
                await TryRefreshPgStatementTextAsync(runtime, cancellationToken);
            }
            if (runOutcome is not null)
            {
                runOutcome.Succeeded = true;
                runOutcome.SqlMs = result.SqlMs;
                runOutcome.StorageMs = result.StorageMs;
            }

            /* #9270: a database_config capture that holds a database still restoring or recovering is retaken in minutes. */
            if (!result.Abandoned && IsTransitionalCaptureCollector(collectorName))
            {
                await SettleTransitionalRecaptureAsync(server, runtime, collectorName, runOutcome, cancellationToken);
            }

            /* #7067: the precondition cleared, so the next failure of this collector is a new sighting and is logged at once.
               An abandoned cycle is not a success (it read nothing), so it leaves the memory alone. */
            if (!result.Abandoned)
            {
                RepeatLog.Clear(server.Config.DisplayName, collectorName);

                /* #4710: a run completed on this connection, so the server answers: the liveness memo's count of probes whose
                   own login timed out starts over (LivenessProbeMemo.MaxTimedOutProbesInARow). */
                server.Liveness.RunCompleted();
            }

            return result.Rows;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        /* SqlClient can report a cancelled command as a SqlException. Every caller passes the service's stopping token, so only a
           stop lands here: a command or per-item timeout leaves the token uncancelled. */
        catch (Exception ex) when (ex is not OutOfMemoryException && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(ex.Message, ex, cancellationToken);
        }
        catch (DarlingXeSessionDeniedException ex)
        {
            /* #5378: the long-query session's create was denied (the login lacks ALTER ANY EVENT SESSION). A least-privilege
               choice an operator is entitled to make (#1823), so PERMISSIONS, the status every other denied source records,
               and not the SESSION_MISSING of a session that broke. The row is written on every sweep, so collection health
               keeps reading it; the line logs at Warning once and at Debug after, like the missing-session line (#4964). */
            _logger.Log(server.XeSessionMissingWarnings.TryMarkWarned(collectorName) ? LogLevel.Warning : LogLevel.Debug,
                "  [{Server}] {Collector} => insufficient permissions: {Message}",
                server.Config.DisplayName, collectorName, ex.Message);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message, fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (DarlingXeSessionMissingException ex)
        {
            /* The blocking/deadlock XE session is missing and couldn't be created — log a distinct
               SESSION_MISSING status the Stage 4 Capture Down self-alert reads. Non-fatal, like a
               permissions skip: log it and continue the rest of the sweep. RunXeTolerantAsync already
               classified this (wrapping an XE 297/15151/'XE session' into the distinct type), so this
               catch and the SqlException permissions filter below match disjoint types — their relative
               order is not load-bearing; it only needs to precede the general Exception catch (which would
               otherwise mislabel it ERROR). A non-XE 297 arrives as a plain SqlException and correctly
               hits the permissions filter.

               #3754: the second producer is the pre-dispatch check at the top of the try, for
               long_query_completions alone - the reconcile recorded that its session could not be created
               anywhere this run would read, so the run is classified here without opening a connection.
               Same type, same arm, same row shape; only the message's origin differs.

               #4964: this arm runs on every sweep for as long as the session cannot be ensured, and the row below is
               written on every one of them, on purpose, so collection health keeps reading SESSION_MISSING. The log line is
               what would repeat without end: the first failing run of a collector on this server logs it at Warning, and the
               runs after it log the same line at Debug, until a run of that collector succeeds (the clear after its run
               above). */
            _logger.Log(server.XeSessionMissingWarnings.TryMarkWarned(collectorName) ? LogLevel.Warning : LogLevel.Debug,
                "  [{Server}] {Collector} => XE session missing (capture down): {Message}",
                server.Config.DisplayName, collectorName, ex.Message);

            /* #8528: the last ensure of this capture's session failed with a transient error, so nothing is known about the session
               until its retry (DarlingXeSessions.TransientRetryInterval). The row below stands; the Capture Down self-alert holds its
               verdict for the collector until the retry has run, once per streak of SESSION_MISSING rows, so a retry that fails again
               fires. The hold is set before the row is written, so a pass that reads the row finds the hold. */
            if (IsCaptureSessionCollector(collectorName) && server.CaptureEnsure.IsTransientFor(collectorName))
            {
                server.CaptureSessionRestarts.TryHoldForRetry(collectorName);
            }

            await LogRunAsync(
                server, runtime, collectorName, "SESSION_MISSING", 0, runClock.ElapsedMilliseconds, 0, ex.Message, fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);

            return 0;
        }
        catch (Exception ex) when (AwsRoleConfigurationFault(ex) is { } assume)
        {
            /* #5452: the AWS role on this server cannot be used: the allow list does not list it, its partition is not the
               target's, or STS refused to hand it out. FIRST of the RDS arms, and ahead of every arm that reads the text of an
               AWS failure: an STS denial says "is not authorized to perform", which the log and Performance Insights arms
               below would read as the monitoring host's own IAM role missing a grant, and tell an operator to fix the wrong
               role. PERMISSIONS, like the other refused-source outcomes, with the exception's own message, which names the role
               ARN and whether an external ID is set and never the ID. Nothing was read this cycle. Written on every sweep so
               collection health keeps reading it. The other kinds (the host's credentials, no source identity, a transient
               STS failure) carry no operator-fixable setting and fall through to the general ERROR arm with the same message. */
            var roleNote = AwsRoleFaultNote(_logger, server.Config.DisplayName, collectorName, assume);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, roleNote,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (AzureMonitorPreconditionException ex)
        {
            /* #12299 part B: the Azure Monitor read cannot run until an operator fixes a setting (the stored resource id, its subscription
               on the allow list, the credential's role, the secret reference). Nothing was read and no row is written. PERMISSIONS, the
               status every health surface bands as a setup step with the stored sentence as the remedy, written on every sweep. The
               message names the failed check and never a secret or a token. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: the Azure Monitor read is not set up",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (GoogleCloudPreconditionException ex)
        {
            /* #13213: the same for a Google Cloud read. The message names the failed check and never a token or the credential file's content. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: the Google Cloud read is not set up",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (RdsEndpointMismatchException ex)
        {
            /* The host is not the endpoint AWS reports for the id parsed from it, or the target did not accept a fresh
               login, so no RDS or Performance Insights call was made for this target. PERMISSIONS, like the other
               refused-source outcomes, and the message names the host and the id (or the login). Written on every sweep
               so collection health keeps reading it. */
            _logger.LogWarning(ex is RdsTargetLoginException
                    ? "  [{Server}] {Collector} => PERMISSIONS: the target did not accept a fresh login"
                    : "  [{Server}] {Collector} => PERMISSIONS: the host does not match the endpoint AWS reports",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PgPlanCapturePreconditionException ex)
        {
            /* #8982: readiness says auto_explain is not loaded, so pg_plan_capture did not download the log. Recorded
               under EXTENSION_MISSING, the named skip the extension collectors write for a module that is not set up
               (#3240, #8913): every health surface already bands it as a setup step with the stored sentence as the
               remedy, and none counts it as a failure or a stale collector. Not SUCCESS, which reads as "no new
               plans" on a target that can never have one. Only the store's readiness row was read, so the time is
               storage time. */
            _logger.LogInformation("  [{Server}] {Collector} => {Status}: auto_explain is not loaded, so the log was not read",
                server.Config.DisplayName, collectorName, CollectorRuntimePrecondition.ExtensionMissingStatus);

            await LogRunAsync(
                server, runtime, collectorName, CollectorRuntimePrecondition.ExtensionMissingStatus, 0, 0, runClock.ElapsedMilliseconds,
                ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (RdsLogUnavailableException ex) when (ex.IsAuthorizationFailure)
        {
            /* #2633: the AWS call was DENIED, so nothing was read. Degraded to PERMISSIONS rather than
               ERROR for the same reason a 42501 from the pg_read_file route is — a least-privilege
               deployment is an expected state an operator can act on, and screaming every cycle about it
               would bury real faults — but it must NOT be recorded as a successful empty read, which is
               what returning zero rows used to make it.

               Only the authorization case lands here. A throttle, a failover or an endpoint that stopped
               resolving falls through to the general handler and stays loud, because a permanent-sounding
               status on a transient fault is how an outage gets read as a configuration choice. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: the RDS log API refused the call",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0,
                $"{ex.Message}. {RdsControlPlaneUnavailableException.RefusedIdentity(runtime.Config.AwsRoleKey is not null)} lacks a grant this source needs, which is "
                + "not a database grant: plan capture on managed PostgreSQL reads the server log through "
                + "the RDS API, so the role needs rds:DescribeDBInstances, rds:DescribeDBClusters, "
                + "rds:DescribeDBLogFiles and rds:DownloadDBLogFilePortion "
                + "on the target instance. Nothing was read this cycle: this is NOT 'no plans were "
                + "captured'.",
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PerformanceInsightsOffException ex)
        {
            /* #11768: Performance Insights is turned off on the instance, so there is no CPU or host memory to read. A setup choice,
               not a fault and not an IAM gap, so neither ERROR nor PERMISSIONS (whose sentence sends an operator to add grants the
               host's role already has). Recorded under EXTENSION_MISSING, the named skip every health surface already bands as a
               setup step with the stored sentence as the remedy, the way the plan-capture stand-down is (#8982). Written on every
               run so collection health keeps reading it; the service log carries one line when the server enters the state and one
               when a run reads again (the clear after the run above), and nothing on the cycles between. The time is the AWS
               fetch, so it is sqlMs. */
            if (server.PerformanceInsightsOff.TryEnter(collectorName))
            {
                _logger.LogInformation(
                    "  [{Server}] {Collector} => {Status}: Performance Insights is off on this instance, so what this collector reads from it is not collected until it is turned on",
                    server.Config.DisplayName, collectorName, CollectorRuntimePrecondition.ExtensionMissingStatus);
            }

            await LogRunAsync(
                server, runtime, collectorName, CollectorRuntimePrecondition.ExtensionMissingStatus, 0, runClock.ElapsedMilliseconds, 0,
                ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PiMetricsUnavailableException ex) when (ex.IsAuthorizationFailure)
        {
            /* #2719, same shape as the RdsLogUnavailableException handler above and for the same reason:
               the AWS call was DENIED, so no CPU reading was pulled this cycle, and that must read as
               PERMISSIONS rather than a SUCCESS row claiming PI was read and simply had nothing new. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: the RDS/PI API refused the call",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0,
                $"{ex.Message}. {RdsControlPlaneUnavailableException.RefusedIdentity(runtime.Config.AwsRoleKey is not null)} lacks a grant this source needs, which is "
                + (collectorName == "pg_wait_insights"
                    ? "not a database grant: waits by statement on Aurora read AWS Performance Insights, "
                      + "so the role needs rds:DescribeDBInstances, rds:DescribeDBClusters and "
                      + "pi:DescribeDimensionKeys on the target instance. pi:GetResourceMetrics, which the CPU read holds, does not cover it. "
                      + "Nothing was read this cycle: this is NOT 'there were no waits'. get_pg_wait_sampling keeps answering from the service's sampler."
                    : "not a database grant: instance CPU on managed PostgreSQL reads AWS Performance Insights, "
                      + "so the role needs rds:DescribeDBInstances, rds:DescribeDBClusters and "
                      + "pi:GetResourceMetrics on the target instance. Nothing was read this cycle: this is NOT "
                      + "'CPU is idle'."),
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (RdsControlPlaneUnavailableException ex) when (ex.IsAuthorizationFailure)
        {
            /* #12056: AWS refused a control-plane read, so no events were read this cycle. PERMISSIONS, the status every health surface bands
               as a setup step with the stored sentence as the remedy, and the sentence names the exact IAM actions. Not ERROR: a role short of
               one grant is an expected state an operator can act on, and every other collector of the server carries on. A throttle or a network
               fault is not a refusal, so it falls through to the general handler and stays loud. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: the RDS control plane refused the call",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", ex.RowsStored, runClock.ElapsedMilliseconds, 0,
                RdsControlPlaneUnavailableException.RemedyFor(ex.Message, ex.RequiredActions, runtime.Config.AwsRoleKey is not null),
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PgBouncerLoginException ex)
        {
            /* #12844: PgBouncer refused the console login. A setup step, so PERMISSIONS with the console's own text. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: {Message}",
                server.Config.DisplayName, collectorName, ex.Message);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PatroniSetupException ex)
        {
            /* #12875: the address is not Patroni's, or is another cluster's. A setup step, so PERMISSIONS with the fault's own text. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: {Message}",
                server.Config.DisplayName, collectorName, ex.Message);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PgLogTimezoneUnsupportedException ex)
        {
            /* #2993: this target's log_timezone is not UTC, so the lines in its server log are stamped in
               local time and cannot be stored against UTC. Both readers that assemble log entries through
               PgLogEntryAssembler (pg_log_events and pg_deadlocks) land here, which is why the message names
               the log, not deadlocks.

               PERMISSIONS for the same reason the PostgresException FeatureDisabled arm below is: none of
               the store's five statuses means "this target is configured in a way this source cannot be
               read under", so the non-fatal degradation bucket carries it and the MESSAGE is where the
               truth goes. It also earns that bucket on the merits — the cause is a setting on the
               monitored server, an operator can clear it, and CollectorRuntimePrecondition's PERMISSIONS
               arm already frames the condition as satisfiable and re-derives it on every read.

               Not ERROR: nothing is broken on the monitoring side, and a parameter group does not change
               because we shouted about it once a minute. Not a SUCCESS row with zero rows, which is what
               dropping the unusable blocks quietly would have produced — a target whose log is in the
               wrong zone reading as a target with no deadlocks.

               Both transports arrive here: the pg_read_file route throws out of the collector's ReadAsync,
               the RDS log-API route out of the ingestor's Extract.

               Both are the fetch under the slot rule at the stopwatch's declaration: pg_read_file is a
               target query, and the RDS log API is the AWS call that reaches the target's log (#9523). So
               the wall clock is sqlMs here whichever transport threw. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: the server log is stamped '{Zone}', not UTC",
                server.Config.DisplayName, collectorName, ex.ObservedZone);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PgLoggingCollectorOffException ex)
        {
            /* #3410's third state: logging_collector is off, so the target writes its log to stderr and
               there is no file for the pg_read_file route to read. Not 42501's missing grant and not
               58P01's missing file — neither a grant nor a path change can produce a file the server is
               not writing — so it takes the timezone arm's disposition for the timezone arm's reasons:
               PERMISSIONS, because it is a setting on the monitored server that an operator can change and
               CollectorRuntimePrecondition's arm already frames it as satisfiable and re-derived every
               cycle; not ERROR, because nothing is broken on the monitoring side and a deliberate logging
               destination does not change because we shouted about it once a cycle; not a SUCCESS row with
               zero rows, which would read as a server with no deadlocks and nothing slow. The message is
               the exception's own — it names the setting and the restart — which is the same
               not-collected-with-the-reason answer the store's own log read gives when its directory
               listing comes back empty.

               Unlike the timezone arm this one CAN name its slot: only the pg_read_file route returns the
               marker row — the RDS transport runs no SQL and its platform keeps the logging collector on —
               so the elapsed time is a target query and belongs in sqlMs. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: logging_collector is off, so the target writes no server log files",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PgNoStderrLogFileException ex)
        {
            /* #3997's narrower sibling to the arm above: logging_collector is ON, but log_destination
               carries no stderr format, so the shared tail's newest CTE excluded every file it saw as a
               csvlog/jsonlog sibling and there is nothing left for the pg_read_file route to read. Same
               disposition as PgLoggingCollectorOffException and for the same reasons — a setting on the
               monitored server, satisfiable and re-derived every cycle, not broken on the monitoring side,
               and a SUCCESS row with zero rows would read as a target with nothing to report rather than
               one this route cannot read at all. Same slot rule too: only the pg_read_file route produces
               this marker, so the elapsed time is a target query and belongs in sqlMs. */

            /* #4053 review L1: the cache said stderr-only, but no stderr-format file is left — the far more
               likely explanation is csvlog/jsonlog was just added and the cache has not caught up, not that
               log_destination emptied entirely. Drop the verdict so the next cycle re-probes instead of
               reading no stderr file (and, on the csvlog route, no rows) for up to an hour.

               #4053 review L1 (round 2): this marker is also thrown by pg_deadlocks and pg_plan_capture when
               they read the stderr tail (csvlog off, or a jsonlog-only target, which they don't read yet).
               Their no-stderr-file fault says nothing about a csvlog or jsonlog verdict, so it must not drop
               one. Gate on RoutedCollectors, the same set the runner
               keys the probe itself on, so only a collector this cache actually informs can invalidate it.

               #4053 a2 review W1: and only when the cached verdict said stderr-only. A missing stderr file
               contradicts that verdict and nothing else. On a jsonlog-only target the deadlock and plan
               collectors (still stderr readers) hit this arm every cycle, and clearing a jsonlog verdict there
               would re-probe the target on every routed run. */
            var cacheKey = DarlingCollectorRunner.ReadBinaryFileCacheKey(runtime);
            if (PgLogFormatCapability.RoutedCollectors.Contains(collectorName)
                && PgLogFormatCapability.CachedVerdictIsStderrOnly(cacheKey))
            {
                PgLogFormatCapability.Invalidate(cacheKey);
            }

            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: log_destination carries no stderr-format file for this target",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (AzureDatabaseGrantMissingException ex)
        {
            /* #10202: every Azure database this per-database collector read answered empty because the monitoring user lacks VIEW DEFINITION
               there (a database that did return rows is left alone, and a partial loss is a note on a SUCCESS run, as for any failed database).
               The grant is the monitored server's to give and the next run uses it, so PERMISSIONS, with the sentence that names the GRANT. */
            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: {Message}",
                server.Config.DisplayName, collectorName, ex.Message);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PgNoCsvlogFileException ex)
        {
            /* #4053 part a1b's own narrow state: pg_log_events is on the csvlog route (log_destination
               includes csvlog), logging_collector is on, but no .csv file has appeared under log_directory
               yet — most likely csvlog was only just added to the destinations and the syslogger has not
               rolled a file since the reload. Same disposition as PgNoStderrLogFileException and for the
               same reasons: a setting on the monitored server, satisfiable and re-derived every cycle, not
               broken on the monitoring side. Only the csvlog route produces this marker, so the elapsed
               time is a target query and belongs in sqlMs. */

            /* #4053 review L1: the cache said csvlog was one of the destinations, but no .csv file exists.
               The most likely explanation once the syslogger has had time to roll a file is that csvlog was
               REMOVED from log_destination since the cache checked — the exception's own message text
               ("was only just added") is aimed at the fresher case, but this fault is exactly the evidence a
               stale cache needs. Drop the verdict so the next cycle re-probes; a genuinely fresh csvlog
               addition simply gets the same true verdict back next time.

               #4053: every csvlog reader throws this marker (pg_log_events, pg_deadlocks and pg_plan_capture on
               the self-hosted route; the RDS ingestors on a stale csv listing). The RoutedCollectors gate is
               applied here too, for the same reason as the sibling arm above: one guard the cache trusts, not
               two that must agree by accident. */
            if (PgLogFormatCapability.RoutedCollectors.Contains(collectorName))
            {
                PgLogFormatCapability.Invalidate(DarlingCollectorRunner.ReadBinaryFileCacheKey(runtime));
            }

            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: no csvlog file has appeared for this target yet",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (PgNoJsonlogFileException ex)
        {
            /* #4053 part a2's own narrow state: pg_log_events is on the jsonlog route (log_destination
               includes jsonlog), logging_collector is on, but no .json file has appeared under log_directory
               yet — most likely jsonlog was only just added to the destinations and the syslogger has not
               rolled a file since the reload. Same disposition as PgNoCsvlogFileException and
               PgNoStderrLogFileException, and for the same reasons: a setting on the monitored server,
               satisfiable and re-derived every cycle, not broken on the monitoring side. Only the jsonlog
               route produces this marker, so the elapsed time is a target query and belongs in sqlMs. */

            /* Same #4053 review L1 reasoning as the csvlog arm above: the cache said jsonlog was one of the
               destinations, but no .json file exists — drop the verdict so the next cycle re-probes rather
               than reading no rows for up to an hour, gated on RoutedCollectors so only a collector this
               cache actually informs can invalidate it. */
            if (PgLogFormatCapability.RoutedCollectors.Contains(collectorName))
            {
                PgLogFormatCapability.Invalidate(DarlingCollectorRunner.ReadBinaryFileCacheKey(runtime));
            }

            _logger.LogWarning("  [{Server}] {Collector} => PERMISSIONS: no jsonlog file has appeared for this target yet",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, ex.Message,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (SqlException ex) when (ex.Number == 1222 && CollectorCatalog.YieldsOnLockTimeout(collectorName))
        {
            /* The 1-second LOCK_TIMEOUT guard doing its job (#1805): the snapshot sweep stepped aside
               instead of joining a blocking chain on the monitored server. Not a collection failure —
               the next sweep sees current state — so it records as YIELDED: its own status, excluded
               from the error counts that feed collector health, the daily health band, and the
               collection-failure self-alerts, and readable as evidence of lock contention on the
               TARGET rather than a monitoring fault. Same classification Lite applies — parity is the
               point. A 1222 from a collector without the guard flag falls through to the general
               catch below, unchanged. This filter and the permissions filter match disjoint
               conditions, so their relative order is not load-bearing; both only need to precede the
               general Exception catch. */
            _logger.LogInformation("  [{Server}] {Collector} => YIELDED - lock-timeout guard fired (target lock contention)",
                server.Config.DisplayName, collectorName);

            await LogRunAsync(
                server, runtime, collectorName, "YIELDED", 0, runClock.ElapsedMilliseconds, 0,
                $"Lock-timeout yield (SQL error #{ex.Number}): the short LOCK_TIMEOUT guard fired rather than waiting in a blocking chain. One snapshot sweep skipped; evidence of lock contention on the monitored server, not a monitoring failure.",
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        catch (SqlException ex) when (SqlServerPermissionErrors.IsPermissionDenied(ex.Number))
        {
            /* Same Azure explanation Lite appends (#1631): error 300 on Azure SQL Database is a service
               objective limit phrased as a permission denied on 'master', which reads as a missing GRANT
               and sends people looking for one that cannot be issued. Appended, so the raw error stays
               searchable. Parity is the point — a Darling operator gets the identical sentence Lite gives.
               8189 is sys.traces' own denial ("You do not have permission to run 'SYS.TRACES'", ALTER
               TRACE missing): a legitimate least-privilege choice (#1823) — ALTER TRACE is not read-only —
               so default_trace_events must degrade as PERMISSIONS, not scream ERROR every cycle.
               #2512: the number set moved to SqlServerPermissionErrors, shared with Lite's catch and
               with SqlServerTargetProvider.Classify, and gained 262 — "permission denied in database
               'tempdb'", the #2150 denial that used to record ERROR every cycle and is the reason
               tempdb_stats was gated off Azure SQL Database at all. */
            var message = ex.Message + AzureDmvPermissionHint.For(
                ex.Number, server.Runtime?.Target.IsAzureSqlDb == true, ex.Message);

            _logger.LogWarning("  [{Server}] {Collector} => insufficient permissions ({Number}): {Message}",
                server.Config.DisplayName, collectorName, ex.Number, message);

            await LogRunAsync(
                server, runtime, collectorName, "PERMISSIONS", 0, runClock.ElapsedMilliseconds, 0, message, fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        /* #2997: the database is read off the EXCEPTION first, falling back to the runtime's own. #2638
           added the database name to the ObjectMissing sentence precisely so an operator would not go
           looking in the wrong one - and for a RunsPerDatabase collector the runtime's field is the wrong
           one, because it holds whatever database the initial probe landed on rather than the database
           this fault came from. See CollectorFaultDatabase. */
        catch (PostgresException ex) when (
            PostgresFaultOutcome(
                ex,
                collectorName,
                CollectorFaultDatabase.For(ex, runtime.ConnectedDatabase),
                runtime.PgStatStatementsExtension,
                runtime.Target.IsAurora,
                runtime.Target.IsAzurePostgres,
                runtime.Target.IsAwsRds,
                runtime.Target.IsCloudSqlPostgres,
                runtime.Target.IsAlloyDb)
                is { Status: not "ERROR" } outcome)
        {
            /* PostgreSQL faults classified by SQLSTATE through the same ITargetProvider.Classify the
               engine seam already exposes, so the runner and the provider cannot disagree about what an
               error means.

               Without this the general catch below claimed every one of them, and a PERSISTENT condition
               would log ERROR every single cycle forever: pg_statement_stats against a database where the
               extension was never created (42P01), a source Aurora does not implement at all (0A000), a
               feature switched off in the parameter group (55006). Those are the exact PostgreSQL analogue
               of the 8189 sys.traces denial above, which degrades to PERMISSIONS for the same reason —
               it is a real, operator-actionable state, not a monitoring fault, and burying it in a
               once-a-minute error is how it gets ignored.

               The message says WHICH kind it is rather than leaving "PERMISSIONS" to imply a missing
               GRANT, following the AzureDmvPermissionHint precedent: the status is the store's
               non-fatal-degradation bucket, the text is where the truth goes. */
            var (status, explanation) = (outcome.Status, outcome.Explanation);

            /* #4051 review L1: a 42501 while the binary route is in use means that grant is gone, so the
               cached verdict must not outlive it by up to an hour. */
            DarlingCollectorRunner.ForgetStaleReadBinaryFileVerdict(collectorName, ex, runtime);

            /* #4251 round-1 review, M1: the real landing spot for a pg_server_config 42501 — PostgresFaultOutcome
               classifies SqlState 42501 PERMISSIONS for every collector (PostgresTargetProvider.Classify), so
               this fault never reaches the general catch below, and a call only in LogTailGeneralFault would
               never fire for it. Dropping the stale verdict here is what lets the next cycle re-probe instead
               of losing the whole pg_settings snapshot until the hour runs out. */
            DarlingCollectorRunner.ForgetStaleFileSettingsVerdict(collectorName, ex, runtime);

            if (status == "YIELDED")
            {
                _logger.LogInformation("  [{Server}] {Collector} => YIELDED - {Explanation}",
                    server.Config.DisplayName, collectorName, explanation);
            }
            else
            {
                LogPostgresFault(server.Config.DisplayName, collectorName, status, ex.SqlState, explanation);
            }

            await LogRunAsync(
                server, runtime, collectorName, status, 0, runClock.ElapsedMilliseconds, 0, explanation, fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken);
            return 0;
        }
        /* yieldsOnLockTimeout: false is deliberate, and matches the general catch below rather than the
           PostgresException arm above. That flag only ever decides the 55P03 branch inside Classify, so it
           cannot change a CommandTimeout answer - passing the collector's real value here would read as
           though the yield question were relevant to this filter, and it is not. Both of the plain-Exception
           filters in this method ask a single narrow question of the classifier and pass false for the same
           reason; the SQLSTATE arm passes the real value because it dispatches on the whole fault map,
           55P03 included. */
        catch (Exception ex) when (
            server.Runtime?.Target.Engine == CollectorTargetEngine.PostgreSql
            /* The arm may only claim what the filter guarantees. Classify's first branch answers
               CommandTimeout for ANY TimeoutException, and EnumeratedCollectorDriver.ItemBudgetException
               throws a BARE one for the in-process per-item wall-clock budget - a monitoring-side cut
               that never reached the database and has nothing to do with Npgsql. Without this term the
               authored sentence below would tell an operator that Npgsql cancelled a read mid-stream
               about a budget this service abandoned on its own. Latent today, because no PostgreSQL
               collector declares PerItemWallClockBudget, which is exactly the kind of "true when written"
               that stops being true without anyone revisiting the sentence.

               NpgsqlException covers BOTH real deadlines and only those: PostgresException derives from
               it (verified against Npgsql 10.0.3), so SQLSTATE 57014 still lands here, while the bare
               TimeoutException falls through to the general catch - which classifies it CommandTimeout
               too, so it still forces no reprobe, and now reports the budget's own message and the real
               elapsed time rather than a borrowed narrative. */
            && ex is NpgsqlException
            /* #3111: and NOT a write to the STORE. The engine term above was standing in for "this fault
               came from reading the target", and for a store write that proxy is simply false — the store
               connection is Npgsql whatever the target's engine is, so a COPY timeout satisfies both terms
               above and lands here. Observed on a real fault: a start-phase COPY timeout under store-side
               contention arrives as an NpgsqlException wrapping a TimeoutException, classifies
               CommandTimeout, and reached this arm.

               What it then got was the client-side sentence below, whose remedy is target-read-specific:
               "Npgsql cancelled the read mid-stream ... the work asked for does not fit the deadline ...
               shrinking the work is the right one." Shrinking a read is not the remedy for a COPY blocked
               on a store-side lock, and a confident wrong instruction is worse than a vague one because an
               operator acts on it.

               #3095's phase axis is the discriminator this filter lacked: a recorded phase is only ever
               written by a COPY into the store, so it identifies a store write BY CONSTRUCTION rather than
               by inference. Excluded here rather than given a store-side sentence of its own, so that one
               fault reports one way: the general arm below already renders the phase into both the app log
               and the collection_log row, and it is where this same fault already lands on a SQL Server
               target. A second authored sentence would make the identical store fault read differently
               depending on the monitored target's engine, which the store write has nothing to do with.

               Only the PROVEN population moves. An unstamped fault keeps #2997's sentence, so the post-COPY
               dimension flush and commit (#1767) are still described as target reads — see
               IsProvenStoreWrite for why that residual is the affordable direction. */
            && !CollectorFaultCopyPhase.IsProvenStoreWrite(ex)
            && PostgresTargetProvider.Instance.Classify(ex, yieldsOnLockTimeout: false)
               == CollectorTargetFault.CommandTimeout)
        {
            /* #2997: a PostgreSQL deadline, authored rather than left as transport text.
               pg_index_bloat died here eleven consecutive times reporting only "Exception while
               reading from stream" — seven words, no collector, no database, no duration — which is
               indistinguishable from a dropped socket and was read as one twice.

               Deliberately AFTER the PostgresException arm above and not merged into it: this arm has
               to catch a plain Exception, because a client-side deadline normally arrives as an
               NpgsqlException wrapping a TimeoutException, carrying no SQLSTATE for a SQLSTATE map to
               switch on. Normally, not always — Npgsql enforces its deadline by sending a CancelRequest,
               so the server's 57014 error response can arrive before the stream tears and OUR deadline
               then surfaces as a PostgresException. A 57014 reaches the arm above first, where
               PostgresFaultOutcome maps it to ERROR and so declines it, which is what lets both shapes
               land here. Which one arrives is a RACE, so the exception's type cannot be what tells the
               two deadlines apart, and neither can the SQLSTATE that three unrelated producers share:
               CollectorFaultCancelOrigin reads what the server actually said.

               NO reprobe, and that is the same care the general catch takes: the provider classifies
               this CommandTimeout rather than ConnectionFatal precisely so a slow statement cannot
               force a reconnect and turn a tuning problem into a reconnect storm. ConnectionFatal is
               left to the general catch below, which is where the reprobe lives; classifying it here
               would take the reprobe away and re-create the bug that arm exists to fix. */
            var elapsedMs = runClock.ElapsedMilliseconds;
            var explanation = PostgresTimeoutExplanation(
                collectorName,
                /* Off the exception, not the runtime: pg_index_bloat fans out per database and opens its
                   own connection for each, so the runtime's initial-probe database is not the one that
                   ran out of time. Naming the wrong database confidently is worse than naming none. */
                CollectorFaultDatabase.For(ex, runtime.ConnectedDatabase),
                elapsedMs,
                /* Off the exception for the same reason, one line on: the machine whose deadline fired is
                   read from what the server actually said, not inferred from the SQLSTATE - which is
                   shared by the target's statement_timeout, an external cancel and our own. Naming the
                   wrong MACHINE confidently is the same defect as naming the wrong database, and this
                   arm's whole job is to be the row an operator acts on. */
                CollectorFaultCancelOrigin.For(ex));

            _logger.LogError("  [{Server}] {Collector} => ERROR (timeout): {Message}",
                server.Config.DisplayName, collectorName, explanation);

            /* #8891: a statement that ran out of time counts toward the repeat-failure backoff, so one that times out on every
               run stops holding up the collectors after it for its whole deadline each interval. */
            await LogRunAsync(
                server, runtime, collectorName, "ERROR", 0, elapsedMs, 0, explanation,
                fanout: null, phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken,
                timedOut: true);
            return 0;
        }
        catch (Exception ex)
        {
            /* #3095: the COPY phase is named when the fault carries one. This arm is where a collector's
               binary COPY into the STORE lands, on EITHER engine, and that uniformity is deliberate: it
               reaches neither the SQLSTATE arm above (it is not a PostgresException) nor the
               PostgreSQL-target timeout arm (#3111 excludes a proven store write from it, since the store
               connection is Npgsql whatever the target's engine is and the fault would otherwise satisfy
               that arm's every term on a PostgreSQL target). "Exception while reading from stream" is all
               it said: the two COPY phases carry separate deadlines and produce that same string, so the
               message could not say which of them had been reached.

               Computed once and used for BOTH the app log and the collection_log row, because the stored
               row is the instrument any measurement of this population reads; naming the phase only in the
               app log would leave the store's own error rows as ambiguous as they are today.

               Total by construction: a fault with no phase — which is every fault that is not a COPY —
               gets the very string it has now, with nothing allocated. That matters here specifically,
               because this arm is also the OutOfMemoryException landing pad. */
            var message = CollectorFaultCopyPhase.Describe(ex);

            /* #4046 part 1c: a planted byte on a log-tail read keeps ERROR, with its own sentence, and drops a
               stale pg_read_binary_file verdict so a grant made in answer takes effect next cycle. */
            message = LogTailGeneralFault(ex, collectorName, runtime) ?? message;

            _logger.LogError("  [{Server}] {Collector} => ERROR: {Message}",
                server.Config.DisplayName, collectorName, message);

            /* #5003: the first failure of each kind from a collector since the service started is written once more
               with its full text, so the next "Collection was modified" (or any other fault in our own code) names the
               frame that threw. The line above stays as it is for every failure, and so does the collection_log row.

               The text goes into the message rather than only onto the exception object: the file log renders an
               exception it is handed as "Type: Message" and drops the stack (DarlingFileLoggerProvider.Log), and the
               file is the log an operator reads. An OutOfMemoryException is never given one - this arm is its landing
               pad, and building the text allocates.

               The ERROR (timeout) arm above is deliberately left alone. Its filter admits only an NpgsqlException that
               the provider classifies as a command timeout, so its cause is a deadline by construction, the authored
               sentence already names the collector, the database, the elapsed time and the side whose deadline fired,
               and a stack there would be Npgsql's read frames. A bug in our own code cannot reach it. */
            if (_collectorFaultStacks.TakeFirst(collectorName, ex) is { } faultText)
            {
                /* The console, journal and Event Log providers print the whole exception they are handed, with the text AWS
                   sent for a rejected credential, so that one goes to the log as faultText alone (#14314). */
                _logger.LogError(RdsControlPlaneUnavailableException.RejectedCredentialCode(ex) is null ? ex : null,
                    "  [{Server}] {Collector} => ERROR detail: first {ExceptionType} from this collector since the service "
                    + "started, with its full text so the frame that threw is on record. Later failures of this kind log "
                    + "the one line only.{FullText}",
                    server.Config.DisplayName, collectorName, ex.GetType().Name, Environment.NewLine + faultText);
            }

            /* A dead connection poisons every collector — force a reconnect + reprobe. The Postgres arm
               matters as much as the SQL Server one and is deliberately NARROWER than "any
               PostgresException": a cancelled statement (57014) is not a dead socket whichever side
               cancelled it, and dropping the connection over one would turn a tuning problem into a
               reconnect storm. Only the 08 class and the shutdown/unavailability codes qualify, which is
               exactly what the provider's ConnectionFatal means. */
            /* #4710: a SQL Server command timeout (number -2) no longer drops the runtime by itself. The
               connection is still good, and the reconnect re-ran the Extended Events setup and every on-load
               snapshot, so one slow statement cost a stressed server 75 s or more of collection, alerts and
               analysis. ShouldDropRuntimeAsync settles a timeout with a probe on a fresh connection and drops
               only when the probe fails (a pre-login timeout on a hung server is also -2). Class 20+ still
               drops at once. The probe goes through the server's LivenessProbeMemo, so the timeouts a stressed
               server raises close together share one probe login instead of each opening its own against it.
               A probe whose own login times out counts the server alive, because under thread-pool starvation
               the sessions already open answer while new logins wait, but only
               LivenessProbeMemo.MaxTimedOutProbesInARow times in a row: every collector run opens a fresh login,
               so a hung or black-holed server times out every probe the same way and would otherwise never be
               dropped. A run that completes (the success path above) or a probe that logs in ends the streak.
               The PostgreSQL arm keeps its rule: ANY exception on a PostgreSQL target, not just a
               PostgresException, because a dead socket surfaces as a plain NpgsqlException with no SQLSTATE, and
               the provider already classifies that as ConnectionFatal. */
            /* The probe's result is kept here for the log below, not read back from the memo: another run's drop may
               have cleared the memo while this probe was in flight (#7851). */
            LivenessProbeResult? probeResult = null;
            var dropped = await ConnectionFaultDisposition.ShouldDropRuntimeAsync(
                    ex,
                    server.Runtime,
                    async (probed, token) =>
                    {
                        var result = await server.Liveness.ProbeWithResultAsync(
                            probed, LivenessProbeOverride ?? ConnectionFaultDisposition.ProbeFreshConnectionAsync, DateTime.UtcNow, token)
                            .ConfigureAwait(false);
                        probeResult = result;
                        return result.Alive;
                    },
                    cancellationToken);
            if (dropped)
            {
                server.Runtime = null;
                server.Liveness.Clear();
                server.NextConnectAttempt = DateTime.UtcNow.AddSeconds(60);
                _logger.LogWarning("[{Server}] Connection-level failure — will reconnect", server.Config.DisplayName);
            }
            else if (ex is SqlException { Number: -2 })
            {
                if (probeResult is { Stale: true } stale)
                {
                    _logger.LogInformation(
                        "[{Server}] {Collector} timed out, and the liveness probe {ProbeOutcome}, but another run already dropped and reset the connection — nothing more to do (#7851)",
                        server.Config.DisplayName, collectorName,
                        stale.Outcome == LivenessProbeOutcome.TimedOut ? "timed out" : "logged in");
                }
                else if (probeResult is { Outcome: LivenessProbeOutcome.TimedOut } timedOut)
                {
                    _logger.LogInformation(
                        "[{Server}] {Collector} timed out, and so did the liveness probe's own login — keeping the connection, since open sessions answer while new logins wait; probe {Streak} of {Limit} in a row to time out (#4710)",
                        server.Config.DisplayName, collectorName, timedOut.TimedOutInARow, LivenessProbeMemo.MaxTimedOutProbesInARow);
                }
                else
                {
                    _logger.LogInformation(
                        "[{Server}] {Collector} timed out, but a fresh connection answered — keeping the connection (#4710)",
                        server.Config.DisplayName, collectorName);
                }
            }

            /* Best-effort store write (#1556): this is also the OutOfMemoryException landing pad (OOM is an
               Exception and no earlier catch claims it), and under an OOM this handler's own LogCollectionAsync
               allocation can itself fail. A throw HERE would fault the fire-and-track body task instead of being
               the isolated, already-logged ERROR above — so swallow a secondary failure (nothing is allocated in
               the catch, to stay safe under the very condition it guards against). The LogError above already
               recorded the fault to the app log, so no signal is lost. */
            try
            {
                /* #2997 item 3: the run's real elapsed time, not the literal zero this arm used to
                   store. duration_ms is sqlMs + storageMs, so three zeros made every failure look
                   instantaneous — a 300-second timeout and a refused connection stored the identical
                   row, and the number that separates them is the only one an operator needs first.
                   Read from the stopwatch rather than from the exception, because most faults carry
                   no duration at all.

                   #5813: the fan-out comes off the exception, where the runner's all-failed rethrow put it, so a
                   one-database server whose Query Store read timed out names that database in slowest_item with
                   the budget as slowest_item_ms. Null for every fault that carries none, as before.

                   #8891: see IsBackoffTimeout for which faults here count toward the repeat-failure backoff. */
                await LogRunAsync(
                    server, runtime, collectorName, "ERROR", 0, runClock.ElapsedMilliseconds, 0, message, fanout: CollectorFaultFanout.For(ex), phases: null, drain: null, fetchPhases: null, sweepPeerMaxMs: peerMaxAtDispatchMs, _logger, cancellationToken,
                    timedOut: IsBackoffTimeout(ex, dropped));
            }
            catch
            {
                /* Intentionally empty — see the comment above. Do not add logging here; it must not throw. */
            }

            return 0;
        }
    }

    /// <summary>
    /// Wrapper for every collector fired detached from <see cref="RunDueCollectorsAsync"/>'s sequential body (#2717).
    /// <see cref="RunOneAsync"/>'s catch-all contains every fault but cancellation, so this only keeps a shutdown-time
    /// <see cref="OperationCanceledException"/> from surfacing as an unobserved task exception.
    /// </summary>
    private async Task RunDetachedAsync(
        ServerLoopState server, DarlingCollectorRunner runner, string collectorName, int? peerMaxAtDispatchMs, CancellationToken cancellationToken,
        bool detachedDaily = false, RunTimeHandOff? runTimeHandOff = null, DateTime? dueUtc = null)
    {
        try
        {
            await RunOneAsync(server, runner, collectorName, peerMaxAtDispatchMs, cancellationToken, detachedDaily, runTimeHandOff, dueUtc: dueUtc);
        }
        catch (OperationCanceledException)
        {
            /* Shutdown — expected, and safe to abandon: every collector detached this way is picked
               specifically for having no wall-clock-derived window (query_store's is watermark-driven,
               #1960; plan_correction re-reads the live DMV set whole on every pass), so a run dropped
               here resumes correctly — from the same watermark, or by re-reading the current set — on
               the next start.

               #4938: a daily run is the same. It reads the target as it is now (a delta-family collector
               cannot be scheduled this slowly, see CollectorDeltaCalculator.MaxDeltaFrequencyMinutes), and
               a run dropped here wrote no row, so the next start seeds it overdue from its last-run mark
               and runs it promptly. A run still waiting for a permit ends here too: the wait is on this
               same token. */
        }
    }

    /// <summary>
    /// A blocking/deadlock XE session is missing or inaccessible, so the reader returned no events.
    /// <see cref="RunXeTolerantAsync"/> throws it and <see cref="RunOneAsync"/> logs a <c>SESSION_MISSING</c> collection_log
    /// status, which the Capture Down self-alert reads. A SUCCESS row would look like an idle session.
    /// </summary>
    private sealed class DarlingXeSessionMissingException : Exception
    {
        public DarlingXeSessionMissingException(string message, Exception inner) : base(message, inner) { }

        /// <summary>
        /// #3754: the reconcile-side case where the session could not be CREATED and the exception was caught earlier in
        /// <c>ReconcileLongQueryTraceAsync</c>. Only its message survives, on <see cref="ServerLoopState.LongQueryTraceFault"/>.
        /// </summary>
        public DarlingXeSessionMissingException(string message) : base(message) { }
    }

    /// <summary>
    /// #5378: the reconcile's kept failure to create the long-query session was a permission denial. Only its message
    /// survives to the run, like <see cref="DarlingXeSessionMissingException"/>; the run records PERMISSIONS for it.
    /// </summary>
    private sealed class DarlingXeSessionDeniedException : Exception
    {
        public DarlingXeSessionDeniedException(string message) : base(message) { }
    }

    /// <summary>
    /// #8528: the read of a capture collector (deadlocks, blocked_process_report, attention) starts a stopped session before
    /// any row is written. A missing session runs <see cref="EnsureAlwaysOnXeSessionsAsync"/> once, reads again and notes the
    /// gap. No ensure if this run already did one, its ensure has a retry pending, or
    /// <see cref="CaptureSessionRestarts.TryBeginReadEnsure"/> refuses. A still unreadable session records SESSION_MISSING so
    /// Capture Down fires. An ensure fault records PERMISSIONS for a refusal, SESSION_MISSING otherwise.
    /// </summary>
    /// <summary>#8528: the note on the row of a capture run whose ensure at its read started the stopped session.</summary>
    internal const string SessionStartedAtReadNote =
        "The session was stopped and was started before this read; events between the stop and this start were not captured.";

    /// <summary>
    /// #8528: records that an ensure in this collector's own run completed, left no failure for it and started nothing, and the read
    /// still found the session stopped. Only then may the Capture Down detail say the service's check found nothing to start.
    /// </summary>
    private static void NoteCaptureCheckedAfterMissingRead(ServerLoopState server, string collectorName, bool ensured)
    {
        var outcome = server.CaptureEnsure;
        if (ensured && !outcome.IsTransientFor(collectorName) && !outcome.Started.Contains(collectorName))
        {
            server.CaptureSessionRestarts.NoteCheckedAfterMissingRead(collectorName);
        }
    }

    private static async Task<CollectorRunResult> RunXeTolerantAsync<TRow>(
        ICollectorDefinition<TRow> definition, DarlingCollectorRunner runner, ServerRuntime server, CancellationToken cancellationToken)
    {
        try
        {
            return await runner.RunAsync(definition, server, cancellationToken);
        }
        catch (SqlException ex) when (ex.Number == 297 || ex.Number == 15151 || ex.Message.Contains("XE session"))
        {
            /* XE session not found or not accessible. Lite swallows this to zero rows, but a headless
               service (like the Dashboard) must surface it: raise it as a distinct SESSION_MISSING
               collection_log status so the Stage 4 Capture Down self-alert can detect that blocking/
               deadlock capture is non-functional. RunOneAsync catches this and continues the sweep, so
               collection is still tolerant — only the logged status differs from a real zero-row success. */
            throw new DarlingXeSessionMissingException(ex.Message, ex);
        }
    }
}
