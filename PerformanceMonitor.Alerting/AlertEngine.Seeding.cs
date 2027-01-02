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
    /// <summary>#5715 part B: the history reader that seeds <see cref="TierEscalation"/> across a restart; null leaves the tier in-memory only.</summary>
    private readonly Func<EscalationSeedQuery, CancellationToken, Task<AlertSeverityLevel?>>? _escalationSeedReader;

    private readonly (string Metric, string ResolutionTitle, bool CountMuted, bool TierlessRowIsWarning, TierEscalation Escalation)[] _escalationSeedFamilies;

    /// <summary>#7068: the history reader that tells an alert its incident is already open after a restart; null leaves that state in
    /// memory only.</summary>
    private readonly Func<OpenFireQuery, CancellationToken, Task<AlertHistoryStanding>>? _openFireReader;

    /// <summary>
    /// #7068: the fire row of an incident open when this engine started, read on the first sweep, with or without the condition. Without
    /// it a restart mid-condition would write a fresh history row and send again. <c>Fire</c> is null when no open fire is known, and
    /// <c>Read</c> is false when the read failed. The caller applies it only when it names the volume or database being judged.
    /// </summary>
    private async Task<(bool Read, AlertHistoryFire? Fire)> ReadStandingFireAsync(
        string key, string metric, string resolutionTitle, DateTime now, CancellationToken ct)
    {
        var standing = await ReadStandingAsync(key, metric, resolutionTitle, ct);
        var fire = standing?.NewestOpen();
        NoteIfOld(key, metric, fire, now);
        return (standing is not null || _openFireReader is null, fire);
    }

    /// <summary>An open fire older than this, whose condition is gone at the first look, ended long ago: its clear is not sent.</summary>
    private static readonly TimeSpan OldOpenFireAge = TimeSpan.FromDays(7);

    /* True: taken over from an old fire, and no check of this process has seen the condition. False: one has, also before a late history read. */
    private readonly ConcurrentDictionary<(string Key, string Metric, string? Subject), bool> _oldUnconfirmed = new();

    /// <summary>Call for every fire taken over from the history. The checks call <see cref="ConfirmStanding"/> when the condition
    /// stands, and end the alert through <see cref="ClearTakenOverAsync"/>.</summary>
    private void NoteIfOld(string key, string metric, AlertHistoryFire? fire, DateTime now, string? subject = null)
    {
        if (fire is not null && now - fire.FireAtUtc > OldOpenFireAge)
        {
            _oldUnconfirmed.TryAdd((key, metric, subject), true);
        }
    }

    private void ConfirmStanding(string key, string metric, string? subject = null) =>
        _oldUnconfirmed[(key, metric, subject)] = false;

    /// <summary><see cref="ClearAsync"/>, but for an old alert whose condition never stood in this process it only writes the history
    /// row. Without that row every later start would take a new breach for the old, already told one.</summary>
    private async Task ClearTakenOverAsync(AlertResolution resolution, bool suppressed, DateTime now, CancellationToken ct)
    {
        var id = (resolution.ServerKey, resolution.MetricName, resolution.Subject);
        if (_oldUnconfirmed.TryUpdate(id, false, true))
        {
            /* The old fire must not answer for a later alert that reached nobody. */
            _clearedSinceStart[id] = true;
            await NotifyResolutionAsync(resolution with { ReachedNobody = true }, ct);
            return;
        }

        await ClearAsync(resolution, suppressed, now, ct);
    }

    /// <summary>#7068: the same read as <see cref="ReadStandingFireAsync"/> with every fire and clear row, for the alerts that judge
    /// each file or plan by its own row (<see cref="AlertHistoryStanding.OpenFor"/>). Null on no reader or a failed read.</summary>
    private async Task<AlertHistoryStanding?> ReadStandingAsync(
        string key, string metric, string resolutionTitle, CancellationToken ct, bool countMuted = true, bool onlyReached = false)
    {
        if (_openFireReader is null)
        {
            return null;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            return await _openFireReader(new OpenFireQuery(key, metric, new[] { resolutionTitle }, _engineStartUtc, countMuted, onlyReached), ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Could not read the open {Metric} incident from alert history for {ServerKey} after {ElapsedMs} ms; a standing condition may be announced again after this restart: {Message}", metric, key, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "standing incident seed", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /// <summary>#7068: the metrics (with their server key) whose history has been read at the start, or has seen the condition clear, this process.</summary>
    private readonly ConcurrentDictionary<string, bool> _observationGuardSeeded = new(StringComparer.Ordinal);

    /// <summary>
    /// #7068: the history of an alert, once per process, else null. Without it a restart reads the standing condition as news.
    /// A failed read does not count, so the next check reads again.
    /// </summary>
    private async Task<AlertHistoryStanding?> ReadFirstAnsweredStandingAsync(
        string key, string metric, string resolutionTitle, CancellationToken ct, bool countMuted = true)
    {
        var guard = metric + "|" + key;
        if (_observationGuardSeeded.ContainsKey(guard))
        {
            return null;
        }

        var standing = await ReadStandingAsync(key, metric, resolutionTitle, ct, countMuted);
        if (standing is not null)
        {
            _observationGuardSeeded.TryAdd(guard, true);
        }

        return standing;
    }

    /// <summary>#7068: the condition did not stand on this sweep, so a row left open in the history from before this process
    /// is not its own (a clear while the service was down writes none).</summary>
    private void NoteObservationClear(string key, string metric) =>
        _observationGuardSeeded.TryAdd(metric + "|" + key, true);

    /// <summary>#7068: true when the fire row's context carries the dedup key of the volume or database now being judged.</summary>
    private static bool FireNamesIncident(AlertHistoryFire fire, IReadOnlyList<AlertIncident> incidents) =>
        incidents.Count > 0 && AlertContextSerializer.ContextJsonContainsDedupKey(fire.ContextJson, incidents[0].DedupKey);

    /* ---------------- watermark seeding (#1145) ---------------- */

    /// <summary>
    /// Per-key twin of Lite's <c>SeedEdgeTriggerWatermarksAsync</c>: loads the persisted failed-job watermark before the server's
    /// first sweep so a restart does not re-fire events in the rolling window. The count watermarks are seeded by
    /// <see cref="EnsureCountWatermarksSeededAsync"/> (#7295).
    /// </summary>
    private async Task EnsureWatermarksSeededAsync(string key, CancellationToken ct)
    {
        /* #7295: each of these seeds is marked done only after its own load worked (a row or no row). A load that cannot read the
           store leaves its step open, the check that depends on it skips this sweep, and the load is tried again on the next. */
        await SeedStepAsync(key, FailedJobSeedStep, "failed-job watermark", async () =>
        {
            var failedJob = await _stateStore.LoadFailedJobWatermarkAsync(key);
            if (failedJob.HasValue)
            {
                _lastAlertedFailedJob[key] = failedJob.Value;
            }
        }, ct);

        /* #3282: the CPU persistence gate's record, seeded here for the same reason the watermarks
           are, so the first post-restart sweep knows an incident is already open (and does not
           re-announce it) and resumes the streak instead of restarting it. A store with no row hands
           back null and the subject starts at AlertPersistenceRecord.Initial, which is also what a
           host with no persistence gets; either way the gate arms from zero rather than misfiring. */
        await SeedStepAsync(key, CpuSeedStep, "CPU persistence record", async () =>
        {
            var cpuPersistence = await _stateStore.LoadAlertPersistenceAsync(key, CpuPersistenceMetric);
            if (!cpuPersistence.HasValue)
            {
                return;
            }

            _cpuPersistence[key] = cpuPersistence.Value;

            /* An incident that was ALREADY OPEN gets its cooldown clock stamped as if it had just been
               announced. The persisted Firing bit stops the gate producing a second rising edge, but
               the cooldown dictionaries are in-memory by design (see their field comment), so an empty
               clock plus a still-breaching condition would deliver the standing-condition REMINDER on
               the first post-restart sweep: an identical High CPU message seconds after a restart,
               which is a re-announcement whatever it is called internally. Stamping makes the
               reminder wait a full cooldown, which is what an operator who already has the incident
               open would expect. Nothing can be lost: if the condition is still breaching when the
               cooldown elapses the reminder fires then, and if it cleared while the service was down
               the first ClearSamples clear samples resolve it. */
            if (cpuPersistence.Value.State.Firing)
            {
                _lastCpuAlert[key] = _utcNow();
                _cpuRestoredOpen[key] = true;

                int? openedMinutes = null;
                var openedClock = Stopwatch.StartNew();
                try
                {
                    openedMinutes = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, CpuIncidentOpenedMetric);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    /* #7295: the load throws on a failed read now. A missing opened time was always survivable (the incident then
                       reads as opened at its first sweep here), and it must not cost the CPU record already restored above. */
                    _logger?.LogError(ex, "Could not read when the CPU incident for {ServerKey} opened after {ElapsedMs} ms: {Message}", key, openedClock.ElapsedMilliseconds, ex.Message);
                    _readFailures?.RecordReadFailure(key, "CPU incident opened-time seed", openedClock.ElapsedMilliseconds);
                }

                if (openedMinutes is > 0)
                {
                    _cpuIncidentOpenedUtc[key] = DateTime.UnixEpoch.AddMinutes(openedMinutes.Value);
                }
            }
        }, ct);

        /* #3653 (A5): the tempdb Space gate's record: the same seed, the same cooldown stamp on an
           already-open incident, for the same reasons the CPU block above states; a second metric name
           is a second row in the same (server, metric) table, so nothing new is stored and no rung was
           needed. */
        await SeedStepAsync(key, TempDbSeedStep, "tempdb space persistence record", async () =>
        {
            var tempDbPersistence = await _stateStore.LoadAlertPersistenceAsync(key, TempDbSpacePersistenceMetric);
            if (tempDbPersistence.HasValue)
            {
                _tempDbPersistence[key] = tempDbPersistence.Value;
                if (tempDbPersistence.Value.State.Firing)
                {
                    _lastTempDbSpaceAlert[key] = _utcNow();
                    _restoredOpen[(key, TempDbSpacePersistenceMetric)] = true;
                }
            }
        }, ct);

        /* #8881: the TempDB Log Space gate's record, seeded the same way under its own metric name: a second row in the same
           (server, metric) table, so nothing new is stored and no rung was needed for the state. */
        await SeedStepAsync(key, TempDbLogSeedStep, "tempdb log space persistence record", async () =>
        {
            var tempDbLogPersistence = await _stateStore.LoadAlertPersistenceAsync(key, TempDbLogSpacePersistenceMetric);
            if (tempDbLogPersistence.HasValue)
            {
                _tempDbLogPersistence[key] = tempDbLogPersistence.Value;
                if (tempDbLogPersistence.Value.State.Firing)
                {
                    _lastTempDbLogSpaceAlert[key] = _utcNow();
                    _restoredOpen[(key, TempDbLogSpacePersistenceMetric)] = true;
                }
            }
        }, ct);

        /* #8882: the TempDB Growth Won't Fit gate's record, seeded the same way under its own metric name: another row in the same
           (server, metric) table, so nothing new is stored and no rung was needed for the state. */
        await SeedStepAsync(key, TempDbGrowthFitSeedStep, "tempdb growth fit persistence record", async () =>
        {
            var growthFitPersistence = await _stateStore.LoadAlertPersistenceAsync(key, TempDbGrowthFitPersistenceMetric);
            if (growthFitPersistence.HasValue)
            {
                _tempDbGrowthFitPersistence[key] = growthFitPersistence.Value;
                if (growthFitPersistence.Value.State.Firing)
                {
                    _lastTempDbGrowthFitAlert[key] = _utcNow();
                    _restoredOpen[(key, TempDbGrowthFitPersistenceMetric)] = true;
                }
            }
        }, ct);

        /* #3653 (A5, Q4): the Blocking Wait Time gate's record: the third row under the third metric name,
           same seed, same cooldown stamp on an already-open incident, same reasons. */
        await SeedStepAsync(key, BlockingWaitSeedStep, "blocking wait persistence record", async () =>
        {
            var blockingWaitPersistence = await _stateStore.LoadAlertPersistenceAsync(key, BlockingWaitPersistenceMetric);
            if (blockingWaitPersistence.HasValue)
            {
                if (blockingWaitPersistence.Value is { State: { Firing: false, ConsecutiveBreaches: > 0 }, LastObservedSampleUtc: { } counted }
                    && await _stateStore.LoadIncidentOccurrencesAsync(key, BlockingWaitDatabasesMetric) is { Count: > 0 } databases
                    /* The count and the list are two writes: a list of an earlier snapshot says nothing about this one. */
                    && databases.Values.All(d => d.LastObservedUtc == counted))
                {
                    _lastBlockingWaitBreach[key] = new BlockingWaitBreach(counted, databases.Keys.ToList(), Saved: true, Restored: true);
                }

                _blockingWaitPersistence[key] = blockingWaitPersistence.Value;
                if (blockingWaitPersistence.Value.State.Firing)
                {
                    /* Its databases are not saved. */
                    _openEventSources[(key, BlockingWaitPersistenceMetric)] =
                        [new AlertEventSource([], 1, DateTime.MinValue, _utcNow(), WorstWaitMs: long.MaxValue, Unknown: true)];
                    _lastBlockingWaitAlert[key] = _utcNow();
                    _blockingWaitAnnounced[key] = true;
                    _restoredOpen[(key, BlockingWaitPersistenceMetric)] = true;
                }
            }
        }, ct);
    }

    /// <summary>
    /// #7295: runs one seed load and marks the step done only when it worked. An unreadable store leaves the step open and the
    /// dependent check skips the sweep (<see cref="IsSeeded"/>). The <see cref="SeedLoadCap.MaxFailedLoads"/>th failure in a row
    /// marks it done with nothing loaded (at worst one duplicate page). Only cancellation propagates.
    /// </summary>
    private async Task SeedStepAsync(string key, string step, string what, Func<Task> load, CancellationToken ct)
    {
        if (_seededSteps.ContainsKey((key, step)))
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            await load();
            _seededSteps[(key, step)] = true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to seed the {What} for {ServerKey} after {ElapsedMs} ms; the check that needs it is skipped and the read is tried again on the next sweep: {Message}", what, key, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "edge-trigger watermark seed", readClock.ElapsedMilliseconds);
            if (_seedLoadCap.RecordFailedLoad(_logger, _stateStore.GetType().Name, key, what, ex))
            {
                _seededSteps[(key, step)] = true;
            }
        }
    }

    private bool IsSeeded(string key, string step) => _seededSteps.ContainsKey((key, step));

    /// <summary>
    /// #7295: loads the saved blocking and deadlock count watermarks and marks the key seeded only when both reads worked.
    /// An unreadable store throws while an empty one answers null, and treating the throw as 0 would re-page counts already
    /// paged. A failed read skips <see cref="CheckBlockingAsync"/> and <see cref="CheckDeadlocksAsync"/> for the server until the
    /// <see cref="SeedLoadCap.MaxFailedLoads"/>th failed sweep in a row seeds both empty. Only cancellation propagates.
    /// </summary>
    private async Task EnsureCountWatermarksSeededAsync(string key, CancellationToken ct)
    {
        if (_countWatermarksSeeded.ContainsKey(key))
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var blocking = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, BlockingWatermarkMetric);
            readClock.Restart();
            var deadlock = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, DeadlockWatermarkMetric);
            readClock.Restart();
            var longWait = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, BlockingLongWaitMetric);
            if (longWait.HasValue)
            {
                _pagedBlockingLongWait[key] = longWait.Value;
            }

            readClock.Restart();
            var countWait = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, BlockingCountWaitMetric);
            if (countWait.HasValue)
            {
                _pagedBlockingCountWait[key] = countWait.Value;
            }

            readClock.Restart();
            var blockingWaiting = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, BlockingClearWaitingMetric) > 0;
            readClock.Restart();
            var deadlockWaiting = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, DeadlockClearWaitingMetric) > 0;
            if (blocking.HasValue)
            {
                _lastAlertedBlockingCount[key] = blocking.Value;
            }

            if (deadlock.HasValue)
            {
                _lastAlertedDeadlockCount[key] = deadlock.Value;
            }

            ReopenEventAlert(_activeBlockingAlert, key, BlockingWatermarkMetric, blocking ?? 0, BlockingClearWaitingMetric, blockingWaiting);
            ReopenEventAlert(_activeDeadlockAlert, key, DeadlockWatermarkMetric, deadlock ?? 0, DeadlockClearWaitingMetric, deadlockWaiting);

            _countWatermarksSeeded[key] = true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to seed the blocking and deadlock count watermarks for {ServerKey} after {ElapsedMs} ms; those two checks are skipped and the read is tried again on the next sweep: {Message}", key, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "blocking and deadlock count watermark seed", readClock.ElapsedMilliseconds);
            if (_seedLoadCap.RecordFailedLoad(_logger, _stateStore.GetType().Name, key, CountWatermarkSeedStep, ex))
            {
                _countWatermarksSeeded[key] = true;
            }
        }
    }

    /* A Deadlocks episode pages once and can stay open far longer than a cooldown, and only its tier lets the rise to Critical out. */
    private static readonly TimeSpan s_deadlockTierSeedWindow = TimeSpan.FromDays(30);

    /// <summary>
    /// Seeds the <see cref="TierEscalation"/> instances from the alert history, once per server key per process (#5715 part B).
    /// Without it a restart mid-incident forgets a delivered Warning, and seeded cooldowns hold the first Critical for the rest of
    /// the Warning's window.
    /// <para>The window is the family's cooldown (<see cref="s_deadlockTierSeedWindow"/> for Deadlocks), and only a Warning row older
    /// than <c>_engineStartUtc</c> seeds. It ends when a read succeeds, the process touches the key
    /// (<see cref="TierEscalation.IsTouched"/>) or the window holds no row from before the start. A failed read is
    /// logged, counted and retried next sweep. Only cancellation propagates.</para>
    /// </summary>
    private async Task EnsureEscalationSeededAsync(string key, DateTime now, TimeSpan alertCooldown, CancellationToken ct)
    {
        if (_escalationSeedReader is null || alertCooldown <= TimeSpan.Zero)
        {
            return;
        }

        foreach (var (metric, resolutionTitle, countMuted, tierlessRowIsWarning, escalation) in _escalationSeedFamilies)
        {
            var sinceUtc = now - (metric == DeadlockWatermarkMetric ? s_deadlockTierSeedWindow : alertCooldown);
            if (_escalationSeeded.ContainsKey((key, metric)))
            {
                continue;
            }

            /* The seed for (key, family) ends at the first of: a read succeeds; this process Recorded or Closed the key
               (an incident it already ran or finished, which a late success must not reach into); one window since the
               engine started (every row from before it is now outside the window, so a read could only return nothing).
               That also bounds the retry when the store is unreachable. */
            if (escalation.IsTouched(key) || _engineStartUtc <= sinceUtc)
            {
                _escalationSeeded[(key, metric)] = true;
                continue;
            }

            var readClock = Stopwatch.StartNew();
            try
            {
                var tier = await _escalationSeedReader(
                    new EscalationSeedQuery(key, metric, resolutionTitle, sinceUtc, _engineStartUtc, countMuted, tierlessRowIsWarning), ct);

                /* Only a Warning seeds: a seeded Critical never creates an escalation (IsEscalation is tier > highest) and,
                   because Record keeps the higher tier, could only cancel the NEXT incident's Warning-to-Critical one. A
                   repeated Critical after a restart is a plain first fire, which the history-seeded email and webhook
                   cooldowns already hold. The engine drops anything else here, whatever the reader hands back. */
                /* #7085: High CPU is the exception. It no longer repeats after a cooldown, so an incident whose Critical went out
                   before the restart must remember it, or a dip to Warning and a return to Critical would page that Critical twice. */
                if (tier is { } seeded
                    && (seeded == AlertSeverityLevel.Warning || (seeded == AlertSeverityLevel.Critical && metric == CpuPersistenceMetric))
                    && !escalation.IsTouched(key))
                {
                    escalation.Restore(key, seeded);
                }

                _escalationSeeded[(key, metric)] = true;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Could not read the {Metric} tier from alert history for {ServerKey} after {ElapsedMs} ms; a Warning-to-Critical escalation across a restart is not seeded this sweep: {Message}", metric, key, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "escalation tier seed", readClock.ElapsedMilliseconds);
            }
        }
    }
}
