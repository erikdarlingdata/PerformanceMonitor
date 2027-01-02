/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

public sealed partial class AlertEngine
{
    /// <summary>The closing title of every alert of this engine that has an end, by metric.</summary>
    private static readonly IReadOnlyDictionary<string, string> ClosingTitles = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [CpuPersistenceMetric] = EscalationSeed.CpuResolvedTitle,
        [BlockingWatermarkMetric] = OpenEngineAlerts.BlockingClearedTitle,
        [BlockingWaitPersistenceMetric] = OpenEngineAlerts.BlockingWaitClearedTitle,
        [DeadlockWatermarkMetric] = EscalationSeed.DeadlocksClearedTitle,
        [PostgresAlertEvaluator.PoisonWaitMetric] = EscalationSeed.PoisonWaitsClearedTitle,
        [RunnableQueueEvaluator.MetricName] = EscalationSeed.RunnableQueueClearedTitle,
        [WaitPileupEvaluator.MetricName] = WaitPileupEvaluator.ClearedTitle,
        [AttentionEvaluator.MetricName] = EscalationSeed.ClientTimeoutsClearedTitle,
        [LongRunningQueryWatermarkMetric] = EscalationSeed.LongRunningQueriesClearedTitle,
        [TempDbSpacePersistenceMetric] = TempDbSpaceResolvedTitle,
        [TempDbLogSpacePersistenceMetric] = TempDbLogSpaceResolvedTitle,
        [TempDbGrowthFitPersistenceMetric] = TempDbGrowthFitResolvedTitle,
        [VolumeFreeSpaceWatermarkMetric] = EscalationSeed.VolumeFreeSpaceResolvedTitle,
        [PvsWatermarkMetric] = EscalationSeed.PvsResolvedTitle,
        [FileGrowthWatermarkMetric] = FileGrowthResolvedTitle,
        [AnomalousJobWatermarkMetric] = LongRunningJobsClearedTitle,
        [DatabaseStateTokens.MetricName] = DatabaseStateResolvedTitle,
        [ForcePlanTokens.MetricName] = ForcePlanResolvedTitle,
    };

    /* How often each server was ended. A sweep that waited on the gate while its server ended must not open its alerts again. */
    private readonly ConcurrentDictionary<string, int> _serverEnds = new();

    /// <summary>
    /// Ends a server that leaves monitoring: sends the clears it owes, closes each open alert that reached somebody, and drops
    /// the server's alert state. With alerts off the clears only go to the history. Waits for a running sweep of the server.
    /// Marks of events that were already told (failed jobs, restarts, dumps, severe errors) stay, so that adding the server again
    /// does not repeat them.
    /// </summary>
    public async Task EndServerAsync(string serverKey, string serverName, CancellationToken cancellationToken = default)
    {
        var gate = _serverGates.GetOrAdd(serverKey, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken);
        try
        {
            await SeedOwedClearsAsync(serverKey, cancellationToken);
            var recordOnly = !_settings.AlertsEnabled;
            await SendOwedClearsAsync(serverKey, cancellationToken, recordOnly);

            foreach (var (metric, title) in ClosingTitles)
            {
                foreach (var subject in await OpenSubjectsAsync(serverKey, metric, title, cancellationToken))
                {
                    await ClearAsync(new AlertResolution(
                        serverKey, serverName, metric, title,
                        $"{serverName}: this server is no longer monitored, so its open alert is closed",
                        Subject: subject)
                    {
                        ServerRemoved = true,
                        ReachedNobody = recordOnly,
                        EndedLongAgo = recordOnly,
                    }, suppressed: false, _utcNow(), cancellationToken);

                    /* After a restart the history can know a database whose saved state no check has loaded. */
                    if (metric == DatabaseStateTokens.MetricName && subject is not null)
                    {
                        await SaveEndAsync(serverKey, () => _stateStore.ClearDatabaseStateAlertedAsync(serverKey, subject));
                    }
                }
            }

            await DropServerStateAsync(serverKey);
        }
        finally
        {
            _serverEnds.AddOrUpdate(serverKey, 1, (_, ends) => ends + 1);
            gate.Release();
        }
    }

    /// <summary>
    /// The subjects of a metric's open alerts that reached somebody. The history knows the ones from before a restart that no
    /// check has looked at, and the ones that another evaluator sent under the same metric, so it is read up to now.
    /// </summary>
    private async Task<IReadOnlyCollection<string?>> OpenSubjectsAsync(string key, string metric, string title, CancellationToken ct)
    {
        var subjects = _reachedSomebody.Keys.Where(k => k.Key == key && k.Metric == metric).Select(k => k.Subject).ToHashSet();
        if (await ReadStandingAsync(key, metric, title, ct, countMuted: false, onlyReached: true, untilUtc: _utcNow()) is not { } standing)
        {
            return subjects;
        }

        foreach (var subject in standing.Fires.Select(f => AlertResolutionRecords.ReadFiredSubject(f.ContextJson)).ToHashSet())
        {
            var open = standing.OpenFor(
                fire => AlertResolutionRecords.ReadFiredSubject(fire.ContextJson) == subject,
                clear => AlertResolutionRecords.ReadResolvesSubject(clear.ContextJson) is not { } cleared || subject is null || cleared == subject);
            if (open is null || !subjects.Add(subject))
            {
                continue;
            }

            _reachedSomebody[(key, metric, subject)] = true;
        }

        return subjects;
    }

    private async Task DropServerStateAsync(string key)
    {
        if (_activeDatabaseStateAlerts.TryGetValue(key, out var databases))
        {
            foreach (var database in databases.ToList())
            {
                await SaveEndAsync(key, () => _stateStore.ClearDatabaseStateAlertedAsync(key, database));
            }
        }

        foreach (IDictionary state in new IDictionary[]
        {
            _lastCpuAlert, _lastBlockingAlert, _lastBlockingHold, _lastBlockingHoldObservation, _lastBlockingWaitAlert,
            _blockingWaitAnnounced, _lastDeadlockAlert, _lastPoisonWaitAlert, _lastRunnableQueueAlert, _lastRunnableQueueCollectionTime,
            _activeRunnableQueueAlert, _lastRunnableQueueHeld, _heldRunnableQueueCollectionTime, _lastRunnableQueueEvaluation,
            _lastWaitPileupAlert, _lastWaitPileupRunTime, _openWaitPileup, _lastWaitPileupEvaluation, _waitPileupFromBefore,
            _cpuEarlierPage, _cpuClearRunStart, _cpuRestoredOpen, _cpuMutedFire, _cpuIncidentOpenedUtc,
            _lastAttentionAlert, _lastAttentionRunTime, _activeAttentionAlert, _attentionStandingRate, _lastAttentionEvaluation,
            _attentionBaselines, _lastAttentionMutedAlert, _lastAttentionMutedRunTime, _lastPoisonWaitCollectionTime,
            _lastLongRunningQueryAlert, _lastTempDbSpaceAlert, _lastTempDbLogSpaceAlert, _lastTempDbGrowthFitAlert, _lastLowDiskAlert,
            _cpuPersistence, _tempDbPersistence, _tempDbLogPersistence, _tempDbGrowthFitPersistence,
            _blockingWaitPersistence, _activeBlockingAlert, _activeDeadlockAlert, _lastBlockingWaitBreach, _activePoisonWaitAlert,
            _openLongRunningQueryAlert, _toldLongRunningQueryAlert, _endedLongRunningQueryCapture, _activeLowDiskAlert,
            _activeLongRunningJobAlert, _lastAlertedLowDisk, _lastPvsAlert, _activePvsAlert, _lastFileGrowthAlert, _activeFileGrowthAlert,
            _lastAlertedFileGrowthObservation, _breachedFileGrowthDatabases, _lastAlertedPvsPercent, _openPvsDatabases,
            _lastAlertedBlockingCount, _pagedBlockingLongWait, _pagedBlockingCountWait, _lastAlertedDeadlockCount,
            _activeDatabaseStateAlerts, _activeForcePlanAlerts,
        })
        {
            state.Remove(key);
        }

        Drop(_lastLongRunningJobAlert, k => k.StartsWith(key + ":", StringComparison.Ordinal));
        Drop(_lastForcePlanAlert, k => k.StartsWith(key + "|", StringComparison.Ordinal));
        Drop(_forcePlanFirstFailure, k => k.StartsWith(key + "|", StringComparison.Ordinal));
        Drop(_reportedTempDbCollections, k => k.Key == key);
        Drop(_openEventSources, k => k.Key == key);
        Drop(_eventClearDueSince, k => k.Key == key);
        Drop(_unpagedEpisode, k => k.Key == key);
        Drop(_savedClearWaiting, k => k.Key == key);
        Drop(_restoredOpen, k => k.Key == key);
        Drop(_oldUnconfirmed, k => k.Key == key);
        Drop(_lastDatabaseStateAlert, k => k.Server == key);
        Drop(_announcedDatabaseState, k => k.Server == key);

        foreach (var family in _escalationSeedFamilies)
        {
            family.Escalation.Close(key);
            _escalationSeeded[(key, family.Metric)] = true;
        }

        /* The history from before this process is over for this server. The closing rows lie after the engine's start, where the
           standing reads do not look, so without these marks a server that is added again would take the old alerts over. */
        _databaseStatesSeeded[key] = true;
        foreach (var metric in ClosingTitles.Keys)
        {
            _clearedSinceStart[(key, metric, null)] = true;
            NoteObservationClear(key, metric);
            _failedSends.RecordDelivered(metric, key);
        }

        foreach (var metric in new[]
        {
            BlockingWatermarkMetric, BlockingLongWaitMetric, BlockingCountWaitMetric, BlockingClearWaitingMetric,
            DeadlockWatermarkMetric, DeadlockClearWaitingMetric,
        })
        {
            await SaveEndAsync(key, () => _stateStore.SaveEdgeTriggerWatermarkAsync(key, metric, 0));
        }

        foreach (var metric in new[]
        {
            CpuPersistenceMetric, TempDbSpacePersistenceMetric, TempDbLogSpacePersistenceMetric, TempDbGrowthFitPersistenceMetric,
            BlockingWaitPersistenceMetric,
        })
        {
            await SavePersistenceAsync(key, metric, AlertPersistenceRecord.Initial);
        }

        foreach (var metric in new[]
        {
            AnomalousJobWatermarkMetric, BlockingWaitDatabasesMetric, BlockingWatermarkMetric, DeadlockWatermarkMetric,
            FileGrowthWatermarkMetric, LongRunningQueryWatermarkMetric, PvsWatermarkMetric, VolumeFreeSpaceWatermarkMetric,
        })
        {
            await ClearOccurrencesAsync(key, metric);
        }
    }

    private async Task SaveEndAsync(string key, Func<Task> save)
    {
        try
        {
            await save();
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not clear the saved alert state of {ServerKey}, which left monitoring: {Message}", key, ex.Message);
        }
    }

    private static void Drop<TKey, TValue>(ConcurrentDictionary<TKey, TValue> state, Func<TKey, bool> isOfServer)
        where TKey : notnull
    {
        foreach (var key in state.Keys.Where(isOfServer))
        {
            state.TryRemove(key, out _);
        }
    }
}
