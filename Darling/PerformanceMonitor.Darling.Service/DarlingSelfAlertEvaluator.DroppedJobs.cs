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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

internal sealed partial class DarlingSelfAlertEvaluator
{
    private const string JobNotListedText = "is no longer in the store's job list";

    /// <summary>
    /// Isolating entry point for the dropped-job check (#14333), run after the job checks of the hourly pass.
    /// <paramref name="storeJobIds"/> is every job of the store, or null when that read failed, which closes nothing.
    /// </summary>
    public async Task EvaluateDroppedStoreJobsAsync(IReadOnlyCollection<long>? storeJobIds, CancellationToken cancellationToken)
    {
        try
        {
            await ApplyDroppedStoreJobsAsync(storeJobIds, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* The history reads are counted where they fail, and the job list is a parameter. */
            _logger?.LogError(ex, "Dropped-store-job self-alert check failed: {Message}", ex.Message);
        }
    }

    /// <summary>One alert keyed by job number. <see cref="Active"/> and <see cref="Stamps"/> are null for an alert whose own
    /// check closes a dropped job it tracks (<see cref="TrackedElsewhere"/>): only its history is looked at here.</summary>
    private sealed record JobAlertFamily(
        string Metric,
        string RecoveredMetric,
        string KeyPrefix,
        string Noun,
        ConcurrentDictionary<string, bool>? Active = null,
        ConcurrentDictionary<string, DateTime>? Stamps = null,
        Func<string, bool>? TrackedElsewhere = null);

    private JobAlertFamily[] JobAlertFamilies()
    {
        JobAlertFamily Policy(TimescaleSupport.StorePolicyJobFamily family)
        {
            var band = PolicyJobBand.For(family);
            return new(band.Metric, band.RecoveredMetric, band.KeyPrefix, band.Noun, TrackedElsewhere: key => _policyJobState.ContainsKey(key));
        }

        return new[]
        {
            new JobAlertFamily(JobCadenceMetric, "Store Job Cadence Recovered", JobCadenceKeyPrefix, "background job",
                _activeJobOverCadence, _lastJobOverCadenceAlert),
            new JobAlertFamily(RetentionHoldMetric, RetentionHoldClearedMetric, RetentionHoldKeyPrefix, "retention job",
                _activeRetentionHold, _lastRetentionHoldAlert),
            new JobAlertFamily(RawPurgeOverHorizonMetric, RawPurgeOverHorizonClearedMetric, RawPurgeOverHorizonKeyPrefix, "raw retention job",
                _activeRawPurgeOverHorizon, _lastRawPurgeOverHorizonAlert),
            Policy(TimescaleSupport.StorePolicyJobFamily.Compression),
            Policy(TimescaleSupport.StorePolicyJobFamily.Refresh),
            Policy(TimescaleSupport.StorePolicyJobFamily.Retention),
            new JobAlertFamily(DailyRollupStaleMetric, DailyRollupRecoveredMetric, RollupStaleKeyPrefix, "daily rollup refresh job",
                TrackedElsewhere: key => _staleRollupState.ContainsKey(key)),
        };
    }

    /// <summary>The job numbers whose alert was open in the history when this process started, by metric. Read once per
    /// metric. A job leaves its set when it is dropped.</summary>
    private readonly Dictionary<string, HashSet<string>> _openJobAlertsAtStart = new(StringComparer.Ordinal);

    /// <summary>
    /// Closes the alert of every job that is not in <paramref name="storeJobIds"/>, one this process tracks or one left open
    /// across a restart (#14333). Judged by the list of all jobs, because a check skips a job it cannot measure.
    /// </summary>
    internal async Task ApplyDroppedStoreJobsAsync(IReadOnlyCollection<long>? storeJobIds, CancellationToken cancellationToken)
    {
        if (!_settings.AlertsEnabled || storeJobIds is null)
        {
            return;
        }

        var listed = storeJobIds.Select(id => id.ToString(CultureInfo.InvariantCulture)).ToHashSet(StringComparer.Ordinal);
        foreach (var family in JobAlertFamilies())
        {
            var openAtStart = await ReadOpenJobAlertsAtStartAsync(family, cancellationToken);
            var dropped = (family.Active?.Keys ?? Enumerable.Empty<string>())
                .Concat(openAtStart ?? Enumerable.Empty<string>())
                .Where(key => !listed.Contains(key))
                .Distinct(StringComparer.Ordinal)
                .ToList();

            foreach (var key in dropped)
            {
                if (family.TrackedElsewhere?.Invoke(key) == true)
                {
                    continue;
                }

                if (family.Active?.TryRemove(key, out _) != true)
                {
                    /* Its alert can have been closed since the set was read. */
                    if (await IsOpenFromBeforeStartAsync(family, key, cancellationToken) is not bool open)
                    {
                        continue;
                    }

                    if (!open)
                    {
                        openAtStart?.Remove(key);
                        continue;
                    }
                }

                openAtStart?.Remove(key);
                if (family.Stamps is { } stamps)
                {
                    EndStateAlert(stamps, key, family.Metric, key);
                }

                await RecordResolutionAsync(new AlertResolution(
                    StoreKey(family.KeyPrefix + key), _storeLabel, family.Metric, family.RecoveredMetric,
                    $"{_storeLabel}: {family.Noun} {key} {JobNotListedText}"), cancellationToken);
            }
        }
    }

    /// <summary>The set of <see cref="_openJobAlertsAtStart"/> for one alert, or null when the history could not be read: the
    /// next pass reads it again.</summary>
    private async Task<HashSet<string>?> ReadOpenJobAlertsAtStartAsync(JobAlertFamily family, CancellationToken cancellationToken)
    {
        if (_openJobAlertsAtStart.TryGetValue(family.Metric, out var known))
        {
            return known;
        }

        var prefix = StoreKey(family.KeyPrefix);
        var readClock = Stopwatch.StartNew();
        try
        {
            var keys = await _historyStore.GetOpenAlertKeysAsync(
                prefix, family.Metric, new[] { family.RecoveredMetric }, _serviceStartUtc);
            return _openJobAlertsAtStart[family.Metric] =
                keys.Select(key => key[prefix.Length..]).ToHashSet(StringComparer.Ordinal);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incidents for {Key} from alert history after {ElapsedMs} ms; the alert of a job dropped before this start may stay open until the next pass: {Message}", family.Metric, prefix, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(null, "dropped store job open-alert list self-alert", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /// <summary>True when the job's alert from before this process started is still open, null when the history could not be read.</summary>
    private async Task<bool?> IsOpenFromBeforeStartAsync(JobAlertFamily family, string key, CancellationToken cancellationToken)
    {
        var historyKey = StoreKey(family.KeyPrefix + key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var rows = await _historyStore.GetKeyedStandingAsync(
                historyKey, family.Metric, new[] { family.RecoveredMetric }, null, _serviceStartUtc);
            return rows.OpenFor(_ => true, null) is not null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the open {Metric} incident for {Key} from alert history after {ElapsedMs} ms; the alert of a dropped job may stay open until the next pass: {Message}", family.Metric, historyKey, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(null, "dropped store job close self-alert", readClock.ElapsedMilliseconds);
            return null;
        }
    }
}
