/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The bounds a collector's <c>frequency_minutes</c> and <c>retention_days</c> must meet before they are written to
/// <c>config.config_collector_schedules</c> (#6227): the V17 CHECK constraints (frequency at least 0, retention at least 1), the upper limits (a year of minutes, ten years of days) and the
/// delta-family cadence cap (#3532). One definition for every writer, so the Viewer's schedule editor and the service's command
/// plane (the MCP tools) refuse the same values in the same words. Pure. Each method returns the refusal text, or null when the
/// value is fine.
/// </summary>
public static class CollectorScheduleBounds
{
    /// <summary>The refusal for a frequency the store or the collection pipeline cannot honor, or null. 0 means "collect once when
    /// the server loads".</summary>
    public static string? FrequencyError(string collectorName, int frequencyMinutes)
    {
        if (frequencyMinutes < 0)
        {
            return $"'{collectorName}': frequency (minutes) can't be negative. Use 0 to collect once on server load.";
        }

        if (frequencyMinutes > CollectorScheduleDefaults.MaxFrequencyMinutes)
        {
            return $"'{collectorName}': frequency (minutes) can't be more than {CollectorScheduleDefaults.MaxFrequencyMinutes} (one year).";
        }

        return CollectorDeltaCalculator.DeltaFrequencyError(collectorName, frequencyMinutes);
    }

    /// <summary>The fewest days the purge keeps a collector's rows (#11043): the baseline window for a collector in
    /// <see cref="DarlingRetentionHorizons.BaselineServingRawCollectors"/>, whose raw rows the anomaly baselines read directly, and
    /// 1 for every other collector. It is the same floor <c>DarlingRetention.EffectivePurgeRetentionDays</c> applies at the purge, so
    /// a value below it is one the purge never honors.</summary>
    public static int RetentionFloorDays(string collectorName) =>
        DarlingRetentionHorizons.BaselineServingRawCollectors.Contains(collectorName) ? BaselineMath.BaselineWindowDays : 1;

    /// <summary>The refusal for a retention the purge cannot honor (0 would invert the purge cutoff and wipe the table), or null. A
    /// collector the anomaly baselines read raw refuses anything under the baseline window and says why (#11043), because the purge
    /// would keep the window's days anyway and a stored lower number would read as a setting that is in force.</summary>
    public static string? RetentionError(string collectorName, int retentionDays)
    {
        var floor = RetentionFloorDays(collectorName);
        if (retentionDays < floor)
        {
            return floor > 1
                ? $"'{collectorName}': retention (days) can't be under {floor}. {collectorName} keeps at least {floor} days, because the anomaly baselines read {BaselineMath.BaselineWindowDays} days of its rows."
                : $"'{collectorName}': retention (days) must be at least 1.";
        }

        return retentionDays > CollectorScheduleDefaults.MaxRetentionDays
            ? $"'{collectorName}': retention (days) can't be more than {CollectorScheduleDefaults.MaxRetentionDays} (ten years)."
            : null;
    }
}
