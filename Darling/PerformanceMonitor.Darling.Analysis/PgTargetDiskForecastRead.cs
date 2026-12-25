/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>#12770: the grading behind <see cref="PgTargetFactKeys.DiskFullForecast"/>, pure so tests run it without a store.</summary>
public static class PgTargetDiskForecastFinding
{
    /// <summary>
    /// The fact for the soonest volume dated within <see cref="PgTargetScorer.DiskForecastWarningDays"/> that is not already low, or
    /// null. A volume that is low now has its own finding, by the same test. Azure and Google storage have none, so they keep this one to the end.
    /// </summary>
    public static Fact? ToFact(PgDiskForecast disk, int serverId)
    {
        var volume = disk.Volumes
            .Where(v => v is { DateUtc: not null, DaysLeft: <= PgTargetScorer.DiskForecastWarningDays, Used: not null, Limit: > 0, GrowthPerDay: not null }
                && (v.Name.StartsWith(PgTargetAdvice.AzureStorageName, StringComparison.Ordinal)
                    || v.Name.StartsWith(PgTargetAdvice.GoogleStorageName, StringComparison.Ordinal)
                    || !PgTargetScorer.IsLocalStorageLow(v.Limit!.Value - v.Used!.Value, v.Limit.Value)))
            .OrderBy(v => v.DaysLeft)
            .FirstOrDefault();
        if (volume is null) return null;

        var fact = new Fact
        {
            Source = PgTargetSources.KernelSource,
            Key = PgTargetFactKeys.DiskFullForecast,
            Value = volume.DaysLeft!.Value,
            ServerId = serverId,
            ObjectName = volume.Name,
        };
        fact.Metadata[PgTargetAdvice.DiskForecastDayKey] = DateOnly.FromDateTime(volume.DateUtc!.Value).DayNumber;
        fact.Metadata[PgTargetAdvice.DiskForecastGrowthKey] = volume.GrowthPerDay!.Value;
        fact.Metadata[PgTargetScorer.LocalStorageTotalBytesKey] = volume.Limit!.Value;
        return fact;
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12770: <c>PG_DISK_FULL_FORECAST</c>. Computes the disk forecast as of the window's end, not from the stored daily rows, so an
    /// <c>as_of</c> run reads nothing newer than itself.
    /// </summary>
    private async Task ReadDiskFullForecastFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var end = context.TimeRangeEnd;
            var data = await DarlingPgCapacityForecastReader.ReadDiskAsync(_postgres, context.ServerId, end, context.CancellationToken);
            var disk = PgCapacityForecast.BuildDisk(data, end);
            /* A read that failed is a collection failure of this family, as in the other families. */
            if ((data.Host.Error ?? data.Cloud.Error) is { } error)
                throw new InvalidOperationException(error);
            if (PgTargetDiskForecastFinding.ToFact(disk, context.ServerId) is { } fact)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
