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
    /// The fact for the worst volume that is dated within <see cref="PgTargetScorer.DiskForecastWarningDays"/> or low, or null. A low mount
    /// of a self-hosted server has its own finding, by the same test. RDS, Azure and Google storage have none, so this one covers them, date or not.
    /// </summary>
    public static Fact? ToFact(PgDiskForecast disk, int serverId)
    {
        return disk.Volumes
            .Select(v => ToFact(v, serverId))
            .OfType<Fact>()
            .OrderByDescending(PgTargetScorer.ScoreBase)
            .ThenBy(f => f.Value < 0 ? double.MaxValue : f.Value)
            .FirstOrDefault();
    }

    private static Fact? ToFact(PgSeriesForecast volume, int serverId)
    {
        if (volume.Reason == PgCapacityReasons.Stale || volume is not { Used: { } used, Limit: { } limit } || limit <= 0) return null;

        /* Used can pass the limit: Azure's is a line below the disk's size. */
        var free = Math.Max(0, limit - used);
        var low = PgTargetScorer.IsLocalStorageLow(free, limit);
        if (low && !IsManaged(volume.Name)) return null;

        var dated = volume is { DateUtc: not null, DaysLeft: not null, GrowthPerDay: not null };
        if (!low && !(dated && volume.DaysLeft <= PgTargetScorer.DiskForecastWarningDays)) return null;

        var fact = new Fact
        {
            Source = PgTargetSources.KernelSource,
            Key = PgTargetFactKeys.DiskFullForecast,
            Value = volume.DaysLeft ?? PgTargetScorer.DiskForecastNoDate,
            ServerId = serverId,
            ObjectName = volume.Name,
        };
        fact.Metadata[PgTargetScorer.LocalStorageTotalBytesKey] = limit;
        if (low) fact.Metadata[PgTargetScorer.DiskForecastLowFreeBytesKey] = free;
        if (dated)
        {
            fact.Metadata[PgTargetAdvice.DiskForecastDayKey] = DateOnly.FromDateTime(volume.DateUtc!.Value).DayNumber;
            fact.Metadata[PgTargetAdvice.DiskForecastGrowthKey] = volume.GrowthPerDay!.Value;
        }

        return fact;
    }

    private static bool IsManaged(string name) =>
        name.StartsWith(PgTargetAdvice.RdsStorageName, StringComparison.Ordinal)
        || name.StartsWith(PgTargetAdvice.AzureStorageName, StringComparison.Ordinal)
        || name.StartsWith(PgTargetAdvice.GoogleStorageName, StringComparison.Ordinal);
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
