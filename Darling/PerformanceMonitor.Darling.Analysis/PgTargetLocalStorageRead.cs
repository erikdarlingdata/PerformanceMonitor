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

public sealed partial class PgTargetFactCollector
{
    /// <summary>The CloudWatch metric the fact reads, as the signals collector stores it (#12056).</summary>
    public const string FreeLocalStorageMetric = "FreeLocalStorage";

    /// <summary>
    /// #12056: <c>PG_LOCAL_STORAGE_LOW</c>. Reads each member's newest <c>FreeLocalStorage</c> signal in the window through the read
    /// <c>get_pg_instance_events</c> uses and emits one fact for the lowest: its free bytes and the member's name. A stock PostgreSQL target, or an
    /// instance that publishes no such metric, has no signal and no fact. The scorer decides whether it is low. No total is stored
    /// with the signals, so the absolute bar decides.
    /// </summary>
    private async Task ReadLocalStorageFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(
                _postgres, context.ServerId, AsNaive(context.TimeRangeStart), AsNaive(context.TimeRangeEnd), cancellationToken: context.CancellationToken);

            var lowest = NewestLocalStorage(signals);
            if (lowest is null) return;

            facts.Add(new Fact
            {
                Source = PgTargetSources.TempSource,
                Key = PgTargetFactKeys.LocalStorageLow,
                Value = lowest.Value.Value,
                ServerId = context.ServerId,
                ObjectName = lowest.Value.SourceId,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>A member whose newest figure is this much older than the newest of all has stopped reporting: two default collection cycles.</summary>
    internal static readonly TimeSpan LocalStorageMemberStale = TimeSpan.FromMinutes(30);

    /// <summary>
    /// The lowest of the members' newest <c>FreeLocalStorage</c> rows, or <c>null</c> when no such row is stored. Local storage belongs to
    /// each instance (#13470). A member past <see cref="LocalStorageMemberStale"/> does not count.
    /// </summary>
    internal static DarlingPgInstanceEventsReader.PgInstanceSignalRow? NewestLocalStorage(
        IReadOnlyList<DarlingPgInstanceEventsReader.PgInstanceSignalRow> signals)
    {
        var members = signals
            .Where(r => string.Equals(r.MetricName, FreeLocalStorageMetric, StringComparison.Ordinal))
            .GroupBy(r => r.SourceId, StringComparer.OrdinalIgnoreCase)
            .Select(g => g.MaxBy(r => r.MetricTimeUtc))
            .ToList();
        if (members.Count == 0) return null;

        var newest = members.Max(r => r.MetricTimeUtc);
        return members.Where(r => newest - r.MetricTimeUtc <= LocalStorageMemberStale).MinBy(r => r.Value);
    }
}
