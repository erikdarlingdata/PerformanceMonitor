/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>The CloudWatch metric the fact reads, as the signals collector stores it (#12056).</summary>
    public const string FreeLocalStorageMetric = "FreeLocalStorage";

    /// <summary>
    /// #12056: <c>PG_LOCAL_STORAGE_LOW</c>. Reads the newest <c>FreeLocalStorage</c> signal in the analysis window through the same
    /// read the <c>get_pg_instance_events</c> tool uses, and emits one fact whose value is the free bytes. A stock PostgreSQL target
    /// and an instance that publishes no such metric have no stored signal, so no fact is emitted. The fact is always emitted when a
    /// signal exists and the scorer decides whether it is low, so <c>get_analysis_facts</c> shows the reading.
    /// No total is stored with the signals today, so the fact carries none and the absolute bar decides.
    /// </summary>
    private async Task ReadLocalStorageFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var signals = await DarlingPgInstanceEventsReader.GetSignalsAsync(
                _postgres, context.ServerId, AsNaive(context.TimeRangeStart), AsNaive(context.TimeRangeEnd), context.CancellationToken);

            var newest = NewestLocalStorage(signals);
            if (newest is null) return;

            facts.Add(new Fact
            {
                Source = PgTargetSources.TempSource,
                Key = PgTargetFactKeys.LocalStorageLow,
                Value = newest.Value.Value,
                ServerId = context.ServerId,
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// The newest <c>FreeLocalStorage</c> row, the lowest value when two instances published at the same time, or <c>null</c> when
    /// no such row is stored.
    /// </summary>
    internal static DarlingPgInstanceEventsReader.PgInstanceSignalRow? NewestLocalStorage(
        IReadOnlyList<DarlingPgInstanceEventsReader.PgInstanceSignalRow> signals)
    {
        DarlingPgInstanceEventsReader.PgInstanceSignalRow? best = null;
        foreach (var row in signals)
        {
            if (!string.Equals(row.MetricName, FreeLocalStorageMetric, StringComparison.Ordinal)) continue;
            if (best is null
                || row.MetricTimeUtc > best.Value.MetricTimeUtc
                || (row.MetricTimeUtc == best.Value.MetricTimeUtc && row.Value < best.Value.Value))
                best = row;
        }

        return best;
    }
}
