/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingRetention
{
    /// <summary>
    /// The prune cutoff for <c>collect.pg_statement_text</c> (#2219, #7567): <see cref="PgStatementText.PruneMarginDays"/> past the
    /// facts, floored at the baseline window. <c>PgOwnStatement.NotOwnOnStats</c> reads the text for every <c>pg_statement_stats</c>
    /// row in that window, so a shorter retention would drop the text while its statistics stay. The table has no schedule row, so
    /// it cannot join <see cref="BaselineServingRawCollectors"/>.
    /// </summary>
    internal static DateTime ComputeStatementTextCutoff(DateTime utcNow, int widestFactRetentionDays) =>
        utcNow.AddDays(-(Math.Max(widestFactRetentionDays, BaselineMath.BaselineWindowDays) + PgStatementText.PruneMarginDays));

    /// <summary>
    /// The widest raw retention of the collectors whose tables carry payload dimensions, at least one day, resolved through
    /// <paramref name="retentionDaysFor"/> then <see cref="CollectorScheduleDefaults"/>.
    /// </summary>
    internal static int WidestDimensionFactRetentionDays(Func<string, int>? retentionDaysFor)
    {
        var widest = 1;
        foreach (var definition in CollectorCatalog.All)
        {
            if (PayloadDimensions.ForTable(definition.TargetTable).Count == 0)
            {
                continue;
            }

            var factRetentionDays = Math.Max(1, retentionDaysFor?.Invoke(definition.Name)
                ?? (CollectorScheduleDefaults.All.TryGetValue(definition.Name, out var dimSchedule)
                    ? dimSchedule.RetentionDays
                    : 1));
            widest = Math.Max(widest, factRetentionDays);
        }

        return widest;
    }

    /// <summary>
    /// The collectors that write query-tag sightings (#9705): every definition whose
    /// <see cref="ICollectorSchemaInfo.WritesQueryTagSightings"/> is true, so a new writer is counted without editing a list here.
    /// </summary>
    internal static IReadOnlyList<string> QueryTagSightingFeeders() =>
        CollectorCatalog.All.Where(definition => definition.WritesQueryTagSightings).Select(definition => definition.Name).ToList();

    /// <summary>
    /// The days the purge keeps a <c>collect.query_tag_sightings</c> row after its <c>last_seen</c> (#9705): the widest horizon
    /// of any sightings writer (<see cref="QueryTagSightingFeeders"/>), never less than <paramref name="widestFactRetentionDays"/>,
    /// so a sighting never ages out before the rows its tags read against.
    /// </summary>
    internal static int QueryTagSightingsRetentionDays(int widestFactRetentionDays, Func<string, int>? retentionDaysFor) =>
        Math.Max(widestFactRetentionDays, WidestEffectiveRetentionDays(QueryTagSightingFeeders(), retentionDaysFor));

    /// <summary>
    /// The days the purge keeps a <c>collect.query_tag_sightings_slim</c> row after its <c>last_seen</c> (#9705): as long as the
    /// longest-kept usage row a tag read joins the key to. That is the sightings horizon
    /// (<paramref name="sightingsRetentionDays"/> from <see cref="QueryTagSightingsRetentionDays"/>) or the hourly IO tiers
    /// (<see cref="TimescaleSupport.HourlyRetentionSpan"/>), plus <see cref="TimescaleSupport.ChunkIntervalDays"/> because a chunk
    /// drops only when all of it is past its horizon, and one day for the refresh lag.
    /// </summary>
    internal static int QueryTagSlimSightingsRetentionDays(int sightingsRetentionDays) =>
        Math.Max(sightingsRetentionDays, (int)Math.Ceiling(TimescaleSupport.HourlyRetentionSpan.TotalDays)) + TimescaleSupport.ChunkIntervalDays + 1;

    /// <summary>
    /// The widest horizon the purge applies to any of <paramref name="collectorNames"/>, through
    /// <see cref="EffectivePurgeRetentionDays"/>, so a text store is pruned no sooner than the last of its facts
    /// (<see cref="PgStatementText.ReferencingCollectors"/>, <see cref="QueryStoreTextStore.ReferencingCollectors"/>).
    /// A name with no schedule row contributes nothing.
    /// </summary>
    internal static int WidestEffectiveRetentionDays(IEnumerable<string> collectorNames, Func<string, int>? retentionDaysFor)
    {
        var widest = 1;
        foreach (var name in collectorNames)
        {
            if (!CollectorScheduleDefaults.All.TryGetValue(name, out var schedule))
            {
                continue;
            }

            widest = Math.Max(widest, EffectivePurgeRetentionDays(name, retentionDaysFor?.Invoke(name) ?? schedule.RetentionDays));
        }

        return widest;
    }

    /// <summary>
    /// The dimension GC's cutoff (#1795): widest dim-feeding fact retention plus <see cref="TimescaleSupport.ChunkIntervalDays"/>
    /// for drop_chunks granularity plus 1 day for the <c>last_seen</c> refresh guard, clamped to one day before the oldest
    /// surviving digest-carrying fact row when that reaches further back. A dim row's <c>last_seen</c> can trail its newest fact by
    /// <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> or <see cref="QueryStoreLivenessTouchGuard.GuardHours"/>,
    /// so the floor carries the same margin. A null floor leaves the assumed horizon alone.
    /// </summary>
    internal static DateTime ComputeDimensionCutoff(DateTime utcNow, int widestFactRetentionDays, DateTime? oldestSurvivingDigestFact, int planContentRetentionDays = 0)
    {
        var assumed = utcNow.AddDays(-(widestFactRetentionDays + TimescaleSupport.ChunkIntervalDays + 1));
        var coupled = assumed;
        if (oldestSurvivingDigestFact is not null)
        {
            var measured = oldestSurvivingDigestFact.Value.AddDays(-1);
            coupled = measured < assumed ? measured : assumed;
        }

        /* #2316: the dedicated plan-content horizon DELIBERATELY overrides both safeties above for
           content past its window — that is its entire point. The coupled horizon guarantees no fact
           ever references deleted content, which also means a store younger than the fact retention
           has an UNBOUNDED dimension (measured: 127 GB in the dim's first 22 days, with the coupled
           GC unable to fire until a month after projected disk-full). With the knob enabled, a fact
           older than the window keeps its metrics, hashes and text but renders a MISSING plan — the
           null every reader already handles — in exchange for a bounded store. The same one-day
           margin as the measured side covers the last_seen refresh guard, whose width is a stated
           share of it (QueryStoreLivenessTouchGuard). Disabled (0 or
           below) returns the coupled cutoff before any dedicated value is computed, so the old
           behavior is reproduced exactly rather than approximated through a comparison. */
        if (planContentRetentionDays <= 0)
        {
            return coupled;
        }

        var dedicated = utcNow.AddDays(-(planContentRetentionDays + 1));
        return dedicated > coupled ? dedicated : coupled;
    }

    /// <summary>
    /// The plan content's effective retention in whole days (#11516), shared by the day-partition expiry and the legacy drain:
    /// <paramref name="planContentRetentionDays"/> when on, else the fact-coupled cutoff's age rounded up, at least one day.
    /// </summary>
    internal static int EffectivePlanContentDays(DateTime utcNow, DateTime planDimensionCutoff, int planContentRetentionDays) =>
        planContentRetentionDays > 0
            ? planContentRetentionDays
            : Math.Max(1, (int)Math.Ceiling((utcNow - planDimensionCutoff).TotalDays));

    /// <summary>
    /// Routes each payload dimension to its cutoff (#2316): the dedicated plan-content horizon governs <c>query_plan_dim</c> only.
    /// Every other dimension (query text) keeps the fact-coupled cutoff, so text stays resolvable for the facts' full retention.
    /// </summary>
    internal static DateTime ComputeDimTableCutoff(string dimTable, DateTime coupledCutoff, DateTime planDimensionCutoff) =>
        string.Equals(dimTable, PayloadDimensions.QueryPlanDimTable, StringComparison.Ordinal)
            ? planDimensionCutoff
            : coupledCutoff;

    /// <summary>
    /// The Query Store plan map's prune cutoff, knob-aware (#2316). The dimension must outlive the map
    /// (<see cref="QueryStorePlanMap.MarginOrderingHolds"/>): content pruned while a map row survives is a live fact resolving to
    /// absent XML. The coupled pair keeps that gap at ChunkIntervalDays, the dedicated pair at one day. The margin absorbs
    /// <see cref="QueryStoreLivenessTouchGuard"/>, which both stamps share.
    /// </summary>
    internal static DateTime ComputeMapCutoff(DateTime utcNow, int widestFactRetentionDays, int planContentRetentionDays = 0)
    {
        var coupled = utcNow.AddDays(-(widestFactRetentionDays + QueryStorePlanMap.PruneMarginDays));
        if (planContentRetentionDays <= 0)
        {
            return coupled;
        }

        var dedicated = utcNow.AddDays(-planContentRetentionDays);
        return dedicated > coupled ? dedicated : coupled;
    }
}
