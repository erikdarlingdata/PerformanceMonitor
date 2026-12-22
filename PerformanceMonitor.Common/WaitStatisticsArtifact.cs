/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The shared test for an isolated single-sample artifact in a <c>SQLServer:Wait Statistics</c> gauge counter (#4476).
/// Spikes in <c>Waits started per second</c> are isolated (one server, one sample, normal neighbours on both sides) and
/// carry <c>cntr_type</c> 65792 (a gauge), so the collector stores what the DMV reported. The magnitude matches the
/// counter's cumulative count since instance start, so the DMV intermittently returns the lifetime count for one sample.
/// The stored row is never rewritten. The read path uses this predicate to set the point aside visibly.
/// </summary>
public static class WaitStatisticsArtifact
{
    /// <summary>The <c>object_name</c> suffix every SQL Server perfmon row from the Wait Statistics object
    /// carries, with or without the <c>SQLServer:</c>/named-instance (<c>MSSQL$&lt;INSTANCE&gt;:</c>) prefix
    /// the DMV puts in front of every object name — the same "match by suffix" idiom the rest of the perfmon
    /// family uses to tolerate a named instance without spelling out every prefix shape.</summary>
    public const string ObjectNameSuffix = ":Wait Statistics";

    /// <summary>The floor below which a value is never judged an artifact, however large the ratio to its
    /// neighbours — the measured fleet's normal medians (76-504) are nowhere near this, and a real burst in
    /// these counters has stayed under it too.</summary>
    public const long MinValue = 1_000_000;

    /// <summary>How far above both neighbours a value must sit to be judged an artifact rather than a real
    /// burst. The measured spike ratios were 10^4-10^6 to their neighbours; a real burst in these instances
    /// has stayed under 10^3 of its neighbours, so 1,000 is the floor that separates the two populations
    /// without being tuned to the exact field numbers.</summary>
    public const long NeighborRatio = 1_000;

    /// <summary>
    /// True when <paramref name="value"/> is an isolated single-sample artifact in a Wait Statistics gauge series: both
    /// neighbours are present (a first or last point is never judged), the object matches <see cref="ObjectNameSuffix"/>,
    /// the stored type is a gauge (<see cref="PerfmonCounterKind.Gauge"/>, since the evidence is a gauge instance with a
    /// cumulative-shaped number), <paramref name="value"/> is at least <see cref="MinValue"/>, and it exceeds
    /// <see cref="NeighborRatio"/> times the larger neighbour.
    /// </summary>
    public static bool IsIsolatedSingleSampleArtifact(
        string? objectName, PerfmonCounterKind kind, long? previousValue, long value, long? nextValue)
    {
        if (kind != PerfmonCounterKind.Gauge)
        {
            return false;
        }

        if (objectName is null || !objectName.EndsWith(ObjectNameSuffix, StringComparison.Ordinal))
        {
            return false;
        }

        if (previousValue is not long prev || nextValue is not long next)
        {
            return false;
        }

        if (value < MinValue)
        {
            return false;
        }

        var neighborMax = Math.Max(prev, next);
        return value > NeighborRatio * neighborMax;
    }

    /// <summary>
    /// The SQL twin of <see cref="IsIsolatedSingleSampleArtifact"/> (#4476), for raw instance rows that a trend read sums
    /// per collection before the artifact can be told apart. Both perfmon trend reads (the Viewer's <c>PerfmonTrendsSql</c>
    /// and the MCP's <c>PerfmonTrendBucketedSql</c>) sum every instance of a counter into one point in SQL, so a C# check on
    /// the sum never sees the spiking instance. The expression is built from this type's constants and
    /// <see cref="PerfmonCounterTypes.GaugeTypes"/>, so the SQL and C# rules cannot drift.
    /// <para>Every parameter is a bare column or window-function reference supplied as text, never a user value. The
    /// lag/lead partition differs by caller: the MCP single-counter read partitions by <c>object_name, instance_name</c>
    /// because <c>counter_name</c> is a query parameter, and a caller reading several counters adds <c>counter_name</c>.
    /// The <see cref="ObjectNameSuffix"/> match is an exact suffix (<c>right(...) = '...'</c>), like the C# <c>EndsWith</c>.</para>
    /// </summary>
    public static string ArtifactPredicateSql(string cntrTypeColumn, string objectNameColumn, string previousValueColumn, string valueColumn, string nextValueColumn) =>
        $"""
        {cntrTypeColumn} IN ({PerfmonCounterTypes.PerfCounterLargeRawCount}, {PerfmonCounterTypes.PerfCounterRawCount})
        AND {objectNameColumn} IS NOT NULL
        AND right({objectNameColumn}, {ObjectNameSuffix.Length}) = '{ObjectNameSuffix}'
        AND {previousValueColumn} IS NOT NULL
        AND {nextValueColumn} IS NOT NULL
        AND {valueColumn} >= {MinValue}
        AND {valueColumn} > {NeighborRatio} * GREATEST({previousValueColumn}, {nextValueColumn})
        """;

    /// <summary>
    /// The bare <see cref="ObjectNameSuffix"/> match (#4476). A lag/lead window forces a per-partition sort over every row,
    /// so a caller with non-Wait-Statistics rows in the same read (both perfmon trend reads) opens the window only on
    /// the rows this predicate passes, in a UNION ALL arm with a plain <c>false AS is_artifact</c> for the rest. That
    /// is faster because the sort skips rows that cannot be artifacts and the planner keeps an index scan.
    /// Same suffix constant as <see cref="ArtifactPredicateSql"/>.
    /// </summary>
    public static string ObjectNameSuffixMatchSql(string objectNameColumn) =>
        $"{objectNameColumn} IS NOT NULL AND right({objectNameColumn}, {ObjectNameSuffix.Length}) = '{ObjectNameSuffix}'";

    /// <summary>
    /// The Viewer chart title and <c>get_perfmon_trend</c> notes-line sentence for a nonzero set-aside count (#4476),
    /// or null when nothing was set aside. Singular and plural are spelled out, like <c>ShowTrendCoverageTitle</c>.
    /// </summary>
    public static string? ChartCaption(long artifactsSetAside) => artifactsSetAside switch
    {
        <= 0 => null,
        1 => "1 one-sample Wait Statistics spike set aside",
        _ => $"{artifactsSetAside} one-sample Wait Statistics spikes set aside",
    };
}
