/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What the PerfCast tab asks for (#10529): the pickers the CPU projection accepts today.</summary>
public sealed record ViewerPerfCastQuery(
    DarlingServer Server,
    DateTime AsOfUtc,
    int LookbackDays,
    int LookaheadDays,
    double QueriesMultiplier,
    LevelShiftChoice LevelShift);

/// <summary>
/// What the PerfCast tab reads for one server (#10529): the projection <c>get_headroom_projection</c> gives, from the same reader and
/// engine. <see cref="Status"/> is <c>data</c> with <see cref="Projection"/> set, or the read's own word when there is nothing to project:
/// <c>not_collected</c> (this engine has no CPU samples) or <c>unavailable</c> (no counted CPU hour in the window), with
/// <see cref="Message"/> the sentence.
/// </summary>
public sealed record ViewerPerfCastRead(string Status, string? Message, CpuProjection? Projection)
{
    public const string Data = "data";
    public const string NotCollected = "not_collected";
    public const string Unavailable = "unavailable";
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The CPU headroom projection for the query's server over the lookback ending at its as-of time, through
    /// <see cref="DarlingHeadroomReader"/> and <see cref="CpuHeadroomEngine"/>, the read and the engine <c>get_headroom_projection</c>
    /// calls, so both surfaces project once. With no counted CPU hour the answer follows the tool's order: the engine gap
    /// (<c>not_collected</c>), then <c>unavailable</c>.
    /// </summary>
    public async Task<ViewerPerfCastRead> ReadPerfCastCpuAsync(ViewerPerfCastQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var server = query.Server;
        var end = DateTime.SpecifyKind(query.AsOfUtc, DateTimeKind.Utc);
        var start = end.AddDays(-query.LookbackDays);
        var read = await DarlingHeadroomReader.ReadAsync(
            _dataSource, server.ServerId, start, end, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

        if (!read.CpuHours.Any(h => h.SampledMinutes >= CpuHeadroomEngine.MinimumSampledMinutes))
        {
            var engineGap = ViewerServerTab.EngineGapNote(server.DisplayName, server.EngineEdition, server.EngineKind, "cpu_utilization", awsRdsKind: AwsRdsKind.None);
            if (engineGap is not null)
            {
                return new ViewerPerfCastRead(ViewerPerfCastRead.NotCollected, engineGap, null);
            }

            return new ViewerPerfCastRead(ViewerPerfCastRead.Unavailable, read.CpuHours.Count == 0
                ? string.Create(CultureInfo.InvariantCulture, $"No CPU sample in the {query.LookbackDays}-day window ending {end:o}, so there is nothing to project from. The cpu_utilization collector has not run in it.")
                : string.Create(CultureInfo.InvariantCulture, $"No counted CPU hour in the {query.LookbackDays}-day window ending {end:o}: {read.CpuHours.Count} hours hold CPU samples, but none has {CpuHeadroomEngine.MinimumSampledMinutes} sampled minutes, so there is nothing to project from."),
                null);
        }

        /* The engine is pure CPU work over up to 28 days of hours, so it runs off the UI thread. */
        var request = new CpuProjectionRequest(
            read.CpuHours, read.CpuCounts, read.LoadHours, end, query.LookaheadDays, query.QueriesMultiplier, query.LevelShift,
            CpuHeadroomEngine.DefaultLimitPercent, server.DisplayName, query.LookbackDays);
        var projection = await Task.Run(() => CpuHeadroomEngine.Project(request), cancellationToken);
        return new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, projection);
    }
}
