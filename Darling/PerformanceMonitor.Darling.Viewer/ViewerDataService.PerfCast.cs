/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
/// <see cref="Message"/> the sentence. <see cref="ReadAssumptions"/> are the CPU read's own, the ones <c>get_headroom_projection</c>
/// lists after the engine's. <see cref="Limits"/> is the SQL Server and edition limits section, null when there is no projection.
/// </summary>
public sealed record ViewerPerfCastRead(
    string Status,
    string? Message,
    CpuProjection? Projection,
    IReadOnlyList<PerfCastAssumption>? ReadAssumptions = null,
    ViewerPerfCastLimits? Limits = null)
{
    public const string Data = "data";
    public const string NotCollected = "not_collected";
    public const string Unavailable = "unavailable";
}

/// <summary>
/// The SQL Server and edition limits for the PerfCast tab (#10529), judged by <see cref="SqlLimitsJudge"/> from
/// <see cref="DarlingSqlLimitsReader"/>'s facts, the read and the step <c>get_headroom_projection</c>'s limits section takes.
/// <see cref="Status"/> is <c>ok</c> with one summary per finding, the read's own word (<c>not_collected</c> or <c>unavailable</c>)
/// with <see cref="Message"/> its sentence, or <see cref="Failed"/> when the read threw or timed out.
/// </summary>
public sealed record ViewerPerfCastLimits(string Status, string? Message, IReadOnlyList<SqlLimitSummary> Summaries)
{
    public const string Failed = "failed";

    /// <summary>The sentence of a limits read that threw or timed out. The CPU projection beside it is unaffected.</summary>
    public const string FailedMessage = "The SQL Server and edition limits are not stated: the store read failed. The CPU projection is unaffected.";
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
        var limits = await ReadPerfCastLimitsAsync(server, end, query.LookbackDays, request, projection, cancellationToken);
        return new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, projection, read.ReadAssumptions(), limits);
    }

    /// <summary>
    /// The SQL Server and edition limits at the projection's as-of over its lookback, read and judged as <c>get_headroom_projection</c>
    /// reads and judges them, server-wide (the tab has no database picker). A read that throws or times out answers
    /// <see cref="ViewerPerfCastLimits.Failed"/>, so the CPU projection still shows. Only the caller's own cancellation propagates.
    /// </summary>
    private async Task<ViewerPerfCastLimits> ReadPerfCastLimitsAsync(
        DarlingServer server, DateTime end, int lookbackDays, CpuProjectionRequest request, CpuProjection projection, CancellationToken cancellationToken)
    {
        try
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(
                _dataSource, server.ServerId, server.DisplayName, end, lookbackDays * 24, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
            var judged = await Task.Run(() => SqlLimitsJudge.Judge(facts, request, projection, null), cancellationToken);
            return new ViewerPerfCastLimits(judged.Status, judged.Reason, judged.Summaries);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return new ViewerPerfCastLimits(ViewerPerfCastLimits.Failed, ViewerPerfCastLimits.FailedMessage, Array.Empty<SqlLimitSummary>());
        }
    }
}
