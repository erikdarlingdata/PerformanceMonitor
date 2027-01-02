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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's cached answer to "which retention rollups does this store have?", the availability input the #1661 tier routing consults before choosing a relation (#1664).
/// The rollups are runtime TimescaleDB setup, so a plain-PostgreSQL store never has them, and routing an old window there by age alone throws 42P01
/// when raw (which plain PG never drops) holds the complete answer.
/// </summary>
public sealed partial class ViewerDataService
{
    private RollupAvailability _rollups;
    private RollupCoverage _rollupCoverage = RollupCoverage.Unknown;
    private bool _rollupsProbed;
    private DateTime _rollupProbeAtUtc;

    /// <summary>
    /// Re-probe at most this often, so a service upgrade that creates the continuous aggregates mid-session converges without a restart,
    /// and a <c>--backfill-rollups</c> run that moves a coverage floor is picked up (#1759).
    /// </summary>
    private static readonly TimeSpan RollupReprobeInterval = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The store's rollup availability and coverage floors, probed lazily and cached (<see cref="RollupReprobeInterval"/>). A failed
    /// probe answers <see cref="RollupAvailability.None"/> and <see cref="RollupCoverage.Unknown"/>: raw always exists, so it routes
    /// there. Concurrent probes may race, harmlessly. The TTL is unconditional (#1759): coverage moves backwards on backfill and
    /// forwards on a retention drop. No coverage evidence leaves the age ladder in charge.
    /// </summary>
    internal ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupAvailabilityAsync(
        CancellationToken cancellationToken)
        => GetRollupAvailabilityAsync(null, cancellationToken);

    /// <summary>
    /// #10098: <see cref="GetRollupAvailabilityAsync(CancellationToken)"/> for a tab that reads the floors of <paramref name="inlineViews"/> only
    /// (the Daily Summary, <see cref="TimescaleSupport.DailySummaryFloorViews"/>). A cold view outside the set is neither measured on this call nor queued.
    /// Once the set's floors are measured the answer is kept for this set only, for the re-probe interval, and never becomes the shared answer.
    /// Null measures every cold view inline.
    /// </summary>
    internal async ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)> GetRollupAvailabilityAsync(
        IReadOnlyCollection<string>? inlineViews, CancellationToken cancellationToken)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        if (_rollupsProbed && DateTime.UtcNow - _rollupProbeAtUtc < RollupReprobeInterval)
        {
            return (_rollups, _rollupCoverage);
        }

        /* #10098: a tab that reads some floors only keeps its own answer once those floors are measured, for the same interval,
           while views it does not read are still cold. The shared answer above is never handed a coverage that lacks
           another tab's floors. */
        if (inlineViews is not null && _scopedRollups is { } scoped && DateTime.UtcNow - scoped.AtUtc < RollupReprobeInterval
            && string.Equals(scoped.ScopeKey, ScopeKeyOf(inlineViews), StringComparison.Ordinal))
        {
            return (scoped.Rollups, scoped.Coverage);
        }

        RollupAvailability rollups;
        RollupCoverage coverage;
        try
        {
            rollups = await TimescaleSupport.DetectRollupsAsync(_dataSource, cancellationToken);
            coverage = await TimescaleSupport.DetectRollupCoverageAsync(_dataSource, rollups, inlineViews, cancellationToken);
            /* A part of the probe that fails is left out of its answer, and a cancel can be that failure. */
            cancellationToken.ThrowIfCancellationRequested();
        }
        /* The driver can report a cancel as a failure of its own, which says nothing about the store and must not be kept as the answer. */
        catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            /* A store hiccup mid-probe must not take the tab down — raw is the safe answer, and the
               re-probe interval retries soon. */
            rollups = RollupAvailability.None;
            coverage = RollupCoverage.Unknown;
            _ = ex;
        }

        if (inlineViews is not null && coverage.FloorsPending && !coverage.FloorsPendingFor(inlineViews))
        {
            _scopedRollups = new ScopedRollupAnswer(ScopeKeyOf(inlineViews), rollups, coverage, DateTime.UtcNow);
            return (rollups, coverage);
        }

        _rollups = rollups;
        _rollupCoverage = coverage;

        /* #5808: an answer with a floor still pending is used once and not cached: the next call re-probes (a catalog
           read) and picks up the floor the store's background drain measures. */
        _rollupsProbed = !_rollupCoverage.FloorsPending;
        _rollupProbeAtUtc = DateTime.UtcNow;
        return (_rollups, _rollupCoverage);
    }

    /// <summary>#10098: the answer of a probe that measured the floors of one set of views, kept apart from the all-views answer.</summary>
    private sealed record ScopedRollupAnswer(string ScopeKey, RollupAvailability Rollups, RollupCoverage Coverage, DateTime AtUtc);

    private volatile ScopedRollupAnswer? _scopedRollups;

    private static string ScopeKeyOf(IReadOnlyCollection<string> views) => string.Join('|', views.OrderBy(view => view, StringComparer.Ordinal));

    /// <summary>
    /// #5329: whether the hourly route from <paramref name="startUtc"/> can read <paramref name="ioView"/>, the io sibling with
    /// reads and writes. Only when the view exists and its first bucket is at or before the start: a later-starting view (not
    /// backfilled) would under-report, so the route stays on the interval rollup. An absent or empty view is false, not an error.
    /// </summary>
    internal static bool IoHourlyCoversWindow(
        RollupAvailability rollups, RollupCoverage coverage, string ioView, DateTime startUtc)
        => rollups.Has(ioView) && coverage.FloorOf(ioView) is { } floor && floor <= startUtc;

    /// <summary>
    /// #5329: the SQL the hourly arms append for the materialization ceiling: <c>AND bucket &lt; $6</c> when the relation that answers the window's end
    /// has a measured ceiling (<see cref="RollupCoverage.HourlyEndCeiling"/>, the rule the service's MCP reads bind too), else the empty string.
    /// </summary>
    internal static string HourlyCeilingSql(DateTime? ceiling, int index = 6) => ceiling is null ? "" : $"\n        AND   bucket < ${index}";

    /// <summary>Binds the ceiling <see cref="HourlyCeilingSql"/> names, as a naive UTC instant, when there is one.</summary>
    internal static void AddHourlyCeilingParameter(NpgsqlCommand command, DateTime? ceiling)
    {
        if (ceiling is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(ceiling.Value, DateTimeKind.Unspecified) });
        }
    }

    /// <summary>
    /// #5329: the window's real edges for an hourly-routed grid, null when no edge moved. The banner words them when it is drawn,
    /// in the display clock of that moment (<see cref="QueryTagUsageNotes.Hourly"/>).
    /// <paramref name="firstBucket"/> is the first rollup bucket this server holds inside the window (<see cref="RollupCoverage.GetHourlyFirstBucketAsync"/>),
    /// so a server added after the store's oldest names its own start. Null when the server holds no bucket in the window.
    /// </summary>
    internal static HourlyWindowEdges.Edges? HourlyEdges(DateTime startUtc, DateTime endUtc, DateTime? firstBucket, DateTime? ceiling)
    {
        var edges = HourlyWindowEdges.Describe(startUtc, firstBucket, endUtc, ceiling);
        return edges is { ServedEnd: not null, StartDroppedFrom: null, MaterializedTo: null, EndCountedWhole: false } ? null : edges;
    }

    /// <summary>
    /// #13851: whether the rollup holds a bucket of this server in the week before <paramref name="startUtc"/>. <see cref="RollupCoverage.GetHourlyFirstBucketAsync"/>
    /// looks inside the range only, and an idle server has no bucket there. Asked only when the first bucket is late enough to matter.
    /// A failed read answers null: the strip then keeps its zeros, and the banner keeps "Showing since" (#13865).
    /// </summary>
    internal async Task<bool?> RollupReachesBackAsync(
        RollupCoverage coverage, string hourlyView, int serverId, DateTime startUtc, DateTime? firstBucket, CancellationToken cancellationToken)
    {
        if (!RawWindowFloor.IsTruncated(firstBucket, startUtc))
        {
            return false;
        }

        try
        {
            return await coverage.HourlyReachesBackAsync(
                _dataSource, hourlyView, serverId, startUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
        }
        catch (Exception ex)
        {
            if (ex is not OperationCanceledException)
            {
                ViewerLogger.Warn("ViewerDataService", $"The {hourlyView} buckets before the range could not be read | {ex.GetType().Name}: {ex.Message}");
            }

            return null;
        }
    }

    /// <summary>#5329: awaits a probe task whose answer is no longer wanted (the grid read beside it threw) so its fault is
    /// observed here and never reaches <c>App.OnUnobservedTaskException</c> as a second error for one failure. The twin of
    /// <c>DarlingDataReader.ObserveAsync</c>; the grid read's own exception is the one that propagates.</summary>
    internal static async Task ObserveAsync(Task task)
    {
        try { await task; }
        catch (Exception) { /* the grid read's own exception is the one that propagates. */ }
    }

    /// <summary>
    /// #4957: measures each rollup's coverage floor in the background shortly after the Viewer opens its store, so the first routed read
    /// (<see cref="GetRollupAvailabilityAsync"/>) does not wait on the cold <c>min(bucket)</c> sort of each rollup's oldest compressed chunk.
    /// The Viewer is its own process, so the service's warm does not reach it. Fire and forget: <see cref="RollupCoverageWarmup.RunDelayedAsync"/>
    /// never throws, and this method does not touch the Viewer's cached availability answer.
    /// </summary>
    internal Task WarmRollupCoverageAsync(CancellationToken cancellationToken = default)
        => RollupCoverageWarmup.RunDelayedAsync(_dataSource, logger: null, RollupCoverageWarmup.ViewerStartDelay, cancellationToken);
}

/// <summary>
/// #5329: a routed Top Queries / Top Procedures read: the rows, the tier that answered ("raw" or "hourly"), and for an hourly read only the window's real edges
/// (<c>ViewerDataService.HourlyEdges</c>, null when no edge moved), whether the rows came from the io rollup (which keeps reads and writes, so the banner
/// must not call them blank), and the first bucket this server holds in the window.
/// </summary>
public sealed record ViewerRoutedRead<TRow>(
    List<TRow> Rows, string Tier, HourlyWindowEdges.Edges? HourlyEdges, bool IoRoute = false, DateTime? HourlyFirstBucket = null,
    IReadOnlyList<string>? LeftOutDatabases = null)
{
    /// <summary>#11807: true when the hourly Top Procedures page took the whole days of its window from the io daily rollup. Internal: a test
    /// reads it, and no grid or banner carries it.</summary>
    internal bool ServedByDailyMid { get; init; }

    /// <summary>#13851: whether the rollup holds this server's buckets from before the range too, so a late <see cref="HourlyFirstBucket"/> is a quiet
    /// start and not a cut one. Null when the read failed. It never throws. Each call reads the store, so a load calls it once.</summary>
    internal Func<Task<bool?>> RollupReachesBack { get; init; } = () => Task.FromResult<bool?>(false);

    /// <summary>#13865: the range's first hour edge, and the edges of a read that starts there.</summary>
    internal DateTime? RangeStartBucket { get; init; }

    /// <inheritdoc cref="RangeStartBucket"/>
    internal HourlyWindowEdges.Edges? QuietStartEdges { get; init; }

    /// <summary>#13865: what the banner is told when the rollup reaches back past the range: nothing is missing before the first
    /// bucket, so the grid starts where the range does.</summary>
    internal ViewerRoutedRead<TRow> AsQuietStart() => this with { HourlyFirstBucket = RangeStartBucket, HourlyEdges = QuietStartEdges };
}
