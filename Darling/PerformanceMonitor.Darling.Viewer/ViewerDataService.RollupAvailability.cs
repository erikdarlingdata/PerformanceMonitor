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
    /// The store's rollup availability and each rollup's materialized-coverage floor, probed lazily and cached (<see cref="RollupReprobeInterval"/>).
    /// A failed probe answers <see cref="RollupAvailability.None"/> + <see cref="RollupCoverage.Unknown"/>: raw always exists, so routing everything to raw is the
    /// never-wrong fallback, and no coverage evidence leaves the age ladder in charge.
    /// Benignly racy: concurrent tab loads may probe twice, and last-write-wins caches the same answer.
    /// <para>The TTL is unconditional (#1759). A created aggregate is never dropped, but its coverage moves backwards on a backfill and forwards on a retention drop,
    /// so a permanent cache once every rollup exists would pin a pre-backfill floor for the whole session.</para>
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
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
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
    /// #5329: whether the hourly route for a window starting at <paramref name="startUtc"/> can read the io hourly rollup <paramref name="ioView"/>
    /// (<c>query_stats_io_hourly</c> / <c>procedure_stats_io_hourly</c>), the siblings that also keep logical reads, physical reads and logical writes.
    /// True only when the store has the view and its first materialized bucket is at or before the window's start. A view that starts later
    /// (built recently, not backfilled) would leave out the early window and under-report reads, so the route stays on the interval rollup.
    /// An absent or empty view gives the same answer, with no error.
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
    /// #5329: the window's real edges for an hourly-routed grid, in the MCP tools' words (<see cref="HourlyWindowEdges.Note"/>, the text
    /// <c>get_top_queries_by_cpu</c> and <c>get_top_procedures_by_cpu</c> put in their precision note).
    /// <paramref name="firstBucket"/> is the first rollup bucket this server holds inside the window (<see cref="RollupCoverage.GetHourlyFirstBucketAsync"/>),
    /// so a server added after the store's oldest names its own start. Null when the server holds no bucket in the window.
    /// </summary>
    internal static string? HourlyEdgesNote(DateTime startUtc, DateTime endUtc, DateTime? firstBucket, DateTime? ceiling)
    {
        var note = HourlyWindowEdges.Note(startUtc, firstBucket, endUtc, ceiling);
        return string.IsNullOrEmpty(note) ? null : note;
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
/// (<c>ViewerDataService.HourlyEdgesNote</c>, null when no edge moved), whether the rows came from the io rollup (which keeps reads and writes, so the banner
/// must not call them blank), and the first bucket this server holds in the window.
/// </summary>
public sealed record ViewerRoutedRead<TRow>(
    List<TRow> Rows, string Tier, string? HourlyEdgesNote, bool IoRoute = false, DateTime? HourlyFirstBucket = null,
    IReadOnlyList<string>? LeftOutDatabases = null)
{
    /// <summary>#11807: true when the hourly Top Procedures page took the whole days of its window from the io daily rollup. Internal: a test
    /// reads it, and no grid or banner carries it.</summary>
    internal bool ServedByDailyMid { get; init; }
}
