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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The names of <c>sys.dm_exec_query_resource_semaphores.resource_semaphore_id</c> (#7676).</summary>
public static class ResourceSemaphoreNames
{
    public static string Name(short? id) => id switch
    {
        0 => "Regular",
        1 => "Small query",
        null => "-",
        _ => id.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
    };
}

/// <summary>One Resource Semaphore Pressure grid row (#6388): a <see cref="MemoryGrantWindowRow"/> with its instants
/// shown in the display zone. The raw instants stay as the sort keys.</summary>
public sealed record ResourceSemaphorePressureGridRow(
    short? ResourceSemaphoreId, int PoolId, long Snapshots, long PeakWaiters, DateTime PeakWaitersAt, double PeakGrantedMb,
    DateTime PeakGrantedAt, double MinAvailableMb, long TimeoutsInWindow, long ForcedGrantsInWindow, DateTime FirstSnapshotAt,
    DateTime LastSnapshotAt)
{
    /// <summary>The pool as the web names it (#7416): the internal and default pools by name, any other as "Pool N".</summary>
    public string PoolName => ResourceGovernorPools.Name(PoolId);

    /// <summary>The semaphore's name, not its id (#7676): 0 is the regular semaphore, 1 the small-query semaphore
    /// (RESOURCE_SEMAPHORE_SMALL_QUERY). A pool lens row carries no id and shows a dash.</summary>
    public string SemaphoreName => ResourceSemaphoreNames.Name(ResourceSemaphoreId);

    /// <summary>Null on a peak of 0: the shared read's DISTINCT ON picks the newest snapshot when nothing waited, an arbitrary row
    /// and not an event, so the web nulls it too (<c>peak_waiters_at</c>, <c>peak_granted_at</c>). The grid shows a dash.</summary>
    public string? PeakWaitersAtLocal => PeakWaiters > 0 ? HistoryTime.CollectionLocal(PeakWaitersAt) : null;

    public string? PeakGrantedAtLocal => PeakGrantedMb > 0 ? HistoryTime.CollectionLocal(PeakGrantedAt) : null;

    public string FirstSnapshotLocal => HistoryTime.CollectionLocal(FirstSnapshotAt);

    public string LastSnapshotLocal => HistoryTime.CollectionLocal(LastSnapshotAt);

    public static ResourceSemaphorePressureGridRow From(MemoryGrantWindowRow row) => new(
        row.ResourceSemaphoreId, row.PoolId, row.SnapshotsInWindow, row.PeakWaiterCount, row.PeakWaitersAt, row.PeakGrantedMemoryMb,
        row.PeakGrantedAt, row.MinAvailableMemoryMb, row.TimeoutErrorsInWindow, row.ForcedGrantsInWindow, row.FirstSnapshotAt,
        row.LastSnapshotAt);
}

/// <summary>One Resource Semaphore (newest snapshot) grid row (#6388): a <see cref="ResourceSemaphoreRow"/> whose two delta cells
/// are null, and show a dash, when the stored interval is the 0 marker (a restart, a counter reset or a first sighting), the
/// way the latch and spinlock snapshot grids do. The web's <c>get_resource_semaphore</c> nulls its interval and says
/// <c>interval_known: false</c> on the same marker; the fabricated (0, 0) must not read as "no timeouts this interval".</summary>
public sealed record ResourceSemaphoreSnapshotGridRow(ResourceSemaphoreRow Row)
{
    public int PoolId => Row.PoolId;

    /// <summary>The pool as the web names it (#7416): the internal and default pools by name, any other as "Pool N".</summary>
    public string PoolName => ResourceGovernorPools.Name(PoolId);

    public short ResourceSemaphoreId => Row.ResourceSemaphoreId;

    /// <summary>The semaphore's name, not its id (#7676).</summary>
    public string SemaphoreName => ResourceSemaphoreNames.Name(Row.ResourceSemaphoreId);

    public double TargetMemoryMb => Row.TargetMemoryMb;

    /// <summary>Null for the small-query semaphore: the DMV has no max target for it and the store keeps that NULL, so the grid
    /// shows a dash, not a zero ceiling (#7676).</summary>
    public double? MaxTargetMemoryMb => Row.MaxTargetMemoryMb;

    public double TotalMemoryMb => Row.TotalMemoryMb;

    public double AvailableMemoryMb => Row.AvailableMemoryMb;

    public double GrantedMemoryMb => Row.GrantedMemoryMb;

    public double UsedMemoryMb => Row.UsedMemoryMb;

    public int GranteeCount => Row.GranteeCount;

    public int WaiterCount => Row.WaiterCount;

    public long TimeoutErrorCount => Row.TimeoutErrorCount;

    public long ForcedGrantCount => Row.ForcedGrantCount;

    public long? TimeoutErrorCountDelta => DeltaSeriesShaping.ReadableDelta(Row.TimeoutErrorCountDelta, Row.SampleIntervalSeconds);

    public long? ForcedGrantCountDelta => DeltaSeriesShaping.ReadableDelta(Row.ForcedGrantCountDelta, Row.SampleIntervalSeconds);

    public int? SampleIntervalSeconds => Row.SampleIntervalSeconds;

    /// <summary>The Interval (sec) cell - see <see cref="DeltaSeriesShaping.IntervalDisplay"/>.</summary>
    public string IntervalDisplay => DeltaSeriesShaping.IntervalDisplay(Row.SampleIntervalSeconds);
}

/// <summary>One Extension Install Census grid row (#6388): an extension somebody created on the server, with the databases it is
/// created in (at the server's default version or older), how many databases reported, and the server's database count.</summary>
public sealed record PgExtensionCensusGridRow(
    string ExtensionName, long DatabasesCreated, long DatabasesInstalled, long DatabasesOutdated, long DatabasesReporting, long DatabasesTotal)
{
    public static PgExtensionCensusGridRow From(DarlingPgExtensionAvailabilityReader.PgExtensionInstallCensusRow row) => new(
        row.ExtensionName ?? "", row.DatabasesInstalled + row.DatabasesOutdated, row.DatabasesInstalled, row.DatabasesOutdated,
        row.DatabasesReporting, row.DatabasesTotal);
}

/// <summary>
/// #6388: the panels the web had and the Viewer lacked. Resource Semaphore Pressure and Resource Semaphore sit on the Memory &gt;
/// Resource Semaphore sub-tab, Plan Cache by Type under the Plan Cache chart, and Sessions by Application under the Session
/// Stats chart. Each grid shows the rows of the shared <see cref="ViewerDataService"/> <c>WebSqlPanels</c> read, over the toolbar
/// window where the web panel has one. Where the collector does not run on this server, the engine-gap note replaces the grid.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>Loads the Resource Semaphore sub-tab: the window aggregate and the newest snapshot, read concurrently.</summary>
    private async Task LoadResourceSemaphoreAsync(ViewerLoadTimer? timer = null, int readsBeside = 0)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var reads = MemoryReads;

        /* #11847: readsBeside counts the reads another sub-tab's loader has in flight with these (the Memory tab starts them together). */
        using var readFanOut = ViewerReadFanOut.Of(2 + readsBeside);
        /* #9112: both reads are named on the load's clock (Memory's, which calls this), the grid builds are named client steps. */
        var windowTask = Timed(timer, "Resource Semaphore window read", reads.SemaphoreWindow(startUtc, endUtc));
        var latestTask = Timed(timer, "Resource Semaphore snapshot read", reads.SemaphoreLatest(startUtc, endUtc));
        await LoadParts.SettleAsync(Task.WhenAll(windowTask, latestTask));

        /* The two reads are done: release so the engine-gap probes below, a store read each, are not priced at this width. */
        readFanOut.Release();

        var parts = new LoadParts(this, timer, "Resource Semaphore");
        var window = parts.Answered(windowTask, "Resource Semaphore window read", ResourceSemaphorePressureGrid)
            ? windowTask.Result.ConvertAll(ResourceSemaphorePressureGridRow.From) : null;
        var latest = parts.Answered(latestTask, "Resource Semaphore snapshot read", ResourceSemaphoreGrid) ? latestTask.Result : null;
        ClientStep(timer, "Resource Semaphore grid build", () =>
        {
            if (window is not null)
            {
                ResourceSemaphorePressureGrid.ItemsSource = window;
            }

            if (latest is not null)
            {
                ResourceSemaphoreGrid.ItemsSource = latest.ConvertAll(r => new ResourceSemaphoreSnapshotGridRow(r));
            }

            ResourceSemaphoreCollectedText.Text = HistoryTime.SnapshotCollected(latest is { Count: > 0 } ? latest[0].CollectionTime : null, "--");
        });
        parts.Finish();

        if (window is not null)
        {
            await Timed(timer, "Resource Semaphore engine gap read", ShowEngineGapAsync(ResourceSemaphorePressureNoDataMessage, "memory_grant_stats", window.Count, keepsOwnEmptyText: true, (startUtc, endUtc)));
        }

        if (latest is not null)
        {
            await Timed(timer, "Resource Semaphore snapshot engine gap read", ShowEngineGapAsync(ResourceSemaphoreNoDataMessage, "memory_grant_stats", latest.Count, keepsOwnEmptyText: true, (startUtc, endUtc)));
        }
    }

    /// <summary>Fills the Plan Cache by Type grid from the newest snapshot in the window.</summary>
    private async Task RenderPlanCacheByTypeAsync(List<PlanCacheGroupRow> rows, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        ClientStep(timer, "Plan Cache by type grid build", () => PlanCacheByTypeGrid.ItemsSource = rows);
        await Timed(timer, "Plan Cache by type engine gap read", ShowEngineGapAsync(PlanCacheByTypeNoDataMessage, "plan_cache_stats", rows.Count, keepsOwnEmptyText: true, (startUtc, endUtc)));
    }

    /// <summary>Fills the Sessions by Application grid from the newest per-application snapshot.</summary>
    private async Task RenderSessionsByApplicationAsync(List<SessionStatRow> rows, ViewerLoadTimer? timer = null)
    {
        ClientStep(timer, "Sessions by Application grid build", () =>
        {
            SessionsByApplicationGrid.ItemsSource = rows;
            /* The read has no window: it is the newest snapshot of all, so the panel says which instant that is (#3637). */
            SessionsByApplicationCollectedText.Text = HistoryTime.SnapshotCollected(rows.Count > 0 ? rows[0].CollectionTime : null, "--");
        });
        await Timed(timer, "Sessions by Application engine gap read", ShowEngineGapAsync(SessionsByApplicationNoDataMessage, "session_stats", rows.Count, keepsOwnEmptyText: true));
    }
}
