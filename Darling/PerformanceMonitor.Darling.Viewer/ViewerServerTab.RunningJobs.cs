/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Running Jobs inner tab, copied from Lite's Running Jobs grid with reads rewired to Postgres: the latest snapshot of
/// currently-running SQL Agent jobs with their historical duration comparison. The column filters use the shared filter manager
/// (<c>_runningJobsFilterMgr</c>, registered in ViewerServerTab.Filters.cs) and the <c>IsRunningLong</c> highlight is in the XAML
/// row style. The msdb-access banner comes from the store (see <see cref="LoadRunningJobsAsync"/>), where Lite uses a live probe.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>
    /// Running Jobs tab load: the latest-snapshot grid read and the collector-status read (for the msdb banner) run concurrently,
    /// then the grid goes through the filter manager's UpdateData so active column filters survive the refresh.
    /// </summary>
    private async Task LoadRunningJobsAsync(ViewerLoadTimer? timer = null)
    {
        using var readFanOut = ViewerReadFanOut.Of(2);
        _ownNoDataText.TryAdd(RunningJobsNoDataMessage, RunningJobsNoDataMessage.Text); /* the words are kept for when the banner goes away */
        RunningJobsRead read;
        string? status;
        try
        {
            /* #9112: both reads are named on the load's clock. */
            var jobsTask = Timed(timer, "Running Jobs read", _dataService.ReadRunningJobsAsync(_server.ServerId));
            var statusTask = Timed(timer, "Running Jobs collector status read", _dataService.GetLatestRunningJobsCollectorStatusAsync(_server.ServerId));
            read = await jobsTask;
            status = await statusTask;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed read is not "no jobs are running": the grid empties and says the read failed (the caller also reports it
               in the status bar). The grid used to keep whatever its last load said, "No SQL Agent jobs are running." included. */
            _runningJobsFilterMgr!.UpdateData(new System.Collections.Generic.List<RunningJobRow>());
            PerformanceMonitor.Ui.EmptyState.SetMessage(RunningJobsNoDataMessage, RunningJobsReadFailedText());
            RunningJobsNoDataMessage.Visibility = Visibility.Visible;
            throw;
        }

        var jobs = read.Jobs;

        /* Both reads are done, and the not-collected note below may read the store once more. Release here so that read is not
           priced against contention that has already finished. */
        readFanOut.Release();

        ClientStep(timer, "Running Jobs grid build", () => _runningJobsFilterMgr!.UpdateData(jobs));
        /* D20: an empty grid says no job is running, unless the collector was denied msdb (then the banner says why the grid is
           empty, and "no jobs running" would be a claim nobody checked) or the not-collected note applies. */
        var bannerShows = ShouldShowMsdbBanner(status);
        await Timed(timer, "Running Jobs engine gap read", ShowEngineGapAsync(RunningJobsNoDataMessage, "running_jobs", jobs.Count, keepsOwnEmptyText: !bannerShows));

        /* An empty grid whose collector has not collected within the freshness bound says that instead (the gap note and the banner win). */
        if (jobs.Count == 0 && !bannerShows && read.LastGoodCollection is DateTime lastGood
            && RunningJobsNoDataMessage.Text == _ownNoDataText[RunningJobsNoDataMessage])
        {
            ShowRunningJobsNotCurrent(lastGood);
        }

        RunningJobsMsdbWarning.Visibility = bannerShows ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// The Running Jobs empty text when the collector has not collected within its freshness bound: the last good collection, worded
    /// in the Viewer's selected time mode (#8307) like the page's other times, in place of the jobs.
    /// </summary>
    internal void ShowRunningJobsNotCurrent(DateTime lastGoodCollectionUtc)
    {
        PerformanceMonitor.Ui.EmptyState.SetMessage(RunningJobsNoDataMessage, PerformanceMonitor.Alerting.RunningJobsCurrency.NotCurrentNote(lastGoodCollectionUtc, utc => ViewerTimeHelper.FormatForDisplay(utc, "yyyy-MM-dd HH:mm:ss")));
        RunningJobsNoDataMessage.Visibility = Visibility.Visible;
    }

    /// <summary>What the tab says in place of "No SQL Agent jobs are running." when the read itself failed.</summary>
    internal static string RunningJobsReadFailedText() =>
        "The running jobs could not be read. The Viewer log has the cause.";

    /// <summary>
    /// The msdb-access banner rule, from the store because the viewer has no live msdb probe. The stand-in for Lite's
    /// <c>_hasMsdbAccess</c> is ONLY the running_jobs collector's <c>PERMISSIONS</c> outcome, the sole signal that the service was
    /// denied msdb. A transient <c>ERROR</c> (timeout, network blip) is not a permission problem and must not raise the "grant
    /// access" guidance, and <c>SUCCESS</c> or null (never run) hides it. Static and internal so the condition is unit-testable.
    /// </summary>
    internal static bool ShouldShowMsdbBanner(string? runningJobsCollectorStatus) =>
        string.Equals(runningJobsCollectorStatus, "PERMISSIONS", StringComparison.OrdinalIgnoreCase);
}
