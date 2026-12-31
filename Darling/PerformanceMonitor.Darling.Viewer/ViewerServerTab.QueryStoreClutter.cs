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
using System.Windows.Controls;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Query Store Clutter sub-tab (#3797), the desktop view of <c>get_query_store_clutter</c>. Grid, recommendation
/// pane and overhead block come from one <see cref="ViewerDataService.GetQueryStoreClutterAsync"/> call, shared with the
/// MCP tool and web panel. No slicer or comparison: the verdict is over the whole window.
/// <para>Clutter is per DATABASE (the grid), overhead (<c>QDS_*</c> waits, memory clerks) is per SERVER. An excluded
/// replica still gets a row with its reason, so "not cluttered" differs from "not shown".</para>
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>The number of the newest clutter load, so an older one's late reason for no rows is dropped.</summary>
    private int _queryStoreClutterLoad;

    /// <summary>
    /// Loads the clutter grid, the per-server overhead block and the server-level note over the toolbar's
    /// window. The shell's <c>LoadInnerTabAsync</c> owns the try/catch that surfaces failures.
    /// </summary>
    private async Task LoadQueryStoreClutterAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        /* #9887: the slow-load line names this sub-tab and its reads (see LoadQueryStoreRegressionsAsync). */
        timer?.Surface = "Queries > Query Store Clutter";
        var load = ++_queryStoreClutterLoad;
        /* #4966: the probe starts beside the read, and both take the window the caller worked out once. The panel draws from two ranged
           sources, the plan churn from query_store_stats and the read cost from the collection log, so the coverage rule applies to each
           and the note names the later of the two starts; the config and memory-clerk sections show the newest snapshot only, and the
           rows are per database and name no time. */
        /* #5022: two reads in flight, the panel's own (its five arms one after another) and the probe (its two calls one after another).
           The shell's LoadInnerTabAsync declares no width, so this load does, before either starts. */
        using var readFanOut = ViewerReadFanOut.Of(2);

        var dataStartTask = Timed(timer, "data start", QueriesReadsOverride?.ClutterDataStart?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStoreClutterDataStartAsync(_server.ServerId, startUtc, endUtc));
        var readTask = Timed(timer, "grid read", QueriesReadsOverride?.Clutter?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryStoreClutterAsync(
            _server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter), result => result.Databases.Count);

        /* A read that throws skips the banner step below, so the probe would go unawaited: the helper watches it then, and a probe that
           fails later is a warning and not an unobserved-exception Error. */
        try
        {
            await AwaitReadWatchingProbeAsync(readTask, dataStartTask, "Query Store Clutter");
        }
        catch (Exception) when (!ViewerReadScope.Current.IsCancellationRequested)
        {
            /* #13846: the grids are emptied with the page. These texts stand outside them. */
            PerformanceMonitor.Ui.EmptyState.SetMessage(QueryStoreOverheadNote, null);
            PerformanceMonitor.Ui.EmptyState.SetMessage(QueryStoreClutterServerNote, null);
            QueryStoreClutterServerNote.Visibility = Visibility.Collapsed;
            QueryStoreClutterRecommendation.Text = string.Empty;
            throw;
        }

        var result = readTask.Result;

        /* The read is done: end the declared width here, before the banner step below awaits the probe. */
        readFanOut.Release();

        _queryStoreClutterFilterMgr!.UpdateData(result.Databases);

        /* NO default sort, unlike the grids beside this one, and that is the correct answer rather than an
           omission. The composition orders rows worst-first by BAND, then the read-cost share, then plans per
           query — three keys a DataGrid's single-column SortDescription cannot express. The nearest
           single-column stand-in would be the Verdict text descending, which sorts alphabetically and puts
           Warning above Critical: a default sort that silently reverses the ranking the rows arrived in. The
           arrival order IS the ranking, and it is left alone until the user sorts a column themselves. */

        QueryStoreOverheadGrid.ItemsSource = result.Overhead.Waits;
        /* No filter manager shows this grid's empty text. A range the collector did not watch says so in its place (#13036). */
        PerformanceMonitor.Ui.EmptyState.Show(QueryStoreOverheadGrid, result.Overhead.Waits.Count == 0, result.Overhead.WaitsNote);
        ShowQueryStoreOverheadNote(QueryStoreOverheadNote, result.Overhead);

        var asksForReason = result.Databases.Count == 0 && result.Overhead.ServerNote is null;
        if (!asksForReason)
        {
            ShowServerNote(result.Overhead.ServerNote);
        }

        /* A reload keeps whichever row is still selected explained, and clears the pane when the selection
           did not survive the refresh — a stale paragraph under a different row is worse than no paragraph. */
        ShowSelectedQueryStoreClutterRecommendation();
        await ShowQueryStoreClutterDataStartAsync(QueryStoreClutterTruncationBanner, dataStartTask, startUtc);

        /* #14217: an empty grid says why, for example on a readable secondary, where Query Store is not collected. A refresh keeps the reason shown until the new answer. */
        if (asksForReason)
        {
            string? reason = null;
            try
            {
                var (readableSecondary, staleCapture) = await Timed(timer, "empty reason read",
                    QueriesReadsOverride?.ClutterEmptyReason?.Invoke() ?? _dataService.GetQueryStoreEmptyReasonAsync(_server.ServerId, _server.DisplayName));
                reason = readableSecondary ?? staleCapture;
            }
            finally
            {
                if (load == _queryStoreClutterLoad && !ViewerReadScope.Current.IsCancellationRequested)
                {
                    ShowServerNote(reason);
                }
            }
        }

        void ShowServerNote(string? note)
        {
            PerformanceMonitor.Ui.EmptyState.SetMessage(QueryStoreClutterServerNote, note);
            QueryStoreClutterServerNote.Visibility = note is null ? Visibility.Collapsed : Visibility.Visible;
        }
    }

    /// <summary>The memory line, with the clerks and how the overhead is measured in its tooltip (#12805).</summary>
    internal static void ShowQueryStoreOverheadNote(System.Windows.Controls.TextBlock note, ViewerDataService.QueryStoreOverheadSummary overhead)
        => PerformanceMonitor.Ui.EmptyState.SetShortened(
            note,
            overhead.MemoryClerkShort,
            overhead.MemoryClerk
            + " Sleep waits excluded at collection: "
            + overhead.ExcludedWaitTypes
            + ". The proxy is the non-sleep QDS_* waits plus those clerks, and it is a proxy, not the whole of Query Store's cost.");

    /// <summary>
    /// Raises or hides the panel's "Showing since" banner (#4966). The probe
    /// (<see cref="ViewerDataService.GetQueryStoreClutterDataStartAsync"/>, the later of the churn and read cost starts) is
    /// compared with the window start. <c>internal static</c> so store-backed tests run the tab's step.
    /// </summary>
    /// <param name="banner">The panel's banner.</param>
    /// <param name="probe">The panel's data-start probe, started beside its read.</param>
    /// <param name="startUtc">The start of the window the panel just drew, the same one its read and probe took.</param>
    internal static async Task ShowQueryStoreClutterDataStartAsync(TextBlock banner, Task<DateTime?> probe, DateTime startUtc) =>
        UpdateTruncationBanner(banner, await DataStartOrNullAsync(probe, "Query Store Clutter"), startUtc);

    /// <summary>Selecting a database shows its recommendation whole — the composition's sentences, never
    /// re-worded here, so this pane and the MCP payload say the same thing.</summary>
    private void QueryStoreClutterGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!ReferenceEquals(e.OriginalSource, QueryStoreClutterGrid))
        {
            return;
        }

        ShowSelectedQueryStoreClutterRecommendation();
    }

    private void ShowSelectedQueryStoreClutterRecommendation()
    {
        if (QueryStoreClutterGrid.Items.Count == 0)
        {
            QueryStoreClutterRecommendation.Text = string.Empty;
            return;
        }

        var row = QueryStoreClutterGrid.SelectedItem as ViewerDataService.QueryStoreClutterRow;
        QueryStoreClutterRecommendation.Text = row is null || string.IsNullOrWhiteSpace(row.Recommendation)
            ? "Select a database above for its recommendation."
            : row.DatabaseName + ": " + row.Recommendation;
    }
}
