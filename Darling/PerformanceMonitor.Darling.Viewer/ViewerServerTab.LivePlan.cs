/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using static PerformanceMonitor.Ui.DataGridHelpers;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The "View Cached Plan" surfaces. The SERVICE holds the live connection to the monitored server, so these hand a handle
/// to it over the command channel (<see cref="ViewerDataService.FetchLivePlanAsync"/>, a <c>fetch_plan</c> command) and open
/// the plan it reads from the live plan cache in <see cref="OpenPlanTab"/>. Two keys:
/// <list type="bullet">
///   <item>the query / procedure grids' <c>plan_handle</c>, the plan currently cached, which can differ from the stored one;</item>
///   <item>a deadlock-graph process's or blocked-process-report frame's <c>sql_handle</c> + statement offsets, which opens the
///   plan for any process in the graph and not just the stored victim plan.</item>
/// </list>
///
/// <para>Each fetch enqueues a command, which is a config write, so a read-only <c>viewer</c> seat is refused, with
/// <see cref="ViewerReadOnlyException"/> as the backstop. The ACTUAL plan (re-executing the query with SET STATISTICS XML) is
/// not offered here because it has side effects and belongs behind Apply Fix's informed-consent gate.</para>
/// </summary>
public partial class ViewerServerTab
{
    // ── Query / Procedure grids: fetch the currently-cached plan by plan_handle ──

    /// <summary>
    /// "View Cached Plan" on a Top Queries / Top Procedures row: fetches the plan CURRENTLY in the plan cache by plan_handle.
    /// Gated in XAML on the row's <c>HasLivePlanHandle</c>.
    /// </summary>
    private async void FetchLiveQueryPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is null) return;

        string planHandle;
        string? databaseName;
        string label;
        string? queryText;

        switch (grid.CurrentItem)
        {
            case ViewerQueryStatsRow stats when !string.IsNullOrEmpty(stats.PlanHandle):
                planHandle = stats.PlanHandle;
                databaseName = stats.DatabaseName;
                label = $"Cached Plan - {stats.QueryHash}";
                queryText = stats.QueryText;
                break;
            case ViewerProcedureStatsRow proc when !string.IsNullOrEmpty(proc.PlanHandle):
                planHandle = proc.PlanHandle;
                databaseName = proc.DatabaseName;
                label = $"Cached Plan - {proc.FullName}";
                queryText = null; /* the procedure grid carries no statement text; the plan XML holds its own */
                break;
            default:
                return;
        }

        var argsJson = ViewerDataService.BuildPlanFetchArgsByPlanHandle(planHandle, databaseName);
        await FetchAndOpenLivePlanAsync(argsJson, label, queryText);
    }

    // ── Deadlock grid: fetch the live plan for THIS process (any process in the graph) by its sql_handle ──

    /// <summary>
    /// "View Cached Plan (This Process)" on a deadlock row: fetches the live plan for the right-clicked process by the
    /// sql_handle in its executionStack. Tries the process-level handle then each frame top-down, first cached plan wins.
    /// </summary>
    private async void FetchDeadlockProcessLivePlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is not DeadlockProcessDetail row) return;

        await FetchDeadlockProcessLivePlanAsync(
            row.DeadlockGraphXml, row.ProcessId, row.IsVictim, row.Spid, row.DatabaseName, row.SqlText);
    }

    /// <summary>
    /// The deadlock-process plan fetch behind both the grid's "View Cached Plan (This Process)" item and the graph
    /// viewer's Properties panel button (#6205): one lookup, keyed by the process id inside the graph XML.
    /// </summary>
    private async Task FetchDeadlockProcessLivePlanAsync(
        string graphXml, string processId, bool isVictim, int spid, string databaseName, string sqlText)
    {
        var sideLabel = isVictim ? "Victim" : "Deadlocker";
        var frames = PlanFrameExtractor.ExtractDeadlockProcessFrames(graphXml, processId);
        if (frames.Count == 0)
        {
            ShowNoResolvableHandle(sideLabel.ToLowerInvariant() + " process");
            return;
        }

        await FetchAndOpenBySqlHandleFramesAsync(frames, databaseName, $"Cached Plan - {sideLabel} SPID {spid}", sqlText);
    }

    // ── Blocked Process Reports grid: fetch the live plan for the blocked / blocking process by its sql_handle ──

    private async void FetchBlockedSideLivePlan_Click(object sender, RoutedEventArgs e)
        => await FetchBlockedProcessLivePlanAsync(sender, blockingSide: false);

    private async void FetchBlockingSideLivePlan_Click(object sender, RoutedEventArgs e)
        => await FetchBlockedProcessLivePlanAsync(sender, blockingSide: true);

    /// <summary>
    /// "View Blocked/Blocking Cached Plan" on a blocked-process-report row: fetches the live plan by the sql_handle in its
    /// executionStack frames. Gated in XAML on the row's <c>HasReportXml</c>, because a DMV-snapshot fallback row has no sql_handle.
    /// </summary>
    private async Task FetchBlockedProcessLivePlanAsync(object sender, bool blockingSide)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is not ViewerBlockedProcessRow row) return;

        var sideLabel = blockingSide ? "Blocking" : "Blocked";
        var spid = blockingSide ? row.BlockingSpid : row.BlockedSpid;
        var queryText = blockingSide ? row.BlockingSqlText : row.BlockedSqlText;

        var frames = PlanFrameExtractor.ExtractBlockedProcessFrames(row.BlockedProcessReportXml, blockingSide);
        if (frames.Count == 0)
        {
            ShowNoResolvableHandle(sideLabel.ToLowerInvariant() + " process");
            return;
        }

        await FetchAndOpenBySqlHandleFramesAsync(frames, row.DatabaseName, $"Cached Plan - {sideLabel} SPID {spid}", queryText);
    }

    // ── Shared fetch/display flow ──

    /// <summary>
    /// Fetches ONE plan by plan_handle and opens it, or shows the service's not-in-cache, failure or timeout message.
    /// The poll is cancelable from the overlay's Cancel button.
    /// </summary>
    private async Task FetchAndOpenLivePlanAsync(string argsJson, string label, string? queryText)
    {
        if (BlockedByReadOnlySeat()) return;

        BeginLivePlanFetch(label);
        try
        {
            var result = await _dataService.FetchLivePlanAsync(_server.ServerId, argsJson, _planLoadCts!.Token);
            if (result.Status == LivePlanFetchStatus.Fetched)
            {
                _ = OpenPlanTab(result.PlanXml!, label, queryText); /* HidePlanLoading runs inside OpenPlanTab */
            }
            else
            {
                HidePlanLoading();
                ShowLivePlanOutcome(result);
            }
        }
        catch (OperationCanceledException)
        {
            HidePlanLoading();
        }
        catch (ViewerReadOnlyException)
        {
            HidePlanLoading();
            BlockedByReadOnlySeat(force: true);
        }
        catch (Exception ex)
        {
            HidePlanLoading();
            MessageBox.Show($"Could not fetch the live plan from server {_server.DisplayName}: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Cached Plan Error",
                MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    /// <summary>
    /// Fetches by sql_handle across a process's candidate frames (process-level handle, then executionStack frames top-down)
    /// and opens the FIRST that is still cached. Each frame is one <c>fetch_plan</c> round trip. A "not connected" hard failure
    /// stops the walk, and an evicted frame moves on to the next.
    /// </summary>
    private async Task FetchAndOpenBySqlHandleFramesAsync(
        IReadOnlyList<(string SqlHandle, int StmtStart, int StmtEnd)> frames,
        string databaseName, string label, string? queryText)
    {
        if (BlockedByReadOnlySeat()) return;

        BeginLivePlanFetch(label);
        try
        {
            LivePlanFetchResult? last = null;
            foreach (var frame in frames)
            {
                _planLoadCts!.Token.ThrowIfCancellationRequested();

                var argsJson = ViewerDataService.BuildPlanFetchArgsBySqlHandle(
                    frame.SqlHandle, frame.StmtStart, frame.StmtEnd, databaseName);
                var result = await _dataService.FetchLivePlanAsync(_server.ServerId, argsJson, _planLoadCts.Token);
                last = result;

                if (result.Status == LivePlanFetchStatus.Fetched)
                {
                    _ = OpenPlanTab(result.PlanXml!, label, queryText); /* HidePlanLoading runs inside OpenPlanTab */
                    return;
                }

                /* A hard failure (server not connected) won't improve on the next frame — stop and report it.
                   An evicted plan (NotInCache) might be a different frame's, so keep walking. */
                if (result.Status is LivePlanFetchStatus.Failed or LivePlanFetchStatus.TimedOut)
                {
                    break;
                }
            }

            HidePlanLoading();
            if (last is not null && last.Status != LivePlanFetchStatus.NotInCache)
            {
                ShowLivePlanOutcome(last);
            }
            else
            {
                MessageBox.Show(
                    $"The plan for this process is no longer in the plan cache on {_server.DisplayName}. " +
                    "A deadlock graph / blocked-process report only carries a sql_handle. If that plan has been " +
                    "evicted or recompiled, it can't be recovered.",
                    "Plan Not In Cache", MessageBoxButton.OK, MessageBoxImage.Information);
            }
        }
        catch (OperationCanceledException)
        {
            HidePlanLoading();
        }
        catch (ViewerReadOnlyException)
        {
            HidePlanLoading();
            BlockedByReadOnlySeat(force: true);
        }
        catch (Exception ex)
        {
            HidePlanLoading();
            MessageBox.Show($"Could not fetch the live plan from server {_server.DisplayName}: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Cached Plan Error",
                MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    /// <summary>Shows the Plan Viewer's loading overlay with a fetch-specific label + a fresh cancellation source.</summary>
    private void BeginLivePlanFetch(string label)
    {
        ShowPlanLoading(label);
        PlanLoadingLabel.Text = $"Fetching live plan: {label}";
        _planLoadCts?.Dispose();
        _planLoadCts = new CancellationTokenSource();
    }

    /// <summary>Surfaces a non-fetched outcome (not-in-cache info, or a failure/timeout warning).</summary>
    private void ShowLivePlanOutcome(LivePlanFetchResult result)
    {
        var (caption, icon) = result.Status == LivePlanFetchStatus.NotInCache
            ? ("Plan Not In Cache", MessageBoxImage.Information)
            : ("Cached Plan Fetch Failed", MessageBoxImage.Warning);
        MessageBox.Show(result.Message ?? "The plan could not be fetched.", caption, MessageBoxButton.OK, icon);
    }

    private void ShowNoResolvableHandle(string what)
        => InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                $"The {what} has no resolvable sql_handle in its captured XML. This usually means the query ran as " +
            "dynamic SQL or a system context: SQL Server records a zero handle there and the plan can't be recovered.");

    /// <summary>
    /// True (and shows an explanation) when the seat is read-only, because fetching a live plan enqueues a command.
    /// <paramref name="force"/> shows the message even if IsReadOnly went stale (the enqueue already threw).
    /// </summary>
    private bool BlockedByReadOnlySeat(bool force = false)
    {
        if (!force && !_dataService.IsReadOnly) return false;
        MessageBox.Show(
            "Fetching a live plan asks the service to read the target server's plan cache, which it does by " +
            "running a command: a read-only viewer seat can't enqueue commands. Reconnect with a read-write " +
            "profile to fetch live plans.",
            "Read-Only Viewer", MessageBoxButton.OK, MessageBoxImage.Information);
        return true;
    }
}
