/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using Microsoft.Win32;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.FileSaveHelper;
using static PerformanceMonitor.Ui.DataGridHelpers;
using PerformanceMonitor.PlanAnalysis;

using PerformanceMonitorLite;
namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    private async void DownloadQueryStatsPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not QueryStatsRow row) return;
        if (PerformanceMonitor.Common.QueryHashIdentity.IsUnknown(row.QueryHash))
        {
            MessageBox.Show(PerformanceMonitor.Common.QueryHashIdentity.SharedNoPlanText, "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        btn.IsEnabled = false;
        btn.Content = "...";
        try
        {
            string? plan = null;
            var source = "collected data";

            // Try DuckDB first
            try
            {
                plan = await Task.Run(() => _dataService.GetCachedQueryPlanAsync(_serverId, row.QueryHash));
            }
            catch
            {
                // DuckDB lookup failed, fall through to live server
            }

            // Fall back to live server
            if (string.IsNullOrEmpty(plan))
            {
                var connStr = LivePlanConnectionString(row.DatabaseName);
                plan = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryPlanOnDemandAsync(connStr, row.QueryHash));
                source = "live server";
            }

            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show("No query plan found in collected data or the live plan cache for this query hash.", "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            if (SavePlanFile(plan, $"QueryPlan_{row.QueryHash}")) btn.Content = $"Saved ({source})";
            return;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            MessageBox.Show($"Could not get the plan for server {_server.DisplayName} from the collected data or the live plan cache: {DuckDbMemoryLimitSetting.Describe(ex)}. A plan that has left the plan cache can no longer be fetched.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            if (btn.Content is "...")
                btn.Content = "Download";
            btn.IsEnabled = true;
        }
    }

    private async void DownloadProcedurePlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not ProcedureStatsRow row) return;
        if (string.IsNullOrEmpty(row.ObjectName)) return;

        btn.IsEnabled = false;
        btn.Content = "...";
        try
        {
            string? plan = null;
            var source = "collected data";

            // Try DuckDB first — match by plan_handle in query_stats
            if (!string.IsNullOrEmpty(row.PlanHandle))
            {
                try
                {
                    plan = await Task.Run(() => _dataService.GetCachedProcedurePlanAsync(_serverId, row.PlanHandle));
                }
                catch
                {
                    // DuckDB lookup failed, fall through to live server
                }
            }

            // Fall back to live server
            if (string.IsNullOrEmpty(plan))
            {
                var connStr = LivePlanConnectionString(row.DatabaseName);
                plan = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchProcedurePlanOnDemandAsync(connStr, row.DatabaseName, row.SchemaName, row.ObjectName));
                source = "live server";
            }

            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show("No query plan found in collected data or the live plan cache for this procedure.", "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            if (SavePlanFile(plan, $"ProcPlan_{row.FullName}")) btn.Content = $"Saved ({source})";
            return;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            MessageBox.Show($"Could not get the plan for server {_server.DisplayName} from the collected data or the live plan cache: {DuckDbMemoryLimitSetting.Describe(ex)}. A plan that has left the plan cache can no longer be fetched.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            if (btn.Content is "...")
                btn.Content = "Download";
            btn.IsEnabled = true;
        }
    }

    /// <summary>#13796: a stored plan whose read failed, which is not "no plan".</summary>
    private void ShowStoredPlanNotRead(Exception ex) => ShowPlanNotRead(ex, "The stored plan could not be read");

    private void ShowPlanNotRead(Exception ex, string what)
    {
        AppLogger.Warn("ServerTab", $"[{_server.DisplayName}] {what}: {ex.Message}");
        InAppMessage.Show(Window.GetWindow(this), "Plan Not Read", $"{what}: {DuckDbMemoryLimitSetting.Describe(ex)}");
    }

    private async void DownloadSnapshotPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not QuerySnapshotRow row) return;

        if (!row.HasQueryPlan)
        {
            InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                "No estimated plan is stored for this row. The plan may have left the plan cache before it could be captured.");
            return;
        }

        btn.IsEnabled = false;
        var originalContent = btn.Content;
        btn.Content = "...";
        try
        {
            /* #4239: the grid no longer carries the payload in-row — fetch it by capture key. */
            var plan = await Task.Run(() => _dataService.ResolveSnapshotEstimatedPlanAsync(_serverId, row));
            if (plan == null)
            {
                InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                "No estimated plan is stored for this row. The plan may have left the plan cache before it could be captured.");
                return;
            }

            SavePlanFile(plan, $"EstimatedPlan_Session{row.SessionId}");
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            ShowStoredPlanNotRead(ex);
        }
        finally
        {
            btn.Content = originalContent;
            btn.IsEnabled = true;
        }
    }

    private async void DownloadSnapshotLivePlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not QuerySnapshotRow row) return;

        if (!row.HasLiveQueryPlan)
        {
            InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                "No live query plan is stored for this row. The query may have completed before the plan could be captured.");
            return;
        }

        btn.IsEnabled = false;
        var originalContent = btn.Content;
        btn.Content = "...";
        try
        {
            var plan = await Task.Run(() => _dataService.ResolveSnapshotLivePlanAsync(_serverId, row));
            if (plan == null)
            {
                InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                "No live query plan is stored for this row. The query may have completed before the plan could be captured.");
                return;
            }

            SavePlanFile(plan, $"ActualPlan_Session{row.SessionId}");
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            ShowStoredPlanNotRead(ex);
        }
        finally
        {
            btn.Content = originalContent;
            btn.IsEnabled = true;
        }
    }

    private void ShowPlanLoading(string label)
    {
        PlanLoadingLabel.Text = $"Executing: {label}";
        PlanEmptyState.Visibility = Visibility.Collapsed;
        PlanTabControl.Visibility = Visibility.Collapsed;
        PlanLoadingState.Visibility = Visibility.Visible;
        PlanViewerTabItem.IsSelected = true;
    }

    private void HidePlanLoading()
    {
        PlanLoadingState.Visibility = Visibility.Collapsed;
        if (PlanTabControl.Items.Count > 0)
            PlanTabControl.Visibility = Visibility.Visible;
        else
            PlanEmptyState.Visibility = Visibility.Visible;
    }

    /// <summary>
    /// The fetch behind the Query Store grid's inline View button, where something other than the monitored server answers
    /// it. Null is the fetch from the monitored server's Query Store by the row's plan id.
    /// </summary>
    internal Func<QueryStoreRow, Task<string?>>? QueryStorePlanFetch { get; set; }

    /// <summary>Shows the inline View button's message (text, title, icon): a message box, unless something else is set to take it.</summary>
    internal Action<string, string, MessageBoxImage> PlanMessage { get; set; } =
        (text, title, image) => MessageBox.Show(text, title, MessageBoxButton.OK, image);

    /// <summary>The inline View click that ran last: complete once its plan is on screen or its message has been shown.</summary>
    internal Task InlineQueryStorePlanView { get; private set; } = Task.CompletedTask;

    private async Task<string?> FetchQueryStorePlanFromServerAsync(QueryStoreRow row)
    {
        var connStr = LivePlanConnectionString(row.DatabaseName);
        return await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryStorePlanAsync(connStr, row.DatabaseName, row.PlanId));
    }

    /// <summary>
    /// #1980: the Query Store grid's inline "View" button. Lite's QS rows carry no plan text, so the plan is fetched from the
    /// monitored server's Query Store by plan id, as the context menu and history window do, and opened in the Plan Viewer
    /// (<see cref="OpenPlanTab"/>). XAML gates the button on <c>HasQueryPlan</c>. A plan absent from Query Store gets the history
    /// window's "Plan Not Found" message, and a failed fetch says why and leaves the grid showing.
    /// </summary>
    private async void ViewQueryStorePlanInline_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not QueryStoreRow row) return;
        if (row.PlanId <= 0) return;
        // A second click while the fetch is running is dropped.
        if (btn.Content is "...") return;

        InlineQueryStorePlanView = ViewQueryStorePlanInlineAsync(btn, row);
        await InlineQueryStorePlanView;
    }

    private async Task ViewQueryStorePlanInlineAsync(Button btn, QueryStoreRow row)
    {
        btn.Content = "...";
        try
        {
            string? plan;
            try
            {
                plan = await (QueryStorePlanFetch ?? FetchQueryStorePlanFromServerAsync)(row);
            }
            catch (Exception ex) when (!ReadScope.IsCancelled)
            {
                PlanMessage($"Could not get the plan for server {_server.DisplayName} from Query Store: {DuckDbMemoryLimitSetting.Describe(ex)}.", "Error", MessageBoxImage.Error);
                return;
            }

            if (string.IsNullOrEmpty(plan))
            {
                PlanMessage("No query plan found in Query Store for this plan ID.", "Plan Not Found", MessageBoxImage.Information);
                return;
            }

            var opened = OpenPlanTab(plan, $"QS Plan - Q{row.QueryId}/P{row.PlanId}", row.QueryText);
            PlanViewerTabItem.IsSelected = true;
            await opened;
        }
        finally
        {
            btn.Content = "View";
        }
    }

    // Returns a Task (not async void) so the Ctrl+V paste handler can await it inside its _pasteInProgress
    // guard -- the guard must span the off-thread parse in LoadPlan, not just the clipboard read (#2870).
    // Non-paste "View Plan" callers discard the Task (_ = OpenPlanTab(...)); CS4014 is an error in this project.
    private async Task OpenPlanTab(string planXml, string label, string? queryText = null)
    {
        HidePlanLoading();
        var viewer = new PlanViewerControl { AccuracyRatioDivergenceLimit = App.AccuracyRatioDivergenceLimit };
        viewer.AnalyzerConfig = App.AnalyzerConfig;
        try
        {
            /* #4530: the server's edition/MAXDOP for rule 38, best-effort (null on a missing row or a
               read failure, same as GetServerMetadataForPlanAnalysisAsync's own contract). */
            /* #5457: off the UI thread, so a held store lock cannot freeze the window (see ServerTab.BlockChain). */
            viewer.ServerMetadata = await Task.Run(() => _dataService.GetServerMetadataForPlanAnalysisAsync(_serverId));
            /* The Server Context card names the server as the store knows it, else as this tab does. */
            if (viewer.ServerMetadata is { ServerName: null } metadata)
                metadata.ServerName = _server.DisplayName;
            /* LoadPlan parses+analyzes off the UI thread; it throws XmlException for malformed
               plan XML, replacing the redundant up-front XDocument.Parse validation. */
            await viewer.LoadPlan(planXml, label, queryText);
        }
        catch (System.Xml.XmlException ex)
        {
            viewer.Cleanup();
            MessageBox.Show(
                $"The plan XML is not valid:\n\n{ex.Message}",
                "Invalid Plan XML",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
            return;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            viewer.Cleanup();
            MessageBox.Show(
                $"Failed to load the execution plan:\n\n{ex.Message}",
                "Plan Load Error",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
            return;
        }

        var header = new StackPanel { Orientation = System.Windows.Controls.Orientation.Horizontal };
        /* #4678: an empty implicit TextBlock style shadows the theme's app-level one for this header only, so the label inherits the TabItem's Foreground (AccentForegroundBrush on the selected tab) instead of the style's ForegroundBrush. Set here, not on the TabItem style: the tab BODY is also logically parented to the TabItem. */
        header.Resources.Add(typeof(TextBlock), new Style(typeof(TextBlock)));
        header.Children.Add(new TextBlock
        {
            Text = label.Length > 30 ? label[..30] + "…" : label,
            VerticalAlignment = System.Windows.VerticalAlignment.Center,
            ToolTip = label
        });
        var closeBtn = new Button
        {
            Style = (Style)FindResource("TabCloseButton")
        };
        header.Children.Add(closeBtn);

        var tab = new TabItem { Header = header, Content = viewer };
        closeBtn.Tag = tab;
        closeBtn.Click += ClosePlanTab_Click;

        PlanTabControl.Items.Add(tab);
        PlanTabControl.SelectedItem = tab;
        PlanEmptyState.Visibility = Visibility.Collapsed;
        PlanTabControl.Visibility = Visibility.Visible;
    }

    private void ClosePlanTab_Click(object sender, RoutedEventArgs e)
    {
        if (sender is Button btn && btn.Tag is TabItem tab)
        {
            (tab.Content as PlanViewerControl)?.Cleanup();
            PlanTabControl.Items.Remove(tab);
            if (PlanTabControl.Items.Count == 0)
            {
                PlanTabControl.Visibility = Visibility.Collapsed;
                PlanEmptyState.Visibility = Visibility.Visible;
            }
        }
    }

    private void CancelPlanButton_Click(object sender, RoutedEventArgs e)
    {
        _actualPlanRun.Cancel();
    }

    private async void ViewEstimatedPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem == null) return;

        string? planXml = null;
        string? queryText = null;
        string label = "Stored Plan";

        switch (grid.CurrentItem)
        {
            case QuerySnapshotRow snap:
                queryText = snap.QueryText;
                /* #4239: fetch by capture key (or read the in-row XML a Live Snapshot row already has —
                   ResolveSnapshot*PlanAsync tries that first). Live preferred over estimated, same as the
                   old in-row `LiveQueryPlan ?? QueryPlan`. */
                try
                {
                    planXml = await Task.Run(() => _dataService.ResolveSnapshotLivePlanAsync(_serverId, snap));
                    label = planXml != null
                        ? $"Plan - SPID {snap.SessionId}"
                        : $"Est Plan - SPID {snap.SessionId}";
                    if (planXml == null)
                        planXml = await Task.Run(() => _dataService.ResolveSnapshotEstimatedPlanAsync(_serverId, snap));
                }
                catch (Exception ex) when (!ReadScope.IsCancelled)
                {
                    ShowStoredPlanNotRead(ex);
                    return;
                }
                break;
            case QueryStatsRow stats:
                planXml = stats.QueryPlan;
                queryText = stats.QueryText;
                label = $"Est Plan - {stats.QueryHash}";
                // Fetch on demand if not already loaded
                if (string.IsNullOrEmpty(planXml))
                    planXml = await FetchPlanByHash(stats.QueryHash, stats.DatabaseName);
                break;
            case ProcedureStatsRow proc:
                label = $"Est Plan - {proc.FullName}";
                queryText = proc.FullName;
                try
                {
                    var connStr = LivePlanConnectionString(proc.DatabaseName);
                    planXml = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchProcedurePlanOnDemandAsync(
                        connStr, proc.DatabaseName, proc.SchemaName, proc.ObjectName));
                }
                catch { }
                break;
            case QueryStoreRow qs:
                label = $"Est Plan - QS {qs.QueryId}";
                queryText = qs.QueryText;
                if (qs.PlanId > 0)
                {
                    try
                    {
                        var connStr = LivePlanConnectionString(qs.DatabaseName);
                        planXml = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryStorePlanAsync(connStr, qs.DatabaseName, qs.PlanId));
                    }
                    catch { }
                }
                break;
            case QueryStatsComparisonItem comp:
                queryText = comp.QueryText;
                label = $"Est Plan - {comp.QueryHash}";
                if (!string.IsNullOrEmpty(comp.QueryHash))
                    planXml = await FetchPlanByHash(comp.QueryHash, comp.DatabaseName);
                break;
            case ProcedureStatsComparisonItem procComp:
                label = $"Est Plan - {procComp.FullName}";
                queryText = procComp.FullName;
                try
                {
                    var procConnStr = LivePlanConnectionString(procComp.DatabaseName);
                    planXml = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchProcedurePlanOnDemandAsync(procConnStr, procComp.DatabaseName, procComp.SchemaName, procComp.ObjectName));
                }
                catch { }
                break;
        }

        if (!string.IsNullOrEmpty(planXml))
        {
            _ = OpenPlanTab(planXml, label, queryText);
            PlanViewerTabItem.IsSelected = true;
        }
        else
        {
            InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                grid.CurrentItem is QuerySnapshotRow
                    ? "No plan is stored for this row. The plan may have left the plan cache before it could be captured."
                    : "No query plan is available for this row. The plan may have been evicted from the plan cache since it was last collected.");
        }
    }

    private async void GetActualPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem == null) return;

        /* #5639: one actual-plan read at a time. A second click while the first is open returns before it opens a second prompt. */
        if (_actualPlanRequestOpen) return;
        _actualPlanRequestOpen = true;
        try
        {
            string? queryText = null;
            string? databaseName = null;
            string? planXml = null;
            string? isolationLevel = null;
            string label = "Actual Plan";
            Exception? planNotRead = null;

            Mouse.OverrideCursor = Cursors.Wait;
            try
            {
                switch (grid.CurrentItem)
                {
                    case QuerySnapshotRow snapshot:
                        queryText = snapshot.QueryText;
                        databaseName = snapshot.DatabaseName;
                        isolationLevel = snapshot.TransactionIsolationLevel;
                        label = $"Actual Plan - SPID {snapshot.SessionId}";
                        /* #4239: fetch BEFORE QueryModificationDetector.Detect below judges planXml — a null plan
                           fails safe to "this may modify data" for every click, not just the genuinely plan-less ones. */
                        try
                        {
                            planXml = await Task.Run(() => _dataService.ResolveSnapshotLivePlanAsync(_serverId, snapshot))
                                ?? await Task.Run(() => _dataService.ResolveSnapshotEstimatedPlanAsync(_serverId, snapshot));
                        }
                        catch (Exception ex) when (!ReadScope.IsCancelled)
                        {
                            planNotRead = ex;
                        }
                        break;
                    case QueryStatsRow stats:
                        queryText = stats.QueryText;
                        databaseName = stats.DatabaseName;
                        label = $"Actual Plan - {stats.QueryHash}";
                        if (QueryModificationDetector.IsUsableQueryHash(stats.QueryHash))
                        {
                            try { planXml = await FetchPlanByHash(stats.QueryHash, stats.DatabaseName); }
                            catch (Exception ex) when (!ReadScope.IsCancelled) { planNotRead = ex; }
                        }
                        break;
                    case QueryStoreRow qs:
                        queryText = qs.QueryText;
                        databaseName = qs.DatabaseName;
                        label = $"Actual Plan - QS {qs.QueryId}";
                        if (qs.PlanId > 0)
                        {
                            try
                            {
                                var connStr = LivePlanConnectionString(qs.DatabaseName);
                                planXml = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryStorePlanAsync(connStr, qs.DatabaseName, qs.PlanId));
                            }
                            catch (Exception ex) when (!ReadScope.IsCancelled) { planNotRead = ex; }
                        }
                        break;
                    case QueryStatsComparisonItem comp:
                        queryText = comp.QueryText;
                        databaseName = comp.DatabaseName;
                        label = $"Actual Plan - {comp.QueryHash}";
                        if (QueryModificationDetector.IsUsableQueryHash(comp.QueryHash))
                        {
                            try { planXml = await FetchPlanByHash(comp.QueryHash, comp.DatabaseName); }
                            catch (Exception ex) when (!ReadScope.IsCancelled) { planNotRead = ex; }
                        }
                        break;
                }
            }
            finally
            {
                Mouse.OverrideCursor = null;
            }

            if (string.IsNullOrWhiteSpace(queryText))
            {
                MessageBox.Show("No query text available for this row.", "No Query Text",
                    MessageBoxButton.OK, MessageBoxImage.Warning);
                return;
            }

            if (planNotRead is not null)
                ShowPlanNotRead(planNotRead, "The plan of this row could not be read, so whether the query changes data is judged without it");

            /* Data-modification gate: detect from the estimated plan XML (fail-safe to "modifying" when the plan
               can't be analyzed) and flag it PROMINENTLY — distinct from the normal warning — since re-executing an
               INSERT/UPDATE/DELETE/MERGE RE-APPLIES those writes to the database. FLAG, don't refuse: the operator
               decides with eyes open. */
            var modification = QueryModificationDetector.Detect(planXml, queryText);
            var modificationWarning = QueryModificationDetector.BuildConsentWarning(modification, databaseName);

            var prompt = new StringBuilder();
            if (modificationWarning.Length > 0)
            {
                prompt.AppendLine(modificationWarning);
                prompt.AppendLine("──────────────────────────────────────────");
                prompt.AppendLine();
            }
            prompt.AppendLine("You are about to execute this query on " +
                QueryModificationDetector.BuildConsentTarget(_server.ServerName, databaseName) + ".");
            prompt.AppendLine();
            prompt.AppendLine(QueryModificationDetector.BuildConsentQueryText(queryText));
            prompt.AppendLine("Make sure you understand what the query does before proceeding.");
            prompt.AppendLine("The query will execute with SET STATISTICS XML ON to capture the actual plan.");
            prompt.AppendLine("All data results will be discarded.");
            prompt.AppendLine();
            prompt.AppendLine(QueryModificationDetector.CapturedQueryNotice);

            var result = MessageBox.Show(
                prompt.ToString(),
                QueryModificationDetector.BuildConsentTitle(modification),
                MessageBoxButton.OKCancel,
                MessageBoxImage.Warning);

            if (result != MessageBoxResult.OK) return;

            ShowPlanLoading(label);

            var actualPlanToken = _actualPlanRun.Begin();

            try
            {
                var connectionString = _credentialResolver.GetConnectionString(_server);

                /* #4348: the re-run's plan comes from the monitored server, not the collected rows, so it is judged here. */
                var actualPlanXml = await LivePlanDisplay.FilterAsync(await ActualPlanExecutor.ExecuteForActualPlanAsync(
                    connectionString,
                    databaseName ?? "",
                    queryText,
                    planXml,
                    isolationLevel,
                    isAzureSqlDb: false,
                    timeoutSeconds: 0,
                    actualPlanToken,
                    productName: "SQL Server Performance Monitor Lite"));

                /* #7181: the tab closed while the query ran; there is no tab left to show a result or a message. */
                if (_actualPlanRun.IsClosed) return;
                actualPlanToken.ThrowIfCancellationRequested(); /* a plan that comes after the cancel is not opened */

                if (!string.IsNullOrEmpty(actualPlanXml))
                {
                    _ = OpenPlanTab(actualPlanXml, label, queryText);
                    PlanViewerTabItem.IsSelected = true;
                }
                else
                {
                    MessageBox.Show("Query executed but no execution plan was captured.",
                        "No Plan", MessageBoxButton.OK, MessageBoxImage.Information);
                }
            }
            catch (OperationCanceledException)
            {
                if (_actualPlanRun.IsClosed) return;
                MessageBox.Show("The query was cancelled or timed out.",
                    "Cancelled", MessageBoxButton.OK, MessageBoxImage.Information);
            }
            catch (Exception ex) when (!ReadScope.IsCancelled)
            {
                if (_actualPlanRun.IsClosed) return;
                MessageBox.Show($"Could not get the actual plan from server {_server.DisplayName}:\n\n{ex.Message}\n\nCheck that the query still runs on that server, then try Get Actual Plan again.",
                    "Error", MessageBoxButton.OK, MessageBoxImage.Error);
            }
            finally
            {
                HidePlanLoading();
            }
        }
        finally
        {
            _actualPlanRequestOpen = false;
        }
    }

    /// <summary>The connection string this tab reads a live plan of a row of <paramref name="databaseName"/> on (#13640).</summary>
    internal string LivePlanConnectionString(string? databaseName)
        => _credentialResolver.GetLivePlanConnectionString(_server, _engineEdition, databaseName);

    private async Task<string?> FetchPlanByHash(string queryHash, string? databaseName)
    {
        /* #13865: a zero hash is several statements, so there is no one plan to fetch. */
        if (PerformanceMonitor.Common.QueryHashIdentity.IsUnknown(queryHash)) return null;

        // Try DuckDB cache first
        try
        {
            var plan = await Task.Run(() => _dataService.GetCachedQueryPlanAsync(_serverId, queryHash));
            if (!string.IsNullOrEmpty(plan)) return plan;
        }
        catch { }

        // Fall back to live server
        try
        {
            var connStr = LivePlanConnectionString(databaseName);
            return await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryPlanOnDemandAsync(connStr, queryHash));
        }
        catch { return null; }
    }

    // ── Blocked Process Report plan lookup ──

    /* SQL Server writes an all-zero handle into executionStack frames for dynamic SQL / system
       contexts where no persistent sql_handle exists; DeadlockGraphParser.IsZeroSqlHandle skips
       it whatever its length (the same test the deadlock pane uses). */

    private async void ViewBlockedSidePlan_Click(object sender, RoutedEventArgs e)
        => await ShowBlockedProcessPlanAsync(sender, blockingSide: false);

    private async void ViewBlockingSidePlan_Click(object sender, RoutedEventArgs e)
        => await ShowBlockedProcessPlanAsync(sender, blockingSide: true);

    private async System.Threading.Tasks.Task ShowBlockedProcessPlanAsync(object sender, bool blockingSide)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is not BlockedProcessReportRow row) return;

        var sideLabel = blockingSide ? "Blocking" : "Blocked";
        var spid = blockingSide ? row.BlockingSpid : row.BlockedSpid;
        var queryText = blockingSide ? row.BlockingSqlText : row.BlockedSqlText;
        var label = $"Est Plan - {sideLabel} SPID {spid}";

        var frames = ExtractBlockedProcessFrames(row.BlockedProcessReportXml, blockingSide);
        if (frames.Count == 0)
        {
            InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                $"The {sideLabel.ToLowerInvariant()} process report has no resolvable sql_handle. " +
                "This usually means the query ran as dynamic SQL or a system context. " +
                "SQL Server records a zero handle in that case and the plan can't be recovered.");
            return;
        }

        string? planXml = null;
        try
        {
            var connStr = LivePlanConnectionString(row.DatabaseName);
            foreach (var f in frames)
            {
                planXml = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchPlanBySqlHandleAsync(
                    connStr, row.DatabaseName, f.SqlHandle, f.StmtStart, f.StmtEnd));
                if (!string.IsNullOrEmpty(planXml)) break;
            }
        }
        catch { }

        if (!string.IsNullOrEmpty(planXml))
        {
            _ = OpenPlanTab(planXml, label, queryText);
            PlanViewerTabItem.IsSelected = true;
        }
        else
        {
            InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                $"The plan for the {sideLabel.ToLowerInvariant()} query is no longer in the plan cache on {_server.ServerName}. " +
                "Blocked process reports only give us a sql_handle. If that plan has been evicted, we can't recover it.");
        }
    }

    internal static IReadOnlyList<(string SqlHandle, int StmtStart, int StmtEnd)> ExtractBlockedProcessFrames(
        string bprXml, bool blockingSide)
    {
        var empty = Array.Empty<(string, int, int)>();
        if (string.IsNullOrWhiteSpace(bprXml)) return empty;
        try
        {
            var doc = System.Xml.Linq.XElement.Parse(bprXml);
            // The collector stores the <blocked-process-report> element as the root, so the
            // {blocking|blocked}-process nodes are direct children today — but search by descendant
            // (matching Dashboard) so this keeps working regardless of how deep the node sits.
            var processContainer = doc
                .Descendants(blockingSide ? "blocking-process" : "blocked-process")
                .FirstOrDefault();
            var stack = processContainer?.Descendants("executionStack").FirstOrDefault();
            if (stack == null) return empty;

            var frames = new List<(string, int, int)>();
            foreach (var frame in stack.Elements("frame"))
            {
                var handle = frame.Attribute("sqlhandle")?.Value;
                if (string.IsNullOrWhiteSpace(handle)) continue;
                if (PerformanceMonitor.Common.DeadlockGraphParser.IsZeroSqlHandle(handle)) continue;

                int stmtStart = 0;
                int stmtEnd = -1;
                int.TryParse(frame.Attribute("stmtstart")?.Value, out stmtStart);
                if (int.TryParse(frame.Attribute("stmtend")?.Value, out var se)) stmtEnd = se;

                frames.Add((handle!, stmtStart, stmtEnd));
            }
            return frames;
        }
        catch
        {
            return empty;
        }
    }

    // ── Deadlock process plan lookup ──

    /* Deadlock graph XML puts sqlhandle/stmtstart/stmtend directly on the
       <process> node, with optional <executionStack><frame sqlhandle=...>
       children for the call stack. Try process-level first, then walk frames
       top-down like sp_HumanEventsBlockViewer does for BPRs. */
    private async void ViewDeadlockProcessPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem is not DeadlockProcessDetail row) return;

        await ViewDeadlockProcessPlanAsync(
            row.DeadlockGraphXml, row.ProcessId, row.IsVictim, row.Spid,
            row.PlanDatabaseName(row.DatabaseName, _engineEdition), row.SqlText);
    }

    /* The deadlock-process plan lookup behind both the grid's context item and the graph viewer's Properties
       panel button (#6205): one lookup, keyed by the process id inside the graph XML. */
    private async System.Threading.Tasks.Task ViewDeadlockProcessPlanAsync(
        string graphXml, string processId, bool isVictim, int spid, string databaseName, string sqlText)
    {
        var sideLabel = isVictim ? "Victim" : "Deadlocker";
        var label = $"Est Plan - {sideLabel} SPID {spid}";

        var frames = ExtractDeadlockProcessFrames(graphXml, processId);
        if (frames.Count == 0)
        {
            InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                $"The process has no resolvable sql_handle in the deadlock graph. " +
                "This usually means the query ran as dynamic SQL or a system context. " +
                "SQL Server records a zero handle in that case and the plan can't be recovered.");
            return;
        }

        string? planXml = null;
        try
        {
            var connStr = LivePlanConnectionString(databaseName);
            foreach (var f in frames)
            {
                planXml = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchPlanBySqlHandleAsync(
                    connStr, databaseName, f.SqlHandle, f.StmtStart, f.StmtEnd));
                if (!string.IsNullOrEmpty(planXml)) break;
            }
        }
        catch { }

        if (!string.IsNullOrEmpty(planXml))
        {
            _ = OpenPlanTab(planXml, label, sqlText);
            PlanViewerTabItem.IsSelected = true;
        }
        else
        {
            InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                $"The plan for this {sideLabel.ToLowerInvariant()} process is no longer in the plan cache on {_server.ServerName}. " +
                "Deadlock graphs only give us a sql_handle. If that plan has been evicted, we can't recover it.");
        }
    }

    internal static IReadOnlyList<(string SqlHandle, int StmtStart, int StmtEnd)> ExtractDeadlockProcessFrames(
        string graphXml, string processId)
    {
        var empty = Array.Empty<(string, int, int)>();
        if (string.IsNullOrWhiteSpace(graphXml) || string.IsNullOrWhiteSpace(processId)) return empty;
        try
        {
            var doc = System.Xml.Linq.XElement.Parse(graphXml);
            var process = doc.Descendants("process")
                .FirstOrDefault(p => string.Equals(p.Attribute("id")?.Value, processId, StringComparison.OrdinalIgnoreCase));
            if (process == null) return empty;

            var frames = new List<(string, int, int)>();

            /* Try process-level sqlhandle first — deadlock graphs frequently put it on <process>. */
            var procHandle = process.Attribute("sqlhandle")?.Value;
            if (!string.IsNullOrWhiteSpace(procHandle) &&
                !PerformanceMonitor.Common.DeadlockGraphParser.IsZeroSqlHandle(procHandle))
            {
                int ps = 0, pe = -1;
                int.TryParse(process.Attribute("stmtstart")?.Value, out ps);
                if (int.TryParse(process.Attribute("stmtend")?.Value, out var peParsed)) pe = peParsed;
                frames.Add((procHandle!, ps, pe));
            }

            /* Then walk the executionStack frames. */
            var stack = process.Element("executionStack");
            if (stack != null)
            {
                foreach (var frame in stack.Elements("frame"))
                {
                    var handle = frame.Attribute("sqlhandle")?.Value;
                    if (string.IsNullOrWhiteSpace(handle)) continue;
                    if (PerformanceMonitor.Common.DeadlockGraphParser.IsZeroSqlHandle(handle)) continue;

                    int fs = 0, fe = -1;
                    int.TryParse(frame.Attribute("stmtstart")?.Value, out fs);
                    if (int.TryParse(frame.Attribute("stmtend")?.Value, out var feParsed)) fe = feParsed;
                    frames.Add((handle!, fs, fe));
                }
            }

            return frames;
        }
        catch
        {
            return empty;
        }
    }

    private void DownloadDeadlockXml_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not DeadlockProcessDetail row || string.IsNullOrEmpty(row.DeadlockGraphXml)) return;
        SaveXmlToFile(row.DeadlockGraphXml, $"deadlock_{row.DeadlockTime:yyyyMMdd_HHmmss}.xml", "deadlock XML", "deadlock graph");
    }

    private void DownloadBlockedProcessXml_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not BlockedProcessReportRow row || string.IsNullOrEmpty(row.BlockedProcessReportXml)) return;
        SaveXmlToFile(row.BlockedProcessReportXml, $"blocked_process_{row.EventTime:yyyyMMdd_HHmmss}.xml", "blocked process XML", "blocked process report");
    }
}
