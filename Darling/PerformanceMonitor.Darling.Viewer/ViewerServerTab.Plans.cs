/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Microsoft.Win32;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.FileSaveHelper;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Plan Viewer host, copied from Lite's <c>ServerTab.Plans.cs</c>: hosts the shared <see cref="PlanViewerControl"/> as
/// closable sub-tabs in the "Plan Viewer" inner tab. The viewer never touches SQL Server, so it shows the plan text the
/// service already stored in Postgres (<see cref="ViewerDataService.GetQueryStatsPlanXmlAsync"/> /
/// <see cref="ViewerDataService.GetQueryStorePlanTextAsync"/>) where Lite fetches live. Lite's "Get Actual Plan" has no
/// viewer equivalent.
///
/// <para><see cref="OpenPlanTab"/> is the shared entry point every "View Plan" surface calls (the keyed context menus, fetched
/// on click by <see cref="ViewPlan_Click"/>, the FinOps menus, and the Active Queries, blocked-process and deadlock grids,
/// which carry their plan XML in-row). It parses the plan off the UI thread, adds a closable sub-tab, and focuses the host.</para>
/// </summary>
public partial class ViewerServerTab
{
    /* Cancels a slow stored-plan fetch/parse (a large TOASTed plan over the wire) — the CancelPlanButton
       in the loading overlay drives it. There is no live-execution path to cancel, unlike Lite. */
    private CancellationTokenSource? _planLoadCts;

    /// <summary>
    /// Opens a plan as a closable sub-tab in the Plan Viewer host and focuses it. <see cref="PlanViewerControl.LoadPlan"/>
    /// parses and analyzes off the UI thread and throws <see cref="System.Xml.XmlException"/> for malformed plan XML.
    /// </summary>
    // Returns a Task (not async void) for signature parity with Lite's OpenPlanTab (#2870): its Ctrl+V paste guard awaits the
    // load. Every caller here discards the Task (CS4014 is an error).
    private async Task OpenPlanTab(string planXml, string label, string? queryText = null, string? databaseName = null)
    {
        HidePlanLoading();
        var viewer = new PlanViewerControl { AccuracyRatioDivergenceLimit = ViewerExportSettings.AccuracyRatioDivergenceLimit };
        viewer.AnalyzerConfig = ViewerSettings.CurrentAnalyzerConfig;
        try
        {
            viewer.ServerMetadata = await _dataService.GetPlanAnalysisServerMetadataAsync(_server.ServerId, databaseName);
            /* The Server Context card names the server as the store knows it, else as this tab does. */
            if (viewer.ServerMetadata is { ServerName: null } metadata)
                metadata.ServerName = _server.DisplayName;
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
        catch (Exception ex)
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
        PlanViewerTabItem.IsSelected = true;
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

    private void ShowPlanLoading(string label)
    {
        PlanLoadingLabel.Text = $"Loading plan: {label}";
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

    private void CancelPlanButton_Click(object sender, RoutedEventArgs e) => _planLoadCts?.Cancel();

    /// <summary>
    /// The "View Plan" context-menu handler for the Top Queries, Query Store and Top Procedures grids: fetches the stored plan
    /// by the row's key columns behind the loading overlay, then opens it via <see cref="OpenPlanTab"/>. Top Procedures
    /// fetches by object identity (query_plan_xml, #1368 / V7, gated on the host's CapturePlanXml, which Darling sets and Lite
    /// leaves NULL). Comparison grids stay plan-less because an aggregate has no single stored plan.
    /// </summary>
    private async void ViewPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        var grid = FindParentDataGrid(menuItem);
        if (grid?.CurrentItem == null) return;

        string label;
        string? queryText;
        Func<CancellationToken, Task<string?>> fetch;

        switch (grid.CurrentItem)
        {
            case ViewerQueryStatsRow stats:
                if (string.IsNullOrEmpty(stats.QueryHash)) return;
                label = $"Stored Plan - {stats.QueryHash}";
                queryText = stats.QueryText;
                fetch = ct => _dataService.GetQueryStatsPlanXmlAsync(_server.ServerId, stats.DatabaseName, stats.QueryHash, cancellationToken: ct);
                break;
            case ViewerQueryStoreRow qs:
                label = $"Stored Plan - QS {qs.QueryId}";
                queryText = qs.QueryText;
                fetch = ct => _dataService.GetQueryStorePlanTextAsync(_server.ServerId, qs.DatabaseName, qs.QueryId, qs.PlanId, ct);
                break;
            case ViewerProcedureStatsRow proc:
                if (string.IsNullOrEmpty(proc.ObjectName)) return;
                label = $"Stored Plan - {proc.FullName}";
                queryText = null; /* the procedure grid carries no statement text; the plan XML holds its own */
                fetch = ct => _dataService.GetProcedureStatsPlanXmlAsync(_server.ServerId, proc.DatabaseName, proc.SchemaName, proc.ObjectName, cancellationToken: ct);
                break;
            default:
                /* Comparison items / anything else: no stored plan keyed on the row — deferred. */
                return;
        }

        ShowPlanLoading(label);
        _planLoadCts?.Dispose();
        _planLoadCts = new CancellationTokenSource();

        try
        {
            var planXml = await fetch(_planLoadCts.Token);
            if (string.IsNullOrEmpty(planXml))
            {
                HidePlanLoading();
                InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                "No execution plan was captured for this row. The plan may not have been collected yet, " +
                    "or it aged out of the store's retention window. A Query Store plan outside its database-hour's top N " +
                    "(Settings, Query Store fetch top N) is not fetched until a later run ranks it.");
                return;
            }

            var databaseName = grid.CurrentItem switch
            {
                ViewerQueryStatsRow s => s.DatabaseName,
                ViewerQueryStoreRow q => q.DatabaseName,
                ViewerProcedureStatsRow p => p.DatabaseName,
                _ => null
            };
            _ = OpenPlanTab(planXml, label, queryText, databaseName);
        }
        catch (OperationCanceledException)
        {
            HidePlanLoading();
        }
        catch (Exception ex)
        {
            HidePlanLoading();
            MessageBox.Show(
                $"Failed to load the execution plan:\n\n{ex.Message}",
                "Plan Load Error",
                MessageBoxButton.OK,
                MessageBoxImage.Error);
        }
    }

    /// <summary>
    /// The Top Queries grid's "Query Plan" Download button (Lite's <c>DownloadQueryStatsPlan_Click</c>): saves the stored
    /// query_plan_xml for the row as a .sqlplan file. Gated on <see cref="ViewerQueryStatsRow.HasQueryPlan"/> in XAML.
    /// </summary>
    private async void DownloadQueryStatsPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not ViewerQueryStatsRow row) return;
        if (string.IsNullOrEmpty(row.QueryHash)) return;

        btn.Content = "...";
        try
        {
            var plan = await _dataService.GetQueryStatsPlanXmlAsync(_server.ServerId, row.DatabaseName, row.QueryHash);
            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show(
                    "No execution plan was captured for this query.",
                    "Plan Not Found",
                    MessageBoxButton.OK,
                    MessageBoxImage.Information);
                return;
            }

            SavePlanFile(plan, $"QueryPlan_{row.QueryHash}");
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not read the plan for this query from the store: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            btn.Content = "Download";
        }
    }

    /// <summary>
    /// #1980: the Query Store grid's inline "View" button. It uses the stored-plan path the history window's View Plan uses
    /// (<c>GetQueryStorePlanTextAsync</c> by database/query_id/plan_id) and opens it via <see cref="OpenPlanTab"/>.
    /// A row whose plan was never captured gets the "Plan Not Found" message the sibling buttons show.
    /// </summary>
    private async void ViewQueryStorePlanInline_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not ViewerQueryStoreRow row) return;
        if (row.QueryId <= 0) return;

        btn.Content = "...";
        try
        {
            var plan = await _dataService.GetQueryStorePlanTextAsync(_server.ServerId, row.DatabaseName, row.QueryId, row.PlanId);
            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show(
                    "No execution plan was captured for this Query Store plan.",
                    "Plan Not Found",
                    MessageBoxButton.OK,
                    MessageBoxImage.Information);
                return;
            }

            _ = OpenPlanTab(plan, $"QS Plan - Q{row.QueryId}/P{row.PlanId}", row.QueryText, row.DatabaseName);
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not read this Query Store plan from the store: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            btn.Content = "View";
        }
    }

    /// <summary>
    /// The Top Procedures grid's "Query Plan" Download button (<see cref="DownloadQueryStatsPlan_Click"/>, Lite's
    /// <c>DownloadProcedurePlan_Click</c>): saves the stored procedure_stats.query_plan_xml for the row's object identity as a
    /// .sqlplan file. Gated on <see cref="ViewerProcedureStatsRow.HasQueryPlan"/> in XAML.
    /// </summary>
    private async void DownloadProcedureStatsPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn || btn.DataContext is not ViewerProcedureStatsRow row) return;
        if (string.IsNullOrEmpty(row.ObjectName)) return;

        btn.Content = "...";
        try
        {
            var plan = await _dataService.GetProcedureStatsPlanXmlAsync(_server.ServerId, row.DatabaseName, row.SchemaName, row.ObjectName);
            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show(
                    "No execution plan was captured for this procedure.",
                    "Plan Not Found",
                    MessageBoxButton.OK,
                    MessageBoxImage.Information);
                return;
            }

            SavePlanFile(plan, $"ProcedurePlan_{row.FullName}");
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not read the plan for this procedure from the store: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            btn.Content = "Download";
        }
    }

    /// <summary>
    /// Cleans up every open PlanViewerControl when the server tab closes. Each one subscribes the static
    /// ThemeManager.ThemeChanged event, so a closed tab with plan tabs still open would leak them, and
    /// <see cref="ClosePlanTab_Click"/> covers only the per-tab close button. Forwarded from <c>Dispose()</c>.
    /// </summary>
    private void DisposePlanHelpers()
    {
        _planLoadCts?.Cancel();
        _planLoadCts?.Dispose();
        foreach (var item in PlanTabControl.Items)
        {
            if (item is TabItem { Content: PlanViewerControl pv })
            {
                pv.Cleanup();
            }
        }
    }
}
