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
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The standalone Plan Viewer surface for the top tab strip (<c>MainTabs</c>), ported from Lite's
/// <c>MainWindow.PlanViewer.cs</c>: a hidden-until-used, closable "Plan Viewer" tab (<c>MainWindowPlanViewerTab</c>) hosting
/// the shared <see cref="PlanViewerControl"/> as closable sub-tabs. It reads no store data and needs no server connection:
/// the user opens a .sqlplan or plan-XML file, pastes XML or drags a file in.
///
/// Tab management is the shared <see cref="StandalonePlanViewerController"/>. This file keeps the outer-container
/// reveal and close (<c>MainTabs</c> vs the no-servers empty state) and forwards the XAML-wired drag, drop and key handlers.
/// </summary>
public partial class MainWindow
{
    /* Lazy (a field initializer can't reference the instance-named MainWindowPlanTabControl). */
    private StandalonePlanViewerController? _planViewerControllerField;
    private StandalonePlanViewerController PlanViewerController =>
        _planViewerControllerField ??= new StandalonePlanViewerController(MainWindowPlanTabControl);

    private void OpenPlanViewerButton_Click(object sender, RoutedEventArgs e)
    {
        PlanViewerController.EnsureInitialized();
        /* The Plan Viewer is server-independent: show it even when no servers are registered (in which
           case the no-servers empty state otherwise owns the content column with MainTabs collapsed). */
        EmptyStatePanel.Visibility = Visibility.Collapsed;
        MainTabs.Visibility = Visibility.Visible;
        MainWindowPlanViewerTab.Visibility = Visibility.Visible;
        if (MainWindowPlanViewerTab.IsSelected)
        {
            // Already on Plan Viewer -- just add a new empty sub-tab
            PlanViewerController.AddNewEmptyPlanSubTab();
        }
        else
        {
            MainWindowPlanViewerTab.IsSelected = true;
            PlanViewerController.AddNewEmptyPlanSubTab();
        }
        ApplyStoreUnavailableShell();
        Dispatcher.BeginInvoke(DispatcherPriority.Loaded, new Action(() => MainWindowPlanTabControl.Focus()));
    }

    /// <summary>
    /// Opens a stored plan in the standalone Plan Viewer: the destination for "View Plan" on the FinOps High Impact and
    /// Expensive Queries grids (<c>FinOpsTab.PlanRequested</c>), which have no per-server plan host. Reveals the Plan Viewer tab
    /// and renders the supplied plan in a fresh sub-tab (<see cref="OpenPlanViewerButton_Click"/> opens an empty one).
    /// </summary>
    private void OpenStoredPlanInPlanViewer(string planXml, string label, string? queryText)
    {
        PlanViewerController.EnsureInitialized();
        /* Server-independent surface: show it even when the no-servers empty state otherwise owns the column. */
        EmptyStatePanel.Visibility = Visibility.Collapsed;
        MainTabs.Visibility = Visibility.Visible;
        MainWindowPlanViewerTab.Visibility = Visibility.Visible;
        MainWindowPlanViewerTab.IsSelected = true;

        var subTab = PlanViewerController.AddNewEmptyPlanSubTab();
        // Fire-and-forget (FinOps view-plan, not paste): discard the Task (CS4014 is an error here).
        _ = PlanViewerController.LoadPlanIntoSubTab(subTab, planXml, label, queryText);
    }

    private void MainWindowPlanViewerClose_Click(object sender, RoutedEventArgs e)
    {
        // Cleanup each sub-tab's viewer + reset the inner tab control (shared), then restore this app's shell.
        PlanViewerController.Reset();
        MainWindowPlanViewerTab.Visibility = Visibility.Collapsed;

        /* Return the content column to the state it was in before the Plan Viewer opened: if no servers
           are registered, restore the no-servers empty state (MainTabs collapsed, mirroring
           LoadServersAsync's no-servers branch); otherwise select the first visible non-plan tab. */
        if (_fleet.All.Count > 0)
        {
            foreach (TabItem item in MainTabs.Items)
            {
                if (item.Visibility == Visibility.Visible && item != MainWindowPlanViewerTab)
                {
                    item.IsSelected = true;
                    break;
                }
            }
        }
        else
        {
            MainTabs.Visibility = Visibility.Collapsed;
            EmptyStatePanel.Visibility = Visibility.Visible;
        }

        ApplyStoreUnavailableShell();
    }

    private void MainWindowPlanViewer_DragOver(object sender, DragEventArgs e) =>
        PlanViewerController.HandleDragOver(e);

    private void MainWindowPlanViewer_Drop(object sender, DragEventArgs e) =>
        PlanViewerController.HandleDrop(e);

    private void MainWindowPlanViewer_KeyDown(object sender, System.Windows.Input.KeyEventArgs e) =>
        PlanViewerController.HandleKeyDown(e);
}
