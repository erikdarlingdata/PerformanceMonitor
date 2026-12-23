/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>Draws the store host card (#12805).</summary>
public partial class StoreHostPanel : UserControl
{
    public StoreHostPanel() => InitializeComponent();

    /// <summary>One sentence in place of the card: waiting, a failed read, or nothing to show.</summary>
    internal void ShowMessage(string message)
    {
        MessageText.Text = message;
        MessageText.Visibility = Visibility.Visible;
        Body.Visibility = Visibility.Collapsed;
    }

    internal void Show(StoreHostView view)
    {
        if (view.Message is { } message)
        {
            ShowMessage(message);
            return;
        }

        MessageText.Visibility = Visibility.Collapsed;
        Body.Visibility = Visibility.Visible;
        HeadlineText.Text = view.Headline;
        FactsGrid.ItemsSource = view.Facts;
        SettingsGrid.ItemsSource = view.Settings;
        SettingsGrid.Visibility = view.Settings.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
        SettingsEmpty.Visibility = view.Settings.Count > 0 ? Visibility.Collapsed : Visibility.Visible;
        PlannerWarningText.Text = view.PlannerWarning ?? "";
        PlannerWarningText.Visibility = string.IsNullOrEmpty(view.PlannerWarning) ? Visibility.Collapsed : Visibility.Visible;
        PlannerGrid.ItemsSource = view.PlannerCosts;
        PlannerGrid.Visibility = view.PlannerCosts.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
        PlannerEmpty.Visibility = view.PlannerCosts.Count > 0 ? Visibility.Collapsed : Visibility.Visible;
    }
}
