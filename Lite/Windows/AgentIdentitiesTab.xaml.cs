/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Windows;

/// <summary>The Agent Identities tab of the Investigations window (#14085). It draws <see cref="AgentIdentitiesViewModel"/>.</summary>
public partial class AgentIdentitiesTab : UserControl
{
    private AgentIdentitiesViewModel? _model;
    private bool _filling;

    public AgentIdentitiesTab()
    {
        InitializeComponent();
        KindPicker.ItemsSource = AgentIdentitiesViewModel.MarkKinds.Select(static k => new MarkKindChoice(k)).ToList();
        KindPicker.SelectedIndex = 0;
        /* The tab control loads the content each time the tab is picked, so each visit reads the store. */
        Loaded += async (_, _) =>
        {
            if (_model is { } model)
            {
                Draw();
                await model.LoadAsync();
            }
        };
    }

    internal void Initialize(AgentIdentitiesViewModel model)
    {
        _model = model;
        model.Changed += Draw;
    }

    private void Draw()
    {
        if (_model is not { } model)
        {
            return;
        }

        _filling = true;
        try
        {
            ServerPicker.ItemsSource = model.Servers;
            ServerPicker.SelectedItem = model.Picked;
        }
        finally
        {
            _filling = false;
        }

        StatusText.Text = model.Status;
        CutText.Text = model.CutText;
        Fill(IdentitiesGrid, model.Identities, model.IdentitiesEmptyText, model.Failed);
        Fill(GrantsGrid, model.Grants, model.GrantsEmptyText, model.Failed);
        Fill(ChangesGrid, model.Changes, model.ChangesEmptyText, model.Failed);
        Fill(AlertsGrid, model.Alerts, AgentIdentitiesViewModel.AlertsEmptyText, model.Failed);
        Fill(SuggestionsGrid, model.Suggestions, model.SuggestionsEmptyText, model.Failed);
    }

    private static void Fill(DataGrid grid, IReadOnlyList<object>? rows, string emptyText, bool failed)
    {
        if (!ReferenceEquals(grid.ItemsSource, rows))
        {
            grid.ItemsSource = rows;
        }

        EmptyState.ShowLoading(grid, rows is null && !failed);
        EmptyState.Show(grid, failed || rows is { Count: 0 }, failed ? "Could not be read." : emptyText);
    }

    private void ListsScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    private async void ServerPicker_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!_filling && _model is { } model && ServerPicker.SelectedItem is AgentIdentityServer server)
        {
            await model.PickAsync(server);
        }
    }

    private void IdentitiesGrid_SelectionChanged(object sender, SelectionChangedEventArgs e) =>
        UnmarkButton.IsEnabled = IdentitiesGrid.SelectedItem is AgentIdentityViewRow;

    /* The kind and the sid belong to one suggestion, so another selection starts over. */
    private void SuggestionsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        MarkButton.IsEnabled = SuggestionsGrid.SelectedItem is SuggestedLoginViewRow;
        KindPicker.SelectedIndex = 0;
        SidBox.Clear();
    }

    private void KindPicker_SelectionChanged(object sender, SelectionChangedEventArgs e) =>
        SidPanel.Visibility = KindPicker.SelectedIndex > 0 ? Visibility.Visible : Visibility.Collapsed;

    private async void Refresh_Click(object sender, RoutedEventArgs e)
    {
        if (_model is { } model)
        {
            await model.LoadAsync();
        }
    }

    private async void Mark_Click(object sender, RoutedEventArgs e)
    {
        if (_model is { } model && SuggestionsGrid.SelectedItem is SuggestedLoginViewRow login && KindPicker.SelectedItem is MarkKindChoice choice)
        {
            await model.MarkAsync(login, choice.Kind, SidBox.Text);
        }
    }

    private async void Unmark_Click(object sender, RoutedEventArgs e)
    {
        if (_model is { } model && IdentitiesGrid.SelectedItem is AgentIdentityViewRow identity
            && MessageBox.Show(Window.GetWindow(this)!, AgentIdentitiesViewModel.UnmarkQuestion(identity), "Unmark Agent Identity",
                MessageBoxButton.YesNo, MessageBoxImage.Question, MessageBoxResult.No) == MessageBoxResult.Yes)
        {
            await model.UnmarkAsync(identity);
        }
    }
}
