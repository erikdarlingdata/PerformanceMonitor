/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Input;
using PerformanceMonitor.Common.KnownPatterns;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's known-pattern manager (#6334): list, add, edit and delete, in <see cref="MuteRulesWindow"/>'s shape. Each
/// write goes to Postgres through <see cref="ViewerDataService"/> and the list is reloaded from the store. A read-only seat
/// can view but not change them, and a store older than V214 has no table, so the window says so and offers nothing to change.
/// </summary>
public partial class KnownPatternsWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly ObservableCollection<KnownPatternRow> _rows = new();
    private IReadOnlyList<(int ServerId, string Name)> _servers = Array.Empty<(int, string)>();

    public KnownPatternsWindow(ViewerDataService dataService)
    {
        InitializeComponent();
        Closed += (_, _) =>
        {
            _closed = true;
            _patternsLoad++;
        };
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        PatternsGrid.ItemsSource = _rows;

        if (dataService.IsReadOnly)
        {
            ShowOnly("Read-only connection: known patterns can be viewed but not changed here. " + ViewerReadOnlyException.HowToConnectAsAdmin);
        }

        Loaded += async (_, _) => await LoadAsync();
    }

    private void ShowOnly(string banner)
    {
        ActionButtonsPanel.Visibility = Visibility.Collapsed;
        StatusBanner.Text = banner;
        StatusBanner.Visibility = Visibility.Visible;
    }

    private int _patternsLoad;
    private bool _closed;

    private async Task LoadAsync()
    {
        /* #13606: a closed window has nowhere to show an answer or a failure. */
        if (_closed)
        {
            return;
        }

        var load = ++_patternsLoad;
        try
        {
            if (!await _dataService.KnownPatternsSupportedAsync())
            {
                ShowOnly(ViewerDataService.KnownPatternsNeedNewerStoreMessage);
                NoPatternsMessage.Visibility = Visibility.Visible;
                return;
            }

            var servers = ViewerDataService.PickerServers(await _dataService.GetMonitoredServersAsync());
            /* The Add dialog offers these, so they stay when the read of the patterns fails. */
            if (load == _patternsLoad)
            {
                _servers = servers;
            }

            var names = servers.ToDictionary(s => s.ServerId, s => s.Name);

            var entries = await _dataService.GetKnownPatternsAsync();
            /* #13606: a reload that began later owns the list. */
            if (load != _patternsLoad)
            {
                return;
            }

            _rows.Clear();
            foreach (var entry in entries)
            {
                _rows.Add(new KnownPatternRow(entry, names));
            }

            NoPatternsMessage.Visibility = _rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        }
        catch (Exception ex)
        {
            if (load == _patternsLoad)
            {
                ShowError("Could not read known patterns", ex);
            }
        }
    }

    private async void Add_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new KnownPatternEditDialog(_servers) { Owner = this };
        dialog.Save = async () =>
        {
            await _dataService.InsertKnownPatternAsync(dialog.Input!);
            return null;
        };
        if (dialog.ShowDialog() == true)
        {
            await LoadAsync();
        }
    }

    private async void Edit_Click(object sender, RoutedEventArgs e)
    {
        if (PatternsGrid.SelectedItem is not KnownPatternRow selected || _dataService.IsReadOnly || ActionButtonsPanel.Visibility != Visibility.Visible)
        {
            return;
        }

        var dialog = new KnownPatternEditDialog(_servers, selected.Entry) { Owner = this };
        dialog.Save = async () => await _dataService.UpdateKnownPatternAsync(selected.Entry, dialog.Input!) switch
        {
            KnownPatternEditResult.Saved => null,
            KnownPatternEditResult.Changed => "Someone else changed this known pattern, so nothing was saved. Close and reopen it.",
            _ => "That known pattern no longer exists. It was probably deleted by another operator.",
        };
        dialog.ShowDialog();
        /* Reloaded on Cancel too: a refused save can mean the list is behind the store. */
        await LoadAsync();
    }

    private async void Delete_Click(object sender, RoutedEventArgs e)
    {
        if (PatternsGrid.SelectedItem is not KnownPatternRow selected)
        {
            return;
        }

        var result = MessageBox.Show(
            $"Delete this known pattern?\n\n{selected.Note}",
            "Confirm Delete", MessageBoxButton.YesNo, MessageBoxImage.Question);
        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        try
        {
            await _dataService.DeleteKnownPatternAsync(selected.Id);
            await LoadAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not delete the known pattern", ex);
        }
    }

    /* A double-click on a column header, the scrollbar or the empty area is not a row (#7210). */
    private void PatternsGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource))
        {
            Edit_Click(sender, e);
        }
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();

    private void ShowError(string what, Exception ex) =>
        MessageBox.Show($"{what}: {ex.Message}", "Known Patterns", MessageBoxButton.OK, MessageBoxImage.Warning);
}
