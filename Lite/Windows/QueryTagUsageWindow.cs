/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

/// <summary>
/// #5993 part B: "Resource use by tag" for one server or all. One table per section, never added together. Reads
/// <see cref="LocalDataService.GetQueryTagRollupDataAsync"/> and <see cref="QueryTagRollup"/>, shaped by <see cref="QueryTagUsageView"/>.
/// </summary>
public sealed class QueryTagUsageWindow : Window
{
    private readonly LocalDataService _data;
    private readonly (int Id, string Name) _here;
    private readonly List<(int Id, string Name)> _fleet;
    private readonly PerformanceMonitor.Analysis.Baselines.ServerClock _clock;
    private readonly ComboBox _scope = new() { Width = 130, Margin = new Thickness(0, 0, 8, 0) };
    private readonly TimeRangePicker _range = new() { Margin = new Thickness(0, 0, 8, 0) };
    private readonly ComboBox _tag = new() { Width = 220, Margin = new Thickness(0, 0, 8, 0) };
    private readonly TextBlock _message = new() { TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 8, 0, 4) };
    private readonly StackPanel _tables = new();

    internal StackPanel TablesPanel => _tables;
    internal string MessageText => _message.Text;

    internal const string NoTagsMessage = PerformanceMonitor.Common.QueryTagUsageLabels.NoTagsWindowMessage;
    private List<QueryTagRow> _tags = [];
    private bool _loading;
    private bool _loadAgain;
    private bool _fillingTags;
    private readonly Dictionary<int, DateTime?> _dataStarts = [];

    public QueryTagUsageWindow(LocalDataService data, (int Id, string Name) here, List<(int Id, string Name)> fleet, PerformanceMonitor.Analysis.Baselines.ServerClock clock)
    {
        _clock = clock;
        _data = data;
        _here = here;
        _fleet = fleet;
        Title = "Query Tag Usage";
        Width = 900;
        Height = 650;
        WindowStartupLocation = WindowStartupLocation.CenterOwner;
        SetResourceReference(BackgroundProperty, "BackgroundDarkBrush");
        _message.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");

        _scope.ItemsSource = new[] { "This server", "All servers" };
        _scope.SelectedIndex = 0;
        _range.ZoneProvider = () => ServerTimeHelper.CurrentDisplayZone;
        _range.Value = TimeRangePresets.Find("1d")!;
        _tag.ItemsSource = new[] { QueryTagGrid.AllChoice };
        _tag.SelectedIndex = 0;
        var refresh = new Button { Content = "Refresh", Padding = new Thickness(10, 3, 10, 3) };
        refresh.Click += async (_, _) => await LoadAsync();

        var bar = new StackPanel { Orientation = Orientation.Horizontal, Margin = new Thickness(0, 0, 0, 4) };
        foreach (var element in new UIElement[] { _scope, _range, _tag, refresh })
        {
            bar.Children.Add(element);
        }

        var root = new DockPanel { Margin = new Thickness(12) };
        DockPanel.SetDock(bar, Dock.Top);
        DockPanel.SetDock(_message, Dock.Top);
        root.Children.Add(bar);
        root.Children.Add(_message);
        root.Children.Add(new ScrollViewer { Content = _tables, VerticalScrollBarVisibility = ScrollBarVisibility.Auto });
        Content = root;

        _scope.SelectionChanged += async (_, _) => await LoadAsync();
        _range.RangeChanged += async (_, _) => await LoadAsync();
        _tag.SelectionChanged += async (_, _) => await LoadAsync();
        Loaded += async (_, _) => await LoadAsync();
    }

    /// <summary>Loads the tables, and loads them again when the server, range or tag changed while a load ran, so the tables match the pickers.</summary>
    private async Task LoadAsync()
    {
        if (_fillingTags)
        {
            return;
        }

        if (_loading)
        {
            _loadAgain = true;
            return;
        }

        _loading = true;
        try
        {
            do
            {
                _loadAgain = false;
                await LoadTablesAsync();
            }
            while (_loadAgain);
        }
        finally
        {
            _loading = false;
        }

        await ShowDataStartAsync();
    }

    /// <summary>The picker's note of where the stored data starts. Read after the tables, once per server, and a failed read only leaves the note out.</summary>
    private async Task ShowDataStartAsync()
    {
        var picked = _scope.SelectedIndex;
        try
        {
            var servers = picked == 1 ? _fleet : [_here];
            foreach (var server in servers)
            {
                if (!_dataStarts.ContainsKey(server.Id))
                {
                    _dataStarts[server.Id] = await Task.Run(() => _data.GetOldestRetainedAsync(server.Id));
                }
            }

            if (_scope.SelectedIndex == picked)
            {
                _range.DataStartUtc = servers.Select(s => _dataStarts[s.Id]).Min();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _range.DataStartUtc = null;
        }
    }

    internal async Task LoadTablesAsync()
    {
        try
        {
            var allServers = _scope.SelectedIndex == 1;
            var scope = allServers ? _fleet : [_here];
            var now = DateTime.UtcNow;
            var (start, until) = LiteTimeRange.BoundsOf(_range, 24, now);
            var rangeHours = _range.Value.Kind == TimeRangeKind.Relative ? _range.Value.Span.TotalHours : 0;
            /* #12948: several servers share no server clock, so an all-servers sentence takes local time (or UTC). */
            var mode = ServerTimeHelper.CurrentDisplayMode;
            var zone = ServerTimeHelper.DisplayZoneFor(allServers && mode != PerformanceMonitor.Ui.TimeDisplayMode.UTC ? PerformanceMonitor.Ui.TimeDisplayMode.LocalTime : mode, _clock);
            var data = await Task.Run(() => _data.GetQueryTagRollupDataAsync(
                scope.Select(s => s.Id).ToList(), start, until ?? now, t => ServerTimeHelper.FormatInstant(t, zone, "yyyy-MM-dd HH:mm")));

            if (_tag.Items.Count <= 1)
            {
                _tags = data.Tags.ToList();
                var choices = QueryTagGrid.FilterChoices(_tags).Where(c => c != QueryTagGrid.UntaggedChoice).ToList();
                var keep = _tag.SelectedItem as string;
                _fillingTags = true;
                _tag.ItemsSource = choices;
                _tag.SelectedItem = keep is not null && choices.Contains(keep) ? keep : QueryTagGrid.AllChoice;
                _fillingTags = false;
            }

            /* #8115: with no tag defined every table would be one untagged row equal to its total, so the answer is one sentence, the one
               the Darling Viewer's window gives. */
            if (data.Tags.Count == 0)
            {
                _message.Text = NoTagsMessage;
                _tables.Children.Clear();
                return;
            }

            int? filter = null;
            if (_tag.SelectedItem is string picked && picked != QueryTagGrid.AllChoice)
            {
                var paths = QueryTagGrid.PathsOf(data.Tags);
                filter = paths.Where(p => p.Value == picked).Select(p => (int?)p.Key).FirstOrDefault();
            }

            var result = QueryTagUsageView.Build(data, scope, allServers, filter, rangeHours: rangeHours);
            Render(result);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _message.Text = $"Could not read resource use by tag: {ex.Message}";
            /* #12805: old figures never sit under an error. Loads run one at a time, so this never clears a newer load's tables. */
            _tables.Children.Clear();
        }
    }

    /// <summary>#12805: the tag a row opens (its path, which is the tag picker's choice), or null for the untagged and total rows.</summary>
    internal static string? TagToOpen(QueryTagUsageRow? row) => row?.Kind == "tag" ? row.Label : null;

    private void OpenTagsFrom(DataGrid grid)
    {
        var style = new Style(typeof(DataGridRow), TryFindResource(typeof(DataGridRow)) as Style);
        var tagRow = new DataTrigger { Binding = new System.Windows.Data.Binding("Kind"), Value = "tag" };
        tagRow.Setters.Add(new Setter(ToolTipProperty, PerformanceMonitor.Common.QueryTagUsageLabels.ShowTagTooltip));
        tagRow.Setters.Add(new Setter(CursorProperty, Cursors.Hand));
        style.Triggers.Add(tagRow);
        grid.RowStyle = style;

        void Open(QueryTagUsageRow? row)
        {
            if (TagToOpen(row) is { } path && _tag.Items.Contains(path))
            {
                _tag.SelectedItem = path;
            }
        }

        grid.MouseLeftButtonUp += (_, e) =>
        {
            var at = e.OriginalSource as DependencyObject;
            while (at is Visual && at is not DataGridRow)
            {
                at = VisualTreeHelper.GetParent(at);
            }

            Open((at as DataGridRow)?.Item as QueryTagUsageRow);
        };
        grid.PreviewKeyDown += (_, e) =>
        {
            if (e.Key == Key.Enter)
            {
                e.Handled = true;
                Open(grid.CurrentItem as QueryTagUsageRow);
            }
        };
    }

    internal void Render(QueryTagUsageResult result)
    {
        _message.Text = result.Message ?? "Each table is its own source and is never added to another: the plan cache and Query Store count the same executions.";
        _tables.Children.Clear();
        foreach (var table in result.Tables)
        {
            var title = new TextBlock { Text = table.Title, FontWeight = FontWeights.SemiBold, Margin = new Thickness(0, 10, 0, 2) };
            title.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");
            _tables.Children.Add(title);
            if (table.Message is not null && table.Status != "ok")
            {
                var why = new TextBlock { Text = table.Message, TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 0, 0, 2) };
                why.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundDimBrush");
                _tables.Children.Add(why);
            }

            /* #12805: nothing tagged is one line, not an untagged row and a total that repeats it (the web page's untaggedOnly). */
            var untaggedOnly = table.Status == "ok" && table.Rows is [{ Kind: "untagged" }, { Kind: "total" }];
            if (untaggedOnly)
            {
                var line = new TextBlock { Text = PerformanceMonitor.Common.QueryTagUsageLabels.UntaggedLine(table.Columns, table.Rows[0].Cells), TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 0, 0, 2) };
                line.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundDimBrush");
                _tables.Children.Add(line);
            }

            /* #12805: an empty section, or one that is not served, is its heading and sentence, with no grid of zeros. */
            if (untaggedOnly || table.Status is "empty" or "not_collected" or "unavailable")
            {
                AddNote(table.Note);
                continue;
            }

            var grid = new DataGrid
            {
                AutoGenerateColumns = false, IsReadOnly = true, HeadersVisibility = DataGridHeadersVisibility.Column,
                CanUserSortColumns = false, ItemsSource = table.Rows, MaxHeight = 260,
            };
            grid.Columns.Add(new DataGridTextColumn { Header = table.Columns[0], Binding = new System.Windows.Data.Binding("Label"), Width = 240 });
            for (var i = 1; i < table.Columns.Count; i++)
            {
                grid.Columns.Add(new DataGridTextColumn
                {
                    Header = table.Columns[i], Binding = new System.Windows.Data.Binding($"Cells[{i - 1}]"), Width = DataGridLength.Auto,
                });
            }

            OpenTagsFrom(grid);
            _tables.Children.Add(grid);
            AddNote(table.Note);
        }
    }

    private void AddNote(string? text)
    {
        if (text is null)
        {
            return;
        }

        var note = new TextBlock { Text = text, TextWrapping = TextWrapping.Wrap, FontSize = 11 };
        note.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundDimBrush");
        _tables.Children.Add(note);
    }
}
