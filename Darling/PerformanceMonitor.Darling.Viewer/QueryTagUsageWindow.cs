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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #5988 part B: "Resource use by tag" for one server or all, the twin of Lite's <c>QueryTagUsageWindow</c>. One read-only
/// table per section, never added together. Figures: <see cref="ViewerDataService.GetQueryTagRollupDataAsync"/>, shaped by <see cref="QueryTagUsageView"/>.
/// </summary>
public sealed class QueryTagUsageWindow : Window
{
    private readonly ViewerDataService _data;
    private readonly DarlingServer _here;
    private readonly Func<Task<List<DarlingServer>>> _fleet;
    private readonly ComboBox _scope = new() { Width = 130, Margin = new Thickness(0, 0, 8, 0) };
    private readonly TimeRangePicker _range = new() { Margin = new Thickness(0, 0, 8, 0) };
    private readonly ComboBox _tag = new() { Width = 220, Margin = new Thickness(0, 0, 8, 0) };
    private readonly TextBlock _message = new() { TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 8, 0, 4) };
    private readonly StackPanel _tables = new();

    internal StackPanel TablesPanel => _tables;
    internal string MessageText => _message.Text;
    private IReadOnlyList<Storage.QueryTagNode> _tags = [];
    private int? _pickedTag;
    private bool _fillingTags;
    private bool _loading;
    private readonly Dictionary<int, DateTime?> _dataStarts = [];
    private readonly PerformanceMonitor.Ui.NewestChoiceRead _reads = new();

    public QueryTagUsageWindow(ViewerDataService data, DarlingServer here, Func<Task<List<DarlingServer>>> fleet)
    {
        _data = data;
        _here = here;
        _fleet = fleet;
        Title = "Query Tag Usage";
        Width = 900;
        Height = 650;
        WindowStartupLocation = WindowStartupLocation.CenterOwner;
        SetResourceReference(BackgroundProperty, "BackgroundDarkBrush");
        _message.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");

        _scope.ItemsSource = new[] { "This server", "Fleet" };
        _scope.SelectedIndex = 0;
        _range.ZoneProvider = ViewerTimeHelper.FleetWideZone;
        _range.Value = TimeRangePresets.Find("1d")!;
        _tag.ItemsSource = new[] { QueryTagUsageView.AllChoice };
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
        _tag.SelectionChanged += async (_, _) =>
        {
            if (!_fillingTags)
            {
                _pickedTag = QueryTagUsageView.FilterFor(_tags, _tag.SelectedItem as string);
                await LoadAsync();
            }
        };
        Loaded += async (_, _) => await LoadAsync();
    }

    /// <summary>Loads the tables, then the picker's note of where the stored data starts. A choice made while a load runs is read by that load.</summary>
    private async Task LoadAsync()
    {
        if (_loading)
        {
            await LoadTablesAsync();
            return;
        }

        _loading = true;
        try
        {
            await LoadTablesAsync();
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
            var servers = picked == 1 ? await _fleet() : [_here];
            foreach (var server in servers)
            {
                if (!_dataStarts.ContainsKey(server.ServerId))
                {
                    _dataStarts[server.ServerId] = await _data.GetPickerDataStartAsync(
                        server.ServerId, server.IsPostgres, await _data.GetServerDataStartAsync(server.ServerId, server.IsPostgres));
                }
            }

            if (_scope.SelectedIndex == picked)
            {
                _range.DataStartUtc = servers.Select(s => _dataStarts[s.ServerId]).Min();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _range.DataStartUtc = null;
        }
    }

    internal Task LoadTablesAsync() => _reads.ReadNewestAsync(ReadAsync, Draw, DrawError);

    /// <summary>#12805: old figures never sit under an error.</summary>
    private void DrawError(Exception ex)
    {
        _message.Text = $"Could not read resource use by tag: {ex.Message}";
        _tables.Children.Clear();
    }

    /// <summary>One read's answer. <paramref name="Sentence"/> is the whole answer when it is set.</summary>
    private sealed record Answer(QueryTagRollupData Data, List<(int Id, string Name)> Scope, bool AllServers, double RangeHours, Dictionary<int, string> NotCollected,
        Dictionary<int, string>? QueryStoreNotCollected, string? Sentence);

    private async Task<Answer> ReadAsync()
    {
        var allServers = _scope.SelectedIndex == 1;
        var servers = allServers ? await _fleet() : [_here];
        var scope = servers.Select(s => (Id: s.ServerId, Name: s.DisplayName)).ToList();
        var (start, end, _) = ViewerTimeRangeWindow.Window(_range.Value, DateTime.UtcNow, _range.Zone);
        var rangeHours = _range.Value.Kind == TimeRangeKind.Relative ? _range.Value.Span.TotalHours : 0;
        var data = await _data.GetQueryTagRollupDataAsync(scope.Select(s => s.Id).ToList(), start, end);

        /* #7374: every server is read first, in both scopes (a server whose registry row says PostgreSQL but that holds SQL Server rows keeps
           them). Only a server the read found no rows for is asked the engine question: a PostgreSQL server has none of these sources, so it
           reads not_collected with the engine reason. If every server in scope is such a server, the reason is the whole answer. */
        var notCollected = QueryTagUsageView.NotCollectedReasons(servers, data);
        /* #12363: a PostgreSQL target reads not_collected in the six SQL Server sections, but it has its own PostgreSQL table, so a scope that holds one is not answered by the engine reason alone. */
        if (notCollected.Count == scope.Count && !scope.Any(s => data.PgServerIds?.Contains(s.Id) == true))
        {
            return new Answer(data, scope, allServers, rangeHours, notCollected, null, notCollected[scope[0].Id]);
        }

        /* #8115: with no tag defined every table would be one untagged row equal to its total, so the answer is one sentence. A scope that is all not-collected servers keeps the engine reason (#7374) ahead of this. */
        if (QueryTagUsageText.NoTagsAnswer(data.Tags.Count) is { } noTags)
        {
            return new Answer(data, scope, allServers, rangeHours, notCollected, null, noTags);
        }

        /* #7376: Query Store alone reads not_collected for a readable secondary Darling does not collect it from, with get_query_store_top's reason. */
        return new Answer(data, scope, allServers, rangeHours, notCollected, await _data.GetQueryStoreNotCollectedAsync(data, servers, notCollected), null);
    }

    /// <summary>
    /// #13505: fills the picker with the tags of the newest read and keeps the picked tag by its id, under the path it has now.
    /// Starts no read. Returns the sentence for a picked tag that is gone (every tag is then picked), else null.
    /// </summary>
    internal string? FillTags(IReadOnlyList<Storage.QueryTagNode> tags)
    {
        string? path = null;
        string? gone = null;
        if (_pickedTag is int id && !QueryTagUsageView.Paths(tags).TryGetValue(id, out path))
        {
            gone = PerformanceMonitor.Common.QueryTagUsageLabels.PickedTagGone(_tag.SelectedItem as string);
            _pickedTag = null;
        }

        _fillingTags = true;
        try
        {
            _tags = tags;
            _tag.ItemsSource = QueryTagUsageView.Choices(tags);
            _tag.SelectedItem = path ?? QueryTagUsageView.AllChoice;
        }
        finally
        {
            _fillingTags = false;
        }

        return gone;
    }

    private void Draw(Answer answer)
    {
        var gone = FillTags(answer.Data.Tags);
        DrawTables(answer);
        _message.Text = PerformanceMonitor.Common.QueryTagUsageLabels.JoinNotes(gone, _message.Text) ?? string.Empty;
    }

    private void DrawTables(Answer answer)
    {
        if (answer.Sentence is not null)
        {
            _message.Text = answer.Sentence;
            _tables.Children.Clear();
            return;
        }

        var filter = _pickedTag;
        Render(QueryTagUsageView.Build(answer.Data, answer.Scope, answer.AllServers, filter, notCollected: answer.NotCollected, queryStoreNotCollected: answer.QueryStoreNotCollected, rangeHours: answer.RangeHours));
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
                why.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
                _tables.Children.Add(why);
            }

            /* #12805: nothing tagged is one line, not an untagged row and a total that repeats it (the web page's untaggedOnly). */
            var untaggedOnly = table.Status == "ok" && table.Rows is [{ Kind: "untagged" }, { Kind: "total" }];
            if (untaggedOnly)
            {
                var line = new TextBlock { Text = PerformanceMonitor.Common.QueryTagUsageLabels.UntaggedLine(table.Columns, table.Rows[0].Cells, table.Rows[1].Cells), TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 0, 0, 2) };
                line.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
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
        note.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
        _tables.Children.Add(note);
    }
}
