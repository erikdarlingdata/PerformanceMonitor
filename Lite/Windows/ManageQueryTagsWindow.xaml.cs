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
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

/// <summary>A tag-tree row the window binds to.</summary>
public sealed class QueryTagNodeView(QueryTagTreeItem item)
{
    public QueryTagTreeItem Item { get; } = item;
    public string Name => Item.Tag.Name;
    public System.Windows.Media.Brush Swatch => TagColorBrushes.Fill(Item.Tag.Colour);
    public List<QueryTagNodeView> Children { get; } = item.Children.Select(c => new QueryTagNodeView(c)).ToList();
}

/// <summary>A server choice: Id null is every server.</summary>
public sealed record QueryTagServerChoice(int? Id, string Name);

public sealed record QueryTagAssignmentView(QueryTagAssignmentRow Row, string Server)
{
    public string Kind => Row.Kind;
    public string CreatedBy => Row.CreatedBy;
    public string Key => Row.Kind == "hash" ? Row.QueryHash ?? string.Empty : $"{Row.DatabaseName}.{Row.SchemaName}.{Row.ObjectName}";
}

public sealed record QueryTagRuleView(QueryTagRuleRow Row, string TagName, string Server)
{
    public int Priority => Row.Priority;
    public string Field => Row.MatchField;
    public string Pattern => Row.Pattern;
    public string EnabledText => Row.Enabled ? "yes" : "no";
}

/// <summary>
/// The Manage Query Tags window (#5993): the query-tag tree, the selected tag's hand assignments and the rule list with its
/// form and Test button. All logic is in <see cref="ManageQueryTagsModel"/> and the shared rules; this file is the controls.
/// </summary>
public partial class ManageQueryTagsWindow : Window
{
    private readonly LocalDataService _dataService;
    private readonly ManageQueryTagsModel _model;
    private List<QueryTagRow> _tags = new();
    private List<QueryTagRuleRow> _rules = new();
    private List<QueryTagServerChoice> _serverChoices = new();
    private QueryTagTreeItem? _selected;
    private bool _ruleTagDeleted;

    /// <summary>True once anything changed.</summary>
    public bool ChangedAny { get; private set; }

    public ManageQueryTagsWindow(LocalDataService dataService, IReadOnlyList<ServerConnection> servers)
    {
        InitializeComponent();
        Closed += (_, _) =>
        {
            _closed = true;
            _reload++;
        };
        _dataService = dataService;
        _model = new ManageQueryTagsModel(dataService);
        ReadAssignments = tagId => Task.Run(() => _dataService.GetQueryTagAssignmentsAsync(tagId));

        _serverChoices = new List<QueryTagServerChoice> { new(null, "All servers") };
        _serverChoices.AddRange(servers.Select(s => new QueryTagServerChoice(RemoteCollectorService.GetServerId(s), s.DisplayName)));
        AssignServerBox.ItemsSource = _serverChoices;
        AssignServerBox.SelectedIndex = 0;
        RuleServerBox.ItemsSource = _serverChoices;
        RuleServerBox.SelectedIndex = 0;
        FieldBox.ItemsSource = new[] { "application", "login", "host", "database", "object", "text", "text_tag" };
        FieldBox.SelectedIndex = 0;

        Loaded += async (_, _) => await ReloadAsync();
    }

    private string ServerName(int? id) => id is null ? "All servers" : _serverChoices.FirstOrDefault(c => c.Id == id)?.Name ?? $"Server {id}";

    private int _reload;
    private bool _reselecting;
    private bool _closed;
    private int _assignmentsLoad;
    private int? _shownAssignmentsTag;
    private string? _assignmentsFailure;

    /// <summary>The read of one tag's hand assignments. Tests replace it to choose which read ends last.</summary>
    internal Func<int, Task<List<QueryTagAssignmentRow>>> ReadAssignments { get; set; }

    internal async Task ReloadAsync()
    {
        /* #13606: a closed window has nowhere to show an answer or a failure. */
        if (_closed)
        {
            return;
        }

        var reload = ++_reload;
        try
        {
            var tags = await Task.Run(() => _dataService.GetQueryTagsAsync());
            var rules = await Task.Run(() => _dataService.GetQueryTagRulesAsync());
            /* #13606: a reload that began later owns the window. */
            if (reload != _reload)
            {
                return;
            }

            (_tags, _rules) = (tags, rules);
            var selectedId = _selected?.Tag.Id;
            var roots = ManageQueryTagsModel.BuildTree(_tags).Select(r => new QueryTagNodeView(r)).ToList();
            TagTree.ItemsSource = roots;
            NoQueryTagsMessage.Visibility = roots.Count == 0 ? Visibility.Visible : Visibility.Collapsed; /* #8645 */
            _selected = selectedId is int id ? Flatten(ManageQueryTagsModel.BuildTree(_tags)).FirstOrDefault(i => i.Tag.Id == id) : null;
            ReloadRuleTags();
            ReloadRules();
            await ReloadAssignmentsAsync();
        }
        catch (Exception ex)
        {
            AppLogger.Error("ManageQueryTags", "Failed to load query tags", ex);
            if (reload != _reload)
            {
                return;
            }

            MessageBox.Show(this, $"Could not load query tags: {ex.Message}", "Manage Query Tags", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    /* The first tag is only the starting choice. A chosen tag that was deleted leaves the box empty, so the save refuses. */
    private void ReloadRuleTags()
    {
        var chosen = (RuleTagBox.SelectedItem as QueryTagRow)?.Id;
        var wasEmpty = RuleTagBox.Items.Count == 0;
        var tags = _tags.OrderBy(t => t.Name, StringComparer.OrdinalIgnoreCase).ToList();
        RuleTagBox.ItemsSource = tags;
        if (chosen is int id)
        {
            RuleTagBox.SelectedItem = tags.FirstOrDefault(t => t.Id == id);
            _ruleTagDeleted = RuleTagBox.SelectedItem is null;
        }
        else
        {
            RuleTagBox.SelectedIndex = wasEmpty && !_ruleTagDeleted && tags.Count > 0 ? 0 : -1;
        }
    }

    private static IEnumerable<QueryTagTreeItem> Flatten(IEnumerable<QueryTagTreeItem> items) =>
        items.SelectMany(i => new[] { i }.Concat(Flatten(i.Children)));

    /// <summary>
    /// Shows the picked tag's hand assignments. Another tag's rows go at once, a read for a tag that is no longer picked is
    /// dropped, and a failed read says so (#13606).
    /// </summary>
    private async Task ReloadAssignmentsAsync()
    {
        var load = ++_assignmentsLoad;
        if (_assignmentsFailure is not null && StatusText.Text == _assignmentsFailure)
        {
            StatusText.Text = string.Empty;
        }

        _assignmentsFailure = null;
        if (_selected is null)
        {
            _shownAssignmentsTag = null;
            AssignHeader.Text = "Select a tag";
            AssignGrid.ItemsSource = null;
            return;
        }

        var tagId = _selected.Tag.Id;
        AssignHeader.Text = $"Hand assignments for ‘{_selected.Tag.Name}’";
        if (_shownAssignmentsTag != tagId)
        {
            _shownAssignmentsTag = null;
            AssignGrid.ItemsSource = null;
        }

        List<QueryTagAssignmentRow> rows;
        try
        {
            rows = await ReadAssignments(tagId);
        }
        catch (Exception ex)
        {
            AppLogger.Error("ManageQueryTags", "Failed to load assignments", ex);
            if (load == _assignmentsLoad)
            {
                StatusText.Text = _assignmentsFailure = $"The hand assignments of this tag could not be read: {ex.Message}";
            }

            return;
        }

        if (load != _assignmentsLoad)
        {
            return;
        }

        _shownAssignmentsTag = tagId;
        AssignGrid.ItemsSource = rows.Select(r => new QueryTagAssignmentView(r, ServerName(r.ServerId))).ToList();
    }

    /* New rows clear the grid's selection. The open rule is selected again over what was typed. A deleted rule's id can be used again. */
    private void ReloadRules()
    {
        var opened = (RuleGrid.SelectedItem as QueryTagRuleView)?.Row;
        var rows = _rules.Select(r => new QueryTagRuleView(
            r, r.TagId is int t ? _tags.FirstOrDefault(x => x.Id == t)?.Name ?? $"#{t}" : "(from comment)", ServerName(r.ServerId))).ToList();
        _reselecting = true;
        try
        {
            RuleGrid.ItemsSource = rows;
            RuleGrid.SelectedItem = rows.FirstOrDefault(v => v.Row.Id == opened?.Id && v.Row.CreatedAt == opened.CreatedAt);
        }
        finally
        {
            _reselecting = false;
        }

        if (opened is not null && RuleGrid.SelectedItem is QueryTagRuleView again)
        {
            RefreshForm(opened, again.Row);
        }
    }

    /// <summary>Shows the stored values of <paramref name="now"/> in the fields still as <paramref name="opened"/> had them, and
    /// keeps what was typed in the others.</summary>
    private void RefreshForm(QueryTagRuleRow opened, QueryTagRuleRow now)
    {
        if (FieldBox.SelectedItem as string == opened.MatchField)
        {
            FieldBox.SelectedItem = now.MatchField;
        }

        if (PatternBox.Text == ShownPattern(opened))
        {
            PatternBox.Text = ShownPattern(now);
        }

        if ((RuleTagBox.SelectedItem as QueryTagRow)?.Id == opened.TagId)
        {
            RuleTagBox.SelectedItem = _tags.FirstOrDefault(t => t.Id == now.TagId);
        }

        if (PriorityBox.Text == ShownPriority(opened))
        {
            PriorityBox.Text = ShownPriority(now);
        }

        if (EnabledBox.IsChecked == opened.Enabled)
        {
            EnabledBox.IsChecked = now.Enabled;
        }

        if ((RuleServerBox.SelectedItem as QueryTagServerChoice)?.Id == opened.ServerId)
        {
            ChooseRuleServer(now.ServerId);
        }
    }

    private static string ShownPattern(QueryTagRuleRow r) => r.MatchField == "text_tag" ? string.Empty : r.Pattern;

    private static string ShownPriority(QueryTagRuleRow r) => r.Priority.ToString(System.Globalization.CultureInfo.InvariantCulture);

    private async void TagTree_SelectedItemChanged(object sender, RoutedPropertyChangedEventArgs<object> e)
    {
        _selected = (e.NewValue as QueryTagNodeView)?.Item;
        await ReloadAssignmentsAsync();
    }

    /* A write can wait up to 30 s for the local database. The work area is greyed out meanwhile, a busy store is
       reported with StoreBusyReport's wording, and a refusal (the shared code and message, or a pending restore) is shown as is. */
    private async Task<bool> WriteAsync(string doing, string logAction, Func<Task<QueryTagWriteOutcome>> write)
    {
        if (await TryWriteAsync(doing, logAction, write) is not { } refusal)
        {
            return true;
        }

        if (IsLoaded)
        {
            MessageBox.Show(this, refusal.Text, "Manage Query Tags", MessageBoxButton.OK, refusal.Icon);
        }

        return false;
    }

    /// <summary>Runs one write and reloads. Null when it was saved, otherwise what to show.</summary>
    private async Task<(string Text, MessageBoxImage Icon)?> TryWriteAsync(string doing, string logAction, Func<Task<QueryTagWriteOutcome>> write)
    {
        /* The disabled work area loses the keyboard, and the reload replaces the rows of the tag tree and both lists. */
        var focused = System.Windows.Input.FocusManager.GetFocusedElement(this) as UIElement;
        var list = focused is null ? null : new UIElement[] { TagTree, RuleGrid, AssignGrid }.FirstOrDefault(c => c.IsAncestorOf(focused));
        WorkArea.IsEnabled = false;
        StatusText.Text = StoreBusyReport.WaitingText(doing);
        try
        {
            var outcome = await write();
            StatusText.Text = outcome.Message;
            if (!outcome.Ok)
            {
                if (outcome.Code == QueryTagStoreCodes.AssignmentChanged)
                {
                    ChangedAny = true;
                    await ReloadAsync();
                    focused = list ?? focused;
                    StatusText.Text = outcome.Message;
                }

                return (outcome.Message, MessageBoxImage.Information);
            }

            ChangedAny = true;
            await ReloadAsync();
            focused = list ?? focused;
            return null;
        }
        catch (StoreLockTimeoutException ex)
        {
            var text = StoreBusyReport.Report("ManageQueryTags", logAction, ex, doing);
            StatusText.Text = text;
            return (text, MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            AppLogger.Error("ManageQueryTags", $"{logAction} failed", ex);
            return ($"Could not complete the change: {ex.Message}", MessageBoxImage.Error);
        }
        finally
        {
            WorkArea.IsEnabled = true;
            PerformanceMonitor.Ui.ServerListKeyboard.RestoreFocus(this, focused);
        }
    }

    /* The prompt stays open until the write is saved, so a refused name can be corrected in place. */
    private void PromptName(string title, string prompt, string initial, string doing, string logAction, Func<string, Task<QueryTagWriteOutcome>> write)
    {
        var dialog = new TagNameDialog(title, prompt, initial)
        {
            Owner = this,
            Save = async name => (await TryWriteAsync(doing, logAction, () => Task.Run(() => write(name))))?.Text,
        };
        dialog.ShowDialog();
    }

    private void NewRoot_Click(object sender, RoutedEventArgs e) =>
        PromptName("New Query Tag", "Tag name:", "", "creating the tag", "Create tag", name => _model.CreateTagAsync(name, null));

    private void NewChild_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        /* The depth rule is the shared one; the store refuses a fifth level with the shared message, which the write shows. */
        var parent = _selected.Tag.Id;
        PromptName("New Child Tag", $"New tag under ‘{_selected.Tag.Name}’:", "", "creating the tag", "Create tag", name => _model.CreateTagAsync(name, parent));
    }

    private void Rename_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var id = _selected.Tag.Id;
        PromptName("Rename Tag", "New name:", _selected.Tag.Name, "renaming the tag", "Rename tag", name => _model.RenameTagAsync(id, name));
    }

    private async void Colour_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var id = _selected.Tag.Id;
        var dialog = new TagColorDialog(_selected.Tag.Colour) { Owner = this };
        if (dialog.ShowDialog() == true)
        {
            var colour = dialog.SelectedColour;
            await WriteAsync("recoloring the tag", "Recolor tag", () => Task.Run(() => _model.RecolourTagAsync(id, colour)));
        }
    }

    private async void Move_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var id = _selected.Tag.Id;
        var choices = new List<QueryTagRow?> { null };
        choices.AddRange(_tags.Where(t => t.Id != id).OrderBy(t => t.Name, StringComparer.OrdinalIgnoreCase));
        var list = new ListBox { ItemsSource = choices.Select(c => c?.Name ?? "(top level)").ToList(), SelectedIndex = 0, Margin = new Thickness(0, 0, 0, 8) };
        var ok = new Button { Content = "Move", IsDefault = true, Width = 80, HorizontalAlignment = HorizontalAlignment.Right };
        var panel = new StackPanel { Margin = new Thickness(12) };
        panel.Children.Add(new TextBlock { Text = $"Move ‘{_selected.Tag.Name}’ under:", Margin = new Thickness(0, 0, 0, 6) });
        panel.Children.Add(list);
        panel.Children.Add(ok);
        var dialog = new Window
        {
            Title = "Move Tag", Content = panel, Width = 320, Height = 380, Owner = this,
            WindowStartupLocation = WindowStartupLocation.CenterOwner, ShowInTaskbar = false,
        };
        ok.Click += (_, _) => dialog.DialogResult = true;
        if (dialog.ShowDialog() == true && list.SelectedIndex >= 0)
        {
            var parent = choices[list.SelectedIndex]?.Id;
            await WriteAsync("moving the tag", "Move tag", () => Task.Run(() => _model.MoveTagAsync(id, parent)));
        }
    }

    private async void Delete_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var id = _selected.Tag.Id;
        var casualties = await Task.Run(() => _model.CountDeleteCasualtiesAsync(id));
        var children = Flatten(new[] { _selected }).Count() - 1;
        var childNote = children > 0 ? $" and its {PerformanceMonitor.Common.CountText.Plural(children, "child tag")}" : string.Empty;
        var note = casualties > 0 ? $" This also removes {PerformanceMonitor.Common.CountText.Plural(casualties, "hand assignment or rule", "hand assignments and rules")} that use it." : string.Empty;
        var confirm = MessageBox.Show(this, $"Delete ‘{_selected.Tag.Name}’{childNote}?{note} Collected data is not affected.",
            "Delete Query Tag", MessageBoxButton.OKCancel, MessageBoxImage.Warning);
        if (confirm == MessageBoxResult.OK)
        {
            _selected = null;
            await WriteAsync("deleting the tag", "Delete tag", () => Task.Run(() => _model.DeleteTagAsync(id)));
        }
    }

    private async void AddHash_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var tag = _selected.Tag.Id;
        var hash = HashBox.Text.Trim();
        var server = (AssignServerBox.SelectedItem as QueryTagServerChoice)?.Id;
        if (await WriteAsync("assigning the tag", "Assign tag", () => Task.Run(() => _model.AddHashAssignmentAsync(tag, hash, server))))
        {
            HashBox.Clear();
        }
    }

    private async void AddObject_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var tag = _selected.Tag.Id;
        string db = ObjDbBox.Text.Trim(), schema = ObjSchemaBox.Text.Trim(), name = ObjNameBox.Text.Trim();
        var server = (AssignServerBox.SelectedItem as QueryTagServerChoice)?.Id;
        await WriteAsync("assigning the tag", "Assign tag", () => Task.Run(() => _model.AddObjectAssignmentAsync(tag, db, schema, name, server)));
    }

    private async void RemoveAssignment_Click(object sender, RoutedEventArgs e)
    {
        if (AssignGrid.SelectedItem is QueryTagAssignmentView view)
        {
            var shown = view.Row;
            await WriteAsync("removing the assignment", "Remove assignment", () => Task.Run(() => _model.RemoveAssignmentAsync(shown)));
        }
    }

    private void FieldBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        var textTag = FieldBox.SelectedItem as string == "text_tag";
        PatternBox.IsEnabled = !textTag;
        RuleTagBox.IsEnabled = !textTag;
    }

    private QueryTagRuleForm? ReadForm()
    {
        if (!Enum.TryParse<QueryTagRuleField>((FieldBox.SelectedItem as string ?? string.Empty).Replace("_", string.Empty, StringComparison.Ordinal), true, out var field)
            || !int.TryParse(PriorityBox.Text.Trim(), out var priority))
        {
            MessageBox.Show(this, "Pick a field and give the priority as a whole number.", "Manage Query Tags", MessageBoxButton.OK, MessageBoxImage.Information);
            return null;
        }

        return new QueryTagRuleForm(field, PatternBox.Text, (RuleTagBox.SelectedItem as QueryTagRow)?.Id, priority,
            EnabledBox.IsChecked == true, (RuleServerBox.SelectedItem as QueryTagServerChoice)?.Id);
    }

    private void RuleGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_reselecting || RuleGrid.SelectedItem is not QueryTagRuleView view)
        {
            return;
        }

        var r = view.Row;
        FieldBox.SelectedItem = r.MatchField;
        PatternBox.Text = ShownPattern(r);
        RuleTagBox.SelectedItem = _tags.FirstOrDefault(t => t.Id == r.TagId);
        PriorityBox.Text = ShownPriority(r);
        EnabledBox.IsChecked = r.Enabled;
        ChooseRuleServer(r.ServerId);
    }

    /* A server that is not in the list gets its own choice: with nothing chosen the rule would be saved for all servers. */
    private void ChooseRuleServer(int? id)
    {
        var server = _serverChoices.FirstOrDefault(c => c.Id == id);
        var removed = server is null ? new QueryTagServerChoice(id, $"server {id} (removed)") : null;
        RuleServerBox.ItemsSource = removed is null ? _serverChoices : _serverChoices.Append(removed).ToList();
        RuleServerBox.SelectedItem = server ?? removed;
    }

    private async void AddRule_Click(object sender, RoutedEventArgs e)
    {
        if (ReadForm() is { } form)
        {
            if (_serverChoices.All(c => c.Id != form.ServerId))
            {
                StatusText.Text = "That server was removed. Pick another server for the new rule.";
                return;
            }

            if (await WriteAsync("adding the rule", "Add rule", () => Task.Run(() => _model.AddRuleAsync(form))))
            {
                /* The form holds the new rule's values: a save must not write them to the rule that was selected before. */
                RuleGrid.SelectedItem = null;
            }
        }
    }

    private async void SaveRule_Click(object sender, RoutedEventArgs e)
    {
        if (RuleGrid.SelectedItem is not QueryTagRuleView view)
        {
            StatusText.Text = "Select a rule to save.";
            return;
        }

        if (ReadForm() is { } form)
        {
            var opened = view.Row;
            await WriteAsync("saving the rule", "Save rule", () => Task.Run(() => _model.UpdateRuleAsync(opened, form)));
        }
    }

    private async void ToggleRule_Click(object sender, RoutedEventArgs e)
    {
        if (RuleGrid.SelectedItem is QueryTagRuleView view)
        {
            var id = view.Row.Id;
            var enable = !view.Row.Enabled;
            await WriteAsync(enable ? "enabling the rule" : "disabling the rule", "Toggle rule", () => Task.Run(() => _model.SetRuleEnabledAsync(id, enable)));
        }
    }

    private async void DeleteRule_Click(object sender, RoutedEventArgs e)
    {
        if (RuleGrid.SelectedItem is QueryTagRuleView view
            && MessageBox.Show(this, "Delete this rule?", "Delete Rule", MessageBoxButton.OKCancel, MessageBoxImage.Warning) == MessageBoxResult.OK)
        {
            var id = view.Row.Id;
            await WriteAsync("deleting the rule", "Delete rule", () => Task.Run(() => _model.DeleteRuleAsync(id)));
        }
    }

    private async void TestRule_Click(object sender, RoutedEventArgs e)
    {
        if (ReadForm() is not { } form)
        {
            return;
        }

        int? editing = (RuleGrid.SelectedItem as QueryTagRuleView)?.Row.Id;
        TestOutput.Text = "Testing…";
        try
        {
            var result = await Task.Run(() => _model.TestRuleAsync(form, editing));
            var lines = new List<string> { ManageQueryTagsModel.DescribeTest(result) };
            lines.AddRange(result.Samples.Take(10).Select(s =>
                $"  {ServerName(s.ServerId)}  {s.KeyKind}  {s.Key}  ({(s.MatchedField is { } f ? QueryTagRuleTester.FieldName(f) : null)}: {s.MatchedValue}){(s.Held ? "  held" : string.Empty)}"));
            TestOutput.Text = string.Join(Environment.NewLine, lines);
        }
        catch (Exception ex)
        {
            AppLogger.Error("ManageQueryTags", "Test rule failed", ex);
            TestOutput.Text = $"The test could not run: {ex.Message}";
        }
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
