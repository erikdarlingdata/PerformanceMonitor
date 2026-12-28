/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>A tag-tree row the window binds to.</summary>
public sealed class QueryTagNodeView(QueryTagTreeItem item, Func<int, string> counts, int? selectedId)
{
    public QueryTagTreeItem Item { get; } = item;
    public string Name { get; } = item.Tag.Name + counts(item.Tag.Id);
    /// <summary>Bound two ways, so a reload keeps the tag the user had selected.</summary>
    public bool IsSelected { get; set; } = item.Tag.Id == selectedId;
    public System.Windows.Media.Brush Swatch => TagColorBrushes.Fill(Item.Tag.Colour);
    public List<QueryTagNodeView> Children { get; } = item.Children.Select(c => new QueryTagNodeView(c, counts, selectedId)).ToList();
}

/// <summary>A server choice: Id null is every server.</summary>
public sealed record QueryTagServerChoice(int? Id, string Name);

public sealed record QueryTagAssignmentView(QueryTagAssignmentRow Row, string Server)
{
    public string Kind => Row.Kind;
    public string CreatedBy => Row.CreatedBy;
    public string Key => ManageQueryTagsModel.KeyText(Row);
}

public sealed record QueryTagRuleView(QueryTagRuleRow Row, string TagName, string Server)
{
    public int Priority => Row.Priority;
    public string Field => QueryTagRuleStore.FieldName(Row.Field);
    public string Pattern => Row.Pattern;
    public string EnabledText => Row.Enabled ? "yes" : "no";
}

/// <summary>
/// The Manage Query Tags window (#12805): the query-tag tree, the selected tag's hand assignments and the rule list with its
/// form and Test button. All logic is in <see cref="ManageQueryTagsModel"/>; this file is the controls.
/// </summary>
public partial class ManageQueryTagsWindow : Window
{
    private readonly ManageQueryTagsModel _model;
    private IReadOnlyList<QueryTagRow> _tags = new List<QueryTagRow>();
    private IReadOnlyList<QueryTagRuleRow> _rules = new List<QueryTagRuleRow>();
    private IReadOnlyList<QueryTagAssignmentRow> _assignments = new List<QueryTagAssignmentRow>();
    private readonly List<QueryTagServerChoice> _serverChoices = new() { new QueryTagServerChoice(null, "All servers") };
    private QueryTagTreeItem? _selected;

    /* The rule the form was filled from: what differs from it is what the person typed. */
    private QueryTagRuleRow? _opened;

    /// <summary>Shows a refusal. A test replaces it, because a message box blocks the window's thread.</summary>
    internal Action<string, MessageBoxImage> ShowRefusal { get; set; }

    /// <summary>True once anything changed.</summary>
    public bool ChangedAny { get; private set; }

    public ManageQueryTagsWindow(ViewerDataService dataService, IReadOnlyList<(int Id, string Name)> servers)
    {
        InitializeComponent();
        _model = dataService.CreateQueryTagsModel();
        ShowRefusal = (text, icon) => MessageBox.Show(this, text, "Manage Query Tags", MessageBoxButton.OK, icon);

        _serverChoices.AddRange(servers.Select(s => new QueryTagServerChoice(s.Id, s.Name)));
        AssignServerBox.ItemsSource = _serverChoices;
        AssignServerBox.SelectedIndex = 0;
        RuleServerBox.ItemsSource = _serverChoices;
        RuleServerBox.SelectedIndex = 0;
        RuleFilterBox.ItemsSource = _serverChoices;
        RuleFilterBox.SelectedIndex = 0;
        FieldBox.ItemsSource = new List<string> { "application", "login", "host", "database", "object", "text", "text_tag", "comment" };
        FieldBox.SelectedIndex = 0;
        if (_model.ReadOnly)
        {
            TagButtons.IsEnabled = false;
            AssignForm.IsEnabled = false;
            RuleForm.IsEnabled = false;
            StatusText.Text = ManageQueryTagsModel.ReadOnlyNote;
        }

        Loaded += async (_, _) => await ReloadAsync();
    }

    private string ServerName(int? id) => id is null ? "All servers" : _serverChoices.FirstOrDefault(c => c.Id == id)?.Name ?? $"server {id}";

    private int _reload;

    internal async Task ReloadAsync()
    {
        var reload = ++_reload;
        /* The rules are read first: each tag in the tree shows how many it has. */
        Exception? rulesFailure = null;
        var rules = _rules;
        try
        {
            rules = await _model.ReadRulesAsync();
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("QueryTags", "Failed to load query tag rules", ex);
            rulesFailure = ex;
        }

        try
        {
            var snapshot = await _model.ReadSnapshotAsync();
            /* #13606: a reload that began later owns the window. */
            if (reload != _reload)
            {
                return;
            }

            _rules = rules;
            _tags = snapshot.Tags;
            _assignments = snapshot.Assignments;
            var selectedId = _selected?.Tag.Id;
            var tree = ManageQueryTagsModel.BuildTree(_tags);
            TagTree.ItemsSource = tree.Select(r => new QueryTagNodeView(
                r, id => ManageQueryTagsModel.CountsSuffix(id, _assignments, rulesFailure is null ? _rules : null), selectedId)).ToList();
            /* After the tree: setting its items changes the selection. */
            _selected = selectedId is int selected ? Flatten(tree).FirstOrDefault(i => i.Tag.Id == selected) : null;
            NoQueryTagsMessage.Visibility = tree.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            /* With no tag there is nothing to be up to date. */
            MapText.Text = tree.Count == 0 ? "" : ManageQueryTagsModel.MapLine(snapshot.State);
            MapText.ToolTip = ManageQueryTagsModel.MapDetail(snapshot.State);
            /* A chosen tag that is gone leaves the box empty, so the save refuses. */
            var ruleTag = (RuleTagBox.SelectedItem as QueryTagRow)?.Id;
            RuleTagBox.ItemsSource = _tags.OrderBy(t => t.Name, StringComparer.OrdinalIgnoreCase).ToList();
            RuleTagBox.SelectedItem = _tags.FirstOrDefault(t => t.Id == ruleTag);
            ShowAssignments();
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("QueryTags", "Failed to load query tags", ex);
            if (reload != _reload)
            {
                return;
            }

            NoQueryTagsMessage.Visibility = Visibility.Collapsed;
            StatusText.Text = $"The query tags could not be read: {ex.Message}";
            return;
        }

        if (rulesFailure is null)
        {
            ShowRules();
        }
        else
        {
            RuleGrid.ItemsSource = null;
            EmptyState.SetText(RuleGrid, $"The rules could not be read: {rulesFailure.Message}");
        }
    }

    private static IEnumerable<QueryTagTreeItem> Flatten(IEnumerable<QueryTagTreeItem> items) =>
        items.SelectMany(i => new[] { i }.Concat(Flatten(i.Children)));

    private void ShowAssignments()
    {
        if (_selected is null)
        {
            AssignHeader.Text = "Select a tag";
            AssignGrid.ItemsSource = null;
            EmptyState.SetText(AssignGrid, "Select a tag to see and change its hand assignments.");
            return;
        }

        AssignHeader.Text = $"Hand assignments for '{_selected.Tag.Name}'";
        var rows = _assignments.Where(a => a.TagId == _selected.Tag.Id)
            .Select(r => new QueryTagAssignmentView(r, ServerName(r.ServerId))).ToList();
        AssignGrid.ItemsSource = rows;
        EmptyState.SetText(AssignGrid, rows.Count == 0 ? "No hand assignments." : string.Empty);
    }

    private void ShowRules()
    {
        var server = (RuleFilterBox.SelectedItem as QueryTagServerChoice)?.Id;
        var rows = _rules.Where(r => server is null || r.ServerId is null || r.ServerId == server)
            .Select(r => new QueryTagRuleView(
                r,
                r.TagId is int t ? _tags.FirstOrDefault(x => x.Id == t)?.Name ?? $"#{t}" : r.Field == QueryTagRuleField.TextTag ? "tag named in the comment" : "(no tag)",
                ServerName(r.ServerId)))
            .ToList();
        /* New rows clear the grid's selection. The open rule is selected again over what was typed (#12805). */
        var opened = _opened;
        RuleGrid.ItemsSource = rows;
        if (opened is not null && rows.FirstOrDefault(v => v.Row.Id == opened.Id && v.Row.CreatedAt == opened.CreatedAt) is { } again)
        {
            _opened = again.Row;
            RuleGrid.SelectedItem = again;
            RefreshForm(opened, again.Row);
        }

        EmptyState.SetText(RuleGrid, rows.Count > 0 ? string.Empty : server is null ? "No rules are defined." : $"No rules apply to {ServerName(server)}.");
    }

    private void RuleFilterBox_SelectionChanged(object sender, SelectionChangedEventArgs e) => ShowRules();

    private void TagTree_SelectedItemChanged(object sender, RoutedPropertyChangedEventArgs<object> e)
    {
        _selected = (e.NewValue as QueryTagNodeView)?.Item;
        ShowAssignments();
    }

    private async Task<bool> WriteAsync(Func<Task<QueryTagOutcome>> write)
    {
        if (await TryWriteAsync(write) is not { } refusal)
        {
            return true;
        }

        if (IsLoaded)
        {
            ShowRefusal(refusal.Text, refusal.Icon);
        }

        return false;
    }

    /// <summary>Runs one write and reloads. Null when it was saved, otherwise what to show.</summary>
    private async Task<(string Text, MessageBoxImage Icon)?> TryWriteAsync(Func<Task<QueryTagOutcome>> write)
    {
        /* The disabled work area loses the keyboard, and the reload replaces the rows of the tag tree and both lists. */
        var focused = System.Windows.Input.FocusManager.GetFocusedElement(this) as UIElement;
        var list = focused is null ? null : new UIElement[] { TagTree, RuleGrid, AssignGrid }.FirstOrDefault(c => c.IsAncestorOf(focused));
        WorkArea.IsEnabled = false;
        try
        {
            var outcome = await write();
            StatusText.Text = outcome.Message;
            if (!outcome.Ok)
            {
                if (outcome.ListChanged)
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
        catch (Exception ex)
        {
            ViewerLogger.Error("QueryTags", "Query tag change failed", ex);
            var text = $"Could not complete the change: {ex.Message}";
            StatusText.Text = text;
            return (text, MessageBoxImage.Error);
        }
        finally
        {
            WorkArea.IsEnabled = true;
            PerformanceMonitor.Ui.ServerListKeyboard.RestoreFocus(this, focused);
        }
    }

    /* The prompt stays open until the write is saved, so a refused name can be corrected in place (#12805). */
    private void PromptName(string title, string prompt, string initial, Func<string, Task<QueryTagOutcome>> write) =>
        new TagNameDialog(title, prompt, initial)
        {
            Owner = this,
            Save = async name => (await TryWriteAsync(() => write(name)))?.Text,
        }.ShowDialog();

    private void NewRoot_Click(object sender, RoutedEventArgs e) =>
        PromptName("New Query Tag", "Tag name:", "", name => _model.CreateTagAsync(name, null));

    private void NewChild_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        /* The depth rule is the shared one; the store refuses a fifth level with the shared message, which the prompt shows. */
        var parent = _selected.Tag.Id;
        PromptName("New Child Tag", $"New tag under ‘{_selected.Tag.Name}’:", "", name => _model.CreateTagAsync(name, parent));
    }

    private void Rename_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var id = _selected.Tag.Id;
        PromptName("Rename Tag", "New name:", _selected.Tag.Name, name => _model.RenameTagAsync(id, name));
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
            await WriteAsync(() => _model.RecolourTagAsync(id, colour));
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
            await WriteAsync(() => _model.MoveTagAsync(id, parent));
        }
    }

    private async void Delete_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var id = _selected.Tag.Id;
        if (MessageBox.Show(this, $"Delete tag \"{_selected.Tag.Name}\" and every tag under it?\n\nIts hand assignments and rules go with it. This cannot be undone.",
                "Delete Query Tag", MessageBoxButton.OKCancel, MessageBoxImage.Warning) != MessageBoxResult.OK)
        {
            return;
        }

        QueryTagDeleteImpact? impact = null;
        await WriteAsync(async () =>
        {
            var (outcome, needed) = await _model.DeleteTagAsync(id, false);
            impact = needed;
            return needed is null ? outcome : new QueryTagOutcome(true, outcome.Message);
        });
        if (impact is not null
            && MessageBox.Show(this, ManageQueryTagsModel.DescribeImpact(impact) + "\n\nDelete anyway?", "Delete Query Tag",
                MessageBoxButton.OKCancel, MessageBoxImage.Warning) == MessageBoxResult.OK)
        {
            await WriteAsync(async () => (await _model.DeleteTagAsync(id, true)).Outcome);
        }
    }

    private async void AddHash_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var tag = _selected.Tag.Id;
        var server = (AssignServerBox.SelectedItem as QueryTagServerChoice)?.Id;
        if (await WriteAsync(() => _model.AssignAsync(tag, "hash", HashBox.Text, null, null, null, server, QueryIdBox.Text)))
        {
            HashBox.Clear();
            QueryIdBox.Clear();
        }
    }

    private async void AddObject_Click(object sender, RoutedEventArgs e)
    {
        if (_selected is null)
        {
            return;
        }

        var tag = _selected.Tag.Id;
        var server = (AssignServerBox.SelectedItem as QueryTagServerChoice)?.Id;
        await WriteAsync(() => _model.AssignAsync(tag, "object", null, ObjDbBox.Text, ObjSchemaBox.Text, ObjNameBox.Text, server, null));
    }

    private async void RemoveAssignment_Click(object sender, RoutedEventArgs e)
    {
        if (AssignGrid.SelectedItem is QueryTagAssignmentView view)
        {
            await WriteAsync(() => _model.UnassignAsync(view.Row));
        }
    }

    private void FieldBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        var textTag = FieldBox.SelectedItem as string == "text_tag";
        PatternBox.IsEnabled = !textTag;
        RuleTagBox.IsEnabled = !textTag;
        ShowFieldNote();
    }

    private void ShowFieldNote()
    {
        var field = FieldBox.SelectedItem as string;
        var editing = RuleGrid.SelectedItem is QueryTagRuleView;
        FieldNote.Text = editing ? $"Matches on {field} (a rule's field cannot change)."
            : field == "text_tag" ? ManageQueryTagsModel.TextTagNote
            : field == "comment" ? ManageQueryTagsModel.CommentNote : string.Empty;
    }

    private QueryTagRuleForm? ReadForm()
    {
        if (!QueryTagRuleStore.TryParseField(FieldBox.SelectedItem as string, out var field)
            || !int.TryParse(PriorityBox.Text.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var priority))
        {
            MessageBox.Show(this, "Pick a field and give the priority as a whole number.", "Manage Query Tags", MessageBoxButton.OK, MessageBoxImage.Information);
            return null;
        }

        return new QueryTagRuleForm(field, PatternBox.Text, (RuleTagBox.SelectedItem as QueryTagRow)?.Id, priority,
            EnabledBox.IsChecked == true, (RuleServerBox.SelectedItem as QueryTagServerChoice)?.Id);
    }

    private void RuleGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        FieldBox.IsEnabled = RuleGrid.SelectedItem is null;
        var row = (RuleGrid.SelectedItem as QueryTagRuleView)?.Row;
        if (row is not null && row != _opened)
        {
            FillForm(row);
        }

        _opened = row;
        ShowFieldNote();
    }

    private void FillForm(QueryTagRuleRow r)
    {
        FieldBox.SelectedItem = QueryTagRuleStore.FieldName(r.Field);
        PatternBox.Text = ShownPattern(r);
        RuleTagBox.SelectedItem = _tags.FirstOrDefault(t => t.Id == r.TagId);
        PriorityBox.Text = ShownPriority(r);
        EnabledBox.IsChecked = r.Enabled;
        ChooseRuleServer(r.ServerId);
    }

    /// <summary>Shows the stored values of <paramref name="now"/> in the fields still as <paramref name="opened"/> had them, and
    /// keeps what was typed in the others.</summary>
    private void RefreshForm(QueryTagRuleRow opened, QueryTagRuleRow now)
    {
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

    private static string ShownPattern(QueryTagRuleRow r) => r.Field == QueryTagRuleField.TextTag ? string.Empty : r.Pattern;

    private static string ShownPriority(QueryTagRuleRow r) => r.Priority.ToString(CultureInfo.InvariantCulture);

    /* A server that is not in the list gets its own choice: with nothing chosen the rule would be saved for all servers. */
    private void ChooseRuleServer(int? id)
    {
        var server = _serverChoices.FirstOrDefault(c => c.Id == id);
        var removed = server is null ? new QueryTagServerChoice(id, $"server {id} (removed)") : null;
        RuleServerBox.ItemsSource = removed is null ? _serverChoices : _serverChoices.Append(removed).ToList();
        RuleServerBox.SelectedItem = server ?? removed;
    }

    private void NewRule_Click(object sender, RoutedEventArgs e)
    {
        RuleGrid.SelectedItem = null;
        FieldBox.SelectedIndex = 0;
        PatternBox.Clear();
        RuleTagBox.SelectedItem = null;
        PriorityBox.Text = "100";
        EnabledBox.IsChecked = true;
        ChooseRuleServer(null);
        TestOutput.Clear();
    }

    private async void AddRule_Click(object sender, RoutedEventArgs e)
    {
        /* The form now holds the added rule, so a rule that was open is closed: Save edit would write these values over it. */
        if (ReadForm() is not { } form)
        {
            return;
        }

        if (_serverChoices.All(c => c.Id != form.ServerId))
        {
            StatusText.Text = "That server was removed. Pick another server for the new rule.";
            return;
        }

        if (await WriteAsync(() => _model.AddRuleAsync(form)))
        {
            RuleGrid.SelectedItem = null;
        }
    }

    private async void SaveRule_Click(object sender, RoutedEventArgs e)
    {
        if (_opened is not { } opened)
        {
            StatusText.Text = "Select a rule to save.";
            return;
        }

        if (ReadForm() is { } form)
        {
            await WriteAsync(() => _model.UpdateRuleAsync(opened, form));
        }
    }

    private async void ToggleRule_Click(object sender, RoutedEventArgs e)
    {
        if (RuleGrid.SelectedItem is QueryTagRuleView view)
        {
            await WriteAsync(() => _model.SetRuleEnabledAsync(view.Row.Id, !view.Row.Enabled));
        }
    }

    private async void DeleteRule_Click(object sender, RoutedEventArgs e)
    {
        if (RuleGrid.SelectedItem is QueryTagRuleView view
            && MessageBox.Show(this, $"Delete rule {view.Row.Id}?\n\nQueries it tagged lose that tag at the next collector pass. This cannot be undone.",
                "Delete Rule", MessageBoxButton.OKCancel, MessageBoxImage.Warning) == MessageBoxResult.OK)
        {
            await WriteAsync(() => _model.DeleteRuleAsync(view.Row.Id));
        }
    }

    private async void TestRule_Click(object sender, RoutedEventArgs e)
    {
        if (ReadForm() is not { } form)
        {
            return;
        }

        long? editing = (RuleGrid.SelectedItem as QueryTagRuleView)?.Row.Id;
        TestOutput.Text = "Testing...";
        try
        {
            TestOutput.Text = await _model.TestRuleAsync(form, editing);
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("QueryTags", "Test rule failed", ex);
            TestOutput.Text = $"The test could not run: {ex.Message}";
        }
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
