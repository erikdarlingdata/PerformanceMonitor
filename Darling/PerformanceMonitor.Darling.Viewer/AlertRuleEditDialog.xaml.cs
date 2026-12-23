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
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The add and edit form for one custom alert rule (#6390). Validate and Save build the definition through
/// <see cref="AlertRuleEditorModel.TryBuild"/>, which ends in <see cref="CustomAlertRuleDefinition.TryParse"/>, the web's
/// validator, and show the refusal in place. The window's <c>save</c> delegate does the store write while the dialog is
/// open, and the dialog closes only when it succeeds (#12951).
/// </summary>
public partial class AlertRuleEditDialog : Window
{
    private readonly CustomAlertRule? _existing;
    private readonly string? _baseJson;
    private readonly IReadOnlyList<DarlingTag> _tags;
    private bool _loading = true;
    private readonly Func<AlertRuleEditDialog, Task<string?>>? _save;
    private bool _saving;

    public string RuleName { get; private set; } = "";

    public string? Description { get; private set; }

    public bool RuleEnabled { get; private set; }

    public string DefinitionJson { get; private set; } = "";

    public DateTime? ExpiresAtUtc { get; private set; }

    /// <summary>The rule being edited, or null for a new one. The window saves under <c>Rule.Version</c>, the version this dialog loaded.</summary>
    public CustomAlertRule? Rule => _existing;

    /// <summary>Asks the service to test the rule; the argument is the body the web posts. Set by the window (#12805).</summary>
    internal Func<string, Task<AlertRuleTestAnswer>>? TestRequest { get; set; }

    public AlertRuleEditDialog(
        IReadOnlyList<string> serverNames, IReadOnlyList<DarlingTag> tags, CustomAlertRule? existing = null, CustomAlertTemplate? template = null,
        Func<AlertRuleEditDialog, Task<string?>>? save = null)
    {
        InitializeComponent();
        /* The form scrolls above its pinned buttons when it is taller than the work area of the monitor it is on (#8804). */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        SizeChanged += (_, _) => WindowWorkArea.Clamp(this);
        _save = save;
        /* A save in flight keeps the window open, so its answer has somewhere to show. */
        Closing += (_, e) => e.Cancel = _saving;
        _existing = existing;
        _tags = tags;
        _baseJson = existing?.DefinitionJson ?? template?.DefinitionJson;

        MeasureCombo.ItemsSource = AlertRuleEditorModel.Measures.Select(AlertRuleEditorModel.MeasureLabel).ToList();
        OpCombo.ItemsSource = AlertRuleEditorModel.Ops;
        ServerList.ItemsSource = serverNames;
        TagCombo.ItemsSource = tags;
        OpCombo.SelectedItem = "ge";

        if (existing is not null)
        {
            Title = "Edit Alert Rule";
            HeaderText.Text = "Edit Alert Rule";
            NameBox.Text = existing.Name;
            DescriptionBox.Text = existing.Description ?? "";
            EnabledCheck.IsChecked = existing.Enabled;
            ExpiresBox.Text = AlertRuleEditorModel.ExpiryText(existing.ExpiresAtUtc);
        }
        else if (template is not null)
        {
            NameBox.Text = template.Name;
            DescriptionBox.Text = template.Description;
        }

        if (_baseJson is not null && AlertRuleEditorModel.Load(_baseJson) is { } form)
        {
            Apply(form);
        }
        else
        {
            MeasureCombo.SelectedIndex = 0;
            // The change handler skips while loading, so the first metric's aggregate and unit are filled here (they stayed blank).
            FillAggregateAndUnit(null, null);
        }

        GroupsNote.Visibility = AlertRuleEditorModel.HasGroups(existing?.DefinitionJson) ? Visibility.Visible : Visibility.Collapsed;
        _loading = false;
        RefreshOpFields();

        /* A test answers for the form it was asked with, so the next edit clears it. */
        FormScroll.AddHandler(TextBoxBase.TextChangedEvent, new TextChangedEventHandler((_, _) => ClearTest()));
        FormScroll.AddHandler(Selector.SelectionChangedEvent, new SelectionChangedEventHandler((_, _) => ClearTest()));
        FormScroll.AddHandler(ToggleButton.CheckedEvent, new RoutedEventHandler((_, _) => ClearTest()));
    }

    private void ClearTest() => ShowTest(new AlertRuleTestAnswer("", Array.Empty<AlertRuleTestRow>()));

    private ComposeMeasure? SelectedMeasure =>
        MeasureCombo.SelectedIndex >= 0 ? AlertRuleEditorModel.Measures[MeasureCombo.SelectedIndex] : null;

    private void Apply(AlertRuleForm form)
    {
        var index = AlertRuleEditorModel.Measures.ToList().FindIndex(m => string.Equals(m.Key, form.MeasureKey, StringComparison.Ordinal));
        MeasureCombo.SelectedIndex = index >= 0 ? index : 0;
        FillAggregateAndUnit(form.Aggregate, form.Unit);
        HoursBox.Text = form.Hours;
        OpCombo.SelectedItem = AlertRuleEditorModel.Ops.Contains(form.Op) ? form.Op : "ge";
        WarnBox.Text = form.Warn;
        CriticalBox.Text = form.Critical;
        LowerBox.Text = form.Lower;
        UpperBox.Text = form.Upper;
        CriticalLowerBox.Text = form.CriticalLower;
        CriticalUpperBox.Text = form.CriticalUpper;
        BreachBox.Text = form.BreachSamples;
        ClearBox.Text = form.ClearSamples;
        IntervalBox.Text = form.IntervalSeconds;
        switch (form.Scope)
        {
            case AlertRuleScopeKind.Servers:
                ScopeServers.IsChecked = true;
                foreach (var server in form.Servers)
                {
                    ServerList.SelectedItems.Add(server);
                }

                break;
            case AlertRuleScopeKind.Tag:
                ScopeTag.IsChecked = true;
                TagCombo.SelectedItem = _tags.FirstOrDefault(t => t.Id == form.TagId);
                break;
            default:
                ScopeAll.IsChecked = true;
                break;
        }
    }

    private void FillAggregateAndUnit(string? aggregate, string? unit)
    {
        var measure = SelectedMeasure;
        if (measure is null)
        {
            return;
        }

        var aggregates = AlertRuleEditorModel.AggregatesFor(measure);
        var choices = AlertRuleEditorModel.AggregateChoicesFor(measure);
        AggregateCombo.ItemsSource = choices;
        AggregateCombo.IsEnabled = aggregates.Count > 0;
        AggregateCombo.SelectedItem = AlertRuleEditorModel.ShownAggregate(measure, aggregate) ?? choices[0];
        FillUnits(measure, unit);
    }

    /// <summary>The aggregate the form sends: null when the metric has none to choose, so the "not used" line is never read as a value.</summary>
    private string? ChosenAggregate => AggregateCombo.SelectedItem is string a && AlertRuleEditorModel.IsChoice(a) ? a : null;

    private string? ChosenUnit => UnitCombo.SelectedItem is string u && AlertRuleEditorModel.IsChoice(u) ? u : null;

    private void FillUnits(ComposeMeasure measure, string? unit)
    {
        var units = AlertRuleEditorModel.UnitChoicesFor(measure, ChosenAggregate);
        var real = AlertRuleEditorModel.IsChoice(units[0]);
        UnitCombo.ItemsSource = units;
        UnitCombo.IsEnabled = real;
        UnitCombo.SelectedItem = AlertRuleEditorModel.ShownUnit(measure, ChosenAggregate, unit) ?? units[0];
    }

    private void MeasureCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!_loading)
        {
            FillAggregateAndUnit(null, null);
        }
    }

    private void AggregateCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!_loading && SelectedMeasure is { } measure)
        {
            FillUnits(measure, ChosenUnit);
        }
    }

    private void OpCombo_SelectionChanged(object sender, SelectionChangedEventArgs e) => RefreshOpFields();

    /// <summary>A scalar operator takes the warning and critical bars; a band operator takes the bounds. The unused boxes are disabled so they cannot be mistaken for set.</summary>
    private void RefreshOpFields()
    {
        if (_loading)
        {
            return;
        }

        var range = AlertRuleEditorModel.IsRangeOp(OpCombo.SelectedItem as string ?? "ge");
        WarnBox.IsEnabled = CriticalBox.IsEnabled = !range;
        LowerBox.IsEnabled = UpperBox.IsEnabled = CriticalLowerBox.IsEnabled = CriticalUpperBox.IsEnabled = range;
    }

    private void Scope_Changed(object sender, RoutedEventArgs e)
    {
        if (ServerList is null || TagCombo is null)
        {
            return;
        }

        ServerList.Visibility = ScopeServers.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;
        TagCombo.Visibility = ScopeTag.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;
    }

    private AlertRuleForm ReadForm() => new(
        SelectedMeasure?.Key ?? "",
        ChosenAggregate,
        ChosenUnit,
        HoursBox.Text,
        OpCombo.SelectedItem as string ?? "ge",
        WarnBox.IsEnabled ? WarnBox.Text : "",
        CriticalBox.IsEnabled ? CriticalBox.Text : "",
        LowerBox.IsEnabled ? LowerBox.Text : "",
        UpperBox.IsEnabled ? UpperBox.Text : "",
        CriticalLowerBox.IsEnabled ? CriticalLowerBox.Text : "",
        CriticalUpperBox.IsEnabled ? CriticalUpperBox.Text : "",
        BreachBox.Text,
        ClearBox.Text,
        ScopeServers.IsChecked == true ? AlertRuleScopeKind.Servers : ScopeTag.IsChecked == true ? AlertRuleScopeKind.Tag : AlertRuleScopeKind.All,
        ServerList.SelectedItems.Cast<string>().ToList(),
        (TagCombo.SelectedItem as DarlingTag)?.Id,
        IntervalBox.Text);

    /// <summary>Builds and validates the whole form; null when it is acceptable, else the text to show.</summary>
    private string? Check(out string definitionJson, out DateTime? expiry)
    {
        expiry = null;
        definitionJson = "";
        if (string.IsNullOrWhiteSpace(NameBox.Text))
        {
            return "Name is required.";
        }

        var refusal = AlertRuleEditorModel.TryBuild(_baseJson, ReadForm(), out definitionJson);
        if (refusal is not null)
        {
            return refusal;
        }

        var (resolved, expiryError) = AlertRuleEditorModel.ResolveExpiry(ExpiresBox.Text, _existing is not null, _existing?.ExpiresAtUtc);
        expiry = resolved;
        return expiryError;
    }

    private void Validate_Click(object sender, RoutedEventArgs e)
    {
        var refusal = Check(out _, out _);
        StatusText.Text = refusal ?? "Valid: this definition parses.";
        StatusText.Foreground = (System.Windows.Media.Brush)FindResource(refusal is null ? "ForegroundMutedBrush" : "WarningTextBrush");
    }

    private async void Test_Click(object sender, RoutedEventArgs e)
    {
        if (TestRequest is not { } request)
        {
            return;
        }

        var (args, refusal) = AlertRuleTest.BuildRequest(_existing?.Id, _existing?.DefinitionJson, _baseJson, ReadForm());
        if (refusal is not null)
        {
            ShowTest(new AlertRuleTestAnswer(refusal, Array.Empty<AlertRuleTestRow>()));
            return;
        }

        var unit = ChosenUnit;
        TestButton.IsEnabled = false;
        ShowTest(new AlertRuleTestAnswer(AlertRuleTest.TestingText, Array.Empty<AlertRuleTestRow>()));
        try
        {
            var answer = await request(args);
            ShowTest(answer with { Rows = answer.Rows.Select(r => r.WithUnit(unit)).ToList() });
        }
        catch (ViewerReadOnlyException)
        {
            ShowTest(new AlertRuleTestAnswer(AlertRuleTest.NeedEditText, Array.Empty<AlertRuleTestRow>()));
        }
        catch (Exception)
        {
            ShowTest(new AlertRuleTestAnswer(AlertRuleTest.FailedText, Array.Empty<AlertRuleTestRow>()));
        }
        finally
        {
            TestButton.IsEnabled = true;
        }
    }

    private void ShowTest(AlertRuleTestAnswer answer)
    {
        TestText.Text = answer.Text;
        TestText.Visibility = answer.Text.Length > 0 ? Visibility.Visible : Visibility.Collapsed;
        _testFilters ??= new DataGridFilterManager<AlertRuleTestRow>(TestGrid);
        _testFilters.UpdateData(answer.Rows.ToList());
        TestGrid.Visibility = answer.Rows.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /* #12805: the test result grid's column filter, as the other grids have it. */
    private DataGridFilterManager<AlertRuleTestRow>? _testFilters;
    private Popup? _testFilterPopup;
    private ColumnFilterPopup? _testFilterContent;

    private void TestFilter_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button { Tag: string column } button || _testFilters is null)
        {
            return;
        }

        if (_testFilterPopup is null)
        {
            _testFilterContent = new ColumnFilterPopup();
            _testFilterContent.FilterApplied += (_, args) =>
            {
                _testFilterPopup!.IsOpen = false;
                _testFilters.SetFilter(args.FilterState);
            };
            _testFilterContent.FilterCleared += (_, _) => _testFilterPopup!.IsOpen = false;
            _testFilterPopup = new Popup { Child = _testFilterContent, StaysOpen = false, Placement = PlacementMode.Bottom, AllowsTransparency = true };
        }

        _testFilters.Filters.TryGetValue(column, out var existing);
        _testFilterContent!.Initialize(column, existing, columnHeader: ColumnFilterPopup.ColumnHeaderFor(button));
        _testFilterPopup.PlacementTarget = button;
        _testFilterPopup.IsOpen = true;
    }

    private async void Save_Click(object sender, RoutedEventArgs e)
    {
        var refusal = Check(out var definitionJson, out var expiry);
        if (refusal is not null)
        {
            MessageBox.Show(refusal, "Alert Rule", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        RuleName = NameBox.Text.Trim();
        Description = string.IsNullOrWhiteSpace(DescriptionBox.Text) ? null : DescriptionBox.Text.Trim();
        RuleEnabled = EnabledCheck.IsChecked == true;
        DefinitionJson = definitionJson;
        ExpiresAtUtc = expiry;
        if (_save is not null)
        {
            SaveButton.IsEnabled = false;
            _saving = true;
            string? storeRefusal;
            try
            {
                storeRefusal = await _save(this);
            }
            catch (Exception ex)
            {
                storeRefusal = ex.Message;
            }

            _saving = false;
            SaveButton.IsEnabled = true;
            if (storeRefusal is not null)
            {
                StatusText.Text = storeRefusal;
                StatusText.Foreground = (System.Windows.Media.Brush)FindResource("WarningTextBrush");
                return;
            }
        }

        DialogResult = true;
    }

    private void Cancel_Click(object sender, RoutedEventArgs e) => DialogResult = false;
}
