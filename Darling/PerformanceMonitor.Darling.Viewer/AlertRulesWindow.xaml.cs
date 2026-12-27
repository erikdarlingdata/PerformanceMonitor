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
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One line of the rule list: the store's summary joined with the rule's scope and how many servers it is firing on.</summary>
public sealed record AlertRuleRow(
    long Id, int Version, string Name, bool Enabled, string Status, string ScopeText, string ExpiryText, string StateText,
    string LastFiredText, string UpdatedBy, DateTime? ExpiresAtUtc = null, string MetricText = "", string ConditionText = "", string Description = "")
{
    public string Summary => $"{Name} ({Status})";

    /// <summary>#12805: the description on one line for its cell, null when the rule has none (no empty tooltip).</summary>
    public string? DescriptionLine => Description.Length == 0 ? null : Description.ReplaceLineEndings(" ");

    public string? DescriptionTip => Description.Length == 0 ? null : Description;

    /// <summary>Builds the row text from the store's summary and the scope text; pure, so a test can check what the list says.</summary>
    public static AlertRuleRow From(CustomAlertRuleSummary rule, string scopeText, int firingServers, DateTime nowUtc, string metricText = "", string conditionText = "")
    {
        var expired = rule.IsExpiredAt(nowUtc);
        var status = expired ? "Expired" : rule.Enabled ? "Active" : "Paused";
        var state = expired ? "Not evaluated" : !rule.Enabled ? "Paused" : firingServers > 0 ? $"Firing on {firingServers}" : "Quiet";
        return new AlertRuleRow(
            rule.Id, rule.Version, rule.Name, rule.Enabled, status, scopeText,
            rule.ExpiresAtUtc is { } at ? at.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) : "Never",
            state,
            rule.LastFired is { } fired ? fired.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) : "Never",
            rule.UpdatedBy ?? "", rule.ExpiresAtUtc, metricText, conditionText, rule.Description ?? "");
    }
}

/// <summary>
/// The viewer's custom alert rule manager (#6390): New, New from template, Edit, Pause/Resume and Delete over
/// <c>custom_alert_rules</c> through <see cref="CustomAlertRuleStore"/>. The write buttons are on only when the store login
/// holds INSERT, UPDATE and DELETE on the table, otherwise a banner says why. A save carries the version the row was loaded
/// at, and a stale one shows the store's own text.
/// </summary>
public partial class AlertRulesWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly ObservableCollection<AlertRuleRow> _rows = new();
    private IReadOnlyList<RegisteredServer> _servers = Array.Empty<RegisteredServer>();
    private IReadOnlyList<DarlingTag> _tags = Array.Empty<DarlingTag>();
    private bool _canWrite;

    public AlertRulesWindow(ViewerDataService dataService)
    {
        InitializeComponent();
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        RulesGrid.ItemsSource = _rows;
        SetWriteButtons(false);
        Loaded += async (_, _) =>
        {
            _canWrite = await _dataService.CanWriteCustomAlertRulesAsync();
            SetWriteButtons(_canWrite);
            await LoadRulesAsync();
        };
    }

    private void SetWriteButtons(bool canWrite)
    {
        foreach (var button in new[] { NewButton, TemplateButton, EditButton, PauseButton, DeleteButton })
        {
            button.IsEnabled = canWrite;
        }

        ReadOnlyBanner.Text = ViewerDataService.CustomAlertRulesReadOnlyMessage;
        ReadOnlyBanner.Visibility = canWrite ? Visibility.Collapsed : Visibility.Visible;
        ActionButtonsPanel.Visibility = canWrite ? Visibility.Visible : Visibility.Collapsed;
    }

    private int _rulesLoad;

    private async Task LoadRulesAsync()
    {
        var load = ++_rulesLoad;
        try
        {
            _servers = (await _dataService.GetMonitoredServersAsync()).Select(ViewerDataService.RegisteredServerOf).ToList();
            _tags = await _dataService.GetServerTagsAsync();
            var summaries = await _dataService.ListCustomAlertRulesAsync();
            var firing = await _dataService.GetCustomAlertFiringCountsAsync();
            var now = DateTime.UtcNow;
            var rows = new List<AlertRuleRow>();
            foreach (var summary in summaries)
            {
                var (scope, metric, condition) = await DefinitionTextAsync(summary.Id);
                rows.Add(AlertRuleRow.From(summary, scope, firing.TryGetValue(summary.Id, out var count) ? count : 0, now, metric, condition));
            }

            /* #13502: a reload that began later owns the list. */
            if (load != _rulesLoad)
            {
                return;
            }

            _rows.Clear();
            foreach (var row in rows)
            {
                _rows.Add(row);
            }

            NoRulesMessage.Visibility = _rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        }
        catch (Exception ex)
        {
            ShowError("Could not read alert rules", ex);
        }
    }

    private async Task<(string Scope, string Metric, string Condition)> DefinitionTextAsync(long id)
    {
        var result = await _dataService.GetCustomAlertRuleAsync(id);
        if (result is not CustomAlertRuleResult.Ok { Rule: { } rule } || AlertRuleEditorModel.Load(rule.DefinitionJson) is not { } form)
        {
            return ("", "", "");
        }

        var scope = form.Scope switch
        {
            AlertRuleScopeKind.Servers => AlertRuleEditorModel.DescribeServers(_servers, form.Servers),
            AlertRuleScopeKind.Tag => $"Tag: {_tags.FirstOrDefault(t => t.Id == form.TagId)?.Name ?? $"#{form.TagId} (not found)"}",
            _ => "All servers",
        };
        return (scope, AlertRuleEditorModel.DescribeMetric(rule.DefinitionJson), AlertRuleEditorModel.DescribeCondition(rule.DefinitionJson));
    }

    private async void NewRule_Click(object sender, RoutedEventArgs e) => await AddAsync(null);

    private void NewFromTemplate_Click(object sender, RoutedEventArgs e)
    {
        var menu = new ContextMenu { PlacementTarget = TemplateButton };
        foreach (var template in CustomAlertTemplates.All)
        {
            var item = new MenuItem { Header = template.Name, ToolTip = template.Description };
            var chosen = template;
            item.Click += async (_, _) => await AddAsync(chosen);
            menu.Items.Add(item);
        }

        menu.IsOpen = true;
    }

    private async Task AddAsync(CustomAlertTemplate? template)
    {
        var dialog = new AlertRuleEditDialog(_servers, _tags, null, template, async d => SaveRefusal(
            await _dataService.CreateCustomAlertRuleAsync(
                d.RuleName, d.Description, d.DefinitionJson, d.RuleEnabled, d.ExpiresAtUtc))) { Owner = this, TestRequest = args => _dataService.RequestAlertRuleTestAsync(args) };
        if (dialog.ShowDialog() != true)
        {
            return;
        }

        try
        {
            await LoadRulesAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not load the alert rules", ex);
        }
    }

    /// <summary>What the open edit dialog shows for a save's result, or null when it was saved (#12951).</summary>
    internal static string? SaveRefusal(CustomAlertRuleResult result) => result is CustomAlertRuleResult.Conflict { StaleVersion: true }
        ? "Someone else saved this rule first, so nothing was saved. Close this window and open the rule again."
        : ViewerDataService.CustomAlertRuleRefusal(result);

    private async void EditRule_Click(object sender, RoutedEventArgs e)
    {
        if (RulesGrid.SelectedItem is not AlertRuleRow selected)
        {
            return;
        }

        try
        {
            /* The dialog saves under the version it loads here, not the one the list showed, so a rule changed since the list was drawn is
               edited from its current text; a change landing while the dialog is open is the stale version the store refuses. */
            var loaded = await _dataService.GetCustomAlertRuleAsync(selected.Id);
            if (this.IsGone())
            {
                return;
            }

            if (loaded is not CustomAlertRuleResult.Ok { Rule: { } rule })
            {
                Report(loaded, "Could not open the alert rule");
                await LoadRulesAsync();
                return;
            }

            var dialog = new AlertRuleEditDialog(_servers, _tags, rule, save: async d => SaveRefusal(
                await _dataService.UpdateCustomAlertRuleAsync(
                    rule.Id, d.RuleName, d.Description, d.DefinitionJson, d.RuleEnabled, rule.Version, d.ExpiresAtUtc))) { Owner = this, TestRequest = args => _dataService.RequestAlertRuleTestAsync(args) };
            dialog.ShowDialog();
            /* Reloaded on Cancel too: a refused save means the list is behind the store. */
            await LoadRulesAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not update the alert rule", ex);
        }
    }

    private async void PauseResume_Click(object sender, RoutedEventArgs e)
    {
        if (RulesGrid.SelectedItem is not AlertRuleRow selected)
        {
            return;
        }

        try
        {
            var result = await _dataService.SetCustomAlertRuleEnabledAsync(selected.Id, !selected.Enabled, selected.Version);
            Report(result, "Could not change the alert rule");
            await LoadRulesAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not change the alert rule", ex);
        }
    }

    private async void DeleteRule_Click(object sender, RoutedEventArgs e)
    {
        if (RulesGrid.SelectedItem is not AlertRuleRow selected)
        {
            return;
        }

        var answer = MessageBox.Show(
            $"Delete this alert rule?\n\n{selected.Summary}\n\nAny incident it has open is closed first.",
            "Confirm Delete", MessageBoxButton.YesNo, MessageBoxImage.Question);
        if (answer != MessageBoxResult.Yes)
        {
            return;
        }

        try
        {
            var result = await _dataService.DeleteCustomAlertRuleAsync(selected.Id);
            Report(result, "Could not delete the alert rule");
            await LoadRulesAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not delete the alert rule", ex);
        }
    }

    /// <summary>Shows a refused store result's own text; false when it was refused.</summary>
    private bool Report(CustomAlertRuleResult result, string what)
    {
        var refusal = ViewerDataService.CustomAlertRuleRefusal(result);
        if (refusal is null)
        {
            return true;
        }

        MessageBox.Show($"{what}: {refusal}", "Alert Rules", MessageBoxButton.OK, MessageBoxImage.Warning);
        return false;
    }

    private void RulesGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        /* A double-click on a header, the scrollbar or the empty area is not a row (#7210). */
        if (_canWrite && DataGridRowHit.IsOnRow(e.OriginalSource))
        {
            EditRule_Click(sender, e);
        }
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();

    private void ShowError(string what, Exception ex) =>
        MessageBox.Show($"{what}: {ex.Message}", "Alert Rules", MessageBoxButton.OK, MessageBoxImage.Warning);
}
