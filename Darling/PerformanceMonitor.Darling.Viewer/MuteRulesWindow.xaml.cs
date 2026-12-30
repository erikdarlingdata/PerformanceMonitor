/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.ObjectModel;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer port of Lite's <c>ManageMuteRulesWindow</c>: Add/Edit/Pause/Delete/Purge-Expired over the mute rules.
/// Unlike Lite, which uses its in-memory <c>MuteRuleService</c> cache, writes go straight to Postgres through
/// <see cref="ViewerDataService"/> and the service re-reads them on its next mute-rule load. The list reloads from the
/// store after each write.
/// </summary>
public partial class MuteRulesWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly ObservableCollection<MuteRuleViewRow> _rules = new();

    public MuteRulesWindow(ViewerDataService dataService)
    {
        InitializeComponent();
        Closed += (_, _) =>
        {
            _closed = true;
            _rulesLoad++;
        };
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        /* V8 security hardening: a read-only connection views rules but can't Add/Edit/Toggle/Delete/
           Purge them — replace the action buttons with an explaining banner. The reactive 42501 catch
           in the write paths is the backstop if grants change under the open window. */
        if (dataService.IsReadOnly)
        {
            ActionButtonsPanel.Visibility = Visibility.Collapsed;
            ReadOnlyBanner.Text = "Read-only connection: mute rules can be viewed but not changed here. " + ViewerReadOnlyException.HowToConnectAsAdmin;
            ReadOnlyBanner.Visibility = Visibility.Visible;
        }

        RulesGrid.ItemsSource = _rules;
        Loaded += async (_, _) => await LoadRulesAsync();
    }

    private MuteRule? SelectedRule => (RulesGrid.SelectedItem as MuteRuleViewRow)?.Rule;

    private int _rulesLoad;
    private bool _closed;

    private async System.Threading.Tasks.Task LoadRulesAsync()
    {
        /* #13606: a closed window has nowhere to show an answer or a failure. */
        if (_closed)
        {
            return;
        }

        var load = ++_rulesLoad;
        try
        {
            var rules = await _dataService.GetMuteRulesAsync();
            /* #13606: a reload that began later owns the list. */
            if (load != _rulesLoad)
            {
                return;
            }

            var picked = SelectedRule?.Id;
            _rules.Clear();
            foreach (var rule in rules)
            {
                _rules.Add(new MuteRuleViewRow(rule, _dataService.SharedNames));
            }

            /* The rule picked now stays picked, so Pause offers the way back and Delete keeps its rule. */
            RulesGrid.SelectedItem = picked is null ? null : _rules.FirstOrDefault(r => r.Rule.Id == picked);

            NoRulesMessage.Visibility = _rules.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        }
        catch (Exception ex)
        {
            if (load == _rulesLoad)
            {
                ShowError("Could not read mute rules", ex);
            }
        }
    }

    private async void AddRule_Click(object sender, RoutedEventArgs e)
    {
        var recurrence = await _dataService.SupportsMuteRecurrenceAsync();
        if (this.IsGone())
        {
            return;
        }

        var dialog = new MuteRuleEditDialog((MuteRule?)null, recurrence) { Owner = this };
        dialog.Save = async () =>
            await _dataService.InsertMuteRuleUnlessDuplicateAsync(dialog.Rule) is null ? null : MuteRuleDuplicates.Notice;
        if (dialog.ShowDialog() == true)
        {
            await LoadRulesAsync();
        }
    }

    private async void EditRule_Click(object sender, RoutedEventArgs e)
    {
        if (SelectedRule is not { } selected)
        {
            return;
        }

        var recurrence = await _dataService.SupportsMuteRecurrenceAsync();
        if (this.IsGone())
        {
            return;
        }

        var dialog = new MuteRuleEditDialog(selected, recurrence) { Owner = this };
        dialog.Save = async () =>
        {
            await _dataService.UpdateMuteRuleAsync(dialog.Rule);
            return null;
        };
        if (dialog.ShowDialog() == true)
        {
            await LoadRulesAsync();
        }
    }

    private async void ToggleRule_Click(object sender, RoutedEventArgs e)
    {
        if (SelectedRule is not { } selected)
        {
            return;
        }

        try
        {
            await _dataService.SetMuteRuleEnabledAsync(selected.Id, !selected.Enabled);
            await LoadRulesAsync();
            RulesGrid.Focus();
        }
        catch (Exception ex)
        {
            ShowError("Could not toggle the mute rule", ex);
        }
    }

    private async void DeleteRule_Click(object sender, RoutedEventArgs e)
    {
        if (RulesGrid.SelectedItem is not MuteRuleViewRow selected)
        {
            return;
        }

        var result = MessageBox.Show(
            $"Delete this mute rule?\n\n{selected.Summary}",
            "Confirm Delete", MessageBoxButton.YesNo, MessageBoxImage.Question);
        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        try
        {
            await _dataService.DeleteMuteRuleAsync(selected.Rule.Id);
            await LoadRulesAsync();
        }
        catch (Exception ex)
        {
            ShowError("Could not delete the mute rule", ex);
        }
    }

    private async void PurgeExpired_Click(object sender, RoutedEventArgs e)
    {
        try
        {
            var removed = await _dataService.PurgeExpiredMuteRulesAsync();
            if (removed > 0)
            {
                await LoadRulesAsync();
            }

            MessageBox.Show(
                removed > 0 ? $"Removed {CountText.Plural(removed, "expired rule")}." : "No expired rules to remove.",
                "Purge Complete", MessageBoxButton.OK, MessageBoxImage.Information);
        }
        catch (Exception ex)
        {
            ShowError("Could not purge expired mute rules", ex);
        }
    }

    /* The button says what it will do to the selected rule (#12805). The access key avoids Edit's and Purge's. */
    private void RulesGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        var verb = SelectedRule?.ToggleVerb ?? "Pause";
        ToggleButton.Content = verb.Insert(verb == "Pause" ? 2 : 1, "_");
    }

    /* A double-click on a column header, the scrollbar or the empty area is not a row (#7210). */
    private void RulesGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource))
        {
            EditRule_Click(sender, e);
        }
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();

    private void ShowError(string what, Exception ex) =>
        MessageBox.Show($"{what}: {ex.Message}", "Mute Rules", MessageBoxButton.OK, MessageBoxImage.Warning);
}

/// <summary>One row of the Manage Mute Rules list: what the grid shows of <see cref="Rule"/>, which is the rule that is edited and saved.</summary>
public sealed class MuteRuleViewRow
{
    public MuteRuleViewRow(MuteRule rule, SharedServerNames names)
    {
        ArgumentNullException.ThrowIfNull(rule);
        ArgumentNullException.ThrowIfNull(names);
        Rule = rule;
        ServerName = rule.ServerName is { } name ? names.LabelOf(rule.ServerId, name) : null;
    }

    public MuteRule Rule { get; }

    /// <summary>The rule's server, with its address when another server has that name too (#14157). A rule without a server id covers
    /// every server of that name, so it shows the name alone.</summary>
    public string? ServerName { get; }

    public string StatusDisplay => Rule.StatusDisplay;

    public string? MetricName => Rule.MetricName;

    public string Summary => Rule.SummaryNaming(ServerName);

    public string? Reason => Rule.Reason;

    public string ActionDisplay => Rule.ActionDisplay;

    public string StartsDisplay => Rule.StartsDisplay;

    public DateTime? StartsAtUtc => Rule.StartsAtUtc;

    public string ExpiresDisplay => Rule.ExpiresDisplay;

    public DateTime? ExpiresAtUtc => Rule.ExpiresAtUtc;

    public string CreatedDisplay => Rule.CreatedDisplay;

    public DateTime CreatedAtUtc => Rule.CreatedAtUtc;
}

/// <summary>The Schedule column of the Manage Mute Rules list (#7040): the rule's repeating window, with a note when it is open now.
/// A one-off rule shows nothing.</summary>
public sealed class MuteScheduleConverter : System.Windows.Data.IValueConverter
{
    internal static string Display(MuteRule rule, DateTime nowUtc)
    {
        var text = rule.ScheduleText;
        if (text is null)
        {
            return "";
        }

        return rule.IsInWindowAt(nowUtc) ? text + " (in window now)" : text;
    }

    public object Convert(object? value, Type targetType, object? parameter, System.Globalization.CultureInfo culture) =>
        value is MuteRule rule ? Display(rule, DateTime.UtcNow) : "";

    public object ConvertBack(object? value, Type targetType, object? parameter, System.Globalization.CultureInfo culture) =>
        throw new NotSupportedException();
}
