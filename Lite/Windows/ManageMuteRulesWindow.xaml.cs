/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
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
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Windows;

public partial class ManageMuteRulesWindow : Window
{
    private readonly MuteRuleService _muteRuleService;
    private readonly Func<SharedServerNames> _sharedNames;
    private readonly ObservableCollection<MuteRuleRow> _rules = new();

    /// <param name="sharedNames">The labels of the listed servers, read again on each refresh.</param>
    public ManageMuteRulesWindow(MuteRuleService muteRuleService, Func<SharedServerNames> sharedNames)
    {
        InitializeComponent();
        _muteRuleService = muteRuleService;
        _sharedNames = sharedNames;
        RefreshList();
        RulesGrid.ItemsSource = _rules;
        _rules.CollectionChanged += (_, _) => ShowEmptyState();
        ShowEmptyState();
    }

    private MuteRule? SelectedRule => (RulesGrid.SelectedItem as MuteRuleRow)?.Rule;

    /// <summary>An empty grid says so, in place of a bare header row.</summary>
    private void ShowEmptyState() =>
        NoRulesMessage.Visibility = _rules.Count == 0 ? Visibility.Visible : Visibility.Collapsed;

    private void AddRule_Click(object sender, RoutedEventArgs e)
    {
        if (PendingRestoreNotice.Refuse("config_mute_rules", this)) return;
        var dialog = new MuteRuleDialog { Owner = this };
        dialog.Save = () => PendingRestoreNotice.MuteAddRefusalAsync(_muteRuleService, dialog.Rule);
        if (dialog.ShowDialog() == true) _rules.Add(new MuteRuleRow(dialog.Rule, _sharedNames()));
    }

    private void EditRule_Click(object sender, RoutedEventArgs e)
    {
        if (PendingRestoreNotice.Refuse("config_mute_rules", this)) return;
        if (SelectedRule is not { } selected) return;
        var opened = selected.Clone();
        var dialog = new MuteRuleDialog(selected, _sharedNames()) { Owner = this };
        dialog.Save = () => PendingRestoreNotice.MuteEditRefusalAsync(_muteRuleService, dialog.Rule, opened);
        dialog.ShowDialog();
        /* After a refused save too: the list still holds the rule as it was, and a second try on it would be refused again. */
        RefreshList();
        RulesGrid.SelectedItem = _rules.FirstOrDefault(r => r.Rule.Id == selected.Id);
    }

    private async void ToggleRule_Click(object sender, RoutedEventArgs e)
    {
        if (PendingRestoreNotice.Refuse("config_mute_rules", this)) return;
        if (SelectedRule is not { } selected) return;
        var saved = await _muteRuleService.SetRuleEnabledAsync(selected.Id, !selected.Enabled);
        if (!saved) PendingRestoreNotice.SaveFailed(this);
        RefreshList();
        RulesGrid.SelectedItem = _rules.FirstOrDefault(r => r.Rule.Id == selected.Id);
        RulesGrid.Focus();
    }

    private async void DeleteRule_Click(object sender, RoutedEventArgs e)
    {
        if (PendingRestoreNotice.Refuse("config_mute_rules", this)) return;
        if (RulesGrid.SelectedItem is not MuteRuleRow row) return;
        var selected = row.Rule;
        var index = RulesGrid.SelectedIndex;
        var result = MessageBox.Show(
            $"Delete this mute rule?\n\n{row.Summary}",
            "Confirm Delete",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result == MessageBoxResult.Yes)
        {
            /* A reset can start while the dialog is open; re-check so the message shows now. The service no longer caches an edit its store refused. */
            if (PendingRestoreNotice.Refuse("config_mute_rules", this)) return;
            var saved = await _muteRuleService.RemoveRuleAsync(selected.Id);
            if (!saved)
            {
                PendingRestoreNotice.SaveFailed(this);
                return;
            }
            _rules.Remove(row);
            if (_rules.Count > 0)
                RulesGrid.SelectedIndex = Math.Min(index, _rules.Count - 1);
            RulesGrid.Focus();
        }
    }

    private async void PurgeExpired_Click(object sender, RoutedEventArgs e)
    {
        int removed = await _muteRuleService.PurgeExpiredRulesAsync();
        if (removed > 0)
        {
            RefreshList();
            MessageBox.Show($"Removed {CountText.Plural(removed, "expired rule")}.", "Purge Complete",
                MessageBoxButton.OK, MessageBoxImage.Information);
        }
        else
        {
            MessageBox.Show("No expired rules to remove.", "Purge Complete",
                MessageBoxButton.OK, MessageBoxImage.Information);
        }
    }

    /* The button says what it will do to the selected rule (#12805). The access key avoids Edit's and Purge's. */
    private void RulesGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        var verb = SelectedRule?.ToggleVerb ?? "Pause";
        ToggleButton.Content = verb.Insert(verb == "Pause" ? 2 : 1, "_");
    }

    private void RulesGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        // A double-click on a column header, the scrollbar or the empty area is not a row (#7210).
        if (DataGridRowHit.IsOnRow(e.OriginalSource))
        {
            EditRule_Click(sender, e);
        }
    }

    private void RefreshList()
    {
        var names = _sharedNames();
        _rules.Clear();
        foreach (var rule in _muteRuleService.GetRules())
            _rules.Add(new MuteRuleRow(rule, names));
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}

/// <summary>One row of the Manage Mute Rules list: what the grid shows of <see cref="Rule"/>, which is the rule that is edited and saved.</summary>
public sealed class MuteRuleRow(MuteRule rule, SharedServerNames names)
{
    public MuteRule Rule { get; } = rule;

    /// <summary>The rule's server, with its address when another server has that name too. A rule without a server id covers every server
    /// of that name, so it shows the name alone.</summary>
    public string? ServerName { get; } = rule.ServerName is { } name ? names.CurrentLabelOf(rule.ServerId, name) : null;

    public string StatusDisplay => Rule.StatusDisplay;

    public string? MetricName => Rule.MetricName;

    public string Summary => Rule.SummaryNaming(ServerName);

    public string? Reason => Rule.Reason;

    public string ExpiresDisplay => Rule.ExpiresDisplay;

    public DateTime? ExpiresAtUtc => Rule.ExpiresAtUtc;

    public string CreatedDisplay => Rule.CreatedDisplay;

    public DateTime CreatedAtUtc => Rule.CreatedAtUtc;
}
