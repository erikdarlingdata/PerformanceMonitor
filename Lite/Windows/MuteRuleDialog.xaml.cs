/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

public partial class MuteRuleDialog : Window
{
    public MuteRule Rule { get; private set; }

    /// <summary>The store write, run while the dialog is open (#12961): null when it saved, else the text to show. Unset, Save only closes.</summary>
    internal Func<Task<string?>>? Save { get; set; }

    private readonly DialogSave _saver;

    private readonly CustomTimeEntry _customExpiry;

    /// <summary>The rule being edited, as stored: a pattern it already holds stays savable (#12952).</summary>
    private readonly MuteRule? _stored;

    private readonly SharedServerNames _listed;

    /// <summary>The alert the dialog opened from, or null.</summary>
    private readonly AlertMuteContext? _alert;

    /// <param name="listed">The listed servers' names of today, for an edit of a rule that holds a server's id.</param>
    public MuteRuleDialog(MuteRule? existingRule = null, SharedServerNames? listed = null)
    {
        InitializeComponent();
        _listed = listed ?? SharedServerNames.None;
        _saver = new DialogSave(this, SaveButton, StatusText);
        _customExpiry = new CustomTimeEntry(ExpirationCombo, ExpirationCustom, ExpirationCustomPanel, ExpirationCustomHint, ExpirationCustomBox,
            index => ExpiryFromSelection(index, _keptExpiry, DateTime.UtcNow) ?? _keptExpiry);
        AppendCensusMetrics();

        if (existingRule != null)
        {
            Title = "Edit Mute Rule";
            HeaderText.Text = "Edit Mute Rule";
            _stored = existingRule;
            Rule = existingRule.Clone();
            PopulateFromRule(Rule);
        }
        else
        {
            Rule = new MuteRule();
            ApplyDefaultExpiration();
        }
    }

    /// <summary>
    /// Creates a dialog pre-populated for muting from an alert context.
    /// </summary>
    public MuteRuleDialog(AlertMuteContext context) : this()
    {
        _alert = context;
        if (!string.IsNullOrEmpty(context.ServerName))
            ServerNameBox.Text = context.ServerName;
        if (!string.IsNullOrEmpty(context.MetricName))
            SelectMetric(context.MetricName);
        else
            /* #8350: an alert with no metric name cannot be muted by type. Say so, instead of leaving "(any)" to read as a choice. */
            MetricScopeNote.Visibility = Visibility.Visible;
        if (MuteRulePatternFields.AllowsDatabase(context.MetricName) && !string.IsNullOrEmpty(context.DatabaseName))
            DatabasePatternBox.Text = context.DatabaseName;
        var seededQueryText = context.SeedQueryTextPattern(PerformanceMonitor.Common.SensitiveStatements.Text);
        if (MuteRulePatternFields.AllowsQueryText(context.MetricName) && seededQueryText is not null)
            QueryTextPatternBox.Text = seededQueryText;
        if (MuteRulePatternFields.AllowsWaitType(context.MetricName) && context.SeedWaitTypePattern(seededQueryText) is { } seededWaitType)
            WaitTypePatternBox.Text = seededWaitType;
        if (MuteRulePatternFields.AllowsJobName(context.MetricName) && !string.IsNullOrEmpty(context.JobName))
            JobNamePatternBox.Text = context.JobName;
        if (MuteRulePatternFields.AllowsClientApp(context.MetricName) && !string.IsNullOrEmpty(context.ClientAppName))
            ClientAppPatternBox.Text = context.ClientAppName;
    }

    /// <summary>
    /// Appends every alert type Lite judges mute rules for (<see cref="MuteRuleMetricList.For"/>, no PostgreSQL names) after
    /// the entries the markup lists, so any of those types can be muted by type alone.
    /// </summary>
    private void AppendCensusMetrics()
    {
        SortMetricItems();
        foreach (var metric in MuteRuleMetricList.For(new[] { AlertFamily.Performance, AlertFamily.AgentJobs }, sqlServerOnly: true))
        {
            if (IndexOfMetric(metric) < 0)
                InsertMetricSorted(new ComboBoxItem { Content = metric });
        }
    }

    /// <summary>
    /// Inserts <paramref name="item"/> before the first entry after index 0 that sorts after it, ignoring case (#10326),
    /// and returns where it landed.
    /// </summary>
    private int InsertMetricSorted(ComboBoxItem item)
    {
        var name = item.Content?.ToString() ?? "";
        var at = MetricCombo.Items.Count;
        for (int i = 1; i < MetricCombo.Items.Count; i++)
        {
            var other = (MetricCombo.Items[i] as ComboBoxItem)?.Content?.ToString() ?? "";
            if (StringComparer.OrdinalIgnoreCase.Compare(other, name) > 0)
            {
                at = i;
                break;
            }
        }

        MetricCombo.Items.Insert(at, item);
        return at;
    }

    /// <summary>#10326: puts the entries the markup lists in order, leaving "(any)" first.</summary>
    private void SortMetricItems()
    {
        var listed = MetricCombo.Items.Cast<ComboBoxItem>().Skip(1).ToList();
        for (int i = MetricCombo.Items.Count - 1; i >= 1; i--)
            MetricCombo.Items.RemoveAt(i);
        foreach (var item in listed)
            InsertMetricSorted(item);
    }

    private int IndexOfMetric(string metricName)
    {
        for (int i = 0; i < MetricCombo.Items.Count; i++)
        {
            if (MetricCombo.Items[i] is ComboBoxItem item &&
                string.Equals(item.Content?.ToString(), metricName, StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }

        return -1;
    }

    private void PopulateFromRule(MuteRule rule)
    {
        ReasonBox.Text = rule.Reason ?? "";
        ServerNameBox.Text = rule.ServerName ?? "";
        DatabasePatternBox.Text = rule.DatabasePattern ?? "";
        QueryTextPatternBox.Text = rule.QueryTextPattern ?? "";
        WaitTypePatternBox.Text = rule.WaitTypePattern ?? "";
        JobNamePatternBox.Text = rule.JobNamePattern ?? "";
        ClientAppPatternBox.Text = rule.ClientAppPattern ?? "";

        if (!string.IsNullOrEmpty(rule.MetricName))
            SelectMetric(rule.MetricName);

        /* #7173: a rule that already expires keeps that moment unless the operator picks another: the first entry stands for the
           stored expiry, so an edit that never touches the combo cannot stretch a window or bring an expired rule back to life. */
        if (rule.ExpiresAtUtc is { } storedExpiry)
        {
            _keptExpiry = storedExpiry;
            ExpirationCombo.Items.Insert(0, new ComboBoxItem { Content = KeepExpiryLabel(storedExpiry, DateTime.UtcNow) });
            ExpirationCombo.SelectedIndex = 0;
        }
        else
        {
            ExpirationCombo.SelectedIndex = 3;
        }
    }

    private DateTime? _keptExpiry;

    /// <summary>The expiry the Expires After combo stands for (#7173). When the rule being edited already expires, entry 0 is "Keep"
    /// and the entries after it are the four presets; otherwise the entries are the four presets alone.</summary>
    internal static DateTime? ExpiryFromSelection(int selectedIndex, DateTime? keptExpiry, DateTime nowUtc)
    {
        if (keptExpiry.HasValue)
        {
            if (selectedIndex == 0)
                return keptExpiry;
            selectedIndex--;
        }
        return selectedIndex switch
        {
            0 => nowUtc.AddHours(1),
            1 => nowUtc.AddHours(24),
            2 => nowUtc.AddDays(7),
            3 => null,
            _ => throw new ArgumentOutOfRangeException(nameof(selectedIndex), "Only a preset has a fixed expiry.") /* "Custom" is not "Never" (#12805) */
        };
    }

    /// <summary>The text of the "Keep" entry: the stored expiry in local time, marked when it has already passed.</summary>
    internal static string KeepExpiryLabel(DateTime expiresAtUtc, DateTime nowUtc) =>
        expiresAtUtc <= nowUtc
            ? $"Keep: {expiresAtUtc.ToLocalTime():g} (expired)"
            : $"Keep: {expiresAtUtc.ToLocalTime():g}";


    /// <summary>
    /// Selects <paramref name="metricName"/>, adding it first when nothing names it: an analysis finding's or custom rule's
    /// metric is minted per finding or rule, and the engines judge mute rules against that exact name (#8350).
    /// </summary>
    private void SelectMetric(string metricName)
    {
        var index = IndexOfMetric(metricName);
        if (index < 0)
            index = InsertMetricSorted(new ComboBoxItem { Content = metricName }); /* #10326: at its sorted place */
        MetricCombo.SelectedIndex = index;
    }

    private static bool SameName(string? typed, string? name) => string.Equals(typed, name?.Trim(), StringComparison.OrdinalIgnoreCase);

    private void Save_Click(object sender, RoutedEventArgs e)
    {
        _saver.ClearRefusal();
        Rule.Reason = string.IsNullOrWhiteSpace(ReasonBox.Text) ? null : ReasonBox.Text.Trim();
        Rule.ServerName = string.IsNullOrWhiteSpace(ServerNameBox.Text) ? null : ServerNameBox.Text.Trim();
        /* The server id of the alert or the stored rule stays while the name is the one it opened with, or the server's name of today. */
        var openedName = _alert is null ? _stored?.ServerName : _alert.ServerName;
        var openedId = _alert is null ? _stored?.ServerId : _alert.ServerId;
        var nameToday = _listed.CurrentNameOf(openedId)?.Trim();
        if (nameToday is not null && !SameName(Rule.ServerName, nameToday) && SameName(Rule.ServerName, _listed.CurrentLabelOf(openedId, nameToday)))
        {
            /* The list's label ends in the server's address, which is not part of its name. */
            Rule.ServerName = nameToday;
        }

        Rule.ServerId = SameName(Rule.ServerName, openedName) || (nameToday is not null && SameName(Rule.ServerName, nameToday)) ? openedId : null;

        Rule.DatabasePattern = !string.IsNullOrWhiteSpace(DatabasePatternBox.Text)
            ? DatabasePatternBox.Text.Trim() : null;
        Rule.QueryTextPattern = !string.IsNullOrWhiteSpace(QueryTextPatternBox.Text)
            ? QueryTextPatternBox.Text.Trim() : null;
        Rule.WaitTypePattern = !string.IsNullOrWhiteSpace(WaitTypePatternBox.Text)
            ? WaitTypePatternBox.Text.Trim() : null;
        Rule.JobNamePattern = !string.IsNullOrWhiteSpace(JobNamePatternBox.Text)
            ? JobNamePatternBox.Text.Trim() : null;
        Rule.ClientAppPattern = !string.IsNullOrWhiteSpace(ClientAppPatternBox.Text)
            ? ClientAppPatternBox.Text.Trim() : null;

        if (MetricCombo.SelectedIndex > 0 && MetricCombo.SelectedItem is ComboBoxItem selected)
            Rule.MetricName = selected.Content?.ToString();
        else
            Rule.MetricName = null;

        if (MuteRulePatternFields.Unusable(Rule, _stored) is { } unusable)
        {
            MessageBox.Show(MuteRulePatternFields.DialogRefusal(unusable, Rule.MetricName), "Mute Rule", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        var nowUtc = DateTime.UtcNow;
        if (_customExpiry.IsChosen)
        {
            var (expiry, problem) = _customExpiry.Resolve("Expires After");
            problem ??= CustomTimeEntry.PastRefusal(expiry, "Expires After", nowUtc);
            if (problem is not null)
            {
                _saver.Refuse(problem);
                return;
            }

            Rule.ExpiresAtUtc = expiry;
        }
        else
        {
            Rule.ExpiresAtUtc = ExpiryFromSelection(ExpirationCombo.SelectedIndex, _keptExpiry, nowUtc);
        }

        if (Rule.ServerName == null && Rule.MetricName == null && Rule.DatabasePattern == null
            && Rule.QueryTextPattern == null && Rule.WaitTypePattern == null && Rule.JobNamePattern == null
            && Rule.ClientAppPattern == null)
        {
            var result = MessageBox.Show(
                "This rule has no filters and will mute ALL alerts. Are you sure?",
                "Mute All Alerts", MessageBoxButton.YesNo, MessageBoxImage.Warning);
            if (result != MessageBoxResult.Yes) return;
        }

        _saver.Run(Save);
    }

    private void Cancel_Click(object sender, RoutedEventArgs e)
    {
        DialogResult = false;
    }

    private void MetricCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (DatabasePatternBox == null) return;

        var metric = (MetricCombo.SelectedItem as ComboBoxItem)?.Content?.ToString();

        /* A box that holds text stays on screen (#12952): a hidden one would be saved without the person seeing it. */
        bool showDatabase = MuteRulePatternFields.AllowsDatabase(metric) || !string.IsNullOrWhiteSpace(DatabasePatternBox.Text);
        bool showWaitType = MuteRulePatternFields.AllowsWaitType(metric) || !string.IsNullOrWhiteSpace(WaitTypePatternBox.Text);
        bool showQueryText = MuteRulePatternFields.AllowsQueryText(metric) || !string.IsNullOrWhiteSpace(QueryTextPatternBox.Text);
        bool showJobName = MuteRulePatternFields.AllowsJobName(metric) || !string.IsNullOrWhiteSpace(JobNamePatternBox.Text);
        bool showClientApp = MuteRulePatternFields.AllowsClientApp(metric) || !string.IsNullOrWhiteSpace(ClientAppPatternBox.Text);

        DatabaseLabel.Visibility = DatabasePatternBox.Visibility = showDatabase ? Visibility.Visible : Visibility.Collapsed;
        WaitTypeLabel.Visibility = WaitTypePatternBox.Visibility = showWaitType ? Visibility.Visible : Visibility.Collapsed;
        QueryTextLabel.Visibility = QueryTextPatternBox.Visibility = showQueryText ? Visibility.Visible : Visibility.Collapsed;
        JobNameLabel.Visibility = JobNamePatternBox.Visibility = showJobName ? Visibility.Visible : Visibility.Collapsed;
        ClientAppLabel.Visibility = ClientAppPatternBox.Visibility = showClientApp ? Visibility.Visible : Visibility.Collapsed;

        /* A box whose row partner is hidden takes the whole row: the two columns are for two boxes side by side, and a box left alone
           in one of them is half the dialog wide and cuts the value it opened with. */
        PlaceRow(DatabaseLabel, DatabasePatternBox, WaitTypeLabel, WaitTypePatternBox, showDatabase && showWaitType);
        PlaceRow(QueryTextLabel, QueryTextPatternBox, JobNameLabel, JobNamePatternBox, showQueryText && showJobName);

        PatternFieldsGrid.Visibility = (showDatabase || showWaitType || showQueryText || showJobName || showClientApp)
            ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>Lays a row's two boxes out side by side when <paramref name="both"/> show; otherwise the one that shows spans the row from its left edge.</summary>
    private static void PlaceRow(UIElement leftLabel, UIElement leftBox, UIElement rightLabel, UIElement rightBox, bool both)
    {
        foreach (var element in new[] { leftLabel, leftBox, rightLabel, rightBox })
        {
            Grid.SetColumn(element, both && (element == rightLabel || element == rightBox) ? 2 : 0);
            Grid.SetColumnSpan(element, both ? 1 : 3);
        }
    }

    private void ApplyDefaultExpiration()
    {
        ExpirationCombo.SelectedIndex = App.MuteRuleDefaultExpiration switch
        {
            "1 hour" => 0,
            "24 hours" => 1,
            "7 days" => 2,
            _ => 3
        };
    }
}
