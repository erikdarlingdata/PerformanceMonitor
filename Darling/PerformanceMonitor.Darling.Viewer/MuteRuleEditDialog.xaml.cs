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
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Add/Edit mute-rule editor, the viewer port of Lite's <c>MuteRuleDialog</c>. On Save it composes the edited
/// <see cref="MuteRule"/> and <see cref="Save"/> persists it. New rules default to <see cref="DefaultExpiration"/>.
/// </summary>
public partial class MuteRuleEditDialog : Window
{
    /// <summary>
    /// The default expiration for NEW rules ("1 hour" / "24 hours" / "7 days" / "Never"), seeded from
    /// <see cref="ViewerAppSettings.MuteRuleDefaultExpiration"/> by <see cref="MainWindow"/>. Static because the viewer
    /// loads its app settings per window.
    /// </summary>
    public static string DefaultExpiration { get; set; } = "24 hours";

    public MuteRule Rule { get; private set; }

    /// <summary>The store write, run while the dialog is open (#12961): null when it saved, else the text to show. Unset, Save only closes.</summary>
    internal Func<Task<string?>>? Save { get; set; }

    private readonly DialogSave _saver;

    private readonly CustomTimeEntry _customExpiry;
    private readonly CustomTimeEntry _customStart;

    /// <summary>The schedule fields, Monday first, one box per day. Each box's tag is its <see cref="DayOfWeek"/>.</summary>
    private readonly List<CheckBox> _dayBoxes = new();

    /// <summary>Whether the store keeps a recurring schedule (V231, #7040). False hides the fields, and the rule is saved with none.</summary>
    private readonly bool _scheduleSupported;

    /// <summary>The rule being edited, as stored: a pattern it already holds stays savable (#12952).</summary>
    private readonly MuteRule? _stored;

    public MuteRuleEditDialog(MuteRule? existingRule = null, bool scheduleSupported = true)
    {
        InitializeComponent();
        _saver = new DialogSave(this, SaveButton, StatusText);
        _customExpiry = new CustomTimeEntry(ExpirationCombo, ExpirationCustom, ExpirationCustomPanel, ExpirationCustomHint, ExpirationCustomBox,
            index => ExpiryFromSelection(index, _keptExpiry, DateTime.UtcNow) ?? _keptExpiry);
        _customStart = new CustomTimeEntry(StartCombo, StartCustom, StartCustomPanel, StartCustomHint, StartCustomBox,
            index => StartFromSelection(index, _keptStart, DateTime.UtcNow) ?? DateTime.UtcNow);
        /* The form scrolls above its pinned buttons when it is taller than the work area of the monitor it is on (#8804). */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        SizeChanged += (_, _) => WindowWorkArea.Clamp(this);
        AppendCensusMetrics();
        _scheduleSupported = scheduleSupported;
        BuildScheduleSection();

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
            _defaultExpiry = ExpirationCombo.SelectedIndex;
        }

        ExpirationCombo.SelectionChanged += (_, _) =>
        {
            if (!_followingSchedule) _defaultExpiry = null;
        };
    }

    /// <summary>Selects the operator's default-expiration preference for a new rule; unknown values fall back to
    /// "Never (permanent)" (SelectedIndex 3), matching Lite's / the Dashboard's switch.</summary>
    private void ApplyDefaultExpiration()
    {
        ExpirationCombo.SelectedIndex = DefaultExpiration switch
        {
            "1 hour" => 0,
            "24 hours" => 1,
            "7 days" => 2,
            _ => NeverIndex
        };
    }

    /// <summary>The "Never (permanent)" entry of a new rule's Expires After combo.</summary>
    private const int NeverIndex = 3;

    /// <summary>The entry a new rule's expiry started on, or null once the person picks one and for an edited rule.</summary>
    private int? _defaultExpiry;

    private bool _followingSchedule;

    /// <summary>#13395: a repeating rule has no default expiry, since it could pass before the first window opens. A picked one stays.</summary>
    private void FollowSchedule()
    {
        if (_defaultExpiry is not { } preset) return;
        var repeats = _dayBoxes.Any(b => b.IsChecked == true)
            || !string.IsNullOrWhiteSpace(RecurStartBox.Text) || !string.IsNullOrWhiteSpace(RecurEndBox.Text);
        _followingSchedule = true;
        ExpirationCombo.SelectedIndex = repeats ? NeverIndex : preset;
        _followingSchedule = false;
    }

    /// <summary>Creates a dialog pre-populated for muting from an alert context (Lite parity).</summary>
    public MuteRuleEditDialog(AlertMuteContext context, bool scheduleSupported = true) : this((MuteRule?)null, scheduleSupported)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        if (!string.IsNullOrEmpty(context.ServerName))
            ServerNameBox.Text = context.ServerName;
        if (!string.IsNullOrEmpty(context.MetricName))
            SelectMetric(context.MetricName);
        else
            /* #8350: an alert with no metric name cannot be muted by type. Say so, instead of leaving "(any)" to read as a choice. */
            MetricScopeNote.Visibility = Visibility.Visible;
        if (MuteRulePatternFields.AllowsDatabase(context.MetricName) && !string.IsNullOrEmpty(context.DatabaseName))
            DatabasePatternBox.Text = context.DatabaseName;
        if (MuteRulePatternFields.AllowsQueryText(context.MetricName) && context.SeedQueryTextPattern(PerformanceMonitor.Common.SensitiveStatements.Text) is { } seededQueryText)
            QueryTextPatternBox.Text = seededQueryText;
        if (MuteRulePatternFields.AllowsWaitType(context.MetricName) && !string.IsNullOrEmpty(context.WaitType))
            WaitTypePatternBox.Text = context.WaitType;
        if (MuteRulePatternFields.AllowsJobName(context.MetricName) && !string.IsNullOrEmpty(context.JobName))
            JobNamePatternBox.Text = context.JobName;
        if (MuteRulePatternFields.AllowsClientApp(context.MetricName) && !string.IsNullOrEmpty(context.ClientAppName))
            ClientAppPatternBox.Text = context.ClientAppName;
    }

    private static readonly DayOfWeek[] DisplayDays =
        [DayOfWeek.Monday, DayOfWeek.Tuesday, DayOfWeek.Wednesday, DayOfWeek.Thursday, DayOfWeek.Friday, DayOfWeek.Saturday, DayOfWeek.Sunday];

    private void BuildScheduleSection()
    {
        if (!_scheduleSupported)
        {
            ScheduleSection.Visibility = Visibility.Collapsed;
            return;
        }

        foreach (var day in DisplayDays)
        {
            var box = new CheckBox
            {
                Content = MuteRecurrence.DayNames(MuteRecurrence.Bit(day))[0],
                Tag = day,
                Margin = new Thickness(0, 0, 12, 0),
            };
            box.Checked += (_, _) => FollowSchedule();
            box.Unchecked += (_, _) => FollowSchedule();
            _dayBoxes.Add(box);
            DaysPanel.Children.Add(box);
        }

        RecurStartBox.TextChanged += (_, _) => FollowSchedule();
        RecurEndBox.TextChanged += (_, _) => FollowSchedule();

        /* The zone starts as this computer's, as an IANA id, the same default the service gives a schedule with no zone. */
        RecurZoneBox.Text = MuteRecurrence.HostZoneIana();
    }

    private void PopulateSchedule(MuteRule rule)
    {
        ActionBox.SelectedIndex = rule.IsDigestAction ? 1 : 0;

        if (!_scheduleSupported || !rule.RecurStartTime.HasValue || !rule.RecurEndTime.HasValue)
        {
            return;
        }

        RecurStartBox.Text = MuteRecurrence.FormatTime(rule.RecurStartTime.Value);
        RecurEndBox.Text = MuteRecurrence.FormatTime(rule.RecurEndTime.Value);
        if (!string.IsNullOrEmpty(rule.RecurTimeZone))
        {
            RecurZoneBox.Text = rule.RecurTimeZone;
        }

        /* A null mask is every day, which the form says as no day ticked. */
        if (rule.RecurDays.HasValue)
        {
            foreach (var box in _dayBoxes)
            {
                box.IsChecked = MuteRecurrence.IncludesDay(rule.RecurDays, (DayOfWeek)box.Tag);
            }
        }
    }

    /// <summary>
    /// Reads the schedule fields into <paramref name="rule"/> and runs the shared check. Returns the refusal to show, or null when the
    /// fields are valid. Blank times with no day ticked is a one-off rule, so the zone the box starts with never makes one look scheduled.
    /// </summary>
    internal static string? ApplySchedule(MuteRule rule, IEnumerable<DayOfWeek> checkedDays, string? startText, string? endText, string? zoneText)
    {
        var mask = 0;
        foreach (var day in checkedDays)
        {
            mask |= MuteRecurrence.Bit(day);
        }

        var hasStart = !string.IsNullOrWhiteSpace(startText);
        var hasEnd = !string.IsNullOrWhiteSpace(endText);
        TimeOnly start = default, end = default;
        if (hasStart && !MuteRecurrence.TryParseTime(startText, out start))
        {
            return "Enter the start time as HH:mm, for example 22:00.";
        }

        if (hasEnd && !MuteRecurrence.TryParseTime(endText, out end))
        {
            return "Enter the end time as HH:mm, for example 02:00.";
        }

        rule.RecurStartTime = hasStart ? start : null;
        rule.RecurEndTime = hasEnd ? end : null;
        /* No day ticked is every day. Days ticked with no times reach the check below, which refuses them. */
        rule.RecurDays = mask == 0 ? null : mask;
        /* A one-off rule has no zone, even though the box starts with the computer's. */
        rule.RecurTimeZone = (hasStart || hasEnd) && !string.IsNullOrWhiteSpace(zoneText) ? zoneText.Trim() : null;

        return rule.TryNormalizeRecurrence(out var error) ? null : error;
    }

    private void PopulateFromRule(MuteRule rule)
    {
        PopulateSchedule(rule);
        ReasonBox.Text = rule.Reason ?? "";
        ServerNameBox.Text = rule.ServerName ?? "";
        ExternalSourceBox.Text = rule.ExternalSource ?? "";
        DatabasePatternBox.Text = rule.DatabasePattern ?? "";
        QueryTextPatternBox.Text = rule.QueryTextPattern ?? "";
        WaitTypePatternBox.Text = rule.WaitTypePattern ?? "";
        JobNamePatternBox.Text = rule.JobNamePattern ?? "";
        ClientAppPatternBox.Text = rule.ClientAppPattern ?? "";

        if (!string.IsNullOrEmpty(rule.MetricName))
            SelectMetric(rule.MetricName);

        /* #6231: a rule that already has a start keeps it unless the operator picks another: the first entry stands for the stored
           start, so an edit that never touches the combo cannot move or drop it. */
        if (rule.StartsAtUtc is { } storedStart)
        {
            _keptStart = storedStart;
            StartCombo.Items.Insert(0, new ComboBoxItem { Content = $"Keep: {storedStart.ToLocalTime():g}" });
            StartCombo.SelectedIndex = 0;
        }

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

    /// <summary>
    /// Selects <paramref name="metricName"/>, adding it first when the list lacks it. A finding's or custom rule's metric
    /// is minted per finding or rule and the engines judge mute rules by that exact name (#8350).
    /// </summary>
    private void SelectMetric(string metricName)
    {
        var index = IndexOfMetric(metricName);
        if (index < 0)
            index = InsertMetricSorted(new ComboBoxItem { Content = metricName }); /* #10326: at its sorted place */
        MetricCombo.SelectedIndex = index;
    }

    /// <summary>
    /// Appends every alert type the engines judge mute rules for (<see cref="MuteRuleMetricList.Names"/>) after the
    /// markup's entries, so any such alert can be muted by type alone.
    /// </summary>
    private void AppendCensusMetrics()
    {
        SortMetricItems();
        foreach (var metric in MuteRuleMetricList.Names)
        {
            if (IndexOfMetric(metric) < 0)
                InsertMetricSorted(new ComboBoxItem { Content = metric });
        }
    }

    /// <summary>
    /// #10326: inserts <paramref name="item"/> before the first entry (after index 0) that sorts after it, ignoring case,
    /// keeping the Metric list alphabetical after "(any)". Returns where it landed.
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

    /// <summary>#7122: the two explanation lines state what the chosen action does, so a digest rule is not described as a mute.</summary>
    private void ActionBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* Fires while InitializeComponent applies SelectedIndex, before the named blocks exist. */
        if (IntroText == null || WindowText == null) return;
        var digest = ActionBox.SelectedIndex == 1;
        IntroText.Text = MuteRuleDialogText.Intro(digest);
        WindowText.Text = MuteRuleDialogText.Window(digest);
    }

    private void Save_Click(object sender, RoutedEventArgs e)
    {
        _saver.ClearRefusal();
        ExpirationRefusal.Visibility = Visibility.Collapsed;
        Rule.Reason = string.IsNullOrWhiteSpace(ReasonBox.Text) ? null : ReasonBox.Text.Trim();
        Rule.Action = ActionBox.SelectedIndex == 1 ? MuteRuleActions.Digest : MuteRuleActions.Mute;
        Rule.ServerName = string.IsNullOrWhiteSpace(ServerNameBox.Text) ? null : ServerNameBox.Text.Trim();
        /* #12805: the registry holds lower-case names only, so a name it could never hold is refused, as the web does. */
        var source = ExternalSourceBox.Text.Trim();
        if (source.Length > 0 && !MuteRule.IsValidExternalSource(source))
        {
            MessageBox.Show(MuteRule.InvalidExternalSourceMessage(source), "Mute Rule", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        Rule.ExternalSource = source.Length == 0 ? null : source;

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

        if (_customStart.IsChosen)
        {
            var (start, problem) = _customStart.Resolve("Starts");
            if (problem is not null)
            {
                _saver.Refuse(problem);
                return;
            }

            Rule.StartsAtUtc = start;
        }
        else
        {
            Rule.StartsAtUtc = StartFromSelection(StartCombo.SelectedIndex, _keptStart, nowUtc);
        }

        if (WindowRefusal(Rule.StartsAtUtc, Rule.ExpiresAtUtc) is { } windowProblem)
        {
            _saver.Refuse(windowProblem);
            return;
        }

        if (_scheduleSupported)
        {
            var scheduleProblem = ApplySchedule(Rule,
                _dayBoxes.Where(b => b.IsChecked == true).Select(b => (DayOfWeek)b.Tag),
                RecurStartBox.Text, RecurEndBox.Text, RecurZoneBox.Text);
            if (scheduleProblem is not null)
            {
                MessageBox.Show(scheduleProblem, "Mute Rule", MessageBoxButton.OK, MessageBoxImage.Warning);
                return;
            }

            if (Rule.ExpiresBeforeAnyWindow(nowUtc, _stored))
            {
                ExpirationRefusal.Text = "This comes before the next repeat window opens. Pick a later time, or Never.";
                ExpirationRefusal.Visibility = Visibility.Visible;
                ExpirationRefusal.BringIntoView();
                return;
            }
        }

        if (Rule.ServerName == null && Rule.MetricName == null && Rule.DatabasePattern == null
            && Rule.QueryTextPattern == null && Rule.WaitTypePattern == null && Rule.JobNamePattern == null
            && Rule.ClientAppPattern == null && Rule.ExternalSource == null)
        {
            var result = MessageBox.Show(
                MuteRuleDialogText.NoFilterConfirmation(Rule.IsDigestAction), MuteRuleDialogText.NoFilterCaption(Rule.IsDigestAction),
                MessageBoxButton.YesNo, MessageBoxImage.Warning);
            if (result != MessageBoxResult.Yes) return;
        }

        _saver.Run(Save);
    }

    /// <summary>The start the Starts combo stands for (#6231). When the rule being edited already had a start, entry 0 is "Keep" and
    /// the entries after it are the four offsets; otherwise entry 0 is "Now" (no start) and the entries after it are the same four.</summary>
    internal static DateTime? StartFromSelection(int selectedIndex, DateTime? keptStart, DateTime nowUtc)
    {
        var offset = keptStart.HasValue ? selectedIndex - 1 : selectedIndex;
        if (keptStart.HasValue && selectedIndex == 0)
            return keptStart;
        return offset switch
        {
            0 => null,
            1 => nowUtc.AddHours(1),
            2 => nowUtc.AddHours(4),
            3 => nowUtc.AddHours(12),
            4 => nowUtc.AddHours(24),
            _ => throw new ArgumentOutOfRangeException(nameof(selectedIndex), "Only a preset has a fixed start.") /* "Custom" is not "Now" (#12805) */
        };
    }

    /// <summary>The refusal for an end that is not after the start, or null.</summary>
    internal static string? WindowRefusal(DateTime? startsAtUtc, DateTime? expiresAtUtc) =>
        startsAtUtc.HasValue && expiresAtUtc.HasValue && expiresAtUtc.Value <= startsAtUtc.Value
            ? "The rule would end before it starts. Pick a later 'Expires After' or an earlier start."
            : null;

    private DateTime? _keptStart;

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

    private DateTime? _keptExpiry;

    private void Cancel_Click(object sender, RoutedEventArgs e) => DialogResult = false;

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
}

/// <summary>The dialog's explanation lines for each action (#7122). A mute rule suppresses a matching alert; a digest rule still records it and
/// sends it to the Daily Digest, so the text that says "suppressed" or "mute" is true for the mute action only.</summary>
internal static class MuteRuleDialogText
{
    public static string Intro(bool digest) => digest
        ? "Matching alerts go to the Daily Digest instead of paging."
        : "Matching alerts are muted.";

    public static string Window(bool digest) => (digest ? "Send to the daily digest" : "Mute")
        + " only inside a daily window.";

    public static string NoFilterConfirmation(bool digest) => digest
        ? "This rule has no filters and will send ALL alerts to the Daily Digest. Are you sure?"
        : "This rule has no filters and will mute ALL alerts. Are you sure?";

    public static string NoFilterCaption(bool digest) => digest ? "Send All Alerts to the Digest" : "Mute All Alerts";
}
