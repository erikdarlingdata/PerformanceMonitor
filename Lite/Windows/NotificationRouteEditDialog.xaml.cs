/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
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
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

/// <summary>
/// Add or edit one notification route (#5750). The dialog saves through the delegate it is given, so the store's own validation
/// (<see cref="ArgumentException"/>) shows inline and the dialog stays open. A saved destination is never put in a box: the box
/// starts with a fixed mask and <see cref="NotificationRouteUi.ResolveSecret"/> turns it back into keep, replace or remove.
/// </summary>
public partial class NotificationRouteEditDialog : Window
{
    private const string RestoreTable = "notification_routes";
    private const string ExactMetricChoice = "Exact metric name…";
    private const string WildcardChoice = "Every metric (*)";
    private const string AgentInheritChoice = "Inherit";
    private const string AgentOffChoice = "Off";
    private const string AgentInvestigateChoice = "Investigate";

    private readonly Func<NotificationRoute, Task<bool>> _save;
    private readonly Func<int, Task<(string? Key, string? Error)>>? _generateKey;
    private readonly Func<int, Task<string?>>? _removeKey;
    private readonly Func<int, Task<LiteRouteSigning?>>? _signingState;
    private readonly NotificationRoute? _stored;
    private readonly List<RouteScopeOption> _scopeOptions;
    private readonly ComboBoxItem _wildcardItem = new() { Content = WildcardChoice, Tag = NotificationRoute.WildcardMatch };
    private readonly bool _built;

    /* A save in flight keeps the window open, so its answer has somewhere to show (#13503). */
    private bool _saving;

    internal NotificationRouteEditDialog(
        IReadOnlyList<RouteScopeOption> scopeOptions,
        Func<NotificationRoute, Task<bool>> save,
        NotificationRoute? existing = null,
        Func<int, Task<(string? Key, string? Error)>>? generateKey = null,
        Func<int, Task<string?>>? removeKey = null,
        Func<int, Task<LiteRouteSigning?>>? signingState = null)
    {
        InitializeComponent();
        /* The form scrolls above a pinned Save and Cancel when it is taller than the work area of the monitor it is on (#8804). */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        SizeChanged += (_, _) => WindowWorkArea.Clamp(this);
        Closing += (_, e) => e.Cancel |= _saving || _makingKey;
        _save = save;
        _generateKey = generateKey;
        _removeKey = removeKey;
        _signingState = signingState;
        _stored = existing;
        _scopeOptions = scopeOptions.ToList();
        if (_scopeOptions.Count == 0)
        {
            _scopeOptions.Add(new RouteScopeOption(RouteScopeKind.AllServers, null, NotificationRouteUi.AllServersLabel));
        }

        foreach (var name in AlertFamily.All)
        {
            MatchCombo.Items.Add(new ComboBoxItem { Content = name, Tag = name });
        }

        /* #7999: every analysis finding, at every scope. After the families so a family's index is still its position. */
        MatchCombo.Items.Add(new ComboBoxItem { Content = NotificationRouteKinds.AnalysisAllChoiceLabel, Tag = NotificationRoute.AnalysisAllMatch });
        MatchCombo.Items.Add(new ComboBoxItem { Content = ExactMetricChoice, Tag = null });

        AgentLevelCombo.Items.Add(new ComboBoxItem { Content = AgentInheritChoice, Tag = null });
        AgentLevelCombo.Items.Add(new ComboBoxItem { Content = AgentOffChoice, Tag = NotificationRoute.AgentLevelOff });
        AgentLevelCombo.Items.Add(new ComboBoxItem { Content = AgentInvestigateChoice, Tag = NotificationRoute.AgentLevelInvestigate });
        ShowAgent(existing);
        InitSigning();

        var selectedScope = existing is null ? _scopeOptions[0] : NotificationRouteUi.OptionFor(existing, _scopeOptions);
        foreach (var option in _scopeOptions)
        {
            ScopeCombo.Items.Add(option);
        }

        _built = true;
        ScopeCombo.SelectedItem = selectedScope;

        if (existing is null)
        {
            MatchCombo.SelectedIndex = AlertFamily.All.ToList().IndexOf(AlertFamily.Performance);
            return;
        }

        Title = "Edit Notification Route";
        HeaderText.Text = "Edit Notification Route";

        if (existing.IsWildcard)
        {
            SelectWildcard();
        }
        else if (existing.IsAnalysisAll)
        {
            MatchCombo.SelectedItem = MatchCombo.Items.OfType<ComboBoxItem>().First(i => Equals(i.Tag, NotificationRoute.AnalysisAllMatch));
        }
        else if (existing.Family is { } family)
        {
            MatchCombo.SelectedIndex = AlertFamily.All.ToList().IndexOf(family);
        }
        else
        {
            MatchCombo.SelectedIndex = MatchCombo.Items.IndexOf(MatchCombo.Items.OfType<ComboBoxItem>().First(i => i.Tag is null));
            ExactMetricBox.Text = existing.MetricMatch;
        }

        /* The saved destinations are never shown: a mask where one is saved, nothing where none is. */
        InitSecretBox(TeamsUrlBox, existing.TeamsUrl, existing.IsOffFor(NotificationRouter.TeamsChannel));
        InitSecretBox(SlackUrlBox, existing.SlackUrl, existing.IsOffFor(NotificationRouter.SlackChannel));
        InitSecretBox(GenericUrlBox, existing.GenericUrl, existing.IsOffFor(NotificationRouter.GenericChannel));
        InitSecretBox(PagerDutyKeyBox, existing.PagerDutyRoutingKey, existing.IsOffFor(NotificationRouter.PagerDutyChannel));
        SmtpRecipientsBox.Text = existing.SmtpRecipients;
        EnabledCheckBox.IsChecked = existing.Enabled;
    }

    // ── Signing key (#6012) ──

    /* What the screen knows about the route's key: only that one is saved and when a rotation ends. Never the key. */
    private bool _hasKey;
    private DateTime? _previousUntilUtc;
    private bool _signingUnreadable;

    private void InitSigning()
    {
        /* Until the row is read the screen shows what the loaded route says. A key that will not open loads the route with no key
           and its generic channel off, so the first read below replaces this with the row's own facts. */
        _hasKey = _stored?.GenericSigning is { HasKey: true };
        _previousUntilUtc = _stored?.GenericSigning?.PreviousUntilUtc;
        _signingUnreadable = false;
        ShowSigning();
        if (_stored is not null && _signingState is not null)
        {
            Loaded += async (_, _) => await RefreshSigningAsync();
        }
    }

    /// <summary>Reads the route's saved flag, rotation end and whether the key opens from the row (#6012, round 2), so the screen
    /// shows what the store saved and not a guess. A read that fails leaves the screen as it was.</summary>
    private async Task<bool> RefreshSigningAsync()
    {
        if (_stored is null || _signingState is null)
        {
            return false;
        }

        try
        {
            if (await _signingState(_stored.RouteId) is not { } read)
            {
                return false;
            }

            _hasKey = read.State.HasKey;
            _previousUntilUtc = read.State.PreviousUntilUtc;
            _signingUnreadable = read.State.HasKey && read.Unreadable;
            ShowSigning();
            return true;
        }
        catch (Exception ex)
        {
            AppLogger.Warn("NotificationRoutes", $"The route's signing state could not be read: {ex.GetType().Name}");
            return false;
        }
    }

    private void ShowSigning()
    {
        var savedUrl = _stored is not null && (!string.IsNullOrWhiteSpace(_stored.GenericUrl) || _stored.IsOffFor(NotificationRouter.GenericChannel));
        var state = new LiteSigningState(_hasKey, _previousUntilUtc);
        SigningGenerateButton.IsEnabled = savedUrl && _generateKey is not null;
        SigningGenerateButton.Content = LiteWebhookSigningKeys.ActionText(state);
        SigningRemoveButton.IsEnabled = savedUrl && _removeKey is not null && _hasKey;
        SigningStatusText.Text = _stored is null
            ? LiteWebhookSigningKeys.SaveRouteFirstText
            : savedUrl
                ? LiteWebhookSigningKeys.StatusText(state, DateTime.UtcNow, _signingUnreadable)
                : "Save a generic webhook URL on this route first. A key signs the route's own generic URL.";
        SigningNewKeyBox.Text = "";
        SigningNewKeyBox.Visibility = Visibility.Collapsed;
        SigningShownOnceText.Visibility = Visibility.Collapsed;
    }

    /* A key is shown once, so the window stays open from the click until it is on the screen (#13503). */
    private bool _makingKey;

    private async void SigningGenerate_Click(object sender, RoutedEventArgs e)
    {
        /* Save closes the window, so a key is not made while one runs, and Save is off while the key is made. */
        if (_stored is null || _generateKey is null || !SaveButton.IsEnabled)
        {
            return;
        }

        SaveButton.IsEnabled = false;
        _makingKey = true;
        try
        {
            await MakeSigningKeyAsync(_generateKey, _stored.RouteId);
        }
        finally
        {
            _makingKey = false;
            SaveButton.IsEnabled = true;
        }
    }

    private async Task MakeSigningKeyAsync(Func<int, Task<(string? Key, string? Error)>> generate, int routeId)
    {
        string? key;
        string? error;
        try
        {
            (key, error) = await generate(routeId);
        }
        catch (Exception ex)
        {
            /* The store reports a failure as an error, not an exception; this is the last net so a click never ends the app. */
            AppLogger.Warn("NotificationRoutes", $"The route's signing key was not made: {ex.GetType().Name}");
            key = null;
            error = "The key was not made (" + ex.GetType().Name + ").";
        }

        if (key is null)
        {
            SigningStatusText.Text = error ?? "The key was not made.";
            return;
        }

        /* Show the state the store saved: the rotation's end is what the row holds, not now plus the overlap. */
        _hasKey = true;
        _signingUnreadable = false;
        _previousUntilUtc = null;
        if (!await RefreshSigningAsync())
        {
            ShowSigning();
        }

        /* Shown once, in a read-only box to copy from: in no label, tooltip or log, and not on the clipboard. */
        SigningShownOnceText.Text = LiteWebhookSigningKeys.ShownOnceText;
        SigningShownOnceText.Visibility = Visibility.Visible;
        SigningNewKeyBox.Text = key;
        SigningNewKeyBox.Visibility = Visibility.Visible;
        SigningNewKeyBox.Focus();
        SigningNewKeyBox.SelectAll();
    }

    private async void SigningRemove_Click(object sender, RoutedEventArgs e)
    {
        if (_stored is null || _removeKey is null)
        {
            return;
        }

        string? error;
        try
        {
            error = await _removeKey(_stored.RouteId);
        }
        catch (Exception ex)
        {
            AppLogger.Warn("NotificationRoutes", $"The route's signing key was not removed: {ex.GetType().Name}");
            error = "The key was not removed (" + ex.GetType().Name + ").";
        }

        if (error is not null)
        {
            SigningStatusText.Text = error;
            /* A remove that took the keys but not the flag leaves the route unreadable; show the row as it is. */
            await RefreshSigningAsync();
            SigningStatusText.Text = error;
            return;
        }

        _hasKey = false;
        _previousUntilUtc = null;
        _signingUnreadable = false;
        ShowSigning();
    }

    /// <summary>Puts the route's agent channel on the screen (#5820): a new route starts at Inherit with the default limits.</summary>
    private void ShowAgent(NotificationRoute? route)
    {
        AgentLevelCombo.SelectedItem = NotificationRouteUi.AgentLevelItemFor(AgentLevelCombo.Items, route?.AgentLevel);
        AgentMaxPerHourBox.Text = (route?.AgentMaxPerHour ?? NotificationRoute.DefaultAgentMaxPerHour).ToString(CultureInfo.InvariantCulture);
        AgentMaxPerDayBox.Text = (route?.AgentMaxPerDay ?? NotificationRoute.DefaultAgentMaxPerDay).ToString(CultureInfo.InvariantCulture);
        AgentLeaseMinutesBox.Text = (route?.AgentLeaseMinutes ?? NotificationRoute.DefaultAgentLeaseMinutes).ToString(CultureInfo.InvariantCulture);
        AgentExpiryMinutesBox.Text = (route?.AgentExpiryMinutes ?? NotificationRoute.DefaultAgentExpiryMinutes).ToString(CultureInfo.InvariantCulture);
        UpdateAgentLimitsEnabled();
    }

    private int? SelectedAgentLevel() => (AgentLevelCombo.SelectedItem as ComboBoxItem)?.Tag as int?;

    /// <summary>The four limits apply only where the level is Investigate (#5820); they stay shown, dimmed, otherwise.</summary>
    private void UpdateAgentLimitsEnabled()
    {
        var investigates = SelectedAgentLevel() == NotificationRoute.AgentLevelInvestigate;
        AgentMaxPerHourBox.IsEnabled = investigates;
        AgentMaxPerDayBox.IsEnabled = investigates;
        AgentLeaseMinutesBox.IsEnabled = investigates;
        AgentExpiryMinutesBox.IsEnabled = investigates;
    }

    private void AgentLevelCombo_SelectionChanged(object sender, SelectionChangedEventArgs e) => UpdateAgentLimitsEnabled();

    /// <summary>One agent limit off its box (#5820). A box that is not a whole number is refused here, in words; the bounds are
    /// the store's.</summary>
    private static int ReadAgentNumber(TextBox box, string name)
    {
        if (int.TryParse(box.Text.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var value))
        {
            return value;
        }

        throw new ArgumentException(name + " must be a whole number.");
    }

    private static void InitSecretBox(PasswordBox box, string stored, bool unreadable)
    {
        box.Password = NotificationRouteUi.SecretBoxInitialText(stored, unreadable);
        if (!string.IsNullOrWhiteSpace(stored))
        {
            box.ToolTip = "A destination is saved. Leave the dots to keep it, type to replace it, or clear the box to remove it.";
        }
        else if (unreadable)
        {
            box.ToolTip = "A destination was saved but Windows Credential Manager could not return it, so this channel is off for the route. Leave the dots to keep it off, type a new value to replace it, or clear the box to remove it.";
        }
    }

    /// <summary>Typing over the mask replaces it: select it all when the box is entered.</summary>
    private void SecretBox_GotKeyboardFocus(object sender, System.Windows.Input.KeyboardFocusChangedEventArgs e)
    {
        if (sender is PasswordBox box && box.Password == NotificationRouteUi.KeepMask)
        {
            box.SelectAll();
        }
    }

    private RouteScopeOption? SelectedScope() => ScopeCombo.SelectedItem as RouteScopeOption;

    private string? SelectedMatchTag() => (MatchCombo.SelectedItem as ComboBoxItem)?.Tag as string;

    private void SelectWildcard()
    {
        if (!MatchCombo.Items.Contains(_wildcardItem))
        {
            MatchCombo.Items.Insert(MatchCombo.Items.Count - 1, _wildcardItem);
        }

        MatchCombo.SelectedItem = _wildcardItem;
    }

    /// <summary>The every-metric match is offered only while a server or tag is chosen (ruling 4). Switching back to All
    /// servers removes it, and moves a selection that was on it to the Performance family.</summary>
    private void ScopeCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!_built)
        {
            return;
        }

        var offered = NotificationRouteUi.WildcardOffered(SelectedScope());
        var present = MatchCombo.Items.Contains(_wildcardItem);
        if (offered && !present)
        {
            MatchCombo.Items.Insert(MatchCombo.Items.Count - 1, _wildcardItem);
        }
        else if (!offered && present)
        {
            var wasSelected = ReferenceEquals(MatchCombo.SelectedItem, _wildcardItem);
            MatchCombo.Items.Remove(_wildcardItem);
            if (wasSelected)
            {
                MatchCombo.SelectedIndex = AlertFamily.All.ToList().IndexOf(AlertFamily.Performance);
            }
        }
    }

    private void MatchCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!_built)
        {
            return;
        }

        var tag = SelectedMatchTag();
        ExactMetricBox.IsEnabled = MatchCombo.SelectedItem is ComboBoxItem { Tag: null };
        MatchDescriptionText.Text = tag switch
        {
            AlertFamily.SelfMonitor => "Alerts about the monitoring tool itself.",
            AlertFamily.Reports => "Scheduled reports and digests.",
            AlertFamily.AgentJobs => "SQL Server Agent: failed or long-running jobs.",
            AlertFamily.Performance => "A monitored server's health: blocking, deadlocks, CPU, long-running queries, space, connection loss, and any alert no other family names.",
            AlertFamily.External => "Alerts sent in from outside the collectors.",
            NotificationRoute.AnalysisAllMatch => NotificationRouteKinds.AnalysisAllChoiceDescription,
            NotificationRoute.WildcardMatch => "Every alert for the chosen server or tag. The lowest-priority match: an exact metric or a family route for the same scope wins over it.",
            _ => "One alert by its exact metric name. Wins over a family or 'Every metric'; a recovery (Server Restored) routes as the alert it clears."
        };
    }

    private NotificationRoute BuildRoute()
    {
        var (serverId, tagId) = NotificationRouteUi.ScopeIds(SelectedScope());
        /* An exact name that is really a family spelled by hand becomes the family, and any spelling of "Analysis: *" its canonical
           text (#7999), so the list and the router agree. */
        var match = NotificationRouteKinds.MatchToSave(SelectedMatchTag(), ExactMetricBox.Text);

        /* An unreadable saved destination left alone keeps its flag (the channel stays off, #5366); clearing its box removes it. */
        var keepOff = new List<string>();
        void KeepIfLeftAlone(string channel, PasswordBox box, string? stored)
        {
            if (NotificationRouteUi.KeepsUnreadable(box.Password, stored, _stored?.IsOffFor(channel) == true))
            {
                keepOff.Add(channel);
            }
        }

        KeepIfLeftAlone(NotificationRouter.TeamsChannel, TeamsUrlBox, _stored?.TeamsUrl);
        KeepIfLeftAlone(NotificationRouter.SlackChannel, SlackUrlBox, _stored?.SlackUrl);
        KeepIfLeftAlone(NotificationRouter.GenericChannel, GenericUrlBox, _stored?.GenericUrl);
        KeepIfLeftAlone(NotificationRouter.PagerDutyChannel, PagerDutyKeyBox, _stored?.PagerDutyRoutingKey);

        return new NotificationRoute(
            _stored?.RouteId ?? 0,
            match,
            NotificationRouteUi.ResolveSecret(TeamsUrlBox.Password, _stored?.TeamsUrl),
            NotificationRouteUi.ResolveSecret(SlackUrlBox.Password, _stored?.SlackUrl),
            NotificationRouteUi.ResolveSecret(GenericUrlBox.Password, _stored?.GenericUrl),
            NotificationRouteUi.ResolveSecret(PagerDutyKeyBox.Password, _stored?.PagerDutyRoutingKey),
            SmtpRecipientsBox.Text.Trim(),
            EnabledCheckBox.IsChecked == true)
        {
            ScopeServerId = serverId,
            ScopeTagId = tagId,
            OffChannels = keepOff.Count == 0 ? null : keepOff,
            AgentLevel = SelectedAgentLevel(),
            AgentMaxPerHour = ReadAgentNumber(AgentMaxPerHourBox, "Requests per hour"),
            AgentMaxPerDay = ReadAgentNumber(AgentMaxPerDayBox, "Requests per day"),
            AgentLeaseMinutes = ReadAgentNumber(AgentLeaseMinutesBox, "Lease minutes"),
            AgentExpiryMinutes = ReadAgentNumber(AgentExpiryMinutesBox, "Expiry minutes")
        };
    }

    private async void Save_Click(object sender, RoutedEventArgs e)
    {
        ErrorText.Visibility = Visibility.Collapsed;

        /* A restore can start while the dialog is open: refuse here, before the write, and say why. */
        if (PendingRestoreNotice.Refuse(RestoreTable, this))
        {
            return;
        }

        SaveButton.IsEnabled = false;
        try
        {
            var route = BuildRoute();
            bool saved;
            _saving = true;
            try
            {
                saved = await _save(route);
            }
            finally
            {
                _saving = false;
            }

            if (!saved)
            {
                ShowInline("This route no longer exists. Close this dialog and reopen the list.");
                return;
            }

            if (!this.IsGone())
            {
                DialogResult = true;
            }
        }
        catch (ArgumentException ex)
        {
            ShowInline(NotificationRouteUi.InlineMessage(ex));
        }
        catch (PendingRestoreException ex)
        {
            ShowInline(ex.Message);
        }
        catch (RouteSecretException ex)
        {
            /* Credential Manager refused a destination: the route is unchanged (#5750). The message names the channel, never the value. */
            ShowInline(ex.Message);
        }
        catch (Exception ex)
        {
            ShowInline($"Could not save the route: {ex.Message}");
        }
        finally
        {
            SaveButton.IsEnabled = true;
        }
    }

    private void ShowInline(string message)
    {
        ErrorText.Text = message;
        ErrorText.Visibility = Visibility.Visible;
    }

    private void Cancel_Click(object sender, RoutedEventArgs e) => DialogResult = false;
}
