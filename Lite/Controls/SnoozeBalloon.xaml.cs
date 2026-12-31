/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Media;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class SnoozeBalloon : UserControl
{
    private readonly MuteRuleService _muteRuleService;
    private readonly string _serverName;
    private readonly int? _serverId;
    private readonly string _metricName;
    private readonly Action _closePopup;
    private bool _closed;

    public SnoozeBalloon(
        string title,
        string message,
        BalloonIcon icon,
        string serverName,
        string metricName,
        MuteRuleService muteRuleService,
        Action closePopup,
        int? serverId = null)
    {
        InitializeComponent();
        /* #8475: the card sits in a popup with no window above it, so a theme change has to be brought to it. */
        WindowlessThemeFollower.Attach(this);

        _muteRuleService = muteRuleService;
        _serverName = serverName;
        _serverId = serverId;
        _metricName = metricName;
        _closePopup = closePopup;

        TitleText.Text = title;
        MessageText.Text = message;
        ApplySeverity(icon);
    }

    private void ApplySeverity(BalloonIcon icon)
    {
        switch (icon)
        {
            case BalloonIcon.Error:
                SeverityIcon.Text = "⚠"; /* warning sign */
                SeverityIcon.Foreground = new SolidColorBrush(Color.FromRgb(0xDC, 0x26, 0x26));
                SayFirst("Critical");
                break;
            case BalloonIcon.Warning:
                SeverityIcon.Text = "⚠";
                SeverityIcon.Foreground = new SolidColorBrush(Color.FromRgb(0xF5, 0x9E, 0x0B));
                SayFirst("Warning");
                break;
            default:
                SeverityIcon.Text = "ℹ"; /* info */
                SeverityIcon.Foreground = new SolidColorBrush(Color.FromRgb(0x3B, 0x82, 0xF6));
                AutomationProperties.SetName(SeverityIcon, "Information");
                break;
        }
    }

    /* #10092: severity was colour alone (the same glyph for Error and Warning). The word leads the title and names the glyph for a
       screen reader. Resolved and information cards already say what they are, so they get the glyph name only. */
    private void SayFirst(string severityWord)
    {
        TitleText.Text = severityWord + ": " + TitleText.Text;
        AutomationProperties.SetName(SeverityIcon, severityWord);
    }

    private async void Snooze15Button_Click(object sender, RoutedEventArgs e) => await Snooze(TimeSpan.FromMinutes(15));
    private async void Snooze1hButton_Click(object sender, RoutedEventArgs e) => await Snooze(TimeSpan.FromHours(1));
    private async void Snooze4hButton_Click(object sender, RoutedEventArgs e) => await Snooze(TimeSpan.FromHours(4));

    internal async System.Threading.Tasks.Task Snooze(TimeSpan duration)
    {
        if (_closed) return;
        _closed = true;

        var rule = new MuteRule
        {
            ServerName = _serverName,
            ServerId = _serverId,
            MetricName = _metricName,
            ExpiresAtUtc = DateTime.UtcNow + duration,
            Reason = $"Snoozed from popup ({FormatDuration(duration)})"
        };

        if (PendingRestoreNotice.Refuse("config_mute_rules"))
        {
            CloseBalloon();
            return;
        }

        try
        {
            var saved = await _muteRuleService.AddRuleAsync(rule);
            if (!saved)
            {
                AppLogger.Warn("SnoozeBalloon", "Snooze rule was not saved; see the earlier error");
                PendingRestoreNotice.SaveFailed();
            }
        }
        catch (Exception ex)
        {
            AppLogger.Warn("SnoozeBalloon", $"Failed to add snooze rule: {ex.Message}");
            /* #10088: a save that threw looks the same to the user as one that returned false, so it gets the same notice. */
            PendingRestoreNotice.SaveFailed();
        }

        CloseBalloon();
    }

    private void DismissButton_Click(object sender, RoutedEventArgs e)
    {
        if (_closed) return;
        _closed = true;
        CloseBalloon();
    }

    private void CloseBalloon()
    {
        /* Hardcodet's BalloonClosingEvent is emitted BY the library when it closes; it has no
           listener that translates a balloon-initiated raise back into a close. To actually
           tear the popup down we have to call TaskbarIcon.CloseBalloon() directly. */
        _closePopup();
    }

    private static string FormatDuration(TimeSpan d) =>
        d.TotalHours >= 1 ? $"{(int)d.TotalHours}h" : $"{(int)d.TotalMinutes}m";
}
