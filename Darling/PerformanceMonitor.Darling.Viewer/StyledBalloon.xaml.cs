/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// A themed, button-less tray balloon for resolved/cleared (and other informational) notifications.
/// Ported from Lite's StyledBalloon (adapted only in namespace) so the two front ends render the same
/// card. Shares <see cref="SnoozeBalloon"/>'s card chrome (background/border/severity icon) so a "Cleared"
/// or "Resolved" toast looks like the snoozable condition cards rather than a plain Windows balloon.
/// </summary>
public partial class StyledBalloon : UserControl
{
    public StyledBalloon(string title, string message, ToastSeverity severity)
    {
        InitializeComponent();
        /* #8475: the card sits in a popup with no window above it, so a theme change has to be brought to it. */
        WindowlessThemeFollower.Attach(this);

        TitleText.Text = title;
        MessageText.Text = message;
        ApplySeverity(severity);
    }

    /* Mirrors SnoozeBalloon.ApplySeverity (identical Warning/Error/Info glyphs + colors) and adds the
       Success case — a green check (#16A34A), the same green the email/webhook "RESOLVED" badge uses —
       for cleared/resolved conditions. */
    private void ApplySeverity(ToastSeverity severity)
    {
        switch (severity)
        {
            case ToastSeverity.Error:
                SeverityIcon.Text = "⚠"; /* warning sign */
                SeverityIcon.Foreground = new SolidColorBrush(Color.FromRgb(0xDC, 0x26, 0x26));
                SayFirst("Critical");
                break;
            case ToastSeverity.Warning:
                SeverityIcon.Text = "⚠";
                SeverityIcon.Foreground = new SolidColorBrush(Color.FromRgb(0xF5, 0x9E, 0x0B));
                SayFirst("Warning");
                break;
            case ToastSeverity.Success:
                SeverityIcon.Text = "✓"; /* check mark */
                SeverityIcon.Foreground = new SolidColorBrush(Color.FromRgb(0x16, 0xA3, 0x4A));
                AutomationProperties.SetName(SeverityIcon, "Resolved");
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
}
