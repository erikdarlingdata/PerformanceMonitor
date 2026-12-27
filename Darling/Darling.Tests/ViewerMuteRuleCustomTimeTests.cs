/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the Viewer's mute rule dialog takes any local date and time for its expiry and its start.</summary>
[Collection("application-theme")]
public sealed class ViewerMuteRuleCustomTimeTests
{
    private static readonly DateTime Saturday = new(DateTime.Now.Year + 1, 1, 9, 6, 0, 0, DateTimeKind.Local);

    private static string Local(DateTime moment) => moment.ToLocalTime().ToString("g", CultureInfo.CurrentCulture);

    [Fact]
    public void ATypedWindow_IsStoredInUtc_AndTheDialogFitsTheScreen() => WithDialog(new MuteRule { ServerName = "sql01" }, true, (dialog, save) =>
    {
        Assert.False(Box(dialog, "ExpirationCustomBox").IsVisible);
        Choose(dialog, "Expiration");
        Choose(dialog, "Start");
        dialog.UpdateLayout();
        Assert.True(Box(dialog, "ExpirationCustomBox").IsVisible && Box(dialog, "StartCustomBox").IsVisible);
        Assert.True(dialog.ActualHeight <= 1040, $"the dialog is {dialog.ActualHeight:F0} px high");

        Box(dialog, "StartCustomBox").Text = Local(Saturday.AddHours(-8));
        Box(dialog, "ExpirationCustomBox").Text = Local(Saturday);

        Assert.Null(save());
        Assert.Equal(Saturday.ToUniversalTime(), dialog.Rule.ExpiresAtUtc);
        Assert.Equal(Saturday.AddHours(-8).ToUniversalTime(), dialog.Rule.StartsAtUtc);
    });

    [Fact]
    public void AnUnusableTime_RefusesTheSave_AndASoundOneThenSaves() => WithDialog(new MuteRule { ServerName = "sql01" }, false, (dialog, save) =>
    {
        Choose(dialog, "Expiration");
        var expiry = Box(dialog, "ExpirationCustomBox");
        expiry.Text = "next weekend";
        Assert.StartsWith("Expires After needs a local date and time", save());
        expiry.Text = Local(DateTime.Now.AddDays(-1));
        Assert.Equal("Expires After is in the past, so pick a later time.", save());

        expiry.Text = Local(Saturday);
        Choose(dialog, "Start");
        var start = Box(dialog, "StartCustomBox");
        start.Text = "";
        Assert.StartsWith("Starts needs a local date and time", save());
        start.Text = Local(Saturday.AddHours(1));
        Assert.StartsWith("The rule would end before it starts.", save());

        start.Text = Local(Saturday.AddHours(-1));
        Assert.Null(save());
    });

    [Fact]
    public void AStoredWindow_IsKeptToTheMicrosecond_UntouchedAndUnderCustom()
    {
        var starts = Saturday.ToUniversalTime().AddTicks(1234560);
        var expires = starts.AddHours(5);
        WithDialog(new MuteRule { ServerName = "sql01", StartsAtUtc = starts, ExpiresAtUtc = expires }, false, (dialog, save) =>
        {
            Assert.Null(save());
            Assert.Equal((starts, expires), (dialog.Rule.StartsAtUtc, dialog.Rule.ExpiresAtUtc));

            Choose(dialog, "Expiration");
            Choose(dialog, "Start");
            Assert.Equal(Local(expires), Box(dialog, "ExpirationCustomBox").Text);
            Assert.Equal(Local(starts), Box(dialog, "StartCustomBox").Text);
            Assert.Null(save());
            Assert.Equal((starts, expires), (dialog.Rule.StartsAtUtc, dialog.Rule.ExpiresAtUtc));
        });
    }

    [Fact]
    public void ARepeatSchedule_ClearsAnUntouchedExpiry_AndAnExpiryBeforeItsFirstWindowIsRefused() => WithDialog(null, true, (dialog, save) =>
    {
        const int oneHour = 0, sevenDays = 2, never = 3;
        var expiry = (ComboBox)dialog.FindName("ExpirationCombo");
        var saturday = (CheckBox)((Panel)dialog.FindName("DaysPanel")).Children[5];
        var preset = expiry.SelectedIndex;
        Assert.NotEqual(never, preset);

        saturday.IsChecked = true;
        Assert.Equal(never, expiry.SelectedIndex);
        saturday.IsChecked = false;
        Assert.Equal(preset, expiry.SelectedIndex);

        var opens = DateTime.UtcNow.AddHours(6);
        Box(dialog, "ServerNameBox").Text = "sql01";
        Box(dialog, "RecurZoneBox").Text = "UTC";
        Box(dialog, "RecurStartBox").Text = opens.ToString("HH:mm", CultureInfo.InvariantCulture);
        Box(dialog, "RecurEndBox").Text = opens.AddHours(1).ToString("HH:mm", CultureInfo.InvariantCulture);
        Assert.Equal(never, expiry.SelectedIndex);
        Assert.Null(save());
        Assert.Null(dialog.Rule.ExpiresAtUtc);

        expiry.SelectedIndex = oneHour;
        Assert.NotNull(save());
        var refusal = (TextBlock)dialog.FindName("ExpirationRefusal");
        Assert.True(refusal.IsVisible && refusal.Text.Length > 0);
        Assert.Same(expiry.Parent, refusal.Parent);

        expiry.SelectedIndex = sevenDays;
        Assert.Null(save());
        Assert.False(refusal.IsVisible);

        Box(dialog, "RecurStartBox").Text = Box(dialog, "RecurEndBox").Text = "";
        Assert.Equal(sevenDays, expiry.SelectedIndex);
    });

    private static TextBox Box(Window dialog, string name) => (TextBox)dialog.FindName(name);

    private static void Choose(Window dialog, string field) =>
        ((ComboBox)dialog.FindName(field + "Combo")).SelectedItem = dialog.FindName(field + "Custom");

    /// <summary>Runs <paramref name="body"/> on a shown dialog. Its save answers the refusal on screen, or null when the rule reached the store.</summary>
    private static void WithDialog(MuteRule? rule, bool schedule, Action<MuteRuleEditDialog, Func<string?>> body) => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(theme);
        var dialog = new MuteRuleEditDialog(rule, schedule);
        try
        {
            var saved = false;
            /* A store answer keeps the window open: only a modal window can close with a result. */
            dialog.Save = () =>
            {
                saved = true;
                return Task.FromResult<string?>("held open");
            };
            StaTestThread.ShowOffScreen(dialog);
            body(dialog, () =>
            {
                saved = false;
                ((Button)dialog.FindName("SaveButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                return saved ? null : ((TextBlock)dialog.FindName("StatusText")).Text;
            });
        }
        finally
        {
            dialog.Close();
            app.Resources.MergedDictionaries.Remove(theme);
        }

        return true;
    });
}
