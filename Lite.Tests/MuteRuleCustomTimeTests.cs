/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: Lite's mute rule dialog takes any local date and time for its expiry.</summary>
[Collection("app-alert-statics")]
public sealed class MuteRuleCustomTimeTests
{
    private static readonly CultureInfo UnitedStates = CultureInfo.GetCultureInfo("en-US");
    private static readonly TimeZoneInfo Eastern = TimeZoneInfo.FindSystemTimeZoneById("Eastern Standard Time");
    private static readonly DateTime Saturday = new(DateTime.Now.Year + 1, 1, 9, 6, 0, 0, DateTimeKind.Local);

    private static string Local(DateTime moment) => moment.ToLocalTime().ToString("g", CultureInfo.CurrentCulture);

    [Theory]
    [InlineData("en-US", "12/26/2026 6:00 AM", "2026-12-26T11:00:00")]
    [InlineData("en-GB", "26/12/2026 06:00", "2026-12-26T11:00:00")]
    [InlineData("en-US", "2026-12-26T06:00:00Z", "2026-12-26T06:00:00")]
    [InlineData("en-US", "11/1/2026 1:30 AM", "2026-11-01T05:30:00")] // the repeated hour is its first pass
    public void ALocalTime_IsReadInTheCulture_AsUtc(string culture, string text, string utc)
    {
        var (read, error) = CustomTimeEntry.Parse(text, "Starts", CultureInfo.GetCultureInfo(culture), Eastern);

        Assert.Null(error);
        Assert.Equal(DateTime.Parse(utc, CultureInfo.InvariantCulture), read);
        Assert.Equal(DateTimeKind.Utc, read!.Value.Kind);
    }

    [Theory]
    [InlineData("", "needs a local date and time")]
    [InlineData("next weekend", "needs a local date and time")]
    [InlineData("12/26/2026", "needs a local date and time")]
    [InlineData("6:00 AM", "needs a local date and time")]
    [InlineData("3/8/2026 2:30 AM", "clock change skips")]
    public void TextWithoutOneMoment_IsRefused(string text, string reason)
    {
        var (read, error) = CustomTimeEntry.Parse(text, "Starts", UnitedStates, Eastern);

        Assert.Null(read);
        Assert.Contains(reason, error);
    }

    [Fact]
    public void ACustomExpiry_IsRefusedUntilItIsSound_AndStoredInUtc()
    {
        var before = App.MuteRuleDefaultExpiration;
        App.MuteRuleDefaultExpiration = "24 hours";
        try
        {
            WithDialog(null, (dialog, save) =>
            {
                ((TextBox)dialog.FindName("ServerNameBox")).Text = "sql01";
                var box = (TextBox)dialog.FindName("ExpirationCustomBox");
                Assert.False(box.IsVisible);
                Choose(dialog);
                dialog.UpdateLayout();
                Assert.True(box.IsVisible);
                Assert.True(dialog.ActualHeight <= 1040, $"the dialog is {dialog.ActualHeight:F0} px high");

                Assert.Null(save());
                Assert.InRange(dialog.Rule.ExpiresAtUtc!.Value, DateTime.UtcNow.AddHours(23), DateTime.UtcNow.AddHours(24));

                box.Text = "next weekend";
                Assert.StartsWith("Expires After needs a local date and time", save());
                box.Text = Local(DateTime.Now.AddDays(-1));
                Assert.Equal("Expires After is in the past, so pick a later time.", save());
                box.Text = Local(Saturday);
                Assert.Null(save());
                Assert.Equal(Saturday.ToUniversalTime(), dialog.Rule.ExpiresAtUtc);
            });
        }
        finally
        {
            App.MuteRuleDefaultExpiration = before;
        }
    }

    [Fact]
    public void AStoredExpiry_IsKeptToTheMicrosecond_UntouchedAndUnderCustom()
    {
        var expires = Saturday.ToUniversalTime().AddTicks(1234560);
        WithDialog(new MuteRule { ServerName = "sql01", ExpiresAtUtc = expires }, (dialog, save) =>
        {
            Assert.Null(save());
            Assert.Equal(expires, dialog.Rule.ExpiresAtUtc);

            Choose(dialog);
            Assert.Equal(Local(expires), ((TextBox)dialog.FindName("ExpirationCustomBox")).Text);
            Assert.Null(save());
            Assert.Equal(expires, dialog.Rule.ExpiresAtUtc);
        });
    }

    private static void Choose(Window dialog) =>
        ((ComboBox)dialog.FindName("ExpirationCombo")).SelectedItem = dialog.FindName("ExpirationCustom");

    /// <summary>Runs <paramref name="body"/> on a shown dialog. Its save answers the refusal on screen, or null when the rule reached the store.</summary>
    private static void WithDialog(MuteRule? rule, Action<MuteRuleDialog, Func<string?>> body) => StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
    {
        var dialog = new MuteRuleDialog(rule);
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
        }

        return true;
    }));
}
