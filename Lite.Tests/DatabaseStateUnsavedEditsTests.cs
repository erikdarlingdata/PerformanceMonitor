/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12970: Refresh asks before it drops unsaved expected states.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class DatabaseStateUnsavedEditsTests
{
    /// <summary>#13515: with no expected state an integrity state deviates, and a transient one waits.</summary>
    [Theory]
    [InlineData("SUSPECT", "", true)]
    [InlineData("RECOVERY_PENDING", "", true)]
    [InlineData("RESTORING", "", false)]
    [InlineData("SUSPECT", "SUSPECT", false)]
    [InlineData("SUSPECT", "(ignore)", false)]
    [InlineData("OFFLINE", "ONLINE", true)]
    public void TheWindowsRow_SaysWhetherTheDatabaseDeviates(string current, string expected, bool deviates)
    {
        var row = DatabaseStateOverridesWindow.ToEditRow(new DatabaseStateExpectedRow { DatabaseName = "Db", CurrentState = current, ExpectedState = expected });

        Assert.Equal(deviates, row.IsDeviating);
    }

    [Fact]
    public void ADatabaseWithNoExpectedState_ShowsNoState_AndOnlyItOffersThat()
    {
        var dir = DialogWalkTestHost.ScratchDir("OverridesNotSet");
        try
        {
            var (pending, pendingChoices, learned, learnedChoices) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                var window = new DatabaseStateOverridesWindow(new ServerManager(dir));
                window._rows =
                [
                    DatabaseStateOverridesWindow.ToEditRow(new DatabaseStateExpectedRow { DatabaseName = "Restoring", CurrentState = "RESTORING" }),
                    DatabaseStateOverridesWindow.ToEditRow(new DatabaseStateExpectedRow { DatabaseName = "Learned", CurrentState = "ONLINE", ExpectedState = "ONLINE" }),
                ];
                foreach (var row in window._rows)
                {
                    row.States = ["ONLINE", "RESTORING"];
                }

                window.StatesGrid.ItemsSource = window._rows;
                DialogWalkTestHost.LayOutUnshown(window);
                var boxes = window._rows.Select(r => (ComboBox)window.ExpectedColumn.GetCellContent(r)).ToArray();
                var result = ((string)boxes[0].SelectedItem, boxes[0].Items.OfType<string>().ToArray(),
                    (string)boxes[1].SelectedItem, boxes[1].Items.OfType<string>().ToArray());
                window.Close();
                return result;
            }));

            Assert.NotEqual("RESTORING", pending);
            Assert.Contains(pending, pendingChoices);
            Assert.Contains("RESTORING", pendingChoices);
            Assert.Equal("ONLINE", learned);
            Assert.DoesNotContain(pending, learnedChoices);
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }

    [Fact]
    public void Refresh_AsksFirst_CancelKeepsTheEdit_AndNoDropsIt()
    {
        var dir = DialogWalkTestHost.ScratchDir("OverridesUnsaved");
        try
        {
            var (asked, kept, dropped) = StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                var count = 0;
                var answer = MessageBoxResult.Cancel;
                var window = new DatabaseStateOverridesWindow(new ServerManager(dir));
                window.AskUnsaved = () => { count++; return answer; };
                var row = new DatabaseStateOverridesWindow.EditRow { DatabaseName = "App", ExpectedState = "OFFLINE", OriginalExpected = "ONLINE" };
                window._rows = [row];
                window.StatesGrid.ItemsSource = window._rows;
                var refresh = (Button)window.FindName("RefreshButton");

                refresh.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                var afterCancel = row.ExpectedState;
                answer = MessageBoxResult.No;
                refresh.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                var afterNo = row.ExpectedState;
                window.Close();
                return (count, afterCancel, afterNo);
            }));

            Assert.Equal((2, "OFFLINE", "ONLINE"), (asked, kept, dropped));
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }
}
