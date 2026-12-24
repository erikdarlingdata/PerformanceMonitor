/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls.Primitives;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>Lite's Add Multiple Servers stays open with the lines it could not add (#12969). A second Add neither adds the good ones
/// again nor makes a second credential profile.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class AddMultipleServersKeepsFailedLinesTests
{
    /* Two hosts that hash to one server id, the pair ServerIdCollisionTests uses. */
    private const string HolderHost = "sql9jocsv";
    private const string CollidingHost = "sqlsvvqew";

    [Fact]
    public void LinesThatWereNotAdded_StayInTheBoxWithTheirReason_AndTheGoodOnesAreAddedOnce()
    {
        var dir = DialogWalkTestHost.ScratchDir("AddMultiple");
        try
        {
            StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
            {
                var servers = new ServerManager(dir);
                var profiles = new ProfileManager(servers);
                var dialog = new AddMultipleServersDialog(servers, profiles);
                var closed = false;
                dialog.Closed += (_, _) => closed = true;
                dialog.SqlAuthRadio.IsChecked = true;
                dialog.UsernameBox.Text = "monitor";
                dialog.PasswordBox.Password = "secret";

                dialog.PasteBox.Text = $"{HolderHost}\n{HolderHost}\n{CollidingHost}\na,b,c,d";
                dialog.AddButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

                Assert.False(closed);
                Assert.Equal(new[] { CollidingHost, "a,b,c,d" }, dialog.PasteBox.Text.Split(Environment.NewLine));
                var reasons = dialog.PreviewGrid.Items.Cast<object>().Select(r => (string)r.GetType().GetProperty("Status")!.GetValue(r)!).ToList();
                Assert.Contains(HolderHost, reasons[0], StringComparison.Ordinal);
                Assert.StartsWith("Invalid: ", reasons[1], StringComparison.Ordinal);
                Assert.StartsWith("Added 1 server, skipped 1 duplicate, 1 collided, 1 line could not be read.", dialog.StatusText.Text, StringComparison.Ordinal);
                Assert.Equal(1, dialog.AddedCount);

                dialog.PasteBox.Text = "good2";
                dialog.AddButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

                Assert.True(closed);
                Assert.Equal("Added 2 servers, skipped 1 duplicate", dialog.CountsText());
                Assert.Equal(new[] { "good2", HolderHost }, servers.GetAllServers().Select(s => s.ServerName).Order(StringComparer.Ordinal));
                var profile = Assert.Single(profiles.GetAll());
                Assert.All(servers.GetAllServers(), s => Assert.Equal(profile.Id, s.CredentialProfileId));
                return true;
            }));
        }
        finally
        {
            DialogWalkTestHost.Delete(dir);
        }
    }
}
