/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Add Multiple Servers stays open with the lines it could not add (#12969), and a second Add does not add the good ones again.</summary>
[Collection("application-theme")]
public sealed class AddMultipleServersKeepsFailedLinesTests
{
    private const string ThemeUri = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml";

    private sealed class NoSecrets : IViewerServerSecretStore
    {
        public void Save(string id, string username, string password) { }
        public (string Username, string Password)? Find(string id) => null;
        public void Delete(string id) { }
    }

    [Fact]
    public void LinesThatWereNotAdded_StayInTheBoxWithTheirReason_AndTheGoodOnesAreAddedOnce()
    {
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var theme = new ResourceDictionary { Source = new Uri(ThemeUri) };
            app.Resources.MergedDictionaries.Add(theme);
            var dir = Directory.CreateTempSubdirectory("AddMultiple_").FullName;
            try
            {
                var secrets = new NoSecrets();
                var servers = new ViewerServerStore(Path.Combine(dir, "servers.json"), secrets);
                var dialog = new AddMultipleServersDialog(
                    new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d"), servers,
                    new ViewerProfileStore(servers, Path.Combine(dir, "profiles.json"), secrets));
                var stored = new List<MonitoredServerRow> { new() { ServerId = 1, Name = "old", Host = "old" } };
                var tried = new List<string>();
                var storeWorks = false;
                dialog.ReadServers = () => Task.FromResult(stored.ToList());
                dialog.AddServer = row =>
                {
                    tried.Add(row.Host);
                    if (row.Host == "clash" && !storeWorks)
                        return Task.FromResult(new MonitoredServerAddResult(MonitoredServerAddOutcome.Collides, stored[0]));
                    if (row.Host == "broken" && !storeWorks) throw new InvalidOperationException("store gone");
                    stored.Add(row);
                    return Task.FromResult(new MonitoredServerAddResult(MonitoredServerAddOutcome.Added, null));
                };
                var closed = false;
                dialog.Closed += (_, _) => closed = true;

                dialog.PasteBox.Text = "good1\nold\nclash\na,b,c,d\ngood2\nbroken";
                dialog.AddButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

                Assert.False(closed);
                Assert.Equal(new[] { "clash", "a,b,c,d", "broken" }, dialog.PasteBox.Text.Split(Environment.NewLine));
                Assert.Equal(
                    new[] { "Not added: its id collides with old", "Invalid: too many fields (max 3: server, display name, database)", "Failed: store gone" },
                    dialog.PreviewGrid.Items.Cast<object>().Select(r => (string)r.GetType().GetProperty("Status")!.GetValue(r)!));
                Assert.StartsWith(
                    "Added 2 servers, skipped 1 duplicate, 1 collided (id matches another server), 1 failed, 1 line could not be read.",
                    dialog.StatusText.Text, StringComparison.Ordinal);
                Assert.Equal(2, dialog.AddedCount);

                tried.Clear();
                storeWorks = true;
                dialog.PasteBox.Text = "clash\nbroken";
                dialog.AddButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

                Assert.True(closed);
                Assert.Equal(new[] { "clash", "broken" }, tried);
                Assert.Equal("Added 4 servers, skipped 1 duplicate", dialog.CountsText());
            }
            finally
            {
                app.Resources.MergedDictionaries.Remove(theme);
                Directory.Delete(dir, recursive: true);
            }

            await Task.CompletedTask;
        });
    }
}
