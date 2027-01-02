/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls.Primitives;
using Darling.Tests;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12972: a failed save of a server leaves the live server, servers.json and the stored credential as they were.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class ServerManagerFailedSaveTests : IDisposable
{
    private static readonly string s_refusedPassword = new('x', CredentialStore.MaxSecretLength + 1);
    private readonly string _dir = DialogWalkTestHost.ScratchDir("ServerFailedSave");

    private string ServersFile => Path.Combine(_dir, "servers.json");

    public void Dispose()
    {
        File.SetAttributes(ServersFile, FileAttributes.Normal);
        DialogWalkTestHost.Delete(_dir);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AFailedAdd_CanBeRepeated(bool fileRefuses)
    {
        var manager = new ServerManager(_dir);
        var before = File.ReadAllText(ServersFile);
        if (fileRefuses)
            File.SetAttributes(ServersFile, FileAttributes.ReadOnly);

        Assert.ThrowsAny<Exception>(() => manager.AddServer(Sql01(), "monitor", fileRefuses ? "made-up-1" : s_refusedPassword));

        Assert.Empty(manager.GetAllServers());
        Assert.Equal(before, File.ReadAllText(ServersFile));

        File.SetAttributes(ServersFile, FileAttributes.Normal);
        manager.AddServer(Sql01(), "monitor", "made-up-1");
        Assert.Single(new ServerManager(_dir).GetAllServers());
    }

    [Fact]
    public void AnEditWhosePasswordIsRefused_PutsTheFileAndTheCredentialBack()
    {
        var manager = new ServerManager(_dir);
        var live = Sql01();
        manager.AddServer(live, "monitor", "made-up-1");
        var before = File.ReadAllText(ServersFile);

        var edited = live.CopyForEdit();
        edited.DisplayName = "Renamed";
        Assert.Throws<InvalidOperationException>(() => manager.UpdateServer(edited, "other", s_refusedPassword));

        Assert.Equal("sql01", manager.GetServerById(live.Id)!.DisplayName);
        Assert.Equal(before, File.ReadAllText(ServersFile));
        Assert.Equal(("monitor", "made-up-1"), manager.CredentialService.GetCredential(live.Id));
    }

    /// <summary>Every setting that servers.json holds reaches the object a collector took before the edit.</summary>
    [Fact]
    public void AGoodEdit_ReachesTheObjectCollectorsHold()
    {
        var manager = new ServerManager(_dir);
        var held = Sql01();
        manager.AddServer(held, "monitor", "made-up-1");

        var edited = new ServerConnection
        {
            Id = held.Id, ServerName = "sql02", DisplayName = "Renamed", AuthenticationType = AuthenticationTypes.ServicePrincipal,
            AzureClientId = "client", AzureTenantId = "tenant", ManagedIdentityClientId = "identity", CredentialProfileId = "profile",
            Description = "text", CreatedDate = new DateTime(2026, 1, 2), LastConnected = new DateTime(2026, 1, 3), IsFavorite = true,
            IsEnabled = false, EncryptMode = "Strict", TrustServerCertificate = true, MonthlyCostUsd = 12m,
            AlertDeliveryModeOverride = PerformanceMonitor.Notifications.AlertNotificationMode.Summary, DatabaseName = "db1", UtilityDatabase = "db2",
            ReadOnlyIntent = true, MultiSubnetFailover = true, QueryStoreReplica = "sql03", ExcludedDatabases = ["a"],
            XeSessionDatabases = ["b"], ViewFilterDatabases = ["c"]
        };
        manager.UpdateServer(edited, "client", "made-up-2");

        Assert.Same(held, manager.GetServerById(held.Id));
        Assert.Equal(System.Text.Json.JsonSerializer.Serialize(edited), System.Text.Json.JsonSerializer.Serialize(held));
    }

    /// <summary>The edit window leaves the live server alone when servers.json refuses the write, and a second Save goes through.</summary>
    [Fact]
    public void TheEditWindow_LeavesTheLiveServerAlone_WhenTheFileRefuses()
    {
        var manager = new ServerManager(_dir);
        var live = new ServerConnection { ServerName = "sql01", DisplayName = "sql01", IsEnabled = false };
        manager.AddServer(live);
        var profiles = new ProfileManager(manager);

        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var dialog = new AddServerDialog(manager, profiles, live);
            try
            {
                dialog.ServerNameBox.Text = "sql02";
                dialog.SqlAuthRadio.IsChecked = true;
                dialog.UsernameBox.Text = "monitor";
                dialog.PasswordBox.Password = "made-up-1";
                File.SetAttributes(ServersFile, FileAttributes.ReadOnly);
                dialog.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

                Assert.StartsWith("Error: ", dialog.StatusText.Text);
                Assert.Equal("sql02", dialog.ServerNameBox.Text);
                Assert.Equal("sql01", live.ServerName);
                Assert.Equal(AuthenticationTypes.Windows, live.AuthenticationType);

                File.SetAttributes(ServersFile, FileAttributes.Normal);
                dialog.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

                Assert.Equal("sql02", live.ServerName);
                Assert.Equal("made-up-1", manager.CredentialService.GetCredential(live.Id)?.Password);
            }
            finally
            {
                dialog.Close();
            }

            return true;
        }));
    }

    /// <summary>#14260: the edit window refuses to save over a change made while it was open, and a window opened afterwards saves.</summary>
    [Fact]
    public void TheEditWindow_RefusesAServerThatChangedWhileItWasOpen()
    {
        var manager = new ServerManager(_dir);
        var live = new ServerConnection { ServerName = "sql01", DisplayName = "sql01", IsEnabled = false };
        manager.AddServer(live);

        InEditWindow(manager, live, dialog =>
        {
            var second = live.CopyForEdit();
            second.MonthlyCostUsd = 12m;
            manager.UpdateServer(second);

            dialog.DescriptionTextBox.Text = "typed";
            dialog.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

            Assert.Equal(12m, live.MonthlyCostUsd);
            Assert.NotEqual("typed", live.Description);
            Assert.NotEqual("", dialog.StatusText.Text);
            Assert.Equal("typed", dialog.DescriptionTextBox.Text);
        });

        InEditWindow(manager, live, dialog =>
        {
            dialog.DescriptionTextBox.Text = "typed";
            dialog.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
        });
        Assert.Equal((12m, "typed"), (live.MonthlyCostUsd, live.Description));
    }

    /// <summary>#14260: what Lite itself writes to an entry, and lists the window does not show, do not make the open edit stale.</summary>
    [Fact]
    public void TheEditWindow_SavesWhenOnlySettingsItDoesNotEditChanged()
    {
        var manager = new ServerManager(_dir);
        var live = new ServerConnection { ServerName = "sql01", DisplayName = "sql01", IsEnabled = false };
        manager.AddServer(live);

        InEditWindow(manager, live, dialog =>
        {
            manager.UpdateLastConnected(live.Id);
            var second = live.CopyForEdit();
            second.ExcludedDatabases = ["db1"];
            manager.UpdateServer(second);

            dialog.DescriptionTextBox.Text = "typed";
            dialog.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
        });

        Assert.Equal("typed", live.Description);
        Assert.Equal(new[] { "db1" }, live.ExcludedDatabases);
    }

    /// <summary>An edit window closed while the mute rules move still says that they kept the old id, without the closed window as its owner.</summary>
    [Fact]
    public async Task TheEditWindow_ClosedWhileTheMuteRulesMove_StillSaysThatTheyDidNotMove()
    {
        var manager = new ServerManager(_dir);
        var live = new ServerConnection { ServerName = "sql01", DisplayName = "sql01", IsEnabled = false };
        manager.AddServer(live);
        var store = new HeldMuteRuleStore();
        store.Rules.Add(new MuteRule { Id = "r1", Enabled = true, ServerId = RemoteCollectorService.GetServerId(live) });
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());
        await service.LoadAsync();
        manager.MuteRules = service;

        var shown = new List<(bool NoOwner, string Text)>();
        var previous = PendingRestoreNotice.Show;
        PendingRestoreNotice.Show = (owner, message, _) => shown.Add((owner is null, message));
        try
        {
            InEditWindow(manager, live, dialog => StaTestThread.WithDispatcherContext(() =>
            {
                dialog.ServerNameBox.Text = "sql02";
                dialog.SqlAuthRadio.IsChecked = true;
                dialog.UsernameBox.Text = "monitor";
                dialog.PasswordBox.Password = "made-up-1";
                dialog.SaveButton.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                dialog.Close();
                Assert.Empty(shown);

                store.Release.SetException(new InvalidOperationException("the store is locked"));
                TestWait.WaitUntil(() =>
                {
                    StaTestThread.WaitForIdle(dialog.Dispatcher, StaTestThread.IdleLimit);
                    return shown.Count > 0;
                }, TimeSpan.FromSeconds(30));
                Assert.True(dialog.EditSaved);
            }));
        }
        finally
        {
            PendingRestoreNotice.Show = previous;
        }

        Assert.Equal("sql02", live.ServerName);
        Assert.Equal((true, PendingRestoreNotice.MuteMoveFailedText), Assert.Single(shown));
    }

    /// <summary>A mute rule store whose rule update waits until the test ends it.</summary>
    private sealed class HeldMuteRuleStore : IMuteRuleStore
    {
        public List<MuteRule> Rules { get; } = [];
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<MuteRule>>(Rules);
        public Task InsertAsync(MuteRule rule) => Task.CompletedTask;
        public Task UpdateAsync(MuteRule rule) => Release.Task;
        public Task SetEnabledAsync(string ruleId, bool enabled) => Task.CompletedTask;
        public Task DeleteAsync(string ruleId) => Task.CompletedTask;
        public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds) => Task.CompletedTask;
    }

    private static void InEditWindow(ServerManager manager, ServerConnection live, Action<AddServerDialog> act) =>
        StaTestThread.Run(() => DialogWalkTestHost.WithTheme(() =>
        {
            var dialog = new AddServerDialog(manager, new ProfileManager(manager), live);
            try
            {
                act(dialog);
            }
            finally
            {
                dialog.Close();
            }

            return true;
        }));

    [Fact]
    public void ADeleteTheFileRefuses_KeepsTheServer()
    {
        var manager = new ServerManager(_dir);
        var server = Sql01();
        manager.AddServer(server, "monitor", "made-up-1");
        File.SetAttributes(ServersFile, FileAttributes.ReadOnly);

        Assert.ThrowsAny<Exception>(() => manager.DeleteServer(server.Id));

        Assert.Same(server, Assert.Single(manager.GetAllServers()));
        Assert.Equal("made-up-1", manager.CredentialService.GetCredential(server.Id)?.Password);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ADatabaseListTheFileRefuses_KeepsTheSavedList(bool xeSessionsMode)
    {
        var manager = new ServerManager(_dir);
        var server = Sql01();
        server.ExcludedDatabases = ["kept"];
        server.XeSessionDatabases = ["kept"];
        manager.AddServer(server, "monitor", "made-up-1");
        File.SetAttributes(ServersFile, FileAttributes.ReadOnly);

        Assert.ThrowsAny<Exception>(() => PerformanceMonitorLite.Windows.ExcludedDatabasesDialog.PersistSelection(manager, server, ["typed"], xeSessionsMode));

        Assert.Equal(["kept"], server.ExcludedDatabases);
        Assert.Equal(["kept"], server.XeSessionDatabases);
    }

    private static ServerConnection Sql01() => new() { ServerName = "sql01", DisplayName = "sql01", AuthenticationType = AuthenticationTypes.SqlServer };
}
