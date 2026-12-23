/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>#12951: a refused save keeps what was typed, and an edit does not overwrite a row that changed under it.</summary>
[Collection("application-theme")]
public sealed class ViewerDialogSaveTests
{
    private const int ServerId = 12951;

    private static AlertRuleEditDialog NewRuleDialog(Func<AlertRuleEditDialog, Task<string?>> save) =>
        new(Array.Empty<string>(), Array.Empty<DarlingTag>(), template: CustomAlertTemplates.All[0], save: save);

    private static void ClickSave(AlertRuleEditDialog dialog) =>
        ((Button)dialog.FindName("SaveButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ARefusedRuleSave_ShowsWhy_AndKeepsTheDialogAndTheTypedName(bool throws)
    {
        StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            var dialog = NewRuleDialog(_ => throws
                ? throw new InvalidOperationException("the store said no")
                : Task.FromResult<string?>("the store said no"));
            var name = (TextBox)dialog.FindName("NameBox");
            name.Text = "typed name";

            ClickSave(dialog);

            Assert.Equal("the store said no", ((TextBlock)dialog.FindName("StatusText")).Text);
            Assert.True(((Button)dialog.FindName("SaveButton")).IsEnabled);
            Assert.Equal("typed name", name.Text);
            dialog.Close();
        });
    }

    [Fact]
    public void ARuleSaveInFlight_HoldsTheDialogOpen_AndSuccessClosesIt()
    {
        StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            var answer = new TaskCompletionSource<string?>();
            var dialog = NewRuleDialog(_ => answer.Task);
            var enabledDuringSave = true;
            var openAfterClose = false;
            dialog.ContentRendered += (_, _) =>
            {
                ClickSave(dialog);
                enabledDuringSave = ((Button)dialog.FindName("SaveButton")).IsEnabled;
                dialog.Close();
                openAfterClose = dialog.IsVisible;
                answer.SetResult(null);
            };
            StaTestThread.PlaceOffScreen(dialog);

            var saved = dialog.ShowDialog();

            Assert.False(enabledDuringSave);
            Assert.True(openAfterClose);
            Assert.True(saved);
        });
    }

    [Fact]
    public async Task AStaleRuleVersion_SaysSomeoneElseSavedFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var template = CustomAlertTemplates.All[0];
        var created = Assert.IsType<CustomAlertRuleResult.Ok>(
            await viewer.CreateCustomAlertRuleAsync("first", null, template.DefinitionJson, false, null, ct)).Rule!;

        var stale = await viewer.UpdateCustomAlertRuleAsync(
            created.Id, "second", null, template.DefinitionJson, false, created.Version + 1, null, ct);
        Assert.Contains("Someone else saved this rule first", AlertRulesWindow.SaveRefusal(stale), StringComparison.Ordinal);

        /* A duplicate name is also a conflict, and keeps the store's own words. */
        var duplicate = await viewer.CreateCustomAlertRuleAsync("first", null, template.DefinitionJson, false, null, ct);
        Assert.Contains("already exists", AlertRulesWindow.SaveRefusal(duplicate), StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnEditOfAServerChangedSinceItWasRead_IsRefused_AndAFreshReadSaves()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await viewer.UpsertMonitoredServerAsync(Row(), ct);
        var opened = (await viewer.GetMonitoredServerAsync(ServerId, ct))!;

        /* The dialog builds the row it saves from the form, so it has to carry what the open read. */
        var built = StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            var dir = Directory.CreateTempSubdirectory("darling-12951-");
            var secrets = new NoSecrets();
            var servers = new ViewerServerStore(Path.Combine(dir.FullName, "servers.json"), secrets);
            var profiles = new ViewerProfileStore(servers, Path.Combine(dir.FullName, "profiles.json"), secrets);
            var dialog = new AddServerDialog(viewer, servers, profiles, opened, isFavorite: false);
            var row = dialog.BuildRowFromForm(out var error, out _);
            Assert.Null(error);
            dialog.Close();
            dir.Delete(recursive: true);
            return row!;
        });

        var other = (await viewer.GetMonitoredServerAsync(ServerId, ct))!;
        other.MonthlyCostUsd = 250m;
        await viewer.UpsertMonitoredServerAsync(other, ct);

        built.Name = "typed";
        await Assert.ThrowsAsync<MonitoredServerChangedException>(() => viewer.UpsertMonitoredServerAsync(built, ct));
        var stored = (await viewer.GetMonitoredServerAsync(ServerId, ct))!;
        Assert.Equal(250m, stored.MonthlyCostUsd);
        Assert.Equal("edited", stored.Name);

        stored.Name = "typed";
        await viewer.UpsertMonitoredServerAsync(stored, ct);
        Assert.Equal("typed", (await viewer.GetMonitoredServerAsync(ServerId, ct))!.Name);
    }

    [Fact]
    public async Task AnEditOfARemovedServer_IsRefused_AndDoesNotAddItAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await viewer.UpsertMonitoredServerAsync(Row(), ct);
        var opened = (await viewer.GetMonitoredServerAsync(ServerId, ct))!;
        await using (var source = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            await using var delete = source.CreateCommand("DELETE FROM config.config_monitored_servers WHERE server_id = 12951");
            Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
        }

        await Assert.ThrowsAsync<MonitoredServerChangedException>(() => viewer.UpsertMonitoredServerAsync(opened, ct));
        Assert.Null(await viewer.GetMonitoredServerAsync(ServerId, ct));
    }

    /// <summary>The app's Dark theme, merged as App.xaml supplies it and taken out again.</summary>
    private sealed class Theme : IDisposable
    {
        private readonly ResourceDictionary _theme = new()
        {
            Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
        };

        public Theme() => Application.Current!.Resources.MergedDictionaries.Add(_theme);

        public void Dispose() => Application.Current!.Resources.MergedDictionaries.Remove(_theme);
    }

    private static MonitoredServerRow Row() => new()
    {
        ServerId = ServerId, Name = "edited", Host = "edited.example.test", Auth = "windows", EncryptMode = "Mandatory",
    };

    private static async Task<ScratchPostgres> MigratedStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live dialog save tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var owner = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(owner);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        return scratch;
    }

    private sealed class NoSecrets : IViewerServerSecretStore
    {
        public void Save(string id, string username, string password) { }
        public (string Username, string Password)? Find(string id) => null;
        public void Delete(string id) { }
    }
}
