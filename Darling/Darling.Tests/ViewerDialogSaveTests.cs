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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Threading;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>#12951: a refused save keeps what was typed, and an edit does not overwrite a row that changed under it.</summary>
[Collection("application-theme")]
public sealed class ViewerDialogSaveTests
{
    private const int ServerId = 12951;

    private static AlertRuleEditDialog NewRuleDialog(Func<AlertRuleEditDialog, Task<string?>> save) =>
        new(Array.Empty<RegisteredServer>(), Array.Empty<DarlingTag>(), template: CustomAlertTemplates.All[0], save: save);

    private static AlertRuleEditDialog EditRuleDialog(
        string op, string[] scope, IReadOnlyList<RegisteredServer> servers, Func<AlertRuleEditDialog, Task<string?>>? save = null)
    {
        var definition = new JsonObject
        {
            ["metric"] = new JsonObject { ["source"] = "wait_stats", ["measure"] = "wait_time_ms", ["aggregate"] = "sum", ["hours"] = 1 },
            ["predicate"] = new JsonObject { ["op"] = op, ["warnThreshold"] = 100 },
            ["scope"] = new JsonObject { ["mode"] = "servers", ["servers"] = new JsonArray(scope.Select(s => (JsonNode)s).ToArray()) },
        };
        var saved = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        return new(servers, Array.Empty<DarlingTag>(), new CustomAlertRule(7, "rule", definition.ToJsonString(), null, true, 1, saved, saved, null), save: save);
    }

    /// <summary>#13492: the form shows display names and saves stored names, and an entry that names no one server stays.</summary>
    [Fact]
    public void ARuleSavedWithADisplayName_OpensOnThatServer_AndSavesItsStoredName()
    {
        RegisteredServer[] servers = [new(1, "host-a", "Sales"), new(2, "host-b", "Twin"), new(3, "host-c", "Twin"), new(4, "host-d", "Billing")];
        string[] scope = ["Sales", "HOST-D", "Twin", "gone"];
        StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            string? json = null;
            var dialog = EditRuleDialog("ge", scope, servers, d =>
            {
                json = d.DefinitionJson;
                return Task.FromResult<string?>("not closed");
            });
            var list = (ListBox)dialog.FindName("ServerList");
            Assert.Contains(list.SelectedItems.Cast<AlertRuleServerChoice>(), c => c is { StoredName: "host-a", Label: "Sales" });

            ClickSave(dialog);

            Assert.Equal(new[] { "host-a", "host-d", "Twin", "gone" }, AlertRuleEditorModel.Load(json!)!.Servers);
            dialog.Close();
        });

        Assert.Equal("Sales, Billing", AlertRuleEditorModel.DescribeServers(servers, ["Sales", "HOST-D"]));
        Assert.NotEqual("Twin, gone", AlertRuleEditorModel.DescribeServers(servers, ["Twin", "gone"]));
    }

    /// <summary>#13492: a stored operator is read as what it means, and one the form does not know is shown as stored.</summary>
    [Theory]
    [InlineData("<", "lt")]
    [InlineData("<=", "le")]
    [InlineData(">", "gt")]
    [InlineData(">=", "ge")]
    [InlineData("near", "near")]
    public void AStoredOperator_IsNotReplaced(string stored, string shown)
    {
        StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            var dialog = EditRuleDialog(stored, ["host-a"], [new(1, "host-a", "host-a")]);
            Assert.Equal(shown, ((ComboBox)dialog.FindName("OpCombo")).SelectedItem);
            dialog.Close();
        });
    }

    /// <summary>#13492: a test answer that arrives after the form changed is not shown beside the new values.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ALateTestAnswer_IsShownOnlyForTheFormItWasAskedFor(bool edited)
    {
        StaTestThread.Run(async () =>
        {
            using var theme = new Theme();
            var answer = new TaskCompletionSource<AlertRuleTestAnswer>();
            var dialog = EditRuleDialog("ge", ["host-a"], [new(1, "host-a", "host-a")]);
            dialog.TestRequest = _ => answer.Task;
            var button = (Button)dialog.FindName("TestButton");
            button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            if (edited)
            {
                ((TextBox)dialog.FindName("WarnBox")).Text = "900";
            }

            answer.SetResult(new AlertRuleTestAnswer("the answer", Array.Empty<AlertRuleTestRow>()));
            await Dispatcher.Yield(DispatcherPriority.Background);
            Assert.True(button.IsEnabled);

            Assert.Equal(edited ? "" : "the answer", ((TextBlock)dialog.FindName("TestText")).Text);
            dialog.Close();
        });
    }

    private static void ClickSave(Window dialog) =>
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

    /// <summary>#12961: each dialog takes a refusal, an exception and a good save in turn, and only the good one closes it.</summary>
    [Theory]
    [InlineData("known pattern")]
    [InlineData("route")]
    [InlineData("mute rule")]
    [InlineData("identity")]
    [InlineData("grant")]
    [InlineData("name")]
    public void AnEditDialog_StaysOpenWithTheReason_UntilTheSaveWorks(string which)
    {
        StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            var pending = new TaskCompletionSource<string?>();
            var saves = 0;
            Task<string?> Save() => ++saves switch
            {
                1 => Task.FromResult<string?>("the store said no"),
                2 => throw new InvalidOperationException("the save broke"),
                _ => pending.Task,
            };
            var (dialog, status) = Filled(which, Save);
            var seen = new List<string>();
            string Now() => $"{dialog.IsVisible} {((TextBlock)dialog.FindName(status)).Visibility} {((TextBlock)dialog.FindName(status)).Text}";
            dialog.ContentRendered += (_, _) =>
            {
                ClickSave(dialog);
                seen.Add(Now());
                ClickSave(dialog);
                seen.Add(Now());
                ClickSave(dialog);
                dialog.Close();
                seen.Add($"{dialog.IsVisible} {((Button)dialog.FindName("SaveButton")).IsEnabled}");
                pending.SetResult(null);
            };
            StaTestThread.PlaceOffScreen(dialog);

            var saved = dialog.ShowDialog();

            Assert.Equal(new[] { "True Visible the store said no", "True Visible the save broke", "True False" }, seen);
            Assert.True(saved);
            Assert.Equal(3, saves);
        });
    }

    /// <summary>A dialog whose own checks pass, with the name of its status line.</summary>
    private static (Window Dialog, string Status) Filled(string which, Func<Task<string?>> save)
    {
        switch (which)
        {
            case "known pattern":
                var pattern = new KnownPatternEditDialog(Array.Empty<(int, string)>()) { Save = save };
                ((ComboBox)pattern.FindName("MetricCombo")).Text = "High CPU";
                ((TextBox)pattern.FindName("NoteBox")).Text = "typed note";
                return (pattern, "StatusText");
            case "route":
                var route = new NotificationRouteEditDialog(null) { Save = save };
                ((TextBox)route.FindName("SmtpRecipientsBox")).Text = "a@example.invalid";
                return (route, "ValidationText");
            case "mute rule":
                var mute = new MuteRuleEditDialog(scheduleSupported: false) { Save = save };
                ((TextBox)mute.FindName("ServerNameBox")).Text = "sql01";
                return (mute, "StatusText");
            case "name":
                var prompt = new TagNameDialog("Add person", "Display name:") { Save = _ => save() };
                ((TextBox)prompt.FindName("NameBox")).Text = "Example Person";
                return (prompt, "StatusText");
            case "identity":
                var identity = new PersonIdentityDialog("Example Person") { Save = save };
                ((RadioButton)identity.FindName("SlackRadio")).IsChecked = true;
                ((TextBox)identity.FindName("SlackTeamBox")).Text = "T0123ABCD";
                ((TextBox)identity.FindName("SlackUserBox")).Text = "U0123ABCD";
                return (identity, "ErrorText");
            default:
                var grant = new PersonGrantDialog("Example Person", null) { Save = save };
                ((StackPanel)grant.FindName("KindsList")).Children.OfType<CheckBox>().First().IsChecked = true;
                return (grant, "ErrorText");
        }
    }

    /// <summary>#12968: OK on a blank name says what is missing.</summary>
    [Fact]
    public void ABlankName_IsRefusedInTheNamePrompt()
    {
        StaTestThread.Run(() =>
        {
            using var theme = new Theme();
            var saves = 0;
            var prompt = new TagNameDialog("Rename Tag", "New name:", "Reports") { Save = _ => { saves++; return Task.FromResult<string?>(null); } };
            ((TextBox)prompt.FindName("NameBox")).Text = "  ";

            ClickSave(prompt);

            var status = (TextBlock)prompt.FindName("StatusText");
            Assert.Equal(("A name is required.", Visibility.Visible, 0), (status.Text, status.Visibility, saves));
            prompt.Close();
        });
    }

    [Fact]
    public void AMuteSavedAgainUnderAnEditedServerName_DropsTheAlertsServerId()
    {
        var context = new AlertMuteContext { ServerId = 7, ServerName = "sql01", MetricName = "High CPU" };
        var rule = new MuteRule { ServerName = "sql01", MetricName = "High CPU" };
        AlertsHistoryTab.ScopeToRowServer(rule, context);
        Assert.Equal(7, rule.ServerId);

        rule.ServerName = "sql02";
        AlertsHistoryTab.ScopeToRowServer(rule, context);
        Assert.Null(rule.ServerId);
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
