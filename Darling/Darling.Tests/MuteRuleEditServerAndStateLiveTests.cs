/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>#13493: an edit of a mute rule moves it to the server that was typed and leaves its paused state alone, and a paused rule stays selected.</summary>
[Collection("application-theme")]
public sealed class MuteRuleEditServerAndStateLiveTests
{
    private static MuteRule Rule(string id, int? serverId, string serverName) => new()
    {
        Id = id,
        Enabled = true,
        CreatedAtUtc = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        ServerId = serverId,
        ServerName = serverName,
        MetricName = "High CPU",
        Reason = "noisy",
    };

    private static async Task<MuteRule> ReadAsync(ViewerDataService viewer, string id, CancellationToken ct) =>
        (await viewer.GetMuteRulesAsync(ct)).Single(r => r.Id == id);

    [Fact]
    public async Task AViewerEditOfTheServerName_MovesAnIdKeyedRule_AndOnlyThat()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await viewer.InsertMuteRuleAsync(Rule("keyed", 7, "Old label"), ct);
        await viewer.InsertMuteRuleAsync(Rule("by-name", null, "Seven"), ct);

        async Task<int?> SaveNameAsync(string id, string? name)
        {
            var edited = await ReadAsync(viewer, id, ct);
            var before = edited.Clone();
            edited.ServerName = name;
            await viewer.UpdateMuteRuleAsync(edited, before, ct);
            var saved = await ReadAsync(viewer, id, ct);
            Assert.Equal(name, saved.ServerName);
            return saved.ServerId;
        }

        Assert.Equal(7, await SaveNameAsync("keyed", "Old label"));
        Assert.Equal(8, await SaveNameAsync("keyed", "eight"));
        Assert.Equal(7, await SaveNameAsync("keyed", "srv-7"));
        Assert.Null(await SaveNameAsync("keyed", "Shared"));
        Assert.Null(await SaveNameAsync("by-name", "Eight"));

        await viewer.InsertMuteRuleAsync(Rule("unknown", 7, "Seven"), ct);
        Assert.Null(await SaveNameAsync("unknown", "nobody"));
        await viewer.InsertMuteRuleAsync(Rule("blanked", 7, "Seven"), ct);
        Assert.Null(await SaveNameAsync("blanked", null));
    }

    [Fact]
    public async Task AnEditOfARuleThatChangedSinceItOpened_IsRefused_AndAFreshReadSaves()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        /* A pool of one: an edit that asks for a second connection while it holds the first one times out. */
        await using var first = new ViewerDataService(
            new NpgsqlConnectionStringBuilder(ViewerConnection(scratch)) { MaxPoolSize = 1, Timeout = 3 }.ConnectionString);
        await using var second = new ViewerDataService(ViewerConnection(scratch));
        await first.InsertMuteRuleAsync(Rule("r", 7, "Seven"), ct);
        var opened = await ReadAsync(first, "r", ct);
        var mine = opened.Clone();
        mine.Reason = "mine";

        /* The second person changes only the end time, by the smallest step the store keeps. */
        var expires = new DateTime(2099, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        foreach (var end in new[] { expires, expires.AddTicks(10) })
        {
            opened = await ReadAsync(first, "r", ct);
            var theirs = opened.Clone();
            theirs.ExpiresAtUtc = end;
            await second.UpdateMuteRuleAsync(theirs, opened, ct);
            await Assert.ThrowsAsync<MuteRuleChangedException>(() => first.UpdateMuteRuleAsync(mine, opened, ct));
            var kept = await ReadAsync(first, "r", ct);
            Assert.Equal(("noisy", end), (kept.Reason, kept.ExpiresAtUtc));
        }

        opened = await ReadAsync(first, "r", ct);
        await first.UpdateMuteRuleAsync(mine, opened, ct);
        Assert.Equal("mine", (await ReadAsync(first, "r", ct)).Reason);

        opened = await ReadAsync(first, "r", ct);
        await second.DeleteMuteRuleAsync("r", ct);
        await Assert.ThrowsAsync<MuteRuleChangedException>(() => first.UpdateMuteRuleAsync(mine, opened, ct));
    }

    [Fact]
    public async Task AnEditOpenedBeforeAPause_KeepsTheRulePaused_AndPauseAndResumeStillWrite()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await using var source = NpgsqlDataSource.Create(ViewerConnection(scratch));
        await viewer.InsertMuteRuleAsync(Rule("r", 7, "Seven"), ct);
        var opened = await ReadAsync(viewer, "r", ct);

        await viewer.SetMuteRuleEnabledAsync("r", false, ct);
        var before = opened.Clone();
        opened.Reason = "from the viewer";
        await viewer.UpdateMuteRuleAsync(opened, before, ct);
        var saved = await ReadAsync(viewer, "r", ct);
        Assert.Equal(("from the viewer", false), (saved.Reason, saved.Enabled));

        opened.Reason = "from the service";
        await new PgMuteRuleStore(source).UpdateAsync(opened);
        saved = await ReadAsync(viewer, "r", ct);
        Assert.Equal(("from the service", false), (saved.Reason, saved.Enabled));

        await viewer.SetMuteRuleEnabledAsync("r", true, ct);
        Assert.True((await ReadAsync(viewer, "r", ct)).Enabled);
    }

    [Fact]
    public async Task UpdateMuteRule_WithANewServerName_MovesAnIdKeyedRule_AndItsUndoMovesItBack()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await using var source = NpgsqlDataSource.Create(ViewerConnection(scratch));
        await viewer.InsertMuteRuleAsync(Rule("r", 7, "Seven"), ct);

        var answer = JsonNode.Parse(await DarlingMcpAlertTools.UpdateMuteRule(source, "r", "{\"server_name\":\"Eight\"}"))!;
        Assert.Equal("updated", (string?)answer["status"]);
        Assert.Equal(8, (await ReadAsync(viewer, "r", ct)).ServerId);

        await DarlingMcpAlertTools.UpdateMuteRule(source, "r", (string)answer["undo"]!["arguments"]!["changes_json"]!);
        var undone = await ReadAsync(viewer, "r", ct);
        Assert.Equal(((int?)7, "Seven"), (undone.ServerId, undone.ServerName));

        await DarlingMcpAlertTools.UpdateMuteRule(source, "r", "{\"server_name\":\"nobody\"}");
        Assert.Null((await ReadAsync(viewer, "r", ct)).ServerId);
    }

    /// <summary>The page gets a withheld pattern as the filter's marker and sends that marker back in <c>opened</c>.</summary>
    [Fact]
    public async Task AWebEditOfARuleWithAWithheldPattern_Saves_AndStillRefusesAChangedRule()
    {
        const string pattern = "ALTER LOGIN app WITH PASSWORD = 'first-secret-1'";
        const string otherPattern = "ALTER LOGIN app WITH PASSWORD = 'second-secret-2'";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(ViewerConnection(scratch));
        var store = new PgMuteRuleStore(source);
        var rule = Rule("r", null, "Seven");
        rule.MetricName = "Blocking Detected";
        rule.QueryTextPattern = pattern;
        await store.InsertAsync(rule);

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        await using var app = builder.Build();
        DarlingWebEndpoints.MapAll(app, source, new CollectorRuntimeState(), new CapturingTestLogger());
        await app.StartAsync(ct);
        using var client = app.GetTestClient();

        async Task<JsonNode> OpenAsync()
        {
            var list = JsonNode.Parse(await client.GetStringAsync("/api/read/get_mute_rules?enabled_only=false", ct))!;
            return Assert.Single(list["mute_rules"]!.AsArray())!;
        }

        Task<HttpStatusCode> SaveReasonAsync(JsonNode opened, string reason) => SaveAsync(opened, "reason", reason);

        async Task<HttpStatusCode> SaveAsync(JsonNode opened, string field, string text)
        {
            var body = new JsonObject { [field] = text, ["opened"] = opened.DeepClone() };
            using var content = new StringContent(body.ToJsonString(), Encoding.UTF8, "application/json");
            using var response = await client.PatchAsync("/api/mute-rules/r", content, ct);
            return response.StatusCode;
        }

        async Task<(string?, string?)> StoredAsync()
        {
            var stored = (await DarlingMcpAlertTools.FindRuleAsync(store, "r"))!;
            return (stored.Reason, stored.QueryTextPattern);
        }

        var opened = await OpenAsync();
        Assert.Equal(SensitiveStatements.PlaceholderText, (string?)opened["query_text_pattern"]);
        Assert.Equal(HttpStatusCode.OK, await SaveReasonAsync(opened, "first"));
        Assert.Equal(("first", pattern), await StoredAsync());

        opened = await OpenAsync();
        rule.Reason = "first";
        rule.QueryTextPattern = otherPattern;
        await store.UpdateAsync(rule);
        Assert.Equal(HttpStatusCode.OK, await SaveReasonAsync(opened, "second"));
        Assert.Equal(("second", otherPattern), await StoredAsync());

        opened = await OpenAsync();
        rule.Reason = "someone else's";
        await store.UpdateAsync(rule);
        Assert.Equal(HttpStatusCode.Conflict, await SaveReasonAsync(opened, "third"));
        Assert.Equal(("someone else's", otherPattern), await StoredAsync());

        opened = await OpenAsync();
        Assert.Equal(HttpStatusCode.OK, await SaveAsync(opened, "query_text_pattern", "dbo.Orders"));
        Assert.Equal(HttpStatusCode.Conflict, await SaveAsync(opened, "query_text_pattern", "dbo.Customers"));
        Assert.Equal(("someone else's", "dbo.Orders"), await StoredAsync());
    }

    /// <summary>Server 9 is named Shared today, and so is server 10. The rule holds an earlier name of server 9.
    /// The Viewer stores the name as typed, the tool stores the registered one, in its undo too.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnEditThatTypesTheServersNameOfToday_KeepsItsId_WhenAnotherServerHasThatNameToo(bool inTheViewer)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await using var source = NpgsqlDataSource.Create(ViewerConnection(scratch));

        async Task<JsonNode?> SaveNameAsync(string id, string name)
        {
            if (!inTheViewer)
                return JsonNode.Parse(await DarlingMcpAlertTools.UpdateMuteRule(source, id, $"{{\"server_name\":\"{name}\"}}"));
            var before = await ReadAsync(viewer, id, ct);
            var edited = before.Clone();
            edited.ServerName = name;
            await viewer.UpdateMuteRuleAsync(edited, before, ct);
            return null;
        }

        foreach (var name in new[] { "shared", "SRV-9" })
        {
            await viewer.InsertMuteRuleAsync(Rule(name, 9, "Old label"), ct);
            var answer = await SaveNameAsync(name, name);
            var saved = await ReadAsync(viewer, name, ct);
            Assert.Equal((inTheViewer ? name : "Shared", (int?)9), (saved.ServerName, saved.ServerId));

            if (answer is not null)
            {
                await DarlingMcpAlertTools.UpdateMuteRule(source, name, (string)answer["undo"]!["arguments"]!["changes_json"]!);
                var undone = await ReadAsync(viewer, name, ct);
                Assert.Equal(("Shared", (int?)9), (undone.ServerName, undone.ServerId));
            }
        }

        await viewer.InsertMuteRuleAsync(Rule("other", 7, "Old label"), ct);
        await SaveNameAsync("other", "Shared");
        Assert.Null((await ReadAsync(viewer, "other", ct)).ServerId);
    }

    [Fact]
    public async Task PausingARule_InAListSortedByStatus_KeepsThatRuleSelected()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var viewer = new ViewerDataService(ViewerConnection(scratch));
        await viewer.InsertMuteRuleAsync(Rule("a", 7, "Seven"), ct);
        await viewer.InsertMuteRuleAsync(Rule("b", 8, "Eight"), ct);

        StaTestThread.Run(async () =>
        {
            var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
            Application.Current!.Resources.MergedDictionaries.Add(theme);
            var window = new MuteRulesWindow(viewer);
            try
            {
                StaTestThread.ShowOffScreen(window);
                var grid = (DataGrid)window.FindName("RulesGrid");
                await TestWait.UntilAsync(() => grid.Items.Count == 2, "the rules to load", TimeSpan.FromSeconds(30), ct);
                grid.Items.SortDescriptions.Add(new SortDescription(nameof(MuteRuleViewRow.StatusDisplay), ListSortDirection.Ascending));
                grid.SelectedIndex = 0;
                var paused = ((MuteRuleViewRow)grid.SelectedItem).Rule.Id;

                ((Button)window.FindName("ToggleButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                await TestWait.UntilAsync(() => grid.SelectedItem is MuteRuleViewRow && grid.Items.Cast<MuteRuleViewRow>().Any(r => !r.Rule.Enabled),
                    "the paused rule to load and a rule to be selected", TimeSpan.FromSeconds(30), ct);

                Assert.Equal(1, grid.SelectedIndex);
                Assert.Equal((paused, false), (((MuteRuleViewRow)grid.SelectedItem).Rule.Id, ((MuteRuleViewRow)grid.SelectedItem).Rule.Enabled));
            }
            finally
            {
                window.Close();
                Application.Current!.Resources.MergedDictionaries.Remove(theme);
            }
        });
    }

    private static string ViewerConnection(ScratchPostgres scratch) =>
        new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;

    /// <summary>Servers 7 and 8 have a display name of their own. 9 and 10 share one.</summary>
    private static async Task<ScratchPostgres> MigratedStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live mute rule edit tests.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(ViewerConnection(scratch));
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        await using var command = new NpgsqlCommand(
            "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT (id) DO NOTHING; "
            + "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) "
            + "VALUES (7, 'srv-7', 'Seven', TRUE, 15, now(), now()), (8, 'srv-8', 'Eight', TRUE, 15, now(), now()), "
            + "(9, 'srv-9', 'Shared', TRUE, 15, now(), now()), (10, 'srv-10', 'Shared', TRUE, 15, now(), now())", connection);
        await command.ExecuteNonQueryAsync(ct);
        return scratch;
    }
}
