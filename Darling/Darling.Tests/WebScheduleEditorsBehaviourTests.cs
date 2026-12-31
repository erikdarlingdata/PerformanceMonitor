/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The web's Database States and Collector Schedules editors (#12805): the shipped page is run by node
/// (<c>web-schedule-editors-harness.mjs</c>), and the write routes are asked on a test host. The live tests are #1776 own-store.
/// </summary>
/* #1776 own-store: each live test makes its own database. */
public sealed class WebScheduleEditorsBehaviourTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-schedule-editors-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the schedule editors harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the schedule editors harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Texts(JsonElement list) => list.EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void DatabaseStates_DrawsTheGrid_SavesTheChangedState_AndResets()
    {
        var page = Run("states");

        Assert.Equal(["Database", "Last Known State", "Expected State", "Source", ""], Texts(page.GetProperty("headers")));
        Assert.Equal(["Sales", "RESTORING"], Texts(page.GetProperty("cells")));
        Assert.Equal("ONLINE", page.GetProperty("expected").GetString());

        var sent = page.GetProperty("sent").EnumerateArray().ToArray();
        Assert.Equal(2, sent.Length);
        Assert.Equal("{\"server_name\":\"SRV1\",\"database_name\":\"Sales\",\"expected_state\":\"RESTORING\"}", sent[0].GetProperty("body").GetRawText());
        Assert.Equal("{\"server_name\":\"SRV1\",\"database_name\":\"Sales\",\"reset\":true}", sent[1].GetProperty("body").GetRawText());
    }

    /// <summary>#14104: two servers with one display name are two choices on both tabs, and a save goes to the picked one.</summary>
    [Fact]
    public void TwoServersWithOneDisplayName_AreTwoChoices_AndASaveGoesToThePickedOne()
    {
        var page = Run("samename");

        foreach (var tab in new[] { "states", "schedules" })
        {
            var options = page.GetProperty(tab).EnumerateArray().Where(static o => o.GetProperty("value").GetString() != "").ToArray();
            Assert.Equal(["sql-a", "sql-b"], options.Select(static o => o.GetProperty("value").GetString()!).Order());
            Assert.Equal(2, options.Select(static o => o.GetProperty("text").GetString()).Distinct().Count());
            Assert.All(options, static o => Assert.Contains("Orders", o.GetProperty("text").GetString(), StringComparison.Ordinal));
        }

        Assert.Equal(["sql-b", "sql-b"], page.GetProperty("sent").EnumerateArray().Select(static s => s.GetProperty("body").GetProperty("server_name").GetString()!));

        var picked = page.GetProperty("states").EnumerateArray().Single(static o => o.GetProperty("value").GetString() == "sql-b").GetProperty("text").GetString()!;
        Assert.Contains(page.GetProperty("left").EnumerateArray(), o => o.GetProperty("value").GetString() == "sql-b" && o.GetProperty("text").GetString() == picked);
        Assert.Contains(Texts(page.GetProperty("leftStrips")), s => s.Contains(picked, StringComparison.Ordinal));
        Assert.Equal(2, page.GetProperty("replaced").EnumerateArray().Select(static o => o.GetProperty("text").GetString()).Distinct().Count());
    }

    /// <summary>#14104: a write refuses a name that is one server's address and another's display name, so a save sends the name only the picked one has.</summary>
    [Fact]
    public void AServerWhoseAddressIsAnothersDisplayName_IsSavedUnderItsOwnDisplayName() =>
        Assert.Equal(["Prod"], Run("takenname").GetProperty("sent").EnumerateArray().Select(static s => s.GetProperty("body").GetProperty("server_name").GetString()!));

    /// <summary>#14104: a server list that could not be read because the session ended is not drawn as a list with no servers.</summary>
    [Fact]
    public void DatabaseStates_AnExpiredSession_IsNotDrawnAsNoServers()
    {
        var page = Run("expired");

        Assert.NotEqual("", page.GetProperty("noServers").GetString());
        Assert.NotEqual(page.GetProperty("noServers").GetString(), page.GetProperty("expired").GetString());
    }

    [Fact]
    public void DatabaseStates_ADatabaseWithNoExpectedState_ShowsNoState_AndCanGetItsCurrentOne()
    {
        var page = Run("pending");

        Assert.Equal("", page.GetProperty("shown").GetString());
        var choices = page.GetProperty("choices");
        Assert.Contains("", Texts(choices.GetProperty("Sales")));
        Assert.DoesNotContain("", Texts(choices.GetProperty("Learned")));
        Assert.Equal(0, page.GetProperty("sentAfterPutBack").GetInt32());
        var sent = Assert.Single(page.GetProperty("sent").EnumerateArray());
        Assert.Equal("{\"server_name\":\"SRV1\",\"database_name\":\"Sales\",\"expected_state\":\"RESTORING\"}", sent.GetProperty("body").GetRawText());
    }

    [Fact]
    public void CollectorSchedules_OneServersDatabases_TellNoListFromTheSharedList_AndSendOnlyTouchedCells()
    {
        var page = Run("databases");

        const string Read = "{\"wait_stats\":\"shared:app, crm\",\"query_store\":\"own:own\",\"query_stats\":\"own:\",\"file_io\":\"shared:app, crm\"}";
        Assert.Equal(Read, page.GetProperty("read").GetRawText());
        Assert.Equal(Read, page.GetProperty("putBack").GetRawText());
        Assert.Equal(0, page.GetProperty("sentAfterPutBack").GetInt32());
        Assert.Equal("{\"wait_stats\":\"own:\",\"query_store\":\"shared:app, crm\",\"query_stats\":\"own:\",\"file_io\":\"shared:app, crm\"}",
            page.GetProperty("edited").GetRawText());
        var sent = Assert.Single(page.GetProperty("sent").EnumerateArray());
        Assert.Equal("{\"server_name\":\"SRV1\",\"changes\":[{\"collector\":\"wait_stats\",\"databases\":\"\"},{\"collector\":\"query_store\",\"databases\":null}]}",
            sent.GetProperty("body").GetRawText());
    }

    [Fact]
    public void CollectorSchedules_SendsOnlyTheChangedCell_FiltersDisabled_AndAsksBeforeApplyingToAll()
    {
        var page = Run("schedules");

        Assert.Equal(["query_store"], Texts(page.GetProperty("shown")));
        var sent = page.GetProperty("sent").EnumerateArray().ToArray();
        Assert.Equal(2, sent.Length);
        Assert.Equal("{\"changes\":[{\"collector\":\"wait_stats\",\"frequency_minutes\":5}]}", sent[0].GetProperty("body").GetRawText());
        Assert.Equal("/api/collector-schedules/apply-default-to-all", sent[1].GetProperty("url").GetString());
        Assert.StartsWith("Reset EVERY server to the fleet-wide default schedule?", Assert.Single(Texts(page.GetProperty("asked"))), StringComparison.Ordinal);
    }

    [Fact]
    public void APageThatCannotWrite_ShowsTheListsAndTheSentence_WithNoEditControls()
    {
        var page = Run("readonly");

        Assert.Equal(0, page.GetProperty("controls").GetInt32());
        foreach (var (tab, row) in new[] { ("states", "Sales"), ("schedules", "wait_stats") })
        {
            Assert.Contains("No writes here.", page.GetProperty(tab).GetString(), StringComparison.Ordinal);
            Assert.Contains(row, page.GetProperty(tab).GetString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public void KeepingFewerDays_AsksFirst_AndSendsNothingWhenDeclined()
    {
        var page = Run("shorter");

        Assert.Equal(0, page.GetProperty("sentAfterNo").GetInt32());
        Assert.Single(page.GetProperty("sent").EnumerateArray());
        Assert.Equal("Keep 7 days of wait_stats? Older data is deleted at the next daily purge.", Texts(page.GetProperty("asked"))[0]);
    }

    /* #13424: a server_config run time with no frequency, and a server's hourly frequency under a run time for all servers. */
    [Fact]
    public void CollectorSchedules_ShowsTheTimesTheServiceUses()
    {
        DarlingCliCommands.CollectorScheduleReadbackRow[] rows = [new(1, "database_config", 60, null, null, null, "SRV1")];
        DarlingCliCommands.CollectorRunTimeReadbackRow[] times = [new(null, "server_config", 180, null), new(null, "database_config", 180, null)];
        var stored = CollectorScheduleResolver.MergeRunTimes(
            [new ScheduleOverride(1, "database_config", 60, null, null)],
            [new RunTimeOverride(null, "server_config", 180), new RunTimeOverride(null, "database_config", 180)]);

        /* Server 2 has no row of its own, so it runs the all-servers schedule. */
        foreach (var (scope, server) in new (int?, int)[] { (1, 1), (2, 2), (null, 2) })
        {
            var page = DarlingWebEndpoints.EffectiveSchedules(rows, times, scope)["collectors"]!.AsArray();
            foreach (var shown in page)
            {
                var name = shown!["collector"]!.GetValue<string>();
                var runs = CollectorScheduleResolver.ResolveSchedule(name, server, stored);
                Assert.Equal(
                    (name, runs.Enabled, runs.FrequencyMinutes, runs.RunAtMinute is null ? "" : "03:00"),
                    (name, shown["enabled"]!.GetValue<bool>(), shown["frequency_minutes"]!.GetValue<int>(), shown["run_at"]!.GetValue<string>()));
            }
        }
    }

    private static async Task<WebApplication> HostAsync(NpgsqlDataSource store, bool canEdit, bool managedStore = false)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        var app = builder.Build();
        app.Use((context, next) =>
        {
            context.Items[DarlingWebSeat.HttpContextItemKey] = new DarlingWebSeat("vi", canEdit);
            return next(context);
        });
        DarlingWebEndpoints.MapScheduleAndStateEditors(app, store, NullLogger.Instance, managedStore);
        await app.StartAsync(TestContext.Current.CancellationToken);
        return app;
    }

    private static async Task<(HttpStatusCode Status, string Body)> SendAsync(WebApplication app, HttpMethod method, string url, string json)
    {
        using var client = app.GetTestClient();
        using var request = new HttpRequestMessage(method, url) { Content = new StringContent(json, Encoding.UTF8, "application/json") };
        using var response = await client.SendAsync(request, TestContext.Current.CancellationToken);
        return (response.StatusCode, await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
    }

    private static NpgsqlDataSource Unreachable() => NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=none;Database=none");

    /* The store cannot be reached, so an answer other than 500 shows the request never got to it. */
    [Fact]
    public async Task ARefusedWrite_IsAnsweredBeforeTheStoreIsAsked()
    {
        await using var store = Unreachable();
        await using var off = await HostAsync(store, canEdit: true, managedStore: true);
        var (status, body) = await SendAsync(off, HttpMethod.Put, "/api/database-states", "{\"server_name\":\"X\",\"database_name\":\"d\",\"reset\":true}");
        Assert.Equal(HttpStatusCode.Forbidden, status);
        Assert.Contains("\"admin_writes_off\"", body, StringComparison.Ordinal);

        await using var on = await HostAsync(store, canEdit: true);
        foreach (var (method, url, json, said) in new[]
        {
            (HttpMethod.Put, "/api/collector-schedules", "{\"changes\":[],\"server_name\":\"" + new string('a', 70_000) + "\"}", "64 KB"),
            (HttpMethod.Put, "/api/collector-schedules", "{\"changes\":[" + string.Join(",", System.Linq.Enumerable.Repeat("{}", 1001)) + "]}", "1000"),
            (HttpMethod.Post, "/api/collector-schedules/reset", "{\"server\":\"X\"}", "Unknown field: server."),
            (HttpMethod.Post, "/api/collector-schedules/apply-default-to-all", "{\"server_name\":\"X\"}", "Unknown field: server_name."),
            (HttpMethod.Post, "/api/collector-schedules/reset", "{\"server_name\":5}", "server_name must be a string."),
        })
        {
            var (refused, text) = await SendAsync(on, method, url, json);
            Assert.Equal(HttpStatusCode.BadRequest, refused);
            Assert.Contains(said, text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task AStoreThatDoesNotAnswer_IsNotDescribedToTheReader()
    {
        await using var store = Unreachable();
        await using var app = await HostAsync(store, canEdit: false);
        foreach (var route in new[] { "/api/collector-schedules?server_name=one", "/api/database-states?server_name=one" })
        {
            var (status, body) = await SendAsync(app, HttpMethod.Get, route, "");
            Assert.Equal(HttpStatusCode.InternalServerError, status);
            Assert.DoesNotContain("127.0.0.1", body, StringComparison.Ordinal);
            Assert.DoesNotContain("registry", body, StringComparison.Ordinal);
        }
    }

    /* A migrated store with one server, SRV1. */
    private static async Task<NpgsqlDataSource> SeededStoreAsync(ScratchPostgres scratch)
    {
        var ct = TestContext.Current.CancellationToken;
        await using (var owner = new NpgsqlConnection(scratch.ConnectionString))
        {
            await owner.OpenAsync(ct);
            await PgMigrations.MigrateAsync(owner, ct);
        }

        var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var seed = store.CreateCommand(
            "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES (1, 'SRV1', 'SRV1', TRUE, 16, now(), now())");
        await seed.ExecuteNonQueryAsync(ct);
        return store;
    }

    [Fact]
    public async Task ResettingADatabaseThatIsNotListed_Is404()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString), "DARLING_TEST_PG is not set.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var store = await SeededStoreAsync(scratch);
        await using var app = await HostAsync(store, canEdit: true);
        var (status, body) = await SendAsync(app, HttpMethod.Put, "/api/database-states", "{\"server_name\":\"SRV1\",\"database_name\":\"nope\",\"reset\":true}");
        Assert.True(status == HttpStatusCode.NotFound, status + " " + body);
    }

    /* #13423: the page keeps the edits of a server that is gone, and another server's name can contain its name. */
    [Fact]
    public async Task APartOfAServerName_ReadsAndChangesNothing()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString), "DARLING_TEST_PG is not set.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var store = await SeededStoreAsync(scratch);
        await using (var seed = store.CreateCommand("""
            INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby)
            VALUES (1, (now() AT TIME ZONE 'UTC'), 1, 'SRV1', 'app', 5, 'ONLINE', false);
            INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES (1, 'wait_stats', 7, true);
            """))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var app = await HostAsync(store, canEdit: true);
        var answers = new List<string>();
        foreach (var (method, url, json) in new[]
        {
            (HttpMethod.Get, "/api/database-states?server_name=SRV", ""),
            (HttpMethod.Get, "/api/collector-schedules?server_name=SRV", ""),
            (HttpMethod.Put, "/api/database-states", "{\"server_name\":\"SRV\",\"database_name\":\"app\",\"expected_state\":\"OFFLINE\"}"),
            (HttpMethod.Put, "/api/database-states", "{\"server_name\":\"SRV\",\"database_name\":\"app\",\"reset\":true}"),
            (HttpMethod.Put, "/api/collector-schedules", "{\"server_name\":\"SRV\",\"changes\":[{\"collector\":\"wait_stats\",\"frequency_minutes\":9}]}"),
            (HttpMethod.Post, "/api/collector-schedules/reset", "{\"server_name\":\"SRV\"}"),
        })
        {
            answers.Add($"{method} {url} {(int)(await SendAsync(app, method, url, json)).Status}");
        }

        Assert.All(answers, a => Assert.EndsWith(" 400", a, StringComparison.Ordinal));
        await using var stored = store.CreateCommand(
            "SELECT (SELECT count(*) FROM config.database_state_expected) || '/' || (SELECT string_agg(frequency_minutes::text, ',') FROM config.config_collector_schedules)");
        Assert.Equal("0/7", await stored.ExecuteScalarAsync(ct));
    }

    [Fact]
    public async Task OneServer_CanHaveNoDatabaseListUnderASharedOne_AndGoBackToTheSharedOne()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString), "DARLING_TEST_PG is not set.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, TestContext.Current.CancellationToken);
        await using var store = await SeededStoreAsync(scratch);
        await using var app = await HostAsync(store, canEdit: true);

        async Task<JsonElement> SaveAsync(string scope, string databases)
        {
            var (saved, answer) = await SendAsync(app, HttpMethod.Put, "/api/collector-schedules",
                "{" + scope + "\"changes\":[{\"collector\":\"query_store\",\"databases\":" + databases + "}]}");
            Assert.True(saved == HttpStatusCode.OK, saved + " " + answer);
            var (_, body) = await SendAsync(app, HttpMethod.Get, "/api/collector-schedules" + (scope.Length > 0 ? "?server_name=SRV1" : ""), "");
            using var doc = JsonDocument.Parse(body);
            return doc.RootElement.GetProperty("collectors").EnumerateArray().Single(c => c.GetProperty("collector").GetString() == "query_store").Clone();
        }

        const string Server = "\"server_name\":\"SRV1\",";
        Assert.Equal("app, crm", (await SaveAsync("", "\"app, crm\"")).GetProperty("databases").GetString());

        var none = await SaveAsync(Server, "\"\"");
        Assert.Equal("", none.GetProperty("databases").GetString());
        Assert.False(none.GetProperty("databases_inherited").GetBoolean());
        Assert.Equal("app, crm", none.GetProperty("shared_databases").GetString());

        var shared = await SaveAsync(Server, "null");
        Assert.Equal("app, crm", shared.GetProperty("databases").GetString());
        Assert.True(shared.GetProperty("databases_inherited").GetBoolean());

        Assert.Equal("", (await SaveAsync("", "\"\"")).GetProperty("databases").GetString());
        await using var stored = store.CreateCommand("SELECT count(*) FROM config.config_collector_schedules WHERE databases IS NOT NULL");
        Assert.Equal(0L, await stored.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task TheStatesRoute_ListsEveryDatabase_AndTheToolKeepsItsLimit()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString), "DARLING_TEST_PG is not set.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var store = await SeededStoreAsync(scratch);
        await using (var seed = store.CreateCommand("""
            INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby)
            SELECT 1, (now() AT TIME ZONE 'UTC'), 1, 'SRV1', 'db' || n, n, 'ONLINE', false FROM generate_series(1, 501) n
            """))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var app = await HostAsync(store, canEdit: true);
        var (_, route) = await SendAsync(app, HttpMethod.Get, "/api/database-states?server_name=SRV1", "");
        foreach (var (json, count, truncated) in new[]
        {
            (route, 501, false),
            (await DarlingMcpDatabaseStateTools.GetDatabaseStateExpectations(store, "SRV1", null, ct), 500, true),
        })
        {
            using var doc = JsonDocument.Parse(json);
            Assert.Equal((count, truncated), (doc.RootElement.GetProperty("databases").GetArrayLength(), doc.RootElement.GetProperty("truncated").GetBoolean()));
        }
    }

    [Fact]
    public async Task TheWriteRoutes_Answer403ToASignInWithoutTheAdminRole()
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        await using var app = builder.Build();
        app.Use((context, next) =>
        {
            context.Items[DarlingWebSeat.HttpContextItemKey] = new DarlingWebSeat("vi", false);
            return next(context);
        });
        await using var unreachable = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=none;Database=none");
        DarlingWebEndpoints.MapScheduleAndStateEditors(app, unreachable, NullLogger.Instance);
        await app.StartAsync(TestContext.Current.CancellationToken);
        using var client = app.GetTestClient();

        foreach (var (method, url) in new[]
        {
            (HttpMethod.Put, "/api/database-states"), (HttpMethod.Put, "/api/collector-schedules"),
            (HttpMethod.Post, "/api/collector-schedules/reset"), (HttpMethod.Post, "/api/collector-schedules/apply-default-to-all"),
        })
        {
            using var request = new HttpRequestMessage(method, url) { Content = new StringContent("{}", Encoding.UTF8, "application/json") };
            using var response = await client.SendAsync(request, TestContext.Current.CancellationToken);
            Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        }
    }
}
