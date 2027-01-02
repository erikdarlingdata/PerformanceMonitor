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
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9640: <c>edit_server</c> and <c>set_server_excluded_databases</c> over a temp folder and an in-memory credential store, with a fake connection
/// test, so no real servers.json, host record, credential or SQL Server is touched. Each write is read back through a fresh
/// <see cref="ServerManager"/> over the same folder, which is what the Manage Servers window reads.
/// </summary>
[InMemoryCredentials]
public sealed class McpServerAdminToolsTests : IDisposable
{
    private const string Secret = "not-a-real-secret-value";
    private const string NewSecret = "another-fake-secret-value";
    private readonly string _root = Path.Combine(Path.GetTempPath(), "McpServerAdminToolsTests_" + Guid.NewGuid().ToString("N"));
    private readonly InMemoryCredentialStore _store = new();

    public McpServerAdminToolsTests() => Directory.CreateDirectory(_root);

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); }
        catch (IOException) { /* a temp folder left behind is harmless */ }
    }

    private string HostsFile => Path.Combine(_root, "user", ServerHostBindings.FileName);

    private ServerManager Manager() => new(_root, null, HostsFile, new CredentialService(_store));

    /// <summary>A manager holding a SQL login server and a Windows server, both confirmed for this user.</summary>
    private ServerManager Seeded()
    {
        var manager = Manager();
        var sql = new ServerConnection { ServerName = "sql01", DisplayName = "Orders", AuthenticationType = AuthenticationTypes.SqlServer, EncryptMode = "Mandatory" };
        manager.AddServer(sql, "collector", Secret);
        manager.ConfirmHost(sql);
        var windows = new ServerConnection { ServerName = "sql02", DisplayName = "Billing", AuthenticationType = AuthenticationTypes.Windows, EncryptMode = "Mandatory" };
        manager.AddServer(windows);
        manager.ConfirmHost(windows);
        return manager;
    }

    private sealed class Probe
    {
        public int Calls;
        public string? Failure;
        public string? LastUser;
        public string? LastPassword;
        public string? LastHost;
        public int EngineEdition;
        public Action? DuringTest;

        public Task<string?> RunAsync(ServerConnection server, string? user, string? password, CancellationToken token)
        {
            Calls++;
            DuringTest?.Invoke();
            LastUser = user;
            LastPassword = password;
            LastHost = server.ServerName;
            server.TestedEngineEdition = EngineEdition;
            return Task.FromResult(Failure);
        }
    }

    private static Task<string> Edit(ServerManager manager, string server, string changes, Probe probe) =>
        McpServerAdminTools.EditAsync(manager, server, changes, probe.RunAsync, CancellationToken.None);

    private static JsonObject Parse(string answer) => JsonNode.Parse(answer)!.AsObject();

    private static string Status(string answer) => Parse(answer)["status"]!.GetValue<string>();

    private ServerConnection Reread(string name) => Manager().GetAllServers().Single(s => s.DisplayName == name);

    /// <summary>A manager over a servers.json written as given: a pair saved before the duplicate check, or a hand-edited Id.</summary>
    private ServerManager SeededRaw(params ServerConnection[] servers)
    {
        File.WriteAllText(Path.Combine(_root, "servers.json"), System.Text.Json.JsonSerializer.Serialize(new { Servers = servers }));
        return Manager();
    }

    [Fact]
    public async Task Edit_ThatChangesTheId_SaysHistoryAndTagsStayBehind_AndTellsTheWindow()
    {
        var manager = Seeded();
        var changes = 0;
        var hooks = new McpServerAdminHooks { ServersChanged = () => changes++ };
        Task<string> Call(string server, string json) => McpServerAdminTools.EditAsync(manager, server, json, new Probe().RunAsync, CancellationToken.None, hooks);

        var rename = Parse(await Call("Orders", "{\"display_name\":\"Invoices\"}"));
        Assert.Equal("updated", rename["status"]!.GetValue<string>());
        Assert.Null(rename["note"]);
        Assert.Equal(1, changes);

        var moved = Parse(await Call("Invoices", "{\"read_only_intent\":true,\"password\":\"" + NewSecret + "\"}"));
        Assert.True(moved["status"]!.GetValue<string>() == "updated", moved.ToJsonString());
        Assert.Contains("no history and no tags", moved["note"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(2, changes);
    }

    private static int StoreId(ServerConnection server) =>
        RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

    private static bool Muted(MuteRuleService service, int serverId) =>
        service.IsAlertMuted(new AlertMuteContext { ServerId = serverId, ServerName = "Orders", MetricName = "High CPU" });

    /// <summary>A host edit gives the server a new id, and its mute rules follow it.</summary>
    [Fact]
    public async Task Edit_OfTheHost_MovesTheMuteRules_InMemoryAndInTheStore()
    {
        var manager = Seeded();
        using var duck = new DuckDbInitializer(Path.Combine(_root, "lite.duckdb"));
        await duck.InitializeFromTemplateAsync();
        var service = new MuteRuleService(new DuckDbMuteRuleStore(duck), new AppLoggerAdapter<MuteRuleService>());
        manager.MuteRules = service;
        var oldId = StoreId(Reread("Orders"));
        Assert.True(await service.AddRuleAsync(new MuteRule { ServerId = oldId, ServerName = "Orders" }));

        var answer = await Edit(manager, "Orders", "{\"host\":\"sql09\",\"password\":\"" + NewSecret + "\"}", new Probe());

        Assert.True(Status(answer) == "updated", answer);
        var newId = StoreId(Reread("Orders"));
        Assert.NotEqual(oldId, newId);
        Assert.Equal((true, false), (Muted(service, newId), Muted(service, oldId)));
        await service.LoadAsync();
        Assert.Equal((true, false), (Muted(service, newId), Muted(service, oldId)));
    }

    /// <summary>A mute rule store whose rule update waits until the test lets it go.</summary>
    private sealed class HeldMuteRuleStore : IMuteRuleStore
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<MuteRule>>([]);
        public Task InsertAsync(MuteRule rule) => Task.CompletedTask;
        public Task SetEnabledAsync(string ruleId, bool enabled) => Task.CompletedTask;
        public Task DeleteAsync(string ruleId) => Task.CompletedTask;
        public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds) => Task.CompletedTask;

        public Task UpdateAsync(MuteRule rule)
        {
            Entered.TrySetResult();
            return Release.Task;
        }
    }

    /// <summary>A second save while the first edit's mute rules still move changes the same live entry.</summary>
    [Fact]
    public async Task Edit_AnswersWithItsOwnValues_WhenASecondSaveLandsWhileItsMuteRulesMove()
    {
        var manager = Seeded();
        var held = new HeldMuteRuleStore();
        var service = new MuteRuleService(held, new AppLoggerAdapter<MuteRuleService>());
        manager.MuteRules = service;
        Assert.True(await service.AddRuleAsync(new MuteRule { ServerId = StoreId(Reread("Orders")), ServerName = "Orders" }));

        var first = Edit(manager, "Orders", "{\"host\":\"sql09\",\"password\":\"" + NewSecret + "\"}", new Probe());
        try
        {
            await held.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
            var second = manager.GetAllServers().Single(s => s.DisplayName == "Orders").CopyForEdit();
            second.ServerName = "sql10";
            second.DisplayName = "Invoices";
            manager.UpdateServer(second, "collector", NewSecret);
        }
        finally
        {
            held.Release.TrySetResult();
        }

        var answer = Parse(await first);
        Assert.Equal("sql10", Reread("Invoices").ServerName);
        Assert.Equal(("updated", "sql09", "Orders", "sql09"), (answer["status"]!.GetValue<string>(), answer["server"]!.GetValue<string>(),
            answer["display_name"]!.GetValue<string>(), answer["undo"]!["arguments"]!["server_name"]!.GetValue<string>()));
    }

    /// <summary>A server with a new id leaves its alerts behind under the old one (#14650). Another server that keeps the old id
    /// keeps the alerts too.</summary>
    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 0)]
    public async Task AHostEdit_EndsTheAlertsOfTheOldId_UnlessAnotherServerHasIt(bool twin, int ends)
    {
        var manager = SeededRaw(
            new ServerConnection { Id = "a", ServerName = "sql02", DisplayName = "Orders" },
            new ServerConnection { Id = "b", ServerName = twin ? "sql02" : "sql05", DisplayName = "Other" });
        var ended = new List<(int Id, string Name)>();
        manager.EndServerAlerts = (id, name) => ended.Add((id, name));
        var opened = manager.GetServerById("a")!.CopyForEdit();
        var oldId = StoreId(opened);

        var renamed = opened.CopyForEdit();
        renamed.DisplayName = "Orders 2";
        Assert.True(await ServerEditSave.Persist(manager, renamed, opened, useProfile: false, null, null));
        Assert.Empty(ended);

        opened = manager.GetServerById("a")!.CopyForEdit();
        var moved = opened.CopyForEdit();
        moved.ServerName = "sql09";
        Assert.True(await ServerEditSave.Persist(manager, moved, opened, useProfile: false, null, null));

        Assert.Equal(Enumerable.Repeat((oldId, "Orders 2"), ends), ended);
    }

    /// <summary>No sweep runs for a server that is off, so nothing later would close its alerts.</summary>
    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 0)]
    public async Task TurningAServerOff_EndsItsAlertsOnce_UnlessAnotherEnabledServerHasTheId(bool twin, int ends)
    {
        var manager = SeededRaw(
            new ServerConnection { Id = "a", ServerName = "sql02", DisplayName = "Orders" },
            new ServerConnection { Id = "b", ServerName = "sql02", DisplayName = "Other", IsEnabled = twin });
        var ended = new List<(int Id, string Name)>();
        manager.EndServerAlerts = (id, name) => ended.Add((id, name));
        var opened = manager.GetServerById("a")!.CopyForEdit();
        var id = StoreId(opened);

        var off = opened.CopyForEdit();
        off.IsEnabled = false;
        Assert.True(await ServerEditSave.Persist(manager, off, opened, useProfile: false, null, null));

        opened = manager.GetServerById("a")!.CopyForEdit();
        var renamed = opened.CopyForEdit();
        renamed.DisplayName = "Orders 2";
        Assert.True(await ServerEditSave.Persist(manager, renamed, opened, useProfile: false, null, null));

        Assert.Equal(Enumerable.Repeat((id, "Orders"), ends), ended);
    }

    /// <summary>Two entries for one host share an id, so its rules stay for the one that keeps the host.</summary>
    [Fact]
    public async Task AHostEdit_LeavesTheMuteRules_WhenAnotherServerHasTheOldId()
    {
        var manager = SeededRaw(
            new ServerConnection { Id = "a", ServerName = "sql02", DisplayName = "Orders" },
            new ServerConnection { Id = "b", ServerName = "sql02", DisplayName = "Twin" });
        using var duck = new DuckDbInitializer(Path.Combine(_root, "lite.duckdb"));
        await duck.InitializeFromTemplateAsync();
        var service = new MuteRuleService(new DuckDbMuteRuleStore(duck), new AppLoggerAdapter<MuteRuleService>());
        manager.MuteRules = service;
        var opened = manager.GetServerById("a")!.CopyForEdit();
        var oldId = StoreId(opened);
        Assert.True(await service.AddRuleAsync(new MuteRule { ServerId = oldId }));
        var edited = opened.CopyForEdit();
        edited.ServerName = "sql09";

        Assert.True(await ServerEditSave.Persist(manager, edited, opened, useProfile: false, null, null));

        Assert.Equal("sql09", Reread("Orders").ServerName);
        Assert.True(Muted(service, oldId));
        Assert.False(Muted(service, StoreId(edited)));
    }

    [Fact]
    public async Task Edit_OfTheHost_SaysSo_WhenTheStoreRefusesTheMuteRuleMove_AndTheServerStaysSaved()
    {
        var manager = Seeded();
        using var duck = new DuckDbInitializer(Path.Combine(_root, "lite.duckdb"));
        await duck.InitializeFromTemplateAsync();
        var service = new MuteRuleService(new DuckDbMuteRuleStore(duck), new AppLoggerAdapter<MuteRuleService>());
        manager.MuteRules = service;
        var oldId = StoreId(Reread("Orders"));
        Assert.True(await service.AddRuleAsync(new MuteRule { ServerId = oldId }));
        using (var connection = duck.CreateConnection())
        {
            await connection.OpenAsync();
            using var drop = connection.CreateCommand();
            drop.CommandText = "DROP TABLE config_mute_rules";
            await drop.ExecuteNonQueryAsync();
        }

        var answer = Parse(await Edit(manager, "Orders", "{\"host\":\"sql09\",\"password\":\"" + NewSecret + "\"}", new Probe()));

        Assert.Equal("updated", answer["status"]!.GetValue<string>());
        Assert.Equal("sql09", Reread("Orders").ServerName);
        Assert.Contains("mute rules", answer["note"]!.GetValue<string>(), StringComparison.OrdinalIgnoreCase);
        Assert.True(Muted(service, oldId));
    }

    /// <summary>An edit made elsewhere while the call reads the credential or tests the connection is kept, and the call says so.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Edit_WhenTheServerChangesDuringTheCall_IsRefused_AndTheOtherEditStays(bool duringCredentialRead)
    {
        var manager = Seeded();
        void EditElsewhere()
        {
            var other = manager.GetAllServers().Single(s => s.DisplayName == "Orders").CopyForEdit();
            other.Description = "edited elsewhere";
            manager.UpdateServer(other);
        }

        var probe = new Probe();
        if (duringCredentialRead)
        {
            _store.OnNextRead = EditElsewhere;
        }
        else
        {
            probe.DuringTest = EditElsewhere;
        }

        var answer = await Edit(manager, "Orders", "{\"multi_subnet_failover\":true,\"password\":\"" + NewSecret + "\"}", probe);

        Assert.Equal("edited elsewhere", Reread("Orders").Description);
        Assert.False(Reread("Orders").MultiSubnetFailover);
        Assert.Equal("refused", Status(answer));
        Assert.Equal(1, probe.Calls);
    }

    [Fact]
    public void SetExcluded_TellsTheWindow_OnlyWhenTheListChanged()
    {
        var manager = Seeded();
        var changes = 0;
        var hooks = new McpServerAdminHooks { ServersChanged = () => changes++ };

        McpServerAdminTools.SetExcluded(manager, "Billing", new[] { "db1" }, hooks);
        McpServerAdminTools.SetExcluded(manager, "Billing", new[] { "db1" }, hooks);

        Assert.Equal(1, changes);
    }

    [Fact]
    public void EntraMfa_SavedUserName_ReachesTheConnectionString_AsTheAccountHint()
    {
        var manager = Manager();
        var server = new ServerConnection { ServerName = "sql03", DisplayName = "Cloud", AuthenticationType = AuthenticationTypes.EntraMFA };
        manager.AddServer(server, "someone@example.com");

        var built = new Microsoft.Data.SqlClient.SqlConnectionStringBuilder(
            ServerConnection.ResolveConnectionString(server, manager.CredentialService, null));

        Assert.Equal("someone@example.com", built.UserID);
        Assert.Equal(string.Empty, built.Password);
    }

    [Fact]
    public async Task Edit_RefusesAndChangesNothing_WhenTwoEntriesShareTheStorageName()
    {
        var manager = SeededRaw(
            new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql01", DisplayName = "First", AuthenticationType = AuthenticationTypes.Windows },
            new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql01", DisplayName = "Second", AuthenticationType = AuthenticationTypes.Windows });
        var probe = new Probe();

        var answer = await Edit(manager, "sql01", "{\"description\":\"changed\"}", probe);

        Assert.Equal("invalid", Status(answer));
        Assert.Contains("'sql01'", Parse(answer)["message"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.All(Manager().GetAllServers(), s => Assert.NotEqual("changed", s.Description));
        var excluded = McpServerAdminTools.SetExcluded(manager, "sql01", new[] { "db1" });
        Assert.Equal("invalid", Status(excluded));
        Assert.All(Manager().GetAllServers(), s => Assert.Empty(s.ExcludedDatabases ?? []));
    }

    [Fact]
    public async Task Edit_RefusesAndChangesNothing_WhenTwoEntriesShareOneId()
    {
        var id = Guid.NewGuid().ToString();
        var manager = SeededRaw(
            new ServerConnection { Id = id, ServerName = "sql01", DisplayName = "First", AuthenticationType = AuthenticationTypes.Windows },
            new ServerConnection { Id = id, ServerName = "sql02", DisplayName = "Second", AuthenticationType = AuthenticationTypes.Windows });
        var probe = new Probe();

        var answer = await Edit(manager, "sql01", "{\"description\":\"changed\"}", probe);

        Assert.Equal("invalid", Status(answer));
        Assert.Contains("shares the id", Parse(answer)["message"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.All(Manager().GetAllServers(), s => Assert.NotEqual("changed", s.Description));
    }

    [Fact]
    public async Task Edit_DisplayNameAndCost_IsSavedThroughTheWindowsStore_WithNoProbe()
    {
        var manager = Seeded();
        var probe = new Probe();

        var answer = await Edit(manager, "Orders", "{\"display_name\":\"Orders DB\",\"monthly_cost_usd\":120.5,\"description\":\"main\"}", probe);

        var result = Parse(answer);
        Assert.Equal("updated", result["status"]!.GetValue<string>());
        Assert.Equal(0, probe.Calls);
        var changed = result["changed"]!.AsArray().Select(n => n!.GetValue<string>()).ToArray();
        Assert.Equal(new[] { "display_name", "description", "monthly_cost_usd" }.OrderBy(x => x), changed.OrderBy(x => x));
        var stored = Reread("Orders DB");
        Assert.Equal(120.5m, stored.MonthlyCostUsd);
        Assert.Equal("main", stored.Description);
        /* The login and its password are untouched. */
        Assert.Equal(("collector", Secret), new CredentialService(_store).GetCredential(stored.Id)!.Value);
        /* The undo is the call that sets the earlier values back. */
        var undo = result["undo"]!["arguments"]!;
        Assert.Equal("sql01", undo["server_name"]!.GetValue<string>());
        var back = Parse(await Edit(manager, undo["server_name"]!.GetValue<string>(), undo["changes_json"]!.GetValue<string>(), probe));
        Assert.Equal("updated", back["status"]!.GetValue<string>());
        Assert.Equal("Orders", Reread("Orders").DisplayName);
    }

    [Fact]
    public async Task Edit_AnAnswerNeverCarriesAPassword()
    {
        var manager = Seeded();
        var probe = new Probe();

        var answer = await Edit(manager, "Orders", $"{{\"password\":\"{NewSecret}\"}}", probe);

        Assert.Equal("updated", Status(answer));
        Assert.DoesNotContain(NewSecret, answer, StringComparison.Ordinal);
        Assert.DoesNotContain(Secret, answer, StringComparison.Ordinal);
        Assert.True(Parse(answer)["password_changed"]!.GetValue<bool>());
        Assert.Equal(("collector", NewSecret), new CredentialService(_store).GetCredential(Reread("Orders").Id)!.Value);
        /* A password the call sent is the one the connection test used. */
        Assert.Equal(1, probe.Calls);
        Assert.Equal(NewSecret, probe.LastPassword);
    }

    [Fact]
    public async Task Edit_AChangedHost_IsTriedFirstWithTheStoredLogin_AndSavedWhenTheServerAnswers()
    {
        var manager = Seeded();
        var probe = new Probe();

        var answer = await Edit(manager, "Orders", "{\"host\":\"sql09\",\"password\":\"" + NewSecret + "\"}", probe);

        Assert.Equal("updated", Status(answer));
        Assert.True(Parse(answer)["tested"]!.GetValue<bool>());
        Assert.Equal("sql09", probe.LastHost);
        Assert.Equal("collector", probe.LastUser);
        Assert.Equal(NewSecret, probe.LastPassword);
        Assert.Equal("sql09", Reread("Orders").ServerName);
    }

    /// <summary>#13667: only an Azure SQL Database entry without a database name says that its CPU, waits and memory are master's.</summary>
    [Theory]
    [InlineData(5, null, true)]
    [InlineData(5, "Sales", false)]
    [InlineData(3, null, false)]
    public async Task Edit_SaysWhoseFiguresAnAzureServerWithoutADatabaseShows(int edition, string? database, bool noted)
    {
        var manager = Seeded();
        var azure = new ServerConnection { ServerName = "sql03", DisplayName = "Azure", DatabaseName = database, AuthenticationType = AuthenticationTypes.SqlServer, EncryptMode = "Mandatory" };
        manager.AddServer(azure, "collector", Secret);
        manager.ConfirmHost(azure);

        var answer = Parse(await Edit(manager, "Azure", "{\"host\":\"sql09\",\"password\":\"" + NewSecret + "\"}", new Probe { EngineEdition = edition }));

        Assert.Equal("updated", answer["status"]!.GetValue<string>());
        Assert.Equal(noted, ((string?)answer["note"] ?? string.Empty).Contains(PerformanceMonitor.Common.AzureMasterFigures.Detail, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Edit_AConnectionThatFails_SavesNothing()
    {
        var manager = Seeded();
        var probe = new Probe { Failure = "Login failed for user 'collector'." };

        var answer = await Edit(manager, "Orders", "{\"read_only_intent\":true}", probe);

        Assert.Equal("connection_failed", Status(answer));
        Assert.Equal(1, probe.Calls);
        /* The stored login is what was tried. */
        Assert.Equal(Secret, probe.LastPassword);
        Assert.False(Reread("Orders").ReadOnlyIntent);
        Assert.Equal(("collector", Secret), new CredentialService(_store).GetCredential(Reread("Orders").Id)!.Value);
    }

    [Fact]
    public async Task Edit_ACollectionOffServer_IsSavedWithoutAProbe()
    {
        var manager = Seeded();
        var probe = new Probe { Failure = "down" };

        var answer = await Edit(manager, "Billing", "{\"description\":\"retired\",\"is_enabled\":false}", probe);

        Assert.Equal("updated", Status(answer));
        Assert.Equal(0, probe.Calls);
        var stored = Reread("Billing");
        Assert.Equal("retired", stored.Description);
        Assert.False(stored.IsEnabled);
    }

    [Fact]
    public async Task Edit_SettingsThisUserHasNotConfirmed_AreRefusedWithTheWindowsQuestion_AndNothingIsSaved()
    {
        var manager = Seeded();
        var probe = new Probe();

        /* Moving the server to another host without sending the password: the stored one must not go to a place nobody confirmed. */
        var answer = await Edit(manager, "Orders", "{\"host\":\"sql09\"}", probe);

        Assert.Equal("refused", Status(answer));
        Assert.Contains("Edit Server window", Parse(answer)["message"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(0, probe.Calls);
        Assert.Equal("sql01", Reread("Orders").ServerName);
    }

    [Theory]
    [InlineData("{\"engine\":\"postgresql\"}", "engine")]
    [InlineData("{\"excluded_databases\":[\"a\"]}", "excluded_databases")]
    [InlineData("{\"auth\":\"kerberos\"}", "auth")]
    [InlineData("{\"auth\":\"EntraMFA\"}", "auth")]
    [InlineData("{\"encrypt_mode\":\"Sometimes\"}", "encrypt_mode")]
    [InlineData("{\"host\":\"np:sql01\"}", "host")]
    [InlineData("{\"host\":\"\"}", "host")]
    [InlineData("{\"monthly_cost_usd\":-5}", "monthly_cost_usd")]
    [InlineData("{\"monthly_cost_usd\":\"lots\"}", "monthly_cost_usd")]
    [InlineData("{\"trust_server_certificate\":\"yes\"}", "trust_server_certificate")]
    [InlineData("{\"alert_delivery_mode\":\"daily\"}", "alert_delivery_mode")]
    [InlineData("{\"query_store_replica\":\"np:replica\"}", "query_store_replica")]
    [InlineData("{\"password\":\"x\",\"auth\":\"windows\"}", "password")]
    [InlineData("{}", "changes_json")]
    [InlineData("[1]", "changes_json")]
    [InlineData("not json", "changes_json")]
    public async Task Edit_AnInvalidChange_IsRefusedNamingTheArgument_AndSavesNothing(string changes, string parameter)
    {
        var manager = Seeded();
        var probe = new Probe();

        var answer = await Edit(manager, "Orders", changes, probe);

        var result = Parse(answer);
        Assert.Equal("invalid", result["status"]!.GetValue<string>());
        Assert.Equal(parameter, result["hints"]!["parameter"]!.GetValue<string>());
        Assert.Equal(0, probe.Calls);
        var stored = Reread("Orders");
        Assert.Equal("sql01", stored.ServerName);
        Assert.Equal(0m, stored.MonthlyCostUsd);
    }

    [Fact]
    public async Task Edit_SqlAuthWithNoStoredPassword_NeedsOne()
    {
        var manager = Seeded();

        var answer = await Edit(manager, "Billing", "{\"auth\":\"sql\",\"username\":\"collector\"}", new Probe());

        var result = Parse(answer);
        Assert.Equal("invalid", result["status"]!.GetValue<string>());
        Assert.Equal("password", result["hints"]!["parameter"]!.GetValue<string>());
        Assert.Equal(AuthenticationTypes.Windows, Reread("Billing").AuthenticationType);
    }

    /// <summary>A manager holding the given Windows servers, each added and confirmed for this user as the window does.</summary>
    private ServerManager SeededWith(params ServerConnection[] servers)
    {
        var manager = Manager();
        foreach (var server in servers)
        {
            manager.AddServer(server);
            manager.ConfirmHost(server);
        }

        return manager;
    }

    private static int IdOf(ServerConnection server) =>
        RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

    /// <summary>#9693: an edit can change where a saved password is sent, so a storage name does not win over another server's
    /// display name. The name both servers answer to is refused with each one's id, the id form picks one, and the undo of an
    /// edit made that way names the server by its id too.</summary>
    [Fact]
    public async Task Edit_AStorageNameAnotherServerHasAsItsDisplayName_IsAmbiguousWithEachId_AndTheIdFormEditsOne()
    {
        var first = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql01", DisplayName = "Orders", Description = "first", AuthenticationType = AuthenticationTypes.Windows };
        var second = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql02", DisplayName = "sql01", Description = "second", AuthenticationType = AuthenticationTypes.Windows };
        var manager = SeededWith(first, second);

        var refused = Parse(await Edit(manager, "sql01", "{\"description\":\"changed\"}", new Probe()));

        Assert.Equal("ambiguous", refused["status"]!.GetValue<string>());
        Assert.Equal(
            new[] { IdOf(first), IdOf(second) }.Order(),
            refused["candidates"]!.AsArray().Select(c => c!["server_id"]!.GetValue<int>()).Order());
        Assert.All(Manager().GetAllServers(), s => Assert.NotEqual("changed", s.Description));

        var byId = Parse(await Edit(manager, "id:" + IdOf(first).ToString(System.Globalization.CultureInfo.InvariantCulture), "{\"description\":\"changed\"}", new Probe()));

        Assert.Equal("updated", byId["status"]!.GetValue<string>());
        Assert.Equal("changed", Manager().GetAllServers().Single(s => s.ServerName == "sql01").Description);
        Assert.Equal("second", Manager().GetAllServers().Single(s => s.ServerName == "sql02").Description);

        /* The undo is the call as the answer gives it: it names the server so that it is not refused as ambiguous. */
        var undo = byId["undo"]!["arguments"]!;
        var undone = await Edit(manager, undo["server_name"]!.GetValue<string>(), undo["changes_json"]!.GetValue<string>(), new Probe());

        Assert.Equal("updated", Status(undone));
        Assert.Equal("first", Manager().GetAllServers().Single(s => s.ServerName == "sql01").Description);
        Assert.Equal("second", Manager().GetAllServers().Single(s => s.ServerName == "sql02").Description);
    }

    /// <summary>#9693: Lite gives a server its host as the display name until one is typed, so a plain server and the read-only
    /// registration of the same machine both answer to the host. The edit refuses the host, each one's own storage name or id
    /// edits it, an id nothing has finds no server, and the excluded-databases write keeps taking the storage name.</summary>
    [Fact]
    public async Task Edit_AHostItsReadOnlyRegistrationShares_IsAmbiguous_AndAStorageNameNoOtherServerHasStillPicksOne()
    {
        var plain = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql01", DisplayName = "sql01", AuthenticationType = AuthenticationTypes.Windows };
        var readOnly = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "sql01", DisplayName = "sql01", ReadOnlyIntent = true, AuthenticationType = AuthenticationTypes.Windows };
        var manager = SeededWith(plain, readOnly);
        var readOnlyStorage = RemoteCollectorService.GetServerNameForStorage(readOnly);
        Assert.NotEqual("sql01", readOnlyStorage);

        Assert.Equal("ambiguous", Status(await Edit(manager, "sql01", "{\"description\":\"changed\"}", new Probe())));
        Assert.All(Manager().GetAllServers(), s => Assert.NotEqual("changed", s.Description));

        Assert.Equal("updated", Status(await Edit(manager, readOnlyStorage, "{\"description\":\"replica\"}", new Probe())));
        Assert.Equal("updated", Status(await Edit(manager, "ID:" + IdOf(plain).ToString(System.Globalization.CultureInfo.InvariantCulture), "{\"description\":\"primary\"}", new Probe())));
        Assert.Equal("replica", Manager().GetAllServers().Single(s => s.ReadOnlyIntent).Description);
        Assert.Equal("primary", Manager().GetAllServers().Single(s => !s.ReadOnlyIntent).Description);

        var noSuchId = IdOf(plain) == int.MaxValue ? 1 : IdOf(plain) + 1;
        Assert.NotEqual(noSuchId, IdOf(readOnly));
        Assert.Equal("invalid", Status(await Edit(manager, "id:" + noSuchId.ToString(System.Globalization.CultureInfo.InvariantCulture), "{\"description\":\"x\"}", new Probe())));

        Assert.Equal("changed", Status(McpServerAdminTools.SetExcluded(manager, "sql01", new[] { "db1" })));
        Assert.Equal(new[] { "db1" }, Manager().GetAllServers().Single(s => !s.ReadOnlyIntent).ExcludedDatabases);
        Assert.Empty(Manager().GetAllServers().Single(s => s.ReadOnlyIntent).ExcludedDatabases ?? []);
    }

    [Fact]
    public async Task Edit_AServerThatWouldTakeAnotherServersId_IsRefusedAsCollides()
    {
        var manager = Seeded();

        var answer = await Edit(manager, "Billing", "{\"host\":\"sql01\",\"is_enabled\":false}", new Probe());

        Assert.Equal("collides", Status(answer));
        Assert.Equal("sql02", Reread("Billing").ServerName);
    }

    [Fact]
    public async Task Edit_TheSameValues_AnswersUnchanged_AndAnUnknownServerIsNotFound()
    {
        var manager = Seeded();

        Assert.Equal("unchanged", Status(await Edit(manager, "Orders", "{\"display_name\":\"Orders\"}", new Probe())));
        Assert.Equal("invalid", Status(await Edit(manager, "nope", "{\"display_name\":\"x\"}", new Probe())));
        Assert.Equal("invalid", Status(await Edit(manager, "", "{\"display_name\":\"x\"}", new Probe())));
    }

    [Fact]
    public void SetExcluded_ReplacesTheList_AndTheWindowsStoreReadsItBack()
    {
        var manager = Seeded();

        var answer = McpServerAdminTools.SetExcluded(manager, "Orders", new[] { "Archive_*", "tempdb_x", "archive_*", " " });

        var result = Parse(answer);
        Assert.Equal("changed", result["status"]!.GetValue<string>());
        Assert.Equal(new[] { "Archive_*", "tempdb_x" }, Reread("Orders").ExcludedDatabases);
        var undo = result["undo"]!["arguments"]!;
        Assert.Empty(undo["databases"]!.AsArray());

        Assert.Equal("unchanged", Status(McpServerAdminTools.SetExcluded(manager, "Orders", new[] { "Archive_*", "tempdb_x" })));
        Assert.Equal("changed", Status(McpServerAdminTools.SetExcluded(manager, "Orders", Array.Empty<string>())));
        Assert.Empty(Reread("Orders").ExcludedDatabases);
    }

    /* #9640: a tool call runs off the UI thread, while the Edit Server and Manage Servers windows read and save the same live
       ServerConnection objects. A host with a window hands the change over to its UI thread; these pin that the field change and its
       save run inside that hook (nothing is written before it, and the saved file has the change when it returns), and that a
       failure in the hook leaves the server as it was. */
    [Fact]
    public async Task Edit_AndSetExcluded_RunTheirChangeAndSaveOnTheHostsUiThread()
    {
        var manager = Seeded();
        var runs = 0;
        string? displayNameBefore = null;
        var hooks = new McpServerAdminHooks
        {
            OnUiThread = work =>
            {
                runs++;
                displayNameBefore = Reread("Orders").DisplayName;
                work();
            },
        };

        var edited = await McpServerAdminTools.EditAsync(manager, "Orders", "{\"description\":\"main\"}", new Probe().RunAsync, CancellationToken.None, hooks);
        Assert.Equal("updated", Status(edited));
        Assert.Equal(1, runs);
        Assert.Equal("main", Reread("Orders").Description);

        var excluded = McpServerAdminTools.SetExcluded(manager, "Orders", new[] { "Archive_*" }, hooks);
        Assert.Equal("changed", Status(excluded));
        Assert.Equal(2, runs);
        Assert.Equal(new[] { "Archive_*" }, Reread("Orders").ExcludedDatabases);
        Assert.Equal("Orders", displayNameBefore);
    }

    [Fact]
    public void ASaveThatThrowsOnTheUiThread_LeavesTheStoreAsItWas()
    {
        var manager = Seeded();
        var hooks = new McpServerAdminHooks { OnUiThread = _ => throw new InvalidOperationException("the window is closing") };

        Assert.Throws<InvalidOperationException>(() => McpServerAdminTools.SetExcluded(manager, "Orders", new[] { "Archive_*" }, hooks));

        Assert.True(Reread("Orders").ExcludedDatabases is null or { Count: 0 });
    }

    [Theory]
    [InlineData("*")]
    [InlineData("***")]
    [InlineData("bad\u0001name")]
    public void SetExcluded_AnEntryTheWindowCouldNotHold_IsRefused_AndTheListIsKept(string entry)
    {
        var manager = Seeded();
        McpServerAdminTools.SetExcluded(manager, "Orders", new[] { "keep_me" });

        var answer = McpServerAdminTools.SetExcluded(manager, "Orders", new[] { entry });

        var result = Parse(answer);
        Assert.Equal("invalid", result["status"]!.GetValue<string>());
        Assert.Equal("databases", result["hints"]!["parameter"]!.GetValue<string>());
        Assert.Equal(new[] { "keep_me" }, Reread("Orders").ExcludedDatabases);
    }

    [Fact]
    public void SetExcluded_TooManyOrTooLongEntries_AreRefused_AndNoListIsAnError()
    {
        var manager = Seeded();

        Assert.Equal("invalid", Status(McpServerAdminTools.SetExcluded(manager, "Orders", Enumerable.Range(0, 257).Select(i => "db" + i).ToArray())));
        Assert.Equal("invalid", Status(McpServerAdminTools.SetExcluded(manager, "Orders", new[] { new string('x', 129) })));
        Assert.Equal("invalid", Status(McpServerAdminTools.SetExcluded(manager, "Orders", null)));
        Assert.Equal("invalid", Status(McpServerAdminTools.SetExcluded(manager, "nope", new[] { "a" })));
    }

    [Fact]
    public void ServerAdminTools_AreServedOnlyWithBothSwitches_AndTheExcludedListWithTheWritesAlone()
    {
        var all = new McpServerPrimitiveCollection<McpServerTool>();
        foreach (var tool in McpToolsListBudgetTests.BuildServedTools().Tools)
        {
            all.Add(tool);
        }

        string[] Served(bool writes, bool admin) =>
            McpWritePolicy.FilterToolCollection(all, writes, admin).Select(t => t.ProtocolTool.Name).ToArray();

        Assert.DoesNotContain("edit_server", Served(false, false));
        Assert.DoesNotContain("edit_server", Served(false, true));
        Assert.DoesNotContain("edit_server", Served(true, false));
        Assert.Contains("edit_server", Served(true, true));
        Assert.DoesNotContain("set_server_excluded_databases", Served(false, true));
        Assert.Contains("set_server_excluded_databases", Served(true, false));
        Assert.Contains("set_server_excluded_databases", Served(true, true));
    }
}
