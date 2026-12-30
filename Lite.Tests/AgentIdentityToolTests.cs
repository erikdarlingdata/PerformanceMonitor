/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Darling.Tests;
using Microsoft.Extensions.DependencyInjection;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14085: the agent identity tools, the change timeline and the tab's view model, over a real DuckDB store.</summary>
public sealed class AgentIdentityToolTests : IAsyncLifetime
{
    private static readonly AgentGrant Login = new(AgentGrant.Principal, ClassDesc: "SQL_LOGIN", ObjectName: "0x01");
    /* The first read of a database is a baseline, so a test of a later grant there captures this user first. */
    private static readonly AgentGrant User = new(AgentGrant.DatabaseUser, "app", ObjectName: "agent");
    private static readonly AgentGrant Reader = new(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");
    private static readonly AgentGrant Owner = new(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
    private static readonly AgentGrant Select = new(AgentGrant.DatabasePermission, "app", "SELECT", "GRANT", "OBJECT_OR_COLUMN", "dbo", "orders");

    private readonly string _root = Path.Combine(Path.GetTempPath(), "lite-agent-tools-" + Guid.NewGuid().ToString("N"));
    private readonly DateTime _now = DateTime.UtcNow;
    private readonly DuckDbInitializer _db;
    private readonly LocalDataService _data;
    private readonly AgentIdentityStore _store;
    private readonly ServerManager _servers;
    private readonly int _alpha;

    public AgentIdentityToolTests()
    {
        Directory.CreateDirectory(_root);
        _db = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        _data = new LocalDataService(_db);
        _store = new AgentIdentityStore(_db);
        _servers = new ServerManager(_root);
        _alpha = Add("alpha");
        Add("beta");
    }

    public async ValueTask InitializeAsync() => await _db.InitializeAsync();

    public ValueTask DisposeAsync()
    {
        _db.Dispose();
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
        }

        return ValueTask.CompletedTask;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheMarkTools_AreListedOnlyWithWritesOn_AndTheReadsAlways(bool allowWrites)
    {
        using var server = await McpWritePolicyTests.BuildServer(allowWrites);
        var body = await McpWritePolicyTests.PostAsync(server, "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}");
        bool Listed(string tool) => body.Contains("\"name\":\"" + tool + "\"", StringComparison.Ordinal);

        Assert.Equal(allowWrites, Listed("mark_agent_identity"));
        Assert.Equal(allowWrites, Listed("unmark_agent_identity"));
        Assert.All(["list_agent_identities", "suggest_agent_identities", "get_agent_permissions", "get_agent_permission_changes"], t => Assert.True(Listed(t), t));
    }

    [Fact]
    public async Task AMark_IsListedAndRemovedByItsTextId()
    {
        var marked = Parse(await McpAgentIdentityTools.MarkAgentIdentity(_data, _servers, "agent", server_name: "alpha", sid: "0x01AB", note: "team"));
        Assert.Equal("marked", Text(marked, "status"));
        var id = Text(marked, "identity_id");
        Assert.Equal(id, Text(marked.GetProperty("undo").GetProperty("arguments"), "identity_id"));
        Assert.Equal(id, Text(Parse(await McpAgentIdentityTools.MarkAgentIdentity(_data, _servers, "agent", server_name: "alpha", sid: "0x01AB", note: "team")), "identity_id"));

        var row = Assert.Single(Parse(await McpAgentIdentityTools.ListAgentIdentities(_data, _servers)).GetProperty("identities").EnumerateArray());
        Assert.Equal((id, "agent", "login", "0x01AB", "alpha", "mcp", "team"),
            (Text(row, "identity_id"), Text(row, "principal_name"), Text(row, "kind"), Text(row, "sid"), Text(row, "server_name"), Text(row, "marked_by"), Text(row, "note")));

        Assert.Equal("unmarked", Text(Parse(await McpAgentIdentityTools.UnmarkAgentIdentity(_data, id!)), "status"));
        Assert.Equal("not_found", Text(Parse(await McpAgentIdentityTools.UnmarkAgentIdentity(_data, id!)), "code"));
        Assert.Equal("invalid", Text(Parse(await McpAgentIdentityTools.UnmarkAgentIdentity(_data, "1.5e18")), "code"));
    }

    /// <summary>The undo of a repeat must not remove a mark that was there before it.</summary>
    [Theory]
    [InlineData("alpha", "0x01AB", "team")]
    [InlineData(null, null, null)]
    public async Task ARepeatedMark_IsUndoneByRestoringItsEarlierSidAndNote(string? server, string? sid, string? note)
    {
        var first = Parse(await McpAgentIdentityTools.MarkAgentIdentity(_data, _servers, "agent", server_name: server, sid: sid, note: note));
        Assert.Equal("unmark_agent_identity", Text(first.GetProperty("undo"), "tool"));
        Assert.False(first.TryGetProperty("undo_note", out _));

        var repeat = Parse(await McpAgentIdentityTools.MarkAgentIdentity(_data, _servers, "agent", server_name: server, sid: "0x02", note: "other"));
        Assert.Equal("mark_agent_identity", Text(repeat.GetProperty("undo"), "tool"));
        Assert.Contains("already existed", Text(repeat, "undo_note"), StringComparison.Ordinal);
        var undo = repeat.GetProperty("undo").GetProperty("arguments");
        string? Argument(string name) => undo.TryGetProperty(name, out var value) ? value.GetString() : null;
        await McpAgentIdentityTools.MarkAgentIdentity(
            _data, _servers, Argument("principal_name")!, Argument("kind")!, Argument("server_name"), Argument("sid"), Argument("note"));

        var row = Assert.Single(Parse(await McpAgentIdentityTools.ListAgentIdentities(_data, _servers)).GetProperty("identities").EnumerateArray());
        Assert.Equal((Text(first, "identity_id"), server, sid, note), (Text(row, "identity_id"), Text(row, "server_name"), Text(row, "sid"), Text(row, "note")));
    }

    [Fact]
    public async Task TheList_TellsAFleetMarkFromAMarkWhoseServerWasRemoved()
    {
        await MarkAsync("everywhere", null);
        await MarkAsync("gone", _alpha);
        await McpAgentIdentityTools.MarkAgentIdentity(_data, _servers, "kept", server_name: "beta");
        Remove("alpha");

        var rows = Parse(await McpAgentIdentityTools.ListAgentIdentities(_data, _servers)).GetProperty("identities").EnumerateArray();
        Assert.Equal(
            [("everywhere", "fleet", null), ("gone", "removed_server", null), ("kept", "server", "beta")],
            rows.Select(static r => (Text(r, "principal_name"), Text(r, "scope"), Text(r, "server_name"))));
    }

    /// <summary>A client that holds numbers as doubles changes an id above 2^53, so such a number could name another mark.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnIdentityId_IsTakenAsText_AndAsANumberOnlyWhenADoubleHoldsIt(bool asNumber)
    {
        var identity = await MarkAsync("agent", _alpha);
        Assert.True(identity.IdentityId > 1L << 53);
        foreach (var marked in new[] { identity, await MarkAsync("other", _alpha) })
        {
            Capture(marked, _now.AddDays(-2), Login, User);
            Capture(marked, _now.AddDays(-1), Login, User, Reader);
        }

        var ct = TestContext.Current.CancellationToken;
        await using var host = await McpInProcessHost.StartAsync(
            [typeof(McpAgentIdentityTools), typeof(McpAgentPermissionTools)],
            static type => type == typeof(LocalDataService) || type == typeof(ServerManager), static _ => null, installGuard: false, ct,
            builder =>
            {
                builder.Services.AddSingleton(_data);
                builder.Services.AddSingleton(_servers);
                builder.WithRequestFilters(McpHostService.AddCallToolFilters);
            });
        var arguments = new Dictionary<string, object?>
        {
            ["identity_id"] = asNumber ? identity.IdentityId : identity.IdentityId.ToString(CultureInfo.InvariantCulture),
        };
        async Task<string> CallAsync(string tool) => McpInProcessHost.TextOf(await host.Client.CallToolAsync(tool, arguments, cancellationToken: ct));

        if (asNumber)
        {
            foreach (var tool in new[] { "get_agent_permission_changes", "unmark_agent_identity" })
            {
                var refused = Parse(await CallAsync(tool));
                Assert.Equal("invalid", Text(refused, "status"));
                Assert.Contains("string", Text(refused, "message"), StringComparison.Ordinal);
            }

            Assert.Equal(2, (await _store.ListAsync()).Count);
            arguments["identity_id"] = 9007199254740991L;
            Assert.Equal("not_found", Text(Parse(await CallAsync("unmark_agent_identity")), "code"));
            return;
        }

        var changes = await CallAsync("get_agent_permission_changes");
        Assert.True(changes.StartsWith('{'), changes);
        var row = Assert.Single(Parse(changes).GetProperty("changes").EnumerateArray());
        Assert.Equal(identity.IdentityId.ToString(CultureInfo.InvariantCulture), Text(row, "identity_id"));

        var unmarked = await CallAsync("unmark_agent_identity");
        Assert.True(unmarked.StartsWith('{'), unmarked);
        Assert.Equal("unmarked", Text(Parse(unmarked), "status"));
        Assert.Equal("other", Assert.Single(await _store.ListAsync()).Identity.PrincipalName);
    }

    [Theory]
    [InlineData("", "login", null, null, "invalid")]
    [InlineData("agent", "role", null, null, "invalid")]
    [InlineData("agent", "login", null, "0x1", "invalid")]
    [InlineData("agent", "contained_user", null, null, "invalid")]
    [InlineData("agent", "login", "alph", null, "not_found")]
    public async Task ABadMark_IsRefused_AndStoresNothing(string name, string kind, string? server, string? sid, string code)
    {
        var answer = Parse(await McpAgentIdentityTools.MarkAgentIdentity(_data, _servers, name, kind, server, sid));
        Assert.Equal(("refused", code), (Text(answer, "status"), Text(answer, "code")));
        Assert.Empty(await _store.ListAsync());
    }

    [Fact]
    public async Task ASuggestion_NamesTheLogin_AndAStoreWithNoSampleIsNotAnAllClear()
    {
        var none = Parse(await McpAgentIdentityTools.SuggestAgentIdentities(_data, _servers, "alpha"));
        Assert.Equal(0, none.GetProperty("suggestions").GetArrayLength());
        Assert.True(none.GetProperty("window_truncated").GetBoolean());

        Sample("bot", _now.AddHours(-1));
        var row = Assert.Single(Parse(await McpAgentIdentityTools.SuggestAgentIdentities(_data, _servers, "alpha")).GetProperty("suggestions").EnumerateArray());
        Assert.Equal(("bot", "claude"), (Text(row, "login_name"), Text(row, "program_name")));
        Assert.Equal("invalid", Text(Parse(await McpAgentIdentityTools.SuggestAgentIdentities(_data, _servers, "alpha", 169)), "status"));
    }

    [Fact]
    public async Task ThePermissionsRead_ListsTheNewestCapturePerServer_AdministrativeFirst_AndCutsAtTheLimit()
    {
        Assert.Equal("empty", Text(Parse(await McpAgentPermissionTools.GetAgentPermissions(_data, _servers)), "status"));
        var identity = await MarkAsync("agent", null);
        Assert.Equal("unavailable", Text(Parse(await McpAgentPermissionTools.GetAgentPermissions(_data, _servers)), "status"));

        Capture(identity, _now.AddDays(-2), Login, Reader);
        Capture(identity, _now.AddDays(-1), Login, Reader, Select, Owner, new AgentGrant(AgentGrant.Unread, "secret"));
        var answer = Parse(await McpAgentPermissionTools.GetAgentPermissions(_data, _servers, limit: 2));
        var rows = answer.GetProperty("identities").EnumerateArray().ToList();
        Assert.Equal((2, "alpha", "beta"), (answer.GetProperty("identity_count").GetInt32(), Text(rows[0], "server_name"), Text(rows[1], "server_name")));
        Assert.Equal(JsonValueKind.Null, rows[1].GetProperty("capture_time").ValueKind);
        Assert.Equal(identity.IdentityId.ToString(CultureInfo.InvariantCulture), Text(rows[0], "identity_id"));
        Assert.Equal((3, true), (rows[0].GetProperty("grant_count").GetInt32(), rows[0].GetProperty("grants_truncated").GetBoolean()));
        Assert.Equal(["database_role", "principal"], rows[0].GetProperty("grants").EnumerateArray().Select(static g => Text(g, "row_type")));
        var unread = Assert.Single(rows[0].GetProperty("unread_databases").EnumerateArray());
        Assert.Equal(("secret", false), (Text(unread, "database"), unread.GetProperty("carried").GetBoolean()));

        /* A mark for the server replaces the fleet mark there. */
        var own = await MarkAsync("agent", _alpha);
        var alpha = await _store.ReadPermissionsAsync([new AgentIdentityServer(_alpha, "alpha")], _alpha, 10, 10);
        Assert.Equal(own.IdentityId, Assert.Single(alpha.Identities).Mark.Identity.IdentityId);
    }

    /// <summary>#14135: the login, its name and state, and its database user are listed and not counted, so a full list is not called cut.</summary>
    [Fact]
    public async Task TheGrantCount_LeavesOutTheLoginAndUserRows()
    {
        var identity = await MarkAsync("agent", _alpha);
        Capture(identity, _now.AddDays(-1), Login, new(AgentGrant.LoginEnabled), new(AgentGrant.LoginName, ObjectName: "agent"), User,
            Reader, Select, new(AgentGrant.ServerRole, ObjectName: "dbcreator"),
            new(AgentGrant.ServerPermission, PermissionName: "VIEW SERVER STATE", PermissionState: "GRANT"));

        async Task<(int, int, bool)> ReadAsync(int limit)
        {
            var row = Assert.Single((await _store.ReadPermissionsAsync([new AgentIdentityServer(_alpha, "alpha")], _alpha, 10, limit)).Identities);
            return (row.GrantCount, row.Grants.Count, row.GrantsTruncated);
        }

        Assert.Equal((4, 8, false), await ReadAsync(100));
        Assert.Equal((4, 5, true), await ReadAsync(5));
    }

    /// <summary>#14135: a list that has every role and lacks a login row is reported as cut, with the grants still whole.</summary>
    [Fact]
    public async Task ACutLoginRow_IsReported_WhenEveryRoleIsListed()
    {
        var identity = await MarkAsync("agent", _alpha);

        async Task<(int, int, bool, bool?)> ReadAsync(int limit)
        {
            var row = Assert.Single(Parse(await McpAgentPermissionTools.GetAgentPermissions(_data, _servers, "alpha", limit)).GetProperty("identities").EnumerateArray());
            return (row.GetProperty("grant_count").GetInt32(), row.GetProperty("grants").GetArrayLength(), row.GetProperty("grants_truncated").GetBoolean(),
                row.TryGetProperty("rows_truncated", out var cut) ? cut.GetBoolean() : null);
        }

        AgentGrant[] login = [Login, new(AgentGrant.LoginEnabled), new(AgentGrant.LoginName, ObjectName: "agent")];
        Capture(identity, _now.AddDays(-2), [.. login, new AgentGrant(AgentGrant.ServerRole, ObjectName: "sysadmin"), new AgentGrant(AgentGrant.NoDatabaseUser, "hr")]);
        Assert.Equal((1, 1, false, (bool?)true), await ReadAsync(1));
        Assert.Equal((1, 4, false, (bool?)false), await ReadAsync(4));

        Capture(identity, _now.AddDays(-1), login);
        Assert.Equal((0, 1, false, (bool?)true), await ReadAsync(1));
        Assert.Equal((0, 3, false, (bool?)false), await ReadAsync(3));
    }

    [Fact]
    public async Task TheChangesRead_PagesThroughOneCaptureTime_WithoutALossOrARepeat()
    {
        var identity = await MarkAsync("agent", _alpha);
        Capture(identity, _now.AddDays(-3), Login, User);
        Capture(identity, _now.AddDays(-2), Login, User, Reader, Owner, Select);
        Capture(identity, _now.AddDays(-1), Login, User, Reader, Owner);

        var seen = new List<string>();
        string? before = null;
        string? asOf = null;
        for (var page = 0; page < 5; page++)
        {
            var answer = Parse(await McpAgentPermissionTools.GetAgentPermissionChanges(_data, _servers, "alpha", as_of: asOf, limit: 1, before: before));
            var row = Assert.Single(answer.GetProperty("changes").EnumerateArray());
            Assert.Equal(JsonValueKind.String, row.GetProperty("change_id").ValueKind);
            seen.Add(Text(row, "change_id")!);
            Assert.Equal(page == 0 ? "vanished" : "appeared", Text(row, "change"));
            Assert.Equal(page != 0, row.GetProperty("widens_access").GetBoolean());
            asOf = Text(answer, "window_end");
            before = Text(answer, "next_before");
            if (before is null)
            {
                break;
            }
        }

        Assert.Equal(4, seen.Distinct().Count());
        Assert.Equal(4, seen.Count);
        Assert.Equal("invalid", Text(Parse(await McpAgentPermissionTools.GetAgentPermissionChanges(_data, _servers, before: "yesterday")), "status"));
        Assert.Equal("invalid", Text(Parse(await McpAgentPermissionTools.GetAgentPermissionChanges(_data, _servers, identity_id: "x")), "status"));
    }

    [Fact]
    public async Task AGrantThatOnlyLostItsGrantOption_DoesNotWidenAccess()
    {
        var identity = await MarkAsync("agent", _alpha);
        Capture(identity, _now.AddDays(-2), Login, Select with { PermissionState = "GRANT_WITH_GRANT_OPTION" });
        Capture(identity, _now.AddDays(-1), Login, Select);
        var rows = await _store.ReadChangesAsync(new Dictionary<int, string>(), _alpha, identity.IdentityId, _now.AddDays(-7), _now, null, 10);
        Assert.Equal(2, rows.Count);
        Assert.False(Assert.Single(rows, static r => r.Change.Appeared).WidensAccess);
    }

    [Fact]
    public async Task AChangesReadWithNoRows_SaysWhy()
    {
        async Task<string?> StatusOf(int hours = 168, string? id = null) =>
            Text(Parse(await McpAgentPermissionTools.GetAgentPermissionChanges(_data, _servers, "alpha", id, hours)), "status");

        Assert.Equal("empty", await StatusOf());
        var identity = await MarkAsync("agent", _alpha);
        Assert.Equal("unavailable", await StatusOf());
        Capture(identity, _now.AddHours(-2), Login);
        Assert.Equal("empty", await StatusOf());

        /* The captures outlive the mark. A window past the retention cannot prove that nothing changed. */
        await _store.UnmarkAsync(identity.IdentityId);
        Assert.Equal("empty", await StatusOf(id: identity.IdentityId.ToString(CultureInfo.InvariantCulture)));
        var old = await McpAgentPermissionTools.GetAgentPermissionChanges(
            _data, _servers, "alpha", hours_back: 8760, as_of: _now.AddDays(-10).ToString("o", CultureInfo.InvariantCulture));
        Assert.Equal("unavailable", Text(Parse(old), "status"));
        Assert.Contains("365 days", old, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheViewModel_ExplainsEmptyLists_AndMarksASuggestion_AndUnmarksIt()
    {
        var model = Model();
        await model.LoadAsync();
        Assert.Equal("No agent identity is marked.", model.ChangesEmptyText);
        Assert.Equal(["All servers", "alpha", "beta"], model.Servers.Select(static s => s.ServerName));

        Sample("bot", _now.AddHours(-1));
        await model.PickAsync(model.Servers[1]);
        Assert.Equal("No agent identity is marked on alpha.", model.IdentitiesEmptyText);
        Assert.Equal("No agent identity is marked on alpha.", model.ChangesEmptyText);
        await model.MarkAsync(Assert.Single(model.Suggestions!), AgentIdentitiesViewModel.MarkKinds[0], "");
        Assert.StartsWith("Marked bot.", model.Status, StringComparison.Ordinal);
        Assert.Empty(model.Suggestions!);
        var row = Assert.Single(model.Identities!);
        Assert.Equal(("bot", "Login", "No capture yet"), (row.Identity, row.Kind, row.State));
        Assert.Equal("No capture is stored yet, so changes are unknown.", model.ChangesEmptyText);

        Assert.Contains("on alpha?", AgentIdentitiesViewModel.UnmarkQuestion(row), StringComparison.Ordinal);
        await model.UnmarkAsync(row);
        Assert.Empty(model.Identities!);
        Assert.Equal("bot", Assert.Single(model.Suggestions!).Login);
    }

    [Fact]
    public async Task TheViewModel_MarksASuggestionAsAContainedUser_OnlyWithItsSid()
    {
        Sample("worker", _now.AddHours(-1), "app");
        var model = Model();
        await model.LoadAsync();
        await model.PickAsync(model.Servers[1]);
        var suggestion = Assert.Single(model.Suggestions!);
        Assert.Equal([AgentIdentity.Login, AgentIdentity.ContainedUser], AgentIdentitiesViewModel.MarkKinds);

        foreach (var bad in new[] { "", "0x1" })
        {
            await model.MarkAsync(suggestion, AgentIdentity.ContainedUser, bad);
            Assert.StartsWith("Nothing was changed", model.Status, StringComparison.Ordinal);
            Assert.Empty(await _store.ListAsync());
        }

        await model.MarkAsync(suggestion, AgentIdentity.ContainedUser, " 0x02AB ");
        var mark = Assert.Single(await _store.ListAsync());
        Assert.Equal((AgentIdentity.ContainedUser, "worker", (int?)_alpha), (mark.Identity.Kind, mark.Identity.PrincipalName, mark.ServerId));
        Assert.Equal([2, 171], mark.Identity.Sid!);
        Assert.Equal("Contained user", Assert.Single(model.Identities!).Kind);
        Assert.Empty(model.Suggestions!);
    }

    /// <summary>#14135: the lists and the kind picker show words, and the three kinds stay apart.</summary>
    [Theory]
    [InlineData(AgentIdentity.Login, "Login")]
    [InlineData(AgentIdentity.UserWithoutLogin, "User without login")]
    [InlineData(AgentIdentity.ContainedUser, "Contained user")]
    public void AKind_IsShownInWords(string kind, string label) =>
        Assert.Equal((label, label), (AgentIdentityViewRow.KindLabel(kind), new MarkKindChoice(kind).ToString()));

    [Fact]
    public async Task TheViewModel_MarksNothingOnARemovedServer_AndARefreshDropsItFromThePicker()
    {
        Sample("bot", _now.AddHours(-1));
        var model = Model();
        await model.LoadAsync();
        await model.PickAsync(model.Servers[1]);
        var suggestion = Assert.Single(model.Suggestions!);
        Remove("alpha");

        await model.MarkAsync(suggestion, AgentIdentity.Login, "");
        Assert.Empty(await _store.ListAsync());
        Assert.StartsWith("Nothing was changed", model.Status, StringComparison.Ordinal);

        await model.LoadAsync();
        Assert.Equal(["All servers", "beta"], model.Servers.Select(static s => s.ServerName));
        Assert.Same(AgentIdentitiesViewModel.AllServers, model.Picked);
        Assert.Empty(model.Suggestions!);
        Assert.Contains("alpha", model.Status, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheViewModel_KeepsAWriteResultOffAnotherServer()
    {
        Sample("bot", _now.AddHours(-1));
        var model = Model();
        await model.LoadAsync();
        await model.PickAsync(model.Servers[1]);
        var suggestion = Assert.Single(model.Suggestions!);

        /* The store lock holds the write until the other server is picked. */
        Task mark, pick;
        using (_db.AcquireWriteLock())
        {
            mark = model.MarkAsync(suggestion, AgentIdentity.Login, "");
            pick = model.PickAsync(model.Servers[2]);
        }

        await Task.WhenAll(mark, pick);
        Assert.Equal("bot", Assert.Single(await _store.ListAsync()).Identity.PrincipalName);
        Assert.Equal(("beta", ""), (model.Picked.ServerName, model.Status));
        Assert.Empty(model.Identities!);
    }

    [Fact]
    public async Task TheViewModel_ClearsTheListsOnASwitch_AndAFailedReadLeavesNoneBehind()
    {
        var identity = await MarkAsync("agent", _alpha);
        Capture(identity, _now.AddDays(-2), Login, User);
        Capture(identity, _now.AddDays(-1), Login, User, Owner);
        var fail = false;
        var model = new AgentIdentitiesViewModel(
            _store, () => fail ? throw new InvalidOperationException("no store") : AgentIdentityServers.CoveredAsync(_servers, _data), () => AgentIdentityServers.Names(_servers));
        await model.LoadAsync();
        Assert.Equal("Appeared", Assert.Single(model.Changes!).Change);
        Assert.Equal(3, model.Grants!.Count);

        var cleared = false;
        model.Changed += () => cleared |= model is { Identities: null, Grants: null, Changes: null, Alerts: null, Suggestions: null, Failed: false };
        fail = true;
        await model.PickAsync(model.Servers[2]);
        Assert.True(cleared);
        Assert.True(model.Failed);
        Assert.Null(model.Identities);
        Assert.Contains("no store", model.Status, StringComparison.Ordinal);

        fail = false;
        await model.LoadAsync();
        Assert.False(model.Failed);
        Assert.Equal("", model.Status);
        Assert.Empty(model.Identities!);
    }

    /// <summary>#14135: a listed login row is not counted, so the count alone does not show that a permission was left out.</summary>
    [Fact]
    public async Task TheViewModel_SaysThatGrantsAreCut_WhenAListedRowIsNotCounted()
    {
        var identity = await MarkAsync("agent", _alpha);
        var permissions = Enumerable.Range(0, AgentIdentitiesViewModel.MaxGrants).Select(static i => new AgentGrant(
            AgentGrant.DatabasePermission, "app", "SELECT", "GRANT", "OBJECT_OR_COLUMN", "dbo", "t" + i.ToString(CultureInfo.InvariantCulture)));
        Capture(identity, _now.AddDays(-1), [Login, .. permissions]);

        var model = Model();
        await model.LoadAsync();
        Assert.Equal((AgentIdentitiesViewModel.MaxGrants, AgentIdentitiesViewModel.MaxGrants), (Assert.Single(model.Identities!).Grants, model.Grants!.Count));
        Assert.Equal("Shows only part of the grants. Pick one server to see more.", model.CutText);
    }

    /// <summary>#14135: every role is listed and the database user is not, so the window still says that the list is cut.</summary>
    [Fact]
    public async Task TheViewModel_SaysThatLoginAndUserRowsAreCut_WhenEveryRoleIsListed()
    {
        var identity = await MarkAsync("agent", _alpha);
        var roles = Enumerable.Range(1, AgentIdentitiesViewModel.MaxGrants - 1).Select(static i => new AgentGrant(
            AgentGrant.DatabaseRole, "app", ObjectName: "r" + i.ToString(CultureInfo.InvariantCulture)));
        Capture(identity, _now.AddDays(-1), [Login, User, .. roles]);

        var model = Model();
        await model.LoadAsync();
        Assert.Equal((AgentIdentitiesViewModel.MaxGrants - 1, AgentIdentitiesViewModel.MaxGrants), (Assert.Single(model.Identities!).Grants, model.Grants!.Count));
        Assert.Equal("Shows only part of the login and user rows. Pick one server to see more.", model.CutText);
    }

    [Fact]
    public async Task TheViewModel_SaysWhatACutListLeavesOut()
    {
        for (var i = 0; i <= AgentIdentitiesViewModel.MaxIdentities; i++)
        {
            await MarkAsync("agent" + i.ToString(CultureInfo.InvariantCulture), _alpha);
        }

        var model = Model();
        await model.LoadAsync();
        Assert.Equal(AgentIdentitiesViewModel.MaxIdentities, model.Identities!.Count);
        Assert.Equal("Shows the first 100 of 101 identities. Pick one server to see more.", model.CutText);
        Assert.Equal("No grant is stored for the identities shown.", model.GrantsEmptyText);
    }

    [Fact]
    public async Task AWindowThatEndsBeforeTheFirstCapture_IsUnavailable_UnlessTheMarkIsOlderThanTheWindow()
    {
        async Task<JsonElement> ReadAsync(int endDaysAgo, string? id = null) => Parse(await McpAgentPermissionTools.GetAgentPermissionChanges(
            _data, _servers, "alpha", id, 24, _now.AddDays(-endDaysAgo).ToString("o", CultureInfo.InvariantCulture)));

        var identity = await MarkAsync("agent", _alpha);
        var first = _now.Date.AddDays(-1);
        Capture(identity, first, Login);
        foreach (var id in new[] { null, identity.IdentityId.ToString(CultureInfo.InvariantCulture) })
        {
            var before = await ReadAsync(7, id);
            Assert.Equal("unavailable", Text(before, "status"));
            Assert.Contains(first.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), Text(before, "message"), StringComparison.Ordinal);
            Assert.Equal("empty", Text(await ReadAsync(0, id), "status"));
        }

        /* An old mark whose early captures are purged. */
        using (var connection = _db.CreateConnection())
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"UPDATE agent_identities SET marked_at = TIMESTAMP '{_now.AddDays(-200):yyyy-MM-dd HH:mm:ss}'";
            command.ExecuteNonQuery();
        }

        Assert.Equal("empty", Text(await ReadAsync(100), "status"));
        Assert.Equal("unavailable", Text(await ReadAsync(201), "status"));
    }

    private AgentIdentitiesViewModel Model() =>
        new(_store, () => AgentIdentityServers.CoveredAsync(_servers, _data), () => AgentIdentityServers.Names(_servers));

    private int Add(string name)
    {
        var server = new ServerConnection { ServerName = name + "-host", DisplayName = name };
        _servers.AddServer(server);
        return RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    private void Remove(string name) => _servers.DeleteServer(_servers.GetAllServers().Single(s => s.DisplayName == name).Id);

    private async Task<AgentIdentity> MarkAsync(string name, int? serverId) =>
        new((await _store.MarkAsync(serverId, name, AgentIdentity.Login, null, "test", null)).IdentityId, name, AgentIdentity.Login, null);

    private void Capture(AgentIdentity identity, DateTime at, params AgentGrant[] grants)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        var context = new CollectorContext { ServerId = _alpha, ServerName = "alpha-host", CollectionTime = at, Deltas = new DeltaCalculator() };
        RemoteCollectorService.WriteBatch(
            connection, AgentPermissionSnapshotsCollector.Instance, grants.Select(g => new AgentPermissionSnapshotsCollector.Row(identity, g)).ToList(),
            _alpha, "alpha-host", at, context);
    }

    private void Sample(string login, DateTime at, string? database = null)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $@"
INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, login_name, program_name, database_name)
VALUES ({CollectionIdGenerator.Next()}, TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}', {_alpha}, 'alpha-host', '{login}', 'claude', {(database is null ? "NULL" : $"'{database}'")})";
        command.ExecuteNonQuery();
    }

    private static JsonElement Parse(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }

    private static string? Text(JsonElement element, string property) => element.GetProperty(property).GetString();
}
