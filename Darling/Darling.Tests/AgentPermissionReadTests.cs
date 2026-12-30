/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#14040: the permission reads where one page is not the whole answer. #1776 own-store: each test runs on its own scratch database.</summary>
[Trait("Category", "LivePostgres")]
public sealed class AgentPermissionReadLiveTests
{
    private const int ServerId = 140401;
    private const string ServerName = "agent-reads";
    private static readonly DateTime Seen = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddDays(-40), DateTimeKind.Unspecified);

    private static async Task RunAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(cs), "DARLING_TEST_PG not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await using var connection = await store.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        if (scratch.TimescaleEnabled)
        {
            await ScratchPostgres.StopSchedulerAsync(connection, ct);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, engine_kind) VALUES ($1, $2, $2, true, 'sqlserver')", ServerId, ServerName);
        await body(store, connection, ct);
    }

    /// <summary>Changes of one capture: <paramref name="count"/> SELECT grants on tables t1, t2 and so on.</summary>
    private static Task AddChangesAsync(NpgsqlConnection connection, CancellationToken ct, long identityId, string kind, string state, int count) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_permission_changes
    (server_id, server_name, identity_id, principal_name, identity_kind, change_kind, row_type, database_name, permission_name, permission_state, class_desc,
     schema_name, object_name, column_name, previous_capture_time, capture_time)
SELECT $1, $2, $3, 'agent', 'login', $4, 'database_permission', 'app', 'SELECT', $5, 'OBJECT_OR_COLUMN', 'dbo', 't' || g, '', NULL, $6
FROM generate_series(1, $7) AS g", ServerId, ServerName, identityId, kind, state, Seen, count);

    private static Task AddCaptureAsync(NpgsqlConnection connection, CancellationToken ct, long identityId) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
VALUES ($1, $2, $3, $4, $5, 'agent', 'login', 'h', 'login_enabled', '', '', '', '', '', '', '', 0, 0)",
            CollectionIdGenerator.Next(), Seen, ServerId, ServerName, identityId);

    private static async Task<JsonNode> ChangesAsync(
        NpgsqlDataSource store, CancellationToken ct, long? identityId = null, int hours = 48, int asOfDays = 1, int limit = 500, string? before = null) =>
        JsonNode.Parse(await DarlingMcpAgentPermissionTools.GetAgentPermissionChanges(
            store, ServerName, identityId, hours, DateTime.SpecifyKind(Seen.AddDays(asOfDays), DateTimeKind.Utc).ToString("o"), limit, before, ct))!;

    [Fact]
    public Task EveryChangeOfOneCapture_IsReadOnce_OverThePages() => RunAsync(async (store, connection, ct) =>
    {
        await AddChangesAsync(connection, ct, 1, "appeared", "GRANT", 600);

        var first = await ChangesAsync(store, ct);
        var second = await ChangesAsync(store, ct, before: (string?)first["next_before"]);

        Assert.Equal((500, true, 100, false), ((int)first["count"]!, (bool)first["truncated"]!, (int)second["count"]!, (bool)second["truncated"]!));
        Assert.Null(second["next_before"]);
        Assert.Equal(600, first["changes"]!.AsArray().Concat(second["changes"]!.AsArray()).Select(static c => (long)c!["change_id"]!).Distinct().Count());
        Assert.Equal("invalid", (string?)(await ChangesAsync(store, ct, before: "2026-03-02"))["status"]);
    });

    [Fact]
    public Task WhetherACaptureExists_IsDecidedForTheScope_NotForTheFirstPage() => RunAsync(async (store, connection, ct) =>
    {
        long uncaptured = 0;
        for (var i = 0; i < DarlingMcpAgentPermissionTools.MaxIdentities; i++)
        {
            uncaptured = (await AgentIdentityStore.MarkAsync(store, ServerId, $"a{i:000}", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        }

        var captured = (await AgentIdentityStore.MarkAsync(store, ServerId, "z", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        Assert.Equal("unavailable", (string?)JsonNode.Parse(await DarlingMcpAgentPermissionTools.GetAgentPermissions(store, ServerName, cancellationToken: ct))!["status"]);
        await AddCaptureAsync(connection, ct, captured);

        var held = JsonNode.Parse(await DarlingMcpAgentPermissionTools.GetAgentPermissions(store, ServerName, cancellationToken: ct))!;
        Assert.Equal((101L, true), ((long)held["identity_count"]!, (bool)held["identities_truncated"]!));

        Assert.Equal("empty", (string?)(await ChangesAsync(store, ct))["status"]);
        Assert.Equal("empty", (string?)(await ChangesAsync(store, ct, captured))["status"]);
        Assert.Equal("unavailable", (string?)(await ChangesAsync(store, ct, uncaptured))["status"]);
    });

    [Fact]
    public Task AChangeAnswer_DoesNotCallALostGrantOptionWider_AndSaysWhenItsWindowIsOlderThanTheRetention() => RunAsync(async (store, connection, ct) =>
    {
        var id = (await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await AddCaptureAsync(connection, ct, id);
        await AddChangesAsync(connection, ct, id, "vanished", "GRANT_WITH_GRANT_OPTION", 1);
        await AddChangesAsync(connection, ct, id, "appeared", "GRANT", 2);

        /* The page ends between the two rows of t1. */
        var page = await ChangesAsync(store, ct, limit: 2);
        Assert.Equal([("t2", true), ("t1", false)], page["changes"]!.AsArray().Select(static c => ((string?)c!["object_name"], (bool)c["widens_access"]!)));
        Assert.False((bool)page["starts_before_retention"]!);

        Assert.True((bool)(await ChangesAsync(store, ct, hours: 8760))["starts_before_retention"]!);
        Assert.Equal("unavailable", (string?)(await ChangesAsync(store, ct, hours: 8760, asOfDays: -1))["status"]);
    });

    [Fact]
    public Task AnUnmarkedIdentityWithNoCaptureLeft_IsNotAnsweredAsEmpty_ForAWindowOlderThanTheRetention() => RunAsync(async (store, connection, ct) =>
    {
        var id = (await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await AddCaptureAsync(connection, ct, id);
        await DarlingMcpAgentIdentityTools.UnmarkAsync(store, id, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.agent_permission_snapshots");

        foreach (var identity in new long?[] { null, id })
        {
            var old = await ChangesAsync(store, ct, identity, hours: 8760, asOfDays: 10);
            Assert.Equal("unavailable", (string?)old["status"]);
            Assert.Contains("may be deleted", (string?)old["message"], StringComparison.Ordinal);
            Assert.Equal("empty", (string?)(await ChangesAsync(store, ct, identity))["status"]);
        }
    });

    [Fact]
    public Task AWindowThatEndsBeforeTheFirstCapture_IsUnavailable_UnlessTheMarkIsOlderThanTheWindow() => RunAsync(async (store, connection, ct) =>
    {
        var id = (await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await AddCaptureAsync(connection, ct, id);
        foreach (var identity in new long?[] { null, id })
        {
            var before = await ChangesAsync(store, ct, identity, hours: 24, asOfDays: -7);
            Assert.Equal("unavailable", (string?)before["status"]);
            Assert.Contains(Seen.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture), (string?)before["message"], StringComparison.Ordinal);
            Assert.Equal("empty", (string?)(await ChangesAsync(store, ct, identity, hours: 24))["status"]);
        }

        /* An old mark whose early captures are purged. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config.agent_identities SET marked_at = now() - interval '200 days'");
        Assert.Equal("empty", (string?)(await ChangesAsync(store, ct, hours: 24, asOfDays: -60))["status"]);
        Assert.Equal("unavailable", (string?)(await ChangesAsync(store, ct, hours: 24, asOfDays: -161))["status"]);
    });
}

/// <summary>#14040: the Viewer's Agent Identities tab.</summary>
public sealed class AgentIdentitiesTabTests
{
    [Theory]
    [InlineData(1, "No grant is stored.")]
    [InlineData(101, "No grant is stored for the identities shown.")]
    public void AnEmptyList_SpeaksOnlyForTheIdentitiesShown_WhenTheListIsCut(long identityCount, string expected) => StaTestThread.Run(() =>
    {
        var server = new AgentIdentityServer(1, "first");
        var captured = new AgentIdentityPermissions(
            new AgentIdentity(41, "agent", AgentIdentity.Login, null), false, "test", DateTime.UtcNow, null, 1, "first", DateTime.UtcNow, "h", false, 0, 0, [], []);
        var tab = new AgentIdentitiesTab();
        var read = new AgentIdentitiesRead([server], new AgentPermissionsRead(identityCount, identityCount, true, [captured]), [], [], [], NoActivity);
        tab.Show(read, server);

        var texts = Assert.IsType<Grid>(tab.GrantsGrid.Parent).Children.OfType<TextBlock>().Where(static t => t.Visibility == Visibility.Visible).Select(static t => t.Text);
        Assert.Contains(expected, texts);
        Assert.Equal(identityCount > 1, read.ChangesEmptyText("first").EndsWith("only the identities shown were checked for one.", StringComparison.Ordinal));
    });

    /// <summary>#14135: a mark on another server is no part of a picked server's answer. A picker item is announced by its text.</summary>
    [Theory]
    [InlineData(1, "No agent identity is marked on first.")]
    [InlineData(0, "No agent identity is marked.")]
    public void WithoutAMark_TheEmptyListsNameThePickedServer(int serverId, string expected) => StaTestThread.Run(() =>
    {
        var tab = new AgentIdentitiesTab();
        var read = new AgentIdentitiesRead([new AgentIdentityServer(1, "first")], new AgentPermissionsRead(0, 0, false, []), [], [], [], NoActivity);
        tab.Show(read, new AgentIdentityServer(serverId, "first"));

        var texts = Assert.IsType<Grid>(tab.GrantsGrid.Parent).Children.OfType<TextBlock>().Where(static t => t.Visibility == Visibility.Visible).Select(static t => t.Text).ToList();
        Assert.Equal(2, texts.Count(t => t == expected));
        Assert.Contains(expected + " No agent activity is stored in the last 7 days.", texts);
        Assert.Equal(["All servers", "first"], tab.ServerPicker.Items.Cast<object>().Select(static s => s.ToString()));
    });

    /// <summary>#14135: a service that does not answer holds the proposals only. The identities are read meanwhile, behind the loading text.</summary>
    [Fact]
    public void TheIdentitiesLoad_WhileTheProposalsAreStillAwaited() => StaTestThread.Run(async () =>
    {
        await using var noStore = new ViewerDataService("Host=127.0.0.1;Port=1;Username=nobody;Database=none", connectionTimeoutSeconds: 1);
        var window = new InvestigationsWindow(noStore, false, "tester");
        try
        {
            var proposals = new TaskCompletionSource<IReadOnlyList<ProposalViewRow>?>();
            var identities = new TaskCompletionSource<AgentIdentitiesRead>();
            var asked = false;
            window.AgentChangesView.ReadChanges = () => Task.FromException<AgentChangesRead>(new InvalidOperationException("no store"));
            window.AgentChangesView.ReadProposals = () =>
            {
                asked = true;
                return proposals.Task;
            };
            window.AgentIdentitiesView.ReadIdentities = _ => identities.Task;

            var load = window.LoadAgentTabsAsync();
            var grid = window.AgentIdentitiesView.IdentitiesGrid;
            Assert.True(EmptyState.IsShowingLoading(grid));

            var held = new AgentIdentityPermissions(
                new AgentIdentity(41, "agent", AgentIdentity.UserWithoutLogin, null), false, "test", DateTime.UtcNow, null, 1, "first", DateTime.UtcNow, "h", false, 0, 0, [], []);
            identities.SetResult(new AgentIdentitiesRead([], new AgentPermissionsRead(1, 1, true, [held]), [], [], [], NoActivity));
            await TestWait.UntilAsync(() => asked && grid.Items.Count == 1, "the identities to show while the proposals are awaited", TimeSpan.FromSeconds(10), CancellationToken.None);
            Assert.False(load.IsCompleted);
            Assert.False(EmptyState.IsShowingLoading(grid));
            Assert.Equal("User without login", Assert.IsType<AgentIdentityViewRow>(grid.Items[0]).Kind);

            proposals.SetResult([]);
            await load;
        }
        finally
        {
            window.Close();
        }
    });

    /// <summary>#14157: each of the five lists tells two servers with one name apart by the address.</summary>
    [Fact]
    public void EveryList_ShowsTheAddress_ForASharedServerNameOnly() => StaTestThread.Run(() =>
    {
        AgentIdentityServer[] servers =
        [
            new(1, "Sales Reporting", "sql-a.example.com"), new(2, "Sales Reporting", "sql-b.example.com"), new(3, "Billing", "sql-c.example.com"),
        ];
        var grant = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
        var seen = new DateTime(2026, 3, 2, 12, 0, 0, DateTimeKind.Utc);
        var held = servers.Select(s => new AgentIdentityPermissions(new AgentIdentity(41, "agent", AgentIdentity.Login, null), false, "test", seen, null,
            s.ServerId, s.ServerName, seen, "h", false, 1, 1, [], [grant])).ToList();
        var changes = servers.Select(s => new AgentPermissionChangeRow(s.ServerId, s.ServerId, s.ServerName, 41, "agent", AgentIdentity.Login,
            new AgentGrantChange(true, grant), true, null, seen)).ToList();
        var alerts = servers.Select(s => new AgentAlertRow(seen, s.ServerId, s.ServerName, "metric", null, true, false)).ToList();
        var activity = servers.Select(s => Ran with { ServerId = s.ServerId, ServerName = s.ServerName }).ToList();
        var tab = new AgentIdentitiesTab();
        tab.Show(new AgentIdentitiesRead(servers, new AgentPermissionsRead(3, 3, true, held), changes, alerts, activity, NoActivity), new AgentIdentityServer(0, "All servers"));

        string[] expected = ["Sales Reporting (sql-a.example.com)", "Sales Reporting (sql-b.example.com)", "Billing"];
        Assert.Equal(expected, tab.IdentitiesGrid.Items.Cast<AgentIdentityViewRow>().Select(static r => r.Server));
        Assert.Equal(expected, tab.GrantsGrid.Items.Cast<AgentGrantViewRow>().Select(static r => r.Server));
        Assert.Equal(expected, tab.ChangesGrid.Items.Cast<AgentGrantChangeViewRow>().Select(static r => r.Server));
        Assert.Equal(expected, tab.AlertsGrid.Items.Cast<AgentIdentityAlertViewRow>().Select(static r => r.Server));
        Assert.Equal(expected, tab.ActivityGrid.Items.Cast<AgentActivityViewRow>().Select(static r => r.Server));
    });

    [Fact]
    public void PickingAServerWhoseReadFails_LeavesNoRowsOfTheLastOne() => StaTestThread.Run(() =>
    {
        var noStore = new ViewerDataService("Host=127.0.0.1;Port=1;Username=nobody;Database=none", connectionTimeoutSeconds: 1);
        var first = new AgentIdentityServer(1, "first");
        var second = new AgentIdentityServer(2, "second");
        var grant = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
        var held = new AgentIdentityPermissions(
            new AgentIdentity(41, "agent", AgentIdentity.Login, null), false, "test", DateTime.UtcNow, null, 1, "first", DateTime.UtcNow, "h", false, 1, 1, [], [grant]);
        var tab = new AgentIdentitiesTab();
        tab.Initialize(noStore);
        tab.Show(new AgentIdentitiesRead([first, second], new AgentPermissionsRead(1, 1, true, [held]), [], [], [Ran], NoActivity), first);
        Assert.Equal(41, Assert.IsType<AgentGrantViewRow>(Assert.Single(tab.GrantsGrid.Items.Cast<object>())).IdentityId);

        var context = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(new DispatcherSynchronizationContext());
        try
        {
            var failed = new DispatcherFrame();
            tab.Status += _ => failed.Continue = false;
            tab.ServerPicker.SelectedItem = second;
            Dispatcher.PushFrame(failed);
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(context);
        }

        Assert.Empty(tab.IdentitiesGrid.Items);
        Assert.Empty(tab.GrantsGrid.Items);
        Assert.Empty(tab.ActivityGrid.Items);
    });

    private static readonly AgentActivityFilter NoActivity = new(1, new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc), new DateTime(2026, 3, 8, 0, 0, 0, DateTimeKind.Utc));

    private static readonly AgentActivityRow Ran = new(
        5, new DateTime(2026, 3, 2, 12, 0, 0, DateTimeKind.Utc), 1, "first", 41, "agent", "rpc", "app", "tool", "host", "42", "dbo.p", "SELECT\r\n    1", 3, 1500);

    /// <summary>#14135: a listed login row is not counted, so the count alone does not show that a permission was left out.</summary>
    [Theory]
    [InlineData(1, 2, "")]
    [InlineData(2, 3, "Shows only part of the grants. Pick one server to see more.")]
    [InlineData(1, 3, "Shows only part of the login and user rows. Pick one server to see more.")]
    public void TheCutText_ComparesTheCountsWithTheListedRows(long grantCount, long rowCount, string expected)
    {
        var held = new AgentIdentityPermissions(
            new AgentIdentity(41, "agent", AgentIdentity.Login, null), false, "test", DateTime.UtcNow, null, 1, "first", DateTime.UtcNow, "h", false, grantCount, rowCount, [],
            [new AgentGrant(AgentGrant.Principal), new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner")]);
        Assert.Equal(expected, new AgentIdentitiesRead([], new AgentPermissionsRead(1, 1, true, [held]), [], [], [], NoActivity).CutText);
    }

    /// <summary>#14086: a statement of many lines is one line in the grid with the whole text kept, and an empty list says how far back it looked.</summary>
    [Fact]
    public void TheActivityRows_KeepTheWholeText_AndAnEmptyListNamesItsWindow()
    {
        var read = new AgentIdentitiesRead([], new AgentPermissionsRead(1, 0, false, []), [], [], [Ran], NoActivity);
        var row = Assert.Single(read.ActivityRows);
        Assert.Equal(("SELECT 1", "SELECT\r\n    1", 1.5, "42"), (row.TextLine, row.Text, row.DurationMs, row.RequestTag));
        Assert.Equal("No agent activity is stored in the last 7 days.", read.ActivityEmptyText("first"));
        Assert.Equal("No agent activity is stored in the last 36 hours.",
            (read with { ActivityFilter = NoActivity with { StartUtc = NoActivity.EndUtc.AddHours(-36) } }).ActivityEmptyText("first"));
        Assert.EndsWith(" in the 168 hours ending 2026-03-08T00:00:00.0000000Z", DarlingAgentActivityReader.NothingStoredText(NoActivity), StringComparison.Ordinal);
    }
}
