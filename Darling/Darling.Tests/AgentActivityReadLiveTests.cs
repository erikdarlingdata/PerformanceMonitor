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
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#14086: the agent activity read, and the removal of a server with a marked login. #1776 own-store: each test runs on its own scratch database.</summary>
[Trait("Category", "LivePostgres")]
public sealed class AgentActivityReadLiveTests
{
    private const int ServerId = 140861;
    private const string ServerName = "agent-activity";
    private static readonly DateTime Now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Utc);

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

        await body(store, connection, ct);
    }

    private static Task AddServerAsync(NpgsqlConnection connection, CancellationToken ct, int edition = 3) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, engine_kind, sql_engine_edition) VALUES ($1, $2, $2, true, 'sqlserver', $3)",
            ServerId, ServerName, edition);

    /// <summary>Events of one instant, in databases d0 and d1, each with <paramref name="textLength"/> characters of text.</summary>
    private static Task AddEventsAsync(NpgsqlConnection connection, CancellationToken ct, long firstId, long identityId, string login, string? tag, int count, int textLength = 10) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_activity
    (collection_id, collection_time, server_id, server_name, identity_id, event_time, event_type, database_name, request_tag, session_login_name,
     statement_text, row_count, duration_microseconds)
SELECT $1 + g, $2, $3, $4, $5, $2, 'batch', 'd' || g % 2, NULLIF($6, ''), $7, repeat('x', $9), 1, 1500
FROM generate_series(1, $8) AS g",
            firstId, DateTime.SpecifyKind(Now.AddHours(-1), DateTimeKind.Unspecified), ServerId, ServerName, identityId, tag ?? "", login, count, textLength);

    private static async Task<JsonNode> ReadAsync(
        NpgsqlDataSource store, CancellationToken ct, long? identityId = null, string? principal = null, string? tag = null, int limit = 500, string? before = null) =>
        JsonNode.Parse(await DarlingMcpAgentActivityTools.GetAgentActivity(store, ServerName, identityId, principal, 24, Now.ToString("o"), tag, limit, before, ct))!;

    [Fact]
    public Task EveryEventOfOneInstant_IsReadOnce_OverThePages_AlsoWhenTheResponseBudgetCutsAPage() => RunAsync(async (store, connection, ct) =>
    {
        await AddServerAsync(connection, ct);
        var id = (await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await AddEventsAsync(connection, ct, 1000, id, "agent", "42", 30, textLength: 4000);

        var seen = new List<long>();
        string? before = null;
        var pages = 0;
        do
        {
            var page = await ReadAsync(store, ct, limit: 20, before: before);
            Assert.InRange(Encoding.UTF8.GetByteCount(page.ToJsonString()), 1, McpResponseBudget.DefaultBytes);
            Assert.Equal((int)page["count"]!, page["events"]!.AsArray().Count);
            Assert.Equal(before is null ? 30L : null, (long?)page["identities"]?[0]!["event_count"]);
            seen.AddRange(page["events"]!.AsArray().Select(static e => (long)e!["activity_id"]!));
            before = (string?)page["next_before"];
            Assert.Equal(before is not null, (bool)page["truncated"]!);
        }
        while (before is not null && ++pages < 30);

        Assert.Equal(Enumerable.Range(1001, 30).Select(static n => (long)n).Reverse(), seen);
        Assert.Equal("invalid", (string?)(await ReadAsync(store, ct, before: "2026-03-02"))["status"]);
    });

    [Fact]
    public Task TheFilters_NarrowTheRowsAndTheSummary_AndAnUnmarkedIdentityKeepsItsName() => RunAsync(async (store, connection, ct) =>
    {
        await AddServerAsync(connection, ct);
        var marked = (await AgentIdentityStore.MarkAsync(store, ServerId, "Agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await AddEventsAsync(connection, ct, 1000, marked, "someone_else", "42", 4);
        await AddEventsAsync(connection, ct, 2000, marked + 1, "gone", null, 1);

        var all = await ReadAsync(store, ct);
        Assert.Equal([("Agent", 4L, 2), ("gone", 1L, 1)],
            all["identities"]!.AsArray().Select(static i => ((string)i!["principal_name"]!, (long)i["event_count"]!, (int)i["database_count"]!)));
        Assert.Equal(1.5, (double)all["events"]![0]!["duration_ms"]!);
        Assert.Equal(4, (int)(await ReadAsync(store, ct, principal: "AGENT"))["count"]!);
        Assert.Equal(4, (int)(await ReadAsync(store, ct, tag: "42"))["count"]!);
        Assert.Equal("gone", (string?)(await ReadAsync(store, ct, identityId: marked + 1))["events"]![0]!["principal_name"]);

        var web = await DarlingWebEndpoints.AgentActivityBodyAsync(store, null, marked, null, Now, false, ct);
        Assert.Equal(4, (int)web!["count"]!);
        Assert.Null(await DarlingWebEndpoints.AgentActivityBodyAsync(store, 1, null, null, Now, false, ct));
    });

    /// <summary>The mark goes and the events stay. A statement that ran as another login still belongs to the login that connected.</summary>
    [Fact]
    public Task AnUnmarkedLoginThatRanAsAnother_KeepsItsNameOnItsEvents() => RunAsync(async (store, connection, ct) =>
    {
        await AddServerAsync(connection, ct);
        var id = (await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await StoreAsync(connection, ct, AgentActivityCollector.Parse(
            AgentActivityTests.Event("sql_batch_completed", "agent", "SELECT 1", time: Now.AddHours(-1).ToString("o"), effectiveLogin: "zz_owner"),
            _ => [new AgentLogin(id, "agent")], static t => t)!);

        async Task FoundAsync()
        {
            var read = await ReadAsync(store, ct, principal: "agent");
            Assert.Equal("agent", (string?)read["events"]?[0]!["principal_name"]);
            Assert.Equal(("agent", 1L), ((string?)read["identities"]![0]!["principal_name"], (long)read["identities"]![0]!["event_count"]!));
        }

        await FoundAsync();
        Assert.True(await AgentIdentityStore.UnmarkAsync(store, id, 30, ct));
        await FoundAsync();
    });

    /// <summary>One stored event, with the columns and values the collector writes.</summary>
    private static async Task StoreAsync(NpgsqlConnection connection, CancellationToken ct, AgentActivityCollector.Row row)
    {
        var columns = AgentActivityCollector.Instance.PayloadColumns;
        var writer = new RecordingRowWriter();
        AgentActivityCollector.Instance.WritePayload(row, writer, null!);
        await using var command = new NpgsqlCommand($@"
INSERT INTO collect.agent_activity (collection_id, collection_time, server_id, server_name, {string.Join(", ", columns.Select(static c => c.Name))})
VALUES (1, $1, $2, $3, {string.Join(", ", columns.Select(static (_, n) => "$" + (n + 4)))})", connection);
        command.Parameters.AddWithValue(row.EventTime);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        foreach (var (column, value) in columns.Zip(writer.Values))
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = PgCollectorRowWriter.DbTypeFor(column.Type), Value = value ?? DBNull.Value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    [Theory]
    [InlineData(1, 5, true)]
    [InlineData(1, 60, false)]
    [InlineData(40, 50, false)]
    public Task TheSummary_StaysInTheResponseBudget_AndSaysWhenItIsCut(int identities, int databases, bool whole) => RunAsync(async (store, connection, ct) =>
    {
        await AddServerAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_activity
    (collection_id, collection_time, server_id, server_name, identity_id, event_time, event_type, database_name, session_login_name, statement_text)
SELECT i * 1000 + d, $1, $2, $3, i, $1, 'batch', 'a_database_with_a_long_name_' || d, 'login_' || i, repeat('x', 4000)
FROM generate_series(1, $4) AS i
CROSS JOIN generate_series(1, $5) AS d", DateTime.SpecifyKind(Now.AddHours(-1), DateTimeKind.Unspecified), ServerId, ServerName, identities, databases);

        var first = await ReadAsync(store, ct);
        Assert.InRange(Encoding.UTF8.GetByteCount(first.ToJsonString()), 1, McpResponseBudget.DefaultBytes);
        Assert.Equal(!whole, (bool?)first["summary_truncated"]);
        Assert.Equal(databases, (int)first["identities"]![0]!["database_count"]!);
        Assert.True(first["events"]!.AsArray().Count > 1);
        Assert.Equal(identities, (int?)first["identity_count"]);

        if ((string?)first["next_before"] is { } next)
        {
            var second = await ReadAsync(store, ct, before: next);
            Assert.NotEmpty(second["events"]!.AsArray());
            Assert.Null(second["identities"]);
            Assert.Null(second["summary_truncated"]);
        }
    });

    [Theory]
    [InlineData(3, false, "empty")]
    [InlineData(3, true, "unavailable")]
    [InlineData(5, true, "not_collected")]
    [InlineData(8, true, "not_collected")]
    public Task AnEmptyRead_SaysWhyThereIsNothing(int edition, bool marked, string status) => RunAsync(async (store, connection, ct) =>
    {
        await AddServerAsync(connection, ct, edition);
        if (marked)
        {
            await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        }

        Assert.Equal(status, (string?)(await ReadAsync(store, ct))["status"]);
        Assert.Equal(status, (string?)(await DarlingWebEndpoints.AgentActivityBodyAsync(store, ServerId, null, null, Now, false, ct))!["status"]);
    });

    /// <summary>#14144: a run reads on from the last one's position, so the time between two runs is not unwatched.</summary>
    [Fact]
    public Task AnEmptyRead_IsAllClear_OverAGapThatTheNextRunCaughtUp() => RunAsync(async (store, connection, ct) =>
    {
        await AddServerAsync(connection, ct);
        var id = (await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct)).IdentityId;
        await AddEventsAsync(connection, ct, 1000, id, "agent", "42", 1);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, $3, t, 10, 'SUCCESS', 0
FROM generate_series($4::timestamp - interval '26 hours', $5::timestamp, interval '1 minute') AS t
WHERE t <= $4::timestamp - interval '10 hours'
OR    t >= $4::timestamp - interval '8 hours'",
            ServerId, ServerName, AgentActivityCollector.Instance.Name, DateTime.SpecifyKind(Now, DateTimeKind.Unspecified), DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));

        var empty = await ReadAsync(store, ct, tag: "43");

        Assert.Equal("empty", (string?)empty["status"]);
        Assert.DoesNotContain("watched", (string?)empty["message"], StringComparison.Ordinal);
    });

    /// <summary>The worker's own removal step reads the marks: the session goes with the last registration that has one.</summary>
    [Fact]
    public Task RemovingAServerWithAMark_DropsItsSession_UnlessAnotherRegistrationHasAMark() => RunAsync(async (store, _, ct) =>
    {
        var config = new MonitoredServer { Name = "removed", Host = "agent-removal" };
        var other = new MonitoredServer { Name = "stays", Host = "agent-removal", ReadOnlyIntent = true };
        var runtime = new ServerRuntime
        {
            Config = config,
            ConnectionString = "Server=tcp:agent-removal,1433;Initial Catalog=master;Encrypt=True",
            Target = new CollectorTargetInfo(),
            StorageName = config.StorageName,
            ServerId = config.ServerId,
        };
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        var connections = new DropConnections();
        runner.AttentionSessionDropForTests = (_, _, _) => Task.FromResult(true);
        runner.AgentActivityDropConnectionForTests = connections.OpenAsync;
        var registry = new MonitoredServerRegistryState();
        registry.Publish([other]);
        var worker = WorkerFor(registry, store);
        var removed = new List<RemovedLongQueryServer> { new(config, runtime, LongQueryTraceApplied: false) };

        await AgentIdentityStore.MarkAsync(store, config.ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        await worker.DropRemovedServerSessionsAsync(removed, runner, ct);
        Assert.Equal([AgentActivityXeSession.BuildDropIfExistsSql(runner.AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.AgentActivity)!)], connections.Drops);

        await AgentIdentityStore.MarkAsync(store, other.ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        await worker.DropRemovedServerSessionsAsync(removed, runner, ct);
        Assert.Single(connections.Drops);
    });

    /// <summary>The worker's own step for an edited entry: the session stays on the instance the new definition reaches too (#14257).</summary>
    [Theory]
    [InlineData("SQL-A", 0)]
    [InlineData("SQL-B", 1)]
    public Task AnEditedEntry_KeepsItsSession_OnTheSameInstanceOnly(string reachedByTheEdit, int drops) => RunAsync(async (store, _, ct) =>
    {
        var held = new MonitoredServer { StoredServerId = 77, Name = "edited", Host = "agent-edit" };
        var edited = new MonitoredServer { StoredServerId = 77, Name = "edited", Host = "agent-edit", ReadOnlyIntent = true };
        var runtime = new ServerRuntime
        {
            Config = held, ConnectionString = "Server=tcp:agent-edit,1433", Target = new CollectorTargetInfo(), StorageName = held.StorageName, ServerId = held.ServerId,
        };
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        var connections = new DropConnections { Reached = "SQL-A" };
        var attentionDrops = 0;
        runner.AttentionSessionDropForTests = (_, _, _) => Task.FromResult(++attentionDrops > 0);
        runner.AgentActivityDropConnectionForTests = connections.OpenAsync;
        runner.InstanceNameForTests = (_, _) => Task.FromResult<string?>(reachedByTheEdit);
        await runner.SaveCollectorStateAsync(
            held.ServerId, ServerEpoch.IdentityCarrierCollectors[0],
            new Dictionary<string, string> { [ServerEpoch.IdentityStateKey] = ServerEpoch.Serialize(new ServerEpoch.Stamp(null, "SQL-A")) }, ct);
        var registry = new MonitoredServerRegistryState();
        registry.Publish([edited]);
        var states = new[] { new DarlingWorker.ServerLoopState { Config = held, Runtime = runtime, LongQueryTraceApplied = false } };

        await WorkerFor(registry, store).DropRemovedServerSessionsAsync(DarlingRemovedServerSessions.Capture(states, [edited], runner), runner, ct);

        Assert.Equal((drops, drops), (connections.Drops.Count, attentionDrops));
    });

    /// <summary>The connections that drops open. Each one reaches <see cref="Reached"/>, as a listener that picks the replica does.</summary>
    internal sealed class DropConnections
    {
        public string? Reached { get; set; }

        public bool Refuse { get; set; }

        public List<string> Opened { get; } = [];

        public List<string> Drops { get; } = [];

        public Task<IAgentActivityDropConnection> OpenAsync(string connectionString, CancellationToken cancellationToken)
        {
            Opened.Add(connectionString);
            return Refuse
                ? Task.FromException<IAgentActivityDropConnection>(new InvalidOperationException("refused"))
                : Task.FromResult<IAgentActivityDropConnection>(new Connection(this));
        }

        private sealed class Connection(DropConnections owner) : IAgentActivityDropConnection
        {
            public Task<string?> InstanceNameAsync(CancellationToken cancellationToken) => Task.FromResult(owner.Reached);

            public Task ExecuteAsync(string statement, CancellationToken cancellationToken)
            {
                owner.Drops.Add(statement);
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    /// <summary>Through a listener the drop can reach another replica than the create, for a collector that is off and for a removed server.</summary>
    [Fact]
    public Task ADropThatReachesAnotherReplica_LeavesTheSessionAndItsState_AndIsTriedAgain() => RunAsync(async (store, _, ct) =>
    {
        var config = new MonitoredServer { Name = "listener", Host = "agent-listener", ReadOnlyIntent = true };
        var runtime = new ServerRuntime
        {
            Config = config, ConnectionString = MonitoredServerConnection.BuildConnectionString(config), Target = new CollectorTargetInfo(),
            StorageName = config.StorageName, ServerId = config.ServerId,
        };
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        var connections = new DropConnections();
        runner.AttentionSessionDropForTests = (_, _, _) => Task.FromResult(true);
        runner.AgentActivityDropConnectionForTests = connections.OpenAsync;
        var context = new CollectorContext
        {
            ServerId = config.ServerId, ServerName = "s", CollectionTime = Now, Deltas = new CollectorDeltaCalculator(), AgentLogins = [new AgentLogin(1, "agent")],
        };
        await runner.SaveCollectorStateAsync(
            config.ServerId, AgentActivityCollector.Instance.Name,
            DarlingCollectorRunner.StateAfter(new AgentActivityEnsure(AgentActivitySessionStep.Create, null, null, null, null, "SQL-B"), context, Now), ct);
        Task<Dictionary<string, string>> StoredAsync() => runner.GetCollectorStateAsync(config.ServerId, AgentActivityCollector.Instance.Name, ct);
        var before = await StoredAsync();
        Assert.NotEmpty(before[AgentActivityCollector.FilterStateKey]);

        var registry = new MonitoredServerRegistryState();
        registry.Publish([config]);
        var logger = new DarlingSelfAlertTests.CapturingLogger();
        var worker = WorkerFor(registry, store, logger);
        worker.ScheduleOverridesForTest = [new(config.ServerId, AgentActivityCollector.Instance.Name, null, null, Enabled: false)];
        var state = new DarlingWorker.ServerLoopState { Config = config, Runtime = runtime };

        connections.Reached = "SQL-A";
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now, ct);
        Assert.Equal(ApplicationIntent.ReadOnly, new SqlConnectionStringBuilder(Assert.Single(connections.Opened)).ApplicationIntent);
        Assert.Equal(Now.AddMinutes(5), state.AgentActivityDropDueUtc);
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(5), ct);
        Assert.Equal(2, connections.Opened.Count);
        Assert.Single(logger.Entries, e => e.Message.Contains("was not dropped", StringComparison.Ordinal));

        await worker.DropRemovedServerSessionsAsync([new(config, runtime, LongQueryTraceApplied: false)], runner, ct);
        Assert.Equal(3, connections.Opened.Count);
        Assert.All(connections.Opened, c => Assert.Equal(ApplicationIntent.ReadOnly, new SqlConnectionStringBuilder(c).ApplicationIntent));
        Assert.Empty(connections.Drops);
        Assert.Equal(before, await StoredAsync());

        connections.Reached = "sql-b";
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(10), ct);
        Assert.Single(connections.Drops);
        Assert.Equal(DateTime.MaxValue, state.AgentActivityDropDueUtc);
        Assert.Empty((await StoredAsync())[AgentActivityCollector.InstanceStateKey]);
    });

    /// <summary>#14115: the stored name of a listener registration can be another replica than the one the drop reaches.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ADropOfAListenerWithNoMark_LeavesTheSessionOfTheReplicaItReached(bool isRemoved) => RunAsync(async (store, connection, ct) =>
    {
        var listener = new MonitoredServer { Name = "listener", Host = "agent-listener", ReadOnlyIntent = true };
        var direct = new MonitoredServer { Name = "direct", Host = "agent-direct" };
        var runtime = new ServerRuntime
        {
            Config = listener, ConnectionString = MonitoredServerConnection.BuildConnectionString(listener), Target = new CollectorTargetInfo(),
            StorageName = listener.StorageName, ServerId = listener.ServerId,
        };
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
        var connections = new DropConnections { Reached = "SQL-B" };
        runner.AttentionSessionDropForTests = (_, _, _) => Task.FromResult(true);
        runner.AgentActivityDropConnectionForTests = connections.OpenAsync;
        var registry = new MonitoredServerRegistryState();
        registry.Publish(isRemoved ? [direct] : [listener, direct]);
        var worker = WorkerFor(registry, store);
        worker.ScheduleOverridesForTest = [new(listener.ServerId, AgentActivityCollector.Instance.Name, null, null, Enabled: false)];
        await AgentIdentityStore.MarkAsync(store, direct.ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        Task StampAsync(MonitoredServer server, string collector, string key, string name) => runner.SaveCollectorStateAsync(
            server.ServerId, collector, new Dictionary<string, string> { [key] = ServerEpoch.Serialize(new(new DateTime(2030, 1, 1), name)) }, ct);
        Task DropAsync() => isRemoved
            ? worker.DropRemovedServerSessionsAsync([new(listener, runtime, LongQueryTraceApplied: false)], runner, ct)
            : worker.DropAgentActivitySessionWhenOffAsync(new DarlingWorker.ServerLoopState { Config = listener, Runtime = runtime }, runner, Now, ct);
        await StampAsync(listener, ServerEpoch.IdentityCarrierCollectors[0], ServerEpoch.IdentityStateKey, "SQL-A");
        await StampAsync(direct, ServerEpoch.IdentityCarrierCollectors[0], ServerEpoch.IdentityStateKey, "SQL-B");

        await DropAsync();
        Assert.Empty(connections.Drops);

        /* The stamp of its own run is enough to know that the marked registration is on another instance. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collector_state WHERE server_id = $1", direct.ServerId);
        await StampAsync(direct, AgentActivityCollector.Instance.Name, AgentActivityCollector.StampStateKey, "SQL-C");
        await DropAsync();
        Assert.Single(connections.Drops);
    });

    /// <summary>
    /// #14134: a listener whose drop reached SQL-B, and a marked registration of SQL-B whose other collectors still have the name from before a
    /// rename. The body gets the drop of a switched-off collector or of a removed server.
    /// </summary>
    private static Task DropBesideARenamedInstanceAsync(
        bool isRemoved, Func<DarlingCollectorRunner, NpgsqlConnection, MonitoredServer, MonitoredServer, DropConnections, Func<Task>, CancellationToken, Task> body) =>
        RunAsync(async (store, connection, ct) =>
        {
            var listener = new MonitoredServer { Name = "listener", Host = "agent-listener", ReadOnlyIntent = true };
            var direct = new MonitoredServer { Name = "direct", Host = "agent-direct" };
            var runtime = new ServerRuntime
            {
                Config = listener, ConnectionString = MonitoredServerConnection.BuildConnectionString(listener), Target = new CollectorTargetInfo(),
                StorageName = listener.StorageName, ServerId = listener.ServerId,
            };
            var runner = new DarlingCollectorRunner(
                store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(), separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d");
            var connections = new DropConnections { Reached = "SQL-B" };
            runner.AttentionSessionDropForTests = (_, _, _) => Task.FromResult(true);
            runner.AgentActivityDropConnectionForTests = connections.OpenAsync;
            var registry = new MonitoredServerRegistryState();
            registry.Publish(isRemoved ? [direct] : [listener, direct]);
            var worker = WorkerFor(registry, store);
            worker.ScheduleOverridesForTest = [new(listener.ServerId, AgentActivityCollector.Instance.Name, null, null, Enabled: false)];
            await AgentIdentityStore.MarkAsync(store, direct.ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
            foreach (var carrier in ServerEpoch.IdentityCarrierCollectors)
            {
                await runner.SaveCollectorStateAsync(
                    direct.ServerId, carrier,
                    new Dictionary<string, string> { [ServerEpoch.IdentityStateKey] = ServerEpoch.Serialize(new(new DateTime(2030, 1, 1), "OLD-NAME")) }, ct);
            }

            await body(runner, connection, listener, direct, connections, () => isRemoved
                ? worker.DropRemovedServerSessionsAsync([new(listener, runtime, LongQueryTraceApplied: false)], runner, ct)
                : worker.DropAgentActivitySessionWhenOffAsync(new DarlingWorker.ServerLoopState { Config = listener, Runtime = runtime }, runner, Now, ct), ct);
        });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ADrop_LeavesTheSession_WhenOnlyThePeersSessionRecordNamesTheInstance(bool isRemoved) =>
        DropBesideARenamedInstanceAsync(isRemoved, async (runner, _, _, direct, connections, dropAsync, ct) =>
        {
            Task RecordAsync(string instance) => runner.SaveCollectorStateAsync(
                direct.ServerId, AgentActivityCollector.Instance.Name, new Dictionary<string, string> { [AgentActivityCollector.InstanceStateKey] = instance }, ct);

            await RecordAsync("sql-b");
            await dropAsync();
            Assert.Empty(connections.Drops);

            await RecordAsync("SQL-C");
            await dropAsync();
            Assert.Single(connections.Drops);
        });

    /// <summary>#14134: a store error is no proof that the instance is another one. The state of one registration cannot be read here.</summary>
    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public Task ADropWhoseStoreReadFails_LeavesTheSessionAndItsState(bool isRemoved, bool isPeerRead) =>
        DropBesideARenamedInstanceAsync(isRemoved, async (runner, connection, listener, direct, connections, dropAsync, ct) =>
        {
            Task SaveAsync(MonitoredServer server, string key, string value) =>
                runner.SaveCollectorStateAsync(server.ServerId, AgentActivityCollector.Instance.Name, new Dictionary<string, string> { [key] = value }, ct);
            await SaveAsync(listener, AgentActivityCollector.FilterStateKey, "a filter");
            await SaveAsync(listener, AgentActivityCollector.InstanceStateKey, isPeerRead ? "SQL-B" : "SQL-A");
            await SaveAsync(direct, AgentActivityCollector.StampStateKey, ServerEpoch.Serialize(new(new DateTime(2030, 1, 1), isPeerRead ? "SQL-B" : "SQL-C")));
            var before = await runner.GetCollectorStateAsync(listener.ServerId, AgentActivityCollector.Instance.Name, ct);
            var unreadable = (isPeerRead ? direct : listener).ServerId;
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.collector_state RENAME TO collector_state_kept");
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE FUNCTION collect.refuse_state() RETURNS text LANGUAGE plpgsql VOLATILE AS $f$ BEGIN RAISE EXCEPTION 'refused'; END $f$");
            await DarlingMcpTestData.ExecAsync(connection, ct, $@"
CREATE VIEW collect.collector_state AS
SELECT k.server_id, k.collector_name, k.state_key,
       CASE WHEN k.server_id = {unreadable} AND k.collector_name = '{AgentActivityCollector.Instance.Name}' THEN collect.refuse_state() ELSE k.state_value END AS state_value,
       k.updated_at
FROM collect.collector_state_kept AS k");

            await dropAsync();

            Assert.Empty(connections.Drops);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DROP VIEW collect.collector_state");
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.collector_state_kept RENAME TO collector_state");
            Assert.Equal(before, await runner.GetCollectorStateAsync(listener.ServerId, AgentActivityCollector.Instance.Name, ct));
        });

    internal static DarlingWorker WorkerFor(MonitoredServerRegistryState registry, NpgsqlDataSource store, ILogger? logger = null) =>
        new(logger is null ? NullLogger<DarlingWorker>.Instance : new ForwardingLogger(logger), NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), registry, new CollectorRuntimeState(),
            new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = store,
        };

    private sealed class ForwardingLogger(ILogger inner) : ILogger<DarlingWorker>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            inner.Log(logLevel, eventId, state, exception, formatter);
    }

    [Fact]
    public Task SwitchingTheCollectorOff_DropsTheSessionOnce_UnlessAnEnabledPeerHasAMark() => RunAsync(async (store, connection, ct) =>
    {
        var config = new MonitoredServer { Name = "off", Host = "agent-off" };
        var peer = new MonitoredServer { Name = "peer", Host = "agent-off", ReadOnlyIntent = true };
        var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), installId: () => "0a1b2c3d");
        var connections = new DropConnections { Reached = "SAME" };
        runner.AgentActivityDropConnectionForTests = connections.OpenAsync;
        var registry = new MonitoredServerRegistryState();
        registry.Publish([config, peer]);
        var worker = WorkerFor(registry, store);
        DarlingWorker.ServerLoopState Connected() => new()
        {
            Config = config,
            Runtime = new ServerRuntime
            {
                Config = config, ConnectionString = "Server=tcp:agent-off,1433", Target = new CollectorTargetInfo(), StorageName = config.StorageName, ServerId = config.ServerId,
            },
        };
        foreach (var server in new[] { config, peer })
        {
            await AgentIdentityStore.MarkAsync(store, server.ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
            await runner.SaveCollectorStateAsync(server.ServerId, ServerEpoch.IdentityCarrierCollectors[0],
                new Dictionary<string, string> { [ServerEpoch.IdentityStateKey] = ServerEpoch.Serialize(new(new DateTime(2030, 1, 1), "SAME")) }, ct);
        }

        await runner.SaveCollectorStateAsync(config.ServerId, AgentActivityCollector.Instance.Name,
            new Dictionary<string, string> { [AgentActivityCollector.FilterStateKey] = "a filter" }, ct);

        var state = Connected();
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now, ct);
        Assert.Empty(connections.Opened);

        worker.ScheduleOverridesForTest = [new(config.ServerId, AgentActivityCollector.Instance.Name, null, null, Enabled: false)];
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now, ct);
        Assert.Empty(connections.Drops);
        connections.Opened.Clear();

        /* The peer's mark goes. A refused drop is tried again five minutes later, and one that worked is not repeated. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config.agent_identities WHERE server_id = $1", peer.ServerId);
        state = Connected();
        connections.Refuse = true;
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now, ct);
        connections.Refuse = false;
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(1), ct);
        Assert.Single(connections.Opened);
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(6), ct);
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddDays(1), ct);
        Assert.Equal(2, connections.Opened.Count);
        Assert.Equal(string.Empty, (await runner.GetCollectorStateAsync(config.ServerId, AgentActivityCollector.Instance.Name, ct))[AgentActivityCollector.FilterStateKey]);
    });
}
