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

        var web = await DarlingWebEndpoints.AgentActivityBodyAsync(store, null, marked, null, Now, ct);
        Assert.Equal(4, (int)web!["count"]!);
        Assert.Null(await DarlingWebEndpoints.AgentActivityBodyAsync(store, 1, null, null, Now, ct));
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
        Assert.Equal(status, (string?)(await DarlingWebEndpoints.AgentActivityBodyAsync(store, ServerId, null, null, Now, ct))!["status"]);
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
        runner.AttentionSessionDropForTests = (_, _, _) => Task.CompletedTask;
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

    /// <summary>A read-only registration through a listener, whose runs left the session on SQL-B and then on SQL-C.</summary>
    private static async Task<(ServerRuntime Runtime, DarlingCollectorRunner Runner, DropConnections Connections)> OnTwoReplicasAsync(NpgsqlDataSource store, CancellationToken ct)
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
        runner.AttentionSessionDropForTests = (_, _, _) => Task.CompletedTask;
        runner.AgentActivityDropConnectionForTests = connections.OpenAsync;
        foreach (var instance in new[] { "SQL-B", "SQL-C" })
        {
            var context = new CollectorContext
            {
                ServerId = config.ServerId, ServerName = "s", CollectionTime = Now, Deltas = new CollectorDeltaCalculator(), State = await runner.GetCollectorStateAsync(config.ServerId, AgentActivityCollector.Instance.Name, ct),
                AgentLogins = [new AgentLogin(1, "agent")],
            };
            await runner.SaveCollectorStateAsync(
                config.ServerId, AgentActivityCollector.Instance.Name,
                DarlingCollectorRunner.StateAfter(new AgentActivityEnsure(AgentActivitySessionStep.Create, null, null, null, null, instance), context, Now), ct);
        }

        return (runtime, runner, connections);
    }

    [Fact]
    public Task ADropThatReachesAnotherReplica_LeavesTheSessionAndItsState_AndIsTriedAgain() => RunAsync(async (store, _, ct) =>
    {
        var (runtime, runner, connections) = await OnTwoReplicasAsync(store, ct);
        var registry = new MonitoredServerRegistryState();
        registry.Publish([runtime.Config]);
        var logger = new DarlingSelfAlertTests.CapturingLogger();
        var worker = WorkerFor(registry, store, logger);
        worker.ScheduleOverridesForTest = [new(runtime.ServerId, AgentActivityCollector.Instance.Name, null, null, Enabled: false)];
        var state = new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime };
        Task<Dictionary<string, string>> StoredAsync() => runner.GetCollectorStateAsync(runtime.ServerId, AgentActivityCollector.Instance.Name, ct);
        var before = await StoredAsync();
        Assert.NotEmpty(before[AgentActivityCollector.FilterStateKey]);

        connections.Reached = "SQL-A";
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now, ct);
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(4), ct);
        Assert.Equal(ApplicationIntent.ReadOnly, new SqlConnectionStringBuilder(Assert.Single(connections.Opened)).ApplicationIntent);
        Assert.Empty(connections.Drops);
        Assert.Equal(before, await StoredAsync());
        Assert.Equal(Now.AddMinutes(5), state.AgentActivityDropDueUtc);

        /* One of its two replicas leaves the other one to a later try. */
        connections.Reached = "sql-b";
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(5), ct);
        Assert.Single(connections.Drops);
        Assert.Equal("SQL-C", (await StoredAsync())[AgentActivityCollector.InstancesStateKey]);

        connections.Reached = "SQL-C";
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(10), ct);
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddDays(1), ct);
        Assert.Equal(2, connections.Drops.Count);
        Assert.Equal(string.Empty, (await StoredAsync())[AgentActivityCollector.InstancesStateKey]);
        Assert.Single(logger.Entries, e => e.Message.Contains("the connection reached", StringComparison.Ordinal));
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ARemovedServersDropThatReachesAnotherReplica_IsTriedAgain_UnlessTheServerIsBack(bool isBack) => RunAsync(async (store, _, ct) =>
    {
        var (runtime, runner, connections) = await OnTwoReplicasAsync(store, ct);
        var registry = new MonitoredServerRegistryState();
        registry.Publish([]);
        var worker = WorkerFor(registry, store);

        connections.Reached = "SQL-A";
        await worker.DropRemovedServerSessionsAsync([new(runtime.Config, runtime, LongQueryTraceApplied: false)], runner, ct);
        Assert.Equal(ApplicationIntent.ReadOnly, new SqlConnectionStringBuilder(Assert.Single(connections.Opened)).ApplicationIntent);
        Assert.Empty(connections.Drops);

        registry.Publish(isBack ? [runtime.Config] : []);
        var now = DateTime.UtcNow;
        connections.Reached = "SQL-B";
        await worker.RetryRemovedAgentActivityDropsAsync(runner, now, ct);
        Assert.Empty(connections.Drops);
        await worker.RetryRemovedAgentActivityDropsAsync(runner, now.AddMinutes(6), ct);
        connections.Reached = "SQL-C";
        await worker.RetryRemovedAgentActivityDropsAsync(runner, now.AddMinutes(12), ct);
        await worker.RetryRemovedAgentActivityDropsAsync(runner, now.AddDays(1), ct);
        Assert.Equal(isBack ? 0 : 2, connections.Drops.Count);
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
        var connections = new DropConnections();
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
        Assert.Equal(0, connections.Opened.Count);

        worker.ScheduleOverridesForTest = [new(config.ServerId, AgentActivityCollector.Instance.Name, null, null, Enabled: false)];
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now, ct);
        Assert.Equal(0, connections.Opened.Count);

        /* The peer's mark goes. A refused drop is tried again five minutes later, and one that worked is not repeated. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config.agent_identities WHERE server_id = $1", peer.ServerId);
        state = Connected();
        connections.Refuse = true;
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now, ct);
        connections.Refuse = false;
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(1), ct);
        Assert.Equal(1, connections.Opened.Count);
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddMinutes(6), ct);
        await worker.DropAgentActivitySessionWhenOffAsync(state, runner, Now.AddDays(1), ct);
        Assert.Equal(2, connections.Opened.Count);
        Assert.Equal(string.Empty, (await runner.GetCollectorStateAsync(config.ServerId, AgentActivityCollector.Instance.Name, ct))[AgentActivityCollector.FilterStateKey]);
    });
}
