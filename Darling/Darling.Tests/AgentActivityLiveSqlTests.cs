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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#14086: the ensure and the file read of the agent activity session on a real SQL Server. #1776 own-store: the runner test uses its own scratch database.</summary>
[Trait("LiveSql", "leg")]
public sealed class AgentActivityLiveSqlTests
{
    /* The ensure and the read under test run over the main pair, which the leg sets to the monitoring login. The login and the final
       clean-up are scaffolding and take the admin pair when it is set, and the main pair when it is not. */
    internal static string? ConnectionString(bool admin = false)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrWhiteSpace(host) || Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1")
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        if (admin && !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER")))
        {
            user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER");
            password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");
        }

        var builder = new SqlConnectionStringBuilder { DataSource = host, InitialCatalog = "master", TrustServerCertificate = true, IntegratedSecurity = string.IsNullOrEmpty(user) };
        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    [Fact]
    public async Task TheMarkedLoginsStatements_AreReadOnce_AcrossAReplacedSession()
    {
        var connectionString = ConnectionString();
        Assert.SkipWhen(connectionString is null, "DARLING_TEST_SQL not set, or DARLING_TEST_SQL_READONLY=1");
        var ct = TestContext.Current.CancellationToken;

        await using var admin = new SqlConnection(ConnectionString(admin: true));
        await admin.OpenAsync(ct);
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var (login, password) = ($"agent'login_{suffix}", $"{Guid.NewGuid():N}aA1!");
        var session = AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, suffix, AlwaysOnXeSessionKind.AgentActivity);
        var state = new Dictionary<string, string>();
        async Task RunAsync(SqlConnection connection, string sql)
        {
            await using var command = new SqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }

        async Task<AgentActivitySessionStep> EnsureAsync(params AgentLogin[] logins)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            var ensure = await DarlingAgentActivitySession.EnsureAsync(connection, "instance", "test", session, logins, lastFilters: [], isAwsRds: false, logger: null, ct);
            Assert.Equal(ensure.Step == AgentActivitySessionStep.Recreate && ensure.Fault is null, ensure.Note is not null);
            return ensure.Fault is null ? ensure.Step : throw ensure.Fault;
        }

        async Task<List<AgentActivityCollector.Row>> ReadAsync(params AgentLogin[] logins)
        {
            var context = new CollectorContext
            {
                ServerId = 1, ServerName = "s", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator(),
                AlwaysOnSessionName = session, AgentLogins = logins, State = state,
                AgentActivityReplicas = AgentActivityReplicas.Parse(state.GetValueOrDefault(AgentActivityCollector.ReplicasStateKey)),
            };
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            await using var command = DarlingCollectorRunner.CreateCollectorCommand(AgentActivityCollector.Instance.BuildQuery(context), connection, 60);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = await AgentActivityCollector.Instance.ReadAsync(reader, context, ct);
            foreach (var (key, value) in context.StagedItemState)
            {
                state[key] = value;
            }

            return rows;
        }

        try
        {
            await RunAsync(admin, $"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}';");
            var marked = new AgentLogin(7, login);
            var more = Enumerable.Range(0, 30).Select(i => new AgentLogin(100 + i, $"no_such_agent_login_{suffix}_{i}")).Append(marked).ToArray();
            Assert.Equal(AgentActivitySessionStep.Create, await EnsureAsync(marked));
            Assert.Equal(AgentActivitySessionStep.None, await EnsureAsync(marked));

            var agentBuilder = new SqlConnectionStringBuilder(connectionString)
            {
                IntegratedSecurity = false, UserID = login, Password = password, ApplicationName = "agent request:42", Pooling = false,
            };
            await using var agent = new SqlConnection(agentBuilder.ConnectionString);
            await agent.OpenAsync(ct);
            await RunAsync(agent, $"SELECT marker = N'batch_{suffix}';");
            await using (var rpc = new SqlCommand($"SELECT marker = N'rpc_{suffix}', n = @n;", agent))
            {
                rpc.Parameters.AddWithValue("@n", 1);
                await rpc.ExecuteNonQueryAsync(ct);
            }

            await Assert.ThrowsAsync<SqlException>(() => RunAsync(agent, "EXECUTE sys.sp_configure N'show advanced options', 1; RECONFIGURE;"));
            await RunAsync(admin, $"SELECT marker = N'other_{suffix}';");

            /* Replacing the session writes its buffers to the file, so the read needs no wait for the dispatch. */
            Assert.Equal(AgentActivitySessionStep.Recreate, await EnsureAsync(more));
            Assert.Equal(AgentActivitySessionStep.None, await EnsureAsync(more));
            var first = await ReadAsync(more);

            /* A set of logins too long for a predicate leaves the session as it is. */
            var tooMany = Enumerable.Range(0, 100).Select(i => new AgentLogin(200 + i, $"no_such_agent_login_{suffix}_{i}")).ToArray();
            await Assert.ThrowsAsync<InvalidOperationException>(() => EnsureAsync(tooMany));
            Assert.Equal(AgentActivitySessionStep.None, await EnsureAsync(more));
            var batch = Assert.Single(first, r => r.StatementText!.Contains("batch_" + suffix, StringComparison.Ordinal));
            Assert.Equal((7L, "batch", "42", "master"), (batch.IdentityId, batch.EventType, batch.RequestTag, batch.DatabaseName));
            Assert.NotNull(batch.DurationMicroseconds);
            Assert.Equal(1L, batch.RowCount);
            var call = Assert.Single(first, r => r.StatementText!.Contains("rpc_" + suffix, StringComparison.Ordinal));
            Assert.Equal(("rpc", "sp_executesql"), (call.EventType, call.ObjectName));
            Assert.Contains(first, r => r.EventType == "error" && r.IdentityId == 7 && r.RequestTag == "42" && r.StatementText!.StartsWith("Error ", StringComparison.Ordinal));
            Assert.DoesNotContain(first, r => r.StatementText!.Contains("other_" + suffix, StringComparison.Ordinal));

            await RunAsync(agent, $"SELECT marker = N'second_{suffix}';");
            Assert.Equal(AgentActivitySessionStep.Recreate, await EnsureAsync(marked));
            Assert.Contains("second_" + suffix, Assert.Single(await ReadAsync(marked)).StatementText, StringComparison.Ordinal);

            /* A bookmark whose file is gone reads the files from their start. */
            state[AgentActivityCollector.ReplicasStateKey] = state[AgentActivityCollector.ReplicasStateKey].Replace(".xel", "9.xel", StringComparison.Ordinal);
            Assert.Equal(first.Count + 1, (await ReadAsync(marked)).Count);

            Assert.Empty(await ReadAsync());
            await using var left = new SqlCommand($"SELECT COUNT_BIG(*) FROM sys.server_event_sessions AS ses WHERE ses.name = N'{session}';", admin);
            Assert.Equal(0L, await left.ExecuteScalarAsync(ct));
        }
        finally
        {
            await RunAsync(admin, AgentActivityXeSession.BuildDropIfExistsSql(session));
            await RunAsync(admin, $"IF SUSER_ID(N'{login.Replace("'", "''", StringComparison.Ordinal)}') IS NOT NULL DROP LOGIN [{login}];");
            if (state.TryGetValue(AgentActivityCollector.ReplicasStateKey, out var replicas)
                && AgentActivityCollector.Bookmark.Parse(AgentActivityReplicas.Parse(replicas).Current.Bookmark) is { } last
                && int.Parse(admin.ServerVersion.Split('.')[0], System.Globalization.CultureInfo.InvariantCulture) >= 15)
            {
                await RunAsync(admin, $"EXECUTE sys.xp_delete_files N'{last.File[..(last.File.IndexOf(session, StringComparison.Ordinal) + session.Length)]}*.xel';");
            }
        }
    }

    [Fact]
    public async Task ASessionDroppedByHand_IsRepaired_NotedOnTheRun_AndRaisesTheAlert()
    {
        var connectionString = ConnectionString();
        var pg = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(connectionString is null || string.IsNullOrEmpty(pg), "DARLING_TEST_SQL and DARLING_TEST_PG are both needed");
        var ct = TestContext.Current.CancellationToken;
        const int serverId = 140861;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var session = AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, suffix, AlwaysOnXeSessionKind.AgentActivity);
        await using var scratch = await ScratchPostgres.CreateAsync(pg!, ct);
        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await using var admin = new SqlConnection(ConnectionString(admin: true));
        await admin.OpenAsync(ct);
        async Task DropAsync()
        {
            await using var drop = new SqlCommand(AgentActivityXeSession.BuildDropIfExistsSql(session), admin);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
        }

        var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), installId: () => suffix);
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "agent-activity-live", Host = "127.0.0.1" }, ConnectionString = connectionString!,
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.SqlServer, SqlMajorVersion = 16 }, StorageName = "agent-activity-live", ServerId = serverId,
        };
        async Task<string> RunAsync() => (await runner.RunAsync(AgentActivityCollector.Instance, server, ct)).Note ?? string.Empty;
        var harness = new DarlingSelfAlertTests.Harness { Now = DateTime.UtcNow };
        var evaluator = harness.Build();
        try
        {
            await AgentIdentityStore.MarkAsync(store, serverId, "no_such_agent_" + suffix, AgentIdentity.Login, null, "test", null, 30, ct);
            Assert.DoesNotContain("not recorded", await RunAsync(), StringComparison.Ordinal);
            Assert.Equal(AgentActivityCollector.DroppedEventsMeasurement + "=0", await RunAsync());

            await AgentIdentityStore.MarkAsync(store, serverId, "no_such_agent_too_" + suffix, AgentIdentity.Login, null, "test", null, 30, ct);
            Assert.Contains("the marked logins changed", await RunAsync(), StringComparison.Ordinal);
            await evaluator.CheckAgentActivityAsync(store, serverId, "s", ct);
            Assert.Empty(harness.Deliverer.Outcomes);

            await DropAsync();
            Assert.Contains("was missing", await RunAsync(), StringComparison.Ordinal);
            harness.Now = DateTime.UtcNow.AddMinutes(10);
            await evaluator.CheckAgentActivityAsync(store, serverId, "s", ct);
            Assert.Equal(DarlingSelfAlertEvaluator.AgentActivityStoppedMetric, Assert.Single(harness.Deliverer.Outcomes).MetricName);
            Assert.Equal(AgentActivityCollector.DroppedEventsMeasurement + "=0", await RunAsync());
        }
        finally
        {
            await DropAsync();
        }
    }
}
