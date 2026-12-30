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
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#14086: the ensure and the file read of the agent activity session on a real SQL Server.</summary>
[Trait("LiveSql", "leg")]
public sealed class AgentActivityLiveSqlTests
{
    /* The ensure and the read under test run over the main pair, which the leg sets to the monitoring login. The login and the final
       clean-up are scaffolding and take the admin pair when it is set, and the main pair when it is not. */
    private static string? ConnectionString(bool admin = false)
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

        Task<AgentActivitySessionStep> EnsureAsync(params AgentLogin[] logins) =>
            DarlingAgentActivitySession.EnsureAsync(connectionString!, "test", session, logins, isAwsRds: false, logger: null, ct);

        async Task<List<AgentActivityCollector.Row>> ReadAsync(params AgentLogin[] logins)
        {
            var context = new CollectorContext
            {
                ServerId = 1, ServerName = "s", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator(),
                AlwaysOnSessionName = session, AgentLogins = logins, State = state,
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
            Assert.Equal((7L, "sql_batch_completed", "42", "master"), (batch.IdentityId, batch.EventType, batch.RequestTag, batch.DatabaseName));
            Assert.NotNull(batch.DurationMicroseconds);
            Assert.Equal(1L, batch.RowCount);
            var call = Assert.Single(first, r => r.StatementText!.Contains("rpc_" + suffix, StringComparison.Ordinal));
            Assert.Equal(("rpc_completed", "sp_executesql"), (call.EventType, call.ObjectName));
            Assert.DoesNotContain(first, r => r.StatementText!.Contains("other_" + suffix, StringComparison.Ordinal));

            await RunAsync(agent, $"SELECT marker = N'second_{suffix}';");
            Assert.Equal(AgentActivitySessionStep.Recreate, await EnsureAsync(marked));
            Assert.Contains("second_" + suffix, Assert.Single(await ReadAsync(marked)).StatementText, StringComparison.Ordinal);

            /* A bookmark whose file is gone reads the files from their start. */
            state[AgentActivityCollector.BookmarkStateKey] = state[AgentActivityCollector.BookmarkStateKey].Replace(".xel", "9.xel", StringComparison.Ordinal);
            Assert.Equal(first.Count + 1, (await ReadAsync(marked)).Count);

            Assert.Empty(await ReadAsync());
            await using var left = new SqlCommand($"SELECT COUNT_BIG(*) FROM sys.server_event_sessions AS ses WHERE ses.name = N'{session}';", admin);
            Assert.Equal(0L, await left.ExecuteScalarAsync(ct));
        }
        finally
        {
            await RunAsync(admin, AgentActivityXeSession.BuildDropIfExistsSql(session));
            await RunAsync(admin, $"IF SUSER_ID(N'{login.Replace("'", "''", StringComparison.Ordinal)}') IS NOT NULL DROP LOGIN [{login}];");
            if (state.TryGetValue(AgentActivityCollector.BookmarkStateKey, out var bookmark)
                && AgentActivityCollector.Bookmark.Parse(bookmark) is { } last
                && int.Parse(admin.ServerVersion.Split('.')[0], System.Globalization.CultureInfo.InvariantCulture) >= 15)
            {
                await RunAsync(admin, $"EXECUTE sys.xp_delete_files N'{last.File[..(last.File.IndexOf(session, StringComparison.Ordinal) + session.Length)]}*.xel';");
            }
        }
    }
}
