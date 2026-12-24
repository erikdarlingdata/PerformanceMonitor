/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12643: a login without <c>pg_read_all_stats</c> gets a NULL <c>queryid</c> for other roles' statements. Those rows
/// are left out and the login's own statements are still read.
/// </summary>
[Collection("pg-cluster-roles")]
public sealed class PgStatementStatsHiddenRowsLiveTests
{
    private const string Role = "pm12643_stats";

    [Fact]
    public async Task ALoginWithoutReadAllStats_StillReadsItsOwnStatements()
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(admin), "Set DARLING_TEST_PG to a Postgres connection string to run the hidden statement rows test.");

        var ct = TestContext.Current.CancellationToken;
        await using var target = await ScratchPostgres.CreateAsync(admin!, ct, emptyStore: true);
        await using var owner = new NpgsqlConnection(target.ConnectionString);
        await owner.OpenAsync(ct);
        await ExecAsync(owner, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", ct);
        await ExecAsync(owner, $"DROP ROLE IF EXISTS {Role}", ct);
        await ExecAsync(owner, $"CREATE ROLE {Role} LOGIN PASSWORD '{Role}'", ct);
        try
        {
            await ExecAsync(owner, "SELECT 'run by another role'", ct);

            var asRole = new NpgsqlConnectionStringBuilder(target.ConnectionString) { Username = Role, Password = Role, Pooling = false }.ConnectionString;
            await using var connection = new NpgsqlConnection(asRole);
            await connection.OpenAsync(ct);
            await ExecAsync(connection, "SELECT 'run by the login'", ct);

            var context = new CollectorContext
            {
                ServerId = -1264301,
                ServerName = "pm12643-target",
                CollectionTime = LiveClock.Now(),
                Deltas = new CollectorDeltaCalculator(),
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = connection.PostgreSqlVersion.Major },
            };
            Assert.True(await DarlingCollectorRunner.ResolvePgExtensionSchemasAsync(context, PgStatementStatsCollector.Instance, connection, null, ct));

            await using var command = new NpgsqlCommand(PgStatementStatsCollector.Instance.BuildQuery(context).Text, connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = await PgStatementStatsCollector.Instance.ReadAsync(reader, context, ct);

            await using var roleId = new NpgsqlCommand($"SELECT '{Role}'::regrole::oid::bigint", owner);
            var userId = (long)(await roleId.ExecuteScalarAsync(ct))!;
            Assert.NotEmpty(rows);
            Assert.All(rows, row => Assert.Equal(userId, row.UserId));
        }
        finally
        {
            await ExecAsync(owner, $"DROP ROLE IF EXISTS {Role}", CancellationToken.None);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
