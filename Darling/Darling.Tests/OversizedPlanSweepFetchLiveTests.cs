/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and touches nothing else. */
/// <summary>
/// #3392: what the oversized-plan sweep does to a monitored server. Each pending plan costs its own connection and one command,
/// so large plans never share a result set, and the handle is bound wide enough to arrive whole. A truncated handle converts
/// cleanly, matches nothing and reads as an evicted plan.
/// </summary>
public sealed class OversizedPlanSweepFetchLiveTests
{
    [Fact]
    public async Task EachPendingPlan_CostsOneConnectionAndOneCommand_WithItsHandleBoundWhole()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live sweep fetch test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, null, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

        /* A plan handle is varbinary(64): "0x" and 128 hex characters. */
        var handles = new[] { "0x" + new string('A', 128), "0x" + new string('B', 128), "0x" + new string('C', 128) };
        await OversizedPlanBacklogIntake.RecordSightingsAsync(
            postgres, 4801, OversizedPlanBacklog.QueryStatsCollectorName,
            Array.ConvertAll(handles, h => new OversizedPlanObservation(h, h, 0, -1, "db", "0x1", 5_000_000)),
            DateTime.UtcNow, null, ct);

        var target = new RecordingTarget();
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "example-sql-01", Host = "example-sql-01" },
            ConnectionString = "Server=example-sql-01",
            Target = new CollectorTargetInfo(),
            StorageName = "example-sql-01",
            ServerId = 4801,
        };

        await OversizedPlanBacklogSweep.RunAsync(postgres, [server], null, ct, target);

        Assert.Equal(handles.Length, target.Connections.Count);
        Assert.Equal(target.Connections, target.CommandConnections);
        Assert.Equal(handles.Length, target.Handles.Count);
        Assert.All(target.Handles, handle =>
        {
            Assert.Contains((string)handle.Value, handles);
            Assert.True(handle.Size >= ((string)handle.Value).Length, $"@plan_handle is bound {handle.Size} wide for {((string)handle.Value).Length} characters");
        });
    }

    /// <summary>Records each connection opened and each command made on it. Every fetch answers with no row.</summary>
    private sealed class RecordingTarget : ITargetProvider
    {
        public List<DbConnection> Connections { get; } = [];
        public List<DbConnection> CommandConnections { get; } = [];
        public List<(object Value, int Size)> Handles { get; } = [];

        public CollectorTargetEngine Engine => CollectorTargetEngine.SqlServer;

        public DbConnection CreateConnection(string connectionString)
        {
            var connection = new StopDuringReadIsCancellationRunnerTests.FakeConnection(connectionString);
            Connections.Add(connection);
            return connection;
        }

        public DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds)
        {
            CommandConnections.Add(connection);

            /* The parameter as the real SQL Server provider binds it, which is where a narrow type would cut the handle. */
            using var unopened = new SqlConnection();
            using var real = TargetProviders.For(new CollectorTargetInfo()).CreateCommand(query, unopened, commandTimeoutSeconds);
            var handle = (SqlParameter)real.Parameters["@plan_handle"];
            Handles.Add((handle.Value, handle.Size));

            return new StopDuringReadIsCancellationRunnerTests.FakeCommand(
                query.Text, (StopDuringReadIsCancellationRunnerTests.FakeConnection)connection, NoPlanRow);
        }

        private static DbDataReader NoPlanRow()
        {
            var table = new DataTable();
            table.Columns.Add("query_plan", typeof(string));
            return table.CreateDataReader();
        }

        public CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout) => CollectorTargetFault.Unclassified;
        public string WithDatabase(string connectionString, string databaseName) => throw new NotSupportedException();
        public (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
            string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope) =>
            throw new NotSupportedException();
    }
}
