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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10202 on Darling. An Azure SQL Database whose monitoring user lacks VIEW DEFINITION answers every catalog read empty with no
/// error, so index_object_stats recorded SUCCESS with 0 rows and the object stats reads said <c>empty</c>. Three real paths here:
/// the worker's PERMISSIONS arm (the run row), the object stats tools' precondition arm (what a caller reads), and the runner's
/// per-database loop (which databases count: a logical server lists master beside the user databases, and master's grant says
/// nothing about the monitored data).
/// </summary>
[Collection("live-postgres")]
public sealed class IndexObjectStatsGrantPreconditionLiveTests
{
    /* #1776 own-store: every row is keyed by a distinctive fake server id and removed in the cleanup. */
    private const int WorkerServerId = -1020201;
    private const int RunnerServerId = -1020202;
    private const string Collector = "index_object_stats";
    private const string ToolServerName = "grant-precondition-e2e";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// The worker's catch arm: a run that throws the grant failure writes PERMISSIONS with the sentence that names the GRANT, not
    /// ERROR. The object stats tools then answer <c>precondition</c> with that sentence, from the same stored run.
    /// </summary>
    [Fact]
    public async Task AGrantFailure_IsStoredAsPermissions_AndTheObjectStatsToolsAnswerPrecondition()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live grant precondition test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, WorkerServerId, ToolServerName, ct);
            await using var postgres = NpgsqlDataSource.Create(cs!);

            var grant = new AzureDatabaseGrantMissingException("Sales", "monitor_user", "monitor_login");
            var config = new MonitoredServer { Name = ToolServerName, Host = ToolServerName };
            var runtime = new ServerRuntime
            {
                Config = config,
                ConnectionString = "Server=tcp:grant-precondition,1433;Initial Catalog=master;Encrypt=True",
                Target = new CollectorTargetInfo { IsAzureSqlDb = true },
                StorageName = ToolServerName,
                ServerId = WorkerServerId,
            };
            var server = new DarlingWorker.ServerLoopState { Config = config, Runtime = runtime };
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
            var worker = new DarlingWorker(
                NullLogger<DarlingWorker>.Instance,
                NullLoggerFactory.Instance,
                new McpRuntimeState(),
                new WebRuntimeState(),
                new MonitoredServerRegistryState(),
                new CollectorRuntimeState(),
                new WebTlsCertificateState(),
                new BaselineCache(),
                new ReadLatencyAccumulator())
            {
                StoreForTests = postgres,
                DispatchOverrideForTests = (_, _, _) => Task.FromException<CollectorRunResult>(grant),
            };

            var effective = StoreConfigProvider.ResolveSchedule(Collector, WorkerServerId, worker.ScheduleOverridesForTest);
            await worker.RunOnLoadAsync(server, runner, Collector, WorkerServerId, effective, ct);

            var row = Assert.Single(await ReadRunRowsAsync(connection, WorkerServerId, ct));
            Assert.Equal("PERMISSIONS", row.Status);
            Assert.Equal(grant.Message, row.Message);

            var sizes = await DarlingMcpObjectStatsTools.GetTableIndexSizes(postgres, ToolServerName);
            using var answer = JsonDocument.Parse(sizes);
            Assert.Equal("precondition", answer.RootElement.GetProperty("status").GetString());
            Assert.Contains(grant.Message, answer.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    /// <summary>The databases of one logical server and what each answers: true holds the grant (zero rows, a true empty), false lacks it.</summary>
    public static IEnumerable<object[]> MasterCases() =>
    [
        /* (a) the user databases hold the grant and master does not: a success, and no note names master. */
        ["master,alpha,zeta", "alpha:grant,zeta:grant,master:lack", false, null!],
        /* (b) every user database lacks the grant: PERMISSIONS whatever master answers. */
        ["master,alpha,zeta", "alpha:lack,zeta:lack,master:grant", true, null!],
        ["master,alpha,zeta", "alpha:lack,zeta:lack,master:lack", true, null!],
        /* A user database whose read times out before another is found to lack the grant hides neither the grant nor the failure (#14214). */
        ["master,alpha,zeta", "alpha:timeout,zeta:lack,master:grant", true, null!],
        ["master,alpha,zeta", "alpha:timeout,zeta:lack,master:lack", true, null!],
        /* (c) some user databases lack it: a success that keeps the rows and names only those databases. */
        ["master,alpha,zeta", "alpha:rows,zeta:lack,master:lack", false, "zeta"],
    ];

    [Theory]
    [MemberData(nameof(MasterCases))]
    public async Task MastersGrantIsNoEvidenceAboutTheUserDatabases(string listed, string answers, bool throws, string? notedDatabase)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live grant precondition test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(cs!);
            var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
            var byDatabase = ParseAnswers(answers);
            runner.TargetProviderOverrideForTests = _ => new BatchProvider(byDatabase);
            runner.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string>(listed.Split(',')));

            var server = new ServerRuntime
            {
                Config = new MonitoredServer { Name = "t", Host = "h" },
                ConnectionString = "Server=azure;Database=master",
                Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
                StorageName = "h",
                ServerId = RunnerServerId,
            };

            if (throws)
            {
                var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(() => runner.RunAsync(IndexObjectStatsCollector.Instance, server, ct));
                Assert.NotEqual("master", ex.DatabaseName);
            }
            else
            {
                var result = await runner.RunAsync(IndexObjectStatsCollector.Instance, server, ct);

                Assert.Equal(byDatabase.ContainsValue("rows") ? 1 : 0, result.Rows);
                if (notedDatabase is null)
                {
                    Assert.Null(result.Note);
                }
                else
                {
                    Assert.NotNull(result.Note);
                    Assert.Contains(notedDatabase, result.Note!, StringComparison.Ordinal);
                    Assert.DoesNotContain("master", result.Note!.Split("first error")[0], StringComparison.Ordinal);
                    Assert.Contains("1 of 2", result.Note!, StringComparison.Ordinal);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteRowsAsync);
        }
    }

    /// <summary>#14214: a lost connection ends the run ahead of a missing grant, so the worker drops the runtime and reconnects.</summary>
    [Theory]
    [InlineData("alpha:lack,zeta:reset,master:lack")]
    [InlineData("alpha:reset,zeta:lack,master:lack")]
    [InlineData("alpha:lack,zeta:reset,master:grant")]
    [InlineData("alpha:lack,zeta:lack,master:reset")]
    public async Task ALostConnection_EndsTheRunAheadOfAMissingGrant(string answers)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live grant precondition test.");

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator())
        {
            TargetProviderOverrideForTests = _ => new BatchProvider(ParseAnswers(answers)),
            AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "master", "alpha", "zeta" }),
        };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "t", Host = "h" },
            ConnectionString = "Server=azure;Database=master",
            Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
            StorageName = "h",
            ServerId = RunnerServerId,
        };

        var ex = await Assert.ThrowsAsync<SqlException>(
            () => runner.RunAsync(IndexObjectStatsCollector.Instance, server, TestContext.Current.CancellationToken));

        Assert.Equal(10054, ex.Number);
    }

    /// <summary>#14214: a database that outlives its wall-clock budget is as unread as one whose statement times out.</summary>
    [Fact]
    public async Task ADatabaseOverItsBudget_AndOneWithoutTheGrant_EndTheRunAsTheMissingGrant()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live grant precondition test.");

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator())
        {
            TargetProviderOverrideForTests = _ => new BatchProvider(ParseAnswers("alpha:grant,zeta:grant,master:grant")),
            AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "master", "alpha", "zeta" }),
        };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "t", Host = "h" },
            ConnectionString = "Server=azure;Database=master",
            Target = new CollectorTargetInfo { IsAzureSqlDb = true, Engine = CollectorTargetEngine.SqlServer },
            StorageName = "h",
            ServerId = RunnerServerId,
        };

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            () => runner.RunAsync(new BudgetProbe(), server, TestContext.Current.CancellationToken));

        Assert.Equal("zeta", ex.DatabaseName);
    }

    /// <summary>A per-database collector whose read of alpha outlives its budget, whose read of zeta finds no grant, and that finds nothing in master.</summary>
    private sealed class BudgetProbe : CollectorDefinitionBase<int>
    {
        public override string Name => "budget_probe";

        public override string TargetTable => "budget_probe";

        public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = [new CollectorColumn("value", CollectorColumnType.Integer)];

        public override TimeSpan? PerItemWallClockBudget => TimeSpan.FromMilliseconds(200);

        public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

        public override CollectorQuery BuildQuery(CollectorContext context) => new("SELECT value = 1;");

        public override async ValueTask<List<int>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
        {
            if (context.CurrentDatabaseName == "alpha")
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }

            return context.CurrentDatabaseName == "zeta" ? throw new AzureDatabaseGrantMissingException("zeta", "monitor_user") : [];
        }

        public override void WritePayload(int row, ICollectorRowWriter writer, CollectorContext context) => throw new NotSupportedException();
    }

    private static Dictionary<string, string> ParseAnswers(string answers)
    {
        var map = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var pair in answers.Split(','))
        {
            var parts = pair.Split(':');
            map[parts[0]] = parts[1];
        }

        return map;
    }

    private static async Task<List<(string Status, string? Message)>> ReadRunRowsAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT status, error_message FROM collection_log WHERE server_id = $1 AND collector_name = $2", connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(Collector);
        var rows = new List<(string, string?)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        return rows;
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var id in new[] { WorkerServerId, RunnerServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM index_object_stats WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collector_state WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", id);
        }
    }

    /// <summary>
    /// The batch an Azure database answers: the index rows (none, or one row), then the grant probe. master and the user databases
    /// each answer for themselves.
    /// </summary>
    private static DbDataReader Batch(string answer, string database)
    {
        if (answer == "timeout")
        {
            throw new TimeoutException("the read timed out");
        }

        if (answer == "reset")
        {
            throw LongQueryTraceReadOnlyIntentTests.SqlExceptionFactory.Create(10054, 20, "the connection was reset");
        }

        var set = new DataSet();
        var rows = set.Tables.Add("rows");
        for (var i = 0; i < 60; i++)
        {
            rows.Columns.Add("c" + i, typeof(object));
        }

        if (answer == "rows")
        {
            var row = new object[60];
            Array.Fill(row, DBNull.Value);
            row[1] = database;
            row[2] = 5;
            row[3] = "dbo";
            row[4] = 100;
            row[5] = "Posts";
            row[6] = 1;
            rows.Rows.Add(row);
        }

        var probe = set.Tables.Add("probe");
        probe.Columns.Add("has_view_definition", typeof(int));
        probe.Columns.Add("database_user", typeof(string));
        probe.Columns.Add("database_name", typeof(string));
        probe.Columns.Add("login_name", typeof(string));
        probe.Rows.Add(answer == "lack" ? 0 : 1, "monitor_user", database, "monitor_login");
        return set.CreateDataReader();
    }

    private sealed class BatchProvider(Dictionary<string, string> answers) : ITargetProvider
    {
        public CollectorTargetEngine Engine => CollectorTargetEngine.SqlServer;

        public DbConnection CreateConnection(string connectionString) => new FakeConnection(connectionString);

        public DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds) =>
            new FakeCommand(answers, (FakeConnection)connection);

        public CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout) => CollectorTargetFault.Unclassified;

        public string WithDatabase(string connectionString, string databaseName) => "db=" + databaseName;

        public (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
            string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope) =>
            throw new NotSupportedException();
    }

    private sealed class FakeConnection(string connectionString) : DbConnection
    {
        private string _cs = connectionString;

        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string ConnectionString { get => _cs; set => _cs = value ?? string.Empty; }
        public override string Database => string.Empty;
        public override string DataSource => string.Empty;
        public override string ServerVersion => string.Empty;
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        public override Task OpenAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }

    private sealed class FakeCommand(Dictionary<string, string> answers, FakeConnection owner) : DbCommand
    {
        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string CommandText { get; set; } = string.Empty;
        public override int CommandTimeout { get; set; }
        public override CommandType CommandType { get; set; }
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        protected override DbConnection? DbConnection { get; set; }
        protected override DbParameterCollection DbParameterCollection => throw new NotSupportedException();
        protected override DbTransaction? DbTransaction { get; set; }
        public override void Cancel() { }
        public override int ExecuteNonQuery() => throw new NotSupportedException();
        public override object? ExecuteScalar() => throw new NotSupportedException();
        public override void Prepare() { }
        protected override DbParameter CreateDbParameter() => throw new NotSupportedException();
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => Open();
        protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) =>
            Task.FromResult(Open());

        private DbDataReader Open()
        {
            var database = owner.ConnectionString.StartsWith("db=", StringComparison.Ordinal) ? owner.ConnectionString[3..] : "master";
            return Batch(answers[database], database);
        }
    }
}
