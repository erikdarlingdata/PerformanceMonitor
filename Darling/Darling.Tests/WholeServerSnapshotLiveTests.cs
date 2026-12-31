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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and touches nothing shared. */

/// <summary>
/// #14066, #14196: a snapshot is read as the server's newest stamp, so a run that is still reading its databases, or that ended before
/// the last one, must leave the whole snapshot before it as the newest. Each fact drives the runner over a fake SQL Server and a real store.
/// </summary>
public sealed class WholeServerSnapshotLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #14066 snapshot tests.";
    private const int ServerId = -1406601;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadsDuringARun_ShowTheWholeSnapshotBeforeIt_AndTheNewOneAfterItsEnd(bool azure)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var seeks = 10L;
        var maxdop = "4";
        var tuning = "ON";
        var target = new FakeTarget(query => DatabaseOf(query) is not { } database
            ? [["alpha"], ["beta"]]
            : query.Text.Contains("dm_db_index_usage_stats", StringComparison.Ordinal)
                ? [IndexRow(database, 1, seeks)]
                : query.Text.Contains("database_automatic_tuning_options", StringComparison.Ordinal)
                    ? [[tuning, tuning, .. Enumerable.Repeat<object>(DBNull.Value, 36)]]
                    : [["MAXDOP", maxdop, DBNull.Value]]);
        var runner = Runner(postgres, target);

        /* The first run of a server shows nothing until it ends, never a part. */
        var during = new List<string>();
        target.OnRead = async query =>
        {
            if (DatabaseOf(query) == "beta")
            {
                during.Add(await ShownAsync());
            }
        };
        await runner.RunAsync(IndexObjectStatsCollector.Instance, Server(azure), ct);
        await runner.RunAsync(DatabaseScopedConfigCollector.Instance, Server(azure), ct);
        await runner.RunAsync(PlanCorrectionCollector.Instance, Server(azure), ct);
        Assert.Equal(["||", "alpha 10,beta 10||", "alpha 10,beta 10|alpha 4,beta 4|"], during);
        Assert.Equal("alpha 10,beta 10|alpha 4,beta 4|alpha ON,beta ON", await ShownAsync());

        during.Clear();
        seeks = 20;
        maxdop = "8";
        tuning = "OFF";
        await runner.RunAsync(IndexObjectStatsCollector.Instance, Server(azure), ct);
        await runner.RunAsync(DatabaseScopedConfigCollector.Instance, Server(azure), ct);
        await runner.RunAsync(PlanCorrectionCollector.Instance, Server(azure), ct);
        Assert.Equal(
            ["alpha 10,beta 10|alpha 4,beta 4|alpha ON,beta ON", "alpha 20,beta 20|alpha 4,beta 4|alpha ON,beta ON", "alpha 20,beta 20|alpha 8,beta 8|alpha ON,beta ON"],
            during);
        Assert.Equal("alpha 20,beta 20|alpha 8,beta 8|alpha OFF,beta OFF", await ShownAsync());

        async Task<string> ShownAsync()
        {
            var usage = await DarlingObjectStatsReader.GetIndexUsageAsync(postgres, ServerId, 100, cancellationToken: ct);
            var config = await DarlingConfigHistoryReader.GetLatestDatabaseScopedConfigAsync(postgres, ServerId, ct);
            var states = await DarlingPlanCorrectionReader.GetLatestAutomaticTuningAsync(postgres, ServerId, cancellationToken: ct);
            return string.Join(",", usage.Select(row => $"{row.DatabaseName} {row.UserSeeks}").Order(StringComparer.Ordinal))
                + "|" + string.Join(",", config.Rows.Select(row => $"{row.DatabaseName} {row.Value}").Order(StringComparer.Ordinal))
                + "|" + string.Join(",", states.Select(row => $"{row.DatabaseName} {row.ActualState}").Order(StringComparer.Ordinal));
        }

        static string? DatabaseOf(Query query) => new[] { "alpha", "beta" }.FirstOrDefault(
            name => query.Database == name || query.Text.Contains($"[{name}]", StringComparison.Ordinal));
    }

    [Fact]
    public async Task AnIndexStatisticsRunStoppedAfterOneDatabase_LeavesTheSnapshotAndTheUsageChainBeforeIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var indexes = new[] { 1, 2 };
        var target = new FakeTarget(query => [.. indexes.Select(index => IndexRow(query.Database, index, seeks: 10 * index))]);
        var runner = Runner(postgres, target);

        await runner.RunAsync(IndexObjectStatsCollector.Instance, Server(azure: true), ct);
        await TickAsync(postgres, ct);
        var whole = await NewestAsync(postgres, "index_object_stats", "collection_time", ct);
        var chain = await ChainAsync(postgres, ct);
        Assert.Equal("alpha,beta", whole.Databases);

        /* The stopped run finds one index gone and one new, and the hourly tick before the stop sees none of its rows. */
        indexes = [2, 3];
        using var stop = new CancellationTokenSource();
        target.OnOpen = async database =>
        {
            if (database == "beta")
            {
                await TickAsync(postgres, ct);
                Assert.Equal(chain, await ChainAsync(postgres, ct));
                await stop.CancelAsync();
            }
        };
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => runner.RunAsync(IndexObjectStatsCollector.Instance, Server(azure: true), stop.Token));

        Assert.Equal(whole, await NewestAsync(postgres, "index_object_stats", "collection_time", ct));
        Assert.Equal(chain, await ChainAsync(postgres, ct));
    }

    [Fact]
    public async Task AScopedConfigurationRunStoppedAfterOneDatabase_LeavesTheSnapshotBeforeIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var target = new FakeTarget(_ => [["MAXDOP", "8", DBNull.Value]]);
        var runner = Runner(postgres, target);
        await runner.RunAsync(DatabaseScopedConfigCollector.Instance, Server(azure: true), ct);
        var whole = await NewestAsync(postgres, "database_scoped_config", "capture_time", ct);
        Assert.Equal("alpha,beta", whole.Databases);

        using var stop = new CancellationTokenSource();
        target.OnOpen = database => database == "beta" ? stop.CancelAsync() : Task.CompletedTask;
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => runner.RunAsync(DatabaseScopedConfigCollector.Instance, Server(azure: true), stop.Token));

        Assert.Equal(whole, await NewestAsync(postgres, "database_scoped_config", "capture_time", ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARunTheStoreRefusesAfterOneDatabase_LeavesTheSnapshotBeforeIt(bool azure)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* On an instance the databases come from the enumeration. */
        var target = new FakeTarget(query => azure || query.Text.Contains("sp_executesql", StringComparison.Ordinal)
            ? [["MAXDOP", "8", DBNull.Value]]
            : [["alpha"], ["beta"]]);
        var runner = Runner(postgres, target);
        await runner.RunAsync(DatabaseScopedConfigCollector.Instance, Server(azure), ct);
        var whole = await NewestAsync(postgres, "database_scoped_config", "capture_time", ct);
        Assert.Equal("alpha,beta", whole.Databases);

        await using (var refuse = postgres.CreateCommand("""
            CREATE FUNCTION public.refuse_beta() RETURNS trigger LANGUAGE plpgsql AS
            $$ BEGIN IF NEW.database_name = 'beta' THEN RAISE EXCEPTION 'refused'; END IF; RETURN NEW; END $$;
            CREATE TRIGGER refuse_beta BEFORE INSERT ON collect.database_scoped_config FOR EACH ROW EXECUTE FUNCTION public.refuse_beta();
            """))
        {
            await refuse.ExecuteNonQueryAsync(ct);
        }

        await Assert.ThrowsAsync<PostgresException>(
            () => runner.RunAsync(DatabaseScopedConfigCollector.Instance, Server(azure), ct));

        Assert.Equal(whole, await NewestAsync(postgres, "database_scoped_config", "capture_time", ct));
    }

    private static object[] IndexRow(string database, int indexId, long seeks)
    {
        var row = Enumerable.Repeat<object>(DBNull.Value, 60).ToArray();
        row[0] = new DateTime(2026, 9, 1, 8, 0, 0);
        row[1] = database;
        row[2] = 7;
        row[3] = "dbo";
        row[4] = 100;
        row[5] = "Orders";
        row[6] = indexId;
        row[19] = seeks;
        row[57] = 0;
        row[58] = "n1";
        row[59] = 0;
        return row;
    }

    private static DarlingCollectorRunner Runner(NpgsqlDataSource postgres, FakeTarget target) =>
        new(postgres, new CollectorDeltaCalculator())
        {
            TargetProviderOverrideForTests = _ => target,
            AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "alpha", "beta" }),
        };

    private static ServerRuntime Server(bool azure) => new()
    {
        Config = new MonitoredServer { Name = "t", Host = "h" },
        ConnectionString = "Server=h;Database=master",
        Target = new CollectorTargetInfo { IsAzureSqlDb = azure, Engine = CollectorTargetEngine.SqlServer },
        StorageName = "h",
        ServerId = ServerId,
    };

    private static Task TickAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        ObjectUsageChainTick.RunTickAsync(
            postgres, int.MaxValue, TimeSpan.FromMinutes(5), ObjectUsageChainBuilder.BuildPairAsync, NullLogger.Instance, ct,
            new ObjectUsageChainTick.TickState());

    private static async Task<(DateTime Time, string Databases)> NewestAsync(
        NpgsqlDataSource postgres, string table, string timeColumn, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(
            $"SELECT {timeColumn}, string_agg(DISTINCT database_name, ',' ORDER BY database_name) FROM collect.{table} WHERE server_id = {ServerId} GROUP BY {timeColumn} ORDER BY {timeColumn} DESC LIMIT 1");
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetDateTime(0), reader.GetString(1));
    }

    /// <summary>The chain's three tables as text.</summary>
    private static async Task<string> ChainAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var parts = new List<string>();
        foreach (var table in new[] { ObjectUsageChain.SnapshotsTable, ObjectUsageChain.DeltasTable, ObjectUsageChain.RunsTable })
        {
            await using var command = postgres.CreateCommand(
                $"SELECT coalesce(string_agg(to_jsonb(t)::text, E'\\n' ORDER BY to_jsonb(t)::text), '') FROM {table} AS t WHERE server_id = {ServerId}");
            parts.Add((string)(await command.ExecuteScalarAsync(ct))!);
        }

        return string.Join("\n--\n", parts);
    }

    private sealed record Query(string Database, string Text);

    private sealed class FakeTarget(Func<Query, object[][]> rows) : ITargetProvider
    {
        /// <summary>Awaited with the database's name each time a per-database connection opens.</summary>
        public Func<string, Task> OnOpen { get; set; } = _ => Task.CompletedTask;

        /// <summary>Awaited each time a statement is sent, before its answer.</summary>
        public Func<Query, Task> OnRead { get; set; } = _ => Task.CompletedTask;

        public CollectorTargetEngine Engine => CollectorTargetEngine.SqlServer;

        public DbConnection CreateConnection(string connectionString) => new FakeConnection(this, connectionString);

        public DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds) =>
            new FakeCommand(async () =>
            {
                var sent = new Query(connection.Database, query.Text);
                await OnRead(sent);
                return Read(sent);
            });

        public CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout) => CollectorTargetFault.Unclassified;

        public string WithDatabase(string connectionString, string databaseName) => "db=" + databaseName;

        public (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
            string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope) =>
            throw new NotSupportedException();

        private DataTableReader Read(Query query)
        {
            var table = new DataTable();
            foreach (var row in rows(query))
            {
                while (table.Columns.Count < row.Length)
                {
                    table.Columns.Add(null, typeof(object));
                }

                table.Rows.Add(row);
            }

            return table.CreateDataReader();
        }
    }

    private sealed class FakeConnection(FakeTarget target, string connectionString) : DbConnection
    {
        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string ConnectionString { get; set; } = connectionString;
        public override string Database => ConnectionString.StartsWith("db=", StringComparison.Ordinal) ? ConnectionString[3..] : "master";
        public override string DataSource => string.Empty;
        public override string ServerVersion => string.Empty;
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        public override async Task OpenAsync(CancellationToken cancellationToken)
        {
            await target.OnOpen(Database);
            cancellationToken.ThrowIfCancellationRequested();
        }

        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }

    private sealed class FakeCommand(Func<Task<DbDataReader>> read) : DbCommand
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
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => throw new NotSupportedException();
        protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) =>
            read();
    }
}
