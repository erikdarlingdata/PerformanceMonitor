/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #1119: the host's REAL enumerated loop for <c>ssrs_execution_log</c>, on a fake SQL Server target that lists two report server catalogs and
/// answers each one's <c>[catalog].sys.sp_executesql</c> read with the rows the test gives it, and records the <c>@watermark</c> each read
/// was handed. Each catalog is read from its own newest stored <c>time_end</c>, unclamped: one catalog's later rows do not move another's
/// watermark, a catalog whose read failed keeps its own, and a watermark hours old is not raised to the catch-up horizon Query Store uses.
///
/// <para><b>#1776 own-store</b>: each test creates and drops its own scratch database through <see cref="ScratchPostgres"/>, so none is in
/// the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class SsrsExecutionLogRunnerLiveTests
{
    private const int LiveServerId = -511190;
    private const string First = "ReportServer";
    private const string Second = "ReportServer$Second";
    private const string Third = "ReportServer$Third";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static ServerRuntime MakeServer() => new()
    {
        Config = new MonitoredServer { Name = "t", Host = "h" },
        ConnectionString = "Server=onprem;Database=master",
        Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.SqlServer, SqlMajorVersion = 16 },
        StorageName = "h",
        ServerId = LiveServerId,
    };

    /// <summary>The catalogs the fake lists, the rows each read returns, the catalogs whose read fails, and each read's watermark.</summary>
    private sealed class Target
    {
        public Dictionary<string, List<object[]>> Rows { get; } = new(StringComparer.Ordinal);

        public HashSet<string> FailOn { get; } = new(StringComparer.Ordinal);

        public Dictionary<string, List<DateTime?>> Watermarks { get; } = new(StringComparer.Ordinal);

        /// <summary>Runs inside a catalog's read, before its rows or its failure.</summary>
        public Action<string>? OnRead { get; set; }
    }

    /// <summary>One failed execution that ended at <paramref name="end"/>, in the 19 columns the catalog read returns.</summary>
    private static object[] Row(DateTime end, string path) =>
    [
        "RS-NODE-1", path, @"EXAMPLE\svc-reports", Guid.NewGuid().ToString("N"), "Interactive", "RPL", "Render",
        end.AddSeconds(-4), end, 120, 3000, 800, 200, "Live", "rsProcessingAborted", 2048L, 17L, DBNull.Value, DBNull.Value,
    ];

    [Fact]
    public async Task EachCatalog_IsReadFromItsOwnNewestEnd_Unclamped_AndAFailedReadKeepsItsWatermark()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to run the ssrs_execution_log runner test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var source = new NpgsqlDataSourceBuilder(scratch.ConnectionString).Build();
        var runner = new DarlingCollectorRunner(source, new CollectorDeltaCalculator());
        var target = new Target();
        runner.TargetProviderOverrideForTests = _ => new FakeTargetProvider(target);

        /* Whole seconds, so the store's microseconds compare exactly. The first catalog's newest end is five hours old, older than the hour
           Query Store's catch-up clamp allows; the second's is minutes old. */
        var now = DateTime.Now;
        now = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
        var firstEnd = now.AddHours(-5);
        var secondEnd = now.AddMinutes(-10);
        target.Rows[First] = [Row(firstEnd, "/Sales/Daily")];
        target.Rows[Second] = [Row(secondEnd, "/HR/Headcount")];

        /* Pass 1: no watermark yet for either catalog. */
        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);
        Assert.Equal(new DateTime?[] { null }, target.Watermarks[First]);
        Assert.Equal(new DateTime?[] { null }, target.Watermarks[Second]);

        /* Pass 2: each catalog from its own newest end. The first catalog's read fails; the second ships a newer row. */
        target.FailOn.Add(First);
        target.Rows[Second] = [Row(now.AddMinutes(-2), "/HR/Headcount")];
        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);
        Assert.Equal(firstEnd, target.Watermarks[First][^1]);
        Assert.Equal(secondEnd, target.Watermarks[Second][^1]);

        /* Pass 3: the failed catalog is read again from where it was, not from the other catalog's newer end. */
        target.FailOn.Clear();
        target.Rows[First] = [];
        target.Rows[Second] = [];
        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);
        Assert.Equal(firstEnd, target.Watermarks[First][^1]);
        Assert.Equal(now.AddMinutes(-2), target.Watermarks[Second][^1]);
    }

    [Fact]
    public async Task ACatalogWhoseStoredWatermarkCannotBeRead_IsNotReadThatPass_SoNoDayOfLogIsStoredTwice()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to run the ssrs_execution_log runner test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var source = new NpgsqlDataSourceBuilder(scratch.ConnectionString).Build();
        var runner = new DarlingCollectorRunner(source, new CollectorDeltaCalculator());
        var target = new Target();
        runner.TargetProviderOverrideForTests = _ => new FakeTargetProvider(target);

        var now = DateTime.Now;
        now = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
        var firstEnd = now.AddHours(-5);
        var secondEnd = now.AddMinutes(-10);
        target.Rows[First] = [Row(firstEnd, "/Sales/Daily")];
        target.Rows[Second] = [Row(secondEnd, "/HR/Headcount")];

        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);
        Assert.Equal(2, await CountRowsAsync(source, ct));
        var readsAfterFirstPass = (target.Watermarks[First].Count, target.Watermarks[Second].Count);

        /* The watermark read fails (its column is gone for a while), so the null it would give reads as a first run. Every item failing makes
           the run throw, which this test does not look at: what it looks at is that neither catalog was read, so nothing was stored again. */
        await RenameEndColumnAsync(source, "time_end", "time_end_away", ct);
        await Record.ExceptionAsync(() => runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct));
        await RenameEndColumnAsync(source, "time_end_away", "time_end", ct);

        Assert.Equal(readsAfterFirstPass, (target.Watermarks[First].Count, target.Watermarks[Second].Count));
        Assert.Equal(2, await CountRowsAsync(source, ct));

        /* The next pass reads the watermarks again and each catalog is read from its own newest end. */
        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);
        Assert.Equal(firstEnd, target.Watermarks[First][^1]);
        Assert.Equal(secondEnd, target.Watermarks[Second][^1]);
    }

    /// <summary>
    /// #13142: the loop holds the pool's only connection and lends it to each catalog's watermark read. The store drops that connection
    /// after the first catalog, so the second catalog's watermark read fails and it is not read. The third must be read from its own
    /// newest end and stored, on a reopened connection.
    /// </summary>
    [Fact]
    public async Task WithOneStoreConnection_AWatermarkReadThatBreaksIt_CostsOnlyThatCatalog()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to run the ssrs_execution_log runner test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var source = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = true, MinPoolSize = 0, MaxPoolSize = 1, Timeout = 2 }.ConnectionString);
        var runner = new DarlingCollectorRunner(source, new CollectorDeltaCalculator());
        var target = new Target();
        runner.TargetProviderOverrideForTests = _ => new FakeTargetProvider(target);

        var now = DateTime.Now;
        now = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
        target.Rows[First] = [Row(now.AddHours(-5), "/Sales/Daily")];
        target.Rows[Second] = [Row(now.AddMinutes(-20), "/HR/Headcount")];
        target.Rows[Third] = [Row(now.AddMinutes(-10), "/Ops/Stock")];

        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);
        Assert.Equal(3, await CountRowsAsync(source, ct));

        target.FailOn.Add(First);
        target.Rows[Second] = [Row(now.AddMinutes(-2), "/HR/Headcount")];
        target.Rows[Third] = [Row(now.AddMinutes(-1), "/Ops/Stock")];
        target.OnRead = catalog =>
        {
            if (catalog == First)
            {
                DropStoreConnections(scratch.ConnectionString);
            }
        };
        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);

        Assert.Equal(now.AddHours(-5), target.Watermarks[First][^1]);
        Assert.Single(target.Watermarks[Second]);
        Assert.Equal(now.AddMinutes(-10), target.Watermarks[Third][^1]);
        Assert.Equal(4, await CountRowsAsync(source, ct));

        /* The next pass reads the skipped catalog from where it was. */
        target.OnRead = null;
        target.FailOn.Clear();
        target.Rows[First] = [];
        target.Rows[Third] = [];
        await runner.RunAsync(SsrsExecutionLogCollector.Instance, MakeServer(), ct);
        Assert.Equal(now.AddMinutes(-20), target.Watermarks[Second][^1]);
        Assert.Equal(5, await CountRowsAsync(source, ct));
    }

    /// <summary>Ends every other client session of the scratch database and waits until each is gone.</summary>
    private static void DropStoreConnections(string connectionString)
    {
        using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString);
        connection.Open();
        using var command = new NpgsqlCommand(
            "SELECT count(pg_terminate_backend(pid, 10000)) FROM pg_stat_activity"
            + " WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()",
            connection);
        command.ExecuteScalar();
    }

    private static async Task<long> CountRowsAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var command = source.CreateCommand("SELECT count(*) FROM collect.ssrs_execution_log WHERE server_id = " + LiveServerId.ToString(System.Globalization.CultureInfo.InvariantCulture));
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task RenameEndColumnAsync(NpgsqlDataSource source, string from, string to, CancellationToken ct)
    {
        await using var command = source.CreateCommand($"ALTER TABLE collect.ssrs_execution_log RENAME COLUMN {from} TO {to}");
        await command.ExecuteNonQueryAsync(ct);
    }

    private sealed class FakeTargetProvider(Target target) : ITargetProvider
    {
        public CollectorTargetEngine Engine => CollectorTargetEngine.SqlServer;

        public DbConnection CreateConnection(string connectionString) => new FakeConnection(connectionString);

        public DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds) =>
            new FakeCommand(query, (FakeConnection)connection, target);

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

    private sealed class FakeCommand(CollectorQuery query, FakeConnection owner, Target target) : DbCommand
    {
        private const string ItemPrefix = "EXECUTE [";

        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string CommandText { get; set; } = query.Text;
        public override int CommandTimeout { get; set; }
        public override CommandType CommandType { get; set; }
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        protected override DbConnection? DbConnection { get => owner; set { } }
        protected override DbParameterCollection DbParameterCollection => throw new NotSupportedException();
        protected override DbTransaction? DbTransaction { get; set; }
        public override void Cancel() { }
        public override int ExecuteNonQuery() => throw new NotSupportedException();
        public override object? ExecuteScalar() => null;
        public override void Prepare() { }
        protected override DbParameter CreateDbParameter() => throw new NotSupportedException();
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => Open();
        protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) =>
            Task.FromResult(Open());

        /* The catalog read is the EXECUTE [catalog].sys.sp_executesql form; anything else that opens a reader is the catalog list. */
        private DbDataReader Open()
        {
            var text = CommandText.TrimStart();
            if (!text.StartsWith(ItemPrefix, StringComparison.Ordinal))
            {
                return new Reader(target.Rows.Keys.Order(StringComparer.Ordinal).Select(name => new object[] { name }).ToArray());
            }

            var close = text.IndexOf("].sys.sp_executesql", StringComparison.Ordinal);
            var catalog = text[ItemPrefix.Length..close].Replace("]]", "]", StringComparison.Ordinal);
            var watermark = query.Parameters.Single(p => p.Name == "@watermark").Value as DateTime?;
            if (!target.Watermarks.TryGetValue(catalog, out var seen))
            {
                target.Watermarks[catalog] = seen = [];
            }

            seen.Add(watermark);
            target.OnRead?.Invoke(catalog);
            if (target.FailOn.Contains(catalog))
            {
                throw new InvalidOperationException("the catalog read failed");
            }

            return new Reader(target.Rows.GetValueOrDefault(catalog)?.ToArray() ?? []);
        }
    }

    private sealed class Reader(object[][] rows) : DbDataReader
    {
        private int _row = -1;
        private object[] Cur => rows[_row];

        public override bool Read() => ++_row < rows.Length;
        public override bool NextResult() => false;
        public override string GetString(int o) => (string)Cur[o];
        public override DateTime GetDateTime(int o) => (DateTime)Cur[o];
        public override bool IsDBNull(int o) => Cur[o] is DBNull;
        public override object GetValue(int o) => Cur[o];
        public override int FieldCount => rows.Length == 0 ? 0 : rows[0].Length;
        public override bool HasRows => rows.Length > 0;
        public override bool IsClosed => false;
        public override int Depth => 0;
        public override int RecordsAffected => -1;
        public override object this[int o] => Cur[o];
        public override object this[string n] => throw new NotSupportedException();
        public override bool GetBoolean(int o) => throw new NotSupportedException();
        public override byte GetByte(int o) => throw new NotSupportedException();
        public override long GetBytes(int o, long d, byte[]? b, int bo, int l) => throw new NotSupportedException();
        public override char GetChar(int o) => throw new NotSupportedException();
        public override long GetChars(int o, long d, char[]? b, int bo, int l) => throw new NotSupportedException();
        public override string GetDataTypeName(int o) => throw new NotSupportedException();
        public override decimal GetDecimal(int o) => throw new NotSupportedException();
        public override double GetDouble(int o) => throw new NotSupportedException();
        public override IEnumerator GetEnumerator() => throw new NotSupportedException();
        public override Type GetFieldType(int o) => throw new NotSupportedException();
        public override float GetFloat(int o) => throw new NotSupportedException();
        public override Guid GetGuid(int o) => throw new NotSupportedException();
        public override short GetInt16(int o) => throw new NotSupportedException();
        public override int GetInt32(int o) => (int)Cur[o];
        public override long GetInt64(int o) => (long)Cur[o];
        public override string GetName(int o) => throw new NotSupportedException();
        public override int GetOrdinal(string n) => throw new NotSupportedException();
        public override int GetValues(object[] v) => throw new NotSupportedException();
    }
}
