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
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Darling rung V341 (#10573): <c>collect.server_properties.virtual_machine_type</c> and <c>database_name</c>, two nullable text columns
/// with no DEFAULT, and the stamp that writes them onto the row the COPY stores.
/// </summary>
[Collection("live-postgres")]
public sealed class ServerPropertiesHostFactsRungTests
{
    private const int RungVersion = 341;

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == RungVersion);
        Assert.Equal("server-properties-host-facts", rung.Name);
        Assert.Equal(ServerPropertiesHostFacts.MigrationSql, rung.Sql);
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V341 test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, ct);
    }

    [Fact]
    public Task BothColumnsExistAsNullableTextWithNoDefault() => WithStoreAsync(async (c, ct) =>
    {
        foreach (var column in new[] { "virtual_machine_type", "database_name" })
        {
            await using var command = new NpgsqlCommand(
                "SELECT data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'server_properties' AND column_name = $1",
                c);
            command.Parameters.AddWithValue(column);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), $"{column} is missing");
            Assert.Equal("text", reader.GetString(0));
            Assert.Equal("YES", reader.GetString(1));
            Assert.True(reader.IsDBNull(2), $"{column} has a default");
        }
    });

    [Fact]
    public Task TheStampWritesBothFactsOntoTheCopiedRow_AndARowWithNeitherIsLeftNull() => WithStoreAsync(async (c, ct) =>
    {
        const string name = "host-facts-stamp";
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        var at = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-1));
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition) VALUES ($1, $2, $3, $4, 'Standard Edition (64-bit)', '16.0.4135.4', 2)",
            CollectionIdGenerator.Next(), at, id, name);

        static ServerPropertiesCollector.Row Row(string? vm, string? db) => new(
            "Standard Edition (64-bit)", "16.0.4135.4", "RTM", null, 2, 8, 2, 16384, 1, 4, false, false, null, null, null, null, null,
            null, null, null, 0, null, vm, db);

        await using (var tx = await c.BeginTransactionAsync(ct))
        {
            Assert.Equal(0, await ServerPropertiesHostFacts.StampAsync(c, tx, id, at, new[] { Row(null, null) }, 30, null, ct));
            Assert.Equal(1, await ServerPropertiesHostFacts.StampAsync(c, tx, id, at, new[] { Row("HYPERVISOR", "master") }, 30, null, ct));
            await tx.CommitAsync(ct);
        }

        await using var command = new NpgsqlCommand(
            "SELECT virtual_machine_type, database_name FROM server_properties WHERE server_id = $1 AND collection_time = $2", c);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(at);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal("HYPERVISOR", reader.GetString(0));
        Assert.Equal("master", reader.GetString(1));
    });

    private static readonly MethodInfo WriteBatchMethod = typeof(DarlingCollectorRunner)
        .GetMethod("WriteBatchAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static ServerPropertiesCollector.Row HostRow(string? vm, string? db) => new(
        "Standard Edition (64-bit)", "16.0.4135.4", "RTM", null, 2, 8, 2, 16384, 1, 4, false, false, null, null, null, null, null,
        null, null, null, 0, null, vm, db);

    /// <summary>
    /// One server_properties batch through the runner's own store write (the entry every collection path calls), then both facts read
    /// back from the stored row. Returns the rows written and the two columns.
    /// </summary>
    private static async Task<(int Written, string? Vm, string? Db)> WriteThroughTheRunnerAsync(
        NpgsqlConnection c, string connectionString, string name, ServerPropertiesCollector.Row row, CancellationToken ct)
    {
        var id = ServerIdHelper.GetDeterministicHashCode(name);
        var at = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-1));
        await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);

        var deltas = new CollectorDeltaCalculator();
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var runner = new DarlingCollectorRunner(dataSource, deltas);
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = name, Host = name },
            ConnectionString = "Server=" + name,
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = name,
            ServerId = id,
            EngineEdition = 2,
        };
        var context = new CollectorContext
        {
            ServerId = id,
            ServerName = name,
            CollectionTime = at,
            Deltas = deltas,
            Target = server.Target,
        };

        var task = (Task)WriteBatchMethod.MakeGenericMethod(typeof(ServerPropertiesCollector.Row)).Invoke(
            runner,
            new object?[] { c, ServerPropertiesCollector.Instance, new List<ServerPropertiesCollector.Row> { row }, server, at, context, ct })!;
        await task;
        var written = (int)task.GetType().GetProperty("Result")!.GetValue(task)!;

        await using var command = new NpgsqlCommand(
            "SELECT virtual_machine_type, database_name FROM collect.server_properties WHERE server_id = $1 AND collection_time = $2", c);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(at);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "the runner stored no server_properties row");
        var result = (written, reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1));
        Assert.False(await reader.ReadAsync(ct), "the runner stored more than one server_properties row");
        return result;
    }

    private static async Task WithRunnerStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V341 test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(connection, scratch.ConnectionString, ct);
    }

    [Fact]
    public Task TheRunnersStoreWrite_StoresBothFactsOnTheServerPropertiesRow() => WithRunnerStoreAsync(async (c, cs, ct) =>
    {
        var (written, vm, db) = await WriteThroughTheRunnerAsync(c, cs, "host-facts-runner", HostRow("HYPERVISOR", "SalesDb"), ct);
        Assert.Equal(1, written);
        Assert.Equal("HYPERVISOR", vm);
        Assert.Equal("SalesDb", db);
    });

    [Fact]
    public Task TheRunnersStoreWrite_StoresARowWithNeitherFact_WithBothColumnsNull() => WithRunnerStoreAsync(async (c, cs, ct) =>
    {
        var (written, vm, db) = await WriteThroughTheRunnerAsync(c, cs, "host-facts-runner-null", HostRow(null, null), ct);
        Assert.Equal(1, written);
        Assert.Null(vm);
        Assert.Null(db);
    });

    /// <summary>
    /// The collector's own read of a 21-column result: ordinal 19 is the host type and 20 the connected database, and a 19-column
    /// result (an older query shape) leaves both NULL.
    /// </summary>
    [Fact]
    public async Task TheCollectorsRead_TakesTheHostTypeFromOrdinal19_AndTheDatabaseFromOrdinal20()
    {
        static DataTable Table(int columns, string? vm, string? db)
        {
            var types = new[]
            {
                typeof(string), typeof(string), typeof(string), typeof(string), typeof(string), typeof(int), typeof(int), typeof(int),
                typeof(long), typeof(int), typeof(int), typeof(bool), typeof(bool), typeof(string), typeof(DateTime), typeof(string),
                typeof(string), typeof(int), typeof(string), typeof(string), typeof(string),
            };
            var values = new object?[]
            {
                "server", "Standard Edition (64-bit)", "16.0.4135.4", "RTM", null, 2, 8, 2, 16384L, 1, 4, false, false, null,
                new DateTime(2026, 1, 5, 0, 0, 0, DateTimeKind.Utc), "Windows", "Standalone", 0, null, vm, db,
            };
            var table = new DataTable();
            for (var i = 0; i < columns; i++)
            {
                table.Columns.Add("c" + i.ToString(System.Globalization.CultureInfo.InvariantCulture), types[i]);
            }

            table.Rows.Add(values.Take(columns).Select(static v => v ?? DBNull.Value).ToArray());
            return table;
        }

        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "host-facts-read",
            CollectionTime = new DateTime(2026, 1, 5, 0, 0, 0, DateTimeKind.Utc),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
        };
        var ct = TestContext.Current.CancellationToken;

        using (var reader = Table(21, "HYPERVISOR", "SalesDb").CreateDataReader())
        {
            var row = Assert.Single(await ServerPropertiesCollector.Instance.ReadAsync(reader, context, ct));
            Assert.Equal("HYPERVISOR", row.VirtualMachineType);
            Assert.Equal("SalesDb", row.DatabaseName);
            Assert.Equal("Standalone", row.AgReplicaRole);
            Assert.Null(row.TimeZoneId);
        }

        using (var reader = Table(21, null, null).CreateDataReader())
        {
            var row = Assert.Single(await ServerPropertiesCollector.Instance.ReadAsync(reader, context, ct));
            Assert.Null(row.VirtualMachineType);
            Assert.Null(row.DatabaseName);
        }

        using (var reader = Table(19, "HYPERVISOR", "SalesDb").CreateDataReader())
        {
            var row = Assert.Single(await ServerPropertiesCollector.Instance.ReadAsync(reader, context, ct));
            Assert.Null(row.VirtualMachineType);
            Assert.Null(row.DatabaseName);
        }
    }
}
