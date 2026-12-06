/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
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
}
