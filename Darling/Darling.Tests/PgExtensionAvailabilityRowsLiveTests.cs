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
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>The rows the extension collector returns (#14673), from a throwaway database.</summary>
[Collection("live-postgres")]
public sealed class PgExtensionAvailabilityRowsLiveTests
{
    /// <summary>plpgsql is installed in every database. 0.1 sorts before every default version of it and 99.0 after.</summary>
    [Fact]
    public async Task AnInstalledVersion_IsOutdated_WhenItDiffersFromTheDefault_InEitherDirection()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        Assert.Equal("installed", await PlpgsqlStateAsync(connection, ct));

        foreach (var version in new[] { "0.1", "99.0" })
        {
            await ExecuteAsync(connection, $"UPDATE pg_extension SET extversion = '{version}' WHERE extname = 'plpgsql'", ct);
            Assert.Equal("outdated", await PlpgsqlStateAsync(connection, ct));
        }
    }

    private static async Task<string> PlpgsqlStateAsync(NpgsqlConnection connection, CancellationToken ct)
        => (await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct)).Single(r => r.ExtensionName == "plpgsql").State;

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<PgExtensionAvailabilityCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
        };
        await using var command = new NpgsqlCommand(PgExtensionAvailabilityCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgExtensionAvailabilityCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
