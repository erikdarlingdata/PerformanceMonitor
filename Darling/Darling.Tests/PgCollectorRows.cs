/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>Runs a PostgreSQL collector's own statement against a test database and returns the rows it reads (#14673).</summary>
/* #1776 own-store: this class holds no test and only hands out the connection string. Each test that uses it makes its own
   database through ScratchPostgres and is in the live-postgres collection. */
internal static class PgCollectorRows
{
    internal static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }

    internal static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    internal static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The rows of the statement the collector builds for <paramref name="major"/>, which need not be this server's version.</summary>
    internal static async Task<List<TRow>> CollectAsync<TRow>(
        ICollectorDefinition<TRow> collector, NpgsqlConnection connection, int major, CancellationToken ct)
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
        await using var command = new NpgsqlCommand(collector.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await collector.ReadAsync(reader, context, ct);
    }

    internal static async Task<DateTime> UtcInstantAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Assert.IsType<DateTime>(await command.ExecuteScalarAsync(ct));
    }

    /// <summary>The instant in UTC, and without a zone: the store's column takes no value of kind Utc.</summary>
    internal static void AssertNaiveUtc(DateTime expected, DateTime? actual)
    {
        Assert.Equal(expected, actual);
        Assert.Equal(DateTimeKind.Unspecified, actual!.Value.Kind);
    }
}
