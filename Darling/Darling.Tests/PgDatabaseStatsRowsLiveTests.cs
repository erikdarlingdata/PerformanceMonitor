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

/// <summary>The rows the database statistics collector returns (#14673), from a throwaway database.</summary>
[Collection("live-postgres")]
public sealed class PgDatabaseStatsRowsLiveTests
{
    [Fact]
    public async Task StatsReset_IsUtc_InASessionWithAnotherTimeZone()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, "SET TimeZone = 'Asia/Tokyo'", ct);
        await ExecuteAsync(connection, "SELECT pg_stat_reset()", ct);
        var reset = await UtcInstantAsync(connection, "SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()", ct);

        var rows = await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct);

        AssertNaiveUtc(reset, rows.Single(r => r.DatabaseName == connection.Database).StatsReset);
    }

    private static async Task<DateTime> UtcInstantAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Assert.IsType<DateTime>(await command.ExecuteScalarAsync(ct));
    }

    /// <summary>The instant in UTC, and without a zone: the store's column takes no value of kind Utc.</summary>
    private static void AssertNaiveUtc(DateTime expected, DateTime? actual)
    {
        Assert.Equal(expected, actual);
        Assert.Equal(DateTimeKind.Unspecified, actual!.Value.Kind);
    }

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

    private static async Task<List<PgDatabaseStatsCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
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
        await using var command = new NpgsqlCommand(PgDatabaseStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgDatabaseStatsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
