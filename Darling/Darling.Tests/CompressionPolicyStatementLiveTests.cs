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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The compression policy a new store gets from <see cref="TimescaleSupport.AddCompressionPolicySql(string)"/> (#4510).</summary>
/* #1776 own-store: the database is this class's own, made through ScratchPostgres. */
public sealed class CompressionPolicyStatementLiveTests
{
    [Fact]
    public async Task ANewPolicy_WaitsTheStaggeredHoursOnAHeavyTable_AndThePlainDayOnAnother()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression policy test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The live compression policy test needs TimescaleDB.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        Assert.Equal(TimeSpan.FromHours(25), await AddAndReadAsync(connection, "query_store_stats", ct));
        Assert.Equal(TimeSpan.FromHours(24), await AddAndReadAsync(connection, "memory_stats", ct));
    }

    /// <summary>Adds the policy to a table that has none and returns the age at which it compresses a chunk.</summary>
    private static async Task<TimeSpan> AddAndReadAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        await ExecAsync(connection, $"SELECT remove_compression_policy('collect.{table}', if_exists => true)", ct);
        await ExecAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{table}"), ct);
        await ExecAsync(connection, TimescaleSupport.AddCompressionPolicySql(table), ct);
        await using var command = new NpgsqlCommand($@"
SELECT EXTRACT(EPOCH FROM (j.config->>'compress_after')::interval)::double precision
FROM timescaledb_information.jobs AS j
WHERE j.hypertable_schema = 'collect' AND j.hypertable_name = '{table}'
AND   (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')", connection);
        return TimeSpan.FromSeconds((double)(await command.ExecuteScalarAsync(ct))!);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
