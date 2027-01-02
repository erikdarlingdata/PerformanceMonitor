/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Which tables the compression settings read reports as already set up, so the service does not alter them again.
/// <para><b>#1776 own-store</b>: each test mints its own scratch database, so the class is not in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class CompressionEnabledStateRowsLiveTests
{
    [Fact]
    public async Task OnlyTheStoresOwnTables_WithExactlyTheWantedSettings_CountAsSetUp()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run this live test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescale = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescale, "Compression settings need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        /* One column, two columns, and an order of its own, each as the product sets it. */
        foreach (var table in new[] { "wait_stats", "collection_log", "query_stats" })
        {
            await EnableAsync("collect." + table, TimescaleSupport.CompressionSegmentByFor(table), TimescaleSupport.CompressionOrderByFor(table));
        }

        /* Two with another setting: a different column, and one of the two wanted columns. */
        await EnableAsync("collect.memory_stats", "server_name", null);
        await EnableAsync("collect.file_io_stats", "server_id", null);

        /* Tables of the same names in another schema: one set up where the store's is not, and the reverse. */
        await ExecAsync("CREATE SCHEMA other");
        foreach (var (table, segmentBy) in new[] { ("memory_stats", "server_id"), ("wait_stats", "server_name") })
        {
            await ExecAsync($"CREATE TABLE other.{table} (collection_time timestamp NOT NULL, server_id integer, server_name text)");
            await ExecAsync($"SELECT create_hypertable('other.{table}', 'collection_time')");
            await EnableAsync("other." + table, segmentBy, null);
        }

        /* Read only: a statement that writes fails here, and the read then answers null. */
        await ExecAsync("SET default_transaction_read_only = on");
        var converged = await TimescaleSupport.ReadTablesNeedingCompressionEnableAsync(connection, null, ct);

        Assert.NotNull(converged);
        Assert.Equal(["collection_log", "query_stats", "wait_stats"], converged.Order(StringComparer.Ordinal));

        Task EnableAsync(string table, string segmentBy, string? orderBy) => ExecAsync(
            $"ALTER TABLE {table} SET (timescaledb.compress, timescaledb.compress_segmentby = '{segmentBy}'"
            + (orderBy is null ? ")" : $", timescaledb.compress_orderby = '{orderBy}')"));

        async Task ExecAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
