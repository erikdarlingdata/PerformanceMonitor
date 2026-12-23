using System;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: the one test mints its own scratch database. */
/// <summary>#12817: the V405 rung on a store that already holds log rows.</summary>
public sealed class PgLogClientAddressRungTests
{
    [Fact]
    public async Task TheRung_KeepsTheStoredRows_WithNoAddress()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the V405 rung test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await ExecAsync("ALTER TABLE collect.pg_log_events DROP COLUMN client_address");
        await ExecAsync("DELETE FROM darling_schema_version WHERE version >= " + PgLogClientAddressColumn.Version);
        await ExecAsync("INSERT INTO collect.pg_log_events (collection_id, collection_time, server_id, server_name) "
            + "VALUES (1, timestamp '2026-10-19 10:00:00', 1, 'old')");

        await PgMigrations.MigrateAsync(connection, ct);

        await using var read = new NpgsqlCommand("SELECT COUNT(*), COUNT(client_address) FROM collect.pg_log_events", connection);
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(1L, reader.GetInt64(0));
        Assert.Equal(0L, reader.GetInt64(1));

        async Task ExecAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
