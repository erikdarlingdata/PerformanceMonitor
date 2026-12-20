/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12055 (V388): a store at V387 gains <c>collect.pg_wait_insights.sql_db_id</c> from the rung, and the rung applies once.
/// #1776 own-store: the live test mints its own database through <c>ScratchPostgres</c>.
/// </summary>
public sealed class PgWaitInsightsDbIdLiveTests
{
    private static async Task<bool> HasColumnAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'pg_wait_insights' AND column_name = 'sql_db_id' AND data_type = 'text' AND is_nullable = 'YES' AND column_default IS NULL",
            connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture) == 1;
    }

    [Fact]
    public async Task AStoreAtV387_GainsTheColumnFromV388_AndTheRungAppliesOnce()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the V388 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Equal(388, PgWaitInsightsDbId.Version);
        Assert.True(await HasColumnAsync(connection, ct));

        /* Back to V387: the column and V388's stamp are gone, as on a store that last ran an older build. */
        await using (var rewind = new NpgsqlCommand(
            "ALTER TABLE collect.pg_wait_insights DROP COLUMN sql_db_id; DELETE FROM darling_schema_version WHERE version >= 388", connection))
        {
            await rewind.ExecuteNonQueryAsync(ct);
        }

        Assert.False(await HasColumnAsync(connection, ct));

        Assert.Equal(LadderCounts.Above(387), await PgMigrations.MigrateAsync(connection, ct));
        Assert.True(await HasColumnAsync(connection, ct));
        Assert.Equal(0, await PgMigrations.MigrateAsync(connection, ct));
    }
}
