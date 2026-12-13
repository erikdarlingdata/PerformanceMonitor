/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Darling rung V361 (#11493): <c>collect.query_store_comparison_hourly</c>, its (hour, server_id) index, and <c>cmp_built_seq</c>, <c>cmp_fe_min</c> and
/// <c>cmp_fe_max</c> on <c>collect.query_store_compose_stamp_built</c>, under V296's lock timeout.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStoreComparisonHourlyRungTests
{
    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        /* Single fails when the rung is not in the ladder or is in it twice. What the rung does is the live test below. */
        var rung = PgMigrations.Scripts.Single(m => m.Version == QueryStoreComparisonHourly.Version);
        Assert.Equal("query-store-comparison-hourly", rung.Name);
    }

    private static async Task<(NpgsqlConnection Connection, ScratchPostgres Scratch)> OpenAsync(CancellationToken ct)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V361 test.");
        var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return (connection, scratch);
    }

    private static async Task<long> CountAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task TheRungCreatesTheTableTheIndexAndTheThreeLedgerColumns_AndAReRunIsANoOpThatKeepsTheirRows()
    {
        var ct = TestContext.Current.CancellationToken;
        var (c, scratch) = await OpenAsync(ct);
        await using var _ = scratch;
        await using var __ = c;

        const string columns = "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_store_compose_stamp_built' AND column_name IN ('cmp_built_seq', 'cmp_fe_min', 'cmp_fe_max') AND is_nullable = 'YES' AND column_default IS NULL";
        const string index = "SELECT count(*) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'query_store_comparison_hourly' AND indexname = 'ix_query_store_comparison_hourly_hour_server'";
        Assert.Equal(3, await CountAsync(c, columns, ct));
        Assert.Equal(1, await CountAsync(c, index, ct));
        Assert.Equal(0, await CountAsync(c, "SELECT count(*) FROM collect.query_store_comparison_hourly", ct));

        /* The store one rung short: the table (its index goes with it) and the columns are gone, and a built pair is on the ledger. */
        await using (var seed = new NpgsqlCommand($@"
DROP TABLE collect.query_store_comparison_hourly;
ALTER TABLE collect.query_store_compose_stamp_built DROP COLUMN cmp_built_seq, DROP COLUMN cmp_fe_min, DROP COLUMN cmp_fe_max;
DELETE FROM darling_schema_version WHERE version >= {QueryStoreComparisonHourly.Version};
INSERT INTO collect.query_store_compose_stamp_built (server_id, hour, late_seq, built_seq) VALUES (1, TIMESTAMP '2026-01-13 10:00:00', 0, 0);", c))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(PgMigrations.Scripts.Count(s => s.Version >= QueryStoreComparisonHourly.Version), await PgMigrations.MigrateAsync(c, ct));
        Assert.Equal(3, await CountAsync(c, columns, ct));
        Assert.Equal(1, await CountAsync(c, index, ct));
        Assert.Equal(1, await CountAsync(c, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE cmp_built_seq IS NULL AND cmp_fe_min IS NULL AND cmp_fe_max IS NULL", ct));

        /* A run of the rung on a store that has it changes nothing: the row of the table and the ledger's values stay. */
        await using (var fill = new NpgsqlCommand($@"
INSERT INTO collect.query_store_comparison_hourly (hour, server_id, exec_count) VALUES (TIMESTAMP '2026-01-13 10:00:00', 1, 3);
UPDATE collect.query_store_compose_stamp_built SET cmp_built_seq = 0, cmp_fe_min = TIMESTAMP '2026-01-13 09:00:00', cmp_fe_max = TIMESTAMP '2026-01-13 09:30:00';
DELETE FROM darling_schema_version WHERE version >= {QueryStoreComparisonHourly.Version};", c))
        {
            await fill.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(PgMigrations.Scripts.Count(s => s.Version >= QueryStoreComparisonHourly.Version), await PgMigrations.MigrateAsync(c, ct));
        Assert.Equal(1, await CountAsync(c, "SELECT count(*) FROM collect.query_store_comparison_hourly WHERE exec_count = 3", ct));
        Assert.Equal(1, await CountAsync(c, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE cmp_built_seq = 0 AND cmp_fe_min IS NOT NULL AND cmp_fe_max IS NOT NULL", ct));
        Assert.Equal(1, await CountAsync(c, index, ct));
    }
}
