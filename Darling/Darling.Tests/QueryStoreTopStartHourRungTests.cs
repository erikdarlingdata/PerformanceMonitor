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
/// Darling rung V344 (#10929): <c>start_hour</c> on <c>collect.query_store_top_hourly</c> and <c>top_start_built_seq</c> on
/// <c>collect.query_store_compose_stamp_built</c>, both nullable with no DEFAULT, under V296's lock timeout. Both tables are plain on every store.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStoreTopStartHourRungTests
{
    [Fact]
    public void TheRungIsRegisteredAtItsVersion_UnderTheLockTimeout()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == QueryStoreComposeStamp.TopStartHourRungVersion);
        Assert.Equal(344, rung.Version);
        Assert.Equal("query-store-top-start-hour", rung.Name);
        Assert.Equal(
            "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20).ToString(CultureInfo.InvariantCulture) + "s';\n"
            + QueryStoreComposeStamp.TopStartHourSql,
            rung.Sql);
        Assert.Equal(QueryStoreComposeStamp.TopStartHourRungVersion, PgMigrations.Scripts[^1].Version);
    }

    private static async Task<(NpgsqlConnection Connection, ScratchPostgres Scratch)> OpenAsync(CancellationToken ct)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V344 test.");
        var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return (connection, scratch);
    }

    [Fact]
    public async Task BothColumnsExistAsNullableWithNoDefault_AndARerunAppliesCleanly()
    {
        var ct = TestContext.Current.CancellationToken;
        var (c, scratch) = await OpenAsync(ct);
        await using var _ = scratch;
        await using var __ = c;

        foreach (var (table, column, type) in new[]
        {
            ("query_store_top_hourly", "start_hour", "timestamp without time zone"),
            ("query_store_compose_stamp_built", "top_start_built_seq", "bigint"),
        })
        {
            await using var command = new NpgsqlCommand(
                "SELECT data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = $1 AND column_name = $2", c);
            command.Parameters.AddWithValue(table);
            command.Parameters.AddWithValue(column);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), $"{table}.{column} is missing");
            Assert.Equal(type, reader.GetString(0));
            Assert.Equal("YES", reader.GetString(1));
            Assert.True(reader.IsDBNull(2), $"{table}.{column} has a default");
        }

        /* The store one rung short, with a built hour holding a row: the rung applies again and the old row reads NULL. */
        await using (var seed = new NpgsqlCommand(@"
ALTER TABLE collect.query_store_top_hourly DROP COLUMN start_hour;
ALTER TABLE collect.query_store_compose_stamp_built DROP COLUMN top_start_built_seq;
DELETE FROM darling_schema_version WHERE version >= 344;
INSERT INTO collect.query_store_top_hourly (hour, server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, wide_rows, execution_count_sum)
VALUES (TIMESTAMP '2026-01-13 10:00:00', 1, 'db', 1, 1, 'h', 'Regular', 1, 1);", c))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(PgMigrations.Scripts.Count(s => s.Version >= QueryStoreComposeStamp.TopStartHourRungVersion), await PgMigrations.MigrateAsync(c, ct));
        await using var read = new NpgsqlCommand("SELECT count(*) FROM collect.query_store_top_hourly WHERE start_hour IS NULL", c);
        Assert.Equal(1L, Convert.ToInt64(await read.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));
    }

    /// <summary>Neither table is a hypertable on a TimescaleDB store, so the ADD COLUMN never meets a compressed chunk.</summary>
    [Fact]
    public async Task NeitherTableIsAHypertable_OnATimescaleStore()
    {
        var ct = TestContext.Current.CancellationToken;
        var (c, scratch) = await OpenAsync(ct);
        await using var _ = scratch;
        await using var __ = c;
        var timescale = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(!timescale, "TimescaleDB is not available on the live store.");
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);

        await using var count = new NpgsqlCommand(
            "SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect' AND hypertable_name IN ('query_store_top_hourly', 'query_store_compose_stamp_built')", c);
        Assert.Equal(0L, Convert.ToInt64(await count.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));
        await using var any = new NpgsqlCommand("SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect'", c);
        Assert.True(Convert.ToInt64(await any.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) > 0, "no collector table was converted, so the check proves nothing");
    }
}
