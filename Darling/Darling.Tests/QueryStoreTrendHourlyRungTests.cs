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
/// #13117: the rung that adds <c>collect.query_store_trend_hourly</c>, its (hour, server_id) index, and <c>trend_built_seq</c> on
/// <c>collect.query_store_compose_stamp_built</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStoreTrendHourlyRungTests
{
    private static async Task<long> CountAsync(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task TheRungAddsTheTableTheIndexAndTheColumn_LeavesABuiltPairUnbuiltForIt_AndRunsAgainWithoutLoss()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live #13117 rung test.");
        var version = PgMigrations.Scripts.Single(m => m.Name == "query-store-trend-hourly").Version;
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);

        const string objects = @"
SELECT (SELECT count(*) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_store_compose_stamp_built' AND column_name = 'trend_built_seq' AND is_nullable = 'YES' AND column_default IS NULL)
     + (SELECT count(*) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'query_store_trend_hourly' AND indexname = 'ix_query_store_trend_hourly_hour_server')";
        Assert.Equal(2, await CountAsync(c, objects, ct));

        /* The store one rung short, with a built pair on the ledger. */
        await RungRewindArtifacts.DropSentinelsAboveAsync(c, version - 1, ct);
        Assert.Equal(0, await CountAsync(c, objects, ct));
        await using (var seed = new NpgsqlCommand($@"
DELETE FROM darling_schema_version WHERE version >= {version};
INSERT INTO collect.query_store_compose_stamp_built (server_id, hour, late_seq, built_seq) VALUES (1, TIMESTAMP '2026-01-13 10:00:00', 0, 0);", c))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(PgMigrations.Scripts.Count(s => s.Version >= version), await PgMigrations.MigrateAsync(c, ct));
        Assert.Equal(2, await CountAsync(c, objects, ct));
        Assert.Equal(1, await CountAsync(c, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE trend_built_seq IS NULL", ct));

        /* A second run keeps the table's row and the ledger's value. */
        await using (var fill = new NpgsqlCommand($@"
INSERT INTO collect.query_store_trend_hourly (hour, server_id, last_collection_time, wide_rows) VALUES (TIMESTAMP '2026-01-13 10:00:00', 1, TIMESTAMP '2026-01-13 10:05:00', 3);
UPDATE collect.query_store_compose_stamp_built SET trend_built_seq = 0;
DELETE FROM darling_schema_version WHERE version >= {version};", c))
        {
            await fill.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(PgMigrations.Scripts.Count(s => s.Version >= version), await PgMigrations.MigrateAsync(c, ct));
        Assert.Equal(1, await CountAsync(c, "SELECT count(*) FROM collect.query_store_trend_hourly WHERE wide_rows = 3", ct));
        Assert.Equal(1, await CountAsync(c, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE trend_built_seq = 0", ct));
    }
}
