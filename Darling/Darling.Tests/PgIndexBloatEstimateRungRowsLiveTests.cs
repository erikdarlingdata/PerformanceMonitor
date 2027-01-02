/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>Migration 114 over a store that already holds measured index rows (#3234).</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgIndexBloatEstimateRungRowsLiveTests
{
    private const string AddedColumns = "index_pages, table_rows, fillfactor, est_tuple_bytes, est_leaf_pages, est_bloat_pct, est_reclaimable_bytes, pgstattuple_available";

    [Fact]
    public async Task TheRung_AddsTheEstimateColumnsEmpty_AndKeepsEveryMeasuredFigureOfAnOldRow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = await OpenAsync(scratch, ct);

        await ExecuteAsync(connection, "ALTER TABLE collect.pg_index_bloat " + string.Join(", ", AddedColumns.Split(", ").Select(c => "DROP COLUMN " + c)), ct);
        await StoreRowSeed.InsertAsync(connection, "pg_index_bloat", 14673, "pm14673", LiveClock.Now(), ct,
            ("index_name", "orders_pkey"), ("index_bytes", 8192L), ("tree_level", 1), ("internal_pages", 2L), ("leaf_pages", 3L),
            ("empty_pages", 4L), ("deleted_pages", 5L), ("avg_leaf_density", 61.5), ("leaf_fragmentation", 7.5));
        var before = await TextAsync(connection, "SELECT to_jsonb(b)::text FROM collect.pg_index_bloat AS b", ct);

        /* The same name in a schema the session resolves first: the rung means the store's table. */
        await ExecuteAsync(connection, "CREATE SCHEMA decoy; CREATE TABLE decoy.pg_index_bloat (leaf_pages bigint); SET search_path = decoy, collect, public", ct);
        var rung = PgMigrations.Scripts.Single(s => s.Version == 114).Sql;
        await ExecuteAsync(connection, rung, ct);
        await ExecuteAsync(connection, rung, ct);

        var removeAdded = string.Concat(AddedColumns.Split(", ").Select(c => $" - '{c}'"));
        Assert.Equal(before, await TextAsync(connection, $"SELECT (to_jsonb(b){removeAdded})::text FROM collect.pg_index_bloat AS b", ct));
        Assert.Equal("0", await TextAsync(connection, $"SELECT num_nonnulls({AddedColumns})::text FROM collect.pg_index_bloat", ct));
        Assert.Equal(
            "index_pages bigint, table_rows bigint, fillfactor integer, est_tuple_bytes bigint, est_leaf_pages bigint, "
            + "est_bloat_pct double precision, est_reclaimable_bytes bigint, pgstattuple_available boolean",
            await TextAsync(connection, $"""
                SELECT string_agg(attname || ' ' || format_type(atttypid, atttypmod), ', ' ORDER BY attnum)
                FROM pg_catalog.pg_attribute
                WHERE attrelid = 'collect.pg_index_bloat'::regclass AND attname = ANY (string_to_array('{AddedColumns}', ', '))
                """, ct));
    }

    private static async Task<string?> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct) as string;
    }
}
