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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>The btree bloat estimate against real indexes: a fresh index is its own ground truth, because the pages it needs are
/// the pages it has.</summary>
/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgIndexBloatEstimateLiveTests
{
    private sealed record Estimate(string Index, long Pages, long EstimatedPages, double? Percent, long? Reclaimable, string? Reason);

    private const string FixtureSql = """
        CREATE SCHEMA bloat;
        SET search_path = bloat;

        CREATE TABLE t AS
        SELECT g::bigint AS id,
               CASE WHEN g % 10 = 0 THEN lpad(g::text, 40, 'x') END AS mostly_null,
               lpad(g::text, 40, 'y') AS pad,
               g % 5 AS few,
               ('n' || g)::name AS named,
               ARRAY[g] AS arr
        FROM generate_series(1, 30000) AS g;
        CREATE INDEX fresh_null    ON t (mostly_null) WITH (deduplicate_items = off);
        CREATE INDEX fresh_include ON t (id) INCLUDE (pad);
        CREATE INDEX fresh_expr    ON t (lower(pad));
        CREATE INDEX not_btree     ON t USING gin (arr);
        CREATE INDEX not_valid     ON t (id);
        CREATE INDEX not_ready     ON t (id);
        CREATE INDEX no_pages      ON t (id);
        CREATE INDEX deduplicated  ON t (few);
        CREATE INDEX is_partial    ON t (id) WHERE id > 0;

        CREATE TABLE big AS SELECT g::bigint AS id FROM generate_series(1, 100000) AS g;
        CREATE INDEX big_half ON big (id);
        CREATE TABLE small AS SELECT g::bigint AS id, ('n' || g)::name AS named FROM generate_series(1, 20000) AS g;
        CREATE INDEX small_most ON small (id);
        CREATE INDEX named_most ON small (named);
        DELETE FROM big WHERE id % 2 = 0;
        DELETE FROM small WHERE id % 20 <> 0;

        CREATE TABLE never_analyzed (id bigint) WITH (autovacuum_enabled = false);
        INSERT INTO never_analyzed SELECT g FROM generate_series(1, 1000) AS g;
        CREATE TABLE unseen WITH (autovacuum_enabled = false) AS SELECT g::bigint AS id FROM generate_series(1, 1000) AS g;
        CREATE INDEX no_widths ON unseen (id);
        """;

    [Fact]
    public async Task TheEstimate_MatchesTheIndexes_AndSaysWhyWhenItHasNone()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live index bloat estimate.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        foreach (var sql in new[]
                 {
                     FixtureSql, "VACUUM ANALYZE bloat.t", "VACUUM ANALYZE bloat.big", "VACUUM ANALYZE bloat.small", "VACUUM bloat.unseen",
                     /* CREATE INDEX counts the parent's rows, so this one only has the unanalyzed reltuples once it is put back. */
                     "CREATE INDEX no_rows ON bloat.never_analyzed (id)",
                     "UPDATE pg_class SET reltuples = -1 WHERE oid = 'bloat.never_analyzed'::regclass",
                     "UPDATE pg_class SET relpages = 0 WHERE oid = 'bloat.no_pages'::regclass",
                     "UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'bloat.not_valid'::regclass",
                     "UPDATE pg_index SET indisready = false WHERE indexrelid = 'bloat.not_ready'::regclass",
                 })
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }

        var rows = new List<Estimate>();
        await using (var command = new NpgsqlCommand(PgIndexBloatCollector.QueryText, connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                if (reader.GetString(reader.GetOrdinal("schema_name")) != "bloat")
                {
                    continue;
                }

                rows.Add(new Estimate(
                    reader.GetString(reader.GetOrdinal("index_name")),
                    reader.GetInt64(reader.GetOrdinal("index_pages")),
                    reader.GetInt64(reader.GetOrdinal("est_leaf_pages")),
                    await reader.IsDBNullAsync(reader.GetOrdinal("est_bloat_pct"), ct) ? null : reader.GetDouble(reader.GetOrdinal("est_bloat_pct")),
                    await reader.IsDBNullAsync(reader.GetOrdinal("est_reclaimable_bytes"), ct) ? null : reader.GetInt64(reader.GetOrdinal("est_reclaimable_bytes")),
                    await reader.IsDBNullAsync(reader.GetOrdinal("skipped_reason"), ct) ? null : reader.GetString(reader.GetOrdinal("skipped_reason"))));
            }
        }

        var byIndex = rows.ToDictionary(r => r.Index, StringComparer.Ordinal);
        var estimated = new[] { "big_half", "fresh_expr", "fresh_include", "small_most" };
        var withheld = new[] { "deduplicated", "is_partial", "named_most", "no_pages", "no_rows", "no_widths" };
        Assert.Equal(estimated.Concat(withheld).Append("fresh_null").OrderBy(n => n, StringComparer.Ordinal), byIndex.Keys.OrderBy(n => n, StringComparer.Ordinal));

        Assert.All(estimated, name => Assert.Null(byIndex[name].Reason));
        foreach (var fresh in new[] { "fresh_null", "fresh_include", "fresh_expr" })
        {
            var index = byIndex[fresh];
            Assert.True(Math.Abs(index.EstimatedPages - index.Pages) <= 0.06 * index.Pages, $"{fresh} holds {index.Pages} pages and the estimate says {index.EstimatedPages}");
        }

        Assert.InRange(byIndex["big_half"].Percent!.Value, 45, 55);
        Assert.InRange(byIndex["small_most"].Percent!.Value, 90, 97);

        /* No estimate and no zero: each withheld row carries its own reason. */
        Assert.All(withheld, name => Assert.Equal((null, null), (byIndex[name].Percent, byIndex[name].Reclaimable)));
        Assert.Equal(withheld.Length, withheld.Select(name => byIndex[name].Reason).Where(r => r is not null).Distinct().Count());

        /* Most bytes first, although the small index has the higher percentage. Rows with no estimate come last. */
        Assert.Equal(new[] { "big_half", "small_most" }, rows.Take(2).Select(r => r.Index));
        Assert.All(rows.SkipWhile(r => r.Reclaimable is not null), r => Assert.Null(r.Reclaimable));
    }
}
