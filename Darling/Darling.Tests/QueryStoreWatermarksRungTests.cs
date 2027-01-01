/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// Pins the rung that adds the Query Store watermark side tables (V178, #5684): its place in the ladder below V179 (#5640) and V180 (#5654), the shape of its
/// script (guarded creates, the one coverage insert, nothing moved or dropped), the schema-version probe's sentinel and its mapping arm.
/// V176 (#5638) and V177 (#5641) are on dev below this rung, so V176-V180 are contiguous and the dense-ladder pins hold. The probe
/// ordinal below counts the probe's columns; it moves up by one for each rung that lands below this one.
/// </summary>
public sealed class QueryStoreWatermarksRungTests
{
    public const string RungName = "query-store-watermarks";

    private static PgMigrations.Migration Rung => PgMigrations.Scripts.Single(m => m.Name == RungName);

    private static string Statements() =>
        Regex.Replace(Rung.Sql, @"/\*.*?\*/", " ", RegexOptions.Singleline).Replace("\r\n", "\n", StringComparison.Ordinal);

    [Fact]
    public void TheRungIsRegisteredOnce_BelowTheTopOfTheLadder_AtTheVersionTheTablesNameThemselves()
    {
        var versions = PgMigrations.Scripts.Select(s => s.Version).ToList();

        Assert.Equal(178, QueryStoreWatermarks.RungVersion);
        Assert.Equal(QueryStoreWatermarks.RungVersion, Rung.Version);
        Assert.Single(PgMigrations.Scripts, m => m.Name == RungName);
        Assert.Equal(StorageVersion.SchemaVersion, versions[^1]);
        /* #12180: dense through V375, unique ascending ids above it. */
        Assert.Equal(
            Enumerable.Range(QueryStoreWatermarks.RungVersion, PgMigrations.DenseLadderTop - QueryStoreWatermarks.RungVersion + 1).ToArray(),
            versions.Where(v => v >= QueryStoreWatermarks.RungVersion && v <= PgMigrations.DenseLadderTop).ToArray());
        Assert.Equal(QueryStoreWatermarks.CreateSql, Rung.Sql);
    }

    [Fact]
    public void TheScript_IsGuardedCreates_AndOneCoverageInsertThatKeepsTheFirstValue_WithNothingMovedOrDropped()
    {
        var sql = Statements();

        Assert.Equal(2, Regex.Matches(sql, @"CREATE\s+TABLE\b", RegexOptions.IgnoreCase).Count);
        Assert.Equal(2, Regex.Matches(sql, @"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\b", RegexOptions.IgnoreCase).Count);
        Assert.Single(Regex.Matches(sql, @"CREATE\s+INDEX\b", RegexOptions.IgnoreCase));
        Assert.Contains("CREATE INDEX IF NOT EXISTS ix_query_store_watermarks_time", sql, StringComparison.Ordinal);
        Assert.Contains("CONSTRAINT pk_query_store_watermarks PRIMARY KEY (server_id, database_name, collection_time)", sql, StringComparison.Ordinal);

        /* Types mirror query_store_stats: naive timestamps and bigint ids. */
        Assert.Contains("collection_time timestamp NOT NULL", sql, StringComparison.Ordinal);
        Assert.Contains("batch_max timestamp,", sql, StringComparison.Ordinal);
        Assert.Contains("max_query_id bigint,", sql, StringComparison.Ordinal);
        Assert.Contains("max_plan_id bigint,", sql, StringComparison.Ordinal);
        Assert.Contains("database_name text NOT NULL", sql, StringComparison.Ordinal);

        /* The coverage start is inserted once and a re-run keeps the first value, in the store's own UTC clock. */
        Assert.Single(Regex.Matches(sql, @"\bINSERT\b"));
        Assert.Contains("ON CONFLICT (singleton) DO NOTHING", sql, StringComparison.Ordinal);
        Assert.Contains("now() AT TIME ZONE 'UTC'", sql, StringComparison.Ordinal);

        foreach (var verb in new[] { "UPDATE", "DELETE", "GRANT", "REVOKE", "TRUNCATE", "DROP", "ALTER" })
        {
            Assert.DoesNotMatch(@"(?m)^\s*" + verb + @"\b", sql);
        }
    }
}
