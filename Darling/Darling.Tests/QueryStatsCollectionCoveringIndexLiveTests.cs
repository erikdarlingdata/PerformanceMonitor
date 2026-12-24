/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// Darling rung V355 (#11275): <c>ux_query_stats_collection</c> on the per-collection summary gains <c>INCLUDE (n, sum_elapsed, sum_exec, max_interval)</c>, so the duration
/// trend's week and day reads are index-only. Every test mints its own plain-PostgreSQL store (the summary is a plain table on every store), rewinds it to the rung below
/// (the rewind puts back V286's index with no INCLUDE columns) and applies the rung.
/// </summary>
/* #1776 own-store: every test here mints a scratch database, never the shared one. */
[Collection("live-postgres")]
public sealed class QueryStatsCollectionCoveringIndexLiveTests
{
    private const int RungVersion = 355;

    /// <summary>The rewind deletes the journal rows from this rung up, so the next migrate re-runs this rung and every rung above it. Naming the top here would break each time a rung is added.</summary>
    private static int RungsToRerun => LadderCounts.From(RungVersion);
    private const int FirstServer = -1127501;
    private const int Servers = 6;
    private const string StandinHourly = "collect.query_stats_hourly_standin";
    private const string Summary = "collect.query_stats_collection";

    private static string RequireLivePostgres()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V355 tests (each mints its own scratch database).");
        return cs!;
    }

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == RungVersion);
        Assert.Equal("query-stats-collection-covering-index", rung.Name);
        Assert.Equal(QueryStatsCollectionCoveringIndex.MigrationSql, rung.Sql);
    }

    /// <summary>
    /// The week and day summary reads return the same rows before and after the rung, on one seed with six servers interleaved per collection, three databases (one of
    /// them NULL), a restart collection and a collection with no stored interval, for every database and for one database. The index keeps its name, its key, its
    /// uniqueness and its NULLS NOT DISTINCT, gains the four columns, and no build-name index is left behind.
    /// </summary>
    [Fact]
    public async Task TheWeekAndDaySummaryReads_ReturnTheSameRows_BeforeAndAfterTheRung()
    {
        await WithRewoundStoreAsync(async (c, end, ct) =>
        {
            Assert.Equal("true|true|3|3|server_id,collection_time,database_name", await IndexShapeAsync(c, ct));

            var before = await ReadAllAsync(c, end, ct);
            Assert.All(before, r => Assert.NotEqual(string.Empty, r));

            Assert.Equal(RungsToRerun, await PgMigrations.MigrateAsync(c, ct));

            Assert.Equal("true|true|3|7|server_id,collection_time,database_name,n,sum_elapsed,sum_exec,max_interval", await IndexShapeAsync(c, ct));
            Assert.Equal("ix_query_stats_collection_time,ux_query_stats_collection", await ScalarAsync<string>(c,
                "SELECT string_agg(indexname, ',' ORDER BY indexname) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'query_stats_collection'", ct));

            var after = await ReadAllAsync(c, end, ct);
            Assert.Equal(before, after);
        });
    }

    /// <summary>
    /// On a vacuumed seed the week and the day summary reads are index-only scans of the rebuilt index with no heap fetches (read from the plan's JSON). The same statements on the
    /// store before the rung are not, so the check fails on a store the rung did not reach. The planner's sequential and bitmap scans are switched off for the plan, so the
    /// answer is about what the index can serve and not about a small table's cost estimate.
    /// </summary>
    [Fact]
    public async Task TheWeekAndDaySummaryReads_AreIndexOnlyWithNoHeapFetches_AfterTheRung_AndAreNotBefore()
    {
        await WithRewoundStoreAsync(async (c, end, ct) =>
        {
            await ExecAsync(c, ct, $"VACUUM (ANALYZE) {Summary}");
            await ExecAsync(c, ct, "SET enable_seqscan = off; SET enable_bitmapscan = off;");

            foreach (var read in Reads(end))
            {
                var nodes = await SummaryNodesAsync(c, read, ct);
                Assert.NotEmpty(nodes);
                Assert.Contains(nodes, n => !n.NodeType.StartsWith("Index Only Scan", StringComparison.Ordinal));
            }

            Assert.Equal(RungsToRerun, await PgMigrations.MigrateAsync(c, ct));
            await LiveVisibilityMap.VacuumUntilAllVisibleAsync(c, Summary, ct);

            foreach (var read in Reads(end))
            {
                var nodes = await SummaryNodesAsync(c, read, ct);
                Assert.NotEmpty(nodes);
                Assert.All(nodes, n =>
                {
                    Assert.StartsWith("Index Only Scan", n.NodeType, StringComparison.Ordinal);
                    Assert.Equal(0, n.HeapFetches);
                });
                Assert.Contains(nodes, n => n.IndexName == QueryStatsCollectionSummary.KeyIndexName);
            }
        });
    }

    /// <summary>
    /// The collector's upsert inserts and updates (the conflict arm) before the rung and after it, and a writer that meets the swap in flight waits for it (lock timeout) and does
    /// not fail for want of a unique index: the DROP and the RENAME are in the rung's transaction, so a session sees the old index or the new one.
    /// </summary>
    [Fact]
    public async Task TheCollectorsUpsert_InsertsAndUpdates_BeforeTheRung_AcrossTheSwap_AndAfterIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            await RewindAsync(c, ct);
            var server = FirstServer;
            var t1 = new DateTime(2026, 11, 20, 10, 0, 0, DateTimeKind.Unspecified);
            var t2 = t1.AddMinutes(5);

            /* Before the rung: a collection inserts three summary rows (two databases and the NULL one), then a later raw row changes one of them. */
            await InsertRawAsync(c, ct, server, t1, 1, ("db0", 100, 2), ("db0", 50, 1), ("db1", 70, 3), (null, 30, 4));
            Assert.Equal(3, await UpsertAsync(c, server, t1, ct));
            await InsertRawAsync(c, ct, server, t1, 11, ("db0", 25, 1));
            Assert.Equal(1, await UpsertAsync(c, server, t1, ct));
            Assert.Equal("db0|3|175|4;db1|1|70|3;NULL|1|30|4", await SummaryRowsAsync(c, server, t1, ct));

            /* The swap in flight: this transaction has run the rung and not committed, and a writer on another connection waits on the table. */
            await using var swapper = new NpgsqlConnection(scratch.ConnectionString);
            await swapper.OpenAsync(ct);
            await using var swapTransaction = await swapper.BeginTransactionAsync(ct);
            await using (var rung = new NpgsqlCommand(PgMigrations.Scripts.Single(m => m.Version == RungVersion).Sql, swapper, swapTransaction))
            {
                await rung.ExecuteNonQueryAsync(ct);
            }

            await using (var writer = new NpgsqlConnection(scratch.ConnectionString))
            {
                await writer.OpenAsync(ct);
                await ExecAsync(writer, ct, "SET lock_timeout = '300ms'");
                await InsertRawAsync(c, ct, server, t2, 21, ("db0", 10, 1));
                var blocked = await Assert.ThrowsAsync<PostgresException>(() => UpsertAsync(writer, server, t2, ct));
                Assert.Equal("55P03", blocked.SqlState);
            }

            await swapTransaction.CommitAsync(ct);
            Assert.Equal("true|true|3|7|server_id,collection_time,database_name,n,sum_elapsed,sum_exec,max_interval", await IndexShapeAsync(c, ct));

            /* After the rung: the new collection inserts, and a changed one updates through the same conflict arm. */
            Assert.Equal(1, await UpsertAsync(c, server, t2, ct));
            await InsertRawAsync(c, ct, server, t1, 31, ("db1", 5, 1));
            Assert.Equal(1, await UpsertAsync(c, server, t1, ct));
            Assert.Equal("db0|3|175|4;db1|2|75|4;NULL|1|30|4", await SummaryRowsAsync(c, server, t1, ct));
            Assert.Equal("db0|1|10|1", await SummaryRowsAsync(c, server, t2, ct));
            Assert.Equal(4L, await ScalarAsync<long>(c, $"SELECT count(*) FROM {Summary} WHERE server_id = {server}", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The viewer's sentinel reads a fully migrated store as the top version, and a store that has the old index as the version below.</summary>
    [Fact]
    public async Task TheSentinel_MapsAFullyMigratedStoreToTheTopVersion_AndAStoreWithTheOldIndexToTheOneBelow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(c, ct));
            Assert.True(RungVersion <= StorageVersion.SchemaVersion, "the rung is on the ladder");

            await RewindAsync(c, ct);
            Assert.Equal(RungVersion - 1, await ProbedVersionAsync(c, ct));

            Assert.Equal(RungsToRerun, await PgMigrations.MigrateAsync(c, ct));
            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(c, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* ---- store shape ---- */

    /// <summary>A plain store migrated to the top, rewound to the rung below, with the hourly stand-in and the seeded summary, vacuumed. The body gets the connection and the window end.</summary>
    private static async Task WithRewoundStoreAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(c, ct);
            await RewindAsync(c, ct);

            var realNow = LiveClock.NowNotAfterReal();
            var end = new DateTime(realNow.Year, realNow.Month, realNow.Day, realNow.Hour, 0, 0, DateTimeKind.Unspecified);
            await SeedSummaryAsync(c, ct, end.AddDays(-9), end);
            await LiveVisibilityMap.VacuumUntilAllVisibleAsync(c, Summary, ct);
            await body(c, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Puts the store at the rung below: V355's sentinel dropped (the old index back) and its journal row deleted, so the next migrate runs the rung.</summary>
    private static async Task RewindAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await RungRewindArtifacts.DropSentinelsAboveAsync(c, RungVersion - 1, ct);
        await ExecAsync(c, ct, $"DELETE FROM darling_schema_version WHERE version >= {RungVersion}");
    }

    /// <summary>Six servers' summary rows at the collector's five minute cadence, collection-major so every page holds every server, three databases (one NULL), a restart row (interval 0) and a row with no interval.</summary>
    private static Task SeedSummaryAsync(NpgsqlConnection c, CancellationToken ct, DateTime start, DateTime end) =>
        ExecAsync(c, ct, $@"
CREATE TABLE IF NOT EXISTS {StandinHourly} (server_id integer NOT NULL, bucket timestamp NOT NULL, database_name text, elapsed_time_sum bigint, execution_count_sum bigint);
INSERT INTO {Summary} (server_id, collection_time, database_name, n, sum_elapsed, sum_exec, max_interval)
SELECT {FirstServer} + sv.k, t.ts, d.name,
       3 + ((sv.k + d.k) % 5),
       CASE WHEN t.i % 97 = 0 AND sv.k = 0 THEN 0 ELSE 100000 + ((sv.k * 131 + t.i * 17 + d.k * 7) % 50000) END,
       CASE WHEN t.i % 97 = 0 AND sv.k = 0 THEN 0 ELSE 20 + ((t.i + d.k) % 9) END,
       CASE WHEN t.i % 97 = 0 AND sv.k = 0 THEN 0 WHEN t.i % 89 = 0 THEN NULL ELSE 300 END
FROM (SELECT g AS i, TIMESTAMP '{Stamp(start)}' + g * INTERVAL '5 minutes' AS ts FROM generate_series(0, 9 * 24 * 12) AS g) AS t
CROSS JOIN generate_series(0, {Servers - 1}) AS sv(k)
CROSS JOIN (VALUES (0, 'db0'), (1, 'db1'), (2, NULL)) AS d(k, name)
WHERE t.ts <= TIMESTAMP '{Stamp(end)}'
ORDER BY t.ts, sv.k, d.k;");

    private static async Task InsertRawAsync(NpgsqlConnection c, CancellationToken ct, int server, DateTime at, int idBase, params (string? Database, long Elapsed, long Executions)[] rows)
    {
        for (var i = 0; i < rows.Length; i++)
        {
            await using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
   min_dop, max_dop, sample_interval_seconds)
VALUES ($1, $2, $3, 'covering-11275', $4, $5, '0xP', $5, '0xL', 'SELECT 1', decode('00', 'hex'), $6, 1, $7, 1, 0, 0, 1, 1, 1, 1, 1, 1, 300)", c);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = 7_500_000_000L + (idBase * 100L) + i });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = at });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)rows[i].Database ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "0xH" + idBase + "_" + i });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = rows[i].Executions });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = rows[i].Elapsed });
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>The collector's summary write for one collection, on its own transaction: the floor move and the upsert. Returns the summary rows written.</summary>
    private static async Task<int> UpsertAsync(NpgsqlConnection c, int server, DateTime at, CancellationToken ct)
    {
        await using var transaction = await c.BeginTransactionAsync(ct);
        var written = await QueryStatsCollectionSummary.UpsertBatchAsync(c, transaction, server, at, 1, 60, null, ct);
        await transaction.CommitAsync(ct);
        return written;
    }

    private static async Task<string> SummaryRowsAsync(NpgsqlConnection c, int server, DateTime at, CancellationToken ct) =>
        await ScalarAsync<string>(c,
            $"SELECT string_agg(coalesce(database_name, 'NULL') || '|' || n || '|' || sum_elapsed || '|' || sum_exec, ';' ORDER BY database_name NULLS LAST) FROM {Summary} WHERE server_id = {server} AND collection_time = TIMESTAMP '{Stamp(at)}'", ct);

    /// <summary>The key index as unique|nulls-not-distinct|key columns|all columns|column list (key columns first, then the included ones).</summary>
    private static Task<string> IndexShapeAsync(NpgsqlConnection c, CancellationToken ct) =>
        ScalarAsync<string>(c, @"
SELECT i.indisunique::text || '|' || i.indnullsnotdistinct::text || '|' || i.indnkeyatts || '|' || i.indnatts || '|' ||
       (SELECT string_agg(a.attname, ',' ORDER BY k.ord)
        FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
        JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = k.attnum)
FROM pg_index AS i
WHERE i.indexrelid = to_regclass('collect.ux_query_stats_collection')", ct);

    private static async Task<int> ProbedVersionAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var method = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;
        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, c);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(arity, reader.FieldCount);
        var sentinels = new object[arity];
        for (var i = 0; i < arity; i++)
        {
            sentinels[i] = reader.GetBoolean(i);
        }

        return (int)method.Invoke(null, sentinels)!;
    }

    /* ---- the reads ---- */

    /// <summary>One read: its statement text and parameter values, in the order the statement numbers them.</summary>
    private sealed record Read(string Name, string Sql, int Server, DateTime From, DateTime To, string[]? Databases, int? WidthMinutes);

    /// <summary>The week read (the unbucketed hourly arm, 168 hours) and the day read (the bucketed raw tier, 24 hours, hourly buckets), for every database and for one, on two servers.</summary>
    private static IEnumerable<Read> Reads(DateTime end)
    {
        var week = DurationTrendRouting.BuildHourlyTrendSql(StandinHourly, withDatabaseFilter: true, fromSummary: true);
        var day = DurationTrendRouting.BuildBucketedRawTrendSql("query_stats", withDatabaseFilter: true);
        foreach (var server in new[] { FirstServer, FirstServer + 3 })
        {
            foreach (var databases in new string[]?[] { null, new[] { "db1" } })
            {
                var label = $"{server}/{(databases is null ? "all" : "db1")}";
                yield return new Read("week " + label, week, server, end.AddHours(-168), end, databases, null);
                yield return new Read("day " + label, day, server, end.AddHours(-24), end, databases, 60);
            }
        }
    }

    private static NpgsqlCommand Bind(NpgsqlConnection c, string sqlPrefix, Read read)
    {
        var command = new NpgsqlCommand(sqlPrefix + read.Sql, c) { CommandTimeout = 120 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = read.Server });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = read.From });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = read.To });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = read.Databases is null ? DBNull.Value : read.Databases });
        if (read.WidthMinutes is { } width)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = width });
        }

        return command;
    }

    /// <summary>Every read's rows, one string per read, so a changed row, a missing row or a changed order shows.</summary>
    private static async Task<List<string>> ReadAllAsync(NpgsqlConnection c, DateTime end, CancellationToken ct)
    {
        var all = new List<string>();
        foreach (var read in Reads(end))
        {
            await using var command = Bind(c, string.Empty, read);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = new List<string>();
            while (await reader.ReadAsync(ct))
            {
                var cells = new string[reader.FieldCount];
                for (var i = 0; i < cells.Length; i++)
                {
                    cells[i] = reader.IsDBNull(i) ? "NULL" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)!;
                }

                rows.Add(string.Join("|", cells));
            }

            Assert.NotEmpty(rows);
            all.Add(read.Name + ": " + string.Join(";", rows));
        }

        return all;
    }

    /// <summary>One plan node on the summary table: its type, its index and its heap fetches.</summary>
    private sealed record PlanNode(string NodeType, string? IndexName, long? HeapFetches);

    /// <summary>The nodes of the read's <c>EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)</c> plan that scan the summary table, read from the JSON.</summary>
    private static async Task<List<PlanNode>> SummaryNodesAsync(NpgsqlConnection c, Read read, CancellationToken ct)
    {
        await using var command = Bind(c, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ", read);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var document = JsonDocument.Parse(json);
        var nodes = new List<PlanNode>();
        Collect(document.RootElement[0].GetProperty("Plan"), nodes);
        return nodes;

        static void Collect(JsonElement node, List<PlanNode> nodes)
        {
            if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == "query_stats_collection")
            {
                nodes.Add(new PlanNode(
                    node.GetProperty("Node Type").GetString()!,
                    node.TryGetProperty("Index Name", out var index) ? index.GetString() : null,
                    node.TryGetProperty("Heap Fetches", out var fetches) ? fetches.GetInt64() : null));
            }

            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    Collect(child, nodes);
                }
            }
        }
    }

    /* ---- plumbing ---- */

    private static string Stamp(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static async Task ExecAsync(NpgsqlConnection c, CancellationToken ct, string sql)
    {
        await using var command = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }
}
