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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11516 part 1: the V361 rung (the stamp's <c>content_day</c>, the day-partitioned <c>collect.plan_content</c>, its DEFAULT and day
/// partitions) on a store that holds plan content in <c>collect.query_plan_dim</c>, and the routed read
/// (<see cref="PayloadDimensions.RoutedPlanContentLateral"/>) through the re-emitted resolving view. Rows are seeded in SQL, so the reads
/// are tested without any writer.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanContentRoutingLiveTests
{
    private const int ServerId = 11516;

    private static readonly DateOnly Superseded = new(2026, 3, 9);
    private static readonly DateOnly Current = new(2026, 3, 10);
    private static readonly DateOnly Next = new(2026, 3, 11);
    private static readonly DateOnly Last = new(2026, 3, 12);
    private static readonly DateOnly NoPartition = new(2026, 3, 20);
    private static readonly DateOnly InDefault = new(2026, 3, 25);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string D(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    /* A digest literal from a number, so a test names its rows by it. */
    private static string Dg(int n) => $"decode('{n.ToString("x32", CultureInfo.InvariantCulture)}', 'hex')";

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        QueryStoreIntervalWideBrinIndexLiveTests.ExecAsync(connection, sql, ct);

    private static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        Convert.ToString(await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(connection, sql, ct), CultureInfo.InvariantCulture) ?? string.Empty;

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task<DateOnly> DbTodayUtcAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DateOnly.ParseExact(await TextAsync(connection, "SELECT to_char((now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD')", ct), "yyyy-MM-dd", CultureInfo.InvariantCulture);

    /// <summary>The probe's answer for the store, through the Viewer's own SQL and mapping.</summary>
    private static async Task<int> ProbedVersionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var method = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;

        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));

        var sentinels = new object[arity];
        for (var i = 0; i < arity; i++)
        {
            sentinels[i] = reader.GetBoolean(i);
        }

        return (int)method.Invoke(null, sentinels)!;
    }

    /* The query_hash names the case; the collection id is the case's number. */
    private static string QueryStatsInsert(int id, string hash, int? digest) =>
        "INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_digest, delta_execution_count, delta_elapsed_time) "
        + $"VALUES ({id}, timestamp '2026-03-10 12:00:00', {ServerId}, 'Sales', 'app', '{hash}', {(digest is null ? "NULL" : Dg(digest.Value))}, 1, 1000);";

    /// <summary>The rows of a store holding its plan content in <c>query_plan_dim</c> (the trigger writes each stamp), one query_stats row per digest.</summary>
    private static async Task SeedLegacyAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(
            connection,
            $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES
                   ({Dg(1)}, 'legacy-1', timestamp '2026-03-10 00:00:00'),
                   ({Dg(2)}, 'legacy-2', timestamp '2026-03-10 00:00:00'),
                   ({Dg(3)}, 'legacy-3', timestamp '2026-03-10 00:00:00');
               {QueryStatsInsert(1, "1-first", 1)}
               {QueryStatsInsert(2, "2-second", 2)}
               {QueryStatsInsert(3, "3-third", 3)}",
            ct);
    }

    [Fact]
    public async Task TheRung_AddsTheColumnTheParentTheDefaultAndTheDayPartitions_AndRewritesNoRow()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = await OpenAsync(scratch, ct);

            /* The store as V360 leaves it: the rung's objects removed, the rows of a store that holds its plans in query_plan_dim. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, PlanRegressionDailyPartitions.Version, ct);
            Assert.Equal(PlanRegressionDailyPartitions.Version, await ProbedVersionAsync(connection, ct));
            Assert.Equal(string.Empty, await TextAsync(connection, "SELECT coalesce(to_regclass('collect.plan_content')::text, '')", ct));
            Assert.Equal(string.Empty, await TextAsync(connection, "SELECT coalesce((SELECT a.attname::text FROM pg_attribute AS a WHERE a.attrelid = to_regclass('collect.query_plan_dim_seen') AND a.attname = 'content_day' AND NOT a.attisdropped), '')", ct));
            await SeedLegacyAsync(connection, ct);

            const string DimHash = "SELECT md5(string_agg(digest::text || coalesce(query_plan_xml, '-') || last_seen::text || xmin::text, '|' ORDER BY digest)) FROM collect.query_plan_dim";
            const string StampHash = "SELECT md5(string_agg(digest::text || last_seen::text || xmin::text, '|' ORDER BY digest)) FROM collect.query_plan_dim_seen";
            const string DimFile = "SELECT relfilenode::text FROM pg_class WHERE oid = to_regclass('collect.query_plan_dim')";
            const string StampFile = "SELECT relfilenode::text FROM pg_class WHERE oid = to_regclass('collect.query_plan_dim_seen')";
            var dimHash = await TextAsync(connection, DimHash, ct);
            var stampHash = await TextAsync(connection, StampHash, ct);
            var dimFile = await TextAsync(connection, DimFile, ct);
            var stampFile = await TextAsync(connection, StampFile, ct);
            Assert.Equal("3", await TextAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen", ct));

            var before = await DbTodayUtcAsync(connection, ct);
            await ExecAsync(connection, PlanContentPartitions.MigrationSql, ct);
            var after = await DbTodayUtcAsync(connection, ct);

            /* The column is there and every stamp reads the legacy table; no row was rewritten (same files, same row versions). */
            Assert.Equal("3", await TextAsync(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE content_day IS NULL", ct));
            Assert.Equal(dimFile, await TextAsync(connection, DimFile, ct));
            Assert.Equal(stampFile, await TextAsync(connection, StampFile, ct));
            Assert.Equal(dimHash, await TextAsync(connection, DimHash, ct));
            Assert.Equal(stampHash, await TextAsync(connection, StampHash, ct));

            /* The parent is partitioned by day, with its digest index, its DEFAULT and the day partitions around today. */
            Assert.Equal("p", await TextAsync(connection, "SELECT relkind::text FROM pg_class WHERE oid = to_regclass('collect.plan_content')", ct));
            Assert.Equal("1", await TextAsync(connection, "SELECT count(*) FROM pg_indexes WHERE schemaname = 'collect' AND tablename = 'plan_content' AND indexname = 'ix_plan_content_digest'", ct));
            const string Partitions = "SELECT string_agg(c.relname, ',' ORDER BY c.relname COLLATE \"C\") FROM pg_inherits AS i JOIN pg_class AS c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass('collect.plan_content')";
            var expected = new[] { before, after }.Distinct()
                .Select(today => string.Join(',', Enumerable.Range(-PlanContentPartitions.RungDaysBack, PlanContentPartitions.RungDaysBack + PlanContentPartitions.RungDaysAhead + 1)
                    .Select(i => PlanContentPartitions.PartitionName(today.AddDays(i)))
                    .Append(PlanContentPartitions.DefaultPartitionName)
                    .Order(StringComparer.Ordinal)))
                .ToArray();
            var partitions = await TextAsync(connection, Partitions, ct);
            Assert.Contains(partitions, expected);

            /* Every partition carries the insert-only vacuum setting. */
            Assert.Equal(
                $"{PlanContentPartitions.RungDaysBack + PlanContentPartitions.RungDaysAhead + 2}",
                await TextAsync(connection, "SELECT count(*) FROM pg_inherits AS i JOIN pg_class AS c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass('collect.plan_content') AND c.reloptions @> ARRAY['autovacuum_vacuum_insert_scale_factor=0.02']", ct));

            /* The Viewer's probe reads the rung, and a read through the re-emitted view still finds each plan in query_plan_dim. */
            Assert.Equal(PlanContentPartitions.Version, await ProbedVersionAsync(connection, ct));
            Assert.Equal(
                "1-first:legacy-1|2-second:legacy-2|3-third:legacy-3",
                await TextAsync(connection, "SELECT string_agg(query_hash || ':' || query_plan_xml, '|' ORDER BY query_hash) FROM collect.v_query_stats", ct));

            /* Running the rung again changes nothing. */
            await ExecAsync(connection, PlanContentPartitions.MigrationSql, ct);
            Assert.Equal(partitions, await TextAsync(connection, Partitions, ct));
            Assert.Equal(dimFile, await TextAsync(connection, DimFile, ct));
            Assert.Equal(stampFile, await TextAsync(connection, StampFile, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* One row per read case: a stamp with no day, a stamp whose day holds a newer copy than an older partition, a stamp whose day has
       no partition (the legacy table holds a copy that must not be read), a row in DEFAULT, a digest with no stamp and one with nothing. */
    private static async Task SeedRoutedCasesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var day in new[] { Superseded, Current, Next, Last })
        {
            await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
        }

        await ExecAsync(
            connection,
            $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES
                   ({Dg(1)}, 'legacy-1', timestamp '2026-03-10 00:00:00'),
                   ({Dg(2)}, 'legacy-2', timestamp '2026-03-10 00:00:00'),
                   ({Dg(3)}, 'legacy-3', timestamp '2026-03-10 00:00:00'),
                   ({Dg(4)}, 'legacy-4', timestamp '2026-03-10 00:00:00');
               DELETE FROM collect.query_plan_dim_seen WHERE digest = {Dg(4)};
               UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(Current)}' WHERE digest = {Dg(2)};
               UPDATE collect.query_plan_dim_seen SET content_day = DATE '{D(NoPartition)}' WHERE digest = {Dg(3)};
               INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES
                   ({Dg(5)}, timestamp '2026-03-10 00:00:00', DATE '{D(Current)}'),
                   ({Dg(6)}, timestamp '2026-03-10 00:00:00', DATE '{D(InDefault)}');
               INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES
                   ({Dg(2)}, decode('0a0a', 'hex'), DATE '{D(Superseded)}'),
                   ({Dg(2)}, decode('0b0b', 'hex'), DATE '{D(Current)}'),
                   ({Dg(5)}, decode('0c0c', 'hex'), DATE '{D(Current)}'),
                   ({Dg(6)}, decode('0d0d', 'hex'), DATE '{D(InDefault)}');
               {QueryStatsInsert(1, "1-legacy-null", 1)}
               {QueryStatsInsert(2, "2-routed-superseded", 2)}
               {QueryStatsInsert(3, "3-no-partition", 3)}
               {QueryStatsInsert(4, "4-no-stamp", 4)}
               {QueryStatsInsert(5, "5-routed-plain", 5)}
               {QueryStatsInsert(6, "6-in-default", 6)}
               {QueryStatsInsert(7, "7-unknown", 7)}
               {QueryStatsInsert(8, "8-no-digest", null)}",
            ct);
    }

    [Fact]
    public async Task TheRoutedRead_ReadsTheTableTheStampNames_ForEveryKindOfStamp()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = await OpenAsync(scratch, ct);
            await SeedRoutedCasesAsync(connection, ct);

            /* The row in DEFAULT is there because its day has no partition. */
            Assert.Equal(
                PlanContentPartitions.DefaultPartitionName,
                await TextAsync(connection, $"SELECT c.relname FROM collect.plan_content AS t JOIN pg_class AS c ON c.oid = t.tableoid WHERE t.digest = {Dg(6)}", ct));

            /* The resolving view: one row per query_stats row, whatever its stamp says. */
            var viewRows = new List<string>();
            await using (var command = new NpgsqlCommand(
                $"SELECT query_hash, query_plan_xml, encode(query_plan_gz, 'hex') FROM collect.v_query_stats WHERE server_id = {ServerId} ORDER BY query_hash", connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    viewRows.Add($"{reader.GetString(0)}|{(reader.IsDBNull(1) ? "-" : reader.GetString(1))}|{(reader.IsDBNull(2) ? "-" : reader.GetString(2))}");
                }
            }

            Assert.Equal(
                new[]
                {
                    "1-legacy-null|legacy-1|-",
                    "2-routed-superseded|-|0b0b",
                    "3-no-partition|-|-",
                    "4-no-stamp|legacy-4|-",
                    "5-routed-plain|-|0c0c",
                    "6-in-default|-|0d0d",
                    "7-unknown|-|-",
                    "8-no-digest|-|-",
                },
                viewRows);

            /* The existence probe reads a stamp with a content_day as present without probing its partition (a stamp whose day has no
               partition reads present until the dangling-stamp sweep runs), and probes query_plan_dim for the rest. */
            var exists = new List<string>();
            await using (var command = new NpgsqlCommand(
                "SELECT f.query_hash, c.present IS NOT NULL FROM collect.query_stats AS f"
                + PayloadDimensions.RoutedPlanContentExists("s", "f.query_plan_digest")
                + $" WHERE f.server_id = {ServerId} ORDER BY f.query_hash", connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    exists.Add($"{reader.GetString(0)}|{reader.GetBoolean(1)}");
                }
            }

            Assert.Equal(
                new[]
                {
                    "1-legacy-null|True",
                    "2-routed-superseded|True",
                    "3-no-partition|True",
                    "4-no-stamp|True",
                    "5-routed-plain|True",
                    "6-in-default|True",
                    "7-unknown|False",
                    "8-no-digest|False",
                },
                exists);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheRoutedRead_ProbesOnePartitionPerStamp()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11516 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        try
        {
            await using var connection = await OpenAsync(scratch, ct);
            foreach (var day in new[] { Current, Next, Last })
            {
                await ExecAsync(connection, PlanContentPartitions.CreateDaySql(day), ct);
            }

            /* Three digests, one in each partition; the partitions also hold a few other digests. */
            await ExecAsync(
                connection,
                $@"INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES
                       ({Dg(1)}, timestamp '2026-03-10 00:00:00', DATE '{D(Current)}'),
                       ({Dg(2)}, timestamp '2026-03-10 00:00:00', DATE '{D(Next)}'),
                       ({Dg(3)}, timestamp '2026-03-10 00:00:00', DATE '{D(Last)}');
                   INSERT INTO collect.plan_content (digest, query_plan_gz, day)
                       SELECT decode(lpad(to_hex(n), 32, '0'), 'hex'), decode('0a', 'hex'), DATE '{D(Current)}' + ((n - 1) % 3)::int FROM generate_series(1, 30) AS n;
                   ANALYZE collect.plan_content;
                   ANALYZE collect.query_plan_dim_seen;",
                ct);

            var probe =
                $"FROM unnest(ARRAY[{Dg(1)}, {Dg(2)}, {Dg(3)}]) AS u(digest)"
                + PayloadDimensions.RoutedPlanContentLateral("s", "u.digest");

            Assert.Equal("3", await TextAsync(connection, $"SELECT count(c.query_plan_gz) {probe}", ct));

            var plan = await TextAsync(connection, $"EXPLAIN (ANALYZE, FORMAT JSON) SELECT c.query_plan_gz {probe}", ct);
            using var document = JsonDocument.Parse(plan);
            var partitionProbes = PartitionLoops(document.RootElement[0].GetProperty("Plan"));

            /* One partition is read for each of the three digests: the stamp's day prunes the others. */
            Assert.Equal(3, partitionProbes);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* The loops of every scan of a plan_content partition in a plan node and below it. */
    private static long PartitionLoops(JsonElement node)
    {
        long total = 0;
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString()!.StartsWith("plan_content_", StringComparison.Ordinal))
        {
            total += node.GetProperty("Actual Loops").GetInt64();
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                total += PartitionLoops(child);
            }
        }

        return total;
    }
}
