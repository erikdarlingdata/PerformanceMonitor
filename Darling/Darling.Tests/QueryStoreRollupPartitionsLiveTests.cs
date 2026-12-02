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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V330 (#10222) on a real store: the eight Query Store rollups are day-partitioned tables. The migration moves and scans no row, the background
/// conversion bounds and promotes the legacy table, the create-ahead step leaves no hole and drains a missed day out of DEFAULT, retention drops whole days
/// and deletes by row only in the legacy table and DEFAULT, and a build on the partitioned tables equals the same build on plain tables. The days and the
/// clock are synthetic, so no test depends on the date it runs.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRollupPartitionsLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rollup partition live facts (each test mints its own scratch database).";

    private const int RetentionDays = 3;

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    /* The relation names of the eight tables' legacy partitions and of their day partitions, as regular expressions over pg_stat_user_tables.relname. */
    private static readonly string Alternatives = string.Join("|", QueryStoreRollupPartitions.All.Select(t => t.Name));

    private static readonly string LegacyNames = $"^({Alternatives})_legacy$";

    private static readonly string DayNames = $"^({Alternatives})_p[0-9]{{8}}$";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string At(DateTime value) => ComposeStampLiveSupport.At(value);

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, sql, ct);

    private static Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, sql, ct);

    /* One row of a table at the time <paramref name="at"/>. Distinct times make distinct keys, so the unique indexes of the hourly tables never conflict. */
    internal static string InsertSql(QueryStoreRollupPartitions.RollupTable table, DateTime at, int server = 1) => table.Name switch
    {
        "query_store_compose_stamp" => $"INSERT INTO collect.query_store_compose_stamp (collection_time, wide_rows, server_id) VALUES (TIMESTAMP '{At(at)}', 1, {server})",
        "query_store_compose_fleet" => $"INSERT INTO collect.query_store_compose_fleet (collection_time, wide_rows) VALUES (TIMESTAMP '{At(at)}', 1)",
        "query_store_top_hourly" => $"INSERT INTO collect.query_store_top_hourly (hour, server_id, wide_rows) VALUES (TIMESTAMP '{At(at)}', {server}, 1)",
        "query_store_hash_hourly" => $"INSERT INTO collect.query_store_hash_hourly (hour, wide_rows, server_id) VALUES (TIMESTAMP '{At(at)}', 1, {server})",
        "query_store_clutter_plan_hourly" =>
            $"INSERT INTO collect.query_store_clutter_plan_hourly (server_id, hour_utc, database_name, query_id, plan_id, first_seen, last_seen) VALUES ({server}, TIMESTAMP '{At(at)}', 'db', 1, 1, TIMESTAMP '{At(at)}', TIMESTAMP '{At(at)}')",
        "query_store_clutter_collections_hourly" =>
            $"INSERT INTO collect.query_store_clutter_collections_hourly (server_id, hour_utc, database_name, collections) VALUES ({server}, TIMESTAMP '{At(at)}', 'db', 1)",
        "query_heatmap_hourly" =>
            $"INSERT INTO collect.query_heatmap_hourly (server_id, bucket, metric, database_name, time_bin, bucket_index, query_count) VALUES ({server}, TIMESTAMP '{At(at)}', 1, 'db', TIMESTAMP '{At(at)}', 1, 1)",
        "query_stats_host_hourly" =>
            $"INSERT INTO collect.query_stats_host_hourly (server_id, bucket, database_name, query_hash, host_object_name) VALUES ({server}, TIMESTAMP '{At(at)}', 'db', 'hash', 'host')",
        _ => throw new ArgumentOutOfRangeException(nameof(table), table.Name, "no insert for this table"),
    };

    private static async Task<NpgsqlConnection> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    /* The store with the partition rung undone: the partitioned tables plain again, and the version rows stopping at the rung below. Only that rung's own
       artifacts go. The rungs above it (the fleet row count columns of the compose ledger) hold what a build on this store writes, so they stay, and the
       next migration runs them again as a no-op. */
    private static async Task RewindAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var partitionRung = RungRewindArtifacts.Ladder.Single(r => r.Version == QueryStoreRollupPartitions.Version);
        await ExecAsync(connection, partitionRung.DropSql!, ct);
        await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + QueryStoreRollupPartitions.Version, ct);
    }

    private static Task<string> RelKindAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        TextAsync(connection, $"SELECT c.relkind::text FROM pg_class AS c WHERE c.oid = to_regclass('{relation}')", ct);

    private static Task<string> BoundAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        TextAsync(connection, $"SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class AS c WHERE c.oid = to_regclass('{relation}')", ct);

    /* Pending counters are flushed by this session at the end of the next statement, so the delete counts below are current. */
    private static async Task<long> DeletedRowsAsync(NpgsqlConnection connection, string relationPattern, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        await ExecAsync(connection, "SELECT 1", ct);
        return await CountAsync(connection, $"SELECT COALESCE(sum(n_tup_del), 0)::bigint FROM pg_stat_user_tables WHERE schemaname = 'collect' AND relname ~ '{relationPattern}'", ct);
    }

    /* The row delete below one floor over all eight tables: the groups' own floors differ in the product, the mechanics under test do not. */
    private static async Task<long> DeleteBelowFloorAsync(NpgsqlConnection connection, DateTime floor, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        var removed = await QueryStoreRollupPartitions.DeleteBelowFloorAsync(connection, transaction, QueryStoreRollupPartitions.All, floor, 60, ct);
        await transaction.CommitAsync(ct);
        return removed;
    }

    [Fact]
    public async Task TheMigration_PartitionsTheEightTables_MovesNoRow_AndRunsAgainAsANoOp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            await RewindAsync(connection, ct);
            var positions = new Dictionary<string, string>();
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.Equal("r", await RelKindAsync(connection, table.Parent, ct));
                for (var day = 0; day < 5; day++)
                {
                    await ExecAsync(connection, InsertSql(table, T0.AddDays(-day)), ct);
                }

                positions[table.Name] = await TextAsync(connection, $"SELECT string_agg(ctid::text, ',' ORDER BY ctid) FROM {table.Parent}", ct);
            }

            await PgMigrations.MigrateAsync(connection, ct);

            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.Equal("p", await RelKindAsync(connection, table.Parent, ct));
                Assert.Equal(5, await CountAsync(connection, $"SELECT count(*) FROM {table.Parent}", ct));

                /* No row moved: the old heap is the legacy partition, with the same row positions, and DEFAULT is empty. */
                Assert.Equal(5, await CountAsync(connection, $"SELECT count(*) FROM {table.Legacy}", ct));
                Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));
                Assert.Equal(positions[table.Name], await TextAsync(connection, $"SELECT string_agg(ctid::text, ',' ORDER BY ctid) FROM {table.Legacy}", ct));
                Assert.Equal("FOR VALUES FROM (MINVALUE) TO (MAXVALUE)", await BoundAsync(connection, table.Legacy, ct));
                Assert.Equal("DEFAULT", await BoundAsync(connection, table.Default, ct));

                /* Each of the parent's indexes is attached to the legacy table's index of the same definition, which was not rebuilt. */
                foreach (var index in table.Indexes)
                {
                    Assert.Equal(1, await CountAsync(connection,
                        $"SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass('collect.{index.Name}') AND inhrelid = to_regclass('collect.{index.Name}_legacy')", ct));
                    Assert.Equal(index.Unique, await CountAsync(connection, $"SELECT count(*) FROM pg_index WHERE indexrelid = to_regclass('collect.{index.Name}') AND indisunique", ct) == 1);
                    Assert.Equal(index.NullsNotDistinct, await CountAsync(connection, $"SELECT count(*) FROM pg_index WHERE indexrelid = to_regclass('collect.{index.Name}') AND indnullsnotdistinct", ct) == 1);
                    Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM pg_index WHERE indexrelid = to_regclass('collect.{index.Name}_legacy') AND indisvalid", ct));
                }
            }

            /* The rung runs again with nothing to do. */
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + QueryStoreRollupPartitions.Version, ct);
            await PgMigrations.MigrateAsync(connection, ct);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.Equal("p", await RelKindAsync(connection, table.Parent, ct));
                Assert.Equal(5, await CountAsync(connection, $"SELECT count(*) FROM {table.Parent}", ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task Retention_DropsWholeDays_DeletesByRowOnlyInTheLegacyTable_AndKeepsTheDayThatHoldsTheFloor()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;

            /* Rows in the legacy table: one far below any floor, one a few days back, one the day before. */
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                foreach (var at in new[] { T0.AddDays(-40), T0.AddDays(-5), T0.AddDays(-1) })
                {
                    await ExecAsync(connection, InsertSql(table, at), ct);
                }

                var promoted = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, promoted.Outcome);
            }

            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.Equal($"FOR VALUES FROM (MINVALUE) TO ('{QueryStoreIntervalPartitions.Literal(s0)}')", await BoundAsync(connection, table.Legacy, ct));
            }

            /* Phase one: the legacy table is the only place a row delete reaches. It removes the two rows below the floor and counts as deletes (the control for the zero below). */
            var floor0 = QueryStoreComposeStamp.FloorHour(T0, RetentionDays);
            Assert.Equal(2L * QueryStoreRollupPartitions.All.Count, await DeleteBelowFloorAsync(connection, floor0, ct));
            Assert.Equal(2L * QueryStoreRollupPartitions.All.Count, await DeletedRowsAsync(connection, LegacyNames, ct));

            /* Three days later the days ahead are created, and each day partition takes one row written at 05:00. */
            var tA = T0.AddDays(3);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, tA, RetentionDays, log, ct)).Outcome);
                foreach (var day in Enumerable.Range(0, 4))
                {
                    await ExecAsync(connection, InsertSql(table, s0.AddDays(day).AddHours(5)), ct);
                }

                var partitions = await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct);
                var days = partitions.Where(p => !p.IsDefault && !p.UpperUnbounded && p.Lower >= s0).OrderBy(p => p.Lower).ToList();
                Assert.Equal(4, days.Count);
                for (var i = 1; i < days.Count; i++)
                {
                    Assert.Equal(days[i - 1].Upper, days[i].Lower);
                }
            }

            /* Five days after that, the floor sits inside the third day. Every day wholly below it, and the legacy table, go with a DROP. */
            var tB = T0.AddDays(8);
            var floor1 = QueryStoreComposeStamp.FloorHour(tB, RetentionDays);
            var dayOfFloor = floor1.Date;
            Assert.True(floor1 > dayOfFloor, "the synthetic floor sits inside its day");
            var before = new Dictionary<string, long>();
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                before[table.Name] = await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(floor1)}'", ct);
                var dropped = await QueryStoreRollupPartitions.DropExpiredAsync(connection, table, floor1, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, dropped.Outcome);
                Assert.Equal(await CountAsync(connection, $"SELECT count(*) FROM {table.Parent}", ct), await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(dayOfFloor)}'", ct));
                Assert.Equal(before[table.Name], await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(floor1)}'", ct));
                Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM pg_class WHERE oid = to_regclass('{table.Legacy}')", ct));

                var left = await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct);
                Assert.All(left.Where(p => !p.IsDefault), p => Assert.True(p.Upper > floor1, $"{p.Name} is wholly below the floor but exists"));
                Assert.Contains(left, p => !p.IsDefault && p.Lower == dayOfFloor);
            }

            /* The row delete that follows removes nothing from a day partition, so no day partition took a single delete. */
            Assert.Equal(0L, await DeleteBelowFloorAsync(connection, floor1, ct));
            Assert.Equal(0L, await DeletedRowsAsync(connection, DayNames, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ADayTheCreateAheadMissed_LandsInDefault_AndTheNextCreateAheadDrainsItIntoTheDay()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            var table = QueryStoreRollupPartitions.HashHourly;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(3), RetentionDays, log, ct)).Outcome);

            /* The creation job did not run for three days, so a writer reaches a day that has no partition and the row falls into DEFAULT. */
            var missed = T0.Date.AddDays(9).AddHours(2);
            await ExecAsync(connection, InsertSql(table, missed), ct);
            Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));

            /* The next pass that reaches the day creates it with that row inside, and DEFAULT is empty again. */
            var late = T0.AddDays(6);
            var created = await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, late, RetentionDays, log, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, created.Outcome);
            Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));
            Assert.Equal(table.DayPartition(missed.Date), "collect." + await TextAsync(connection, $"SELECT c.relname FROM {table.Parent} AS t JOIN pg_class AS c ON c.oid = t.tableoid WHERE t.hour = TIMESTAMP '{At(missed)}'", ct));

            /* And a pass with nothing to add adds nothing. */
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, late, RetentionDays, log, ct)).Outcome);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnOlderBuildsRowDeleteAndRowRead_WorkThroughThePartitionedParent_AndItsAutovacuumAlterIsRefused()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = NullLogger.Instance;
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(3), RetentionDays, log, ct)).Outcome);
                var hour = new DateTime(2026, 12, 14, 7, 0, 0, DateTimeKind.Unspecified);
                await ExecAsync(connection, InsertSql(table, hour.AddMinutes(5)), ct);
                await ExecAsync(connection, InsertSql(table, hour.AddMinutes(35)), ct);
                await ExecAsync(connection, InsertSql(table, hour.AddHours(1)), ct);

                /* The older build's hour clear is a row delete by time range on the parent. */
                var cleared = await ComposeStampLiveSupport.CountAsync(connection,
                    $"WITH d AS (DELETE FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(hour)}' AND {table.TimeColumn} < TIMESTAMP '{At(hour)}' + interval '1 hour' RETURNING 1) SELECT count(*) FROM d", ct);
                Assert.Equal(2, cleared);
                Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM {table.Parent}", ct));

                /* Its plain INSERT of a day no partition covers lands in DEFAULT, and the same time-range delete removes it. */
                var beyond = new DateTime(2026, 12, 30, 7, 0, 0, DateTimeKind.Unspecified);
                await ExecAsync(connection, InsertSql(table, beyond), ct);
                Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));
                Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection,
                    $"WITH d AS (DELETE FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(beyond)}' RETURNING 1) SELECT count(*) FROM d", ct));
                Assert.Equal(0, await CountAsync(connection, $"SELECT count(*) FROM {table.Default}", ct));
            }

            /* Its tuning pass sets storage parameters by name on four of the tables: the compose stamp, the compose fleet and the hash hourly (autovacuum), and
               the clutter plan hourly (the insert knob, #9482). PostgreSQL refuses each on a partitioned parent, and the older build logs it and goes on. The same
               options are accepted on a day partition, which is where this build sets them. */
            var tuned = QueryStoreRollupPartitions.All.Where(t => !string.IsNullOrEmpty(t.DayStorageOptions)).ToList();
            Assert.Equal(
                new[] { "query_store_compose_stamp", "query_store_compose_fleet", "query_store_hash_hourly", "query_store_clutter_plan_hourly" },
                tuned.Select(t => t.Name).ToArray());
            var firstDay = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in tuned)
            {
                var refused = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection, $"ALTER TABLE {table.Parent} SET ({table.DayStorageOptions})", ct));
                Assert.Equal(PostgresErrorCodes.WrongObjectType, refused.SqlState);
                await ExecAsync(connection, $"ALTER TABLE {table.DayPartition(firstDay)} SET ({table.DayStorageOptions})", ct);
            }

            var olderStamp = await Assert.ThrowsAsync<PostgresException>(() =>
                ExecAsync(connection, "ALTER TABLE collect.query_store_compose_stamp SET (autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 10000)", ct));
            Assert.Equal(PostgresErrorCodes.WrongObjectType, olderStamp.SqlState);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ABuildOnThePartitionedTables_EqualsTheSameBuildOnPlainTables()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var hourNow = ComposeStampLiveSupport.ThisHour();
        var partitioned = await BuiltFingerprintAsync(rewind: false, hourNow, ct);
        var plain = await BuiltFingerprintAsync(rewind: true, hourNow, ct);
        Assert.Equal(plain, partitioned);
        Assert.NotEmpty(partitioned);
    }

    private static async Task<string> BuiltFingerprintAsync(bool rewind, DateTime hourNow, CancellationToken ct)
    {
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            if (rewind)
            {
                await RewindAsync(connection, ct);
                Assert.Equal("r", await RelKindAsync(connection, "collect.query_store_hash_hourly", ct));
            }
            else
            {
                Assert.Equal("p", await RelKindAsync(connection, "collect.query_store_hash_hourly", ct));
            }

            foreach (var serverId in new[] { 1, 2, 3 })
            {
                await ComposeStampLiveSupport.EnrollAsync(connection, serverId, hourNow, ct);
            }

            await ComposeStampLiveSupport.SeedAsync(connection, hourNow, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            Assert.True(await ComposeStampLiveSupport.BuildAllAsync(source, ct) > 0);

            var parts = new List<string>();
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                parts.Add(await TextAsync(connection, $"SELECT '{table.Name}:' || count(*) || ':' || COALESCE(md5(string_agg(t::text, '|' ORDER BY t::text)), '') FROM {table.Parent} AS t", ct));
            }

            bodySucceeded = true;
            return string.Join("\n", parts);
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
