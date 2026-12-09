/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10567: the retention arm gate reads each oldest row one chunk at a time
/// (<see cref="TimescaleSupport.OldestRowSql"/>) and gives the same allow or refuse the plain <c>min</c> statement
/// gave. Each test builds the source and its consumer as plain hypertables under real relation names in its own
/// database, with one-day chunks, so the chunk catalog the walk reads is the one a store has.
///
/// <para><b>#1776 own-store</b>: deliberately NOT <c>[Collection("live-postgres")]</c>. Goes through
/// <see cref="ScratchPostgres.CreateAsync"/> and never touches the shared database's tables.</para>
/// </summary>
public sealed class RetentionArmGateOldestRowLiveTests
{
    private const string Source = TimescaleSupport.QueryStoreStatsIntervalHourlyView;
    private const string Consumer = TimescaleSupport.QueryStoreStatsIntervalDailyView;
    private const int SetupTimeoutSeconds = 60;

    /// <summary>The gate tests seed whole UTC days back from this, one row per day, so the chunk layout is the same at any
    /// hour. The batch metadata test seeds fixed dates.</summary>
    private static readonly DateTime Now = TimescaleSupport.AlignDown(LiveClock.Now(), TimeSpan.FromHours(1));

    /// <summary>The source's oldest chunk is empty (its rows deleted, the chunk kept). The walk moves to the next
    /// chunk, so a consumer reaching the source's first real row covers it and one starting a day later does not,
    /// as with the plain statement.</summary>
    [Fact]
    public async Task EmptyOldestSourceChunk_JudgesFromTheFirstRowAfterIt()
    {
        await RunAsync(async connection =>
        {
            await CreateDaysAsync(connection, Source, Now.AddDays(-10), Now);
            await DeleteDayAsync(connection, Source, Now.AddDays(-10));
            await CreateDaysAsync(connection, Consumer, Now.AddDays(-8), Now);

            Assert.Equal(TimescaleSupport.RetentionCoverage.Short, (await MeasureAsync(connection)).Verdict);

            await InsertDaysAsync(connection, Consumer, Now.AddDays(-9), Now.AddDays(-9));
            var measure = await MeasureAsync(connection);
            Assert.True(measure.Verdict == TimescaleSupport.RetentionCoverage.Covered,
                $"the source's first row sits in its second chunk and the consumer reaches it, so the gate must allow; got {measure.Verdict}");
            Assert.Equal(TimescaleSupport.AlignDown(Now.AddDays(-9), TimeSpan.FromDays(1)), measure.SourceOldest);
        });
    }

    /// <summary>The consumer has a hole at its floor: its oldest chunk is empty while the source still holds rows
    /// that day. The walk reads the consumer's first row in its next chunk, later than the source's oldest, so the
    /// gate refuses, and allows once the hole is filled.</summary>
    [Fact]
    public async Task ConsumerHoleAtItsFloor_IsShortUntilFilled()
    {
        await RunAsync(async connection =>
        {
            await CreateDaysAsync(connection, Source, Now.AddDays(-10), Now);
            await CreateDaysAsync(connection, Consumer, Now.AddDays(-10), Now);
            await DeleteDayAsync(connection, Consumer, Now.AddDays(-10));

            var shortMeasure = await MeasureAsync(connection);
            Assert.Equal(TimescaleSupport.RetentionCoverage.Short, shortMeasure.Verdict);
            Assert.Equal(new[] { Consumer }, shortMeasure.ShortConsumers);

            await InsertDaysAsync(connection, Consumer, Now.AddDays(-10), Now.AddDays(-10));
            Assert.Equal(TimescaleSupport.RetentionCoverage.Covered, (await MeasureAsync(connection)).Verdict);
        });
    }

    /// <summary>The walk's value is the plain <c>min</c>'s value in each shape a chunk walk can get wrong: an empty
    /// oldest chunk, a first row late in its chunk, a filter that rejects every row of the oldest chunk, an empty
    /// hypertable and a plain table with no chunks at all.</summary>
    [Fact]
    public async Task OldestRowSql_MatchesThePlainMin_InEveryShape()
    {
        await RunAsync(async connection =>
        {
            await ExecuteAsync(connection, "CREATE TABLE collect.walk_shape (collection_time timestamp NOT NULL, sample_interval_seconds int NOT NULL)");
            await ExecuteAsync(connection, "SELECT create_hypertable('collect.walk_shape', 'collection_time', chunk_time_interval => INTERVAL '1 day')");
            await ExecuteAsync(connection, "CREATE TABLE collect.walk_plain (collection_time timestamp NOT NULL, sample_interval_seconds int NOT NULL)");
            const string Filter = "sample_interval_seconds IS DISTINCT FROM 0";

            await AssertSameAsync(connection, "walk_shape", string.Empty, "an empty hypertable");
            await AssertSameAsync(connection, "walk_plain", string.Empty, "an empty plain table");

            await ExecuteAsync(connection, @"INSERT INTO collect.walk_shape VALUES
                ('2026-03-01 01:00', 0), ('2026-03-01 05:00', 0),
                ('2026-03-02 00:30', 60), ('2026-03-02 22:15', 0),
                ('2026-03-03 18:45', 60), ('2026-03-05 00:00', 60)");
            await ExecuteAsync(connection, "INSERT INTO collect.walk_plain SELECT * FROM collect.walk_shape");

            Assert.Equal(new DateTime(2026, 3, 1, 1, 0, 0), await ReadAsync(connection, TimescaleSupport.OldestRowSql("walk_shape", "collection_time", string.Empty, batchMetadata: true)));
            Assert.Equal(new DateTime(2026, 3, 2, 0, 30, 0), await ReadAsync(connection, TimescaleSupport.OldestRowSql("walk_shape", "collection_time", Filter, batchMetadata: true)));
            await AssertSameAsync(connection, "walk_plain", Filter, "a plain table");

            await ExecuteAsync(connection, "DELETE FROM collect.walk_shape WHERE collection_time < '2026-03-02 12:00'");
            await AssertSameAsync(connection, "walk_shape", string.Empty, "an empty oldest chunk and a first row late in the next");
            Assert.Equal(new DateTime(2026, 3, 3, 18, 45, 0), await ReadAsync(connection, TimescaleSupport.OldestRowSql("walk_shape", "collection_time", Filter, batchMetadata: true)));
        });
    }

    /// <summary>The batch metadata walk's value is the plain <c>min</c>'s value on the compressed shapes it reads
    /// differently from it: chunks compressed the query store rollups' way (segmentby server_id, orderby query_hash
    /// then bucket), an uncompressed row in a compressed chunk older than every batch and one newer, a deleted head
    /// inside the oldest batches, an oldest chunk emptied after compression, an emptied uncompressed oldest chunk
    /// ahead of compressed ones, a column outside the orderby (the walk stops and the plain <c>min</c> answers),
    /// and a materialized-only continuous aggregate compressed that way and refreshed into its compressed chunk.</summary>
    [Fact]
    public async Task OldestRowSql_BatchMetadata_MatchesThePlainMin_OnCompressedShapes()
    {
        await RunAsync(async connection =>
        {
            Assert.True(await ScalarAsync(connection, TimescaleSupport.BatchMetadataCatalogSql) is true,
                "this TimescaleDB's catalog lacks the compression settings columns the batch metadata walk reads");

            await CreateCompressibleAsync(connection, "batch_early");
            await FillAsync(connection, "batch_early", "2026-04-01 06:00", "2026-04-03 23:00");
            await CompressAllAsync(connection, "batch_early");
            await AssertSameBucketAsync(connection, "batch_early", "bucket", new DateTime(2026, 4, 1, 6, 0, 0), "every chunk compressed");
            await AssertSameBucketAsync(connection, "batch_early", "seen_at", new DateTime(2026, 4, 1, 6, 7, 0), "a column outside the orderby");
            await ExecuteAsync(connection, "INSERT INTO collect.batch_early VALUES ('2026-04-01 02:00', 9, 1, '2026-04-01 02:07')");
            await AssertSameBucketAsync(connection, "batch_early", "bucket", new DateTime(2026, 4, 1, 2, 0, 0), "an uncompressed row older than every batch of its chunk");

            await CreateCompressibleAsync(connection, "batch_late");
            await FillAsync(connection, "batch_late", "2026-04-01 00:00", "2026-04-03 23:00");
            await CompressAllAsync(connection, "batch_late");
            await ExecuteAsync(connection, "INSERT INTO collect.batch_late VALUES ('2026-04-01 12:00', 9, 1, '2026-04-01 12:07')");
            await AssertSameBucketAsync(connection, "batch_late", "bucket", new DateTime(2026, 4, 1, 0, 0, 0), "an uncompressed row newer than the chunk's batches");
            await ExecuteAsync(connection, "DELETE FROM collect.batch_late WHERE bucket < '2026-04-01 03:00'");
            await AssertSameBucketAsync(connection, "batch_late", "bucket", new DateTime(2026, 4, 1, 3, 0, 0), "a deleted head inside the oldest batches");

            await CreateCompressibleAsync(connection, "batch_emptied");
            await FillAsync(connection, "batch_emptied", "2026-04-01 00:00", "2026-04-03 23:00");
            await CompressAllAsync(connection, "batch_emptied");
            await ExecuteAsync(connection, "DELETE FROM collect.batch_emptied WHERE bucket < '2026-04-02'");
            await AssertSameBucketAsync(connection, "batch_emptied", "bucket", new DateTime(2026, 4, 2, 0, 0, 0), "an oldest chunk emptied after compression");

            await CreateCompressibleAsync(connection, "batch_head_open");
            await FillAsync(connection, "batch_head_open", "2026-04-01 00:00", "2026-04-03 23:00");
            await CompressAllAsync(connection, "batch_head_open");
            await ExecuteAsync(connection, "SELECT decompress_chunk(c) FROM show_chunks('collect.batch_head_open') AS c ORDER BY c LIMIT 1");
            await ExecuteAsync(connection, "DELETE FROM collect.batch_head_open WHERE bucket < '2026-04-02'");
            await AssertSameBucketAsync(connection, "batch_head_open", "bucket", new DateTime(2026, 4, 2, 0, 0, 0), "an emptied uncompressed oldest chunk ahead of compressed ones");

            await ExecuteAsync(connection, "CREATE TABLE collect.batch_raw (collection_time timestamp NOT NULL, server_id int NOT NULL, query_hash bigint NOT NULL)");
            await ExecuteAsync(connection, "SELECT create_hypertable('collect.batch_raw', 'collection_time', chunk_time_interval => INTERVAL '1 day')");
            await ExecuteAsync(connection, "INSERT INTO collect.batch_raw SELECT g, s, q * 7919 FROM generate_series(timestamp '2026-04-01 06:00', timestamp '2026-04-12 23:00', INTERVAL '1 hour') AS g, generate_series(1, 3) AS s, generate_series(1, 20) AS q");
            await ExecuteAsync(connection, "CREATE MATERIALIZED VIEW collect.batch_hourly WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS SELECT time_bucket('1 hour', collection_time) AS bucket, server_id, query_hash, count(*) AS n FROM collect.batch_raw GROUP BY 1, 2, 3 WITH NO DATA");
            await ExecuteAsync(connection, "CALL refresh_continuous_aggregate('collect.batch_hourly', '2026-03-25', '2026-04-14')");
            await ExecuteAsync(connection, "ALTER MATERIALIZED VIEW collect.batch_hourly SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = 'query_hash ASC, bucket DESC NULLS FIRST')");
            await CompressAllAsync(connection, "batch_hourly");
            await AssertSameBucketAsync(connection, "batch_hourly", "bucket", new DateTime(2026, 4, 1, 6, 0, 0), "a compressed continuous aggregate");
            await ExecuteAsync(connection, "INSERT INTO collect.batch_raw VALUES ('2026-04-01 01:00', 1, 7919)");
            await ExecuteAsync(connection, "CALL refresh_continuous_aggregate('collect.batch_hourly', '2026-03-25', '2026-04-14')");
            await AssertSameBucketAsync(connection, "batch_hourly", "bucket", new DateTime(2026, 4, 1, 1, 0, 0), "a compressed continuous aggregate refreshed into its compressed chunk");
        });
    }

    /// <summary>#11141: a leaf slot (a baseline aggregate gated on itself) names its relation in three columns, and
    /// the statement reads each repeated oldest-row expression once, from a materialized CTE. The plain statement keeps
    /// its text.</summary>
    [Fact]
    public void RetentionArmSafetySql_LeafSlot_ReadsItsRelationOnce()
    {
        var plain = TimescaleSupport.RetentionArmSafetySql(RealtimeView, "bucket", new[] { RealtimeView });
        Assert.DoesNotContain("WITH ", plain);
        Assert.Equal(3, Count(plain, "(SELECT min(bucket) FROM collect.rt_baseline)"));

        var shared = TimescaleSupport.RetentionArmSafetySql(RealtimeView, "bucket", new[] { RealtimeView }, null, batchMetadata: true);
        Assert.StartsWith("WITH oldest_0 AS MATERIALIZED (", shared);
        Assert.Equal(3, Count(shared, "(SELECT mn FROM oldest_0)"));
        Assert.Equal(1, Count(shared, "timescaledb_information.chunks"));
    }

    /// <summary>#11141: the walk of a real-time continuous aggregate gives the plain <c>min</c> through its view in
    /// every shape: empty, nothing materialized below the watermark with raw rows above it, a populated baseline, and
    /// materialization rows at or above the watermark that the view does not show.</summary>
    [Fact]
    public async Task RealtimeAggregate_OldestRow_MatchesThePlainMin_InEveryShape()
    {
        await RunAsync(async connection =>
        {
            await ExecuteAsync(connection, "CREATE TABLE collect.rt_raw (collection_time timestamp NOT NULL, server_id int NOT NULL)");
            await ExecuteAsync(connection, "SELECT create_hypertable('collect.rt_raw', 'collection_time', chunk_time_interval => INTERVAL '1 day')");
            await ExecuteAsync(connection, $"CREATE MATERIALIZED VIEW collect.{RealtimeView} WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS SELECT time_bucket('1 hour', collection_time) AS bucket, server_id, count(*) AS n FROM collect.rt_raw GROUP BY 1, 2 WITH NO DATA");
            Assert.True(await ScalarAsync(connection, TimescaleSupport.BatchMetadataCatalogSql) is true,
                "this TimescaleDB's catalog lacks what the real-time walk reads");

            await AssertRealtimeSameAsync(connection, null, "an empty baseline");

            await ExecuteAsync(connection, "INSERT INTO collect.rt_raw VALUES ('2026-03-02 05:30', 1), ('2026-03-03 07:10', 1)");
            await AssertRealtimeSameAsync(connection, new DateTime(2026, 3, 2, 5, 0, 0), "nothing materialized, raw rows above the watermark");

            await ExecuteAsync(connection, "INSERT INTO collect.rt_raw VALUES ('2026-03-01 02:15', 1)");
            await ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{RealtimeView}', '2026-03-01', '2026-03-04')");
            await ExecuteAsync(connection, "INSERT INTO collect.rt_raw VALUES ('2026-03-05 09:00', 1)");
            await AssertRealtimeSameAsync(connection, new DateTime(2026, 3, 1, 2, 0, 0), "a populated baseline");

            /* The materialization keeps only rows at or above the watermark (2026-03-04), the first of them AT it. The view
               shows none of them, so its oldest bucket is the raw one above the watermark. */
            var mat = (string)(await ScalarAsync(connection, $"SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{RealtimeView}'"))!;
            await ExecuteAsync(connection, $"DELETE FROM {mat}");
            await ExecuteAsync(connection, $"INSERT INTO {mat} (bucket, server_id, n) VALUES ('2026-03-04 00:00', 1, 5), ('2026-03-06 00:00', 1, 5)");
            await AssertRealtimeSameAsync(connection, new DateTime(2026, 3, 5, 9, 0, 0), "a watermark at the first materialized bucket, with rows at or above it that the view does not show");

            await ExecuteAsync(connection, $"INSERT INTO {mat} (bucket, server_id, n) VALUES ('2026-03-02 00:00', 1, 5)");
            await AssertRealtimeSameAsync(connection, new DateTime(2026, 3, 2, 0, 0, 0), "a materialized row below the watermark");
        });
    }

    private const string RealtimeView = "rt_baseline";

    private static int Count(string text, string part)
    {
        var count = 0;
        for (var at = text.IndexOf(part, StringComparison.Ordinal); at >= 0; at = text.IndexOf(part, at + part.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    /// <summary>The oldest-row expression and the whole leaf-slot statement each read the same value the plain
    /// <c>min</c> through the view reads, and that value is <paramref name="expected"/>.</summary>
    private static async Task AssertRealtimeSameAsync(NpgsqlConnection connection, DateTime? expected, string shape)
    {
        var plain = await ReadAsync(connection, $"(SELECT min(bucket) FROM collect.{RealtimeView})");
        var walked = await ReadAsync(connection, TimescaleSupport.OldestRowSql(RealtimeView, "bucket", string.Empty, batchMetadata: true));
        Assert.True(plain == expected, $"{shape}: expected the plain min to read {expected?.ToString("O") ?? "NULL"}, it read {plain?.ToString("O") ?? "NULL"}");
        Assert.True(walked == plain, $"{shape}: the walk read {walked?.ToString("O") ?? "NULL"}, the plain min {plain?.ToString("O") ?? "NULL"}");

        var oldStatement = await ReadRowAsync(connection, TimescaleSupport.RetentionArmSafetySql(RealtimeView, "bucket", new[] { RealtimeView }));
        var newStatement = await ReadRowAsync(connection, TimescaleSupport.RetentionArmSafetySql(RealtimeView, "bucket", new[] { RealtimeView }, null, batchMetadata: true));
        Assert.True(oldStatement.SequenceEqual(newStatement), $"{shape}: the gate statement read {string.Join(", ", newStatement)}, the plain statement {string.Join(", ", oldStatement)}");
        Assert.All(newStatement, value => Assert.Equal(expected, value));
    }

    private static async Task<DateTime?[]> ReadRowAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        var row = new DateTime?[reader.FieldCount];
        for (var i = 0; i < row.Length; i++)
        {
            row[i] = await reader.IsDBNullAsync(i) ? null : reader.GetDateTime(i);
        }

        return row;
    }

    private static async Task AssertSameAsync(NpgsqlConnection connection, string relation, string filter, string shape)
    {
        var where = filter.Length == 0 ? string.Empty : $" WHERE {filter}";
        var plain = await ReadAsync(connection, $"(SELECT min(collection_time) FROM collect.{relation}{where})");
        var walked = await ReadAsync(connection, TimescaleSupport.OldestRowSql(relation, "collection_time", filter, batchMetadata: true));
        Assert.True(plain == walked, $"{shape}: the chunk walk read {walked?.ToString("O") ?? "NULL"}, the plain min {plain?.ToString("O") ?? "NULL"}");
    }

    private static async Task AssertSameBucketAsync(NpgsqlConnection connection, string relation, string column, DateTime expected, string shape)
    {
        var plain = await ReadAsync(connection, $"(SELECT min({column}) FROM collect.{relation})");
        var walked = await ReadAsync(connection, TimescaleSupport.OldestRowSql(relation, column, string.Empty, batchMetadata: true));
        Assert.True(plain == expected, $"{shape}: the seeded oldest {column} is {expected:O}, the plain min read {plain?.ToString("O") ?? "NULL"}");
        Assert.True(walked == expected, $"{shape}: the batch metadata walk read {walked?.ToString("O") ?? "NULL"}, the plain min {expected:O}");
    }

    /// <summary>A day-chunked hypertable compressed the query store rollups' way: segmentby server_id, orderby
    /// query_hash then bucket descending, so every batch spans its chunk's whole range.</summary>
    private static async Task CreateCompressibleAsync(NpgsqlConnection connection, string relation)
    {
        await ExecuteAsync(connection, $"CREATE TABLE collect.{relation} (bucket timestamp NOT NULL, server_id int NOT NULL, query_hash bigint NOT NULL, seen_at timestamp NOT NULL)");
        await ExecuteAsync(connection, $"SELECT create_hypertable('collect.{relation}', 'bucket', chunk_time_interval => INTERVAL '1 day')");
        await ExecuteAsync(connection, $"ALTER TABLE collect.{relation} SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = 'query_hash ASC, bucket DESC NULLS FIRST')");
    }

    /// <summary>One row an hour from <paramref name="from"/> to <paramref name="to"/> for each of three servers and
    /// twenty query hashes, <c>seen_at</c> seven minutes after the bucket.</summary>
    private static Task FillAsync(NpgsqlConnection connection, string relation, string from, string to)
        => ExecuteAsync(connection,
            $"INSERT INTO collect.{relation} SELECT g, s, q * 7919, g + INTERVAL '7 minutes' FROM generate_series(timestamp '{from}', timestamp '{to}', INTERVAL '1 hour') AS g, generate_series(1, 3) AS s, generate_series(1, 20) AS q");

    private static async Task CompressAllAsync(NpgsqlConnection connection, string relation)
        => Assert.True(Convert.ToInt64(await ScalarAsync(connection, $"SELECT count(compress_chunk(c)) FROM show_chunks('collect.{relation}') AS c")) > 0,
            $"no chunk of {relation} was compressed");

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        return await command.ExecuteScalarAsync();
    }

    private static async Task<DateTime?> ReadAsync(NpgsqlConnection connection, string expression)
    {
        await using var command = new NpgsqlCommand($"SELECT {expression}", connection) { CommandTimeout = SetupTimeoutSeconds };
        var value = await command.ExecuteScalarAsync();
        return value is DateTime time ? time : null;
    }

    private static Task<TimescaleSupport.RetentionCoverageMeasure> MeasureAsync(NpgsqlConnection connection)
        => TimescaleSupport.MeasureRetentionCoverageAsync(connection, Source, "bucket", new[] { Consumer }, Now, default);

    /// <summary>A day-chunked hypertable holding one bucket a day from the day containing <paramref name="from"/> to the day containing <paramref name="to"/>.</summary>
    private static async Task CreateDaysAsync(NpgsqlConnection connection, string relation, DateTime from, DateTime to)
    {
        await ExecuteAsync(connection, $"CREATE TABLE collect.{relation} (bucket timestamp NOT NULL)");
        await ExecuteAsync(connection, $"SELECT create_hypertable('collect.{relation}', 'bucket', chunk_time_interval => INTERVAL '1 day')");
        await InsertDaysAsync(connection, relation, from, to);
    }

    private static async Task InsertDaysAsync(NpgsqlConnection connection, string relation, DateTime from, DateTime to)
    {
        await using var insert = new NpgsqlCommand(
            $"INSERT INTO collect.{relation} (bucket) SELECT g FROM generate_series(date_trunc('day', $1::timestamp), date_trunc('day', $2::timestamp), INTERVAL '1 day') AS g",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        await insert.ExecuteNonQueryAsync();
    }

    /// <summary>Deletes the rows of the day containing <paramref name="day"/>. The chunk stays, empty.</summary>
    private static async Task DeleteDayAsync(NpgsqlConnection connection, string relation, DateTime day)
    {
        await using var delete = new NpgsqlCommand(
            $"DELETE FROM collect.{relation} WHERE bucket >= date_trunc('day', $1::timestamp) AND bucket < date_trunc('day', $1::timestamp) + INTERVAL '1 day'",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        delete.Parameters.AddWithValue(DateTime.SpecifyKind(day, DateTimeKind.Unspecified));
        Assert.True(await delete.ExecuteNonQueryAsync() > 0, $"no {relation} row was deleted on the day of {day:O}");
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task RunAsync(Func<NpgsqlConnection, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10567 arm gate tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, default);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync();
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, default);
            Assert.SkipWhen(!timescaleEnabled, "The live #10567 arm gate tests need TimescaleDB.");
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()");
            await ExecuteAsync(connection, "CREATE SCHEMA IF NOT EXISTS collect");

            await body(connection);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
