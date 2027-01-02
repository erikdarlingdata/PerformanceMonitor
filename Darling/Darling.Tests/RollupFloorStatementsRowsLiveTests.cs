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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test works inside the scratch database it creates and drops. */

/// <summary>
/// The rows of the statements that say how far back a rollup reaches: the oldest chunk of each rollup and raw table, the backfill's
/// probe, and the check for a bucket earlier than a known floor.
/// </summary>
public sealed class RollupFloorStatementsRowsLiveTests
{
    private static readonly DateTime Old = new(2025, 1, 15, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime New = new(2026, 2, 15, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task TheOldestChunksAndTheBackfillProbe_ReadTheRollupsOwnHypertable_NotOneOfTheSameNameElsewhere()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var enabled = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(!enabled, "This live test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        /* Two query hashes in one hour stay two rows, more than a year before the newest hour. */
        foreach (var (when, hash) in new[] { (Old, "0x01"), (Old, "0x02"), (New, "0x01") })
        {
            await StoreRowSeed.InsertAsync(connection, "query_stats", -1467303, "floor-rows", when, ct,
                ("database_name", "db"), ("query_hash", hash), ("sql_handle", "0x0A"), ("delta_execution_count", 1L));
        }

        /* A table and a rollup of the same names in another schema, with an older row. */
        await ExecAsync(connection, """
            CREATE SCHEMA other;
            CREATE TABLE other.query_stats (collection_time timestamp NOT NULL, n integer);
            SELECT create_hypertable('other.query_stats', 'collection_time');
            INSERT INTO other.query_stats VALUES (timestamp '2024-01-15 12:00', 1);
            """, ct);
        await ExecAsync(connection, """
            CREATE MATERIALIZED VIEW other.query_stats_hourly WITH (timescaledb.continuous) AS
            SELECT time_bucket('1 hour', collection_time) AS bucket, count(*) AS n FROM other.query_stats GROUP BY 1 WITH NO DATA
            """, ct);
        foreach (var schema in new[] { "collect", "other" })
        {
            await ExecAsync(connection, $"CALL refresh_continuous_aggregate('{schema}.query_stats_hourly', timestamp '2024-01-01', timestamp '2026-03-01')", ct);
        }

        Assert.Equal(["0x01", "0x02"], await ColumnAsync(connection,
            $"SELECT query_hash FROM collect.query_stats_hourly WHERE bucket = timestamp '{Old:yyyy-MM-dd HH:mm}' ORDER BY 1", ct));

        var hypertable = Assert.Single(await ColumnAsync(connection, """
            SELECT materialization_hypertable_schema || '.' || materialization_hypertable_name
            FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = 'query_stats_hourly'
            """, ct));
        Assert.Equal("2", Assert.Single(await ColumnAsync(connection, $"SELECT count(*)::text FROM show_chunks('{hypertable}')", ct)));

        /* The daily rollup exists in the store and is left out because the caller did not name it. */
        var present = RollupAvailability.All with { QueryGrainDaily = false };
        var rows = new List<(string Name, string? Chunk, string? Hypertable, bool Raw)>();
        var database = Assert.Single(await ColumnAsync(connection, "SELECT oid::text FROM pg_database WHERE datname = current_database()", ct));
        await using (var command = new NpgsqlCommand(TimescaleSupport.RollupOldestChunkSql(present), connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                Assert.Equal(database, reader.GetInt64(4).ToString(System.Globalization.CultureInfo.InvariantCulture));
                rows.Add((reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(3) ? null : reader.GetString(3), reader.GetBoolean(5)));
            }
        }

        var views = TimescaleSupport.RollupViews.Select(r => r.View).Where(v => v != TimescaleSupport.QueryStatsDailyView);
        Assert.Equal(views.Order(StringComparer.Ordinal), rows.Where(r => !r.Raw).Select(r => r.Name).Order(StringComparer.Ordinal));
        Assert.Equal(
            TimescaleSupport.RolledRawTables.Select(t => (t, t == "query_stats")).Order(),
            rows.Where(r => r.Raw).Select(r => (r.Name, r.Chunk is not null)).Order());
        Assert.Equal(
            ("query_stats_hourly", await OldestRowsChunkAsync(connection, hypertable, "bucket", ct), hypertable, false),
            Assert.Single(rows, r => r.Name == "query_stats_hourly"));
        Assert.Equal(
            ("query_stats", await OldestRowsChunkAsync(connection, "collect.query_stats", "collection_time", ct), null, true),
            Assert.Single(rows, r => r.Name == "query_stats"));

        var bytes = long.Parse(Assert.Single(await ColumnAsync(connection,
            $"SELECT sum(pg_total_relation_size(c))::text FROM (SELECT '{hypertable}'::regclass UNION ALL SELECT show_chunks('{hypertable}')) AS t (c)", ct)),
            System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal(
            new RollupBackfillProbe(Old, Old, 2, bytes),
            await RollupBackfill.ProbeAsync(connection, "query_stats_hourly", "query_stats", "collection_time", ct));
    }

    [Fact]
    public async Task TheEarlierFloorCheck_AnswersPerView_OnlyWithABucketBelowTheFloorItWasGiven()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, """
            CREATE SCHEMA IF NOT EXISTS collect;
            CREATE TABLE collect.query_stats_io_hourly AS
            SELECT d::timestamp AS bucket FROM generate_series(timestamp '2026-02-10', timestamp '2026-02-12', interval '1 day') AS d;
            CREATE TABLE collect.procedure_stats_io_hourly AS
            SELECT d::timestamp AS bucket FROM generate_series(timestamp '2026-02-11', timestamp '2026-02-12', interval '1 day') AS d;
            """, ct);

        /* A view whose floor is its oldest bucket has no answer. The other one answers with its oldest bucket of all. */
        Assert.Equal([null, Day(11)], await EarlierAsync(Day(10), Day(12)));
        Assert.Equal([Day(10), null], await EarlierAsync(Day(12), Day(11)));

        static DateTime? Day(int day) => new DateTime(2026, 2, day, 0, 0, 0, DateTimeKind.Unspecified);

        async Task<DateTime?[]> EarlierAsync(params DateTime?[] floors)
        {
            await using var command = new NpgsqlCommand(
                TimescaleSupport.RollupEarlierFloorProbeSql([TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView]), connection);
            foreach (var floor in floors)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor!.Value });
            }

            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            return [reader[0] as DateTime?, reader[1] as DateTime?];
        }
    }

    /// <summary>The name of the chunk that holds the oldest row, from the row itself.</summary>
    private static async Task<string?> OldestRowsChunkAsync(NpgsqlConnection connection, string hypertable, string timeColumn, CancellationToken ct) =>
        Assert.Single(await ColumnAsync(connection,
            $"SELECT c.relname::text FROM {hypertable} AS t JOIN pg_class AS c ON c.oid = t.tableoid ORDER BY t.{timeColumn} LIMIT 1", ct));

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        return await ScratchPostgres.CreateAsync(baseCs!, ct);
    }

    private static async Task<List<string>> ColumnAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        var values = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            values.Add(reader.GetString(0));
        }

        return values;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
