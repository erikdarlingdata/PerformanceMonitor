/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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

    private static readonly DateTime Now = TimescaleSupport.AlignDown(DateTime.UtcNow, TimeSpan.FromHours(1));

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

            Assert.Equal(new DateTime(2026, 3, 1, 1, 0, 0), await ReadAsync(connection, TimescaleSupport.OldestRowSql("walk_shape", "collection_time", string.Empty)));
            Assert.Equal(new DateTime(2026, 3, 2, 0, 30, 0), await ReadAsync(connection, TimescaleSupport.OldestRowSql("walk_shape", "collection_time", Filter)));
            await AssertSameAsync(connection, "walk_plain", Filter, "a plain table");

            await ExecuteAsync(connection, "DELETE FROM collect.walk_shape WHERE collection_time < '2026-03-02 12:00'");
            await AssertSameAsync(connection, "walk_shape", string.Empty, "an empty oldest chunk and a first row late in the next");
            Assert.Equal(new DateTime(2026, 3, 3, 18, 45, 0), await ReadAsync(connection, TimescaleSupport.OldestRowSql("walk_shape", "collection_time", Filter)));
        });
    }

    private static async Task AssertSameAsync(NpgsqlConnection connection, string relation, string filter, string shape)
    {
        var where = filter.Length == 0 ? string.Empty : $" WHERE {filter}";
        var plain = await ReadAsync(connection, $"(SELECT min(collection_time) FROM collect.{relation}{where})");
        var walked = await ReadAsync(connection, TimescaleSupport.OldestRowSql(relation, "collection_time", filter));
        Assert.True(plain == walked, $"{shape}: the chunk walk read {walked?.ToString("O") ?? "NULL"}, the plain min {plain?.ToString("O") ?? "NULL"}");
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
