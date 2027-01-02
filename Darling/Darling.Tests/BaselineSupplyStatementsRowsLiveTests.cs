/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The baseline backfill's coverage probe and the drop of a plain fallback view, each run on relations the test shapes.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class BaselineSupplyStatementsRowsLiveTests
{
    private const string View = TimescaleSupport.QueryStatsBaselineView;

    /// <summary>The need is raw's oldest row or the horizon, whichever is later. Coverage is never clamped, so an empty
    /// aggregate stays NULL and the backfill runs (#1757).</summary>
    [Fact]
    public async Task TheBackfillProbe_ClampsTheNeedToTheBoundHorizon_AndReadsCoverageRaw()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var timescale = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(!timescale, "TimescaleDB is not available on this PostgreSQL.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var source = TimescaleSupport.SourceTableFor(View);
        await DarlingMcpTestData.ExecAsync(connection, ct, "CREATE SCHEMA IF NOT EXISTS collect");
        await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE TABLE collect.{source} (collection_time timestamp)");
        await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE TABLE collect.{View} (bucket timestamp)");

        /* A horizon far from today: a statement that reads the store's clock gives another hour. */
        var horizon = new DateTime(2020, 3, 10, 6, 0, 0, DateTimeKind.Unspecified);
        Assert.Equal((null, null, horizon), await ProbeAsync());

        /* Raw that starts after the horizon: the need is raw's own start, on the hour. */
        var late = horizon.AddDays(5).AddMinutes(20);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"INSERT INTO collect.{source} VALUES ($1), ($2)", late, late.AddDays(1));
        Assert.Equal((late, null, horizon.AddDays(5)), await ProbeAsync());

        /* Raw and coverage that both start before the horizon: only the need is clamped. */
        var early = horizon.AddDays(-5);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"INSERT INTO collect.{source} VALUES ($1)", early);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"INSERT INTO collect.{View} VALUES ($1), ($2)", early.AddDays(1), horizon.AddDays(1));
        Assert.Equal((early, early.AddDays(1), horizon), await ProbeAsync());

        async Task<(DateTime?, DateTime?, DateTime?)> ProbeAsync()
        {
            await using var command = new NpgsqlCommand(TimescaleSupport.BaselineBackfillProbeSql(View, source), connection);
            command.Parameters.AddWithValue(horizon);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            return (At(reader, 0), At(reader, 1), At(reader, 2));
        }
    }

    /// <summary>A continuous aggregate is a relation of kind 'v' too, and holds data: the drop leaves it and its rows.</summary>
    [Fact]
    public async Task TheFallbackDrop_LeavesAContinuousAggregateAndItsRows_AndDropsOnlyAPlainView()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var timescale = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(!timescale, "TimescaleDB is not available on this PostgreSQL.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "CREATE SCHEMA IF NOT EXISTS collect");
        await DarlingMcpTestData.ExecAsync(connection, ct, "CREATE TABLE collect.raw (collection_time timestamp NOT NULL)");
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT create_hypertable('collect.raw', 'collection_time')");
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO collect.raw VALUES (TIMESTAMP '2020-03-10 06:00')");
        await DarlingMcpTestData.ExecAsync(connection, ct, $@"
CREATE MATERIALIZED VIEW collect.{View} WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT time_bucket('1 hour', collection_time) AS bucket, count(*) AS n FROM collect.raw GROUP BY 1 WITH DATA");

        await DropAsync(connection, ct);
        Assert.Equal(1L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{View}", ct));

        await DarlingMcpTestData.ExecAsync(connection, ct, $"DROP MATERIALIZED VIEW collect.{View}");
        await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE VIEW collect.{View} AS SELECT 1 AS n");
        await DropAsync(connection, ct);
        Assert.Equal(0L, await RelationsAsync(connection, ct));
    }

    /// <summary>A store that never created the extension has no timescaledb_information schema: the drop still runs there.</summary>
    [Fact]
    public async Task TheFallbackDrop_WorksWithoutTheExtension_AndLeavesAnythingThatIsNotAView()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "CREATE SCHEMA IF NOT EXISTS collect");
        await DropAsync(connection, ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE VIEW collect.{View} AS SELECT 1 AS n");
        await DropAsync(connection, ct);
        Assert.Equal(0L, await RelationsAsync(connection, ct));

        await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE TABLE collect.{View} (n integer)");
        await DropAsync(connection, ct);
        Assert.Equal(1L, await RelationsAsync(connection, ct));
    }

    private static DateTime? At(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetDateTime(ordinal);

    private static Task DropAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, TimescaleSupport.DropBaselineFallbackViewSql(View));

    private static Task<long> RelationsAsync(NpgsqlConnection connection, CancellationToken ct) => ScalarAsync(connection,
        $"SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'collect' AND c.relname = '{View}'", ct);

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }
}
