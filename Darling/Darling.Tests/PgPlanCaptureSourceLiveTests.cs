/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12361 (V393): <c>collect.pg_plan_capture.plan_source</c>. A row stored without naming the column, which is what the auto_explain writer does, reads
/// <c>auto_explain</c>. A <c>generic</c> row stores. Any other value is refused by the CHECK. A store below V393 gains the column from the rung, with the rows it
/// already holds reading <c>auto_explain</c>, and the rung applies once.
/// </summary>
[Collection("live-postgres")]
public sealed class PgPlanCaptureSourceLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the plan source tests.");
        return connectionString!;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> SourceOfAsync(NpgsqlConnection connection, long collectionId, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT plan_source FROM collect.pg_plan_capture WHERE collection_id = $1", connection);
        command.Parameters.AddWithValue(collectionId);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private const string InsertWithoutSource =
        "INSERT INTO collect.pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json) "
        + "VALUES ({0}, now() AT TIME ZONE 'utc', 1, 's', 7, 'h', 1.5, 1, 'Seq Scan', '{{}}')";

    [Fact]
    public async Task ARowThatDoesNotNameTheColumnIsAutoExplain_AGenericRowStores_AndAnythingElseIsRefused()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Equal(393, PgPlanCaptureSource.Version);

        await ExecAsync(connection, string.Format(CultureInfo.InvariantCulture, InsertWithoutSource, 1), ct);
        Assert.Equal(PgPlanCaptureSource.AutoExplain, await SourceOfAsync(connection, 1, ct));

        await ExecAsync(connection,
            "INSERT INTO collect.pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, plan_json, plan_source) "
            + "VALUES (2, now() AT TIME ZONE 'utc', 1, 's', 7, 'h', NULL, '{}', 'generic')", ct);
        Assert.Equal(PgPlanCaptureSource.Generic, await SourceOfAsync(connection, 2, ct));

        var refused = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection,
            "INSERT INTO collect.pg_plan_capture (collection_id, collection_time, server_id, server_name, plan_source) VALUES (3, now() AT TIME ZONE 'utc', 1, 's', 'guess')", ct));
        Assert.Equal("23514", refused.SqlState);
    }

    [Fact]
    public async Task AStoreBelowV393_GainsTheColumnFromTheRung_ItsRowsReadAutoExplain_AndTheRungAppliesOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* A server row registered before the rung: the switch the rung adds reads off for it (#12361). */
        await ExecAsync(connection,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, auth, engine) VALUES (77, 'old', 'old.example.test', 'integrated', 'postgres')", ct);
        await ExecAsync(connection, "ALTER TABLE collect.pg_plan_capture DROP COLUMN plan_source", ct);
        await ExecAsync(connection, "ALTER TABLE config.config_monitored_servers DROP COLUMN estimated_plans_enabled", ct);
        await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version = 393", ct);
        await ExecAsync(connection, string.Format(CultureInfo.InvariantCulture, InsertWithoutSource, 5), ct);

        Assert.Equal(1, await PgMigrations.MigrateAsync(connection, ct));
        Assert.Equal(PgPlanCaptureSource.AutoExplain, await SourceOfAsync(connection, 5, ct));
        await using (var flag = new NpgsqlCommand("SELECT estimated_plans_enabled FROM config.config_monitored_servers WHERE server_id = 77", connection))
        {
            Assert.Equal(false, await flag.ExecuteScalarAsync(ct));
        }

        Assert.Equal(0, await PgMigrations.MigrateAsync(connection, ct));
    }
}
