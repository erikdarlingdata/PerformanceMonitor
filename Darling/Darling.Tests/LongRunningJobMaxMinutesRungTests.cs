/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact here mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so none is [Collection("live-postgres")]. */

/// <summary>
/// #10165, V352: <c>config.config_alert_settings.long_running_job_max_minutes</c>. A fresh store carries the column as an integer that defaults to 0
/// (the limit is off), a store upgraded from V351 gets it added, and the schema probe answers the rung.
/// </summary>
public sealed class LongRunningJobMaxMinutesRungTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == LongRunningJobMaxMinutesSetting.Version);
        Assert.Equal(352, rung.Version);
        Assert.Equal("long-running-job-max-minutes", rung.Name);
        Assert.Equal(LongRunningJobMaxMinutesSetting.MigrationSql, rung.Sql);
    }

    [Fact]
    public async Task AFreshStore_AndOneUpgradedFromV351_CarryTheColumn_DefaultingToOff()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V352 rung test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));
            Assert.Equal("integer|0|NO", await ColumnFactsAsync(connection, ct));

            /* A store at V351 has no such column, and the probe says so. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 351, ct);
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= 352", ct);
            Assert.Null(await ColumnFactsAsync(connection, ct));
            Assert.Equal(351, await ProbedVersionAsync(connection, ct));

            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));
            Assert.Equal("integer|0|NO", await ColumnFactsAsync(connection, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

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

    private static async Task<string?> ColumnFactsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT data_type || '|' || column_default || '|' || is_nullable FROM information_schema.columns "
            + "WHERE table_schema = 'config' AND table_name = 'config_alert_settings' AND column_name = 'long_running_job_max_minutes'", connection)
        { CommandTimeout = 60 };
        return (string?)await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
