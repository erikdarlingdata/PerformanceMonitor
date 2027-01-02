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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerConfigReloadSignalLiveTests
{
    [Fact]
    public async Task TheSignal_RaisesTheConfigVersion_AndChangesNoSetting()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live config reload signal.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var seed = store.CreateCommand("INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT DO NOTHING; UPDATE config.config_service SET paused = true, capture_plans = NOT capture_plans WHERE id = 1"))
        {
            await seed.ExecuteNonQueryAsync(ct);
        }

        async Task<(long Version, string Settings)> ReadAsync()
        {
            await using var command = store.CreateCommand("SELECT config_version::bigint, (to_jsonb(s) - 'config_version' - 'updated_at')::text FROM config.config_service AS s WHERE id = 1");
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            return (reader.GetInt64(0), reader.GetString(1));
        }

        var before = await ReadAsync();
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await viewer.SignalConfigReloadAsync(ct);
        Assert.Equal((before.Version + 1, before.Settings), await ReadAsync());
    }
}
