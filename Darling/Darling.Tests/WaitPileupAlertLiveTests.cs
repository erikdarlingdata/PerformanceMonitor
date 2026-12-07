/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10153 on a live PostgreSQL store: the Wait Pile-up settings live in <c>config.config_alert_settings</c> (V341) and survive the service's reload,
/// and a store upgraded from V340 gains them off at 10 / 20 / 5. The adapter's reads are in <see cref="WaitPileupAlertAdapterLiveTests"/>.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each fact mints its own scratch database through ScratchPostgres. */
public sealed class WaitPileupAlertLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #10153 Wait Pile-up tests (they mint their own scratch databases).";

    private static async Task<DarlingAlertSettings> EngineSettingsAfterTheServiceLoadAsync(string connectionString, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var config = new DarlingConfig();
        var view = await new StoreConfigProvider(dataSource).LoadViewAsync(config, ct);
        Assert.NotNull(view);
        StoreConfigProvider.ApplyToConfig(config, view);
        return new DarlingAlertSettings(config);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TheStoredSettings_StartOffAtTheDefaults_AndSurviveTheServiceReloadAndTheViewersSave()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await using (var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(new DarlingConfig(), ct);
            }

            /* A fresh store: off, at the shipped bars and window. */
            var fresh = await EngineSettingsAfterTheServiceLoadAsync(scratch.ConnectionString, ct);
            Assert.False(fresh.WaitPileupEnabled);
            Assert.Equal((10, 20, 5), (fresh.WaitPileupWarningRequests, fresh.WaitPileupCriticalRequests, fresh.WaitPileupWindowMinutes));

            /* Changed in the store: the reload carries them. */
            await ExecAsync(connection, ct,
                "UPDATE config.config_alert_settings SET wait_pileup_enabled = TRUE, wait_pileup_warning_requests = 15, wait_pileup_critical_requests = 30, wait_pileup_window_minutes = 8 WHERE id = 1");
            var changed = await EngineSettingsAfterTheServiceLoadAsync(scratch.ConnectionString, ct);
            Assert.True(changed.WaitPileupEnabled);
            Assert.Equal((15, 30, 8), (changed.WaitPileupWarningRequests, changed.WaitPileupCriticalRequests, changed.WaitPileupWindowMinutes));

            /* The Viewer's read and save carry the four columns. */
            await using (var viewer = new ViewerDataService(scratch.ConnectionString))
            {
                var row = await viewer.GetAlertSettingsAsync(ct);
                Assert.NotNull(row);
                Assert.True(row.WaitPileupEnabled);
                Assert.Equal((15, 30, 8), (row.WaitPileupWarningRequests, row.WaitPileupCriticalRequests, row.WaitPileupWindowMinutes));
                row.WaitPileupEnabled = false;
                row.WaitPileupWarningRequests = 12;
                row.WaitPileupCriticalRequests = 24;
                row.WaitPileupWindowMinutes = 6;
                await viewer.UpsertAlertSettingsAsync(row, ct);
            }

            var saved = await EngineSettingsAfterTheServiceLoadAsync(scratch.ConnectionString, ct);
            Assert.False(saved.WaitPileupEnabled);
            Assert.Equal((12, 24, 6), (saved.WaitPileupWarningRequests, saved.WaitPileupCriticalRequests, saved.WaitPileupWindowMinutes));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ADarlingJsonSwitchOn_SeedsANewStoreOn_WithItsBars()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            var config = JsonSerializer.Deserialize<DarlingConfig>(
                "{\"alerts\":{\"waitPileupEnabled\":true,\"waitPileupWarningRequests\":7,\"waitPileupCriticalRequests\":14,\"waitPileupWindowMinutes\":4}}")!;
            await using (var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(config, ct);
            }

            var seeded = await EngineSettingsAfterTheServiceLoadAsync(scratch.ConnectionString, ct);
            Assert.True(seeded.WaitPileupEnabled);
            Assert.Equal((7, 14, 4), (seeded.WaitPileupWarningRequests, seeded.WaitPileupCriticalRequests, seeded.WaitPileupWindowMinutes));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AStoreUpgradedFromV340_GainsTheSettingsOffAtTheDefaults_KeepsItsOtherSettings_AndTheProbeNamesTheRung()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await using (var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString))
            {
                await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(new DarlingConfig(), ct);
            }

            await ExecAsync(connection, ct, "UPDATE config.config_alert_settings SET cpu_threshold_percent = 91 WHERE id = 1");

            /* The store as V340 left it: no columns, and no V341 row in the version table. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 340, ct);
            await ExecAsync(connection, ct, "DELETE FROM darling_schema_version WHERE version >= 341");
            await using (var check = new NpgsqlCommand(
                "SELECT count(*) FROM pg_attribute WHERE attrelid = 'config.config_alert_settings'::regclass AND NOT attisdropped " +
                "AND attname LIKE 'wait_pileup%'", connection))
            {
                Assert.Equal(0L, await check.ExecuteScalarAsync(ct));
            }

            await using (var older = new ViewerDataService(scratch.ConnectionString))
            {
                Assert.Equal(340, await older.GetStoreSchemaVersionAsync(ct));
            }

            var applied = await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= WaitPileupAlertSettings.Version), applied);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.Equal(PgMigrations.Scripts[^1].Version, await viewer.GetStoreSchemaVersionAsync(ct));
            var row = await viewer.GetAlertSettingsAsync(ct);
            Assert.NotNull(row);
            Assert.False(row.WaitPileupEnabled);
            Assert.Equal((10, 20, 5), (row.WaitPileupWarningRequests, row.WaitPileupCriticalRequests, row.WaitPileupWindowMinutes));
            Assert.Equal(91, row.CpuThresholdPercent);
            Assert.False((await EngineSettingsAfterTheServiceLoadAsync(scratch.ConnectionString, ct)).WaitPileupEnabled);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
