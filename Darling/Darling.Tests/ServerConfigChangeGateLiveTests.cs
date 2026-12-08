/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11009 on the real store (gated, DARLING_TEST_PG): the hourly server_config check stores a capture only when a value
/// differs from the server's newest stored capture, when that capture is a day old or more, or when the server has none.
/// Each case seeds <c>collect.server_config</c> and asks the gate the question the collector asks before its write.
/// </summary>
[Collection("live-postgres")]
public sealed class ServerConfigChangeGateLiveTests
{
    private const string ServerName = "darling-server-config-gate-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const int Hourly = 60;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly ServerConfigCollector.Row[] Capture =
    {
        new("max degree of parallelism", 8, 8, true, true),
        new("blocked process threshold (s)", 5, 5, true, true),
        new("cost threshold for parallelism", 50, 50, true, true),
    };

    [Fact]
    public async Task AnUnchangedHourlyCheck_StoresNothing()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            await SeedAsync(connection, now.AddMinutes(-60), Capture, ct);

            Assert.False(await ShouldWriteAsync(connection, Hourly, Capture, now, ct));
        });
    }

    [Fact]
    public async Task AChangedValue_StoresTheFullCapture()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            await SeedAsync(connection, now.AddMinutes(-60), Capture, ct);
            var changed = new[] { Capture[0], Capture[1] with { ValueConfigured = 0, ValueInUse = 0 }, Capture[2] };

            Assert.True(await ShouldWriteAsync(connection, Hourly, changed, now, ct));
        });
    }

    [Fact]
    public async Task AValueConfiguredThatIsNotYetInUse_StoresTheFullCapture()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            await SeedAsync(connection, now.AddMinutes(-60), Capture, ct);
            var pending = new[] { Capture[0] with { ValueConfigured = 4 }, Capture[1], Capture[2] };

            Assert.True(await ShouldWriteAsync(connection, Hourly, pending, now, ct));
        });
    }

    [Fact]
    public async Task ASettingAddedOrRemoved_StoresTheFullCapture()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            await SeedAsync(connection, now.AddMinutes(-60), Capture, ct);

            Assert.True(await ShouldWriteAsync(connection, Hourly, new[] { Capture[0], Capture[1] }, now, ct));
            Assert.True(await ShouldWriteAsync(
                connection, Hourly, new[] { Capture[0], Capture[1], Capture[2], new ServerConfigCollector.Row("new setting", 1, 1, false, false) }, now, ct));
        });
    }

    [Fact]
    public async Task ANewestCaptureADayOld_StoresAgainWhetherOrNotAnythingChanged()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            await SeedAsync(connection, now.AddHours(-24), Capture, ct);
            Assert.True(await ShouldWriteAsync(connection, Hourly, Capture, now, ct));
        });

        await RunAsync(async (connection, now, ct) =>
        {
            await SeedAsync(connection, now.AddHours(-24).AddMinutes(1), Capture, ct);
            Assert.False(await ShouldWriteAsync(connection, Hourly, Capture, now, ct));
        });
    }

    [Fact]
    public async Task AServerWithNoCapture_Stores()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            Assert.True(await ShouldWriteAsync(connection, Hourly, Capture, now, ct));
        });
    }

    [Fact]
    public async Task OnlyTheNewestCaptureIsTheComparison_NotAnOlderOne()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            var changed = new[] { Capture[0], Capture[1] with { ValueConfigured = 0, ValueInUse = 0 }, Capture[2] };
            await SeedAsync(connection, now.AddHours(-3), Capture, ct);
            await SeedAsync(connection, now.AddHours(-1), changed, ct);

            Assert.False(await ShouldWriteAsync(connection, Hourly, changed, now, ct));
            Assert.True(await ShouldWriteAsync(connection, Hourly, Capture, now, ct));
        });
    }

    [Fact]
    public async Task ACollectorScheduledDailyOrAtLoad_StoresEveryRunAsBefore()
    {
        await RunAsync(async (connection, now, ct) =>
        {
            await SeedAsync(connection, now.AddMinutes(-5), Capture, ct);

            Assert.True(await ShouldWriteAsync(connection, 0, Capture, now, ct));
            Assert.True(await ShouldWriteAsync(connection, CollectorScheduleDefaults.OnLoadRecaptureMinutes, Capture, now, ct));
        });
    }

    [Fact]
    public void DarlingChecksServerConfigHourlyWithNoOverrideRow()
    {
        var effective = StoreConfigProvider.ResolveSchedule("server_config", ServerId, []);

        Assert.Equal(60, effective.FrequencyMinutes);
        Assert.Equal(60, CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(effective.FrequencyMinutes));
    }

    [Fact]
    public void AZeroRowHourlyRun_DoesNotReadAsAProducedThenStoppedCollector()
    {
        /* #11009: 23 of 24 hourly checks store nothing and are logged as successful runs of 0 rows. */
        var now = DateTime.UtcNow;

        Assert.False(CollectorHealthClassifier.ProducedThenStopped("server_config", 23, now.AddHours(-23), now, Hourly));
    }

    private static Task<bool> ShouldWriteAsync(
        NpgsqlConnection connection, int frequencyMinutes, IReadOnlyList<ServerConfigCollector.Row> rows, DateTime now, CancellationToken ct) =>
        ServerConfigChangeGate.ShouldWriteAsync(connection, ServerId, frequencyMinutes, rows, now, 30, ct);

    private static async Task RunAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live server_config gate test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await body(connection, DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task SeedAsync(
        NpgsqlConnection connection, DateTime captureTime, IEnumerable<ServerConfigCollector.Row> rows, CancellationToken ct)
    {
        foreach (var row in rows)
        {
            using var insert = new NpgsqlCommand(
                "INSERT INTO server_config (config_id, server_id, server_name, capture_time, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced) " +
                "SELECT coalesce(max(config_id), 0) + 1, $1, 'darling-server-config-gate-e2e', $2, $3, $4, $5, $6, $7 FROM server_config", connection);
            insert.Parameters.AddWithValue(ServerId);
            insert.Parameters.AddWithValue(captureTime);
            insert.Parameters.AddWithValue(row.Name);
            insert.Parameters.AddWithValue(row.ValueConfigured);
            insert.Parameters.AddWithValue(row.ValueInUse);
            insert.Parameters.AddWithValue(row.IsDynamic);
            insert.Parameters.AddWithValue(row.IsAdvanced);
            await insert.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM server_config WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
