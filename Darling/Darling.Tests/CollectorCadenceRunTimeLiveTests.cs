/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11009: the service's own read of the schedule rows (<see cref="DarlingDataReader.ReadScheduleOverridesAsync"/>) carries the
/// collector run times, the way the scheduler's load does. <c>server_config</c> ships hourly, and a row that sets a run time and
/// no frequency resolves to daily (<see cref="CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes"/> reads the run time
/// off the row). Without the run times on the rows, every read built from this one (the health bands, the late and stale
/// calls, the change watch) judged such a server_config row as hourly.
/// </summary>
/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches the shared
   store's tables, so it cannot race the live collection and serializing it would be pure slowdown. */
public sealed class CollectorCadenceRunTimeLiveTests
{
    private const string SkipText = "DARLING_TEST_PG is not set: the cadence run-time tests need a disposable PostgreSQL store.";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task AServerConfigRowThatSetsOnlyARunTime_ReadsAsDaily_ThroughTheCadenceRead_AndEveryOtherServerStaysHourly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            /* Server 7 sets a run time and no frequency. Server 9 sets a run time and its own frequency, which wins. */
            await ExecAsync(connection,
                "INSERT INTO config.config_collector_run_times (server_id, collector_name, run_at_minute) VALUES (7, 'server_config', 360), (9, 'server_config', 360)", ct);
            await ExecAsync(connection,
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES (9, 'server_config', 30)", ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            Assert.Equal(1440, await DarlingCollectorCadence.MinutesAsync(source, "server_config", 7, fallbackMinutes: 60, ct));
            Assert.Equal(30, await DarlingCollectorCadence.MinutesAsync(source, "server_config", 9, fallbackMinutes: 60, ct));
            Assert.Equal(60, await DarlingCollectorCadence.MinutesAsync(source, "server_config", 8, fallbackMinutes: 60, ct));

            /* The fleet-wide read (no server) carries every server's run time too, and layering them again changes nothing. */
            var fleet = await DarlingDataReader.ReadScheduleOverridesAsync(source, serverId: null, ct, throwOnFailure: true);
            Assert.Equal(360, fleet.Single(o => o.ServerId == 7 && o.CollectorName == "server_config").RunAtMinute);
            Assert.Equal(30, fleet.Single(o => o.ServerId == 9 && o.CollectorName == "server_config").FrequencyMinutes);

            var runTimes = await DarlingCollectorRunTimeReader.ReadRunTimesAsync(source, serverId: null, logger: null, ct);
            Assert.Equal(fleet, StoreConfigProvider.MergeRunTimes(fleet, runTimes));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    [Fact]
    public async Task ARunTimeReadThatFails_CostsTheRunTimes_NotTheScheduleRowsAlreadyRead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            /* #11009: the run-time read answers a missing table (42P01) and a refused role (42501) itself. A column it selects
               that is gone gives 42703, a failure it does not swallow, standing for any other failure of that read (a timeout, say).
               The schedule rows were read before it, and health must still judge a collector by its frequency override. */
            await ExecAsync(connection,
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES (7, 'server_config', 30)", ct);
            await ExecAsync(connection,
                "ALTER TABLE config.config_collector_run_times RENAME COLUMN run_at_minute TO run_at_minute_gone", ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

            var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(source, serverId: 7, ct);
            var row = Assert.Single(overrides);
            Assert.Equal("server_config", row.CollectorName);
            Assert.Equal(30, row.FrequencyMinutes);
            Assert.Null(row.RunAtMinute);

            /* A caller that needs the failure rather than a degraded answer still sees it. */
            await Assert.ThrowsAsync<PostgresException>(
                () => DarlingDataReader.ReadScheduleOverridesAsync(source, serverId: 7, ct, throwOnFailure: true));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }
}
