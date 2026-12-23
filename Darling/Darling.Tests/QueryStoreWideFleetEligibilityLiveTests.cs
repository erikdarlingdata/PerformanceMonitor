/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4605: a fleet Custom Views panel's table-eligibility check reads the store-wide chunk floors once, not once
/// per server, and answers exactly what checking each server one after another answers.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]; works entirely inside its own scratch database. */
public sealed class QueryStoreWideFleetEligibilityLiveTests
{
    private static readonly DateTime S = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-6), DateTimeKind.Unspecified);

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Postgres, NpgsqlConnection Connection)> SeedAsync(
        string baseCs, int[] eligibleIds, int? legacyId, CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(baseCs, ct);
        NpgsqlConnection? connection = null;
        NpgsqlDataSource? postgres = null;
        try
        {
        connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "TimescaleDB must be enabled on the test cluster");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var all = eligibleIds.Concat(legacyId is int l ? new[] { l } : Array.Empty<int>()).ToArray();
        for (var i = 0; i < all.Length; i++)
        {
            var id = all[i];
            if (id == legacyId)
            {
                await QueryStoreIntervalWideGridLiveTests.SeedGridLegacyAsync(runner, id, S, ct);
            }
            else
            {
                await QueryStoreIntervalWideGridLiveTests.SeedGridAsync(runner, id, S, ct);
            }

            await using var ins = new NpgsqlCommand(
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) "
                + $"VALUES ({id}, 'qsiw-fleetsrv-{(char)('a' + i)}', 'qsiw-fleetsrv-{(char)('a' + i)}', TRUE, 16, now(), now()) ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE", connection);
            await ins.ExecuteNonQueryAsync(ct);
            await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, id, S.AddDays(-60), S.AddDays(4), null, null, ct);
        }

        /* Different read starts: servers 0 and 3 share the latest claim, so the tie goes to the lower server_id, qsiw-fleetsrv-d. */
        for (var i = 0; i < eligibleIds.Length; i++)
        {
            var hours = i == 0 || i == 3 ? 14 : 12 + (i % 2);
            await using var upd = new NpgsqlCommand(
                $"UPDATE collect.query_store_interval_wide_coverage SET filled_since = TIMESTAMP '{S.AddHours(hours):yyyy-MM-dd HH:mm:ss}' WHERE server_id = {eligibleIds[i]}", connection);
            await upd.ExecuteNonQueryAsync(ct);
        }

        await using var drop = new NpgsqlCommand(
            $"SELECT drop_chunks('collect.query_store_stats', older_than => TIMESTAMP '{S.AddDays(1):yyyy-MM-dd HH:mm:ss}')", connection);
        await drop.ExecuteNonQueryAsync(ct);
        return (scratch, postgres, connection);
        }
        catch
        {
            if (postgres is not null)
            {
                await postgres.DisposeAsync();
            }

            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task<DateTime> EndAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT MAX(applied_through) FROM collect.query_store_interval_wide_coverage", connection);
        return (DateTime)(await cmd.ExecuteScalarAsync(ct))!;
    }

    /// <summary>The pre-change answer: each server resolved one after another, re-reading the floors every time.</summary>
    private static async Task<(bool Eligible, DateTime? WideStart, QueryStoreIntervalWide.WideStartBound Bound, string? SettingServer)> SerialAsync(
        NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        var servers = new List<(int Id, string Name)>();
        await using (var cmd = new NpgsqlCommand("SELECT server_id, server_name FROM collect.servers WHERE is_enabled ORDER BY server_id", connection))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                servers.Add((reader.GetInt32(0), reader.GetString(1)));
            }
        }

        var wideStart = S;
        var bound = QueryStoreIntervalWide.WideStartBound.Window;
        string? setting = null;
        foreach (var (id, name) in servers)
        {
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(connection, id, S, end, end, TimeSpan.FromHours(12), 60, null, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, ct);
            if (!plan.UseTable)
            {
                return default;
            }

            if (plan.ReadStart > wideStart)
            {
                wideStart = plan.ReadStart;
                bound = plan.StartBound;
                setting = name;
            }
        }

        return (true, wideStart, bound, setting);
    }

    [Fact]
    public async Task FleetCheck_ReadsTheStoreWideFloorsOnce_AndEqualsTheSerialAnswer_AcrossRepeatedRuns()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #4605 live test.");
        var ct = TestContext.Current.CancellationToken;
        var ids = new[] { -4605101, -4605102, -4605103, -4605104, -4605105, -4605106 };
        var (scratch, postgres, connection) = await SeedAsync(baseCs!, ids, null, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _p = postgres;
        var end = await EndAsync(connection, ct);

        var expected = await SerialAsync(connection, end, ct);
        Assert.True(expected.Eligible);
        Assert.Equal(S.AddHours(14), expected.WideStart);
        Assert.Equal("qsiw-fleetsrv-d", expected.SettingServer);

        /* Scoped to this scratch database by name, so a class running in parallel against another database is
           invisible to the count. */
        using var floorReads = new NpgsqlCommandCounter(scratch.DatabaseName, "raw_floor");
        using var controlReads = new NpgsqlCommandCounter(scratch.DatabaseName, "fleet_floor_count_control");
        await using (var control = postgres.CreateCommand("SELECT 1 AS fleet_floor_count_control"))
        {
            await control.ExecuteScalarAsync(ct);
        }

        Assert.True(controlReads.Count == 1,
            $"The Npgsql activity listener counted {controlReads.Count} control commands on '{scratch.DatabaseName}' instead of 1, so its floors count would be meaningless.");

        for (var run = 0; run < 20; run++)
        {
            var before = floorReads.Count;
            var got = await ComposePanelRunner.ResolveQueryStoreWideEligibleAsync(postgres, null, S, end, end, ct);
            Assert.Equal(expected, (got.Eligible, got.WideStart, got.Bound, got.SettingServer));
            Assert.Equal(1, floorReads.Count - before);
        }
    }

    [Fact]
    public async Task FleetCheck_WhenTheFirstServerRefusesBeforeTheFloors_ReadsNoFloors_AndAnswersRaw()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #4605 live test.");
        var ct = TestContext.Current.CancellationToken;
        var ids = new[] { -4605301, -4605302, -4605303 };
        var (scratch, postgres, connection) = await SeedAsync(baseCs!, ids, null, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _p = postgres;
        var end = await EndAsync(connection, ct);

        /* A recent range's literal end before applied_through refuses at the step ahead of the floors read. */
        var (start, literalEnd) = (S.AddDays(4).AddHours(12), S.AddDays(5).AddHours(6));
        await using (var applied = new NpgsqlCommand(
            $"UPDATE collect.query_store_interval_wide_coverage SET applied_through = TIMESTAMP '{S.AddDays(5).AddHours(12):yyyy-MM-dd HH:mm:ss}'", connection))
        {
            await applied.ExecuteNonQueryAsync(ct);
        }

        using var floorReads = new NpgsqlCommandCounter(scratch.DatabaseName, "raw_floor");
        using var controlReads = new NpgsqlCommandCounter(scratch.DatabaseName, "fleet_floor_count_control");
        await using (var control = postgres.CreateCommand("SELECT 1 AS fleet_floor_count_control"))
        {
            await control.ExecuteScalarAsync(ct);
        }

        Assert.True(controlReads.Count == 1,
            $"The Npgsql activity listener counted {controlReads.Count} control commands on '{scratch.DatabaseName}' instead of 1, so its floors count would be meaningless.");

        var got = await ComposePanelRunner.ResolveQueryStoreWideEligibleAsync(postgres, null, start, literalEnd, literalEnd, ct);
        Assert.False(got.Eligible);
        Assert.Equal(0, floorReads.Count);

        /* #13005: raw has dropped day S, so an old range with a literal end reads the table, on one floor read for the fleet. The tables of the
           first two servers are proven only from S + 14 h and S + 13 h, which is not before the end, so those two go to the raw half. */
        var old = await ComposePanelRunner.ResolveQueryStoreWideEligibleAsync(postgres, null, S, S.AddHours(13), S.AddHours(13), ct);
        Assert.True(old.Eligible);
        Assert.Equal(S.AddHours(12), old.WideStart);
        Assert.Equal(new[] { ids[0], ids[1] }.Order(), old.RawServerIds!.Order());
        Assert.Equal(1, floorReads.Count);
    }

    [Fact]
    public async Task FleetCheck_WithOneServerHoldingLegacyRows_ReadsRaw_LikeTheSerialAnswer()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #4605 live test.");
        var ct = TestContext.Current.CancellationToken;
        var ids = new[] { -4605201, -4605202, -4605203 };
        var (scratch, postgres, connection) = await SeedAsync(baseCs!, ids, -4605204, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var _p = postgres;
        var end = await EndAsync(connection, ct);

        Assert.Equal(default, await SerialAsync(connection, end, ct));
        /* #6115: the serial answer is still "raw for the fleet", because one server refuses. The runner no longer sends the fleet there:
           the three passing servers keep the interval table and the server holding legacy rows reads raw. */
        var got = await ComposePanelRunner.ResolveQueryStoreWideEligibleAsync(postgres, null, S, end, end, ct);
        Assert.True(got.Eligible);
        Assert.Equal(new[] { -4605204 }, got.RawServerIds);
        Assert.Equal(S.AddHours(14), got.WideStart);
    }
}
