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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Collector Schedules Save's re-read against a real store (#11130): the window opens (both reads), a second session changes
/// the store, and the Save plans through <see cref="CollectorScheduleOverlay.PlanSaveAsync"/> with the store's own reads, then writes
/// the plan when it is not refused. A Save is refused only when rows it writes or is checked against changed (the scope's schedule
/// rows, the fleet rows under a server's own rows, and the run-time rows it writes), and saved when only other rows changed.
/// </summary>
/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches the shared store's tables. */
public sealed class CollectorScheduleSaveScopeLiveTests
{
    private const string Daily = "index_object_stats";
    private const string AnotherDaily = "server_properties";
    private const string Frequent = "wait_stats";
    private const int ServerId = 41;
    private const int OtherServerId = 42;
    private const string SkipText = "DARLING_TEST_PG is not set: the schedule Save re-read tests need a disposable PostgreSQL store.";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>What the window holds after it opens a scope: both reads and the grid built from them.</summary>
    private sealed record Opened(
        List<CollectorScheduleRow> Schedules, List<CollectorRunTimeRow> RunTimes, List<CollectorScheduleEditItem> Editing, int? ServerId, bool UsesDefault);

    private static async Task<Opened> OpenAsync(ViewerDataService viewer, int? serverId, bool usesDefault, CancellationToken ct)
    {
        var schedules = await viewer.GetCollectorSchedulesAsync(ct);
        var runTimes = await viewer.GetCollectorRunTimesAsync(ct);
        var editing = CollectorScheduleOverlay.BuildEffectiveSchedule(schedules, runTimes, usesDefault ? null : serverId);
        return new Opened(schedules, runTimes, editing, serverId, usesDefault);
    }

    /// <summary>The window's Save from what it opened with: the plan with the store's re-reads, written when it is not refused.</summary>
    private static async Task<string?> SaveAsync(ViewerDataService viewer, Opened opened, CancellationToken ct)
    {
        var plan = await CollectorScheduleOverlay.PlanSaveAsync(
            opened.Editing, opened.RunTimes, opened.ServerId, opened.UsesDefault, resetToDefaults: false, schedulesRead: true, runTimesRead: true,
            opened.Schedules, viewer.GetCollectorSchedulesAsync, viewer.GetCollectorRunTimesAsync, TimeSpan.FromSeconds(30), ct);
        if (plan.Refusal is null)
        {
            await viewer.SaveCollectorScheduleAsync(opened.ServerId, plan.Rows, plan.RunTimeChanges, plan.ClearRunTimes, ct);
        }

        return plan.Refusal;
    }

    /// <summary>One whole Save by a session: open, edit, save, and the Save is not refused.</summary>
    private static async Task SavedAsync(ViewerDataService viewer, int? serverId, Action<List<CollectorScheduleEditItem>> edit, CancellationToken ct)
    {
        var opened = await OpenAsync(viewer, serverId, usesDefault: false, ct);
        edit(opened.Editing);
        Assert.Null(await SaveAsync(viewer, opened, ct));
    }

    private static Action<List<CollectorScheduleEditItem>> Frequency(int minutes) =>
        editing => editing.Single(i => i.Name == Frequent).FrequencyMinutes = minutes;

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The stored frequency of the frequent collector in one scope (fleet when <paramref name="serverId"/> is null), or null.</summary>
    private static async Task<int?> FrequencyAsync(NpgsqlConnection connection, int? serverId, CancellationToken ct) =>
        await ScalarAsync(connection,
            $"SELECT frequency_minutes FROM config.config_collector_schedules WHERE server_id {(serverId is int id ? $"= {id}" : "IS NULL")} AND collector_name = '{Frequent}'", ct) is int minutes
            ? minutes
            : null;

    private static async Task<long> ServerRowCountAsync(NpgsqlConnection connection, int serverId, CancellationToken ct) =>
        (long)(await ScalarAsync(connection, $"SELECT count(*) FROM config.config_collector_schedules WHERE server_id = {serverId}", ct))!;

    /// <summary>Every stored run time, one text: <c>fleet/collector=minute</c> or <c>serverId/collector=minute</c>.</summary>
    private static async Task<string> RunTimesAsync(NpgsqlConnection connection, CancellationToken ct) =>
        (string)(await ScalarAsync(connection,
            "SELECT COALESCE(string_agg(COALESCE(server_id::text, 'fleet') || '/' || collector_name || '=' || run_at_minute, ',' ORDER BY server_id NULLS FIRST, collector_name), '') FROM config.config_collector_run_times", ct))!;

    /// <summary>A run time another session (the CLI, another viewer) stores while the window is open.</summary>
    private static Task OtherSessionSetsRunTimeAsync(NpgsqlConnection connection, int serverId, string collector, int minute, CancellationToken ct) =>
        ExecAsync(connection,
            $"INSERT INTO config.config_collector_run_times (server_id, collector_name, run_at_minute) VALUES ({serverId}, '{collector}', {minute})", ct);

    private static async Task InStoreAsync(Func<NpgsqlConnection, ViewerDataService, ViewerDataService, CancellationToken, Task> body)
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
            await using var window = new ViewerDataService(scratch.ConnectionString);
            await using var other = new ViewerDataService(scratch.ConnectionString);
            await body(connection, window, other, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>(a) A server put back on "Use default schedule" inserts no schedule row and checks none, so a fleet row another
    /// session changed while the window was open does not refuse it: the server's rows are deleted and the fleet row stays.</summary>
    [Fact]
    public Task ADefaultScheduleServersSave_IsSaved_WhenAnotherSessionChangedAFleetRow() => InStoreAsync(async (connection, window, other, ct) =>
    {
        await SavedAsync(window, ServerId, Frequency(10), ct);
        Assert.True(await ServerRowCountAsync(connection, ServerId, ct) > 0);

        var opened = await OpenAsync(window, ServerId, usesDefault: true, ct);
        await SavedAsync(other, null, Frequency(5), ct);

        Assert.Null(await SaveAsync(window, opened, ct));
        Assert.Equal(0L, await ServerRowCountAsync(connection, ServerId, ct));
        Assert.Equal(5, await FrequencyAsync(connection, null, ct));
    });

    /// <summary>(b) A server's own Save, while another session changed that server's row, is refused and writes nothing: the other
    /// session's value stays.</summary>
    [Fact]
    public Task AServersOwnSave_IsRefused_AndWritesNothing_WhenAnotherSessionChangedThatServersRow() => InStoreAsync(async (connection, window, other, ct) =>
    {
        await SavedAsync(window, ServerId, Frequency(10), ct);

        var opened = await OpenAsync(window, ServerId, usesDefault: false, ct);
        Frequency(15)(opened.Editing);
        await SavedAsync(other, ServerId, Frequency(7), ct);

        Assert.Equal(CollectorScheduleOverlay.FleetRowsChangedRefusal, await SaveAsync(window, opened, ct));
        Assert.Equal(7, await FrequencyAsync(connection, ServerId, ct));
    });

    /// <summary>(c) A fleet Save, while another session changed a fleet row, is refused and writes nothing.</summary>
    [Fact]
    public Task AFleetSave_IsRefused_AndWritesNothing_WhenAnotherSessionChangedAFleetRow() => InStoreAsync(async (connection, window, other, ct) =>
    {
        var opened = await OpenAsync(window, null, usesDefault: false, ct);
        Frequency(15)(opened.Editing);
        await SavedAsync(other, null, Frequency(7), ct);

        Assert.Equal(CollectorScheduleOverlay.FleetRowsChangedRefusal, await SaveAsync(window, opened, ct));
        Assert.Equal(7, await FrequencyAsync(connection, null, ct));
    });

    /// <summary>(d) A server's Save that writes a run time, while another session stored a run time for that collector on that
    /// server, is refused in the same words and writes nothing: the other session's time stays.</summary>
    [Fact]
    public Task ASave_IsRefused_AndWritesNothing_WhenAnotherSessionChangedARunTimeItWrites() => InStoreAsync(async (connection, window, other, ct) =>
    {
        var opened = await OpenAsync(window, ServerId, usesDefault: false, ct);
        opened.Editing.Single(i => i.Name == Daily).RunAtText = "02:00";
        await OtherSessionSetsRunTimeAsync(connection, ServerId, Daily, 180, ct);

        Assert.Equal(CollectorScheduleOverlay.FleetRowsChangedRefusal, await SaveAsync(window, opened, ct));
        Assert.Equal($"{ServerId}/{Daily}=180", await RunTimesAsync(connection, ct));
        Assert.Equal(0L, await ServerRowCountAsync(connection, ServerId, ct));
    });

    /// <summary>(e) The same Save, while another session stored run times it does not write (another collector on that server, and
    /// the same collector on another server), is saved, and every one of those run times stays.</summary>
    [Fact]
    public Task ASave_IsSaved_WhenAnotherSessionChangedRunTimesItDoesNotWrite() => InStoreAsync(async (connection, window, other, ct) =>
    {
        var opened = await OpenAsync(window, ServerId, usesDefault: false, ct);
        opened.Editing.Single(i => i.Name == Daily).RunAtText = "02:00";
        await OtherSessionSetsRunTimeAsync(connection, ServerId, AnotherDaily, 180, ct);
        await OtherSessionSetsRunTimeAsync(connection, OtherServerId, Daily, 240, ct);

        Assert.Null(await SaveAsync(window, opened, ct));
        Assert.Equal($"{ServerId}/{Daily}=120,{ServerId}/{AnotherDaily}=180,{OtherServerId}/{Daily}=240", await RunTimesAsync(connection, ct));
    });

    /// <summary>(f) A server opened on "Use default schedule", while another session stored a schedule row for that server, is
    /// refused and writes nothing: its Save replaces the server's scope with no rows, so it would delete the other session's row,
    /// and that row stays.</summary>
    [Fact]
    public Task ADefaultScheduleServersSave_IsRefused_AndWritesNothing_WhenAnotherSessionStoredThatServersRow() => InStoreAsync(async (connection, window, other, ct) =>
    {
        Assert.Equal(0L, await ServerRowCountAsync(connection, ServerId, ct));
        var opened = await OpenAsync(window, ServerId, usesDefault: true, ct);
        await SavedAsync(other, ServerId, Frequency(7), ct);

        Assert.Equal(CollectorScheduleOverlay.FleetRowsChangedRefusal, await SaveAsync(window, opened, ct));
        Assert.Equal(7, await FrequencyAsync(connection, ServerId, ct));
    });
}
