/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>Which stored settings the configuration reads publish as the server's own, and which moves they call a change.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgServerConfigReadRowsLiveTests
{
    private const int ServerId = 14673;

    [Fact]
    public async Task TheReads_LeaveOutTheCollectorsOwnSession_AndTakeTheDefaultVerdictFromTheSource()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var newest = LiveClock.NowNotAfterReal().AddMinutes(-5);

        Task Add(int hoursBack, string name, string? setting, string? source, string? bootValue = null) =>
            StoreRowSeed.InsertAsync(connection, "pg_server_config", ServerId, "pm14673", newest.AddHours(-hoursBack), ct,
                ("name", name), ("setting", setting), ("source", source), ("boot_val", bootValue), ("vartype", "string"));

        foreach (var hoursBack in new[] { 1, 0 })
        {
            /* Every one of these moves between the two snapshots, so only its source keeps it out of the change read. */
            await Add(hoursBack, "application_name", $"client {hoursBack}", "client");
            await Add(hoursBack, "search_path", $"session {hoursBack}", "session");
            await Add(hoursBack, "transaction_isolation", $"override {hoursBack}", "override");
            await Add(hoursBack, "work_mem", $"{hoursBack + 1}MB", "configuration file", "4MB");
            await Add(hoursBack, "no_source", $"{hoursBack}", null, "9");
            /* The text differs from boot_val, and PostgreSQL says it is the default. */
            await Add(hoursBack, "archive_command", "(disabled)", "default", "");
            await Add(hoursBack, "port", "5432", "configuration file", "5432");
        }

        var page = await DarlingPgServerConfigReader.GetCurrentConfigPageAsync(postgres, ServerId, 50, includeDefaults: true, ct);
        Assert.Equal(
            ["work_mem 1MB set", "port 5432 default", "archive_command (disabled) default", "no_source 0 default"],
            page.Rows.Select(r => $"{r.Name} {r.Setting} {(r.IsDefault ? "default" : "set")}"));
        Assert.Equal(1, page.SnapshotNonDefaultCount);

        var changes = await DarlingPgServerConfigReader.GetConfigChangesAsync(postgres, ServerId, newest.AddHours(-2), newest, 50, ct);
        Assert.Equal(["no_source 1 > 0", "work_mem 2MB > 1MB"], changes.Select(c => $"{c.Name} {c.OldValue} > {c.NewValue}"));
    }

    [Fact]
    public async Task AChange_IsAMoveFromTheSettingsOwnPreviousSnapshot_AndAFirstAppearanceIsNone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var start = LiveClock.NowNotAfterReal().AddHours(-6);

        async Task Add(string name, params (int Hour, string? Setting)[] values)
        {
            foreach (var (hour, setting) in values)
            {
                await StoreRowSeed.InsertAsync(connection, "pg_server_config", ServerId, "pm14673", start.AddHours(hour), ct,
                    ("name", name), ("setting", setting), ("source", "configuration file"), ("vartype", "string"));
            }
        }

        await Add("steady", (1, "a"), (2, "a"), (3, "a"), (4, "a"));
        await Add("moved_twice", (1, "a"), (2, "b"), (3, "b"), (4, "c"));
        await Add("from_null", (1, null), (2, null), (3, "x"), (4, "x"));
        await Add("to_null", (1, "x"), (2, "x"), (3, "x"), (4, null));
        await Add("appears", (3, "new"), (4, "new"));

        var changes = await DarlingPgServerConfigReader.GetConfigChangesAsync(postgres, ServerId, start, start.AddHours(4), 50, ct);

        Assert.Equal(
            ["4 moved_twice b > c", "4 to_null x > NULL", "3 from_null NULL > x", "2 moved_twice a > b"],
            changes.Select(c => $"{Math.Round((c.ChangedAtUtc - start).TotalHours)} {c.Name} {c.OldValue ?? "NULL"} > {c.NewValue ?? "NULL"}"));
    }
}
