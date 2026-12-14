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
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Seed = Darling.Tests.StoreConnectionsBudgetSeed;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10085: the connections read takes an instant row in (start, end], like every other instant read (#9140). A minute exactly at the window start
/// is out, a minute exactly at the end is in, and a one-hour window of one-minute samples holds at most 60 of them. The tool is read through its
/// public signature only.
/// </summary>
public sealed class StoreConnectionsWindowEdgeLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the live #10085 tests (each mints its own scratch database).";

    private const string EdgeRole = "edge_role";

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var admin = new NpgsqlConnection(scratch.ConnectionString);
            await admin.OpenAsync(ct);
            await PgMigrations.MigrateAsync(admin, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(admin, source, Seed.NewestMinute(), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>One sampled minute at an exact time: its slot row and one group row under <paramref name="role"/>.</summary>
    private static async Task InsertMinuteAsync(NpgsqlConnection admin, DateTime at, string role, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.store_connection_slots
    (sample_time, max_connections, superuser_reserved_connections, reserved_connections, backends_total, slots_available)
VALUES (@at, 200, 3, 0, 1, 196);
INSERT INTO collect.store_connection_samples (sample_time, role_name, application_name, state, wait_event_type, backends)
VALUES (@at, @role, 'edge-app', 'idle', NULL, 1);", admin);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "at", NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(at, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "role", NpgsqlDbType = NpgsqlDbType.Text, Value = role });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<Seed.Reply> ReadAsync(NpgsqlDataSource source, DateTime asOf, CancellationToken ct, int limit = 60, string? role = null) =>
        Seed.Parse(await DarlingMcpStoreConnectionsTools.GetStoreConnections(source, limit: limit, role: role, as_of: Seed.AsOf(asOf), cancellationToken: ct));

    [Fact]
    public async Task AMinuteExactlyAtTheWindowStart_IsOut_AndOneExactlyAtTheEnd_IsIn_AgainstDevPostgres()
    {
        await WithStoreAsync(async (admin, source, newest, ct) =>
        {
            var start = newest.AddHours(-1);
            await InsertMinuteAsync(admin, start, EdgeRole, ct);
            await InsertMinuteAsync(admin, newest.AddMinutes(-30), EdgeRole, ct);
            await InsertMinuteAsync(admin, newest, EdgeRole, ct);
            await InsertMinuteAsync(admin, newest.AddMinutes(1), EdgeRole, ct);

            var reply = await ReadAsync(source, newest, ct);
            Assert.Equal("ok", reply.Root.GetProperty("status").GetString());
            Assert.Equal(new[] { newest, newest.AddMinutes(-30) }, Enumerable.Range(0, reply.Minutes.Length).Select(reply.SampleTime).ToArray());
            Assert.False(reply.Flag("truncated"));
            Assert.False(reply.Flag("budget_truncated"));

            /* The minute at the start is the end of an earlier window, so a read ending there returns it. */
            var earlier = await ReadAsync(source, start, ct);
            Assert.Equal(start, earlier.SampleTime(0));
            Assert.Single(earlier.Minutes);
        });
    }

    [Fact]
    public async Task TheDefaultHour_OfOneMinuteSamples_HoldsAtMostSixtyMinutes_AgainstDevPostgres()
    {
        await WithStoreAsync(async (admin, source, newest, ct) =>
        {
            /* Sixty-one minutes, one a minute from the window start to its end, with no group rows so the reply stays well under the budget. */
            await using (var seed = new NpgsqlCommand(
                @"INSERT INTO collect.store_connection_slots
    (sample_time, max_connections, superuser_reserved_connections, reserved_connections, backends_total, slots_available)
SELECT @newest - make_interval(mins => i), 200, 3, 0, 0, 197
FROM generate_series(0, 60) AS i;", admin))
            {
                seed.Parameters.Add(new NpgsqlParameter { ParameterName = "newest", NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(newest, DateTimeKind.Unspecified) });
                await seed.ExecuteNonQueryAsync(ct);
            }

            /* A limit above the window's worth, so only the window's edge can cut it. */
            var wide = await ReadAsync(source, newest, ct, limit: 100);
            Assert.False(wide.Flag("budget_truncated"));
            Assert.False(wide.Flag("truncated"));
            Assert.Equal(60, wide.Minutes.Length);
            Assert.Equal(newest, wide.SampleTime(0));
            Assert.Equal(newest.AddMinutes(-59), wide.SampleTime(59));

            /* The default limit is the window's worth, so the default hour is a whole answer and says it is not cut. */
            var standard = await ReadAsync(source, newest, ct);
            Assert.False(standard.Flag("truncated"));
            Assert.Equal(60, standard.Minutes.Length);
        });
    }

    [Fact]
    public async Task AWindowWhoseOnlyMinuteIsAtItsStart_HasNoSample_AndAFilterThatMatchesNothingInTheWindow_IsEmpty_AgainstDevPostgres()
    {
        await WithStoreAsync(async (admin, source, newest, ct) =>
        {
            await InsertMinuteAsync(admin, newest.AddHours(-1), EdgeRole, ct);

            /* The only minute is at the start, outside the window: nobody sampled the window, whatever the filter. */
            var none = await ReadAsync(source, newest, ct);
            Assert.Equal("unavailable", none.Root.GetProperty("status").GetString());
            var noneFiltered = await ReadAsync(source, newest, ct, role: EdgeRole);
            Assert.Equal("unavailable", noneFiltered.Root.GetProperty("status").GetString());

            /* A minute inside the window with another role: the window was sampled and the filter matched nothing. */
            await InsertMinuteAsync(admin, newest.AddMinutes(-10), "other_role", ct);
            var empty = await ReadAsync(source, newest, ct, role: EdgeRole);
            Assert.Equal("empty", empty.Root.GetProperty("status").GetString());
        });
    }
}
