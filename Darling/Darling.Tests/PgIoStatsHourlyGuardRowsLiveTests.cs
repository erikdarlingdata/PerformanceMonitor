/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>Which whole hours the count guard lets the I/O rollup answer for (#5495).</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgIoStatsHourlyGuardRowsLiveTests
{
    private const int ServerId = 14673;
    private static readonly DateTime FirstHour = new(2026, 7, 18, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task TheGuard_ServesTheBuiltWholeHours_AndNoneWhenAnHoursRowCountsDiffer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = await OpenAsync(scratch, ct);

        Task AddRaw(double hour, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_io_stats", server, "pm14673", FirstHour.AddHours(hour), ct);
        Task AddRollup(int hour, string backend, int rows) =>
            StoreRowSeed.InsertAsync(connection, "pg_io_stats_hourly", ServerId, "pm14673", FirstHour.AddHours(hour), ct,
                ("backend_type", backend), ("row_count", rows));

        /* Twelve built hours of three raw rows each, held by two rollup rows: the counts match only as a sum. */
        await ExecuteAsync(connection, FormattableString.Invariant(
            $"INSERT INTO collect.pg_io_stats_hourly_state VALUES ({ServerId}, '{FirstHour:yyyy-MM-dd HH:mm}', '{FirstHour.AddHours(12):yyyy-MM-dd HH:mm}')"), ct);
        for (var hour = 0; hour < 12; hour++)
        {
            await AddRaw(hour);
            await AddRaw(hour + 0.5);
            await AddRaw(hour + 0.75);
            await AddRollup(hour, "client backend", 2);
            await AddRollup(hour, "checkpointer", 1);
        }

        /* Raw rows of hours that are not built yet, and another server's row. */
        await AddRaw(12.5);
        await AddRaw(5.25, server: ServerId + 1);

        Assert.Equal("2-10", await SpanAsync(connection, 2, 10, ct));
        Assert.Equal("2-10", await SpanAsync(connection, 1.25, 10.75, ct));
        Assert.Equal("2-12", await SpanAsync(connection, 2, 14, ct));
        /* Six whole hours are the least it serves, and the first built hour itself is never served. */
        Assert.Equal("2-8", await SpanAsync(connection, 2, 8, ct));
        Assert.Equal("none", await SpanAsync(connection, 2, 7.9, ct));
        Assert.Equal("1-10", await SpanAsync(connection, 1, 10, ct));
        Assert.Equal("none", await SpanAsync(connection, 0, 10, ct));

        /* Hour 11 exists on one side only, first in the rollup and then in the raw rows. */
        await ExecuteAsync(connection, FormattableString.Invariant(
            $"DELETE FROM collect.pg_io_stats WHERE collection_time >= '{FirstHour.AddHours(11):yyyy-MM-dd HH:mm}' AND collection_time < '{FirstHour.AddHours(12):yyyy-MM-dd HH:mm}'"), ct);
        Assert.Equal("none", await SpanAsync(connection, 2, 12, ct));
        Assert.Equal("2-11", await SpanAsync(connection, 2, 11, ct));
        await ExecuteAsync(connection, FormattableString.Invariant(
            $"DELETE FROM collect.pg_io_stats_hourly WHERE hour_start = '{FirstHour.AddHours(11):yyyy-MM-dd HH:mm}'"), ct);
        Assert.Equal("2-12", await SpanAsync(connection, 2, 12, ct));
        await AddRaw(11.5);
        Assert.Equal("none", await SpanAsync(connection, 2, 12, ct));

        /* A late row in a built hour stops every span that serves the hour, or starts right after it. */
        await AddRaw(2.9);
        Assert.Equal("none", await SpanAsync(connection, 2, 10, ct));
        Assert.Equal("none", await SpanAsync(connection, 3, 10, ct));
        Assert.Equal("4-10", await SpanAsync(connection, 4, 10, ct));
    }

    private static async Task<string> SpanAsync(NpgsqlConnection connection, double startHour, double endHour, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgIoStatsHourly.GuardSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(FirstHour.AddHours(startHour));
        command.Parameters.AddWithValue(FirstHour.AddHours(endHour));
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct)
            ? string.Create(CultureInfo.InvariantCulture, $"{(reader.GetDateTime(0) - FirstHour).TotalHours}-{(reader.GetDateTime(1) - FirstHour).TotalHours}")
            : "none";
    }
}
