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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>An index's last access is the newest of its four stamps, moved from the server's clock to UTC once.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class IndexUsageLastAccessLiveTests
{
    [Fact]
    public async Task TheLastAccess_IsTheNewestOfTheFourStamps()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var now = LiveClock.Now();
        now = now.AddTicks(-(now.Ticks % TimeSpan.TicksPerSecond));
        const int OffsetMinutes = 120;
        await StoreRowSeed.InsertAsync(connection, "server_properties", 1, "s1", now.AddDays(-2), ct, ("utc_offset_minutes", OffsetMinutes));

        var stamps = new[] { "last_user_seek", "last_user_scan", "last_user_lookup", "last_user_update" };
        var older = now.AddHours(-5);
        for (var newest = 0; newest < stamps.Length; newest++)
        {
            await StoreRowSeed.InsertAsync(connection, "index_object_stats", 1, "s1", now, ct,
                stamps.Select((column, i) => (column, (object?)Local(i == newest ? older.AddMinutes(1 + i) : older)))
                    .Append(("index_name", "ix" + newest)).ToArray());
        }

        await StoreRowSeed.InsertAsync(connection, "index_object_stats", 1, "s1", now, ct,
            stamps.Select(column => (column, (object?)null)).Append(("index_name", "never")).ToArray());

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingObjectStatsReader.GetIndexUsageAsync(postgres, 1, 50, DatabaseFilter.All, ct);

        Assert.Equal(
            Enumerable.Range(0, 4).Select(i => ("ix" + i, (DateTime?)Naive(older.AddMinutes(1 + i)))).Append(("never", null)),
            rows.OrderBy(r => r.IndexName, StringComparer.Ordinal).Select(r => (r.IndexName!, r.LastUserAccessUtc is { } at ? Naive(at) : (DateTime?)null)));

        static DateTime Local(DateTime utc) => Naive(utc.AddMinutes(OffsetMinutes));
    }

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
