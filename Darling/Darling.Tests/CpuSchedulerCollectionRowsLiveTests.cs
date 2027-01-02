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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>The per-collection combine of cpu_scheduler_stats returns what one stored row holds (#14673).</summary>
public sealed class CpuSchedulerCollectionRowsLiveTests
{
    [Fact]
    public Task ACollectionOfOneRow_ComesBackWithEveryStoredColumn() => RunAsync(async (_, connection, ct) =>
    {
        var at = Now();
        var types = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var read = new NpgsqlCommand(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'cpu_scheduler_stats'", connection))
        {
            await using var reader = await read.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                types[reader.GetString(0)] = reader.GetString(1);
            }
        }

        /* The flags are left out: the combine works them out again from the other columns. */
        var names = CpuSchedulerStatsCollector.Instance.PayloadColumns.Select(c => c.Name).ToList();
        var values = names.Where(n => types[n] != "boolean")
            .Select((n, i) => (Column: n, Value: types[n] == "text" ? n : (object?)(101 + i))).ToArray();
        await StoreRowSeed.InsertAsync(connection, "cpu_scheduler_stats", 883001, "HOST", at, ct, values);

        await using var command = new NpgsqlCommand(
            $"SELECT {CpuSchedulerCollectionSql.CombinedColumns} FROM collect.cpu_scheduler_stats GROUP BY server_id, server_name, collection_time", connection);
        await using var combined = await command.ExecuteReaderAsync(ct);
        Assert.True(await combined.ReadAsync(ct));
        Assert.Equal(at, combined.GetDateTime(0));
        Assert.Empty(names.Except(Enumerable.Range(0, combined.FieldCount).Select(combined.GetName)));
        foreach (var (column, value) in values)
        {
            var actual = combined[column];
            Assert.Equal((column, value), (column, actual is string ? actual : Convert.ToInt32(actual, System.Globalization.CultureInfo.InvariantCulture)));
        }
    });

    private static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(scratch, connection, ct);
    }

    private static DateTime Now()
    {
        var now = LiveClock.Now();
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    }
}
