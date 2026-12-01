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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: the Top Queries grid's hourly read runs with TimescaleDB's chunk-wise aggregation off, and ranks ties the way the raw read does
/// (total elapsed, then database, then hash). A page that cuts through a group of equal totals must hold the same rows, in the same order, on
/// every plan, so the setting can never change which rows a ranking returns. Against a real io hourly rollup, over a window the router sends hourly.
///
/// <para><b>#1776 own-store</b> — the test mints a scratch database (it materializes continuous aggregates the shared fixture must never
/// inherit), so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class TopQueriesHourlyTieOrderLiveTests
{
    private const int ServerId = -101111;
    private const string ServerName = "top-queries-tie-order";

    /// <summary>A fixed anchor, never wall-clock relative: old enough that the router sends the window below to the hourly rollup.</summary>
    private static readonly DateTime D = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task TiedTotals_RankByDatabaseThenHash_AndThePageCutsThroughATieGroupTheSameWay_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live hourly grid tie-order test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await TimescaleSupport.TryEnableAsync(connection, null, ct), "The live hourly grid tie-order test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            /* Twelve queries over two databases, one row an hour for six hours. Four share the top total, four the middle one, four the lowest,
               so a page of six ends inside the middle group, and every group of ties spans both databases. */
            var totals = new Dictionary<(string Database, string Hash), long>();
            for (var q = 1; q <= 12; q++)
            {
                var database = q % 2 == 0 ? "DbB" : "DbA";
                var hash = "0x" + q.ToString("x2", System.Globalization.CultureInfo.InvariantCulture);
                var perHour = q <= 4 ? 5_000L : q <= 8 ? 3_000L : 1_000L;
                for (var hour = 0; hour < 6; hour++)
                {
                    await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 3, 3600)", connection);
                    insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                    insert.Parameters.AddWithValue(D.AddDays(1).AddHours(hour).AddMinutes(10));
                    insert.Parameters.AddWithValue(ServerId);
                    insert.Parameters.AddWithValue(ServerName);
                    insert.Parameters.AddWithValue(database);
                    insert.Parameters.AddWithValue(hash);
                    insert.Parameters.AddWithValue("0xSH" + q);
                    insert.Parameters.AddWithValue(perHour);
                    insert.Parameters.AddWithValue(perHour);
                    await insert.ExecuteNonQueryAsync(ct);
                }

                totals[(database, hash)] = perHour * 6;
            }

            foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(D);
                refresh.Parameters.AddWithValue(D.AddDays(3));
                await refresh.ExecuteNonQueryAsync(ct);
            }

            var expected = totals
                .OrderByDescending(kv => kv.Value)
                .ThenBy(kv => kv.Key.Database, StringComparer.Ordinal)
                .ThenBy(kv => kv.Key.Hash, StringComparer.Ordinal)
                .Select(kv => kv.Key.Database + "|" + kv.Key.Hash + "|" + kv.Value)
                .ToList();

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var start = D.AddDays(1);
            var end = D.AddDays(1).AddHours(7);

            var all = await viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end, 50, cancellationToken: ct);
            Assert.Equal("hourly", all.Tier);
            Assert.Equal(expected, all.Rows.Select(Describe).ToList());

            /* Every page size, so a limit that lands inside a group of ties keeps the head of the same order. */
            for (var top = 1; top <= 12; top++)
            {
                var page = await viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end, top, cancellationToken: ct);
                Assert.Equal(expected.Take(top).ToList(), page.Rows.Select(Describe).ToList());
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (c, token) =>
            {
                await DarlingMcpTestData.ExecAsync(c, token, "DELETE FROM collect.query_stats WHERE server_id = $1", ServerId);
                await DarlingMcpTestData.ExecAsync(c, token, "DELETE FROM servers WHERE server_id = $1", ServerId);
            });
        }
    }

    private static string Describe(ViewerQueryStatsRow row) => row.DatabaseName + "|" + row.QueryHash + "|" + row.TotalElapsedUs;
}
