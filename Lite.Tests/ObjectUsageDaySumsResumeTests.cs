/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12516: a backfill pass resumes from the days it left unbuilt instead of rescanning from the floor, and rescans from the floor when the
/// old days' watermark, the day range or the archive view generation moved since the last pass.
/// </summary>
public sealed class ObjectUsageDaySumsResumeTests : IDisposable
{
    private const int ServerId = 4251;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-daysums-hold-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    public void Dispose()
    {
        _store?.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private DateTime Now => _today.AddHours(12);

    private async Task InitStoreAsync()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
    }

    private static void Run(DuckDBConnection connection, string sql, params object?[] values)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        }

        command.ExecuteNonQuery();
    }

    private long Count(string sql, params object[] values)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            using var command = c.CreateCommand();
            command.CommandText = sql;
            foreach (var value in values)
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
        }
    }

    /// <summary>One snapshot of an interval. The interval's key is the query, the interval id and the first execution time.</summary>
    private void Snapshot(DateTime at, DateTime intervalStart, long queryId, long intervalId, long executions, DateTime firstExecution)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(
                c,
                @"INSERT INTO query_store_stats
                    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
                     execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text, query_text_digest)
                  SELECT $1, $2, $3, 'S', 'Sales', CAST($4 AS BIGINT), 1, 'Regular', 'Adhoc', CAST($5 AS BIGINT), $2, CAST($6 AS BIGINT), $7, $8, 'select 1', NULL",
                _nextId--, at, ServerId, queryId, executions, intervalId, intervalStart, firstExecution);
        }
    }

    /// <summary>A snapshot that opens and ends on <paramref name="day"/>: the day owns it.</summary>
    private void SeedRow(DateTime day, int hour, long queryId)
    {
        var at = day.AddHours(hour);
        Snapshot(at, at, queryId, queryId * 10, 5, at);
    }

    private long DayRows(DateTime day) =>
        Count("SELECT count(*) FROM v_query_store_stats WHERE server_id = $1 AND CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) = CAST($2 AS DATE)", ServerId, day);

    /// <summary>The row count of the day's catalog row, or -1 when the day has none.</summary>
    private long CatalogRowCount(DateTime day) =>
        Count("SELECT COALESCE(max(row_count), -1) FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);

    private void DeleteCatalogRows(DateTime? day)
    {
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            if (day is { } one)
            {
                Run(c, "DELETE FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, one);
            }
            else
            {
                Run(c, "DELETE FROM object_usage_day_catalog WHERE server_id = $1", ServerId);
            }
        }
    }

    private Task<int> BuildAsync(int maxDays, DateTime? now = null) =>
        ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays, now ?? Now, TestContext.Current.CancellationToken);

    /// <summary>The day the backfill tests build: older than the recent days the builder re-fingerprints every pass.</summary>
    private DateTime OldDay(int daysBack) => _today.AddDays(-daysBack);

    [Fact]
    public async Task ABackfillPass_ResumesFromTheDaysItLeftUnbuilt_NotFromTheFloor()
    {
        await InitStoreAsync();
        var newest = OldDay(4);
        var middle = OldDay(5);
        var oldest = OldDay(6);
        SeedRow(newest, 3, queryId: 1);
        SeedRow(middle, 3, queryId: 2);
        SeedRow(oldest, 3, queryId: 3);

        Assert.Equal(2, await BuildAsync(maxDays: 2));

        /* A pass that scanned from the floor would find the newest day due again once its catalog row is gone, and rebuild it. The pass reads the
           recent days and the day it left unbuilt. */
        DeleteCatalogRows(newest);

        Assert.Equal(1, await BuildAsync(maxDays: 10));
        Assert.Equal(1L, CatalogRowCount(oldest));
        Assert.Equal(-1L, CatalogRowCount(newest));
    }

    [Theory]
    [InlineData(4)]
    [InlineData(5)]
    public async Task ARowThatLandsOnABuiltOldDay_BetweenTwoBackfillPasses_GetsThatDayRebuiltByTheNextPass(int landsOnDay)
    {
        await InitStoreAsync();
        for (var back = 4; back <= 6; back++)
        {
            SeedRow(OldDay(back), 3, queryId: back);
        }

        /* Pass 1 builds days 4 and 5 and leaves day 6, so only the watermark can send pass 2 back to a built day. */
        Assert.Equal(2, await BuildAsync(maxDays: 2));

        SeedRow(OldDay(landsOnDay), 10, queryId: 20);
        await BuildAsync(maxDays: 10);

        Assert.Equal(2L, DayRows(OldDay(landsOnDay)));
        for (var back = 4; back <= 6; back++)
        {
            Assert.Equal(DayRows(OldDay(back)), CatalogRowCount(OldDay(back)));
        }
    }

    [Fact]
    public async Task ARecentDayLeftUnbuilt_TurnsOldAtTheRollover_AndTheNextPassBuildsIt_WhenTheOldDaysWatermarkIsUnchanged()
    {
        await InitStoreAsync();
        var today = new DateTime(2026, 6, 15, 0, 0, 0, DateTimeKind.Unspecified);
        var first = today.AddHours(12);
        var floorDay = ObjectUsageDaySums.FirstKeptDay(first);
        var keptOldDay = floorDay.AddDays(5);
        var turnsOld = today.AddDays(-ObjectUsageDaySums.RecentDays);
        var newest = turnsOld.AddDays(1);

        /* Ids fall as rows are seeded. Pass 1's old days are the floor day and the kept day, pass 2's are the kept day and the day that turns old:
           two rows and the kept day's id in both, so the watermark is the same. */
        SeedRow(keptOldDay, 3, queryId: 1);
        SeedRow(floorDay, 3, queryId: 2);
        SeedRow(turnsOld, 3, queryId: 3);
        SeedRow(newest, 3, queryId: 4);

        Assert.Equal(1, await BuildAsync(maxDays: 1, first));
        Assert.Equal(-1L, CatalogRowCount(turnsOld));

        Assert.Equal(2, await BuildAsync(maxDays: 10, first.AddDays(1)));
        Assert.Equal(DayRows(turnsOld), CatalogRowCount(turnsOld));
        Assert.Equal(DayRows(keptOldDay), CatalogRowCount(keptOldDay));
    }

    [Fact]
    public async Task ABackfillPass_ScansFromTheFloor_WhenTheArchiveViewGenerationMoved_AndTheWatermarkHolds()
    {
        await InitStoreAsync();
        for (var back = 4; back <= 6; back++)
        {
            SeedRow(OldDay(back), 3, queryId: back);
        }

        Assert.Equal(3, await BuildAsync(maxDays: 10));

        /* A reset leaves the catalog empty and the rows come back the same, so the old days' watermark holds. */
        DeleteCatalogRows(day: null);
        _store!.BumpArchiveViewGeneration();

        Assert.Equal(3, await BuildAsync(maxDays: 10));
        for (var back = 4; back <= 6; back++)
        {
            Assert.Equal(DayRows(OldDay(back)), CatalogRowCount(OldDay(back)));
        }
    }
}
