/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12516: a day's checks (an interval across days, a row with no interval start) are a hold of their own after the day's delete and
/// fingerprint, and a backfill pass resumes from the days it left unbuilt. A row that lands between two holds leaves its day unsettled
/// and rebuilt, and a row that lands between two passes moves the watermark so the next pass rescans.
/// </summary>
public sealed class ObjectUsageDaySumsPrepareHoldTests : IDisposable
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

    private long CatalogRowCount(DateTime day) =>
        Count("SELECT COALESCE(max(row_count), -1) FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", ServerId, day);

    private long CatalogUsable(DateTime day) =>
        Count("SELECT count(*) FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE) AND usable", ServerId, day);

    private Task<int> BuildAsync(int maxDays, Action<string>? afterStep = null) =>
        ObjectUsageDaySums.BuildAsync(_store!, logger: null, maxDays, Now, TestContext.Current.CancellationToken, afterStep);

    /// <summary>The day the backfill tests build: older than the recent days the builder re-fingerprints every pass.</summary>
    private DateTime OldDay(int daysBack) => _today.AddDays(-daysBack);

    [Fact]
    public async Task AnIntervalThatReachesTheNextDay_AfterTheDayPrepareHold_KeepsTheDayOutOfTheSums()
    {
        await InitStoreAsync();
        var day = OldDay(5);
        SeedRow(day, 3, queryId: 1);

        /* The neighbour's snapshot shares the interval's key and starts on the next day, so the day's checks find the interval on two days. */
        var landed = false;
        var hookFailures = new List<Exception>();
        var built = await BuildAsync(maxDays: 10, afterStep: step =>
        {
            if (step != "day prepare" || landed)
            {
                return;
            }

            landed = true;
            try
            {
                Snapshot(day.AddDays(1).AddHours(2), day.AddDays(1).AddHours(1), queryId: 1, intervalId: 10, executions: 7, firstExecution: day.AddHours(3));
            }
            catch (Exception ex)
            {
                hookFailures.Add(ex);
            }
        });

        Assert.Empty(hookFailures);
        Assert.True(landed, "the neighbour's snapshot never landed, so the test proves nothing");
        Assert.Equal(1, built);
        Assert.Equal(1L, CatalogRowCount(day));
        Assert.Equal(0L, CatalogUsable(day));
    }

    [Theory]
    [InlineData("day prepare")]
    [InlineData("day checks")]
    public async Task ARowThatLandsOnTheDay_BetweenTwoHoldsOfItsBuild_LeavesTheDayUnsettled_AndTheNextPassRebuildsIt(string landsAfter)
    {
        await InitStoreAsync();
        var day = OldDay(5);
        SeedRow(day, 3, queryId: 1);

        var landed = false;
        var hookFailures = new List<Exception>();
        var first = await BuildAsync(maxDays: 10, afterStep: step =>
        {
            if (step != landsAfter || landed)
            {
                return;
            }

            landed = true;
            try
            {
                SeedRow(day, 10, queryId: 2);
            }
            catch (Exception ex)
            {
                hookFailures.Add(ex);
            }
        });

        Assert.Empty(hookFailures);
        Assert.True(landed, "no hold of the day ended after the step " + landsAfter);
        Assert.Equal(0, first);
        Assert.Equal(-1L, CatalogRowCount(day));

        var second = await BuildAsync(maxDays: 10);

        Assert.Equal(1, second);
        Assert.Equal(2L, DayRows(day));
        Assert.Equal(DayRows(day), CatalogRowCount(day));
    }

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

        /* A value changed in place keeps the old days' watermark (row count and newest id), so only a scan from the floor would find the newest
           day due again. The pass reads the recent days and the day it left unbuilt. */
        using (_store!.AcquireReadLock())
        using (var c = _store.CreateConnection())
        {
            c.Open();
            Run(c, "UPDATE query_store_stats SET execution_count = execution_count + 5 WHERE CAST(interval_start_time_utc AS DATE) = CAST($1 AS DATE)", newest);
        }

        var second = await BuildAsync(maxDays: 10);

        Assert.Equal(1, second);
        Assert.Equal(1L, DayRows(oldest));
        Assert.Equal(1L, CatalogRowCount(oldest));
    }

    [Theory]
    [InlineData(4)]
    [InlineData(6)]
    public async Task ARowThatLandsOnAnOldDay_BetweenTwoBackfillPasses_GetsThatDayRebuiltByTheNextPass(int landsOnDay)
    {
        await InitStoreAsync();
        for (var back = 4; back <= 6; back++)
        {
            SeedRow(OldDay(back), 3, queryId: back);
        }

        Assert.Equal(1, await BuildAsync(maxDays: 1));

        SeedRow(OldDay(landsOnDay), 10, queryId: 20);
        await BuildAsync(maxDays: 10);

        for (var back = 4; back <= 6; back++)
        {
            Assert.Equal(DayRows(OldDay(back)), CatalogRowCount(OldDay(back)));
        }
    }
}
