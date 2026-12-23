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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12496: <c>get_object_usage</c> reads the archive views fewer times and answers the same: the chain's bounds, the newest collection_time
/// that bounds the raw rows, and the raw ranges of a plan.
/// </summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageViewReadTests : IDisposable
{
    private const int ServerId = 4270;

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-viewread-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
    private DuckDbInitializer? _store;
    private long _nextId = -1;

    public void Dispose()
    {
        _store?.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private DateTime DaysAgo(int days) => _today.AddDays(-days).AddHours(12);

    private async Task InitAsync()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        await _store.InitializeFromTemplateAsync();
    }

    /// <summary>Moves the rows older than 4 days into a parquet file.</summary>
    private async Task ArchiveAsync()
    {
        var archive = new ArchiveService(_store!, _store!.ArchivePath)
        {
            TimestampForTests = DateTime.UtcNow.AddDays(-4).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture),
        };
        await archive.ArchiveOldDataAsync(hotDataHours: 4 * 24);
    }

    private void Execute(string sql, params object[] values)
    {
        using var held = _store!.AcquireReadLock();
        using var connection = _store.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        command.ExecuteNonQuery();
    }

    private long HotRows(string table)
    {
        using var held = _store!.AcquireReadLock();
        using var connection = _store.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT count(*) FROM " + table;
        return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    /// <summary>Two index rows of one database's snapshot, so a count of rows differs from a count of snapshots.</summary>
    private void IndexSnapshot(string database, DateTime at)
    {
        for (var indexId = 1; indexId <= 2; indexId++)
        {
            Execute(
                @"INSERT INTO index_object_stats
                    (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id)
                  VALUES ($1, $2, $3, 'S', $4, 7, 'dbo', 1, 'T', $5)",
                _nextId--, at, ServerId, database, indexId);
        }
    }

    private void StatementRow(DateTime at) =>
        Execute(
            @"INSERT INTO query_store_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, execution_count)
              VALUES ($1, $2, $3, 'S', 'Sales', 1, 1, 'Regular', 1)",
            _nextId--, at, ServerId);

    private async Task<(DateTime? First, DateTime? Last, long Count)> BoundsAsync(string database, DateTime start)
    {
        using var held = _store!.AcquireReadLock();
        using var connection = _store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = LocalDataService.ObjectUsageBoundsSql;
        command.Parameters.Add(new DuckDBParameter { Value = ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = database });
        command.Parameters.Add(new DuckDBParameter { Value = start });
        using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        Assert.True(await reader.ReadAsync(TestContext.Current.CancellationToken));
        return (reader.IsDBNull(0) ? null : reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1),
            Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task TheBounds_AreTheBaselineTheNewestSnapshotAndTheSnapshotsBetween_OverHotAndArchivedRows()
    {
        await InitAsync();
        foreach (var days in new[] { 20, 12, 10, 5, 3, 1 })
        {
            IndexSnapshot("Sales", DaysAgo(days));
        }

        IndexSnapshot("NoBaseline", DaysAgo(6));
        IndexSnapshot("NoBaseline", DaysAgo(2));
        IndexSnapshot("Single", DaysAgo(2));
        await ArchiveAsync();
        Assert.Equal(10L, HotRows("v_index_object_stats") - HotRows("index_object_stats"));
        var start = DaysAgo(7);

        /* The baseline is 10 days ago: 12 is older than it, 20 is past its reach. */
        Assert.Equal((DaysAgo(10), DaysAgo(1), 4L), await BoundsAsync("Sales", start));
        Assert.Equal((DaysAgo(6), DaysAgo(2), 2L), await BoundsAsync("NoBaseline", start));
        Assert.Equal((DaysAgo(2), DaysAgo(2), 1L), await BoundsAsync("Single", start));
        Assert.Equal((null, null, 0L), await BoundsAsync("Absent", start));
    }

    private async Task<LocalDataService> ArchivedStatementsAsync()
    {
        await InitAsync();
        StatementRow(DaysAgo(10));
        StatementRow(DaysAgo(8));
        await ArchiveAsync();
        Assert.Equal(0L, HotRows("query_store_stats"));
        return new LocalDataService(_store!);
    }

    private Task<DateTime> ThroughAsync(LocalDataService service) => service.ReadObjectUsageCollectedThroughAsync(ServerId, _today.AddDays(-30), null);

    [Fact]
    public async Task TheNewestStamp_WithAnEmptyHotTable_IsTheArchives()
    {
        var service = await ArchivedStatementsAsync();

        Assert.Equal(DaysAgo(8), await ThroughAsync(service));
    }

    [Fact]
    public async Task TheNewestStamp_IsTheArchives_WhenTheHotTableHoldsOnlyAnOlderSlice()
    {
        var service = await ArchivedStatementsAsync();
        StatementRow(DaysAgo(9));

        Assert.Equal(DaysAgo(8), await ThroughAsync(service));
    }

    [Fact]
    public async Task TheNewestStamp_FollowsARowThatLandsAfterAnEarlierRead()
    {
        var service = await ArchivedStatementsAsync();
        Assert.Equal(DaysAgo(8), await ThroughAsync(service));
        StatementRow(DaysAgo(2));

        Assert.Equal(DaysAgo(2), await ThroughAsync(service));
    }

    [Fact]
    public async Task TheNewestStamp_FollowsAnArchivePassAfterAnEarlierRead()
    {
        var service = await ArchivedStatementsAsync();
        Assert.Equal(DaysAgo(8), await ThroughAsync(service));
        StatementRow(DaysAgo(6));
        await ArchiveAsync();
        Assert.Equal(0L, HotRows("query_store_stats"));

        Assert.Equal(DaysAgo(6), await ThroughAsync(service));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheNewestStamp_LeavesOutARunStillWriting(bool aFinishedRowIsHot)
    {
        var service = await ArchivedStatementsAsync();
        if (aFinishedRowIsHot)
        {
            StatementRow(DaysAgo(2));
        }

        using var run = _store!.QueryStoreRuns.Enter(ServerId, DaysAgo(1));
        StatementRow(DaysAgo(1));

        Assert.Equal(DaysAgo(aFinishedRowIsHot ? 2 : 8), await ThroughAsync(service));
    }

    [Fact]
    public void RawDaysWithNoSummedDayBetween_ShareOneRange()
    {
        var days = Enumerable.Range(1, 6)
            .Select(d => (Day: _today.AddDays(d - 10), MinCt: _today.AddDays(d - 10).AddHours(1), MaxCt: _today.AddDays(d - 10).AddHours(20), Summed: d == 4))
            .ToList();

        var plan = ObjectUsageDaySums.BuildPlan(days);

        Assert.Equal(
            new[] { (days[0].MinCt, days[2].MaxCt), (days[4].MinCt, days[5].MaxCt) },
            plan.RawRanges.ToArray());
        Assert.Equal(new[] { DateOnly.FromDateTime(days[3].Day) }, plan.SummedDays.ToArray());
    }
}
