/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using ScottPlot.WPF;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #5312: the saved per-server database filter narrows the desktop reads the web filter narrows. Per read: the filter
/// returns only the chosen databases, no filter (null or empty) leaves every row, and a parity check against the reader
/// the MCP tool uses for the same seed. The last two tests run the tabs' own loads, unshown, so a tab that stops passing
/// the filter into a read shows another database and fails here.
/// </summary>
[Collection("application-theme")]
[InMemoryCredentials]
public sealed class DesktopDatabaseFilterReadsTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 531200;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private DuckDBConnection? _conn;
    private long _nextId = 5312000;

    public DesktopDatabaseFilterReadsTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _service = new LocalDataService(_duckDb);
    }

    public void Dispose() => _conn?.Dispose();

    private async Task ExecAsync(string sql, params object[] values)
    {
        if (_conn is null)
        {
            _conn = _duckDb.CreateConnection();
            await _conn.OpenAsync();
        }
        using var cmd = _conn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = v });
        }
        await cmd.ExecuteNonQueryAsync();
    }

    // One clock read per test instance (cut to the minute). Reading the clock on every call split rows
    // seeded together across two minutes whenever a minute boundary passed mid-seed.
    private readonly DateTime _minuteAnchor = MinuteOf(DateTime.UtcNow);

    private static DateTime MinuteOf(DateTime now) =>
        new(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);

    private DateTime Minute(int minutesAgo) => _minuteAnchor.AddMinutes(-minutesAgo);

    private static readonly string[] OnlyA = { "DbA" };
    private static readonly string[] AAndB = { "DbA", "DbB" };

    /* ───────────────────────── File I/O trends ───────────────────────── */

    private Task SeedFileIoAsync(string db, string file, int minutesAgo, long reads, long writes) =>
        ExecAsync(@"INSERT INTO file_io_stats
            (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
             delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms,
             sample_interval_seconds)
            VALUES ($1, $2, $3, 'Srv', $4, $5, 'ROWS', '', 100, $6, $7, $8, $9, $10, $11, 60)",
            _nextId++, Minute(minutesAgo), ServerId, db, file, reads, writes, reads * 8192, writes * 8192, reads * 2, writes * 3);

    /// <summary>DbA has one quiet file; DbC has ELEVEN louder ones, so the unfiltered top ten leaves DbA out.</summary>
    private async Task SeedBusyServerAsync()
    {
        foreach (var minutes in new[] { 20, 10 })
        {
            await SeedFileIoAsync("DbA", "a.mdf", minutes, 5, 5);
            await SeedFileIoAsync("DbB", "b.mdf", minutes, 6, 6);
            for (int i = 0; i < 11; i++)
            {
                await SeedFileIoAsync("DbC", $"c{i}.mdf", minutes, 1000 + i, 1000 + i);
            }
        }
    }

    [Fact]
    public async Task FileIoLatencyTrend_FilterRanksAndReturnsOnlyTheChosenDatabases()
    {
        await SeedBusyServerAsync();

        var unfiltered = await _service.GetFileIoLatencyTrendAsync(ServerId, 1);
        Assert.DoesNotContain(unfiltered, p => p.DatabaseName == "DbA");
        Assert.Equal(10, unfiltered.Select(p => p.FileName).Distinct().Count());

        var filtered = await _service.GetFileIoLatencyTrendAsync(ServerId, 1, databaseNames: OnlyA);
        Assert.NotEmpty(filtered);
        Assert.All(filtered, p => Assert.Equal("DbA", p.DatabaseName));

        var two = await _service.GetFileIoLatencyTrendAsync(ServerId, 1, databaseNames: AAndB);
        Assert.Equal(new[] { "DbA", "DbB" }, two.Select(p => p.DatabaseName).Distinct().OrderBy(n => n).ToArray());
    }

    [Fact]
    public async Task FileIoLatencyTrend_NoFilterIsTheUnfilteredRead()
    {
        await SeedBusyServerAsync();

        var none = await _service.GetFileIoLatencyTrendAsync(ServerId, 1, databaseNames: null);
        var empty = await _service.GetFileIoLatencyTrendAsync(ServerId, 1, databaseNames: new List<string>());
        var plain = await _service.GetFileIoLatencyTrendAsync(ServerId, 1);

        Assert.Equal(plain.Count, none.Count);
        Assert.Equal(plain.Count, empty.Count);

        /* The empty clause is the statement as it read before #5312: the ranking CTE below is a literal copy of the unfiltered text, so this
           fails if the empty clause ever leaves residue in the ranking. (FileIoLatencyTrendSql is defined as SqlFor(""), so comparing
           the two proves nothing.) The ranking head moved from one reads + writes ranking to a reads ranking and a writes ranking
           (release walk V9), so the literal is the new head; the empty-clause check is unchanged. */
        const string oldTopFiles = @"
WITH file_totals AS (
    SELECT
        database_name,
        file_name,
        COALESCE(SUM(delta_reads), 0) AS total_reads,
        COALESCE(SUM(delta_writes), 0) AS total_writes
    FROM v_file_io_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   (delta_reads > 0 OR delta_writes > 0)
    GROUP BY database_name, file_name
),";
        Assert.StartsWith(oldTopFiles.Replace("\r\n", "\n"), LocalDataService.FileIoLatencyTrendSql.Replace("\r\n", "\n"), StringComparison.Ordinal);
        Assert.NotEqual(LocalDataService.FileIoLatencyTrendSql, LocalDataService.FileIoLatencyTrendSqlFor(" AND database_name IN ($5)"));
    }

    [Fact]
    public async Task FileIoThroughputTrend_FilterRanksAndReturnsOnlyTheChosenDatabases()
    {
        await SeedBusyServerAsync();

        var unfiltered = await _service.GetFileIoThroughputTrendAsync(ServerId, 1);
        Assert.DoesNotContain(unfiltered, p => p.FileLabel.StartsWith("DbA.", StringComparison.Ordinal));

        var filtered = await _service.GetFileIoThroughputTrendAsync(ServerId, 1, databaseNames: OnlyA);
        Assert.NotEmpty(filtered);
        Assert.All(filtered, p => Assert.StartsWith("DbA.", p.FileLabel, StringComparison.Ordinal));

        var empty = await _service.GetFileIoThroughputTrendAsync(ServerId, 1, databaseNames: new List<string>());
        Assert.Equal(unfiltered.Count, empty.Count);
    }

    /// <summary>The desktop filter and the MCP trend's one-database scope (the same reader's ranking) name the same files.</summary>
    [Fact]
    public async Task FileIoLatencyTrend_FilterMatchesTheMcpScopeForTheSameSeed()
    {
        await SeedBusyServerAsync();

        var desktop = await _service.GetFileIoLatencyTrendAsync(ServerId, 1, databaseNames: new[] { "DbC" });
        var series = await _service.GetFileIoSeriesAsync(ServerId, 1, DateTime.UtcNow, "DbC");

        Assert.All(series, s => Assert.Equal("DbC", s.DatabaseName));
        /* The chart keeps its own top ten by activity; the MCP ranking lists every active file of the database. */
        var scopedFiles = series.Where(s => s.FileName != null).Select(s => s.FileName!).ToHashSet();
        Assert.Equal(11, scopedFiles.Count);
        Assert.Equal(10, desktop.Select(p => p.FileName).Distinct().Count());
        Assert.All(desktop, p => Assert.Contains(p.FileName, scopedFiles));
    }

    /* ───────────────────────── Database sizes ───────────────────────── */

    private Task SeedSizeAsync(string db, int minutesAgo, decimal totalMb) =>
        ExecAsync(@"INSERT INTO database_size_stats
            (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc,
             file_name, physical_name, total_size_mb, used_size_mb)
            VALUES ($1, $2, $3, 'Srv', $4, 5, 1, 'ROWS', $5, '', $6, 10)",
            _nextId++, Minute(minutesAgo), ServerId, db, db + ".mdf", totalMb);

    [Fact]
    public async Task DatabaseSizes_FilterReturnsOnlyTheChosenDatabases_AndKeepsTheServersNewestSnapshot()
    {
        /* An older snapshot holds DbC; the newest holds DbA and DbB only. The filter must not pick an older snapshot. */
        await SeedSizeAsync("DbC", 60, 999);
        await SeedSizeAsync("DbA", 5, 100);
        await SeedSizeAsync("DbB", 5, 200);

        var all = await _service.GetDatabaseSizeLatestAsync(ServerId);
        Assert.Equal(new[] { "DbA", "DbB" }, all.Select(r => r.DatabaseName).ToArray());

        var filtered = await _service.GetDatabaseSizeLatestAsync(ServerId, OnlyA);
        Assert.Equal(new[] { "DbA" }, filtered.Select(r => r.DatabaseName).ToArray());

        var notInSnapshot = await _service.GetDatabaseSizeLatestAsync(ServerId, new[] { "DbC" });
        Assert.Empty(notInSnapshot);

        var empty = await _service.GetDatabaseSizeLatestAsync(ServerId, new List<string>());
        Assert.Equal(all.Count, empty.Count);
    }

    [Fact]
    public async Task DatabaseSizes_CostShare_IsOfTheWholeServer_NotOfTheFilteredRows()
    {
        /* #7174: DbA is 100 of the server's 300 MB. One database picked must cost a third of the budget, not all of it. */
        await SeedSizeAsync("DbA", 5, 100);
        await SeedSizeAsync("DbB", 5, 200);

        var picked = await _service.GetDatabaseSizeLatestWithCostShareAsync(ServerId, OnlyA, 300m);
        var a = Assert.Single(picked);
        Assert.Equal(100m, Math.Round((decimal)a.MonthlyCostShare!, 6));

        var all = await _service.GetDatabaseSizeLatestWithCostShareAsync(ServerId, null, 300m);
        Assert.Equal(new[] { 100m, 200m }, all.Select(r => Math.Round((decimal)r.MonthlyCostShare!, 6)).ToArray());

        var noCost = await _service.GetDatabaseSizeLatestWithCostShareAsync(ServerId, OnlyA, 0m);
        Assert.Equal((decimal?)null, Assert.Single(noCost).MonthlyCostShare);
    }

    [Fact]
    public async Task DatabaseSizes_CostShare_UsesOneSnapshot_WhenANewCollectionLandsBetweenTheReads()
    {
        /* #7174: the rows and the server total must come from the same snapshot. A newer snapshot (DbA grown to 900 MB) lands after the
           filtered rows are read and before the total is: DbA's share stays 100 of 300, not 100 of 900. */
        await SeedSizeAsync("DbA", 5, 100);
        await SeedSizeAsync("DbB", 5, 200);

        var picked = await _service.GetDatabaseSizeLatestWithCostShareAsync(
            ServerId, OnlyA, 300m, betweenReads: () => SeedSizeAsync("DbA", 1, 900));

        var a = Assert.Single(picked);
        Assert.Equal(100m, a.TotalSizeMb);
        Assert.Equal(100m, Math.Round((decimal)a.MonthlyCostShare!, 6));
    }

    [Fact]
    public async Task DatabaseSizeSummary_FilterTakesTheTopAmongTheChosenDatabases()
    {
        await SeedSizeAsync("DbA", 5, 100);
        await SeedSizeAsync("DbB", 5, 200);
        await SeedSizeAsync("DbC", 5, 300);

        var all = await _service.GetDatabaseSizeSummaryAsync(ServerId, 1);
        Assert.Equal(new[] { "DbC" }, all.Select(r => r.DatabaseName).ToArray());

        var filtered = await _service.GetDatabaseSizeSummaryAsync(ServerId, 1, OnlyA.Concat(new[] { "DbB" }).ToArray());
        Assert.Equal(new[] { "DbB" }, filtered.Select(r => r.DatabaseName).ToArray());

        var none = await _service.GetDatabaseSizeSummaryAsync(ServerId, 10, new List<string>());
        Assert.Equal(3, none.Count);
    }

    /* ───────────────────────── Storage Growth ───────────────────────── */

    [Fact]
    public async Task StorageGrowth_FilterReturnsOnlyTheChosenDatabases_ByExactName()
    {
        await SeedSizeAsync("DbA", 5, 100);
        await SeedSizeAsync("DbB", 5, 200);
        await SeedSizeAsync("DbC", 5, 300);

        var all = await _service.GetStorageGrowthAsync(ServerId);
        Assert.Equal(new[] { "DbA", "DbB", "DbC" }, all.Select(r => r.DatabaseName).Order(StringComparer.Ordinal).ToArray());

        Assert.Equal(new[] { "DbA", "DbB" }, (await _service.GetStorageGrowthAsync(ServerId, AAndB)).Select(r => r.DatabaseName).Order(StringComparer.Ordinal).ToArray());

        /* No filter: null and an empty list both read everything. */
        Assert.Equal(all.Count, (await _service.GetStorageGrowthAsync(ServerId, null)).Count);
        Assert.Equal(all.Count, (await _service.GetStorageGrowthAsync(ServerId, new List<string>())).Count);

        /* A name that differs only in case matches nothing. (Lite's size tables are NOT NULL on database_name, so no NULL row can exist here.) */
        Assert.Empty(await _service.GetStorageGrowthAsync(ServerId, new[] { "dba" }));
    }

    /* ───────────────────────── Persistent version store ───────────────────────── */

    private Task SeedPvsAsync(string db, int minutesAgo, double? pvsMb) =>
        ExecAsync(@"INSERT INTO pvs_stats
            (collection_id, collection_time, server_id, server_name, database_name, database_id,
             is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
            VALUES ($1, $2, $3, 'Srv', $4, 5, true, $5, 1000)",
            _nextId++, Minute(minutesAgo), ServerId, db, (object?)pvsMb ?? DBNull.Value);

    [Fact]
    public async Task PvsStats_FilterReturnsOnlyTheChosenDatabases()
    {
        await SeedPvsAsync("DbA", 5, 10);
        await SeedPvsAsync("DbB", 5, 20);
        await SeedPvsAsync("DbC", 5, 30);

        var all = await _service.GetPvsStatsLatestAsync(ServerId);
        Assert.Equal(new[] { "DbC", "DbB", "DbA" }, all.Select(r => r.DatabaseName).ToArray());

        var filtered = await _service.GetPvsStatsLatestAsync(ServerId, AAndB);
        Assert.Equal(new[] { "DbB", "DbA" }, filtered.Select(r => r.DatabaseName).ToArray());

        var empty = await _service.GetPvsStatsLatestAsync(ServerId, new List<string>());
        Assert.Equal(3, empty.Count);
    }

    [Fact]
    public async Task PvsTrend_FilterRanksTheTopFiveAmongTheChosenDatabases()
    {
        /* Six databases larger than DbA, so the unfiltered top five leaves DbA out. */
        foreach (var minutes in new[] { 30, 5 })
        {
            await SeedPvsAsync("DbA", minutes, 1);
            for (int i = 0; i < 6; i++)
            {
                await SeedPvsAsync($"Big{i}", minutes, 100 + i);
            }
        }

        var since = DateTime.UtcNow.AddHours(-2);
        var all = await _service.GetPvsTrendAsync(ServerId, since);
        Assert.DoesNotContain(all, p => p.DatabaseName == "DbA");

        var filtered = await _service.GetPvsTrendAsync(ServerId, since, OnlyA);
        Assert.NotEmpty(filtered);
        Assert.All(filtered, p => Assert.Equal("DbA", p.DatabaseName));

        var empty = await _service.GetPvsTrendAsync(ServerId, since, new List<string>());
        Assert.Equal(all.Count, empty.Count);
    }

    /// <summary>
    /// #3653: a collection that could not read the version store has no size. The read carries it as null, so the chart leaves
    /// it out and the tool says it was not measured, where 0 MB would draw a cliff into a series that has none.
    /// </summary>
    [Fact]
    public async Task PvsTrend_CarriesAnUnmeasuredCollectionAsNull_NotZero()
    {
        await SeedPvsAsync("DbA", 30, 10);
        await SeedPvsAsync("DbA", 5, null);

        var trend = await _service.GetPvsTrendAsync(ServerId, DateTime.UtcNow.AddHours(-2));

        Assert.Equal(new double?[] { 10, null }, trend.Select(p => p.PvsSizeMb).ToArray());
    }

    /* ───────────────────────── Object locking ───────────────────────── */

    private Task SeedLockingAsync(string db, string table, int minutesAgo, long rowLockWaitMs) =>
        ExecAsync(@"INSERT INTO index_object_stats
            (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name, database_id,
             schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows,
             user_seeks, user_scans, user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count)
            VALUES ($1, $2, $3, 'Srv', $4, $5, 7, 'dbo', 100, $6, 1, 'IX', 'NONCLUSTERED', 1, 1, 10, 0, 0, 0, 0, $7, 0)",
            _nextId++, Minute(minutesAgo), ServerId, Minute(600), db, table, rowLockWaitMs);

    private async Task SeedThreeLockingDatabasesAsync()
    {
        await SeedLockingAsync("DbA", "ta", 5, 100);
        await SeedLockingAsync("DbB", "tb", 5, 200);
        await SeedLockingAsync("DbC", "tc", 5, 300);
    }

    [Fact]
    public async Task IndexLocking_FilterAndBoxBothApply()
    {
        await SeedThreeLockingDatabasesAsync();

        var all = await _service.GetIndexLockingAsync(ServerId);
        Assert.Equal(3, all.Count);

        var filtered = await _service.GetIndexLockingAsync(ServerId, 200, null, AAndB);
        Assert.Equal(new[] { "DbB", "DbA" }, filtered.Select(r => r.DatabaseName).ToArray());

        var boxInsideFilter = await _service.GetIndexLockingAsync(ServerId, 200, "DbB", AAndB);
        Assert.Equal(new[] { "DbB" }, boxInsideFilter.Select(r => r.DatabaseName).ToArray());

        var boxOutsideFilter = await _service.GetIndexLockingAsync(ServerId, 200, "DbC", AAndB);
        Assert.Empty(boxOutsideFilter);

        var empty = await _service.GetIndexLockingAsync(ServerId, 200, null, new List<string>());
        Assert.Equal(3, empty.Count);
    }

    /// <summary>The desktop filter [DbA] answers the rows the MCP get_object_locking reader gives for database_name DbA.</summary>
    [Fact]
    public async Task IndexLocking_FilterMatchesTheMcpReaderForTheSameSeed()
    {
        await SeedThreeLockingDatabasesAsync();

        var desktop = await _service.GetIndexLockingAsync(ServerId, 200, null, OnlyA);
        var mcp = await _service.GetIndexLockingAsync(ServerId, 200, "DbA");

        Assert.Equal(
            mcp.Select(r => (r.DatabaseName, r.TableName, r.RowLockWaitInMs)).ToArray(),
            desktop.Select(r => (r.DatabaseName, r.TableName, r.RowLockWaitInMs)).ToArray());
    }

    [Fact]
    public async Task IndexLockingDatabases_ListsOnlyDatabasesInsideTheFilter()
    {
        await SeedThreeLockingDatabasesAsync();

        Assert.Equal(new[] { "DbA", "DbB", "DbC" }, await _service.GetIndexLockingDatabasesAsync(ServerId));
        Assert.Equal(new[] { "DbA", "DbB" }, await _service.GetIndexLockingDatabasesAsync(ServerId, AAndB));
        Assert.Equal(3, (await _service.GetIndexLockingDatabasesAsync(ServerId, new List<string>())).Count);
    }

    [Fact]
    public async Task OptimizedLockingNote_FilterNarrowsTheFlagsRead()
    {
        foreach (var (db, on) in new[] { ("DbA", false), ("DbB", true) })
        {
            await ExecAsync(@"INSERT INTO database_config
                (config_id, capture_time, server_id, server_name, database_name, is_optimized_locking_on)
                VALUES ($1, $2, $3, 'Srv', $4, $5)",
                _nextId++, Minute(5), ServerId, db, on);
        }

        Assert.NotNull(await _service.GetOptimizedLockingNoteAsync(ServerId));
        Assert.Null(await _service.GetOptimizedLockingNoteAsync(ServerId, null, OnlyA));
        Assert.NotNull(await _service.GetOptimizedLockingNoteAsync(ServerId, null, new[] { "DbB" }));
        Assert.NotNull(await _service.GetOptimizedLockingNoteAsync(ServerId, null, new List<string>()));
    }

    /* ───────────────────────── The tabs: each read takes the server's saved filter ───────────────────────── */

    private static ServerConnection TabServer(params string[] filter) => new()
    {
        Id = Guid.NewGuid().ToString(), ServerName = "filter-tab-test", DisplayName = "filter-tab-test", IsEnabled = true,
        ViewFilterDatabases = filter.ToList(),
    };

    /* DbA's one data file is full and DbB's is nearly empty, so the server's free-space score differs from DbA's own. */
    private async Task<int> SeedForTheTabsAsync()
    {
        foreach (var (db, used, on) in new[] { ("DbA", 100m, false), ("DbB", 10m, true) })
        {
            await SeedFileIoAsync(db, db + ".mdf", 20, 5, 5);
            await SeedFileIoAsync(db, db + ".mdf", 10, 5, 5);
            await ExecAsync(@"INSERT INTO database_size_stats
                (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc,
                 file_name, physical_name, total_size_mb, used_size_mb)
                VALUES ($1, $2, $3, 'Srv', $4, 5, 1, 'ROWS', $5, '', 100, $6)",
                _nextId++, Minute(5), ServerId, db, db + ".mdf", used);
            await SeedPvsAsync(db, 5, 10);
            await SeedLockingAsync(db, "t", 5, 100);
            await ExecAsync(@"INSERT INTO database_config
                (config_id, capture_time, server_id, server_name, database_name, is_optimized_locking_on)
                VALUES ($1, $2, $3, 'Srv', $4, $5)",
                _nextId++, Minute(5), ServerId, db, on);
        }

        await ExecAsync(@"INSERT INTO cpu_utilization_stats
            (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
            VALUES ($1, $2, $3, 'Srv', $2, 40, 0)",
            _nextId++, Minute(5), ServerId);
        /* The utilization read returns no row without a memory sample. */
        await ExecAsync(@"INSERT INTO memory_stats
            (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb,
             target_server_memory_mb, total_server_memory_mb, buffer_pool_mb)
            VALUES ($1, $2, $3, 'Srv', 16000, 8000, 12000, 12000, 8000)",
            _nextId++, Minute(5), ServerId);

        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(TabServer()));
        foreach (var table in new[] { "file_io_stats", "database_size_stats", "pvs_stats", "index_object_stats", "database_config", "cpu_utilization_stats", "memory_stats" })
        {
            await ExecAsync($"UPDATE {table} SET server_id = $1 WHERE server_id = $2", serverId, ServerId);
        }

        return serverId;
    }

    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static Task Call(object tab, string method, params object?[] args) =>
        (Task)tab.GetType().GetMethod(method, Private)!.Invoke(tab, args)!;

    private static void Set(object tab, string field, object value) => tab.GetType().GetField(field, Private)!.SetValue(tab, value);

    private static T Named<T>(FrameworkElement tab, string name) => (T)tab.FindName(name);

    private static List<string> Legends(FrameworkElement tab, string chart) =>
        Named<WpfPlot>(tab, chart).Plot.PlottableList.SelectMany(p => p.LegendItems).Select(i => i.LabelText)
            .Where(t => t.StartsWith("Db", StringComparison.Ordinal)).ToList();

    private static void OnTheUiThread(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            await body();
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });

    /// <summary>The server tab's two File I/O trend reads, run by the tab itself (never shown).</summary>
    [Fact]
    public async Task TheServerTabsFileIoCharts_DrawOnlyTheSavedFilterDatabases()
    {
        await SeedForTheTabsAsync();

        OnTheUiThread(async () =>
        {
            var tab = new ServerTab(TabServer("DbA"), _duckDb, new CredentialResolver(new CredentialService(), null));
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                await Call(tab, "RefreshFileIoAsync", 24, null, null);
                foreach (var chart in new[] { "FileIoReadChart", "FileIoWriteChart", "FileIoReadThroughputChart", "FileIoWriteThroughputChart" })
                {
                    var drawn = Legends(tab, chart);
                    Assert.NotEmpty(drawn);
                    Assert.All(drawn, legend => Assert.StartsWith("DbA", legend, StringComparison.Ordinal));
                }
            }
            finally
            {
                tab.StopRefresh();
            }
        });
    }

    /// <summary>
    /// #13967: with a filter saved, the Blocking sub-tabs that chart deadlocks say that it does not limit them. The Blocked Process
    /// Reports and Deadlocks lists, which it does limit, say nothing, and neither does any sub-tab without a filter.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheBlockingSubTabsThatChartDeadlocks_SayThatTheSavedFilterDoesNotLimitThem(bool filtered)
    {
        var serverId = await SeedForTheTabsAsync();
        await ExecAsync(@"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml)
            VALUES ($1, $2, $3, 'Srv', $2, '<deadlock/>')", _nextId++, Minute(5), serverId);

        OnTheUiThread(async () =>
        {
            var tab = new ServerTab(filtered ? TabServer("DbA") : TabServer(), _duckDb, new CredentialResolver(new CredentialService(), null));
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                var line = filtered ? PerformanceMonitor.Common.DeadlockScopeNote.Screen : "";
                foreach (var (index, note, expected) in new[]
                {
                    (0, "BlockingTrendsNoteText", line),
                    (2, "BlockedProcessReportNoteText", ""),
                    (3, "DeadlockNoteText", ""),
                    (4, "BlockingStatsNoteText", line),
                })
                {
                    Named<TabControl>(tab, "BlockingSubTabControl").SelectedIndex = index;
                    await Call(tab, "RefreshBlockingAsync", 24, null, null);
                    var shown = Named<TextBlock>(tab, note);
                    Assert.Equal(expected, shown.Text);
                    Assert.Equal(expected.Length == 0 ? Visibility.Collapsed : Visibility.Visible, shown.Visibility);
                }

                /* The strip above the Deadlocks list counts every database, so its own label says so. */
                Assert.Equal(PerformanceMonitor.Common.DeadlockScopeNote.StripLabel(filtered),
                    ((TextBlock)Named<FrameworkElement>(tab, "DeadlockSlicer").FindName("MetricLabel")).Text);
            }
            finally
            {
                tab.StopRefresh();
            }
        });
    }

    /// <summary>
    /// The FinOps tab's filtered reads, run by the tab itself: sizes, size chart, PVS grid and trend, storage growth and
    /// the three locking reads show DbA alone. The health score's free-space read stays server wide, so the filter does
    /// not move the score.
    /// </summary>
    [Fact]
    public async Task TheFinOpsTabsReads_TakeTheSavedFilter_AndTheHealthScoreStaysServerWide()
    {
        var serverId = await SeedForTheTabsAsync();
        var serversDir = Path.Combine(Path.GetTempPath(), "FilterTab_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(serversDir);
        try
        {
            var serverManager = new ServerManager(serversDir);
            OnTheUiThread(async () =>
            {
                async Task<(FinOpsTab Tab, string Score)> Utilization(ServerConnection server)
                {
                    var tab = new FinOpsTab();
                    Set(tab, "_dataService", _service);
                    Set(tab, "_serverManager", serverManager);
                    Set(tab, "_openTabClock", (Func<int, ServerClock?>)(_ => null));
                    Set(tab, "_populatingServers", true);   // picking the server starts no whole-tab load
                    var selector = Named<ComboBox>(tab, "ServerSelector");
                    selector.ItemsSource = new[] { server };
                    selector.SelectedItem = server;
                    await Call(tab, "LoadUtilizationAsync", serverId, CancellationToken.None);
                    return (tab, Named<TextBlock>(tab, "HealthScoreText").Text);
                }

                var unfiltered = await Utilization(TabServer());
                var (finOps, score) = await Utilization(TabServer("DbA"));
                Assert.StartsWith("Health: ", score, StringComparison.Ordinal);
                Assert.Equal(unfiltered.Score, score);
                Assert.Equal(new[] { "DbA" }, Named<ItemsControl>(finOps, "DbSizeChart").Items.OfType<DatabaseSizeSummaryRow>().Select(r => r.DatabaseName));

                await Call(finOps, "LoadDatabaseSizesAsync", serverId);
                Assert.Equal(new[] { "DbA" }, Named<DataGrid>(finOps, "DatabaseSizesDataGrid").Items.OfType<DatabaseSizeRow>().Select(r => r.DatabaseName));

                await Call(finOps, "LoadPvsStatsAsync", serverId);
                Assert.Equal(new[] { "DbA" }, Named<DataGrid>(finOps, "PvsStatsDataGrid").Items.OfType<PvsStatsRow>().Select(r => r.DatabaseName));
                var trend = Legends(finOps, "PvsTrendChart");
                Assert.NotEmpty(trend);
                Assert.All(trend, legend => Assert.StartsWith("DbA", legend, StringComparison.Ordinal));

                await Call(finOps, "LoadStorageGrowthAsync", serverId);
                Assert.Equal(new[] { "DbA" }, Named<DataGrid>(finOps, "StorageGrowthDataGrid").Items.OfType<StorageGrowthRow>().Select(r => r.DatabaseName));

                await Call(finOps, "LoadIndexLockingAsync", serverId);
                Assert.Equal(new[] { "All databases", "DbA" }, Named<ComboBox>(finOps, "LockingDbSelector").Items.OfType<string>());
                Assert.Equal(new[] { "DbA" }, Named<DataGrid>(finOps, "IndexLockingDataGrid").Items.OfType<IndexLockingRow>().Select(r => r.DatabaseName));
                Assert.Equal("", Named<TextBlock>(finOps, "OptimizedLockingNoteText").Text);   // only DbB has optimized locking
            });
        }
        finally
        {
            try { Directory.Delete(serversDir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    [Fact]
    public void DatabaseFilterOf_IsNullWhenTheServerHasNoSavedFilter()
    {
        Assert.Null(FinOpsTab.DatabaseFilterOf(null));
        Assert.Null(FinOpsTab.DatabaseFilterOf(new ServerConnection()));
        var withFilter = new ServerConnection { ViewFilterDatabases = new List<string> { "DbA" } };
        Assert.Equal(new[] { "DbA" }, FinOpsTab.DatabaseFilterOf(withFilter));
    }
}
