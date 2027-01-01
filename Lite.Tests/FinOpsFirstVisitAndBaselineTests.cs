/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The FinOps tab loads once at start-up, before the first collection has run. A store that was closed for days (or a server enrolled
/// a minute ago) then showed "No Data", empty grids and "N idle database(s)" from that empty window until the server was reselected.
/// Showing the tab now re-runs the same whole per-server load a reselect runs, unless the last one began under 30 seconds ago; the
/// FIRST show after start-up always reloads, and a visible tab reloads when a collection for its server finishes (at most once a minute).
/// The rule is a pure function.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class FinOpsShowReloadPolicyTests
{
    private static readonly DateTime Now = new(2026, 10, 7, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void NoLoadYet_Reloads() => Assert.True(FinOpsShowReloadPolicy.ShouldReloadOnShow(null, Now));

    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    [InlineData(29)]
    public void TheFirstShowAfterStartUp_ReloadsWhateverTheAgeOfTheStartUpLoad(int secondsAgo)
    {
        // Open Lite and go straight to FinOps: the start-up load began seconds ago, before the first collection.
        Assert.True(FinOpsShowReloadPolicy.ShouldReloadOnShow(Now.AddSeconds(-secondsAgo), Now, firstShowSinceStart: true));
        Assert.False(FinOpsShowReloadPolicy.ShouldReloadOnShow(Now.AddSeconds(-secondsAgo), Now, firstShowSinceStart: false));
    }

    [Theory]
    [InlineData(120, 130, false)] // the collection finished before the last load began
    [InlineData(30, 10, false)]    // finished after the last load, but the load is 30 s old: debounced
    [InlineData(70, 10, true)]     // finished after the last load, and the load is over a minute old
    [InlineData(70, 80, false)]    // the last load began after the collection finished
    public void ACollectionFinishingWhileTheTabIsVisible_ReloadsOnceTheLastLoadIsAMinuteOld(int loadSecondsAgo, int collectionSecondsAgo, bool reload)
    {
        Assert.Equal(reload, FinOpsShowReloadPolicy.ShouldReloadAfterCollection(Now.AddSeconds(-loadSecondsAgo), Now.AddSeconds(-collectionSecondsAgo), Now));
    }

    [Fact]
    public void ACollectionBeforeAnyLoad_Reloads() => Assert.True(FinOpsShowReloadPolicy.ShouldReloadAfterCollection(null, Now, Now));

    /// <summary>
    /// #9233: window start selects the first server on a tab nobody has opened. That selection must not run the fifteen store reads
    /// (High Impact the heaviest) against a store the first collection has not written to. The tab's first show runs the whole load
    /// whatever the age of any earlier one, so nothing is lost by waiting for it.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void ASelectionChange_LoadsOnlyWhileTheTabIsShown(bool tabVisible, bool loads)
    {
        Assert.Equal(loads, FinOpsShowReloadPolicy.ShouldLoadOnSelectionChange(tabVisible));
        Assert.True(FinOpsShowReloadPolicy.ShouldReloadOnShow(null, Now, firstShowSinceStart: true));
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(5, false)]
    [InlineData(29, false)]
    [InlineData(30, true)]
    [InlineData(8 * 60, true)]          // the start-up load, eight minutes into a first collection
    [InlineData(9 * 24 * 3600, true)]
    public void ReloadsOnlyWhenTheLastWholeLoadIsAtLeastHalfAMinuteOld(int secondsAgo, bool reload)
    {
        Assert.Equal(reload, FinOpsShowReloadPolicy.ShouldReloadOnShow(Now.AddSeconds(-secondsAgo), Now));
    }
}

/// <summary>
/// #5639: switching servers empties the per-server grids before anything is reloaded, so no grid shows the previous server's rows
/// under the new selection. The tab is built and never shown, so the switch loads nothing and what is left is what the switch did.
/// </summary>
[Collection("application-theme")]
[InMemoryCredentials]
public sealed class FinOpsServerSwitchTests
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    /* The server inventory is fleet-wide. */
    private static readonly string[] NotPerServer = { "_serverInventoryFilterMgr" };

    private static ServerConnection Server(string name) =>
        new() { Id = Guid.NewGuid().ToString(), ServerName = name, DisplayName = name, IsEnabled = true };

    [Fact]
    public void SwitchingServers_EmptiesEveryPerServerGrid() => StaTestThread.Run(() =>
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
            var tab = new FinOpsTab();
            var selector = (ComboBox)tab.FindName("ServerSelector");
            var populating = typeof(FinOpsTab).GetField("_populatingServers", Private)!;
            var servers = new[] { Server("first"), Server("second") };
            populating.SetValue(tab, true);   // the first pick is not a switch
            selector.ItemsSource = servers;
            selector.SelectedItem = servers[0];
            populating.SetValue(tab, false);

            var grids = new List<(string Manager, DataGrid Grid)>();
            foreach (var field in typeof(FinOpsTab).GetFields(Private).Where(f => f.FieldType.IsGenericType
                && f.FieldType.GetGenericTypeDefinition() == typeof(DataGridFilterManager<>) && !NotPerServer.Contains(f.Name)))
            {
                var manager = field.GetValue(tab)!;
                var row = field.FieldType.GetGenericArguments()[0];
                var rows = (IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(row))!;
                rows.Add(Activator.CreateInstance(row));
                field.FieldType.GetMethod("UpdateData")!.Invoke(manager, new object[] { rows });
                grids.Add((field.Name, (DataGrid)field.FieldType.GetField("_dataGrid", Private)!.GetValue(manager)!));
            }

            Assert.True(grids.Count >= 12, "the per-server grid managers were found");
            Assert.All(grids, g => Assert.Single(g.Grid.ItemsSource.Cast<object>()));

            selector.SelectedItem = servers[1];

            Assert.Empty(grids.Where(g => g.Grid.ItemsSource.Cast<object>().Any()).Select(g => g.Manager));
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });
}

/// <summary>
/// The Utilization card's health badge. A window with no CPU sample has no score: memory and storage alone can read a perfect 100
/// beside a "No Data" status, so the badge shows a dash on a gray badge, and a tooltip says why.
/// </summary>
public sealed class FinOpsHealthBadgeNoCpuTests
{
    private static UtilizationEfficiencyRow Row(string provisioningStatus) => new()
    {
        ProvisioningStatus = provisioningStatus,
        P95CpuPct = 0m,
        PhysicalMemoryMb = 1000,
        BufferPoolMb = 600,   // 60% of RAM: a memory score of 100
        FreeSpacePct = 100m   // a storage score of 100
    };

    [Fact]
    public void NoCpuSample_ShowsADash_NotAHundred()
    {
        var row = Row("");
        row.HealthScore = row.ComputeHealthScore();

        Assert.False(row.HasCpuSample);
        Assert.Equal(100, row.HealthScore);                    // the partial score the old badge printed
        Assert.Equal("Health: -", row.HealthScoreText);
        Assert.Equal(FinOpsHealthCalculator.NoScoreColor, row.HealthScoreColor);
    }

    [Fact]
    public void WithACpuSample_ShowsTheScore_InItsOwnColor()
    {
        var row = Row("RIGHT_SIZED");
        row.HealthScore = row.ComputeHealthScore();

        Assert.True(row.HasCpuSample);
        Assert.Equal($"Health: {row.HealthScore}", row.HealthScoreText);
        Assert.Equal(FinOpsHealthCalculator.ScoreColor(row.HealthScore), row.HealthScoreColor);
        Assert.NotEqual(FinOpsHealthCalculator.NoScoreColor, row.HealthScoreColor);
    }
}

/// <summary>
/// Storage Growth's "7d ago" and "30d ago" baselines are the snapshot NEAREST each mark, and only within one day of it. The old read
/// took the newest snapshot at or before the mark however far before, so a database with a 20-day-old sample called it "7d ago".
/// With no snapshot near the mark the size is null (n/a, tooltip "No sample from N days before the newest") and Growth % uses only a real baseline.
/// </summary>
public sealed class FinOpsStorageGrowthBaselineTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 4977;

    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public FinOpsStorageGrowthBaselineTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    private static readonly DateTime Collected = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerMinute * TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);

    private async Task SeedAsync(string database, double total, double daysAgo)
    {
        using var readLock = _duckDb.AcquireReadLock();
        _seedConn ??= _duckDb.CreateConnection();
        if (_seedConn.State != System.Data.ConnectionState.Open) await _seedConn.OpenAsync();
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc,
     file_name, physical_name, total_size_mb, used_size_mb)
VALUES ($1, $2, $3, 'GrowthSrv', $4, 7, 1, 'ROWS', $5, $6, $7, NULL)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = Collected.AddDays(-daysAgo) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        cmd.Parameters.Add(new DuckDBParameter { Value = database + "_data" });
        cmd.Parameters.Add(new DuckDBParameter { Value = @"C:\" + database + "_data" });
        cmd.Parameters.Add(new DuckDBParameter { Value = total });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<StorageGrowthRow> ReadAsync(string database) =>
        Assert.Single(await new LocalDataService(_duckDb).GetStorageGrowthAsync(ServerId), r => r.DatabaseName == database);

    [Fact]
    public async Task OldestSampleIs20DaysBack_NeitherBaselineIsFound_AndGrowthPercentIsNull()
    {
        // Old shape: the 20-day-old sample was the newest one at or before the 7-day mark, so it was shown as "Size 7d Ago".
        await SeedAsync("grow", 1000, 20);
        await SeedAsync("grow", 1200, 0);

        var row = await ReadAsync("grow");

        Assert.Equal(1200m, row.CurrentSizeMb);
        Assert.Null(row.Size7dAgoMb);
        Assert.Null(row.Size30dAgoMb);
        Assert.Null(row.Growth7dMb);
        Assert.Null(row.Growth30dMb);
        Assert.Null(row.GrowthPct30d);
        Assert.Equal("No sample from 7 days before the newest", row.Size7dAgoNote);
        Assert.Equal("No sample from 30 days before the newest", row.Size30dAgoNote);
    }

    [Fact]
    public async Task ASampleWithinADayOfEachMark_IsTheBaseline_AndTheNearestOneWins()
    {
        // 7d mark: 7.2 days back is nearer than 6.5 days back. 30d mark: 29.5 days back is within a day; 31.5 days back is not.
        await SeedAsync("grow", 100, 31.5);
        await SeedAsync("grow", 400, 29.5);
        await SeedAsync("grow", 700, 7.2);
        await SeedAsync("grow", 800, 6.5);
        await SeedAsync("grow", 1000, 0);

        var row = await ReadAsync("grow");

        Assert.Equal(700m, row.Size7dAgoMb);
        Assert.Equal(400m, row.Size30dAgoMb);
        Assert.Equal(300m, row.Growth7dMb);
        Assert.Equal(600m, row.Growth30dMb);
        Assert.Equal(150m, Math.Round(row.GrowthPct30d!.Value, 1));
        Assert.Null(row.Size7dAgoNote);
        Assert.Null(row.Size30dAgoNote);
    }

    /// <summary>#13831: databases of equal growth are listed by current size, largest first.</summary>
    [Fact]
    public async Task DatabasesOfEqualGrowth_AreListedByCurrentSize()
    {
        foreach (var (database, size) in new[] { ("a_small", 10.0), ("b_large", 900.0), ("c_middle", 300.0) })
        {
            await SeedAsync(database, size, 30);
            await SeedAsync(database, size, 0);
        }

        var rows = await new LocalDataService(_duckDb).GetStorageGrowthAsync(ServerId);

        Assert.Equal(["b_large", "c_middle", "a_small"], rows.Select(r => r.DatabaseName).ToArray());
    }

    [Fact]
    public async Task ASampleOver1DayFromTheMark_IsNotABaseline()
    {
        // 8.5 days back is 1.5 days from the 7-day mark: not a baseline. 5.9 days back is 1.1 days from it: not one either.
        await SeedAsync("grow", 500, 8.5);
        await SeedAsync("grow", 900, 5.9);
        await SeedAsync("grow", 1000, 0);

        var row = await ReadAsync("grow");

        Assert.Null(row.Size7dAgoMb);
        Assert.Null(row.Growth7dMb);
    }

    /// <summary>#13890: collection stopped 7.5 or 30.5 days ago and the store holds one hour. An hour is no 7-day or 30-day growth.</summary>
    [Theory]
    [InlineData(7.5)]
    [InlineData(30.5)]
    public async Task AServerThatStoppedNearAMark_HasNoGrowthOrRate_FromAnHourOfHistory(double stoppedDaysAgo)
    {
        await SeedAsync("stopped", 500, stoppedDaysAgo + 1 / 24d);
        await SeedAsync("stopped", 1000, stoppedDaysAgo);

        var row = await ReadAsync("stopped");

        Assert.Equal(1000m, row.CurrentSizeMb);
        Assert.Equal((null, null, null, null), (row.Growth7dMb, row.Growth30dMb, row.DailyGrowthRateMb, row.GrowthPct30d));
        Assert.Equal((null, null), (row.Size7dAgoMb, row.Size30dAgoMb));
    }

    /// <summary>#13890: the marks count back from the newest snapshot, so a server that stopped 60 hours ago keeps its 7-day and 30-day growth.</summary>
    [Fact]
    public async Task AServerThatStopped60HoursAgo_KeepsItsGrowthOverExactly7And30Days()
    {
        for (var age = 0; age <= 40; age++)
            await SeedAsync("stopped", 220 - 3 * age, 2.5 + age);

        var row = await ReadAsync("stopped");

        Assert.Equal((21m, 90m, 3m), (row.Growth7dMb, row.Growth30dMb, row.DailyGrowthRateMb));
        Assert.Equal((199m, 130m), (row.Size7dAgoMb, row.Size30dAgoMb));

        /* #13906: the hourly collection stopped, so the level names its newest snapshot. A collection every two days has not. */
        Assert.Equal(Collected.AddDays(-2.5), row.OldSnapshotUtc);
        var everyTwoDays = new LocalDataService(_duckDb) { CollectorFrequencyMinutes = (_, _) => 2880 };
        Assert.Null(Assert.Single(await everyTwoDays.GetStorageGrowthAsync(ServerId)).OldSnapshotUtc);
        Assert.Equal("1 database. Growth is counted back from the newest snapshot, collected 2026-03-04 05:06.",
            PerformanceMonitor.Common.SizeSnapshotAge.CountLine(1, "2026-03-04 05:06"));
        Assert.Equal("2 databases", PerformanceMonitor.Common.SizeSnapshotAge.CountLine(2, null));
    }

    [Fact]
    public async Task Only7dBaseline_DailyRateUsesIt_AndGrowthPercentStaysNull()
    {
        await SeedAsync("grow", 700, 7);
        await SeedAsync("grow", 1000, 0);

        var row = await ReadAsync("grow");

        Assert.Equal(700m, row.Size7dAgoMb);
        Assert.Null(row.Size30dAgoMb);
        Assert.Null(row.GrowthPct30d);
        Assert.NotNull(row.DailyGrowthRateMb);
        Assert.InRange(row.DailyGrowthRateMb!.Value, 42m, 44m);   // 300 MB over 7 days
    }

    [Fact]
    public async Task ASixDayHistory_GivesARealSevenDayBaseline_AndNothingFor30Days()
    {
        // A store that has run for 6 days: its oldest sample is 6 days back, exactly one day from the 7-day mark, so it is the 7-day
        // baseline (the walk's "Size 7d Ago" equal to current was a database that did not change in those 6 days). 30 days has no sample.
        foreach (var (size, daysAgo) in new[] { (600.0, 6), (700.0, 5), (800.0, 3), (900.0, 1), (1000.0, 0) })
            await SeedAsync("grow", size, daysAgo);

        var row = await ReadAsync("grow");

        Assert.Equal(600m, row.Size7dAgoMb);
        Assert.Equal(400m, row.Growth7dMb);
        Assert.Null(row.Size7dAgoNote);
        Assert.Null(row.Size30dAgoMb);
        Assert.Null(row.Growth30dMb);
        Assert.Null(row.GrowthPct30d);
        Assert.Equal("No sample from 30 days before the newest", row.Size30dAgoNote);
    }

    [Fact]
    public async Task ASixDayHistoryOfAnUnchangedDatabase_ReadsTheSevenDayBaselineAsCurrent_AndGrowthAsZero()
    {
        // The baseline is the sample, not a fallback: an unchanged database reads equal to current because it is.
        foreach (var daysAgo in new[] { 6, 4, 2, 0 })
            await SeedAsync("flat", 500, daysAgo);

        var row = await ReadAsync("flat");

        Assert.Equal(500m, row.Size7dAgoMb);
        Assert.Equal(0m, row.Growth7dMb);
        Assert.Null(row.Size30dAgoMb);
    }
}

/// <summary>
/// The Utilization card for a window with no CPU sample (a stale server, or one whose CPU collector is off). The read returns 0 for
/// the three CPU figures then, and the card used to print 0.00%, 0.00% and 0% and to draw the database sizes chart as if current.
/// The figures show a dash and the chart is hidden. Darling's Viewer has the same tab. The tab test builds a tab that is never
/// shown and loads its Utilization page from a seeded store.
/// </summary>
[Collection("application-theme")]
[InMemoryCredentials]
public sealed class FinOpsUtilizationNoCpuTests : IClassFixture<SharedDuckDbFixture>
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private const int SampledServerId = 4978;
    private const int UnsampledServerId = 4979;

    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public FinOpsUtilizationNoCpuTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private static UtilizationEfficiencyRow Row(string provisioningStatus) => new()
    {
        ProvisioningStatus = provisioningStatus,
        AvgCpuPct = 0m,
        P95CpuPct = 0m,
        MaxCpuPct = 0
    };

    [Fact]
    public void NoCpuSample_ShowsDashesForEveryCpuFigure_NotZeros()
    {
        var row = Row("");

        Assert.False(row.HasCpuSample);
        Assert.Equal("-", row.AvgCpuText);
        Assert.Equal("-", row.P95CpuText);
        Assert.Equal("-", row.MaxCpuText);
    }

    [Fact]
    public void ACpuSample_ShowsTheMeasuredFigures_EvenWhenTheyAreZero()
    {
        var row = Row("OVER_PROVISIONED");
        row.AvgCpuPct = 12.5m;
        row.P95CpuPct = 40m;
        row.MaxCpuPct = 77;

        Assert.Equal($"{12.5m:N1}%", row.AvgCpuText);
        Assert.Equal($"{40m:N1}%", row.P95CpuText);
        Assert.Equal("77.0%", row.MaxCpuText);

        var idle = Row("OVER_PROVISIONED");
        Assert.Equal($"{0m:N1}%", idle.AvgCpuText);
        Assert.Equal("0.0%", idle.MaxCpuText);
    }

    [Theory]
    [InlineData("", false)]
    [InlineData("RIGHT_SIZED", true)]
    [InlineData("NOT_APPLICABLE", true)]
    public void TheSizesChart_IsShownOnlyWhenTheWindowHeldACpuSample(string status, bool shown) =>
        Assert.Equal(shown, Row(status).ShowsDatabaseSizeChart);

    [Fact]
    public void TheTab_ShowsDashesEmptyBarsAndNoSizesChart_ForAServerWithNoCpuSample() => StaTestThread.Run(async () =>
    {
        /* Each server has a memory sample, without which the read returns no row. Only the first has CPU samples. */
        Seed(SampledServerId, 20, 60);
        Seed(UnsampledServerId);

        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            var tab = new FinOpsTab();
            typeof(FinOpsTab).GetField("_dataService", Private)!.SetValue(tab, new LocalDataService(_duckDb));
            var load = typeof(FinOpsTab).GetMethod("LoadUtilizationAsync", Private)!;
            Task Paint(int serverId) => (Task)load.Invoke(tab, new object[] { serverId, System.Threading.CancellationToken.None })!;
            string[] CpuTexts() => new[] { "AvgCpuText", "P95CpuText", "MaxCpuText" }.Select(n => ((TextBlock)tab.FindName(n)).Text).ToArray();
            double[] CpuBars() => new[] { "AvgCpuFilled", "P95CpuFilled", "MaxCpuFilled" }.Select(n => ((ColumnDefinition)tab.FindName(n)).Width.Value).ToArray();
            string Samples() => ((System.Windows.Documents.Run)tab.FindName("CpuSamplesText")).Text;
            Visibility Chart() => ((FrameworkElement)tab.FindName("DbSizeChartGroup")).Visibility;

            /* The sampled server is painted first, so what follows has figures, bars and a chart to clear. */
            await Paint(SampledServerId);

            Assert.Equal("2", Samples());
            Assert.Equal(new[] { $"{40m:N1}%", $"{58m:N1}%", $"{60m:N1}%" }, CpuTexts());
            Assert.Equal(new[] { 40d, 58d, 60d }, CpuBars());
            Assert.Equal(Visibility.Visible, Chart());

            await Paint(UnsampledServerId);

            Assert.Equal("0", Samples());
            Assert.Equal(new[] { "-", "-", "-" }, CpuTexts());
            Assert.Equal(new[] { 0.1, 0.1, 0.1 }, CpuBars());   // 0.1 is the width of an empty bar
            Assert.Equal(Visibility.Collapsed, Chart());
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });

    private void Seed(int serverId, params int[] cpuPercents)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        var at = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-10), DateTimeKind.Unspecified);

        void Insert(string sql, params object[] values)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            foreach (var value in values)
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            command.ExecuteNonQuery();
        }

        Insert(@"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb,
    available_physical_memory_mb, target_server_memory_mb, total_server_memory_mb, buffer_pool_mb)
VALUES ($1, $2, $3, 'NoCpuSrv', 16000, 8000, 12000, 12000, 8000)", _nextId++, at, serverId);

        for (var i = 0; i < cpuPercents.Length; i++)
        {
            Insert(@"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time,
    sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, 'NoCpuSrv', $2, $4, 0)", _nextId++, at.AddMinutes(i), serverId, cpuPercents[i]);
        }
    }
}
