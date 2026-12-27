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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using R = PerformanceMonitor.Darling.Storage.DarlingPgCapacityForecastReader;

namespace Darling.Tests;

/// <summary>#12770: the PostgreSQL capacity forecast over planted days.</summary>
public sealed class PgCapacityForecastTests
{
    private static readonly DateTime AsOf = new(2026, 6, 30, 12, 0, 0, DateTimeKind.Utc);

    private const double Gb = 1024d * 1024 * 1024;

    private static List<(DateTime At, double Value)> Daily(int days, Func<int, double> value, int newestDaysAgo = 0) =>
        Enumerable.Range(0, days).Select(i => (AsOf.AddDays(-(days - 1 - i) - newestDaysAgo), value(i))).ToList();

    private static PgSeriesForecast Project(List<(DateTime At, double Value)> samples, double limit) =>
        PgCapacityForecast.Project("volume", "disk bytes", samples, limit, PgCapacityForecast.DiskWindows, 1, AsOf);

    [Fact]
    public void SteadyGrowth_GivesTheDayTheLineReachesTheLimit_AndAFarLimitReadsMoreThanAYear()
    {
        var samples = Daily(30, i => (100 + i) * Gb);

        var dated = Project(samples, 149 * Gb);
        Assert.Equal(PgCapacityReasons.Dated, dated.Reason);
        Assert.Equal(AsOf.AddDays(20).Date, dated.DateUtc);

        var far = Project(samples, 10_000 * Gb);
        Assert.Equal(PgCapacityReasons.MoreThanAYear, far.Reason);
        Assert.Null(far.DateUtc);
    }

    [Fact]
    public void NoDate_SaysWhy_ForAFall_AShortHistory_AStaleSeries_AndAFlatOne()
    {
        /* 30% down three days ago: only three samples follow the fall. */
        var fallen = Daily(30, i => (i < 27 ? 100 + i : 60 + i) * Gb);
        Assert.Equal(PgCapacityReasons.TooLittleHistory, Project(fallen, 500 * Gb).Reason);
        Assert.Equal(PgCapacityReasons.TooLittleHistory, Project(Daily(10, i => (100 + i) * Gb), 500 * Gb).Reason);
        Assert.Equal(PgCapacityReasons.Stale, Project(Daily(30, i => (100 + i) * Gb, newestDaysAgo: 4), 500 * Gb).Reason);
        Assert.Equal(PgCapacityReasons.NotGrowing, Project(Daily(30, _ => 100 * Gb), 500 * Gb).Reason);
    }

    private static R.Data Data(
        string engine = "postgres",
        IReadOnlyList<R.CloudDay>? cloud = null,
        IReadOnlyList<DarlingPgWraparoundReader.PgWraparoundRow>? wraparound = null,
        IReadOnlyList<R.AgeDay>? ages = null,
        IReadOnlyList<R.ConnectionDay>? connections = null,
        int limitDaysAgo = 0) =>
        new(engine,
            new([], null), new(cloud ?? [], null), new([], null), new(connections ?? [], null), new([new R.ConnectionSettings("203", "3", null, AsOf.AddDays(-limitDaysAgo))], null),
            new(wraparound ?? [], null), new(ages ?? [], null), new([], null));

    /// <summary>One database over 8 days: its age rises a million ids a day and half of that on the as-of day so far, with a freeze <paramref name="freezeDaysAgo"/> days back.</summary>
    private static R.Data Ids(long latestAge, long windowPeak, int? freezeDaysAgo = null)
    {
        var ages = Enumerable.Range(0, 8).Select(ago => new R.AgeDay(
            "app", AsOf.Date.AddDays(-ago),
            freezeDaysAgo is { } f && ago >= f ? latestAge + 50_000_000 - (ago - f) * 1_000_000L : latestAge - (ago == 0 ? 0 : ago * 1_000_000L - 500_000),
            0)).ToList();
        var row = new DarlingPgWraparoundReader.PgWraparoundRow(
            "app", AsOf.AddMinutes(-5), latestAge, 0, 200_000_000, 400_000_000, 0, 0, 0, 0,
            100_000_000, 2_000_000_000, true, windowPeak, 0);
        return Data(wraparound: [row], ages: ages);
    }

    [Fact]
    public void AFreezeDueAndNotFalling_GivesTheDate_AtTheDailyRise()
    {
        var xid = PgCapacityForecast.Build(Ids(300_000_000, 300_000_000), AsOf).TransactionIds;

        Assert.Equal(PgCapacityReasons.Dated, xid.Reason);
        Assert.Equal(1_000_000, xid.BurnPerDay);
        Assert.Equal(AsOf.AddDays(100).Date, xid.DateUtc);
    }

    [Fact]
    public void ANormalFreezeCycle_GivesDaysLeftWithNoDate_AndTheFallDoesNotMoveTheBurn()
    {
        var forecast = PgCapacityForecast.Build(Ids(60_000_000, 62_000_000, freezeDaysAgo: 3), AsOf);

        Assert.Equal(PgCapacityReasons.FreezeNotDue, forecast.TransactionIds.Reason);
        Assert.Equal(1_000_000, forecast.TransactionIds.BurnPerDay);
        Assert.Equal(100, forecast.TransactionIds.DaysLeft);
        Assert.Null(forecast.TransactionIds.DateUtc);
        Assert.Null(forecast.Soonest);
    }

    [Theory]
    [InlineData(0, PgCapacityReasons.NotGrowing)]
    [InlineData(1, PgCapacityReasons.Dated)]
    public void QuietWeekends_AreNeitherAFallNorASlope(int perDay, string expected)
    {
        /* 30 finished days. The newest 14 start on a Saturday, where the low days alone would tilt the line up. */
        var days = Enumerable.Range(0, 30).Select(i => (At: AsOf.Date.AddDays(i - 30), Day: i))
            .Select(d => new R.ConnectionDay(d.At, d.Day % 7 is 2 or 3 ? 50 : 100 + d.Day * perDay)).ToList();

        Assert.Equal(expected, PgCapacityForecast.Build(Data(connections: days), AsOf).Connections.Reason);
    }

    [Theory]
    [InlineData(3, PgCapacityReasons.Dated)]
    [InlineData(4, PgCapacityReasons.Stale)]
    public void AConnectionLimitOlderThanThreeDays_GivesNoDate(int limitDaysAgo, string expected)
    {
        var days = Enumerable.Range(0, 30).Select(i => new R.ConnectionDay(AsOf.Date.AddDays(i - 30), 100 + i)).ToList();

        var forecast = PgCapacityForecast.Build(Data(connections: days, limitDaysAgo: limitDaysAgo), AsOf);

        Assert.Equal(expected, forecast.Connections.Reason);
        Assert.Equal(expected == PgCapacityReasons.Dated, forecast.Soonest is not null);
        Assert.Equal(AsOf.AddDays(-limitDaysAgo), forecast.Connections.LimitAtUtc);
    }

    [Fact]
    public void Aurora_NeverGetsADiskDate()
    {
        var cloud = Enumerable.Range(0, 30)
            .Select(i => new R.CloudDay("db-1", "FreeLocalStorage", (100 - i) * Gb, AsOf.AddDays(-(29 - i))))
            .ToList();

        var disk = PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.AuroraPostgres, cloud: cloud), AsOf).Disk;

        Assert.Equal(PgCapacityReasons.AuroraStorageGrows, disk.Reason);
        Assert.Empty(disk.Volumes);
    }

    [Fact]
    public void Rds_UsesTheAutoscalingMaximum_AndIgnoresOneOlderThanTheAllocatedSize()
    {
        var cloud = Enumerable.Range(0, 30)
            .Select(i => new R.CloudDay("db-1", "FreeStorageSpace", (60 - i) * Gb, AsOf.AddDays(-(29 - i))))
            .Append(new R.CloudDay("db-1", "AllocatedStorage", 100 * Gb, AsOf.AddDays(-29).AddHours(-1)))
            .Append(new R.CloudDay("db-1", "AllocatedStorage", 100 * Gb, AsOf.AddHours(-2)))
            .ToList();

        PgSeriesForecast Volume(DateTime maximumAt) => PgCapacityForecast.Build(
            Data(cloud: [.. cloud, new R.CloudDay("db-1", "MaxAllocatedStorage", 200 * Gb, maximumAt)]), AsOf).Disk.Volumes.Single();

        /* Used is 69 GB and grows 1 GB a day. */
        var autoscaled = Volume(AsOf.AddHours(-2));
        Assert.Equal(200 * Gb, autoscaled.Limit);
        Assert.Equal(AsOf.AddDays(131).Date, autoscaled.DateUtc);
        Assert.Equal(AsOf.AddDays(31).Date, Volume(AsOf.AddDays(-3)).DateUtc);
    }

    [Fact]
    public void Azure_DatesTheReadOnlyPointOfTheNewestSize_AndKeepsTheHistoryOfADiskThatGrew()
    {
        /* Used is 100 GB and grows 1 GB a day to 129. The disk grows from 150 to 200 GB on day 20, and free is missing on the newest day. */
        List<R.CloudDay> Rows(double size) => Enumerable.Range(0, 30).SelectMany(i => new[]
        {
            new R.CloudDay("srv", "storage_used", (100 + i) * Gb, AsOf.AddDays(-(29 - i))),
            new R.CloudDay("srv", "storage_free", ((i < 20 ? 150 : size) - 100 - i) * Gb, AsOf.AddDays(-(29 - i))),
        }).Where(r => r.Metric == "storage_used" || r.AtUtc < AsOf).ToList();

        var large = PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.AzurePostgres, cloud: Rows(200)), AsOf).Disk.Volumes.Single();
        Assert.Equal("Azure storage (srv)", large.Name);
        Assert.Equal(190 * Gb, large.Limit!.Value, 0);
        Assert.Equal(129 * Gb, large.Used);
        Assert.Equal(AsOf.AddDays(61).Date, large.DateUtc);

        /* Under 100 GB the 5 GiB point comes first. */
        var small = PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.AzurePostgres, cloud:
            [new R.CloudDay("srv", "storage_used", 20 * Gb, AsOf), new R.CloudDay("srv", "storage_free", 12 * Gb, AsOf)]), AsOf).Disk.Volumes.Single();
        Assert.Equal(27 * Gb, small.Limit);
    }

    /// <summary>The connection read stops at the last UTC midnight, so a server's first day has samples and no row.</summary>
    [Fact]
    public void Connections_WithNoFullDayYet_AreShortOfHistory()
    {
        var first = PgCapacityForecast.Build(Data(), AsOf).Connections;
        Assert.Equal(PgCapacityReasons.TooLittleHistory, first.Reason);
        Assert.NotNull(first.LimitAtUtc);
    }

    [Fact]
    public void CloudSql_NamesTheMissingResourceName_ThenDatesTheWholeDisk()
    {
        var none = PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.CloudSqlPostgres), AsOf).Disk;
        Assert.Equal(PgCapacityReasons.NoData, none.Reason);
        Assert.Contains("Google resource name", none.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("system_stats", none.Sentence, StringComparison.Ordinal);

        /* Used is 100 GB and grows 1 GB a day to 129 on a disk of 150. */
        var cloud = Enumerable.Range(0, 30).SelectMany(i => new[]
        {
            new R.CloudDay("orders-db", "storage_used", (100 + i) * Gb, AsOf.AddDays(-(29 - i))),
            new R.CloudDay("orders-db", "storage_free", (50 - i) * Gb, AsOf.AddDays(-(29 - i))),
        }).ToList();
        var disk = PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.CloudSqlPostgres, cloud: cloud), AsOf).Disk;
        var volume = disk.Volumes.Single();
        Assert.StartsWith(PgTargetAdvice.GoogleStorageName, volume.Name, StringComparison.Ordinal);
        Assert.Equal(150 * Gb, volume.Limit!.Value, 0);
        Assert.Equal(AsOf.AddDays(21).Date, volume.DateUtc);
        Assert.Contains("automatic storage increase", disk.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AlloyDb_NeverGetsADiskDate()
        => Assert.Equal(PgCapacityReasons.AlloyDbStorageGrows,
            PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.AlloyDbPostgres), AsOf).Disk.Reason);

    [Fact]
    public void Azure_WithNoRowsOrNoSize_SaysWhy()
    {
        var none = PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.AzurePostgres), AsOf).Disk;
        Assert.Equal(PgCapacityReasons.NoData, none.Reason);
        Assert.Contains("resource id", none.Sentence, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("system_stats", none.Sentence, StringComparison.Ordinal);

        var usedOnly = PgCapacityForecast.Build(Data(engine: MonitoredEngineKind.AzurePostgres, cloud: [new R.CloudDay("srv", "storage_used", 20 * Gb, AsOf)]), AsOf).Disk;
        Assert.Equal(PgCapacityReasons.LimitNotCollected, usedOnly.Reason);
    }

    /// <summary>No other finding reads these platforms' storage, so the forecast finding covers a volume that is low or full (#13469).</summary>
    [Theory]
    [InlineData("postgres", 8, false)]
    [InlineData("postgres", 8, true)]
    [InlineData("postgres", 0, false)]
    [InlineData(MonitoredEngineKind.AzurePostgres, 8, false)]
    [InlineData(MonitoredEngineKind.AzurePostgres, 0, false)]
    [InlineData(MonitoredEngineKind.AzurePostgres, -2, false)]
    [InlineData(MonitoredEngineKind.CloudSqlPostgres, 8, false)]
    [InlineData(MonitoredEngineKind.CloudSqlPostgres, 0, false)]
    public void AManagedVolumeThatIsLowOrFull_HasAFinding_AndStatesNoDateItDoesNotHave(string engine, double leftGb, bool growing)
    {
        /* A disk of 100 GB. Azure's limit is 5 GB below that. */
        var freeNow = leftGb + (engine == MonitoredEngineKind.AzurePostgres ? 5 : 0);
        var cloud = Enumerable.Range(0, growing ? 30 : 1).SelectMany(ago =>
        {
            var at = AsOf.AddDays(-ago);
            var free = freeNow + ago;
            return engine == "postgres"
                ? new[] { new R.CloudDay("db", "FreeStorageSpace", free * Gb, at), new R.CloudDay("db", "AllocatedStorage", 100 * Gb, at) }
                : [new R.CloudDay("db", "storage_free", free * Gb, at), new R.CloudDay("db", "storage_used", (100 - free) * Gb, at)];
        }).ToList();

        var fact = PgTargetDiskForecastFinding.ToFact(PgCapacityForecast.BuildDisk(Data(engine, cloud), AsOf), 1);

        Assert.NotNull(fact);
        Assert.Contains("(db)", fact.ObjectName, StringComparison.Ordinal);
        var severity = PgTargetScorer.ScoreBase(fact);
        Assert.True(leftGb > 0 ? severity >= 0.5 : severity == 1.0, $"severity {severity}");
        var advice = PgTargetAdvice.Compose(fact.Key, new Dictionary<string, Fact> { [fact.Key] = fact })!;
        Assert.Contains("(db)", advice.Headline, StringComparison.Ordinal);
        Assert.Equal(growing, (advice.Headline + advice.Investigation).Contains("2026-", StringComparison.Ordinal));
        Assert.Equal(growing, fact.Metadata.ContainsKey(PgTargetAdvice.DiskForecastGrowthKey));
    }
}
