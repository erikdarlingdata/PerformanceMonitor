/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

public sealed class FinOpsStorageGrowthViewTests
{
    private static StorageGrowthDto Db(string name, decimal? g30, decimal? g7) =>
        new(name, 100m, null, null, g7, g30, null, null, false, false);

    private static FinOpsHeatmapMatrix Matrix(params double[] cells) => new()
    {
        Intensities = new double[1, cells.Length].Also(m => { for (var i = 0; i < cells.Length; i++) m[0, i] = cells[i]; }),
        RowLabels = ["a"],
        Days = Enumerable.Range(0, cells.Length).Select(i => new DateTime(2026, 9, 1).AddDays(i)).ToArray(),
    };

    [Fact]
    public void ServedHead_NamesTheView_AndStaysUnderTheTarget()
    {
        var served = McpToolGuideTests.Served("get_finops");
        Assert.Contains("storage_growth:", served.Served, StringComparison.Ordinal);
        Assert.True(served.Served.Length <= 620, $"served head is {served.Served.Length}");
        Assert.True(DarlingMcpFinOpsTools.StorageGrowthViewLine.Length <= 80);
    }

    [Fact]
    public void GuideTail_CarriesTheViewsKeyFacts()
    {
        var tail = McpToolGuideTests.Served("get_finops").Tail;
        Assert.NotNull(tail);
        foreach (var fact in new[] { "24 (the default) means 30 days", "from 7 to 90", "at most 12 objects", "is refused above 20", "up to 50 rows", "up to 30 rows", "[mb, band]", "log1p(mb)", "not UTC", "object_name without database_name", "limit below 20, or a window over 30 days (at most 12 objects)", "divided by the days between the two" })
            Assert.Contains(fact, tail, StringComparison.Ordinal);
    }

    [Fact]
    public void GuideTail_NoLongerSaysTheHeatmapAndGridCanDiffer()
    {
        var tail = McpToolGuideTests.Served("get_finops").Tail;
        Assert.NotNull(tail);
        Assert.DoesNotContain("can differ from the grid", tail, StringComparison.Ordinal);
        Assert.Contains("a table created in the window counts its whole size", tail, StringComparison.Ordinal);
    }

    [Fact]
    public void ViewsAllowList_ContainsTheView() =>
        Assert.Contains("storage_growth", DarlingMcpFinOpsTools.Views);

    /* #5238: a limit sets the databases level's row count. The default means the top 50 (the response sized to the 32 KB target), and a
       count of 500 lists every database of a large server. */
    [Fact]
    public void DatabasesPayload_CutsAtTheRowCap_AndTheDefaultLimitMeansFifty()
    {
        var sixty = Enumerable.Range(1, 60).Select(i => Db("db" + i.ToString("D2"), i, i)).ToList();
        Assert.Equal(50, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(10));
        Assert.Equal(2, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(2));
        Assert.Equal(500, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(500));

        using var byDefault = JsonDocument.Parse(DarlingMcpFinOpsTools.BuildStorageGrowthDatabasesPayload("srv", 24, sixty));
        var cut = byDefault.RootElement.GetProperty("databases");
        Assert.Equal(60, cut.GetProperty("database_count").GetInt32());
        Assert.True(cut.GetProperty("truncated").GetBoolean());
        Assert.Equal(50, cut.GetProperty("rows").GetArrayLength());

        using var all = JsonDocument.Parse(DarlingMcpFinOpsTools.BuildStorageGrowthDatabasesPayload("srv", 24, sixty, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(500)));
        var whole = all.RootElement.GetProperty("databases");
        Assert.False(whole.GetProperty("truncated").GetBoolean());
        Assert.Equal(60, whole.GetProperty("rows").GetArrayLength());
    }

    /* #5238: the default 10 means 50, and any other limit is the count, on both sides of 10: a limit of 1 keeps one database and a limit of 11 keeps
       eleven, not fifty. So the count is not monotonic (9 is 9 rows, 10 is 50, 11 is 11), as database_sizes reads 10 as 70 and 11 as 11. */
    [Fact]
    public void DatabasesPayload_ALimitEitherSideOfTheDefault_IsTheCount_NotFifty()
    {
        var sixty = Enumerable.Range(1, 60).Select(i => Db("db" + i.ToString("D2"), i, i)).ToList();
        Assert.Equal(1, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(1));
        Assert.Equal(9, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(9));
        Assert.Equal(11, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(11));
        foreach (var asked in new[] { 1, 11 })
        {
            using var counted = JsonDocument.Parse(DarlingMcpFinOpsTools.BuildStorageGrowthDatabasesPayload("srv", 24, sixty, DarlingMcpFinOpsTools.StorageGrowthDatabaseCap(asked)));
            var section = counted.RootElement.GetProperty("databases");
            Assert.Equal(60, section.GetProperty("database_count").GetInt32());
            Assert.True(section.GetProperty("truncated").GetBoolean(), $"limit {asked}");
            Assert.Equal(asked, section.GetProperty("rows").GetArrayLength());
        }
    }

    /* #5238: the three views the web lists in full take a limit up to 500; the top-N views keep their 50. */
    [Fact]
    public void LimitCeilings_AreFiveHundredForTheListsTheWebShowsInFull_AndFiftyForTheTopNViews()
    {
        foreach (var view in new[] { "database_sizes", "index_analysis", "storage_growth" })
            Assert.Equal(500, DarlingMcpFinOpsTools.MaxLimitFor(view));
        foreach (var view in new[] { "utilization", "high_impact", "database_resources", "application_connections", "optimization" })
            Assert.Equal(50, DarlingMcpFinOpsTools.MaxLimitFor(view));
    }

    [Fact]
    public void OrderDatabases_NullsLast_InBothGrowthKeys_ThenSize_ThenName_FromAReversedInput()
    {
        var input = new[] { Db("z", null, null), Db("a", 5m, 1m), Db("b", 5m, 1m), Db("c", 5m, null), Db("d", 5m, 9m), Db("e", -3m, 0m), Db("y", null, 4m), Db("big", 5m, 1m) with { CurrentSizeMb = 1_000_000m } };
        var ordered = DarlingMcpFinOpsTools.OrderStorageGrowthDatabases(input.Reverse()).Select(r => r.DatabaseName).ToArray();
        Assert.Equal(new[] { "d", "big", "a", "b", "c", "e", "y", "z" }, ordered);
    }

    [Fact]
    public void BareEmpty_NeedsEverySectionEmpty_AndNoneGated()
    {
        Assert.True(DarlingMcpFinOpsTools.IsBareEmpty([0, 0], [null, null]));
        Assert.False(DarlingMcpFinOpsTools.IsBareEmpty([0, 0], [null, "gated"]));
        Assert.False(DarlingMcpFinOpsTools.IsBareEmpty([0, 1], [null, null]));
    }

    [Fact]
    public void OrderIndexes_ByIndexId_ThenNameOrdinal_FromAReversedInput()
    {
        IndexUsageDto Ix(int id, string n) => new("d", "s", "t", n, "NONCLUSTERED", id, 1m, 1, 0, 0, 0, 0, 0, null, "Unused", new DateTime(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc));
        var ordered = DarlingMcpFinOpsTools.OrderStorageGrowthIndexes(new[] { Ix(2, "b"), Ix(2, "a"), Ix(1, "z") }.Reverse());
        Assert.Equal(new[] { "z", "a", "b" }, ordered.Select(i => i.IndexName).ToArray());
    }

    [Fact]
    public void RankObjects_CountsNullGrowthAsZero_ThenTheReadsOrder_AndCutsAtLimit()
    {
        ObjectSizeGrowthDto O(string t, decimal? g) => new("dbo", t, 1m, 1m, 1, 1, g, null, null);
        var (ranked, truncated) = DarlingMcpFinOpsTools.RankStorageGrowthObjects(new[] { O("d", -2m), O("c", null), O("b", 0m), O("a", 7m) }, 3);
        Assert.Equal(new[] { "a", "c", "b" }, ranked.Select(o => o.TableName).ToArray());
        Assert.True(truncated);
    }

    [Fact]
    public void MatrixLogBands_LiteralValues()
    {
        /* log1p scale from the smallest positive cell (band 0) to the largest (band 7): 3 -> ln4, 99 -> ln100; the midpoint of the two logs is 4 * 100 -> sqrt = 19.9 -> band 4. */
        var bands = FinOpsHeatmapBuilder.MatrixLogBands(Matrix(0, 3, 19.9, 99, 50), 8);
        Assert.Null(bands[0, 0]);
        Assert.Equal(0, bands[0, 1]);
        Assert.Equal(4, bands[0, 2]);
        Assert.Equal(7, bands[0, 3]);
        Assert.Equal(6, bands[0, 4]);
    }

    [Fact]
    public void MatrixLogBands_AllEqual_OrASingleCell_TakeBandZero_AndAnEmptyMatrixHasNone()
    {
        var bands = FinOpsHeatmapBuilder.MatrixLogBands(Matrix(5, 0, 5), 8);
        Assert.Equal(0, bands[0, 0]);
        Assert.Null(bands[0, 1]);
        Assert.Equal(0, bands[0, 2]);
        Assert.Equal(0, FinOpsHeatmapBuilder.MatrixLogBands(Matrix(0, 42, 0), 8)[0, 1]);
        Assert.Null(FinOpsHeatmapBuilder.MatrixLogBands(Matrix(0, 0), 8)[0, 1]);
    }

    [Fact]
    public void MatrixLogBands_NonFiniteCellsHaveNoBand_AndAreLeftOutOfTheRange()
    {
        var bands = FinOpsHeatmapBuilder.MatrixLogBands(Matrix(double.NaN, double.PositiveInfinity, double.NegativeInfinity, 3, 99), 8);
        Assert.Null(bands[0, 0]);
        Assert.Null(bands[0, 1]);
        Assert.Null(bands[0, 2]);
        Assert.Equal(0, bands[0, 3]);
        Assert.Equal(7, bands[0, 4]);
        Assert.Null(FinOpsHeatmapBuilder.MatrixLogBands(Matrix(double.NaN, double.PositiveInfinity), 8)[0, 1]);
    }

    [Fact]
    public void MatrixLogBands_RefusesABandCountBelowOne_AndANullMatrix()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => FinOpsHeatmapBuilder.MatrixLogBands(Matrix(1, 2), 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => FinOpsHeatmapBuilder.MatrixLogBands(Matrix(1, 2), -1));
        Assert.Throws<ArgumentNullException>(() => FinOpsHeatmapBuilder.MatrixLogBands(null!, 8));
        Assert.Equal(0, FinOpsHeatmapBuilder.MatrixLogBands(Matrix(1, 2), 1)[0, 1]);
    }

    [Fact]
    public void MatrixLogBands_NormalisesFromTheSmallestPositive_NotFromZero()
    {
        /* From 0, 3 of 99 would be log(4)/log(100) = 0.30 -> band 2; from the smallest positive it is band 0. */
        Assert.Equal(0, FinOpsHeatmapBuilder.MatrixLogBands(Matrix(3, 99), 8)[0, 0]);
    }

    /// <summary>#13906, #13954: the count says when the read left tables out, and the sentence names both snapshots or is not there.</summary>
    [Fact]
    public void ObjectLevelWords_SayTheCapAndTheSnapshotsCompared()
    {
        Assert.Equal(["", "1 object", "20 objects", "Top 20 of 21 objects by growth"], new[] { (0, 0), (1, 1), (20, 20), (20, 21) }.Select(n => ObjectGrowthText.Count(n.Item1, n.Item2)).ToArray());

        var (from, to) = (new DateTime(2026, 9, 1, 6, 0, 0), new DateTime(2026, 9, 30, 6, 0, 0));
        static string Day(DateTime at) => at.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal("Growth is measured from 2026-09-01 to 2026-09-30.", ObjectGrowthText.Span(from, to, Day));
        Assert.Equal("", ObjectGrowthText.Span(null, to, Day));
    }

    [Fact]
    public void WorstCase_EveryLevelSerialisesUnder32768Bytes()
    {
        var name = new string('n', 128);
        var dbs = Enumerable.Range(0, 150).Select(i => new StorageGrowthDto(name + i.ToString("D3"), 99999999.99m, 99999999.99m, 99999999.99m, 99999999.99m, 99999999.99m, 99999999.99m, 9999.9m, true, true)).ToList();
        var databases = Encoding.UTF8.GetByteCount(DarlingMcpFinOpsTools.BuildStorageGrowthDatabasesPayload(new string('s', 128), 24, dbs));

        var objs = Enumerable.Range(0, 20).Select(i => new ObjectSizeGrowthDto(name, name + i.ToString("D2"), 99999999.9m, 99999999.9m, 9_999_999_999L, 99, 99999999.9m, 99999.99m, 9999.9m)).ToList();
        var samples = objs.SelectMany(o => Enumerable.Range(0, 30).Select(d => new FinOpsObjectDaySample($"{o.SchemaName}.{o.TableName}", new DateTime(2026, 9, 1).AddDays(d), 12345678.9 + d))).ToList();
        var objectsBytes = Encoding.UTF8.GetByteCount(DarlingMcpFinOpsTools.BuildStorageGrowthObjectsPayload(new string('s', 128), 24, DarlingMcpFinOpsTools.StorageGrowthDatabaseSection(dbs, dbs[0].DatabaseName, null), objs, 21, samples, null, growthFrom: new DateTime(2026, 9, 1, 6, 5, 4), growthTo: new DateTime(2026, 9, 30, 6, 5, 4)));

        var ixs = Enumerable.Range(0, 60).Select(i => new IndexUsageDto(name, name, name, name + i, "NONCLUSTERED COLUMNSTORE", i, 99999999.9m, 9_999_999_999L, 9_999_999_999L, 9_999_999_999L, 9_999_999_999L, 9_999_999_999L, 9_999_999_999L, new DateTime(2026, 9, 1, 1, 2, 3), "Write-only", new DateTime(2026, 9, 1, 4, 5, 6, DateTimeKind.Utc))).ToList();
        var indexesBytes = Encoding.UTF8.GetByteCount(DarlingMcpFinOpsTools.BuildStorageGrowthIndexesPayload(new string('s', 128), 24, DarlingMcpFinOpsTools.StorageGrowthDatabaseSection(dbs, dbs[0].DatabaseName, null), ixs, null));

        Console.WriteLine($"storage_growth worst case bytes: databases {databases}, objects {objectsBytes}, indexes {indexesBytes}");
        /* The object level fits the budget at its worst case. The database and index lists are capped by row count (50 and 30) to fit it too. */
        Assert.True(objectsBytes <= 32768, $"objects {objectsBytes}");
        Assert.True(databases <= 32768, $"databases {databases}");
        Assert.True(indexesBytes <= 32768, $"indexes {indexesBytes}");
    }

    private static int LongWindowObjectsBytes(int objectCount, int days)
    {
        var name = new string('n', 128);
        var dbs = new List<StorageGrowthDto> { new(name, 99999999.99m, 99999999.99m, 99999999.99m, 99999999.99m, 99999999.99m, 99999999.99m, 9999.9m, true, true) };
        var objs = Enumerable.Range(0, objectCount).Select(i => new ObjectSizeGrowthDto(name, name + i.ToString("D2"), 99999999.9m, 99999999.9m, 9_999_999_999L, 99, 99999999.9m, 99999.99m, 9999.9m)).ToList();
        var samples = objs.SelectMany(o => Enumerable.Range(0, days).Select(d => new FinOpsObjectDaySample($"{o.SchemaName}.{o.TableName}", new DateTime(2026, 6, 1).AddDays(d), 12345678.9 + d))).ToList();
        return Encoding.UTF8.GetByteCount(DarlingMcpFinOpsTools.BuildStorageGrowthObjectsPayload(new string('s', 128), 2160, DarlingMcpFinOpsTools.StorageGrowthDatabaseSection(dbs, name, null), objs, objectCount + 1, samples, null, days, growthFrom: new DateTime(2026, 9, 1, 6, 5, 4), growthTo: new DateTime(2026, 9, 30, 6, 5, 4)));
    }

    [Fact]
    public void NinetyDayWindow_AtItsObjectCap_SerialisesUnder32768Bytes_AndTwentyObjectsWouldNot()
    {
        var cap = DarlingMcpFinOpsTools.StorageGrowthObjectCap(90);
        /* A 90-day window spans up to 91 UTC dates (date_trunc over [now-90d, now]), so the worst case is 91 day columns. */
        var atCap = LongWindowObjectsBytes(cap, 91);
        var atTwenty = LongWindowObjectsBytes(DarlingMcpFinOpsTools.MaxStorageGrowthObjects, 91);
        Console.WriteLine($"storage_growth 91-day-column objects worst case bytes: {cap} objects {atCap}, 20 objects {atTwenty}");
        Assert.Equal(12, cap);
        Assert.True(atCap <= 32768, $"91 day columns x {cap} objects is {atCap}");
        Assert.True(atTwenty > 32768, $"91 day columns x 20 objects is {atTwenty}, so the cap is not needed");
    }

    [Theory]
    [InlineData(24, 30)]
    [InlineData(168, 7)]
    [InlineData(720, 30)]
    [InlineData(2160, 90)]
    [InlineData(1440, 60)]
    public void WindowDays_AreTheDefault_OrAWholeNumberOfDaysFromSevenToNinety(int hours, int days) =>
        Assert.Equal(days, DarlingMcpFinOpsTools.StorageGrowthWindowDaysFor(hours));

    [Theory]
    [InlineData(0)]
    [InlineData(-24)]
    [InlineData(1)]
    [InlineData(48)]
    [InlineData(167)]
    [InlineData(169)]
    [InlineData(2161)]
    [InlineData(2184)]
    public void WindowDays_RefuseWhatIsNotADefaultOrSevenToNinetyWholeDays(int hours) =>
        Assert.Null(DarlingMcpFinOpsTools.StorageGrowthWindowDaysFor(hours));

    [Theory]
    [InlineData(7, 20)]
    [InlineData(30, 20)]
    [InlineData(31, 12)]
    [InlineData(90, 12)]
    public void ObjectCap_FallsOnlyForWindowsOverThirtyDays(int days, int cap) =>
        Assert.Equal(cap, DarlingMcpFinOpsTools.StorageGrowthObjectCap(days));
}

internal static class StorageGrowthTestExtensions
{
    public static T Also<T>(this T value, Action<T> action)
    {
        action(value);
        return value;
    }
}
