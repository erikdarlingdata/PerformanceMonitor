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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10528: the PerfCast tenant unit on seeded hours. The lookback is the 28 days of UTC hours before <see cref="AsOf"/> on a server
/// with 8 CPUs. Each database's CPU in an hour is its weight times half the hour's factor, in percent of the 8 CPUs, and the factor
/// runs from 1 at 00:00 to 2 at 23:00, so the busiest 20% of hours by load are the evening hours. Server CPU is twice the CPU tied to
/// databases, half a point up or down by hour.
/// </summary>
public sealed class PerfCastTenantGrowthEngineTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private const int Cpus = 8;
    private const long Mb = 1024L * 1024L;

    /// <summary>The five tenant databases and their weights, named so that name order is not CPU order.</summary>
    private static readonly (string Name, int Weight)[] Five = [("alpha", 3), ("bravo", 1), ("charlie", 5), ("delta", 2), ("echo", 4)];

    private static IEnumerable<DateTime> Hours() => Enumerable.Range(0, 28 * 24).Select(i => AsOf.AddDays(-28).AddHours(i));

    private static double Factor(DateTime hour) => 1.0 + hour.Hour / 23.0;

    /// <summary>Percent of the 8 CPUs as milliseconds of CPU in an hour.</summary>
    private static double Ms(double percent) => percent / 100.0 * 3_600_000.0 * Cpus;

    private static TenantDatabaseInput Db(string name, int weight, bool system = false, long? size = null, double? growth = null, Func<DateTime, bool>? missing = null) =>
        new(name, system, Hours().Select(h => new TenantDatabaseCpuHour(h, missing?.Invoke(h) == true ? null : Ms(weight * 0.5 * Factor(h)))).ToList(), size, growth);

    private static List<CpuHourSample> Server(IReadOnlyList<TenantDatabaseInput> dbs, Func<DateTime, double>? offset = null, Func<DateTime, int>? minutes = null)
    {
        int totalWeight = dbs.Sum(d => (int)Math.Round(d.CpuHours[0].CpuMs!.Value / Ms(0.5 * Factor(d.CpuHours[0].HourUtc))));
        return Hours().Select((h, i) =>
        {
            double mean = 2.0 * totalWeight * 0.5 * Factor(h) + (i % 2 == 0 ? 0.5 : -0.5) + (offset?.Invoke(h) ?? 0);
            return new CpuHourSample(h, minutes?.Invoke(h) ?? 60, mean, mean + 5);
        }).ToList();
    }

    private static List<CpuCountSample> Counts() => [new(AsOf.AddDays(-30), Cpus)];

    private static List<TenantDatabaseInput> FiveWithTempdb() =>
        Five.Select(d => Db(d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: d.Weight * Mb)).Append(Db("tempdb", 1, system: true)).ToList();

    private static TenantGrowthResult Run(List<TenantDatabaseInput> dbs, int tenants, string? template = null, List<CpuHourSample>? server = null) =>
        TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, server ?? Server(dbs), Counts(), AsOf, tenants, template));

    /// <summary>#10893: the five tenants and tempdb over the 48 hours before <see cref="AsOf"/>, with the server's CPU on the same hours.
    /// With <paramref name="edge"/> set, that hour has only <paramref name="coveredMinutes"/> minutes inside the window: each database's
    /// CPU in it is that part of the hour's, and the server's mean percent is the same over its sampled minutes.</summary>
    private static (List<TenantDatabaseInput> Dbs, List<CpuHourSample> Server) TwoDays(DateTime? edge = null, int coveredMinutes = 60)
    {
        var from = AsOf.AddDays(-2);
        var whole = FiveWithTempdb()
            .Select(d => d with { CpuHours = d.CpuHours.Where(h => h.HourUtc >= from).ToList() })
            .ToList();
        var server = Server(whole)
            .Where(h => h.HourUtc >= from)
            .Select(h => h.HourUtc == edge ? h with { SampledMinutes = coveredMinutes } : h)
            .ToList();
        var dbs = whole
            .Select(d => d with { CpuHours = d.CpuHours.Select(h => h.HourUtc == edge ? h with { CpuMs = h.CpuMs * coveredMinutes / 60.0 } : h).ToList() })
            .ToList();
        return (dbs, server);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AnEdgeHourCountedInAnOffTheHourWindow_KeepsTheTenantMeanAndTheShareOfWholeHours(bool lastHour)
    {
        var (wholeDbs, wholeServer) = TwoDays();
        var control = TenantGrowthEngine.Project(new TenantGrowthRequest(wholeDbs, wholeServer, Counts(), AsOf, 2));
        Assert.True(control.Check!.Passed, control.Check.Sentence);

        // An as_of 20 minutes before the hour leaves the last hour 40 minutes inside the window, and 20 minutes after it the first hour.
        var edge = lastHour ? AsOf.AddHours(-1) : AsOf.AddDays(-2);
        var end = lastHour ? AsOf.AddMinutes(-20) : AsOf.AddMinutes(20);
        var (dbs, server) = TwoDays(edge, 40);
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, server, Counts(), end, 2, WindowStartUtc: end.AddDays(-2), WindowEndUtc: end));

        Assert.Equal(48, result.Share!.CountedHours);
        Assert.Equal(control.Tenant!.DatabaseName, result.Tenant!.DatabaseName);
        Assert.Equal(control.Tenant.MeanCpuPercent, result.Tenant.MeanCpuPercent, 9);
        Assert.Equal(control.UpperTenant!.MeanCpuPercent, result.UpperTenant!.MeanCpuPercent, 9);
        Assert.Equal(control.Share!.SharePercent!.Value, result.Share.SharePercent!.Value, 9);
        Assert.Equal(control.Cpu!.AttributedMeanPercent, result.Cpu!.AttributedMeanPercent, 9);
    }

    [Fact]
    public void AWholeHourWindowOrNoWindow_DividesEveryHourByAFullHour()
    {
        var (wholeDbs, wholeServer) = TwoDays();
        var control = TenantGrowthEngine.Project(new TenantGrowthRequest(wholeDbs, wholeServer, Counts(), AsOf, 2));
        var onTheHour = TenantGrowthEngine.Project(new TenantGrowthRequest(wholeDbs, wholeServer, Counts(), AsOf, 2, WindowStartUtc: AsOf.AddDays(-2), WindowEndUtc: AsOf));
        Assert.Equal(control.Tenant!.MeanCpuPercent, onTheHour.Tenant!.MeanCpuPercent, 12);
        Assert.Equal(control.Share!.SharePercent, onTheHour.Share!.SharePercent);

        // With no window, the last hour's 40 minutes of alpha's CPU (3% of the CPUs at 23:00) are a third short of a full hour.
        var (dbs, server) = TwoDays(AsOf.AddHours(-1), 40);
        var noWindow = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, server, Counts(), AsOf.AddMinutes(-20), 2));
        Assert.Equal("alpha", noWindow.Tenant!.DatabaseName);
        Assert.Equal(control.Tenant.MeanCpuPercent - 3.0 / 3.0 / 48.0, noWindow.Tenant.MeanCpuPercent, 9);
    }

    [Fact]
    public void MedianTenant_IsTheMiddleDatabaseByMeanCpu_AndSetsTheMultiplier()
    {
        var result = Run(FiveWithTempdb(), 2);

        Assert.Null(result.RefusalReason);
        Assert.Equal("alpha", result.Tenant!.DatabaseName);
        Assert.Equal(2.25, result.Tenant.MeanCpuPercent, 9);
        Assert.True(result.Check!.Passed, result.Check.Sentence);
        // The CPU tied to databases is 0.75 times the weights (15 tenants plus tempdb's 1): 12%. Two tenants like alpha add 4.5%.
        Assert.Equal(12.0, result.Cpu!.AttributedMeanPercent, 6);
        Assert.Equal(1.375, result.Cpu.Multiplier, 9);
        Assert.Equal(672, result.Cpu.LoadHours.Count);
        Assert.Contains("the median tenant alpha", result.Cpu.Sentence);
    }

    [Fact]
    public void Template_TakesThatDatabaseAlone_ForTheTenantAndTheUpperEdge()
    {
        var result = Run(FiveWithTempdb(), 2, "DELTA");

        Assert.Null(result.RefusalReason);
        Assert.Equal("delta", result.Tenant!.DatabaseName);
        Assert.Equal("delta", result.UpperTenant!.DatabaseName);
        Assert.Equal(1.25, result.Cpu!.Multiplier, 9);
        Assert.Equal(1.25, result.Cpu.UpperMultiplier, 9);
        Assert.Equal(200 * Mb * 2, result.Storage!.AddedSizeBytes);
    }

    [Fact]
    public void UpperEdge_IsTheDatabaseAtTheNinetiethPercentile_NotTheBusiest()
    {
        var dbs = Enumerable.Range(1, 11).Select(w => Db($"t{w:00}", w, size: w * Mb, growth: w * 1000.0)).ToList();
        var result = Run(dbs, 1);

        // Eleven databases by nearest rank: the median is the 6th and the 90th percentile the 10th, not the 11th.
        Assert.Equal("t06", result.Tenant!.DatabaseName);
        Assert.Equal("t10", result.UpperTenant!.DatabaseName);
        // The CPU tied to databases is 0.75 times 66, and one tenant like t10 adds 7.5.
        Assert.Equal((49.5 + 7.5) / 49.5, result.Cpu!.UpperMultiplier, 9);
        Assert.Equal(10 * Mb, result.Storage!.UpperAddedSizeBytes);
        Assert.Equal(10_000.0, result.Storage.UpperAddedGrowthBytesPerDay!.Value, 9);
    }

    [Fact]
    public void UnknownTemplate_IsRefused_WithTheNamesThatExist()
    {
        var result = Run(FiveWithTempdb(), 2, "zulu");

        Assert.NotNull(result.RefusalReason);
        Assert.Contains("zulu", result.RefusalReason);
        Assert.Contains("alpha, bravo, charlie, delta, echo.", result.RefusalReason);
        Assert.DoesNotContain("tempdb", result.RefusalReason);
        Assert.Null(result.Tenant);
        Assert.Null(result.Cpu);
        Assert.Null(result.Storage);
    }

    [Fact]
    public void Share_IsStated_OnTheHoursBothMeasured_WithTheHoursLeftOutByReason()
    {
        // Ten hours with too few sampled server minutes, and seven hours with no database CPU collected.
        var notCounted = new HashSet<DateTime>(Hours().Skip(100).Take(10));
        var notCollected = new HashSet<DateTime>(Hours().Skip(300).Take(7));
        var dbs = Five.Select(d => Db(d.Name, d.Weight, missing: notCollected.Contains)).ToList();
        var server = Server(Five.Select(d => Db(d.Name, d.Weight)).ToList(), minutes: h => notCounted.Contains(h) ? 10 : 60);
        var result = Run(dbs, 1, server: server);

        var share = result.Share!;
        Assert.Equal(655, share.CountedHours);
        Assert.Equal(10, share.ServerCpuNotCountedHours);
        Assert.Equal(7, share.DatabaseCpuNotCollectedHours);
        Assert.InRange(share.SharePercent!.Value, 49.9, 50.1);
        Assert.Contains("over the 655 hours both measured", share.Sentence);
        Assert.Contains("10 hours with database CPU but no counted server CPU hour", share.Sentence);
        Assert.Contains("7 counted server CPU hours with no database CPU collected", share.Sentence);
        Assert.Contains("The CPU not tied to a database moves with the checked line.", share.Sentence);
        Assert.DoesNotContain("compiles", share.Sentence);
    }

    [Fact]
    public void Share_OverAHundredPercent_SaysTheMeasuresDoNotCompare_AndTheProjectionFollowsTheLine()
    {
        // The CPU tied to databases is 8 times the hour's factor (weights 15 and tempdb's 1, at half a point each), and the server's
        // CPU two thirds of that, so the databases' CPU is 1.5 times the server's.
        var dbs = FiveWithTempdb();
        var server = Hours().Select(h => new CpuHourSample(h, 60, 8.0 * Factor(h) / 1.5, 8.0 * Factor(h) / 1.5 + 5)).ToList();
        var result = Run(dbs, 1, server: server);

        var share = result.Share!;
        Assert.Equal(150.0, share.SharePercent!.Value, 6);
        Assert.Contains("is 150% of server CPU over the 672 hours both measured", share.Sentence);
        Assert.Contains("the two measures do not compare hour for hour on this server", share.Sentence);
        Assert.Contains("The projection follows the checked line, not the share.", share.Sentence);
        Assert.DoesNotContain("compiles", share.Sentence);
    }

    [Fact]
    public void NoCpuCount_InTheWindow_OffersNoCpu_AndSaysSo()
    {
        var dbs = FiveWithTempdb();
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, Server(dbs), [], AsOf, 2));

        Assert.Null(result.Cpu);
        Assert.Contains("no CPU count was collected in this window", result.CpuNotOfferedReason);
        Assert.NotNull(result.Storage);
    }

    [Fact]
    public void Check_Passes_WhenTheBusiestHoursSitOnTheQuieterLine()
    {
        var result = Run(FiveWithTempdb(), 2);

        Assert.True(result.Check!.Passed, result.Check.Sentence);
        Assert.Equal(672, result.Check.Hours);
        Assert.Equal(2.0, result.Check.Slope, 1);
        Assert.Null(result.CpuNotOfferedReason);
        Assert.NotNull(result.Cpu);
    }

    [Fact]
    public void Check_Fails_WhenTheBusiestHoursSitFarOffTheQuieterLine_AndStorageStillUsesTheTenant()
    {
        var dbs = FiveWithTempdb();
        var server = Server(dbs, offset: h => h.Hour >= 19 ? 30.0 : 0.0);
        var result = Run(dbs, 2, server: server);

        Assert.False(result.Check!.Passed);
        Assert.Null(result.Cpu);
        Assert.Contains("misses the busiest 20%", result.CpuNotOfferedReason);
        Assert.Equal("alpha", result.Tenant!.DatabaseName);
        Assert.Equal(300 * Mb * 2, result.Storage!.AddedSizeBytes);
    }

    [Fact]
    public void OneDatabase_IsTheTenantAndTheUpperEdge_AndASystemDatabaseIsNever()
    {
        var dbs = new List<TenantDatabaseInput> { Db("only", 4, size: 50 * Mb), Db("tempdb", 1, system: true) };
        var result = Run(dbs, 3);

        Assert.Equal("only", result.Tenant!.DatabaseName);
        Assert.Equal("only", result.UpperTenant!.DatabaseName);
        // The CPU tied to databases is 3.75% (only's 3 and tempdb's 0.75), and three tenants like only add 9.
        Assert.Equal((3.75 + 9.0) / 3.75, result.Cpu!.Multiplier, 9);
        Assert.Equal(150 * Mb, result.Storage!.AddedSizeBytes);
    }

    [Fact]
    public void NoCountedHours_StatesNoShare_OffersNoCpu_AndKeepsStorage()
    {
        var dbs = FiveWithTempdb();
        var server = Server(dbs, minutes: _ => 10);
        var result = Run(dbs, 2, server: server);

        Assert.Null(result.RefusalReason);
        Assert.Equal(0, result.Share!.CountedHours);
        Assert.Null(result.Share.SharePercent);
        Assert.Contains("No hour has both", result.Share.Sentence);
        Assert.False(result.Check!.Passed);
        Assert.Contains("only 0 hours", result.CpuNotOfferedReason);
        Assert.Null(result.Cpu);
        Assert.Null(result.Tenant);
        Assert.Equal(300 * Mb * 2, result.Storage!.AddedSizeBytes);
    }

    [Fact]
    public void Storage_LeavesOutAndNamesADatabaseWithNoSize()
    {
        var dbs = Five.Select(d => Db(d.Name, d.Weight, size: d.Name == "bravo" ? null : d.Weight * 100 * Mb, growth: d.Weight * Mb)).ToList();
        var result = Run(dbs, 2);

        var storage = result.Storage!;
        Assert.Equal(new[] { "bravo" }, storage.DatabasesWithoutSize);
        Assert.Empty(storage.DatabasesWithoutGrowth);
        // alpha 300, charlie 500, delta 200 and echo 400 MB: the median by nearest rank is alpha, the 90th percentile charlie.
        Assert.Equal(300 * Mb * 2, storage.AddedSizeBytes);
        Assert.Equal(500 * Mb * 2, storage.UpperAddedSizeBytes);
        Assert.Equal(3.0 * Mb * 2, storage.AddedGrowthBytesPerDay!.Value, 6);
        Assert.Contains("with no size measured: bravo.", storage.Sentence);
    }

    [Fact]
    public void Storage_WithATemplate_NamesOnlyTheTemplate_InItsLists()
    {
        var dbs = Five.Select(d => Db(d.Name, d.Weight, size: d.Name == "bravo" ? null : d.Weight * 100 * Mb, growth: d.Name == "bravo" ? null : d.Weight * Mb)).ToList();
        var result = Run(dbs, 2, "delta");

        var storage = result.Storage!;
        Assert.Equal(200 * Mb * 2, storage.AddedSizeBytes);
        Assert.Empty(storage.DatabasesWithoutSize);
        Assert.Empty(storage.DatabasesWithoutGrowth);
        Assert.DoesNotContain("bravo", storage.Sentence);
    }

    [Fact]
    public void Storage_TakesItsOwnMedianAndNinetiethPercentile_ByEachMeasure()
    {
        // CPU order: bravo, delta, alpha, echo, charlie (the CPU tenant is alpha). Size order: alpha, charlie, bravo, echo, delta.
        // Growth order: bravo, delta, charlie, echo, alpha.
        var sizes = new Dictionary<string, long> { ["alpha"] = 100, ["bravo"] = 300, ["charlie"] = 200, ["delta"] = 500, ["echo"] = 400 };
        var growths = new Dictionary<string, double> { ["alpha"] = 5, ["bravo"] = 1, ["charlie"] = 3, ["delta"] = 2, ["echo"] = 4 };
        var dbs = Five.Select(d => Db(d.Name, d.Weight, size: sizes[d.Name] * Mb, growth: growths[d.Name] * Mb)).ToList();
        var result = Run(dbs, 2);

        Assert.Equal("alpha", result.Tenant!.DatabaseName);
        var storage = result.Storage!;
        Assert.Equal(300 * Mb * 2, storage.AddedSizeBytes);
        Assert.Equal(500 * Mb * 2, storage.UpperAddedSizeBytes);
        Assert.Equal(3.0 * Mb * 2, storage.AddedGrowthBytesPerDay!.Value, 6);
        Assert.Equal(5.0 * Mb * 2, storage.UpperAddedGrowthBytesPerDay!.Value, 6);
        Assert.Contains("like bravo, the median database by size", storage.Sentence);
        Assert.Contains("like delta, the database at the 90th percentile by size", storage.Sentence);
        Assert.Contains("like charlie, the median database by growth", storage.Sentence);
        Assert.Contains("like alpha, the database at the 90th percentile by growth", storage.Sentence);
        Assert.DoesNotContain("busiest tenth", storage.Sentence);
    }

    [Fact]
    public void Storage_CountsANegativeMedianGrowthAsZero_AndSaysTheMedianIsNotGrowing()
    {
        // Growth order: alpha -3, delta -2, bravo -1, charlie 4, echo 5 MB a day. The median is bravo, the 90th percentile echo.
        var growths = new Dictionary<string, double> { ["alpha"] = -3, ["bravo"] = -1, ["charlie"] = 4, ["delta"] = -2, ["echo"] = 5 };
        var dbs = Five.Select(d => Db(d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: growths[d.Name] * Mb)).ToList();
        var result = Run(dbs, 2);

        var storage = result.Storage!;
        Assert.Equal(0.0, storage.AddedGrowthBytesPerDay!.Value, 9);
        Assert.Equal(5.0 * Mb * 2, storage.UpperAddedGrowthBytesPerDay!.Value, 6);
        Assert.Contains("They add no growth, since bravo, the median database by growth, is not growing", storage.Sentence);
    }

    [Fact]
    public void TenantMean_RunsOverEveryCountedHour_SoAnHourOfCpuInTenIsATenth()
    {
        // alpha has CPU in every hour, so every hour of the window is counted. bravo has 10% in one hour and no rows in the rest.
        var alpha = Db("alpha", 2, size: 100 * Mb, growth: Mb);
        var bravo = new TenantDatabaseInput("bravo", false, [new TenantDatabaseCpuHour(Hours().First(), Ms(10))], 100 * Mb, Mb);
        var dbs = new List<TenantDatabaseInput> { alpha, bravo };
        var result = Run(dbs, 1, template: "bravo", server: Server([alpha]));

        Assert.Equal(28 * 24, result.Tenant!.CountedHours);
        Assert.Equal(10.0 / (28 * 24), result.Tenant.MeanCpuPercent, 9);
    }

    [Fact]
    public void Share_CountsTheCpuWithNoDatabaseName_ButItIsNeverATenant()
    {
        // alpha 3, bravo 1 and the unnamed 4 together are half of server CPU. Without the unnamed CPU the share would be a quarter.
        var dbs = new List<TenantDatabaseInput> { Db("alpha", 3), Db("bravo", 1), Db("", 4) };
        var result = Run(dbs, 1, server: Server(dbs));

        Assert.InRange(result.Share!.SharePercent!.Value, 49.0, 51.0);
        Assert.NotEqual("", result.Tenant!.DatabaseName);
        Assert.NotEqual("", result.UpperTenant!.DatabaseName);
    }

    [Fact]
    public void NoDatabaseRead_SaysNothingWasRead_NotThatTheServerHasOnlySystemDatabases()
    {
        var none = Run([], 2, server: Server([]));
        Assert.Contains("No database statement CPU and no database file size were read", none.RefusalReason);
        Assert.DoesNotContain("no database other than the system databases", none.RefusalReason);

        var tempdbOnly = new List<TenantDatabaseInput> { Db("tempdb", 1, system: true) };
        var noSizes = TenantGrowthEngine.Project(new TenantGrowthRequest(tempdbOnly, Server(tempdbOnly), Counts(), AsOf, 2, SizeInventory: new TenantSizeInventory(0, [])));
        Assert.Contains("No database file size was read", noSizes.RefusalReason);
    }

    [Fact]
    public void Storage_NamesAtMostTenDatabasesLeftOut_AndCountsTheRest()
    {
        var dbs = Enumerable.Range(0, 300).Select(i => Db($"db{i:000}", 1, size: 100 * Mb)).ToList();
        var result = Run(dbs, 1);

        var storage = result.Storage!;
        Assert.Equal(300, storage.DatabasesWithoutGrowth.Count);
        Assert.Contains("and 290 more", storage.Sentence);
        Assert.DoesNotContain("db299", storage.Sentence);
        Assert.True(storage.Sentence.Length < 2000, storage.Sentence.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void An_unknown_template_among_300_databases_names_10_and_counts_the_rest_inside_the_reply_budget()
    {
        // #10787: names 120 characters long, so 300 of them alone pass the 32,768 byte reply budget.
        var dbs = Enumerable.Range(0, 300).Select(i => new TenantDatabaseInput($"db{i:000}" + new string('x', 115), false, [], 100 * Mb, Mb)).ToList();
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, [], Counts(), AsOf, 2, "zulu"));
        Assert.Contains("and 290 more", result.RefusalReason);
        Assert.Contains("db009", result.RefusalReason);
        Assert.DoesNotContain("db010", result.RefusalReason);
        Assert.True(System.Text.Encoding.UTF8.GetByteCount(result.RefusalReason!) < 32_768, result.RefusalReason!.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void A_template_whose_every_file_was_left_out_says_it_has_no_cpu_or_size_in_the_window()
    {
        var dbs = new List<TenantDatabaseInput> { new("alpha", false, [], 100 * Mb, Mb) };
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, [], Counts(), AsOf, 2, "Bravo", new TenantSizeInventory(3, ["bravo"])));
        Assert.Contains("The template database bravo is on this server, but it has no statement CPU and no file size in the window", result.RefusalReason);
        Assert.DoesNotContain("matches no tenant database", result.RefusalReason);
        Assert.Contains("The tenant databases are: alpha.", result.RefusalReason);
    }
}
