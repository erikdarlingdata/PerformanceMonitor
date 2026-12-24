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
using SchemaReader = PerformanceMonitor.Darling.Storage.FinOps.DarlingPerfCastSchemaReader;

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

    /// <summary>#10962: the five databases and two more whose names differ from one of them only by case, as on a case-sensitive instance.</summary>
    private static List<TenantDatabaseInput> FiveAndTwoInAnotherCase() =>
        FiveWithTempdb().Append(Db("Delta", 1, size: Mb, growth: 1000.0)).Append(Db("ALPHA", 1, size: Mb, growth: 1000.0)).ToList();

    [Fact]
    public void Template_AnExactNameWinsOverNamesEqualOnlyWithoutCase()
    {
        // delta, Delta: the order the engine holds them in puts Delta first, so a first-match rule takes it for "delta".
        var result = Run(FiveAndTwoInAnotherCase(), 1, "delta");

        Assert.Null(result.RefusalReason);
        Assert.Equal("delta", result.Tenant!.DatabaseName);
        Assert.Equal("delta", result.UpperTenant!.DatabaseName);

        var other = Run(FiveAndTwoInAnotherCase(), 1, "Delta");
        Assert.Equal("Delta", other.Tenant!.DatabaseName);
    }

    [Fact]
    public void Template_WithNoExactName_TakesTheOneUnitEqualWithoutCase()
    {
        // Only charlie is equal to CHARLIE without case: it stands for the template, where "ALPHA" and "alpha" are a tie.
        var result = Run(FiveAndTwoInAnotherCase(), 1, "CHARLIE");

        Assert.Null(result.RefusalReason);
        Assert.Equal("charlie", result.Tenant!.DatabaseName);
    }

    [Fact]
    public void Template_EqualToTwoNamesOnlyWithoutCase_IsRefusedOnTenantTemplate_NamingBoth()
    {
        var result = Run(FiveAndTwoInAnotherCase(), 1, "DeLtA");

        Assert.True(result.ListMismatch);
        Assert.Equal(TenantGrowthEngine.TemplateParameter, result.ListMismatchParameter);
        Assert.Contains("tenant_template DeLtA matches 2 databases on this server only without case (Delta, delta)", result.RefusalReason);
        Assert.Null(result.Tenant);
    }

    [Fact]
    public void Schema_Template_FollowsTheSameRule_ForTheSchemaName()
    {
        // app.delta and app.Delta: "delta" is exact for one, "DELTA" is equal to both only without case, "ECHO" to the one.
        var schemas = FiveSchemas().Append(Schema("app", "Delta", 1, size: 100 * Mb, growth: Mb)).ToList();

        var exact = RunSchemas(schemas, 1, 20, template: "delta", host: "app");
        Assert.Null(exact.RefusalReason);
        Assert.Equal("app.delta", exact.Tenant!.DatabaseName);

        var single = RunSchemas(schemas, 1, 20, template: "ECHO", host: "app");
        Assert.Null(single.RefusalReason);
        Assert.Equal("app.echo", single.Tenant!.DatabaseName);

        var tie = RunSchemas(schemas, 1, 20, template: "DELTA", host: "app");
        Assert.True(tie.ListMismatch);
        Assert.Equal(TenantGrowthEngine.TemplateParameter, tie.ListMismatchParameter);
        Assert.Contains("matches 2 schemas on this server only without case (app.Delta, app.delta)", tie.RefusalReason);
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
    public void Storage_GrowthsThatShowAsZeroTieAndTheNameBreaksTheTie_InOneSentenceForm()
    {
        // #11073: alpha, bravo, charlie and delta all show as 0 MB a day, with noise either way that moves between two as_of values.
        // Each set of noise picks charlie, third of the four by name, and the sentence takes the no-growth form.
        var first = new Dictionary<string, double> { ["alpha"] = 0.001, ["bravo"] = -0.002, ["charlie"] = 0.003, ["delta"] = 0, ["echo"] = 5 };
        var second = new Dictionary<string, double> { ["alpha"] = -0.001, ["bravo"] = 0.004, ["charlie"] = 0.002, ["delta"] = 0.0001, ["echo"] = 5 };
        foreach (var growths in new[] { first, second })
        {
            var dbs = Five.Select(d => Db(d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: growths[d.Name] * Mb)).ToList();
            var sentence = Run(dbs, 1).Storage!.Sentence;
            Assert.Contains("It adds no growth, since charlie, the median database by growth, is not growing, at 0 MB a day (5 MB a day like echo, the database at the 90th percentile by growth).", sentence, StringComparison.Ordinal);
            Assert.DoesNotContain("0 MB a day of growth", sentence, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void Storage_AChosenUnitWhoseGrowthShowsAsZeroAddsZero_EvenForManyTenants()
    {
        // #11073: 0.001, 0.004 and 0 MB a day all show as 0 and tie, so the name picks bravo (0.004) as the median. 100 tenants of
        // bravo's raw slope would add 0.4 MB a day: the forecast takes the growth the ranking used, so it adds 0.
        var tie = new List<TenantDatabaseInput>
        {
            Db("alpha", 3, size: 100 * Mb, growth: 0.001 * Mb),
            Db("bravo", 1, size: 100 * Mb, growth: 0.004 * Mb),
            Db("charlie", 5, size: 100 * Mb, growth: 0),
        };
        var storage = Run(tie, 100).Storage!;
        Assert.Equal(0d, storage.AddedGrowthBytesPerDay);
        Assert.Contains("They add no growth, since bravo, the median database by growth, is not growing, at 0 MB a day (charlie, the database at the 90th percentile by growth, is not growing either).", storage.Sentence, StringComparison.Ordinal);

        // The 90th percentile unit the same way: charlie (0.004) is chosen there and adds 0, not 0.4 MB a day.
        var upper = new List<TenantDatabaseInput>
        {
            Db("alpha", 3, size: 100 * Mb, growth: 0),
            Db("bravo", 1, size: 100 * Mb, growth: 0.001 * Mb),
            Db("charlie", 5, size: 100 * Mb, growth: 0.004 * Mb),
        };
        var upperStorage = Run(upper, 100).Storage!;
        Assert.Equal(0d, upperStorage.AddedGrowthBytesPerDay);
        Assert.Equal(0d, upperStorage.UpperAddedGrowthBytesPerDay);
        Assert.Contains("They add no growth, since bravo, the median database by growth, is not growing, at 0 MB a day (charlie, the database at the 90th percentile by growth, is not growing either).", upperStorage.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void Storage_OneDatabaseAddsTheSameGrowth_PickedOrNamedAsTheTemplate()
    {
        // #11086: bravo's 0.004 MB a day shows as 0. Picked as the median it adds 0, and named as tenant_template it adds 0 too, where 100
        // tenants of its raw slope would add 0.4 MB a day.
        var tie = new List<TenantDatabaseInput>
        {
            Db("alpha", 3, size: 100 * Mb, growth: 0.001 * Mb),
            Db("bravo", 1, size: 100 * Mb, growth: 0.004 * Mb),
            Db("charlie", 5, size: 100 * Mb, growth: 0),
        };
        var picked = Run(tie, 100);
        var named = Run(tie, 100, "bravo");

        Assert.Null(named.RefusalReason);
        Assert.Contains("since bravo, the median database by growth", picked.Storage!.Sentence, StringComparison.Ordinal);
        Assert.Equal(picked.Storage!.AddedGrowthBytesPerDay, named.Storage!.AddedGrowthBytesPerDay);
        Assert.Equal(0d, named.Storage.AddedGrowthBytesPerDay);
        Assert.Equal(0d, named.Storage.UpperAddedGrowthBytesPerDay);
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
        Assert.Contains("statement CPU", none.RefusalReason);
        Assert.Contains("database file size", none.RefusalReason);
        Assert.DoesNotContain("no database other than the system databases", none.RefusalReason);

        var tempdbOnly = new List<TenantDatabaseInput> { Db("tempdb", 1, system: true) };
        var noSizes = TenantGrowthEngine.Project(new TenantGrowthRequest(tempdbOnly, Server(tempdbOnly), Counts(), AsOf, 2, SizeInventory: new TenantSizeInventory(0, [])));
        Assert.Contains("No database file size", noSizes.RefusalReason);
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

    [Fact]
    public void A_template_left_out_exactly_is_refused_by_name_and_does_not_fall_to_the_unit_equal_without_case()
    {
        // #10983: Sample is left out of the size read and sample is collected. tenant_template=Sample names Sample, not sample.
        var dbs = new List<TenantDatabaseInput> { new("alpha", false, [], 100 * Mb, Mb), new("sample", false, [], 100 * Mb, Mb) };
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, [], Counts(), AsOf, 2, "Sample", new TenantSizeInventory(3, ["Sample"])));

        Assert.Null(result.Tenant);
        Assert.True(result.TemplateMismatch);
        Assert.Contains("The template database Sample is on this server, but it has no statement CPU and no file size in the window", result.RefusalReason);
        Assert.Contains("The tenant databases are: alpha, sample.", result.RefusalReason);
    }

    [Fact]
    public void A_template_named_master_is_refused_as_a_system_database_and_never_stands_in_a_user_case_twin()
    {
        /* #11019: on a case-sensitive server the user database Master is a tenant and master the system one. Master names Master.
           master names the system database, so neither Master collected nor Master left out of the size read stands for it. */
        var dbs = new List<TenantDatabaseInput>
        {
            Db("Master", 2, size: 200 * Mb, growth: 2 * Mb),
            Db("alpha", 3, size: 300 * Mb, growth: 3 * Mb),
            Db("master", 1, system: true, size: 100 * Mb, growth: Mb),
        };
        var user = Run(dbs, 1, "Master");
        Assert.Null(user.RefusalReason);
        Assert.Equal("Master", user.Tenant!.DatabaseName);

        const string reason = "The template database master is a system database, and master, model, msdb and tempdb are never tenants, so it cannot stand for the tenants. The tenant databases are: ";
        var system = Run(dbs, 1, "master");
        Assert.Null(system.Tenant);
        Assert.True(system.TemplateMismatch);
        Assert.Equal(reason + "Master, alpha.", system.RefusalReason);

        List<TenantDatabaseInput> withoutMaster = [dbs[1], dbs[2]];
        var leftOut = TenantGrowthEngine.Project(new TenantGrowthRequest(withoutMaster, Server(withoutMaster), Counts(), AsOf, 1, "master", new TenantSizeInventory(3, ["Master"])));
        Assert.Null(leftOut.Tenant);
        Assert.True(leftOut.TemplateMismatch);
        Assert.Equal(reason + "alpha.", leftOut.RefusalReason);
    }

    [Fact]
    public void A_template_left_out_in_two_cases_none_exact_is_named_as_typed()
    {
        // #10983: Bravo and bravo are both left out and BRAVO is neither, so the left-out message names the template as typed.
        var lone = new List<TenantDatabaseInput> { new("alpha", false, [], 100 * Mb, Mb) };
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(lone, [], Counts(), AsOf, 2, "BRAVO", new TenantSizeInventory(3, ["Bravo", "bravo"])));
        Assert.Contains("The template database BRAVO matches Bravo and bravo on this server without case, and none exactly. All 2 have no statement CPU", result.RefusalReason);
        Assert.DoesNotContain("BRAVO is on this server", result.RefusalReason);
        Assert.True(result.TemplateMismatch);
    }

    [Fact]
    public void A_template_left_out_exactly_is_refused_by_name_when_two_collected_databases_equal_it_only_without_case()
    {
        // #10983 round 2: Sample is left out, sample and SAMPLE are collected, and none of them is Sample. The exact one is on the server, so
        // the answer is the left-out message naming Sample, not the case tie.
        var dbs = new List<TenantDatabaseInput> { new("alpha", false, [], 100 * Mb, Mb), new("sample", false, [], 100 * Mb, Mb), new("SAMPLE", false, [], 100 * Mb, Mb) };
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, [], Counts(), AsOf, 2, "Sample", new TenantSizeInventory(3, ["Sample"])));

        Assert.Null(result.Tenant);
        Assert.True(result.TemplateMismatch);
        Assert.Contains("The template database Sample is on this server, but it has no statement CPU and no file size in the window", result.RefusalReason);
        Assert.DoesNotContain("only without case", result.RefusalReason);
    }

    [Fact]
    public void Schema_TemplateNamingASchemaInAnotherDatabase_IsRefused_NamingBothDatabases()
    {
        // #10983: Sample.member exists exactly, in database Sample, while database_name is sample.
        var schemas = new List<TenantDatabaseInput>
        {
            Schema("Sample", "member", 2, size: 100 * Mb, growth: Mb),
            Schema("sample", "member", 2, size: 100 * Mb, growth: Mb),
            Schema("sample", "other", 3, size: 100 * Mb, growth: Mb),
        };
        var result = RunSchemas(schemas, 1, 20, template: "Sample.member", host: "sample");

        Assert.Null(result.Tenant);
        Assert.True(result.TemplateMismatch);
        Assert.Contains("names a schema in database Sample, while database_name is sample", result.RefusalReason);

        // The same template with database_name=Sample is the exact unit, and projects.
        var exact = RunSchemas(schemas, 1, 20, template: "Sample.member", host: "Sample");
        Assert.Null(exact.RefusalReason);
        Assert.Equal("Sample.member", exact.Tenant!.DatabaseName);
    }

    [Fact]
    public void Schema_TemplateWithNoCaseTwinInTheNamedDatabase_ExactSchemaOnlyInAnotherDatabase_IsRefused_NamingBothDatabases()
    {
        // #10983 round 2: other.member matches no unit in database sample, and exists only in database other.
        // It gets the same refusal as a case twin, not the "matches no tenant schema" list.
        var schemas = new List<TenantDatabaseInput>
        {
            Schema("sample", "member", 2, size: 100 * Mb, growth: Mb),
            Schema("sample", "other", 3, size: 100 * Mb, growth: Mb),
            Schema("other", "member", 2, size: 100 * Mb, growth: Mb),
        };
        var result = RunSchemas(schemas, 1, 20, template: "other.member", host: "sample");

        Assert.Null(result.Tenant);
        Assert.True(result.TemplateMismatch);
        Assert.Contains("names a schema in database other, while database_name is sample", result.RefusalReason);
    }

    [Fact]
    public void Schema_TemplateAndDatabaseNameInAnotherCase_StillProjectFromTheOnlyDatabaseCollected()
    {
        // #10983: only sample is collected, so SAMPLE.member names no schema in another database.
        var schemas = new List<TenantDatabaseInput>
        {
            Schema("sample", "member", 2, size: 100 * Mb, growth: Mb),
            Schema("sample", "other", 3, size: 100 * Mb, growth: Mb),
        };
        var result = RunSchemas(schemas, 1, 20, template: "SAMPLE.member", host: "SAMPLE");

        Assert.Null(result.RefusalReason);
        Assert.Equal("sample.member", result.Tenant!.DatabaseName);
    }

    /// <summary>#10539: a schema unit, named database.schema, with the weights of <see cref="Db"/>.</summary>
    private static TenantDatabaseInput Schema(string database, string schema, int weight, long? size = null, double? growth = null) =>
        Db($"{database}.{schema}", weight, size: size, growth: growth) with { HostDatabaseName = database, SchemaName = schema };

    /// <summary>The five tenants as schemas in app: 15 weights of module CPU.</summary>
    private static List<TenantDatabaseInput> FiveSchemas() =>
        Five.Select(d => Schema("app", d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: d.Weight * Mb)).ToList();

    /// <summary>The schema unit with statement CPU of <paramref name="statementWeight"/> weights every hour, so the CPU tied to schemas
    /// is 15 over that of the statement CPU.</summary>
    private static TenantGrowthResult RunSchemas(
        List<TenantDatabaseInput> schemas, int tenants, double statementWeight, string? template = null, string? host = null,
        IReadOnlyList<string>? include = null, IReadOnlyList<string>? exclude = null) =>
        TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, tenants, template)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(statementWeight * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = host,
            Include = include,
            Exclude = exclude,
        });

    [Fact]
    public void Schema_A49PercentPlacedShare_RefusesCpuWithTheFloorSentence_AndKeepsStorage()
    {
        var result = RunSchemas(FiveSchemas(), 2, 15 / 0.49);

        Assert.Null(result.RefusalReason);
        Assert.False(result.Placed!.Passed);
        Assert.Equal(49.0, result.Placed.PlacedOfStatementPercent!.Value, 6);
        Assert.Null(result.Cpu);
        Assert.Contains("49% of this server's statement CPU runs inside a procedure, trigger or function, under the 50% the check needs", result.CpuNotOfferedReason);
        Assert.Contains("The other 51% runs outside any module", result.CpuNotOfferedReason);
        Assert.NotNull(result.Storage!.AddedSizeBytes);
        Assert.Equal("app", result.Storage.HostDatabase);
    }

    [Fact]
    public void Schema_A50PercentPlacedShare_PassesTheFloor_ToTheLineCheck()
    {
        var result = RunSchemas(FiveSchemas(), 2, 30);

        Assert.True(result.Placed!.Passed, result.Placed.Sentence);
        Assert.Equal(50.0, result.Placed.PlacedOfStatementPercent!.Value, 6);
        Assert.True(result.Check!.Passed, result.Check.Sentence);
        Assert.Equal("app.alpha", result.Tenant!.DatabaseName);
        Assert.Contains("tied to schemas", result.Cpu!.Sentence);
        Assert.Contains("the median tenant app.alpha", result.Cpu.Sentence);
    }

    [Fact]
    public void Schema_StatementCpuOutsideAnyModule_CountsAsUnplaced_AndTheLargestSchemaIsNamed()
    {
        var result = RunSchemas(FiveSchemas(), 1, 20);

        Assert.Equal(75.0, result.Placed!.PlacedOfStatementPercent!.Value, 6);
        Assert.Equal(25.0, result.Placed.UnplacedStatementPercent!.Value, 6);
        // Server CPU is twice the CPU tied to schemas, half a point up or down by hour.
        Assert.InRange(result.Placed.PlacedSharePercent!.Value, 49.0, 51.0);
        Assert.Equal("app.charlie", result.Placed.LargestUnitName);
        Assert.Equal(33.33, result.Placed.LargestUnitSharePercent!.Value, 2);
        Assert.Contains("The largest schema, app.charlie, holds 33.3% of the CPU tied to schemas.", result.Placed.Sentence);
    }

    [Fact]
    public void Schema_APlacedShareOverAHundredPercent_PassesTheFloor_WithItsSentence()
    {
        var result = RunSchemas(FiveSchemas(), 1, 10);

        Assert.True(result.Placed!.Passed);
        Assert.Equal(150.0, result.Placed.PlacedOfStatementPercent!.Value, 6);
        Assert.Equal(0.0, result.Placed.UnplacedStatementPercent!.Value, 9);
        Assert.Contains("do not compare hour for hour", result.Placed.Sentence);
        // #11073: the sentence says why a share can pass 100%.
        Assert.Contains("more than the statement CPU. For example, a procedure, trigger or function called from another module counts its CPU in both modules' procedure stats, or the statement collection was capped, so the two measures do not compare hour for hour on this server.", result.Placed.Sentence);
        Assert.NotNull(result.Cpu);
    }

    [Fact]
    public void Schema_AnExcludedSchema_CountsTowardTheShare_ButIsNeverTheMedian()
    {
        var control = RunSchemas(FiveSchemas(), 1, 20);
        var result = RunSchemas(FiveSchemas(), 1, 20, exclude: ["APP.ALPHA"]);

        Assert.Equal("app.alpha", control.Tenant!.DatabaseName);
        // bravo 1, delta 2, echo 4 and charlie 5 are left: the median by nearest rank is delta.
        Assert.Equal("app.delta", result.Tenant!.DatabaseName);
        Assert.Equal(control.Cpu!.AttributedMeanPercent, result.Cpu!.AttributedMeanPercent, 9);
        Assert.Equal(control.Placed!.PlacedOfStatementPercent, result.Placed!.PlacedOfStatementPercent);
    }

    [Fact]
    public void Schema_InMsdbOrSys_IsNeverATenant()
    {
        var schemas = FiveSchemas().Append(Schema("msdb", "dbo", 9)).Append(Schema("app", "sys", 9)).ToList();
        var result = RunSchemas(schemas, 1, 60);

        // With msdb.dbo or app.sys as a tenant, the busiest tenth would be one of them at weight 9.
        Assert.Equal("app.charlie", result.UpperTenant!.DatabaseName);
        Assert.Equal("app.alpha", result.Tenant!.DatabaseName);

        var only = RunSchemas([Schema("msdb", "dbo", 9), Schema("app", "INFORMATION_SCHEMA", 1)], 1, 20);
        Assert.NotNull(only.RefusalReason);
        Assert.Contains("no tenant schema", only.RefusalReason);
    }

    [Fact]
    public void Schema_ATemplateThatMatchesNothing_IsRefused_NamingTheSchemas()
    {
        var result = RunSchemas(FiveSchemas(), 1, 20, template: "app.zulu");

        Assert.True(result.TemplateMismatch);
        Assert.Contains("The template schema app.zulu matches no tenant schema on this server", result.RefusalReason);
        Assert.Contains("app.alpha, app.bravo, app.charlie, app.delta, app.echo", result.RefusalReason);

        var bySchema = RunSchemas(FiveSchemas(), 1, 20, template: "echo", host: "app");
        Assert.Null(bySchema.RefusalReason);
        Assert.Equal("app.echo", bySchema.Tenant!.DatabaseName);
    }

    [Fact]
    public void Schema_AnExcludedTemplate_IsRefused_NamingBoth()
    {
        var result = RunSchemas(FiveSchemas(), 1, 20, template: "app.alpha", exclude: ["%alpha"]);

        Assert.True(result.ListMismatch);
        Assert.Contains("app.alpha", result.RefusalReason);
        Assert.Contains("%alpha", result.RefusalReason);

        var notIncluded = RunSchemas(FiveSchemas(), 1, 20, template: "app.alpha", include: ["app.b%"]);
        Assert.True(notIncluded.ListMismatch);
        Assert.Contains("app.b%", notIncluded.RefusalReason);

        var none = RunSchemas(FiveSchemas(), 1, 20, include: ["other._"]);
        Assert.True(none.ListMismatch);
        Assert.Contains("tenant_include (other._) matches no tenant schema", none.RefusalReason);
    }

    [Fact]
    public void Schema_TheRefusal_NamesTheListThatLeftTheTemplateOrEveryUnitOut()
    {
        // The include holds the template, the exclude leaves it out: the exclude is the list at fault.
        var byExclude = RunSchemas(FiveSchemas(), 1, 20, template: "app.alpha", include: ["app.%"], exclude: ["%alpha"]);
        Assert.True(byExclude.ListMismatch);
        Assert.Equal(TenantGrowthEngine.ExcludeParameter, byExclude.ListMismatchParameter);

        var byInclude = RunSchemas(FiveSchemas(), 1, 20, template: "app.alpha", include: ["app.b%"], exclude: ["%echo"]);
        Assert.Equal(TenantGrowthEngine.IncludeParameter, byInclude.ListMismatchParameter);

        var everyUnit = RunSchemas(FiveSchemas(), 1, 20, include: ["app.%"], exclude: ["%"]);
        Assert.Equal(TenantGrowthEngine.ExcludeParameter, everyUnit.ListMismatchParameter);

        var noMatch = RunSchemas(FiveSchemas(), 1, 20, include: ["other.%"], exclude: ["%"]);
        Assert.Equal(TenantGrowthEngine.IncludeParameter, noMatch.ListMismatchParameter);
    }

    [Fact]
    public void Schema_DatabaseNameInAnotherCase_NamesTheHostAsCollected()
    {
        var result = RunSchemas(FiveSchemas(), 1, 20, host: "APP");

        Assert.Null(result.RefusalReason);
        Assert.Equal("app", result.Storage!.HostDatabase);
    }

    /// <summary>#10942: the five schemas in app and two more in App, a second database on a case-sensitive instance.</summary>
    private static List<TenantDatabaseInput> FiveSchemasAndTwoInAnotherCase() =>
        FiveSchemas().Append(Schema("App", "zeta", 1, size: 100 * Mb, growth: Mb)).Append(Schema("App", "eta", 1, size: 100 * Mb, growth: Mb)).ToList();

    [Fact]
    public void Schema_DatabaseNameMatchingOneCollectedNameExactly_TakesThatDatabaseOnly()
    {
        var exact = RunSchemas(FiveSchemasAndTwoInAnotherCase(), 1, 20, host: "App");

        Assert.Null(exact.RefusalReason);
        Assert.Equal("App", exact.Storage!.HostDatabase);
        Assert.Equal(1, exact.Storage.TenantDatabases);
        // Only App's two schemas are tenants: taking app's five as well would make the median tenant app.delta.
        Assert.StartsWith("App.", exact.Tenant!.DatabaseName, StringComparison.Ordinal);

        var other = RunSchemas(FiveSchemasAndTwoInAnotherCase(), 1, 20, host: "app");
        Assert.Equal("app", other.Storage!.HostDatabase);
    }

    [Fact]
    public void Schema_TenantSchemasInAppAndApp_CountTwoDatabases()
    {
        // #10942: with no database_name the tenant schemas live in app and App, two databases on a case-sensitive instance.
        var result = RunSchemas(FiveSchemasAndTwoInAnotherCase(), 1, 20);

        Assert.Null(result.RefusalReason);
        Assert.Equal(2, result.Storage!.TenantDatabases);
    }

    [Fact]
    public void Schema_DatabaseNameMatchingTwoCollectedNamesOnlyWithoutCase_IsRefusedOnDatabaseName_NamingBoth()
    {
        var result = RunSchemas(FiveSchemasAndTwoInAnotherCase(), 1, 20, host: "APP");

        Assert.True(result.ListMismatch);
        Assert.Equal(TenantGrowthEngine.DatabaseNameParameter, result.ListMismatchParameter);
        Assert.Contains("(App, app)", result.RefusalReason);
    }

    /// <summary>#10967: the five schemas in app, and stale, a database the size read saw whose index rows are all too old for a size
    /// and which has no module CPU, so it has no unit.</summary>
    private static TenantGrowthResult RunWithStale(string host)
    {
        var schemas = FiveSchemas();
        return TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, 1)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = host,
            ObservedHostDatabaseNames = ["app", "stale"],
        });
    }

    [Fact]
    public void Schema_DatabaseNameOfADatabaseWithOnlyOlderIndexRows_IsEmpty_NotRefusedAsNotCollected()
    {
        foreach (var host in new[] { "stale", "STALE" })
        {
            var result = RunWithStale(host);
            Assert.False(result.ListMismatch, result.RefusalReason);
            Assert.Null(result.ListMismatchParameter);
            Assert.Contains("stale is collected on this server, but no schema in it has module CPU in the window or an index size in the 3 days before as_of", result.RefusalReason);
            Assert.DoesNotContain("is not a database collected", result.RefusalReason);
        }

        // A name no read saw is still refused, and the collected databases it lists include stale.
        var missing = RunWithStale("nowhere");
        Assert.True(missing.ListMismatch);
        Assert.Equal(TenantGrowthEngine.DatabaseNameParameter, missing.ListMismatchParameter);
        Assert.Contains("database_name nowhere is not a database collected on this server", missing.RefusalReason);
        Assert.Contains("The collected databases are: app, stale.", missing.RefusalReason);
    }

    /// <summary>#10967: the schema read of the five schemas in app (module CPU every hour, no size), base with only a baseline procedure
    /// stats row (a sample interval of 0) and neg with only a negative delta, neither with an index row, fed to the engine as the
    /// headroom tool feeds it.</summary>
    private static TenantGrowthResult RunAssembledWithCpuLessDatabases(string host)
    {
        var start = DateTime.SpecifyKind(AsOf.AddDays(-28), DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified);
        var rows = Five.SelectMany(d => Hours().Select(h =>
                new SchemaReader.SchemaCpuRow("app", d.Name, h, Ms(d.Weight * 0.5 * Factor(h)), 0, 0, 300)))
            .Append(new SchemaReader.SchemaCpuRow("base", "dbo", AsOf.AddHours(-2), null, 1, 0, null))
            .Append(new SchemaReader.SchemaCpuRow("neg", "dbo", AsOf.AddHours(-2), null, 0, 1, null))
            .ToList();
        var read = SchemaReader.Assemble(
            start, end,
            new SchemaReader.ProcedureCpuRead(rows, "procedure_stats", 28 * 24 + 1, 0, []),
            new PerformanceMonitor.Darling.Storage.FinOps.DarlingPerfCastTenantReader.CpuRead([], "query_stats", 28 * 24 + 1, 0, []),
            [],
            new PerformanceMonitor.Darling.Storage.FinOps.DarlingPerfCastTenantReader.RunFacts(null, 0, 0, 0, 0));
        var (units, _) = read.ToEngineInputs();
        return TenantGrowthEngine.Project(new TenantGrowthRequest(units, Server(units), Counts(), AsOf, 1)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = host,
            ObservedHostDatabaseNames = read.ObservedDatabases,
            NewestIndexRunUtc = read.NewestIndexRunUtc,
        });
    }

    [Fact]
    public void Schema_DatabaseNameOfADatabaseWithOnlyBaselineProcedureRows_IsEmpty_NotRefusedAsNotCollected()
    {
        foreach (var host in new[] { "base", "neg" })
        {
            var result = RunAssembledWithCpuLessDatabases(host);
            Assert.False(result.ListMismatch, result.RefusalReason);
            Assert.Null(result.ListMismatchParameter);
            Assert.DoesNotContain("is not a database collected", result.RefusalReason);
            Assert.Contains($"{host} is collected on this server, but no schema in it has module CPU in the window or an index size in the 3 days before as_of", result.RefusalReason);
            // The reason does not claim index rows the database does not have.
            Assert.DoesNotContain("Its index rows are older", result.RefusalReason);
        }

        // A name no read saw is still refused, and the collected databases it lists include base and neg.
        var missing = RunAssembledWithCpuLessDatabases("nowhere");
        Assert.True(missing.ListMismatch);
        Assert.Contains("The collected databases are: app, base, neg.", missing.RefusalReason);
    }

    [Fact]
    public void Schema_DatabaseNameOfASystemDatabase_GetsTheSystemDatabaseReason_WithOnlyOlderIndexRowsOrWithUnits()
    {
        // #10967: msdb has only index rows too old for a size, so it has no unit. It is still a system database.
        var schemas = FiveSchemas();
        var stale = TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, 1)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = "msdb",
            ObservedHostDatabaseNames = ["app", "msdb"],
        });
        Assert.False(stale.ListMismatch, stale.RefusalReason);
        Assert.Contains("msdb is a system database, and no schema in master, model, msdb or tempdb is a tenant", stale.RefusalReason);
        Assert.DoesNotContain("is collected on this server, but", stale.RefusalReason);

        // With msdb.dbo as a unit (module CPU in the window), the reason is the same, not that no schema in it has CPU or size.
        var withUnit = RunSchemas(FiveSchemas().Append(Schema("msdb", "dbo", 9)).ToList(), 1, 20, host: "msdb");
        Assert.Contains("msdb is a system database", withUnit.RefusalReason);
        Assert.DoesNotContain("has module CPU or index size in the window", withUnit.RefusalReason);
    }

    [Fact]
    public void Schema_DatabaseNameOfASystemDatabaseNoReadRowCarries_GetsTheSystemDatabaseReason_NotTheNotCollectedRefusal()
    {
        /* #10998: app is collected and tempdb has no row in any read. tempdb is a system database. #11019: TempDB is tempdb's name in
           another case, which the read cannot tell from a user database, so its reason says no row was read under it. */
        var schemas = FiveSchemas();
        foreach (var (host, reason) in new[]
        {
            ("tempdb", "tempdb is a system database, and no schema in master, model, msdb or tempdb is a tenant, so there is no tenant schema to add more of."),
            ("TempDB", "TempDB is the system database name tempdb in another case, and no row was read under TempDB, so there is no tenant schema to add more of."),
        })
        {
            var result = TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, 1)
            {
                Unit = TenantUnitKind.Schema,
                StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
                HostDatabaseName = host,
                ObservedHostDatabaseNames = ["app"],
            });
            Assert.False(result.ListMismatch, result.RefusalReason);
            Assert.Null(result.ListMismatchParameter);
            Assert.Equal(reason, result.RefusalReason);
        }
    }

    [Fact]
    public void Schema_DatabaseNameOfAUserDatabaseNamedLikeASystemDatabase_IsMatchedToThatCollectedDatabase()
    {
        /* #10998, #11019: on a case-sensitive server, the user database Master is collected and master has no row. database_name=Master
           names it exactly, and MASTER, equal to it only without case, stands it in. Master is a user database (a system database is
           named in lower case), so its schemas are tenants: the median of its five by module CPU is Master.alpha (weight 3 of 1 to 5). */
        var schemas = FiveSchemas().Concat(Five.Select(d => Schema("Master", d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: d.Weight * Mb))).ToList();
        foreach (var host in new[] { "Master", "MASTER" })
        {
            var result = TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, 1)
            {
                Unit = TenantUnitKind.Schema,
                StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(40 * 0.5 * Factor(h)))).ToList(),
                HostDatabaseName = host,
                ObservedHostDatabaseNames = ["Master", "app"],
            });
            Assert.Null(result.RefusalReason);
            Assert.False(result.ListMismatch);
            Assert.Equal("Master.alpha", result.Tenant!.DatabaseName);
        }
    }

    [Fact]
    public void Schema_DatabaseNameOfASystemDatabaseInItsOwnCase_IsNotReboundToAUserCaseTwin()
    {
        /* #11019: on a case-sensitive server, only the user database Master is collected. database_name=master is the system database's
           own name, so it is not rebound to Master: it gets the system-database reason under its own name, not Master's. */
        var schemas = FiveSchemas().Concat(Five.Select(d => Schema("Master", d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: d.Weight * Mb))).ToList();
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, 1)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(40 * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = "master",
            ObservedHostDatabaseNames = ["Master", "app"],
        });
        Assert.False(result.ListMismatch, result.RefusalReason);
        Assert.Null(result.ListMismatchParameter);
        Assert.Null(result.Tenant);
        Assert.StartsWith("master is a system database, and no schema in master, model, msdb or tempdb is a tenant", result.RefusalReason);
    }

    [Fact]
    public void Schema_TemplateInASystemDatabaseByItsOwnName_IsRefused_AndNeverStandsInAUserCaseTwin()
    {
        /* #11019: on a case-sensitive server the user database Master holds tenant schemas. Master.alpha names Master.alpha.
           master.alpha names a schema in the system database master, which is never a tenant, so Master.alpha does not stand for it. */
        var schemas = FiveSchemas().Concat(Five.Select(d => Schema("Master", d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: d.Weight * Mb))).ToList();
        var user = RunSchemas(schemas, 1, 40, template: "Master.alpha");
        Assert.Null(user.RefusalReason);
        Assert.Equal("Master.alpha", user.Tenant!.DatabaseName);

        var system = RunSchemas(schemas, 1, 40, template: "master.alpha");
        Assert.Null(system.Tenant);
        Assert.True(system.TemplateMismatch);
        Assert.StartsWith("The template schema master.alpha is in the system database master, and no schema in master, model, msdb or tempdb is a tenant, so it cannot stand for the tenants. The tenant schemas are: ", system.RefusalReason);
    }

    [Fact]
    public void Schema_DatabaseNameOfACollectedUserDatabaseNamedLikeASystemDatabaseWithNoSchemaUnit_GetsTheCollectedReason()
    {
        /* #11019: on a case-sensitive server, the user database Master is collected but none of its schemas is a unit (its rows count no
           CPU and its index rows are too old for a size). It is a collected user database, so the reason says so, not that it is a system
           database. */
        var schemas = FiveSchemas();
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, 1)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = "Master",
            ObservedHostDatabaseNames = ["Master", "app"],
        });
        Assert.False(result.ListMismatch, result.RefusalReason);
        Assert.StartsWith("Master is collected on this server, but no schema in it has module CPU in the window", result.RefusalReason);
    }

    [Fact]
    public void Schema_DatabaseNameEqualOnlyWithoutCaseToASystemDatabaseAndAUserDatabase_IsRefusedAsNamingNoOneDatabase()
    {
        /* #10998: on a case-sensitive server, master and the user database Master are both collected. MASTER equals each only without
           case and neither exactly, so it names no one database and is refused naming both, as any other two case twins are. */
        var schemas = FiveSchemas().Concat(Five.Select(d => Schema("Master", d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: d.Weight * Mb))).ToList();
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(schemas, Server(schemas), Counts(), AsOf, 1)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(40 * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = "MASTER",
            ObservedHostDatabaseNames = ["Master", "app", "master"],
        });
        Assert.True(result.ListMismatch, result.RefusalReason);
        Assert.Equal(TenantGrowthEngine.DatabaseNameParameter, result.ListMismatchParameter);
        Assert.Contains("database_name MASTER matches 2 databases on this server only without case (Master, master)", result.RefusalReason);
    }

    [Fact]
    public void Schema_DatabaseNameOfABaselineOnlyDatabase_IsEmpty_AndDoesNotProjectFromItsSizedCaseTwin()
    {
        /* #10998: on a case-sensitive server, App has only a baseline procedure stats row and no index row, and app has five schemas
           with module CPU and a size. database_name=App names App exactly, so it answers empty and does not stand app in for it. */
        var start = DateTime.SpecifyKind(AsOf.AddDays(-28), DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified);
        var day = DateTime.SpecifyKind(AsOf.Date, DateTimeKind.Unspecified);
        var rows = Five.SelectMany(d => Hours().Select(h =>
                new SchemaReader.SchemaCpuRow("app", d.Name, h, Ms(d.Weight * 0.5 * Factor(h)), 0, 0, 300)))
            .Append(new SchemaReader.SchemaCpuRow("App", "dbo", AsOf.AddHours(-2), null, 1, 0, null))
            .ToList();
        var sizes = Five.SelectMany(d => Enumerable.Range(0, 14).Select(i =>
                new SchemaReader.SizeRow("app", d.Name, day.AddDays(-i), 100 - i, 80 - i, end)))
            .ToList();
        var read = SchemaReader.Assemble(
            start, end,
            new SchemaReader.ProcedureCpuRead(rows, "procedure_stats", 28 * 24 + 1, 0, []),
            new PerformanceMonitor.Darling.Storage.FinOps.DarlingPerfCastTenantReader.CpuRead([], "query_stats", 28 * 24 + 1, 0, []),
            sizes,
            new PerformanceMonitor.Darling.Storage.FinOps.DarlingPerfCastTenantReader.RunFacts(null, 0, 0, 0, 0));
        var (units, _) = read.ToEngineInputs();
        TenantGrowthResult Run(string host) => TenantGrowthEngine.Project(new TenantGrowthRequest(units, Server(units), Counts(), AsOf, 1)
        {
            Unit = TenantUnitKind.Schema,
            StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
            HostDatabaseName = host,
            ObservedHostDatabaseNames = read.ObservedDatabases,
            NewestIndexRunUtc = read.NewestIndexRunUtc,
        });

        Assert.DoesNotContain(units, u => u.HostDatabaseName == "App");
        var twin = Run("App");
        Assert.False(twin.ListMismatch, twin.RefusalReason);
        Assert.Null(twin.ListMismatchParameter);
        Assert.Contains("App is collected on this server, but no schema in it has module CPU in the window", twin.RefusalReason);

        // app itself projects, so the empty answer for App is the twin rule and not a request that projects nothing.
        var sized = Run("app");
        Assert.Null(sized.RefusalReason);
    }

    [Fact]
    public void Schema_NoUnitWithANewestIndexRunRead_SaysTheRunIsTooOld_NotThatTheCollectorMayNotHaveRun()
    {
        // #10967: no database_name, and the only index rows (stale's) are too old for a size, so there is no unit at all.
        TenantGrowthResult RunNoUnit(DateTime? newestRun) =>
            TenantGrowthEngine.Project(new TenantGrowthRequest([], Server([]), Counts(), AsOf, 1)
            {
                Unit = TenantUnitKind.Schema,
                StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
                ObservedHostDatabaseNames = newestRun is null ? Array.Empty<string>() : new[] { "stale" },
                NewestIndexRunUtc = newestRun,
            });

        var named = RunNoUnit(AsOf.AddDays(-5));
        Assert.Contains("No module CPU and no index size tied to a schema were read", named.RefusalReason);
        Assert.Contains("The newest index usage collection is older than the recent days that give a schema its size", named.RefusalReason);
        Assert.DoesNotContain("index_object_stats collectors have not run", named.RefusalReason);

        // With no run read, the collector may not have run.
        var none = RunNoUnit(null);
        Assert.Contains("The procedure_stats and index_object_stats collectors have not run in it", none.RefusalReason);
    }

    [Fact]
    public void Schema_FileSplitAssumption_IsStatedOnlyWhenAHostFileTookTheAddedSchemas()
    {
        var result = RunSchemas(FiveSchemas(), 1, 20);

        var taken = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.SchemaAssumptions(result, false, 1);
        Assert.Contains(taken, a => a.Key == "tenants_schema_file_split");

        // #10942: no host file took them (no limit, or no projected data file), so storage says they were not projected.
        var none = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.SchemaAssumptions(result, false, 0);
        Assert.DoesNotContain(none, a => a.Key == "tenants_schema_file_split");
        Assert.Contains(none, a => a.Key == "tenants_schema_host_database");
    }

    [Fact]
    public void Schema_CollectorSentence_OverALegacyHourlyHour_NamesTheCpuTiedToSchemas()
    {
        var facts = new PerformanceMonitor.Darling.Storage.FinOps.PerfCastTenantCollectorFacts(0, 0, [], 0, 0, 1, null, 0, 0, 0, 0, [AsOf.AddHours(-2)]);

        var schema = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.CollectorSentence(facts, 5, TenantUnitKind.Schema);
        Assert.Contains("the CPU tied to schemas in it may run high", schema);
        Assert.DoesNotContain("databases", schema);

        var database = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.CollectorSentence(facts, 5, TenantUnitKind.Database);
        Assert.Contains("the CPU tied to databases in it may run high", database);
    }

    [Theory]
    [InlineData("abc", "abc", true)]
    [InlineData("ABC", "abc", true)]
    [InlineData("abc\n", "abc", false)]
    [InlineData("abc", "abc\n", false)]
    [InlineData("abc", "a_c", true)]
    [InlineData("ac", "a_c", false)]
    [InlineData("abbc", "a_c", false)]
    [InlineData("a.c", "a.c", true)]
    [InlineData("abc", "a.c", false)]
    [InlineData("a*c", "a*c", true)]
    [InlineData("aac", "a*c", false)]
    [InlineData("a(b", "a(b", true)]
    [InlineData("a[b]", "a[b]", true)]
    [InlineData("ab", "a[b]", false)]
    [InlineData("", "%", true)]
    [InlineData("anything", "%", true)]
    [InlineData("app.tenant_1", "app.%_1", true)]
    [InlineData("app.tenant_1", "%.tenant%", true)]
    [InlineData("app.tenant_1", "%x%", false)]
    [InlineData("abc", "%%c", true)]
    [InlineData("abc", "abc%", true)]
    [InlineData("abc", "abcd%", false)]
    public void MatchesPattern_IsLike_WholeName_PercentAnyRun_UnderscoreOneCharacter_EverythingElseLiteral(string name, string pattern, bool expected)
    {
        Assert.Equal(expected, TenantGrowthEngine.MatchesPattern(name, pattern));
    }

    [Fact]
    public void Database_WithTheListsUnset_AnswersExactlyAsBefore()
    {
        var dbs = FiveWithTempdb();
        var plain = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, Server(dbs), Counts(), AsOf, 2));
        var unit = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, Server(dbs), Counts(), AsOf, 2) { Unit = TenantUnitKind.Database, Include = null, Exclude = null });
        var everything = TenantGrowthEngine.Project(new TenantGrowthRequest(dbs, Server(dbs), Counts(), AsOf, 2) { Include = ["%"], Exclude = [] });

        foreach (var r in new[] { unit, everything })
        {
            Assert.Equal(plain.Tenant, r.Tenant);
            Assert.Equal(plain.UpperTenant, r.UpperTenant);
            Assert.Equal(plain.Share, r.Share);
            Assert.Equal(plain.Check, r.Check);
            Assert.Equal(plain.Cpu!.Multiplier, r.Cpu!.Multiplier);
            Assert.Equal(plain.Cpu.Sentence, r.Cpu.Sentence);
            Assert.Equal(plain.Storage!.Sentence, r.Storage!.Sentence);
            Assert.Null(r.Placed);
            Assert.Null(r.Storage.HostDatabase);
        }

        Assert.Null(plain.Placed);
        Assert.Equal("alpha", plain.Tenant!.DatabaseName);
        Assert.Equal(1.375, plain.Cpu!.Multiplier, 9);
        Assert.Contains("add 4.5% to the 12% tied to databases, ", plain.Cpu.Sentence);
        Assert.Contains("x the CPU tied to databases. At the busiest tenth, ", plain.Cpu.Sentence);
        Assert.Contains("the CPU not tied to a database with it, up to the highest CPU tied to databases the server has shown.", plain.Cpu.Sentence);
        Assert.StartsWith("The CPU tied to databases is ", plain.Share!.Sentence);
        Assert.Contains("Server CPU fitted against the CPU tied to databases on the quieter 80% of hours predicts", plain.Check!.Sentence);
        Assert.Contains("the median database by size", plain.Storage!.Sentence);
    }

    /// <summary>#11040: the CPU sentence for <paramref name="tenants"/> tenants like alpha (2.25%) on the 12% tied to databases, with
    /// charlie (3.75%) as the busiest tenth, over the 672 counted hours.</summary>
    private static string CpuSentence(TenantGrowthResult r, string who, string verb) => string.Create(
        System.Globalization.CultureInfo.InvariantCulture,
        $"{who} like the median tenant alpha (2.25% of today's CPUs each, over 672 counted hours) {verb} {r.Cpu!.Multiplier * 12 - 12:0.##}% to the 12% tied to databases, {r.Cpu.Multiplier:0.00}x the CPU tied to databases. At the busiest tenth, charlie at 3.75%, it is {r.Cpu.UpperMultiplier:0.00}x. The CPU projection takes it as its queries multiplier with the CPU tied to databases as the load, so CPU moves along the checked line, the CPU not tied to a database with it, up to the highest CPU tied to databases the server has shown.");

    [Fact]
    public void CpuSentence_ForOneTenant_SaysAdds()
    {
        var r = Run(FiveWithTempdb(), 1);

        Assert.Equal(1.1875, r.Cpu!.Multiplier, 9);
        Assert.Equal(CpuSentence(r, "1 tenant", "adds"), r.Cpu.Sentence);
        Assert.Contains(" adds 2.25% to the 12% tied to databases, ", r.Cpu.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void CpuSentence_ForTwoTenants_SaysAdd()
    {
        var r = Run(FiveWithTempdb(), 2);

        Assert.Equal(1.375, r.Cpu!.Multiplier, 9);
        Assert.Equal(CpuSentence(r, "2 tenants", "add"), r.Cpu.Sentence);
        Assert.Contains(" add 4.5% to the 12% tied to databases, ", r.Cpu.Sentence, StringComparison.Ordinal);
    }

    /// <summary>#11040: sizes of 1,000 to 5,000 MB, so the figures need a thousands separator, and the median growth (charlie's) of
    /// 3.333 MB a day, so it needs the hundredth. Size order: alpha, charlie, bravo, echo, delta. Growth order: bravo, delta, charlie,
    /// echo, alpha.</summary>
    private static TenantGrowthResult RunStorage(int tenants)
    {
        var sizes = new Dictionary<string, long> { ["alpha"] = 1_000, ["bravo"] = 3_000, ["charlie"] = 2_000, ["delta"] = 5_000, ["echo"] = 4_000 };
        var growths = new Dictionary<string, double> { ["alpha"] = 5, ["bravo"] = 1, ["charlie"] = 3.333, ["delta"] = 2, ["echo"] = 4 };
        return Run(Five.Select(d => Db(d.Name, d.Weight, size: sizes[d.Name] * Mb, growth: growths[d.Name] * Mb)).ToList(), tenants);
    }

    [Fact]
    public void StorageSentence_ForOneTenant_IsSingular_WithSeparatedMegabytes()
    {
        var storage = RunStorage(1).Storage!;

        Assert.Equal(1, storage.TenantsAdded);
        Assert.Equal(
            "1 tenant adds 3,000 MB now, like bravo, the median database by size (5,000 MB like delta, the database at the 90th percentile by size). It adds 3.33 MB a day of growth, like charlie, the median database by growth (5 MB a day like alpha, the database at the 90th percentile by growth).",
            storage.Sentence);
    }

    [Fact]
    public void StorageSentence_ForTwoTenants_IsPlural_WithSeparatedMegabytes()
    {
        var storage = RunStorage(2).Storage!;

        Assert.Equal(2, storage.TenantsAdded);
        Assert.Equal(
            "2 tenants add 6,000 MB now, like bravo, the median database by size (10,000 MB like delta, the database at the 90th percentile by size). They add 6.67 MB a day of growth, like charlie, the median database by growth (10 MB a day like alpha, the database at the 90th percentile by growth).",
            storage.Sentence);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void VolumeAdditions_CarryTheTenantCount_SoStorageNamesTheAddedDatabasesByIt(int tenants)
    {
        var storage = RunStorage(tenants).Storage!;

        Assert.Equal(tenants, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.Addition(storage)!.Databases);
        Assert.Equal(tenants, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.UpperAddition(storage)!.Databases);
    }

    [Theory]
    [InlineData(1, "It adds no growth, since bravo, the median database by growth, is not growing, at -1 MB a day")]
    [InlineData(2, "They add no growth, since bravo, the median database by growth, is not growing, at -1 MB a day")]
    public void StorageSentence_WithANegativeMedianGrowth_FollowsTheCount(int tenants, string expected)
    {
        var growths = new Dictionary<string, double> { ["alpha"] = -3, ["bravo"] = -1, ["charlie"] = 4, ["delta"] = -2, ["echo"] = 5 };
        var dbs = Five.Select(d => Db(d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: growths[d.Name] * Mb)).ToList();

        Assert.Contains(expected, Run(dbs, tenants).Storage!.Sentence, StringComparison.Ordinal);
    }

    /// <summary>#11040: the server's CPU sampled in only the last <paramref name="hours"/> hours before as_of, so only those are counted,
    /// for <paramref name="tenants"/> tenants.</summary>
    private static TenantGrowthResult RunCountedHours(int hours, int tenants = 1)
    {
        var dbs = FiveWithTempdb();
        return Run(dbs, tenants, server: Server(dbs, minutes: h => h >= AsOf.AddHours(-hours) ? 60 : 0));
    }

    [Fact]
    public void CheckAndShare_OverOneCountedHour_SayOneHour()
    {
        var r = RunCountedHours(1);

        Assert.Null(r.Cpu);
        Assert.Equal(
            "The tenant unit is not offered for CPU: only 1 hour has both server CPU and CPU tied to databases, and the check needs 24.",
            r.Check!.Sentence);
        Assert.Contains(" of server CPU over the 1 hour both measured.", r.Share!.Sentence, StringComparison.Ordinal);
        Assert.Equal(
            "The tenant is not offered for CPU: only 1 hour has both server CPU and CPU tied to databases, and the check needs 24.",
            PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.NotOfferedReason(r.CpuNotOfferedReason, 1));
    }

    [Fact]
    public void CheckAndShare_OverTwoCountedHours_SayHours()
    {
        var r = RunCountedHours(2);

        Assert.Null(r.Cpu);
        Assert.Equal(
            "The tenant unit is not offered for CPU: only 2 hours have both server CPU and CPU tied to databases, and the check needs 24.",
            r.Check!.Sentence);
        Assert.Contains(" of server CPU over the 2 hours both measured.", r.Share!.Sentence, StringComparison.Ordinal);
        Assert.Equal(
            "The tenant is not offered for CPU: only 2 hours have both server CPU and CPU tied to databases, and the check needs 24.",
            PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.NotOfferedReason(r.CpuNotOfferedReason, 1));
        // #11073: check.sentence reads in the same wording as cpu.reason, never "The tenant unit".
        Assert.Equal(
            "The tenants are not offered for CPU: only 2 hours have both server CPU and CPU tied to databases, and the check needs 24.",
            PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.CheckSentence(r.Check.Sentence, 2));
        Assert.Equal(
            "The schema is fine.",
            PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.CheckSentence("The schema is fine.", 2));
    }

    [Theory]
    [InlineData("Some other reason.", 1, "The tenant is not offered for CPU, because the tenant check did not pass. Some other reason.")]
    [InlineData("Some other reason.", 2, "The tenants are not offered for CPU, because the tenant check did not pass. Some other reason.")]
    [InlineData(null, 1, "The tenant is not offered for CPU, because the tenant check did not pass.")]
    [InlineData(null, 2, "The tenants are not offered for CPU, because the tenant check did not pass.")]
    public void NotOfferedReason_WithoutTheChecksOpening_FollowsTheCount(string? checkReason, int tenants, string expected)
    {
        Assert.Equal(expected, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.NotOfferedReason(checkReason, tenants));
    }

    /// <summary>#11040: the schema unit's placement floor at 49% placed gives a two-sentence reason, which reads as two sentences after
    /// the tenants' own opening.</summary>
    [Theory]
    [InlineData(1, "The tenant is not offered for CPU: ")]
    [InlineData(2, "The tenants are not offered for CPU: ")]
    public void NotOfferedReason_ForTheSchemaPlacementFloor_ReadsAsTwoSentences(int tenants, string opening)
    {
        var result = RunSchemas(FiveSchemas(), tenants, 15 / 0.49);

        Assert.Null(result.Cpu);
        Assert.Equal(
            opening + "49% of this server's statement CPU runs inside a procedure, trigger or function, under the 50% the check needs, so a schema's share cannot stand for its load. The other 51% runs outside any module the procedure stats count, mostly ad hoc and prepared statements.",
            PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.NotOfferedReason(result.CpuNotOfferedReason, tenants));
    }

    /// <summary>#11040: the CPU projection request for today's queries on the seeded server.</summary>
    private static CpuProjectionRequest Today(List<TenantDatabaseInput> dbs) => new(Server(dbs), Counts(), [], AsOf);

    [Theory]
    [InlineData(1, "The tenant is")]
    [InlineData(2, "The tenants are")]
    public void ApplyCpu_WhenTheCpuEnginesCheckFails_FollowsTheCount(int tenants, string subject)
    {
        // #11040: one load hour, so the CPU engine's own multiplier check has 1 hour and needs 24.
        var dbs = FiveWithTempdb();
        var r = Run(dbs, tenants);
        var oneHour = r with { Cpu = r.Cpu! with { LoadHours = r.Cpu.LoadHours.TakeLast(1).ToList() } };

        var (applied, notOffered) = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.ApplyCpu(oneHour, Today(dbs), tenants);

        Assert.Null(applied);
        Assert.Equal(
            $"{subject} not offered for CPU, because the CPU engine's own check on the CPU tied to databases did not pass. The queries multiplier is not offered: only 1 hour has both CPU and the CPU tied to databases, and the check needs 24.",
            notOffered);
    }

    [Theory]
    [InlineData(1, "The tenant asks", "it was")]
    [InlineData(2, "The tenants ask", "they were")]
    public void TenantsClamped_FollowsTheCount(int tenants, string asks, string was)
    {
        // #11040: every day's load is the same, so the highest load shown is the typical peak and the multiplier stops at 1.00x.
        var dbs = FiveWithTempdb();
        var r = Run(dbs, tenants);
        var (applied, _) = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.ApplyCpu(r, Today(dbs), tenants);
        Assert.NotNull(applied);
        Assert.True(applied.Clamped);

        var answer = new PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.TenantAnswer("ok", r, null, null, null);
        var list = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.CpuAssumptions(answer, applied, null, null, tenants);

        Assert.Equal(
            string.Create(System.Globalization.CultureInfo.InvariantCulture,
                $"{asks} {r.Cpu!.Multiplier:0.00}x the CPU tied to databases, past the highest load the server has shown, so {was} projected only to that edge, at {applied.Projection.QueriesMultiplierApplied:0.00}x."),
            list.Single(a => a.Key == "tenants_clamped").Sentence);
    }

    [Fact]
    public void TheCpuNode_RoundsTheMultipliersApplied_ToTheFourPlacesTheMultipliersShow()
    {
        // #11116: multiplier read 1.0499 while multiplier_applied beside it read 1.0498653187622666.
        var dbs = FiveWithTempdb();
        var r = Run(dbs, 2);
        var (applied, _) = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.ApplyCpu(r, Today(dbs), 2);
        Assert.NotNull(applied);
        var unrounded = applied with
        {
            Projection = applied.Projection with { QueriesMultiplierApplied = 1.0498653187622666 },
            Upper = applied.Upper with { QueriesMultiplierApplied = 1.2345678901234567 },
        };
        var answer = new PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.TenantAnswer("ok", r, null, null, null);

        var node = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.Node(answer, 2, null, unrounded, null, null, null);
        var cpu = System.Text.Json.JsonDocument.Parse(System.Text.Json.JsonSerializer.Serialize(node)).RootElement.GetProperty("cpu");

        Assert.Equal(1.0499, cpu.GetProperty("multiplier_applied").GetDouble());
        Assert.Equal(1.2346, cpu.GetProperty("upper_multiplier_applied").GetDouble());
    }

    [Theory]
    [InlineData(1, "The tenant is not offered for CPU: only 1 hour has both server CPU and CPU tied to databases, and the check needs 24. CPU is projected at today's queries. Storage does not use the tenant either: the storage projection was not made, as storage_note says.")]
    [InlineData(2, "The tenants are not offered for CPU: only 1 hour has both server CPU and CPU tied to databases, and the check needs 24. CPU is projected at today's queries. Storage does not use the tenants either: the storage projection was not made, as storage_note says.")]
    public void TenantsNotApplied_FollowsTheCount(int tenants, string expected)
    {
        var r = RunCountedHours(1, tenants);
        var answer = new PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.TenantAnswer("ok", r, null, null, null);
        string notOffered = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.NotOfferedReason(r.CpuNotOfferedReason, tenants);

        var list = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.CpuAssumptions(answer, null, notOffered, null, tenants);

        Assert.Equal(expected, list.Single(a => a.Key == "tenants_not_applied").Sentence);
    }

    [Theory]
    [InlineData(1, "The tenant is not offered for CPU: the window has no counted CPU hour, so CPU is not projected.")]
    [InlineData(2, "The tenants are not offered for CPU: the window has no counted CPU hour, so CPU is not projected.")]
    public void NoCpuHourTenantsReason_FollowsTheCount(int tenants, string expected)
    {
        Assert.Equal(expected, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTools.NoCpuHourTenantsReason(tenants));
    }

    [Theory]
    [InlineData(1, "The added schema's size and growth are spread on app's data files", "The added schema is taken to live in app, the database the tenant schemas live in. Neither the databases-per-instance limit nor a database's size against an Azure SQL Database objective's max size moves with it, so a cap the added schema grows app toward is not checked.")]
    [InlineData(2, "The added schemas' size and growth are spread on app's data files", "The added schemas are taken to live in app, the database the tenant schemas live in. Neither the databases-per-instance limit nor a database's size against an Azure SQL Database objective's max size moves with them, so a cap the added schemas grow app toward is not checked.")]
    public void SchemaAssumptions_FollowTheCount(int tenants, string split, string host)
    {
        var result = RunSchemas(FiveSchemas(), tenants, 20);

        var list = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.SchemaAssumptions(result, false, 1);

        Assert.StartsWith(split, list.Single(a => a.Key == "tenants_schema_file_split").Sentence, StringComparison.Ordinal);
        Assert.Equal(host, list.Single(a => a.Key == "tenants_schema_host_database").Sentence);
        Assert.Equal(tenants, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.DatabaseAddition(result.Storage)!.Schemas);
        Assert.Equal(tenants, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.UpperDatabaseAddition(result.Storage)!.Schemas);
    }

    [Theory]
    [InlineData(1, "2.25% of today's CPUs each, over 1 counted hour")]
    [InlineData(2, "2.25% of today's CPUs each, over 2 counted hours")]
    [InlineData(2160, "2.25% of today's CPUs each, over 2,160 counted hours")]
    public void CpuSentence_CountedHours_FollowTheirCount(int hours, string expected)
    {
        Assert.Equal(expected, TenantGrowthEngine.EachOverCountedHours(new TenantProfile("alpha", 2.25, hours)));
    }

    [Theory]
    [InlineData(1, "box runs PostgreSQL, which collects no SQL Server database CPU or file sizes, so the tenant was not applied and every section answers at today's queries. This is a permanent engine gap, not a collection outage.")]
    [InlineData(2, "box runs PostgreSQL, which collects no SQL Server database CPU or file sizes, so the tenants were not applied and every section answers at today's queries. This is a permanent engine gap, not a collection outage.")]
    public void EngineGapNote_FollowsTheCount(int tenants, string expected)
    {
        Assert.Equal(expected, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.EngineGapNote("box", "PostgreSQL", "database CPU or file sizes", tenants));
    }

    [Theory]
    [InlineData(1, "box is an Azure SQL Database, which has no user-configured Resource Governor workload groups, so the tenant was not applied and every section answers at today's queries. This is a permanent engine gap, not a collection outage.")]
    [InlineData(2, "box is an Azure SQL Database, which has no user-configured Resource Governor workload groups, so the tenants were not applied and every section answers at today's queries. This is a permanent engine gap, not a collection outage.")]
    public void AzureGroupNote_FollowsTheCount(int tenants, string expected)
    {
        Assert.Equal(expected, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.AzureGroupNote("box", tenants));
    }

    [Theory]
    [InlineData(1, "The tenant was not applied, so every section answers at today's queries: every resource_governor_stats run for box in the window (1200) failed on permissions, so no workload group CPU was read. The collector's login needs VIEW SERVER STATE to read the workload group stats, and on SQL Server 2022 and later VIEW SERVER PERFORMANCE STATE is enough.")]
    [InlineData(2, "The tenants were not applied, so every section answers at today's queries: every resource_governor_stats run for box in the window (1200) failed on permissions, so no workload group CPU was read. The collector's login needs VIEW SERVER STATE to read the workload group stats, and on SQL Server 2022 and later VIEW SERVER PERFORMANCE STATE is enough.")]
    public void GroupPermissionNote_FollowsTheCount(int tenants, string expected)
    {
        Assert.Equal(expected, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.GroupPermissionNote("box", 1200, tenants));
    }

    [Theory]
    [InlineData(1, "The tenant was not applied, so every section answers at today's queries: every resource_governor_stats run for box in the window (3) failed, logged as ERROR (3), so no workload group CPU was read. The collector ran, so its collection log names why.")]
    [InlineData(2, "The tenants were not applied, so every section answers at today's queries: every resource_governor_stats run for box in the window (3) failed, logged as ERROR (3), so no workload group CPU was read. The collector ran, so its collection log names why.")]
    public void GroupFailedRunsNote_FollowsTheCount(int tenants, string expected)
    {
        Assert.Equal(expected, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.GroupFailedRunsNote("box", 3, "ERROR (3)", tenants));
    }

    [Theory]
    [InlineData(1, true, "The tenant was not applied, because its read did not finish within 15 s, so every section answers at today's queries.")]
    [InlineData(2, true, "The tenants were not applied, because their read did not finish within 15 s, so every section answers at today's queries.")]
    [InlineData(1, false, "The tenant was not applied, because its read failed (InvalidOperationException), so every section answers at today's queries.")]
    [InlineData(2, false, "The tenants were not applied, because their read failed (InvalidOperationException), so every section answers at today's queries.")]
    public void ReadFailedNote_FollowsTheCount(int tenants, bool timedOut, string expected)
    {
        Assert.Equal(expected, PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.ReadFailedNote(tenants, timedOut, 15, nameof(InvalidOperationException)));
    }

    [Theory]
    [InlineData(1, "The tenant was not applied, so CPU is at today's queries.")]
    [InlineData(2, "The tenants were not applied, so CPU is at today's queries.")]
    public void TenantsNotApplied_WithNoNote_FollowsTheCount(int tenants, string expected)
    {
        var answer = new PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.TenantAnswer("failed", null, null, null, null);

        var list = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.CpuAssumptions(answer, null, null, null, tenants);

        Assert.Equal(expected, list.Single(a => a.Key == "tenants_not_applied").Sentence);
    }

    /// <summary>The five tenants with the two vendor-controlled databases, which carry the most CPU, beside them (#11071).</summary>
    private static List<TenantDatabaseInput> FiveWithVendorDatabases(bool flaggedSystem = false) =>
        Five.Select(d => Db(d.Name, d.Weight, size: d.Weight * 100 * Mb, growth: d.Weight * Mb))
            .Append(Db("rdsadmin", 6, system: flaggedSystem, size: 600 * Mb, growth: 6 * Mb))
            .Append(Db("gcloud_cloudsqladmin", 7, system: flaggedSystem, size: 700 * Mb, growth: 7 * Mb))
            .ToList();

    [Fact]
    public void The_vendor_controlled_databases_are_never_the_tenant_the_median_or_a_listed_tenant_and_keep_their_cpu_in_the_share()
    {
        /* #11071: rdsadmin and gcloud_cloudsqladmin are the cloud platform's own databases. As tenants they would make the seven weights
           1..7 and the median echo (4). Left out, the median of 1..5 is alpha (3), and their CPU counts toward the CPU tied to databases
           as a system database's does. */
        var dbs = FiveWithVendorDatabases();
        var result = Run(dbs, 2);
        Assert.Null(result.RefusalReason);
        Assert.Equal("alpha", result.Tenant!.DatabaseName);
        Assert.DoesNotContain(result.UpperTenant!.DatabaseName, PerformanceMonitor.Common.VendorControlledDatabase.Names);

        var flagged = Run(FiveWithVendorDatabases(flaggedSystem: true), 2);
        Assert.Equal(flagged.Share!.SharePercent, result.Share!.SharePercent);
        Assert.Equal(flagged.Tenant!.DatabaseName, result.Tenant.DatabaseName);
        Assert.Equal(flagged.Tenant.MeanCpuPercent, result.Tenant.MeanCpuPercent);

        var unmatched = Run(dbs, 2, "zulu");
        Assert.NotNull(unmatched.RefusalReason);
        Assert.DoesNotContain("rdsadmin", unmatched.RefusalReason);
        Assert.DoesNotContain("gcloud_cloudsqladmin", unmatched.RefusalReason);
    }

    [Theory]
    [InlineData("rdsadmin")]
    [InlineData("gcloud_cloudsqladmin")]
    public void A_template_naming_a_vendor_controlled_database_is_refused_as_the_platforms_own(string vendor)
    {
        // #11071: the template names the platform's own database, which is never a tenant, and the refusal does not call it a system database.
        var result = Run(FiveWithVendorDatabases(), 1, vendor);
        Assert.Null(result.Tenant);
        Assert.True(result.TemplateMismatch);
        Assert.Equal(
            $"The template database {vendor} is the cloud platform's own database, which is never a tenant, so it cannot stand for the tenants. The tenant databases are: alpha, bravo, charlie, delta, echo.",
            result.RefusalReason);
    }

    [Fact]
    public void A_schema_in_a_vendor_controlled_database_is_never_a_tenant_schema()
    {
        /* #11071: the dbo schema of rdsadmin carries the most module CPU. It is never a tenant, so the median of app's five schemas is
           app.alpha. A template in it and a database_name naming it are refused as the platform's own. */
        var schemas = FiveSchemas().Append(Schema("rdsadmin", "dbo", 9, size: 900 * Mb, growth: 9 * Mb)).Append(Schema("rdsadmin", "ops", 8)).ToList();
        var result = RunSchemas(schemas, 1, 40);
        Assert.Null(result.RefusalReason);
        Assert.Equal("app.alpha", result.Tenant!.DatabaseName);

        var template = RunSchemas(schemas, 1, 40, template: "rdsadmin.dbo");
        Assert.True(template.TemplateMismatch);
        Assert.Equal(
            "The template schema rdsadmin.dbo is in rdsadmin, the cloud platform's own database, and no schema in it is a tenant, so it cannot stand for the tenants. The tenant schemas are: app.alpha, app.bravo, app.charlie, app.delta, app.echo.",
            template.RefusalReason);

        var host = RunSchemas(schemas, 1, 40, host: "rdsadmin");
        Assert.Equal("rdsadmin is the cloud platform's own database, and no schema in it is a tenant, so there is no tenant schema to add more of.", host.RefusalReason);
    }

    [Fact]
    public void An_rds_read_whose_only_schemas_are_in_rdsadmin_names_rdsadmin_in_its_empty_note()
    {
        // #11071: with no database_name, the empty note names the platform's own database the schemas were read in, not only the system ones.
        var schemas = new List<TenantDatabaseInput> { Schema("rdsadmin", "dbo", 3, size: 300 * Mb), Schema("rdsadmin", "ops", 2) };
        var result = RunSchemas(schemas, 1, 40);
        Assert.Null(result.Tenant);
        Assert.Equal(
            "Every schema read is in a system database, in rdsadmin, the cloud platform's own database, or is sys, INFORMATION_SCHEMA or guest, so there is no tenant schema to add more of.",
            result.RefusalReason);
    }

    [Fact]
    public void A_schema_read_with_no_unit_whose_only_rows_are_rdsadmin_baselines_names_rdsadmin_not_an_unrun_collector()
    {
        /* #11071: no database_name, and the reads saw rows only in rdsadmin (procedure_stats baselines that count no CPU), so there is no
           unit at all. The collectors have run, so the reason names the platform's own database. */
        TenantGrowthResult RunNoUnit(string[] observed, DateTime? newestRun) =>
            TenantGrowthEngine.Project(new TenantGrowthRequest([], Server([]), Counts(), AsOf, 1)
            {
                Unit = TenantUnitKind.Schema,
                StatementCpuHours = Hours().Select(h => new TenantDatabaseCpuHour(h, Ms(20 * 0.5 * Factor(h)))).ToList(),
                ObservedHostDatabaseNames = observed,
                NewestIndexRunUtc = newestRun,
            });

        const string vendorNote = "Every schema read is in a system database, in rdsadmin, the cloud platform's own database, or is sys, INFORMATION_SCHEMA or guest, so there is no tenant schema to add more of.";
        Assert.Equal(vendorNote, RunNoUnit(["rdsadmin"], null).RefusalReason);
        Assert.Equal(vendorNote, RunNoUnit(["master", "rdsadmin"], AsOf.AddDays(-5)).RefusalReason);

        // Rows only in a system database are named the same way, with no vendor database in the sentence.
        Assert.Equal(
            "Every schema read is in a system database or is sys, INFORMATION_SCHEMA or guest, so there is no tenant schema to add more of.",
            RunNoUnit(["msdb"], null).RefusalReason);

        // A user database seen beside it keeps the reasons that do not call every schema a system or vendor one.
        Assert.Contains("The newest index usage collection is older", RunNoUnit(["rdsadmin", "stale"], AsOf.AddDays(-5)).RefusalReason);
    }

    [Fact]
    public void A_server_whose_only_other_database_is_a_vendor_database_names_it_in_the_no_tenant_reason()
    {
        // #11071: rdsadmin beside master is not a tenant, and the reason names it rather than saying the server has only the system databases.
        var rds = Run([Db("master", 1, system: true, size: 50 * Mb), Db("rdsadmin", 2, size: 200 * Mb)], 1);
        Assert.Null(rds.Tenant);
        Assert.Equal(
            "The server has no database other than the system databases and rdsadmin, the cloud platform's own database, which is never a tenant, so there is no tenant to add more of.",
            rds.RefusalReason);

        var both = Run([Db("master", 1, system: true), Db("rdsadmin", 2), Db("gcloud_cloudsqladmin", 3)], 1);
        Assert.Equal(
            "The server has no database other than the system databases and gcloud_cloudsqladmin and rdsadmin, the cloud platforms' own databases, which are never tenants, so there is no tenant to add more of.",
            both.RefusalReason);
    }
}
