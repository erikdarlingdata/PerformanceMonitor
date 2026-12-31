using System.Linq;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>The Aurora and RDS cost rules at their thresholds.</summary>
public sealed class PgAwsCostFiguresTests
{
    private const string Name63 = "a23456789012345678901234567890123456789012345678901234567890123";

    private static PgAwsCpuFacts Cpu(double cpuP95 = 50, double? reclaimable = 0.6, long maxLow = 0, long minHigh = 0, double minHighCpu = 10,
        double capacityP10 = 2, double days = 7, long samples = 10080) =>
        new(days, samples, cpuP95, reclaimable, samples, maxLow, minHigh, minHighCpu, capacityP10, samples);

    private static string[] Serverless(PgAwsCpuFacts facts, double min = 4, double max = 16) =>
        PgAwsCostFigures.Serverless(facts, min, max).Rows.Select(r => r.Severity).ToArray();

    private static string? Size(PgAwsCpuFacts facts, bool aurora = false, string cls = "db.r6g.large") =>
        PgAwsCostFigures.InstanceSize(facts, "db-1", cls, aurora).Row?.Severity;

    [Fact]
    public void SevenDaysAndEightyPercent_AreTheFloorForAnAnswer()
    {
        Assert.Equal("Needs 7 days of data and has 6.9, so there is no answer yet.", PgAwsCostFigures.NotEnough(6.99, 100));
        Assert.Equal("Only 79% of the window was collected and 80% is needed.", PgAwsCostFigures.NotEnough(7, 79.9));
        Assert.Null(PgAwsCostFigures.NotEnough(7, 80));
        Assert.Equal(PgAwsCostFigures.Unavailable, PgAwsCostFigures.InstanceSize(Cpu(cpuP95: 90, samples: 8063), "db-1", "db.r6g.large", false).Check.Status);
        Assert.Equal("High", Size(Cpu(cpuP95: 90, samples: 8064)));
    }

    [Fact]
    public void ServerlessMaximumLow_NeedsOnePercentOfMinutes_AndAHighMaximumIsNeverAFinding()
    {
        Assert.Empty(Serverless(Cpu(maxLow: 100)));
        Assert.Equal(["High"], Serverless(Cpu(maxLow: 101)));
        Assert.Empty(Serverless(Cpu(), max: 256));
    }

    [Fact]
    public void ServerlessMinimumHigh_NeedsHalfTheMinutes_QuietCpu_AndAMinimumOverTwo()
    {
        Assert.Empty(Serverless(Cpu(minHigh: 5039, capacityP10: 4)));
        Assert.Equal(["Medium"], Serverless(Cpu(minHigh: 5040, capacityP10: 4)));
        Assert.Empty(Serverless(Cpu(minHigh: 5040, capacityP10: 4, minHighCpu: 30)));
        Assert.Empty(Serverless(Cpu(minHigh: 5040), min: 2));
    }

    [Fact]
    public void ServerlessMinimumLow_NeedsATenthPercentileOverFourTimesTheMinimum()
    {
        Assert.Empty(Serverless(Cpu(capacityP10: 16)));
        var row = Assert.Single(PgAwsCostFigures.Serverless(Cpu(capacityP10: 17), 4, 32).Rows);
        Assert.Contains(" 8.5 ACU", row.Detail);

        var stepped = Assert.Single(PgAwsCostFigures.Serverless(Cpu(capacityP10: 4.3), 0.5, 32).Rows);
        Assert.Contains(" 2.5 ACU", stepped.Detail);
    }

    [Fact]
    public void InstanceSize_Thresholds_AndAuroraNeverReadsLowMemoryAsSmall()
    {
        Assert.Null(Size(Cpu(cpuP95: 79.9)));
        Assert.Equal("High", Size(Cpu(cpuP95: 80)));
        Assert.Equal("High", Size(Cpu(reclaimable: 0.099)));
        Assert.Null(Size(Cpu(reclaimable: 0.10)));
        Assert.Null(Size(Cpu(reclaimable: 0.05), aurora: true));
        Assert.Null(Size(Cpu(cpuP95: 30)));
        Assert.Equal("Medium", Size(Cpu(cpuP95: 29.9, reclaimable: 0.50)));
        Assert.Equal("Low", Size(Cpu(cpuP95: 29.9, reclaimable: 0.49)));
        Assert.Null(Size(Cpu(cpuP95: 10), cls: "db.t4g.large"));
    }

    private static PgAwsReaderFacts Reader(string name, double connections = 1, double cpu = 5, double days = 7) =>
        new(name, days, 2016, connections, cpu);

    [Fact]
    public void IdleReaders_KeepOneForFailover_AndAnOnlyReaderIsLow()
    {
        Assert.Empty(PgAwsCostFigures.Readers([Reader("r1", connections: 2.1), Reader("r2", cpu: 30)], aurora: true).Rows);
        var one = PgAwsCostFigures.Readers([Reader("r1", connections: 2), Reader("r2", connections: 9)], aurora: true);
        Assert.Equal("Medium", Assert.Single(one.Rows).Severity);
        var all = PgAwsCostFigures.Readers([Reader("r1", connections: 0), Reader("r2", connections: 2)], aurora: true);
        Assert.Contains("Reader r1 ", Assert.Single(all.Rows).Finding);
        Assert.Equal("Low", Assert.Single(PgAwsCostFigures.Readers([Reader("r1")], aurora: true).Rows).Severity);
        Assert.Equal(PgAwsCostFigures.Unavailable, PgAwsCostFigures.Readers([Reader("r1", days: 6.9)], aurora: true).Check.Status);
    }

    private static PgAwsIoFacts Io(double operationsPerPeriod = 1000, double days = 10, long periods = 2880) =>
        new(days, periods, operationsPerPeriod * periods);

    [Fact]
    public void BilledIo_IsInformationOnly_AndNamesTheBreakEvenPrice()
    {
        var priced = PgAwsCostFigures.Io(Io(), "aurora", 1000);
        /* 1,000 operations per period is 8.64 million per 30 days, and a quarter of $1,000 over that is $28.94. */
        Assert.Equal(PgAwsCostFigures.Info, priced.Status);
        Assert.Contains("8.6 million", priced.Message);
        Assert.Contains("$28.94", priced.Message);

        Assert.Equal(PgAwsCostFigures.Info, PgAwsCostFigures.Io(Io(), "aurora", 0).Status);
        Assert.Equal(PgAwsCostFigures.Info, PgAwsCostFigures.Io(Io(), "aurora-iopt1", 1000).Status);
        Assert.Equal(PgAwsCostFigures.Unavailable, PgAwsCostFigures.Io(new PgAwsIoFacts(0, 0, 0), "aurora-iopt1", 1000).Status);
        Assert.Equal(PgAwsCostFigures.Unavailable, PgAwsCostFigures.Io(Io(), null, 1000).Status);
        Assert.Equal(PgAwsCostFigures.Unavailable, PgAwsCostFigures.Io(Io(periods: 2303), "aurora", 1000).Status);
    }

    [Fact]
    public void ScreenLines_NameAnOkCheck_OnlyBesideACheckWithALineOfItsOwn()
    {
        var ok = new PgAwsCostCheck(PgAwsCostFigures.ServerlessCheck, PgAwsCostFigures.Ok, null, 7, 100);
        var finding = new PgAwsCostCheck(PgAwsCostFigures.ClassCheck, PgAwsCostFigures.Finding, null, 7, 100);
        PgAwsCostCheck Short(string check) => new(check, PgAwsCostFigures.Unavailable, "Too little data.", 7, 50);

        Assert.Equal(
            ["I/O: Too little data.", "Serverless capacity: no saving found.", "Idle readers: Too little data."],
            PgAwsCostFigures.ScreenLines([Short(PgAwsCostFigures.IoCheck), ok, Short(PgAwsCostFigures.ReadersCheck)]));
        Assert.Empty(PgAwsCostFigures.ScreenLines([ok, finding]));
    }

    [Fact]
    public void EveryText_StaysShortAtALongName()
    {
        var rows = new[]
        {
            PgAwsCostFigures.InstanceSize(Cpu(reclaimable: 0.05), Name63, "db.r6g.large", false).Row!,
            PgAwsCostFigures.InstanceSize(Cpu(cpuP95: 10), Name63, "db.r6g.large", false).Row!,
            PgAwsCostFigures.InstanceSize(Cpu(cpuP95: 10, reclaimable: 0.2), Name63, "db.r6g.large", false).Row!,
            PgAwsCostFigures.Readers([Reader(Name63)], aurora: true).Rows[0],
            PgAwsCostFigures.Readers([Reader(Name63, connections: 0), Reader("r2", connections: 2)], aurora: true).Rows[0],
            PgAwsCostFigures.Readers([Reader(Name63)], aurora: false).Rows[0],
        }.Concat(PgAwsCostFigures.Serverless(Cpu(maxLow: 10080, minHigh: 10080, capacityP10: 200), 16, 256).Rows).ToArray();

        Assert.All(rows, r =>
        {
            Assert.True(r.Finding.Length < 160, r.Finding);
            Assert.True(r.Detail.Length < 160, r.Detail);
        });
    }
}
