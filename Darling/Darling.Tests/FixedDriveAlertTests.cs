/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#13309: the Volume Free Space alert on a fixed drive that holds no database files, whose total size is not known.</summary>
public sealed class FixedDriveAlertTests
{
    private const double Gb = 1024;

    private static AlertEngineTests.Harness Armed()
    {
        var h = new AlertEngineTests.Harness();
        h.Settings.LowDiskEnabled = true;
        return h;
    }

    private static VolumeFreeSpaceInfo Drive(double freeGb, string mount = "C:\\") =>
        new() { MountPoint = mount, SizeUnknown = true, FreeMb = freeGb * Gb };

    private static async Task SweepAsync(AlertEngineTests.Harness h, AlertEngine engine, params VolumeFreeSpaceInfo[] volumes)
    {
        h.Adapter.Volumes.Clear();
        h.Adapter.Volumes.AddRange(volumes);
        h.Now = h.Now.AddMinutes(6);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
    }

    [Fact]
    public async Task ADriveWithoutASize_AlertsOnItsFreeGb_ShowsNoPercent_AndResolves()
    {
        var h = Armed();
        var engine = h.Build();

        /* 6 GB is over the 5 GB threshold, and an unknown size is under no percent threshold. */
        await SweepAsync(h, engine, Drive(6));
        Assert.Empty(h.Deliverer.Outcomes);

        await SweepAsync(h, engine, Drive(3));
        var warning = Assert.Single(h.Deliverer.Outcomes);
        Assert.Null(warning.Severity);
        Assert.Equal(3, warning.NumericCurrentValue);
        Assert.Equal(5, warning.NumericThresholdValue);
        Assert.DoesNotContain("%", warning.CurrentValue);
        Assert.DoesNotContain("%", warning.ThresholdValue);
        Assert.DoesNotContain("%", warning.ShortMessage);
        Assert.DoesNotContain("%", warning.DetailText);
        Assert.DoesNotContain("NaN", warning.CurrentValue + warning.DetailText);

        /* The history surfaces format the stored number. A drive of known size keeps the metric's percent. */
        var stored = AlertContextSerializer.Serialize(warning.Context!);
        Assert.DoesNotContain("%", AlertContextSerializer.FormatHistoryValue(warning.MetricName, 3, stored));
        Assert.Contains("%", AlertContextSerializer.FormatHistoryValue(warning.MetricName, 3, "{}"));

        await SweepAsync(h, engine, Drive(1));
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);

        await SweepAsync(h, engine, Drive(20));
        Assert.Equal(EscalationSeed.VolumeFreeSpaceResolvedTitle, Assert.Single(h.Resolutions).Title);
    }

    [Fact]
    public async Task ADriveWithoutASize_AlertsAgain_OnlyWhenATenthOfTheToldFreeSpaceIsGone()
    {
        var h = Armed();
        var engine = h.Build();

        await SweepAsync(h, engine, Drive(4));
        await SweepAsync(h, engine, Drive(4));
        await SweepAsync(h, engine, Drive(3.7));
        Assert.Single(h.Deliverer.Outcomes);

        await SweepAsync(h, engine, Drive(3.5));
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* A full drive cannot fall further. */
        await SweepAsync(h, engine, Drive(0));
        await SweepAsync(h, engine, Drive(0));
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AnExcludedDriveWithoutASize_DoesNotAlert()
    {
        var h = Armed();
        h.Settings.ExcludedVolumesList.Add("c:");

        await SweepAsync(h, h.Build(), Drive(1));

        Assert.Empty(h.Deliverer.Outcomes);
    }

    /// <summary>The alert is graded by the critical one of the two, whichever kind it is, and names it.</summary>
    [Theory]
    [InlineData(1, 102_400, 8_192, "C:")]           /* the drive is critical, the volume has 8 GB (8%) */
    [InlineData(3, 4_194_304, 40_960, "D:")]        /* the volume is critical at 1%, the drive has less free */
    public async Task ADriveBesideAVolume_NeitherHidesTheOthersCriticalGrade(double driveGb, double totalMb, double freeMb, string named)
    {
        var h = Armed();

        await SweepAsync(h, h.Build(), new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = totalMb, FreeMb = freeMb }, Drive(driveGb));

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.StartsWith(named, fired.CurrentValue);
        Assert.Equal(2, fired.Context!.Incidents!.Select(i => i.DedupKey).Distinct().Count());
    }

    /// <summary>A drive that is not read any more did not recover, so the resolution names it. One that was read is not named.</summary>
    [Fact]
    public async Task ADriveThatIsNoLongerRead_IsNamedInTheResolution()
    {
        var h = Armed();
        var engine = h.Build();
        var healthy = new VolumeFreeSpaceInfo { MountPoint = "D:\\", TotalMb = 1000 * Gb, FreeMb = 500 * Gb };

        await SweepAsync(h, engine, Drive(3), healthy);
        await SweepAsync(h, engine, healthy);
        Assert.Contains("C:\\", Assert.Single(h.Resolutions).Message);

        await SweepAsync(h, engine, Drive(3), healthy);
        await SweepAsync(h, engine, Drive(20), healthy);
        Assert.DoesNotContain("C:\\", h.Resolutions[1].Message);
    }

    /// <summary>C: goes unread while D: stays low, or gets worse and fires again. When D: recovers, C: is still named.</summary>
    [Theory]
    [InlineData(3)]
    [InlineData(1)]
    public async Task ADriveThatIsNoLongerRead_IsStillNamed_WhenAnotherKeptTheAlertOpen(double otherFreeGb)
    {
        var h = Armed();
        var engine = h.Build();
        var healthy = new VolumeFreeSpaceInfo { MountPoint = "E:\\", TotalMb = 1000 * Gb, FreeMb = 500 * Gb };

        await SweepAsync(h, engine, Drive(3), Drive(3, "D:\\"), healthy);
        await SweepAsync(h, engine, Drive(otherFreeGb, "D:\\"), healthy);
        await SweepAsync(h, engine, Drive(20, "D:\\"), healthy);

        var message = Assert.Single(h.Resolutions).Message;
        Assert.Contains("C:\\", message);
        Assert.DoesNotContain("D:\\", message);
    }

    [Fact]
    public async Task ADriveThatGetsItsFirstDatabaseFile_IsTheSameOpenProblem()
    {
        var h = Armed();
        var engine = h.Build();

        await SweepAsync(h, engine, Drive(3));
        await SweepAsync(h, engine, new VolumeFreeSpaceInfo { MountPoint = "C:\\", TotalMb = 100 * Gb, FreeMb = 3.2 * Gb });

        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.Resolutions);
    }
}
