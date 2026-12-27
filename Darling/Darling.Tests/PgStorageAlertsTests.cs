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
using System.Text.Json;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12274: the PostgreSQL low storage alert, judged without a store. The bars are the shared Low Disk knobs, the excluded list is the shared one, a volume with no honest percent is judged on GB
/// alone, and the read says which source it came from so Aurora's local storage is never taken for the cluster volume.
/// </summary>
public sealed class PgStorageAlertsTests
{
    private const long Gb = 1024L * 1024 * 1024;
    private static readonly DateTime s_at = new(2026, 12, 20, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>The shipped Low Disk knobs: 10 percent, 5 GB, critical at 3 percent or 2 GB.</summary>
    private static readonly PostgresStorageBars s_bars = new(10, 5, 3, 2, null);

    private static PostgresStorageVolume Mount(string path, long totalGb, long freeBytes) =>
        new(path, freeBytes, totalGb * Gb, (double)freeBytes / (totalGb * Gb) * 100, PostgresStorageSources.HostStats);

    private static PostgresStorageRead Read(params PostgresStorageVolume[] volumes) => new(PostgresReadStatus.Ok, s_at, volumes);

    [Fact]
    public void ASelfHostedVolumeUnderThePercentBar_IsWarning_AndUnderTheCriticalBarIsCritical()
    {
        var warning = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/data", 1000, 80 * Gb)), s_bars));
        Assert.Equal(AlertSeverityLevel.Warning, warning.Severity);
        Assert.Equal("/data", warning.Subject);
        Assert.Equal(PostgresAlertEvaluator.StorageLowMetric, warning.MetricName);
        Assert.Contains("Never delete files from pg_wal", warning.ShortMessage, StringComparison.Ordinal);

        var critical = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/data", 1000, 25 * Gb)), s_bars));
        Assert.Equal(AlertSeverityLevel.Critical, critical.Severity);

        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/data", 1000, 300 * Gb)), s_bars));
    }

    [Fact]
    public void ASelfHostedVolumeUnderTheGbBar_IsLow_EvenWhenItsPercentIsFine()
    {
        var small = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/pgwal", 20, 4 * Gb)), s_bars));
        Assert.Equal(AlertSeverityLevel.Warning, small.Severity);

        var crit = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/pgwal", 20, 1 * Gb)), s_bars));
        Assert.Equal(AlertSeverityLevel.Critical, crit.Severity);
    }

    [Fact]
    public void AZeroedKnob_TurnsItsDimensionOff_AsItDoesForTheSqlServerAlert()
    {
        var percentOff = s_bars with { WarningPercent = 0 };
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/data", 1000, 80 * Gb)), percentOff));
        Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/data", 1000, 4 * Gb)), percentOff));

        var gbOff = s_bars with { WarningGb = 0 };
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(Read(Mount("/pgwal", 20, 4 * Gb)), gbOff with { CriticalGb = 0 }));
    }

    [Fact]
    public void AnExcludedVolume_NeverPages_WhateverItsFreeSpace_AndTheMatchIsTheSharedRule()
    {
        var bars = s_bars with { ExcludedVolumes = ["/scratch/", "/PGWAL"] };
        var read = Read(Mount("/scratch", 100, 1 * Gb), Mount("/pgwal", 20, 1 * Gb), Mount("/scratch/data", 100, 1 * Gb), Mount("/data", 1000, 25 * Gb));

        var subjects = PostgresAlertEvaluator.EvaluateStorage(read, bars).Select(f => f.Subject).Order(StringComparer.Ordinal).ToList();
        Assert.Equal(["/data", "/scratch/data"], subjects);
    }

    [Fact]
    public void ARdsVolumeWithAnAllocatedSize_PagesOnPercent_AndTheGbFloorIsTheConstant()
    {
        /* 40 GB free of 500 GB is 8 percent: over the 10 GB floor, so only the percent bar can page it. */
        var rds = new PostgresStorageVolume("RDS storage (db1)", 40 * Gb, 500 * Gb, 8, PostgresStorageSources.Rds);
        var finding = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(rds), s_bars));
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);

        /* 3 percent free of 500 GB is 15 GB: Critical on percent alone. */
        var critical = rds with { FreeBytes = 15 * Gb, FreePercent = 3 };
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(critical), s_bars)).Severity);

        /* The shared 5 GB knob is not the floor of a managed volume: 8 GB free of 5000 GB is 0.16 percent and pages, 8 GB free with no size is under the 10 GB floor. */
        Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(rds with { FreeBytes = 8 * Gb, TotalBytes = 5000 * Gb, FreePercent = 8.0 / 5000 * 100 }), s_bars));
    }

    [Fact]
    public void ACriticalGbBarAboveTheManagedFloor_StillPagesCritical_WithoutWarningFirst()
    {
        /* diskCriticalFreeGb 20 is above the 10 GB managed floor: 15 GB free is under the critical bar, so it pages Critical (#12314). 25 GB free is over both. */
        var bars = s_bars with { CriticalGb = 20 };
        var rds = new PostgresStorageVolume("RDS storage (db1)", 15 * Gb, null, null, PostgresStorageSources.Rds);
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(rds), bars)).Severity);
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(Read(rds with { FreeBytes = 25 * Gb }), bars));

        var aurora = new PostgresStorageVolume("Aurora local storage (w1)", 15 * Gb, null, null, PostgresStorageSources.AuroraLocal);
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(aurora), bars)).Severity);
    }

    [Fact]
    public void AnRdsVolumeWithAutoscalingOn_IsJudgedOnTheGbFloorOnly_NeverOnPercent()
    {
        var autoscaling = new PostgresStorageVolume("RDS storage (db1)", 40 * Gb, null, null, PostgresStorageSources.Rds);
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(Read(autoscaling), s_bars));

        var under = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(autoscaling with { FreeBytes = 9 * Gb }), s_bars));
        Assert.Equal(AlertSeverityLevel.Warning, under.Severity);
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(autoscaling with { FreeBytes = 2 * Gb }), s_bars)).Severity);
    }

    [Fact]
    public void AuroraLocalStorageUnderTheFloor_IsLow_AndTheTextNamesLocalStorageNotTheClusterVolume()
    {
        var local = new PostgresStorageVolume("Aurora local storage (writer-1)", 6 * Gb, null, null, PostgresStorageSources.AuroraLocal);
        var finding = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(local), s_bars));
        Assert.Contains("local storage", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("not the cluster volume", finding.ShortMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_wal", finding.ShortMessage, StringComparison.Ordinal);

        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(Read(local with { FreeBytes = 60 * Gb }), s_bars));
    }

    [Fact]
    public void AReadThatDidNotAnswer_FindsNothing_WhateverItCarries()
    {
        var volumes = new List<PostgresStorageVolume> { Mount("/data", 1000, 1 * Gb) };
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(new PostgresStorageRead(PostgresReadStatus.Precondition, null, volumes), s_bars));
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(new PostgresStorageRead(PostgresReadStatus.NoSample, null, volumes), s_bars));
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(null, s_bars));
    }

    [Fact]
    public void ThePreconditionStatuses_AreTheCollectorsMissingExtensionAndMissingGrant_AndNothingElse()
    {
        Assert.True(DarlingPostgresAlertReadAdapter.IsStoragePrecondition("EXTENSION_MISSING"));
        Assert.True(DarlingPostgresAlertReadAdapter.IsStoragePrecondition("PERMISSIONS"));
        Assert.False(DarlingPostgresAlertReadAdapter.IsStoragePrecondition("SUCCESS"));
        Assert.False(DarlingPostgresAlertReadAdapter.IsStoragePrecondition("ERROR"));
        Assert.False(DarlingPostgresAlertReadAdapter.IsStoragePrecondition(null));
    }

    private static DarlingPgInstanceEventsReader.PgInstanceSignalRow Signal(string source, string metric, double value, DateTime at) =>
        new(source, metric, value, "bytes", at);

    [Fact]
    public void RdsStorage_TakesItsPercentFromTheStoredAllocatedSize_NotWhenAutoscalingIsOn_AndNotFromAStaleSample()
    {
        var floor = s_at.AddMinutes(-30);
        var free = Signal("db1", "FreeStorageSpace", 40 * (double)Gb, s_at);
        var allocated = Signal("db1", "AllocatedStorage", 500 * (double)Gb, s_at.AddHours(-20));

        var fixedSize = Assert.Single(DarlingPostgresAlertReadAdapter.GradeCloudStorage([free, allocated], floor).Volumes);
        Assert.Equal(8, fixedSize.FreePercent!.Value, 3);
        Assert.Equal(PostgresStorageSources.Rds, fixedSize.Source);

        var growing = Assert.Single(DarlingPostgresAlertReadAdapter.GradeCloudStorage([free, allocated, Signal("db1", "MaxAllocatedStorage", 1000 * (double)Gb, s_at.AddHours(-20))], floor).Volumes);
        Assert.Null(growing.FreePercent);
        Assert.Null(growing.TotalBytes);

        var unknown = Assert.Single(DarlingPostgresAlertReadAdapter.GradeCloudStorage([free], floor).Volumes);
        Assert.Null(unknown.FreePercent);

        var stale = DarlingPostgresAlertReadAdapter.GradeCloudStorage([Signal("db1", "FreeStorageSpace", 1 * (double)Gb, s_at.AddHours(-3)), allocated], floor);
        Assert.Equal(PostgresReadStatus.NoSample, stale.Status);
    }

    [Fact]
    public void AzureStorage_TakesItsPercentFromAUsedReadingNearTheFreeOne_AndHasNoneOtherwise()
    {
        var floor = s_at.AddMinutes(-30);
        var free = Signal("srv", "storage_free", 40 * (double)Gb, s_at);

        var paired = Assert.Single(DarlingPostgresAlertReadAdapter.GradeCloudStorage(
            [free, Signal("srv", "storage_used", 460 * (double)Gb, s_at.AddMinutes(-15)), Signal("other", "storage_used", 1 * (double)Gb, s_at)], floor).Volumes);
        Assert.Equal(PostgresStorageSources.Azure, paired.Source);
        Assert.Equal("Azure storage (srv)", paired.Volume);
        Assert.Equal(500 * Gb, paired.TotalBytes);
        Assert.Equal(8, paired.FreePercent!.Value, 3);

        var apart = Assert.Single(DarlingPostgresAlertReadAdapter.GradeCloudStorage([free, Signal("srv", "storage_used", 460 * (double)Gb, s_at.AddMinutes(-16))], floor).Volumes);
        Assert.Null(apart.FreePercent);
        Assert.Equal(40 * Gb, apart.FreeBytes);
    }

    [Theory]
    [InlineData(10)]
    [InlineData(0)]
    public void AnAzureServerAtItsReadOnlyPoint_AlwaysPages_WhateverTheWarningPercent(int warningPercent)
    {
        var bars = new PostgresStorageBars(warningPercent, 0, 0, 0, null);
        var large = new PostgresStorageVolume("Azure storage (srv)", 100 * Gb, 2000 * Gb, 5, PostgresStorageSources.Azure);

        var finding = Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(large), bars));
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);
        Assert.Single(PostgresAlertEvaluator.EvaluateStorage(Read(large with { FreeBytes = 5 * Gb, TotalBytes = 32 * Gb, FreePercent = 5 / 32d * 100 }), bars));
        Assert.Empty(PostgresAlertEvaluator.EvaluateStorage(Read(large with { FreeBytes = 220 * Gb, FreePercent = 11 }), bars));
    }

    [Fact]
    public void ALeftoverMaxAllocatedStorageRow_OlderThanTheAllocatedSize_IsNotAutoscaling_AndTheVolumeGetsItsPercent()
    {
        /* The ingestor stores MaxAllocatedStorage only while autoscaling is on, so a row older than the newest AllocatedStorage row is left over from before it was turned off (#12314). */
        var floor = s_at.AddMinutes(-30);
        var free = Signal("db1", "FreeStorageSpace", 40 * (double)Gb, s_at);
        var leftover = Signal("db1", "MaxAllocatedStorage", 1000 * (double)Gb, s_at.AddHours(-5));
        var allocated = Signal("db1", "AllocatedStorage", 500 * (double)Gb, s_at.AddHours(-1));

        var volume = Assert.Single(DarlingPostgresAlertReadAdapter.GradeCloudStorage([free, allocated, leftover], floor).Volumes);
        Assert.Equal(8, volume.FreePercent!.Value, 3);
    }

    [Fact]
    public void AuroraStorage_IsItsLocalStorageOnly_AndANewestSampleIsTheFreshestPoint()
    {
        var read = DarlingPostgresAlertReadAdapter.GradeCloudStorage(
            [Signal("writer-1", "FreeLocalStorage", 5 * (double)Gb, s_at.AddMinutes(-4)), Signal("writer-1", "ReplicaLag", 2, s_at)], s_at.AddMinutes(-30));
        var volume = Assert.Single(read.Volumes);
        Assert.Equal(PostgresStorageSources.AuroraLocal, volume.Source);
        Assert.Null(volume.FreePercent);
        Assert.Equal(s_at.AddMinutes(-4), read.NewestSampleUtc);
    }

    private static string Disks(params (string Mount, string Fs, long TotalGb, long FreeGb)[] mounts) =>
        JsonSerializer.Serialize(mounts.Select(m => new Dictionary<string, object>
        {
            ["mount"] = m.Mount, ["fs_type"] = m.Fs, ["total_bytes"] = m.TotalGb * Gb, ["free_bytes"] = m.FreeGb * Gb,
        }));

    [Fact]
    public void HostVolumes_AreTheDataDirectoryAndTheRealMounts_NotPseudoBootNetworkOrBindMountDuplicates()
    {
        var disks = Disks(
            ("/data", "ext4", 1000, 500), ("/pgwal", "xfs", 200, 20), ("/boot", "ext4", 1, 0), ("/mnt/backup", "nfs4", 5000, 10),
            ("/run", "tmpfs", 8, 0), ("/etc/hosts", "ext4", 1000, 500), ("/var/lib/pgdata", "ext4", 1000, 500));

        var read = DarlingPostgresAlertReadAdapter.GradeHostStorage(s_at, "/data", 1000.0 * Gb, 500.0 * Gb, disks);

        Assert.Equal(PostgresReadStatus.Ok, read.Status);
        Assert.Equal(["/data", "/pgwal"], read.Volumes.Select(v => v.Volume).Order(StringComparer.Ordinal).ToArray());
        Assert.All(read.Volumes, v => Assert.Equal(PostgresStorageSources.HostStats, v.Source));
        Assert.Equal(10, read.Volumes.Single(v => v.Volume == "/pgwal").FreePercent!.Value, 3);
    }

    [Fact]
    public void AHostRowWithOnlyTheDataDirectoryReading_StillGradesIt_AndOneWithNoDiskFigureIsNoSample()
    {
        var onlyData = DarlingPostgresAlertReadAdapter.GradeHostStorage(s_at, "/data", 100.0 * Gb, 50.0 * Gb, null);
        Assert.Equal("/data", Assert.Single(onlyData.Volumes).Volume);

        Assert.Equal(PostgresReadStatus.NoSample, DarlingPostgresAlertReadAdapter.GradeHostStorage(s_at, null, null, null, null).Status);
    }
}
