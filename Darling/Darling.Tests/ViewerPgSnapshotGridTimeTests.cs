/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4966: the PostgreSQL latest-state grids (Extensions, Server Config, Buffer Usage, Replication Slots, Index Bloat,
/// Predicate Stats) show their snapshot time as a column, in the display zone, to the second. The reader rows carry naive
/// UTC; the display row words it and keeps the instant beside it for sorting. The XAML side (column present, sortable) is
/// pinned in <see cref="ViewerGridTimeColumnSortMemberTests"/>.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerPgSnapshotGridTimeTests
{
    private static readonly DateTime Utc = new(2026, 7, 4, 15, 30, 45, DateTimeKind.Unspecified);

    private static void InZone(Action body)
    {
        var mode = ViewerTimeHelper.CurrentDisplayMode;
        var clock = ViewerTimeHelper.ActiveServerClock;
        var culture = CultureInfo.CurrentCulture;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            ViewerTimeHelper.ActiveServerClock = ServerClock.Resolve("Eastern Standard Time", -300);
            CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
            body();
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = mode;
            ViewerTimeHelper.ActiveServerClock = clock;
            CultureInfo.CurrentCulture = culture;
        }
    }

    private const string Expected = "2026-07-04 11:30:45";

    [Fact]
    public void ExtensionCaptureTime_IsTheDisplayZone_ToTheSecond_AndKeepsTheUtcInstant()
    {
        InZone(() =>
        {
            var row = PgDisplay.Extension(new DarlingPgExtensionAvailabilityReader.PgExtensionRow(
                "appdb", "pg_stat_statements", "installed", "1.10", "1.10", true, "c", Utc));
            Assert.Equal(Expected, row.CaptureTime);
            Assert.Equal(Utc, row.CaptureTimeUtc);
            Assert.Equal("pg_stat_statements", row.ExtensionName);
        });
    }

    [Fact]
    public void ServerConfigCollectionTime_IsTheDisplayZone_ToTheSecond_AndKeepsTheUtcInstant()
    {
        InZone(() =>
        {
            var row = PgDisplay.ServerConfig(new DarlingPgServerConfigReader.PgConfigRow(
                "work_mem", "64MB", "kB", "c", "user", "configuration file", "4096", "4096", null, 0, false, "d", false, Utc));
            Assert.Equal(Expected, row.CollectionTime);
            Assert.Equal(Utc, row.CollectionTimeUtc);
            Assert.Equal("work_mem", row.Name);
            Assert.Equal("reload", row.ChangeNeeds);
            Assert.Equal("No", row.PendingRestart);
        });
    }

    [Theory]
    [InlineData(1L, "1 capture")]
    [InlineData(2L, "2 captures")]
    public void ABlockingRoot_CountsItsCaptures(long samples, string expected)
    {
        var row = PgDisplay.Chain(new DarlingPgBlockingReader.PgBlockingChainRow(
            Utc, 1, 10, ["app"], null, null, "active", null, false, 0, 0, 1, 1, 1, 0, null, samples, false, false));

        Assert.Equal((expected, samples), (row.SamplesAsRoot, row.SamplesAsRootSort!.Value));
    }

    [Fact]
    public void BufferUsageCaptureTime_IsTheDisplayZone_ToTheSecond_AndKeepsTheUtcInstant()
    {
        InZone(() =>
        {
            var row = PgDisplay.BufferUsage(new DarlingPgBufferUsageReader.PgBufferUsageRow(
                "appdb", "t", "r", 10, 1, 2.5, 100, 50, 10.0, 10.0, Utc));
            Assert.Equal(Expected, row.CaptureTime);
            Assert.Equal(Utc, row.CaptureTimeUtc);
            Assert.Equal(100, row.PoolBuffersTotal);
        });
    }

    [Fact]
    public void PredicateStatCaptureTime_IsTheDisplayZone_ToTheSecond_AndKeepsTheReaderRowForTheContextMenu()
    {
        InZone(() =>
        {
            var source = new DarlingPgPredicateStatsReader.PgPredicateStatRow(
                "appdb", "public", "t", "c", "=", 7, 1, 2, 1, 50.0, 1.0, 1.0, Utc);
            var row = PgDisplay.PredicateStat(source);
            Assert.Equal(Expected, row.CaptureTime);
            Assert.Equal(Utc, row.CaptureTimeUtc);
            Assert.Same(source, row.Source);
        });
    }

    [Fact]
    public void SlotMeasuredAt_IsTheDisplayZone_ToTheSecond_AndKeepsTheUtcInstant()
    {
        InZone(() =>
        {
            var row = PgDisplay.Slot(new DarlingPgSlotReader.PgSlotRow(
                "s1", Utc, "logical", "pgoutput", "appdb", true, "reserved", 1, 1, 1, 1, null, null, false, 1, Utc));
            Assert.Equal(Expected, row.MeasuredAt);
            Assert.Equal(Utc, row.MeasuredAtUtc);
        });
    }

    [Fact]
    public void WraparoundMeasuredAt_IsTheDisplayZone_ToTheSecond_AndKeepsTheUtcInstant()
    {
        InZone(() =>
        {
            var row = PgDisplay.Wraparound(new DarlingPgWraparoundReader.PgWraparoundRow(
                "appdb", Utc, 1, 1, 200, 400, 1.0, 1.0, 1.0, 1.0, 10, 10, true, 2, 2));
            Assert.Equal(Expected, row.MeasuredAt);
            Assert.Equal(Utc, row.MeasuredAtUtc);
        });
    }

    [Fact]
    public void PlanCaptureTime_IsTheDisplayZone_ToTheSecond_AndKeepsTheUtcInstant()
    {
        InZone(() =>
        {
            var row = PgDisplay.PlanCapture(new DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow(
                "library_loaded", false, null, null, Utc));
            Assert.Equal(Expected, row.CaptureTime);
            Assert.Equal(Utc, row.CaptureTimeUtc);
            Assert.Equal("no", row.Satisfied);
            Assert.Equal("(not reported)", row.Observed);
            Assert.Equal(string.Empty, row.Detail);
        });
    }

    [Fact]
    public void ColumnStatCaptureTime_IsTheDisplayZone_ToTheSecond_AndKeepsTheUtcInstant()
    {
        InZone(() =>
        {
            var row = PgDisplay.ColumnStat(new DarlingPgColumnStatsReader.PgColumnStatRow(
                "appdb", "public", "t", "c", 1.0, 0.0, 4, 0.5, 0.2, 3, Utc));
            Assert.Equal(Expected, row.CaptureTime);
            Assert.Equal(Utc, row.CaptureTimeUtc);
        });
    }

    [Fact]
    public void SnapshotTime_IsEmptyForAMissingTime()
    {
        InZone(() =>
        {
            Assert.Equal(string.Empty, PgDisplay.SnapshotTime(null));
            Assert.Equal(Expected, PgDisplay.SnapshotTime(Utc));
        });
    }
}
