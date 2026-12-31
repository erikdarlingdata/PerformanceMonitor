/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12056: the Viewer's Instance Events and Instance Signals grid rows, built from the stored rows without a store.</summary>
[Collection("viewer-time-statics")]
public sealed class ViewerPgInstanceSignalsGridTests
{
    private static readonly DateTime s_end = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgInstanceEventsReader.PgInstanceSignalRow Signal(string metric, double value, DateTime at, string unit = "Bytes", string source = "db-1") =>
        new(source, metric, value, unit, at);

    [Fact]
    public void EachSignal_CarriesItsOwnAge_SoAStalledMetricIsNotDrawnAsCurrent()
    {
        var rows = PgDisplay.InstanceSignalRows(new[]
        {
            Signal("FreeLocalStorage", 4_000_000_000, s_end.AddMinutes(-5)),
            Signal("ReplicaLag", 0.5, s_end.AddMinutes(-190), "Seconds"),
        }, s_end);

        Assert.Equal(5, rows.Single(r => r.MetricName == "FreeLocalStorage").AgeMinutes);
        Assert.Equal(190, rows.Single(r => r.MetricName == "ReplicaLag").AgeMinutes);
        Assert.Equal(s_end.AddMinutes(-190), rows.Single(r => r.MetricName == "ReplicaLag").MetricTimeUtc);
    }

    [Fact]
    public void ADatapointAfterTheWindowEnd_HasAgeZero_NotANegativeAge()
    {
        var rows = PgDisplay.InstanceSignalRows(new[] { Signal("FreeableMemory", 1, s_end.AddMinutes(3)) }, s_end);

        Assert.Equal(0, rows[0].AgeMinutes);
    }

    [Fact]
    public void TheSignals_ComeInSourceThenMetricOrder_WithTheirValueAndUnitKept()
    {
        var rows = PgDisplay.InstanceSignalRows(new[]
        {
            Signal("ReplicaLag", 2, s_end, "Seconds", "db-2"),
            Signal("FreeLocalStorage", 7, s_end, "Bytes", "db-2"),
            Signal("FreeLocalStorage", 9, s_end, "Bytes", "db-1"),
        }, s_end);

        Assert.Equal(new[] { "db-1/FreeLocalStorage", "db-2/FreeLocalStorage", "db-2/ReplicaLag" },
            rows.Select(r => r.SourceId + "/" + r.MetricName).ToArray());
        Assert.Equal(9, rows[0].Value);
        Assert.Equal("Seconds", rows[2].Unit);
    }

    [Fact]
    public void AByteValue_ReadsAsASize_WithNoSecondUnit_AndKeepsItsNumberForSorting()
    {
        var rows = PgDisplay.InstanceSignalRows(new[]
        {
            Signal("a_storage_free", 34_359_738_368, s_end, "bytes"),
            Signal("b_storage_percent", 40.5, s_end, "percent"),
        }, s_end);

        Assert.Equal(PgDisplay.Bytes(34_359_738_368), rows[0].ValueText);
        Assert.Contains("GB", rows[0].ValueText, StringComparison.Ordinal);
        Assert.Equal("", rows[0].UnitText);
        Assert.Equal(34_359_738_368d, rows[0].Value);
        Assert.Equal(40.5.ToString("N2", System.Globalization.CultureInfo.CurrentCulture), rows[1].ValueText);
        Assert.Equal("percent", rows[1].UnitText);

        /* #13303: an IOPS figure is a rate. A check of a limit and Aurora's volume totals are counts. */
        string UnitOf(string metric) => Assert.Single(PgDisplay.InstanceSignalRows(new[] { Signal(metric, 5, s_end, "count") }, s_end)).UnitText;
        Assert.All(["ReadIOPS", "ProvisionedIOPS", "write_iops"], metric => Assert.Equal("per second", UnitOf(metric)));
        Assert.All(["VolumeReadIOPs", "InstanceEBSIOPSExceededCheck", "DiskQueueDepth"], metric => Assert.Equal("count", UnitOf(metric)));
    }

    [Theory]
    [InlineData(12_582_912, "bytes_per_second", "MB/s")]
    [InlineData(2_048, "bytes_per_second", "KB/s")]
    [InlineData(850, "microseconds", "850 µs")]
    [InlineData(12_000, "microseconds", "12 ms")]
    [InlineData(350, "milliseconds", "350 ms")]
    public void ARateAndALatency_CarryTheirUnitInTheValue(double value, string unit, string shown)
    {
        var row = Assert.Single(PgDisplay.InstanceSignalRows(new[] { Signal("m", value, s_end, unit) }, s_end));

        Assert.EndsWith(shown, row.ValueText, StringComparison.Ordinal);
        Assert.Equal("", row.UnitText);
        Assert.Equal(value, row.Value);
    }

    [Fact]
    public void AnAzureServerWithNoResourceId_SaysTheIdIsNotSet_AndNoOtherServerDoes()
    {
        static ViewerServerTab.PanelNoteText? Note(string kind, bool hasId, int rows = 0) =>
            ViewerServerTab.AzureResourceIdNote(new DarlingServer(1, "s", "s", true, null, engineKind: kind) { HasAzureResourceId = hasId }, rows);

        var note = Note("azure-postgres", hasId: false);
        Assert.NotNull(note);
        Assert.Contains("resource id", note.Value.Text, StringComparison.OrdinalIgnoreCase);
        Assert.NotNull(note.Value.Detail);
        Assert.Null(Note("azure-postgres", hasId: true));
        Assert.Null(Note("azure-postgres", hasId: false, rows: 3));
        Assert.Null(Note("aurora-postgres", hasId: false));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AGoogleServerWithNoResourceName_SaysTheNameIsNotSet_AndNoOtherServerDoes(bool events)
    {
        ViewerServerTab.PanelNoteText? Note(string kind, bool hasName, int rows = 0) =>
            ViewerServerTab.GoogleResourceNameNote(new DarlingServer(1, "s", "s", true, null, engineKind: kind) { HasGoogleResourceName = hasName }, rows, events);

        foreach (var kind in new[] { "cloudsql-postgres", "alloydb-postgres" })
        {
            Assert.Contains("resource name", Note(kind, hasName: false)!.Value.Text, StringComparison.OrdinalIgnoreCase);
            Assert.Null(Note(kind, hasName: true));
            Assert.Null(Note(kind, hasName: false, rows: 3));
        }

        Assert.Null(Note("azure-postgres", hasName: false));
    }

    [Theory]
    [InlineData("cloudsql-postgres", false, 0, true)]
    [InlineData("alloydb-postgres", false, 0, true)]
    [InlineData("cloudsql-postgres", true, 0, false)]
    [InlineData("cloudsql-postgres", false, 3, false)]
    [InlineData("aurora-postgres", false, 0, false)]
    public void TheLogPanelsOfAGoogleServer_SayTheNameIsNotSet_OnlyWhenItIsMissing(string kind, bool hasName, int rows, bool says) =>
        Assert.Equal(says, ViewerServerTab.GoogleLogNote(
            new DarlingServer(1, "s", "s", true, null, engineKind: kind) { HasGoogleResourceName = hasName }, rows) is not null);

    [Theory]
    [InlineData("azure-postgres", "s", false, 0, true)]
    [InlineData("azure-postgres", "s", true, 0, false)]
    [InlineData("azure-postgres", "s", false, 3, false)]
    [InlineData("azure-postgres", "hz1.region.horizondb.azure.com", false, 0, false)]
    [InlineData("postgres", "s", false, 0, false)]
    public void TheLogPanelsOfAnAzureServer_SayTheIdIsNotSet_OnlyWhenItIsMissing(string kind, string name, bool hasId, int rows, bool says) =>
        Assert.Equal(says, ViewerServerTab.CloudLogNote(
            new DarlingServer(1, name, "s", true, null, engineKind: kind) { HasAzureResourceId = hasId }, rows) is not null);

    [Theory]
    [InlineData(false, null, true)]
    [InlineData(true, null, false)]
    [InlineData(false, 40.0, false)]
    public void TheOverviewCpuRow_OfAGoogleServer_SaysToSetTheNameOnlyWhenItIsMissing(bool hasName, double? cpu, bool says)
    {
        var card = new ServerSummaryItem { IsPostgres = true, IsGooglePostgres = true, HasGoogleResourceName = hasName, InstanceCpuPercent = cpu };

        Assert.Equal(says, card.CpuDetail.Contains("Google resource name", StringComparison.Ordinal));
    }

    [Fact]
    public void NoStoredSignal_IsNoRow_NotAZeroedRow()
    {
        Assert.Empty(PgDisplay.InstanceSignalRows(Array.Empty<DarlingPgInstanceEventsReader.PgInstanceSignalRow>(), s_end));
    }

    [Fact]
    public void TheEvents_KeepEachRowsInstantForSorting_AndItsKindAndMessage()
    {
        var at = s_end.AddHours(-2);
        var rows = PgDisplay.InstanceEventRows(new[]
        {
            new DarlingPgInstanceEventsReader.PgInstanceEventRow(at, "db-instance", "db-1", "failover", "failover", "A failover started."),
        });

        Assert.Single(rows);
        Assert.Equal(at, rows[0].EventTimeUtc);
        Assert.False(string.IsNullOrEmpty(rows[0].EventTime));
        Assert.Equal("failover", rows[0].EventKind, ignoreCase: true);
        Assert.Equal("A failover started.", rows[0].Message);
    }
}
