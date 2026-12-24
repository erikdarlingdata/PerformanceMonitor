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
        Assert.Equal("failover", rows[0].EventKind);
        Assert.Equal("A failover started.", rows[0].Message);
    }
}
