/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// What the Memory Pressure Events chart's data-start probe (#4966) rests on: the table needs a named source, and its edge comes
/// from the schedule. The banner's behavior is in <c>ViewerClutterAndMemoryPressureDataStartTests</c> and the store-backed answers
/// are in <c>ViewerClutterAndMemoryPressureDataStartLiveTests</c>.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class ViewerClutterAndMemoryPressureDataStartPinTests
{
    // ── Memory Pressure Events ──

    /* The table is indexed on (server_id, sample_time), not on its prefix time column, so the generic factory refuses it, and it must
       keep refusing: a table the probe cannot read through its index would otherwise be probed on the wrong column. */
    [Fact]
    public void TheGenericFactory_StillRefusesMemoryPressureEvents()
    {
        Assert.False(DataWindowFloor.Source.TryForCollectorTable("memory_pressure_events", out _));
        Assert.Throws<ArgumentException>(() => DataWindowFloor.Source.ForCollectorTable("memory_pressure_events"));

        /* The reason, so a changed index is noticed here: the collector stamps its partition column collection_time, and the index
           the chart's read rides keys on the payload's own sample_time. */
        var schema = CollectorCatalog.All.Single(c => c.TargetTable == "memory_pressure_events");
        Assert.Equal("collection_time", schema.PrefixTimeColumnName);
        Assert.EndsWith("(server_id, sample_time);", PgSchemaGenerator.CreateIndex(schema), StringComparison.Ordinal);
    }

    /* The table is sparse: a server goes days with no pressure event. Its edge is the purge's cutoff, which only the schedule gives. If
       the table ever joins one of the two groups that get no schedule edge, the named source would walk to its oldest row, and a quiet
       start would read as a false note: this fails first, so the factory is revisited. */
    [Fact]
    public void MemoryPressureEvents_GetsItsEdgeFromTheSchedule_NotFromItsOldestRow()
    {
        Assert.DoesNotContain("memory_pressure_events", TimescaleSupport.RawRelations);
        Assert.DoesNotContain("memory_pressure_events", DarlingRetentionHorizons.BaselineServingRawCollectors);
        Assert.True(CollectorScheduleDefaults.All.TryGetValue("memory_pressure_events", out var schedule));
        Assert.True(schedule!.RetentionDays >= 1);
    }
}
