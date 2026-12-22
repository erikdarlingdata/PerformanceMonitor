/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using PgDisplay = PerformanceMonitor.Darling.Viewer.ViewerPostgresDisplay;

namespace Darling.Tests;

/// <summary>#12755: the decoding columns of the Viewer's replication slots grid.</summary>
public sealed class ViewerPgSlotDecodingTests
{
    private static DarlingPgSlotReader.PgSlotRow Row(string type, DarlingPgSlotReader.PgSlotDecoding? decoding)
    {
        var at = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);
        return new("cdc", at, type, null, null, true, "reserved", 1000, -1, -1, -1, null, null, false, 1000, at, Decoding: decoding);
    }

    [Fact]
    public void ALogicalSlotWithFigures_ShowsThem_AndOnlyARestartShowsACount()
    {
        var row = PgDisplay.Slot(Row("logical", new(1, 0, 3, 4, 512, 0, 0, 0, 9, 1024, null)));
        Assert.Equal(1024, row.DecodedBytesSort);
        Assert.Equal(512, row.SpilledBytesSort);
        Assert.Equal(50.0, row.SpilledShareSort);
        Assert.Equal(3, row.SpillTxnsSort);
        Assert.Null(row.CounterRestartsSort);
        Assert.Equal("", row.Decoding);

        Assert.Equal(2, PgDisplay.Slot(Row("logical", new(3, 2, 3, 4, 512, 0, 0, 0, 9, 1024, null))).CounterRestartsSort);
    }

    [Fact]
    public void ASlotWithNoFigures_ShowsNoZero_AndALogicalOneSaysWhy()
    {
        var logical = PgDisplay.Slot(Row("logical", null));
        var physical = PgDisplay.Slot(Row("physical", null));
        foreach (var row in new[] { logical, physical })
        {
            Assert.Null(row.DecodedBytesSort);
            Assert.Null(row.SpilledShareSort);
            foreach (var cell in new[] { row.DecodedBytes, row.SpilledBytes, row.SpilledShare, row.StreamedBytes, row.SpillTxns, row.CounterRestarts })
            {
                Assert.DoesNotContain("0", cell, StringComparison.Ordinal);
            }
        }

        Assert.Equal(DarlingPgSlotReader.DecodingNote("logical", null), logical.Decoding);
        Assert.Equal("", physical.Decoding);
    }
}
