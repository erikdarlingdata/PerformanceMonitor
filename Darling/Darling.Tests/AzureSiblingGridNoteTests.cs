/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The FinOps Database Sizes grid for the other databases on an Azure SQL Database server. Each one is a single row
/// that holds its data size only; the server reports no log size for it. The row says so in a Note column
/// (<see cref="AzureSiblingDatabaseSize.LogNote"/>), and the caption over the grid says those rows are data space only
/// (<see cref="AzureSiblingDatabaseSize.GridCaption"/>). A normal file row has no note, and a grid with no such row keeps
/// its caption. Lite.Tests' <c>AzureSiblingGridNoteTests</c> is the twin.
/// </summary>
public sealed class AzureSiblingGridNoteTests
{
    private static DatabaseSizeRow Row(int? fileId, string fileName, decimal? total = 10m, decimal? used = null) => new()
    {
        DatabaseName = "d",
        FileId = fileId,
        FileName = fileName,
        TotalSizeMb = total,
        UsedSizeMb = used,
    };


    [Fact]
    public void ASiblingRow_CarriesTheLogNote_AndAFileRowDoesNot_WithoutChangingTheSizeMath()
    {
        var current = Row(null, AzureSiblingDatabaseSize.FileName, 10_240m, 119m);
        Assert.True(current.IsAzureSiblingRow);
        Assert.Equal(AzureSiblingDatabaseSize.LogNote, current.Note);
        Assert.Equal(10_240m - 119m, current.FreeSpaceMb);
        Assert.Equal(1.2m, current.UsedPct);

        var old = Row(null, AzureSiblingDatabaseSize.FileName, 119m, null);
        Assert.Equal(AzureSiblingDatabaseSize.LogNote, old.Note);
        Assert.Null(old.FreeSpaceMb);

        var file = Row(1, "d_data", 100m, 10m);
        Assert.False(file.IsAzureSiblingRow);
        Assert.Null(file.Note);
        Assert.Equal(90m, file.FreeSpaceMb);

        /* A real file that carries the sibling name has a file id, so it is not a sibling. */
        Assert.Null(Row(3, AzureSiblingDatabaseSize.FileName).Note);
    }

    [Fact]
    public void TheCaption_SaysDataSpaceOnly_OnlyWhenTheGridHoldsASiblingRow()
    {
        var file = Row(1, "d_data");
        var sibling = Row(null, AzureSiblingDatabaseSize.FileName);

        Assert.Equal("2 files. " + AzureSiblingDatabaseSize.GridCaption, DatabaseSizeRow.Caption([file, sibling]));
        Assert.Equal("1 file", DatabaseSizeRow.Caption([file]));
        Assert.Equal("", DatabaseSizeRow.Caption([]));
    }


    [Fact]
    public void TheStorageGrowthNote_SaysWhichLogIsLeftOut_AndIsEmptyWhenTheSizeCountsEveryFile()
    {
        Assert.Equal(AzureSiblingDatabaseSize.LogNote, AzureSiblingDatabaseSize.StorageGrowthNote(hasLogServiceFile: false, hasSiblingRow: true));
        Assert.Equal(HyperscaleLogSize.LogNote, AzureSiblingDatabaseSize.StorageGrowthNote(hasLogServiceFile: true, hasSiblingRow: false));
        Assert.Equal(
            HyperscaleLogSize.LogNote + " " + AzureSiblingDatabaseSize.LogNote,
            AzureSiblingDatabaseSize.StorageGrowthNote(hasLogServiceFile: true, hasSiblingRow: true));
        Assert.Null(AzureSiblingDatabaseSize.StorageGrowthNote(hasLogServiceFile: false, hasSiblingRow: false));

        /* The log-service words match the grid cell's "n/a (log service)", in the same style as the sibling words. */
        Assert.Equal("Log size: n/a (log service)", HyperscaleLogSize.LogNote);
        Assert.StartsWith("Log size: n/a (", AzureSiblingDatabaseSize.LogNote, StringComparison.Ordinal);

        Assert.Equal(AzureSiblingDatabaseSize.LogNote, new StorageGrowthRow { HasSiblingRow = true }.Note);
        Assert.Equal(HyperscaleLogSize.LogNote, new StorageGrowthRow { HasLogServiceFile = true }.Note);
        Assert.Null(new StorageGrowthRow().Note);
    }



}
