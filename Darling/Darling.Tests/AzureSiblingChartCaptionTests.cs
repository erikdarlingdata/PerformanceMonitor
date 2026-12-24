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
/// The caption under the FinOps "Allocated vs Used" chart. The chart draws one bar per database, summed over the files
/// that have a size, so the bar of a database that is another database on an Azure SQL Database server (data space
/// only, no log size reported) or a Hyperscale database (the log lives in the log service) has no log in it. The
/// caption names those databases when they have a bar and says why, in words shared with Lite
/// (<see cref="AzureSiblingDatabaseSize.ChartCaption"/>), and it stays hidden when no bar needs it. Lite.Tests'
/// <c>AzureSiblingChartCaptionTests</c> is the twin.
/// </summary>
public sealed class AzureSiblingChartCaptionTests
{
    private static DatabaseSizeRow Row(string database, int? fileId, string fileName, decimal? total) => new()
    {
        DatabaseName = database,
        FileId = fileId,
        FileName = fileName,
        TotalSizeMb = total
    };

    private static readonly DatabaseSizeRow[] Snapshot =
    [
        Row("plain", 1, "plain_data", 100m),
        Row("plain", 2, "plain_log", 50m),
        Row("hyper", 1, "hyper_data", 400m),
        Row("hyper", 2, "hyper_log", null),
        Row("sibling", null, AzureSiblingDatabaseSize.FileName, 10_240m),
        Row("sibling2", null, AzureSiblingDatabaseSize.FileName, 5_120m),
        Row("offchart", null, AzureSiblingDatabaseSize.FileName, 1m),
        Row("odd", 3, AzureSiblingDatabaseSize.FileName, 5m)
    ];

    [Fact]
    public void TheRowHelper_NamesOnlyTheDatabasesThatHaveABar_InTheOrderOfTheBars()
    {
        /* "offchart" is a sibling with no bar, "odd" has a file id (a real file that carries the sibling name), and
           "plain" counts every file: none of the three is named. */
        var caption = DatabaseSizeRow.ChartCaption(Snapshot, ["sibling2", "plain", "hyper", "odd", "sibling"]);

        Assert.Equal(AzureSiblingDatabaseSize.ChartCaption(["sibling2", "sibling"], ["hyper"]), caption);
    }

    [Fact]
    public void TheRowHelper_ReturnsNull_WhenNoBarNeedsACaption()
    {
        Assert.Null(DatabaseSizeRow.ChartCaption(Snapshot, ["plain", "odd"]));
        Assert.Null(DatabaseSizeRow.ChartCaption(Snapshot, []));
        Assert.Null(DatabaseSizeRow.ChartCaption([], ["plain", "sibling", "hyper"]));
    }




}
