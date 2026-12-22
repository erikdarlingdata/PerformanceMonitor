/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12756: the Viewer's Operation Progress grid and note. The display model only (no WPF layout).
/// </summary>
public sealed class ViewerPgProgressTests
{
    private static readonly DateTime Seen = new(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgProgressReader.PgProgressRow Row(long? done, long? total, bool running) =>
        new(10, Seen, "appdb", 1L, "public.orders", "create_index", "CREATE INDEX", "building index", done, total, "blocks",
            null, running, Seen.AddMinutes(-10), Seen, Seen.AddMinutes(-2), 3, 1, running ? 1 : 0);

    [Fact]
    public void ARunningOperation_ShowsItsPercentAndHowLongItHasNotMoved()
    {
        var row = Assert.Single(PgDisplay.Progress([Row(25, 100, running: true)]));

        Assert.Equal("Running", row.State);
        Assert.Equal(25.0, row.PercentSort);
        Assert.EndsWith("%", row.Percent, StringComparison.Ordinal);
        Assert.Equal(120.0, row.NotMovedForSort);
        Assert.Equal("2 min", row.NotMovedFor);
    }

    [Fact]
    public void APhaseWithNoTotal_ShowsTheDashAndNotZero()
    {
        var row = Assert.Single(PgDisplay.Progress([Row(null, null, running: true)]));

        Assert.Equal(PgDisplay.NotApplicableText, row.Percent);
        Assert.Equal(PgDisplay.NotApplicableText, row.Done);
        Assert.Equal(PgDisplay.NotApplicableText, row.Total);
        Assert.Null(row.PercentSort);
    }

    [Fact]
    public void AFinishedOperation_HasNoNotMovedForFigure()
    {
        var row = Assert.Single(PgDisplay.Progress([Row(100, 100, running: false)]));

        Assert.Equal("Finished", row.State);
        Assert.Equal(PgDisplay.NotApplicableText, row.NotMovedFor);
        Assert.Null(row.NotMovedForSort);
    }

    [Fact]
    public void TheEmptyNote_TellsAnIdleServerFromNoRunInTheWindow()
    {
        Assert.Contains("was running in 5 samples", PgDisplay.ProgressNote(0, 0, 5), StringComparison.Ordinal);
        Assert.StartsWith("No successful pg_progress run", PgDisplay.ProgressNote(0, 0, 0), StringComparison.Ordinal);
    }
}
