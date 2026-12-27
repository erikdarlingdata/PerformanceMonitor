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

/// <summary>#12052: the Viewer's Sequence Capacity grid rows, built from the stored sequence rows without a store.</summary>
public sealed class ViewerPgSequenceCapacityGridTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static DarlingPgSequenceCapacityReader.PgSequenceRow Row(
        string name, long? last, string columnType = "bigint", bool? readable = true, bool? cycle = false) =>
        new("app", "public", name, "public", "t_" + name, "id", "serial", columnType, "bigint",
            last, 1, long.MaxValue, 1, cycle, readable, s_now, null, null);

    [Fact]
    public void TheGrid_PutsTheFullestKeyFirst_AndNeverDrawsAnUnreadableSequenceAsHealthy()
    {
        var rows = PgDisplay.SequenceCapacity(new[]
        {
            Row("quiet", 10),
            Row("hidden", null, readable: false),
            Row("Order.Id", null, readable: false),
            Row("nearly_out", 1_900_000_000, columnType: "integer"),
        });

        Assert.Equal("public.nearly_out", rows[0].Sequence);
        Assert.Equal("warning", rows[0].Band);
        Assert.Equal("column", rows[0].LimitedBy);

        var hidden = rows.Single(r => r.Sequence == "public.hidden");
        Assert.Equal("not readable", hidden.Band);
        Assert.Null(hidden.PercentUsed);
        Assert.Contains("GRANT SELECT ON SEQUENCE public.hidden", hidden.Note, StringComparison.Ordinal);
        Assert.Contains("GRANT SELECT ON SEQUENCE public.\"Order.Id\" TO", rows.Single(r => r.Sequence == "public.Order.Id").Note, StringComparison.Ordinal);

        var quiet = rows.Single(r => r.Sequence == "public.quiet");
        Assert.Equal("", quiet.Band);
        Assert.Equal("public.t_quiet.id", quiet.Owner);

        Assert.Contains("Capacity Forecast", PgDisplay.SequenceRateNote([Row("quiet", 10)]), StringComparison.Ordinal);
        Assert.Empty(PgDisplay.SequenceRateNote([Row("quiet", 10) with { FirstValue = 5, FirstAt = s_now.AddDays(-1) }, Row("hidden", null, readable: false)]));
    }

    [Fact]
    public void ACyclingSequence_IsNamedAndNotGraded()
    {
        var rows = PgDisplay.SequenceCapacity(new[] { Row("wraps", 5, cycle: true) });

        Assert.Equal("cycling", rows[0].Band);
        Assert.Null(rows[0].PercentUsed);
    }
}
