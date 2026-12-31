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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12770: the Viewer's Capacity Forecast rows.</summary>
public sealed class ViewerPgCapacityForecastTests
{
    private static readonly DateTime Date = new(2027, 1, 3, 0, 0, 0, DateTimeKind.Utc);

    private static PgCapacityForecastResult Result(PgDiskForecast disk)
    {
        var wrap = new PgWraparoundForecast("xid", "freeze_not_due", "freezes normally", null, 40, 1000, 40000, "app", 60000);
        return new PgCapacityForecastResult(
            Date.AddDays(-12), null, disk, new PgDatabaseForecast("no_data", "No database size samples.", [], 0), wrap, wrap,
            new PgSequenceForecast("not_growing", "no rate", [], 0),
            new PgSeriesForecast("connections", "more_than_a_year", "More than a year to the limit.", null, null, 10, 97, 0.5, null));
    }

    private static PgSeriesForecast Volume(string name, DateTime? date) =>
        new(name, date is null ? "not_growing" : "dated", date is null ? name : name + " fills on 2027-01-03.", date, date is null ? null : 12, 1024, 2048, date is null ? null : 10, null);

    [Fact]
    public void Rows_ShowADateOnlyWhereOneExists()
    {
        var rows = PgCapacityDisplay.Forecast(Result(new PgDiskForecast("dated", "s", [Volume("/data", Date), Volume("/wal", null)], 0)));

        Assert.Equal(["Disk", "Disk", "XIDs", "MultiXacts", "Sequence", "Connections"], rows.Select(r => r.Resource));
        var day = Date.ToString("d", System.Globalization.CultureInfo.CurrentCulture);
        Assert.Equal(day, rows[0].RunsOut);
        Assert.Equal($"/data fills on {day}.", rows[0].Says);
        Assert.Equal(Date, rows[0].DateUtc);
        Assert.Equal("—", rows[1].RunsOut);
        /* A server that freezes normally has days left and no date. */
        Assert.Equal("—", rows[2].RunsOut);
        Assert.Equal(40, rows[2].DaysLeftSort);
        Assert.Equal(100000, rows[2].LimitSort);
        Assert.Equal("more than a year", rows[5].RunsOut);
    }

    [Fact]
    public void AnAuroraAnswer_HasADiskRowWithItsSentence_AndNoZero()
    {
        var rows = PgCapacityDisplay.Forecast(Result(new PgDiskForecast(
            "aurora_storage_grows", "Aurora storage grows by itself, so there is no disk date.", [], 0)));

        Assert.Equal("Aurora storage grows by itself, so there is no disk date.", rows[0].Says);
        Assert.Equal("—", rows[0].Used);
        Assert.Null(rows[0].UsedSort);
        Assert.Equal("No database size samples.", Assert.Single(PgCapacityDisplay.Growth(Result(new PgDiskForecast("x", "y", [], 0)))).Says);
    }
}
