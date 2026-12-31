/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The Overview card's words for a PostgreSQL capacity date (#12770), the web fleet card's twin.</summary>
internal static class PgCapacityWords
{
    public static string Resource(string resource) => resource switch
    {
        "disk" => "Disk",
        "transaction_ids" => "XIDs",
        "multixacts" => "MultiXacts",
        "sequences" => "Sequence",
        "connections" => "Connections",
        _ => resource,
    };

    public static string Value(PgCapacityForecastStore.Soon soon) =>
        Resource(soon.Resource) + (soon.Days == 0 ? " today" : soon.Days == 1 ? " in 1 day" : $" in {soon.Days} days");

    /// <summary>A forecast is a calendar day, so it takes the reader's short date and no time zone shift.</summary>
    public static string Day(DateTime date) => date.ToString("d", CultureInfo.CurrentCulture);

    public static string Detail(PgCapacityForecastStore.Soon soon)
    {
        var date = Day(soon.DateUtc);
        return soon.Name is null ? date : soon.Name + ", " + date;
    }
}
