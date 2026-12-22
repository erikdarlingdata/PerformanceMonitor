/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The Overview card's words for a PostgreSQL capacity date (#12770), the web fleet card's twin.</summary>
internal static class PgCapacityWords
{
    public static string Resource(string resource) => resource switch
    {
        "disk" => "Disk",
        "transaction_ids" => "Transaction IDs",
        "multixacts" => "MultiXacts",
        "sequences" => "Sequence",
        "connections" => "Connections",
        _ => resource,
    };

    public static string Value(PgCapacityForecastStore.Soon soon) =>
        Resource(soon.Resource) + (soon.Days == 0 ? " today" : soon.Days == 1 ? " in 1 day" : $" in {soon.Days} days");

    public static string Detail(PgCapacityForecastStore.Soon soon)
    {
        var date = soon.DateUtc.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        return soon.Name is null ? date : soon.Name + ", " + date;
    }
}
