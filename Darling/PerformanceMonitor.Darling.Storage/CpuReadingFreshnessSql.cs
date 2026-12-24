/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The lower bound on <c>collection_time</c> for a SQL Server's displayed CPU reading (#7196), shared by the fleet card, the Overview
/// card and <c>get_server_summary</c>.
/// <para>A reading is current when newer than the larger of <see cref="DarlingPgCpuUtilizationReader.Freshness"/> and twice the server's
/// own <c>cpu_utilization</c> interval, resolved by <see cref="CollectorFreshnessSql"/> as every collector's bound is.</para>
/// </summary>
public static class CpuReadingFreshnessSql
{
    /// <summary>The collector the SQL Server CPU reading comes from.</summary>
    private const string CollectorName = "cpu_utilization";

    /// <summary>The freshness floor in whole minutes, bound by the caller as an integer.</summary>
    public static int FloorMinutes => CollectorScheduleDefaults.CpuReadingFreshnessFloorMinutes;

    /// <summary>A SQL expression for the cutoff instant (naive UTC, a <c>timestamp</c>).</summary>
    /// <param name="serverIdExpression">The server's id as SQL: <c>s.server_id</c> or a parameter.</param>
    /// <param name="nowParameter">The parameter holding now as naive UTC, for example <c>$2</c>.</param>
    /// <param name="floorMinutesParameter">The parameter holding <see cref="FloorMinutes"/>, for example <c>$3</c>.</param>
    public static string Cutoff(string serverIdExpression, string nowParameter, string floorMinutesParameter) =>
        CollectorFreshnessSql.Cutoff(CollectorName, 2, serverIdExpression, nowParameter, floorMinutesParameter);
}
