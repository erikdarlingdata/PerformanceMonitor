/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The <c>collection_time</c> floor for a collector's newest reading to count as current: now minus the larger of a
/// fixed floor and a multiple of its scheduled interval on that server (#7196, #9013).
/// <para>The interval resolves as in the scheduler: server row in <c>config_collector_schedules</c>, else fleet row,
/// else default. 0 means on-load only, bounded by <see cref="CollectorScheduleDefaults.OnLoadRecaptureMinutes"/>, and
/// a server 0 wins over a fleet row.</para>
/// <para>A disabled collector gets the floor alone (#9139). <c>enabled</c> resolves column by column (server, fleet,
/// default), so a server row setting only the interval does not re-enable a fleet-disabled collector.</para>
/// </summary>
public static class CollectorFreshnessSql
{
    /// <summary>A SQL expression for the cutoff instant (naive UTC, a <c>timestamp</c>).</summary>
    /// <param name="collectorName">The collector the reading comes from, a name in <see cref="CollectorScheduleDefaults.All"/>.</param>
    /// <param name="intervalMultiplier">How many of the collector's intervals a reading may be old, at least 1.</param>
    /// <param name="serverIdExpression">The server's id as SQL: <c>s.server_id</c> or a parameter.</param>
    /// <param name="nowParameter">The parameter holding now as naive UTC, for example <c>$2</c>.</param>
    /// <param name="floorMinutesSql">The floor in whole minutes as SQL: an integer parameter or literal.</param>
    public static string Cutoff(
        string collectorName, int intervalMultiplier, string serverIdExpression, string nowParameter, string floorMinutesSql)
    {
        if (!CollectorScheduleDefaults.All.ContainsKey(collectorName))
        {
            throw new ArgumentException($"'{collectorName}' is not a collector the scheduler knows.", nameof(collectorName));
        }

        if (intervalMultiplier < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(intervalMultiplier), intervalMultiplier, "The multiplier must be at least 1.");
        }

        var multiplier = intervalMultiplier.ToString(CultureInfo.InvariantCulture);
        var defaultEnabled = CollectorScheduleDefaults.All[collectorName].DefaultEnabled ? "TRUE" : "FALSE";
        return $@"({nowParameter} - (CASE WHEN COALESCE(
        (SELECT enabled FROM config.config_collector_schedules
         WHERE collector_name = '{collectorName}' AND server_id = {serverIdExpression}),
        (SELECT enabled FROM config.config_collector_schedules
         WHERE collector_name = '{collectorName}' AND server_id IS NULL),
        {defaultEnabled})
        THEN GREATEST({floorMinutesSql}, {multiplier} * COALESCE(NULLIF(COALESCE(
        (SELECT frequency_minutes FROM config.config_collector_schedules
         WHERE collector_name = '{collectorName}' AND server_id = {serverIdExpression}),
        (SELECT frequency_minutes FROM config.config_collector_schedules
         WHERE collector_name = '{collectorName}' AND server_id IS NULL),
        {CollectorScheduleDefaults.ResolveFrequencyMinutes(collectorName, null, null)}), 0),
        {CollectorScheduleDefaults.OnLoadRecaptureMinutes}))
        ELSE {floorMinutesSql} END) * INTERVAL '1 minute')";
    }
}
