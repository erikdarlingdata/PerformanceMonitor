/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// The whole-hours route over the io hourly rollup (<see cref="TimescaleSupport.QueryStatsIoHourlyView"/>) that the FinOps reads share
/// (#10095 High Impact, #11563 Top Consumers): which whole hours of a window the rollup answers, and whether the rollup can be trusted for a
/// server over them. Raw rows answer the part of the window before the route's start and everything from its end on.
/// </summary>
public static class FinOpsIoHourlyRoute
{
    /// <summary>
    /// The hourly route: <see cref="RelationSql"/> is the FROM item of the hourly rollup that keeps logical reads and writes
    /// (<see cref="RollupCoverage.StitchedRelationSql"/> over <see cref="TimescaleSupport.QueryStatsIoHourlyView"/>), read for the whole hours
    /// in <c>[HourlyStartUtc, HourlyEndUtc)</c>. The end is the rollup's measured ceiling, so a bucket the rollup has not finished is never read.
    /// </summary>
    public sealed record Route(string RelationSql, DateTime HourlyStartUtc, DateTime HourlyEndUtc);

    /// <summary>
    /// The hourly route for a window that starts at <paramref name="cutoffUtc"/>, or null when the raw statement must answer: the store has no
    /// <see cref="TimescaleSupport.QueryStatsIoHourlyView"/>, the rollup has no measured floor or ceiling, or it holds no whole hour of the
    /// window. The rollup is read from the later of the window's first whole hour and its own oldest bucket, so a rollup younger than the
    /// window still answers the hours it holds and raw answers the rest.
    /// </summary>
    public static Route? Resolve(RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);
        const string view = TimescaleSupport.QueryStatsIoHourlyView;
        if (!rollups.Has(view)
            || coverage.FloorOf(view) is not DateTime floor
            || coverage.HourlyEndCeiling(view, cutoffUtc) is not DateTime ceiling)
        {
            return null;
        }

        var firstWholeHour = CeilingHour(cutoffUtc);
        var start = CeilingHour(floor) > firstWholeHour ? CeilingHour(floor) : firstWholeHour;
        var end = FloorHour(ceiling);

        /* #10226: the relation is built for the hours the route reads, from start, which is at or after the rollup's floor. A window that starts
           before the floor would stitch the frozen interval hourly below it, and that relation carries no logical reads or writes. */
        return end > start
            ? new Route(coverage.StitchedRelationSql(view, "f", start, RollupCoverage.StitchTier.Hourly), start, end)
            : null;
    }

    /// <summary>
    /// <see cref="Resolve"/> over the store's cached rollup probe, then the hole check: null (the raw statement answers) when the rollup
    /// lacks an hour of <c>[HourlyStartUtc, HourlyEndUtc)</c> that the raw rows of <paramref name="serverId"/> still hold
    /// (<see cref="HasNoHoleAsync"/>).
    /// </summary>
    public static async Task<Route?> ResolveAsync(NpgsqlDataSource dataSource, int serverId, DateTime cutoffUtc, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(dataSource, cancellationToken);
        return await ResolveAsync(dataSource, serverId, rollups, coverage, cutoffUtc, cancellationToken);
    }

    /// <summary><see cref="ResolveAsync(NpgsqlDataSource, int, DateTime, CancellationToken)"/> over a rollup probe the caller already holds.</summary>
    public static async Task<Route?> ResolveAsync(
        NpgsqlDataSource dataSource, int serverId, RollupAvailability rollups, RollupCoverage coverage, DateTime cutoffUtc, CancellationToken cancellationToken)
    {
        var route = Resolve(rollups, coverage, cutoffUtc);
        return route is not null && await HasNoHoleAsync(dataSource, serverId, route, cancellationToken) ? route : null;
    }

    /// <summary>
    /// True when every whole hour of <paramref name="route"/>'s rollup range that the raw rows of server <paramref name="serverId"/> hold has a
    /// bucket of that server in the rollup: the repair pass's hole scan bound to the one server the read ranks, one range probe per hour
    /// (<see cref="TimescaleSupport.RollupServerHoleFreeAsync"/>). A measured ceiling says the
    /// rollup was refreshed up to an hour, not that every hour below it was built, so a refresh outage inside raw retention leaves hours the
    /// rollup lacks and the raw rows still answer exactly. Only the hours at or after the oldest raw row are probed: older hours have no raw
    /// rows to fall back to, so the rollup answers them as it holds them.
    ///
    /// <para>#11213: the store-wide scan (<see cref="TimescaleSupport.RollupHoleFreeAsync"/>) read every server's index pages of each hour
    /// of a 168 hour window to rank one server, so a cold first call on a busy store took several times the 5 second bar. This read ranks
    /// one server, so the scan is bound to it, the way #10563 bound top procedures. Another server's missing bucket no longer sends this
    /// server to raw, and a bucket the rollup lost for this server alone still does.</para>
    /// </summary>
    public static Task<bool> HasNoHoleAsync(NpgsqlDataSource dataSource, int serverId, Route route, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(route);
        return TimescaleSupport.RollupServerHoleFreeAsync(
            dataSource, TimescaleSupport.QueryStatsIoHourlyView, serverId, route.HourlyStartUtc, route.HourlyEndUtc, fromRawFloor: true, cancellationToken);
    }

    /// <summary>The start of the hour that holds <paramref name="instant"/>.</summary>
    public static DateTime FloorHour(DateTime instant) =>
        new(instant.Year, instant.Month, instant.Day, instant.Hour, 0, 0, instant.Kind);

    /// <summary><paramref name="instant"/> when it is on the hour, else the start of the next hour.</summary>
    public static DateTime CeilingHour(DateTime instant)
    {
        var floor = FloorHour(instant);
        return floor == instant ? instant : floor.AddHours(1);
    }
}
