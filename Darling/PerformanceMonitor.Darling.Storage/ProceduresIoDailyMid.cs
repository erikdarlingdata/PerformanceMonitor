/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11775, #11807: the whole days of an hourly top-procedures window that <c>procedure_stats_io_daily</c> serves in place of
/// <c>procedure_stats_io_hourly</c>. The service's <c>get_top_procedures_by_cpu</c> and the Viewer's Top Procedures grid both read their hourly arm
/// over this FROM item, so the day plan, the hole gate and the three-arm relation have one home. A sum column of the io daily is the sum of the
/// io hourly's over the day, so the rows of a read over the three-arm relation equal the io hourly alone's.
/// </summary>
internal static class ProceduresIoDailyMid
{
    /// <summary>The whole days <c>[From, To)</c> the io daily serves. Both are on a day boundary and <c>From &lt; To</c>.</summary>
    internal sealed record Days(DateTime From, DateTime To);

    /// <summary>Test seam. True in the current async flow makes every hourly read take no daily mid, the reference a daily mid is compared with.</summary>
    internal static readonly AsyncLocal<bool> OffForTests = new();

    /// <summary>
    /// Where the io daily can stand in for the io hourly's buckets over the days of an hourly window. Null (read the io hourly alone)
    /// unless the io hourly has a measured floor and the io daily a measured floor and ceiling. <c>From</c> is the first day boundary at or after
    /// the first bucket the statement admits (the window's start, the io hourly's floor and the io daily's floor, whichever is latest), so no day
    /// begins before an hourly bucket the read holds. <c>To</c> is the last day boundary at or before the statement's own upper bucket bound
    /// (the window's end and <paramref name="ceiling"/>, which the statement applies as <c>bucket &lt; ceiling</c>) and the io daily's own ceiling, so a day
    /// is read from the io daily only when all of it lies inside the hourly read and the io daily has built it. A day inside the io daily's
    /// refresh policy window before <paramref name="nowUtc"/> stays on the io hourly: the policy re-reads it at its next runs, and a late hourly
    /// change to it is not in the io daily until then. Null when no whole day lies between the two.
    /// </summary>
    internal static Days? Plan(RollupCoverage coverage, DateTime startUtc, DateTime endUtc, DateTime? ceiling, DateTime nowUtc)
    {
        ArgumentNullException.ThrowIfNull(coverage);
        if (coverage.FloorOf(TimescaleSupport.ProcedureStatsIoHourlyView) is not DateTime hourlyFloor
            || coverage.FloorOf(TimescaleSupport.ProcedureStatsIoDailyView) is not DateTime dailyFloor
            || coverage.CeilingOf(TimescaleSupport.ProcedureStatsIoDailyView) is not DateTime dailyCeiling)
        {
            return null;
        }

        var lower = startUtc;
        lower = hourlyFloor > lower ? hourlyFloor : lower;
        lower = dailyFloor > lower ? dailyFloor : lower;
        var upper = endUtc;
        upper = ceiling is DateTime hourlyCeiling && hourlyCeiling < upper ? hourlyCeiling : upper;
        upper = dailyCeiling < upper ? dailyCeiling : upper;
        var settled = nowUtc - TimescaleSupport.DailyRefreshStartSpanFor(TimescaleSupport.ProcedureStatsIoDailyView);
        upper = settled < upper ? settled : upper;

        var from = DayAtOrBefore(lower);
        if (from < lower)
        {
            from = from.AddDays(1);
        }

        var to = DayAtOrBefore(upper);
        return to > from ? new Days(from, to) : null;
    }

    private static DateTime DayAtOrBefore(DateTime instant) =>
        new(instant.Ticks - (instant.Ticks % TimeSpan.TicksPerDay), DateTimeKind.Unspecified);

    /// <summary>
    /// The daily mid <see cref="Plan"/> plans for an hourly read whose FROM item is <paramref name="fromClause"/>, kept only when that item is the io
    /// hourly as one relation (a stitch below its floor reads another relation) and no day in <c>[From, To)</c> is a hole for this server in the io
    /// daily. Null means the io hourly alone serves the window.
    /// </summary>
    internal static async Task<Days?> ChooseAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc, DateTime? ceiling,
        string fromClause, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        if (OffForTests.Value
            || !string.Equals(fromClause, $"collect.{TimescaleSupport.ProcedureStatsIoHourlyView} AS f", StringComparison.Ordinal)
            || Plan(coverage, startUtc, endUtc, ceiling, DateTime.UtcNow) is not { } mid)
        {
            return null;
        }

        var holeFree = await TimescaleSupport.RollupServerHoleFreeAsync(postgres, TimescaleSupport.ProcedureStatsIoDailyView, serverId, mid.From, mid.To, fromRawFloor: false, cancellationToken);
        return holeFree ? mid : null;
    }

    /// <summary>The ordinal of the <c>From</c> parameter of a daily mid in a statement that binds a hourly ceiling at <c>$7</c> when there is one
    /// (<c>$8</c> after it); the <c>To</c> parameter follows.</summary>
    internal static int FromOrdinal(DateTime? ceiling) => ceiling is null ? 7 : 8;

    /// <summary>The columns of the io rollups that the hourly top-procedures statements read, in every arm of a daily mid's FROM item.</summary>
    private static readonly string[] s_columns =
    [
        "server_id", "database_name", "schema_name", "object_name", "bucket", "worker_time_sum", "elapsed_time_sum",
        "execution_count_sum", "logical_reads_sum", "physical_reads_sum", "logical_writes_sum",
    ];

    private static string ColumnList(string alias) =>
        string.Join(", ", s_columns.Select(c => alias + "." + c));

    /// <summary>
    /// The FROM item of an hourly read over a daily mid: the io hourly's buckets before <c>$from</c> and from <c>$to</c> on, and the io
    /// daily's buckets in <c>[$from, $to)</c>, with the columns the hourly top-procedures statements read, aliased <c>f</c>.
    /// <paramref name="fromOrdinal"/> is the position of the <c>From</c> parameter and the next one is <c>To</c>.
    /// </summary>
    internal static string FromSql(int fromOrdinal)
    {
        var from = "$" + fromOrdinal.ToString(CultureInfo.InvariantCulture);
        var to = "$" + (fromOrdinal + 1).ToString(CultureInfo.InvariantCulture);
        var hourly = $"collect.{TimescaleSupport.ProcedureStatsIoHourlyView}";
        var daily = $"collect.{TimescaleSupport.ProcedureStatsIoDailyView}";
        return "(SELECT " + ColumnList("h")
            + $" FROM {hourly} AS h WHERE h.server_id = $1 AND h.bucket < {from}"
            + " UNION ALL SELECT " + ColumnList("d")
            + $" FROM {daily} AS d WHERE d.server_id = $1 AND d.bucket >= {from} AND d.bucket < {to}"
            + " UNION ALL SELECT " + ColumnList("h")
            + $" FROM {hourly} AS h WHERE h.server_id = $1 AND h.bucket >= {to}) AS f";
    }
}
