/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// How much of a range one collector watched (#12948). $1 server_id, $2 collector, $3 start, $4 end, $5 gap in minutes. A hole is
    /// cut to the part inside the range. Twin of <c>CollectorWatchReader.WatchSql</c>.
    /// </summary>
    internal const string CollectorWatchSql = @"
WITH runs AS (
    SELECT collection_time AS t, status AS s, rows_collected AS n, " + CollectorWatchRules.GoodRunPredicateSql + @" AS good,
           " + CollectorWatchRules.LostRunPredicateSql + @" AS lost,
           " + CollectorWatchRules.RestartedRunPredicateSql + @" AS fresh,
           collection_time > $3 AND collection_time <= $4 AS i
    FROM v_collection_log
    WHERE server_id = $1
    AND   collector_name = $2
    AND   collection_time > $3 - to_minutes(CAST($5 AS BIGINT))
    AND   collection_time <= $4 + to_minutes(CAST($5 AS BIGINT))
), r AS (
    SELECT runs.*, MAX(CASE WHEN good THEN t END) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS p
    FROM runs
), g AS (
    SELECT r.*, CASE WHEN p IS NOT NULL THEN date_diff('microsecond', GREATEST(p, $3), t) END AS hole,
           date_diff('microsecond', p, t) AS pace,
           MAX(CASE WHEN good AND t <= $3 THEN t END) OVER () AS ok_before,
           MIN(CASE WHEN good AND t > $4 THEN t END) OVER () AS ok_after
    FROM r
)
SELECT COUNT(*) FILTER (WHERE good AND i),
       COUNT(*) FILTER (WHERE NOT good AND i),
       COUNT(*) FILTER (WHERE lost AND t > COALESCE(ok_before, $3) AND (i OR t <= $3 OR t < ok_after)),
       MIN(t) FILTER (WHERE good AND t <= $4),
       MAX(t) FILTER (WHERE good AND t <= $4),
       MIN(t) FILTER (WHERE good AND t > $4),
       CAST(SUM(n) FILTER (WHERE good AND i) AS BIGINT),
       COUNT(*) FILTER (WHERE good AND i AND hole > CAST($5 AS BIGINT) * 60000000),
       CAST(MAX(hole) FILTER (WHERE good AND i) AS BIGINT),
       MIN(t) FILTER (WHERE good AND i AND hole = (SELECT MAX(hole) FROM g WHERE good AND i)),
       CAST(quantile_disc(pace, 0.5) FILTER (WHERE good AND p IS NOT NULL) AS BIGINT),
       arg_max(s, t) FILTER (WHERE NOT good AND i),
       MAX(t) FILTER (WHERE NOT good AND i),
       (SELECT MIN(collection_time) FROM v_collection_log),
       COALESCE(arg_min(fresh, t) FILTER (WHERE good AND t <= $4), false),
       COALESCE(arg_min(fresh, t) FILTER (WHERE good AND t > $4), false),
       COUNT(*) FILTER (WHERE good AND fresh AND i AND hole > CAST($5 AS BIGINT) * 60000000),
       CAST(MAX(hole) FILTER (WHERE good AND fresh AND i) AS BIGINT),
       MIN(t) FILTER (WHERE good AND fresh AND i AND hole = (SELECT MAX(hole) FROM g WHERE good AND fresh AND i)),
       CAST(SUM(hole) FILTER (WHERE good AND i AND hole > CAST($5 AS BIGINT) * 60000000) AS BIGINT),
       CAST(SUM(hole) FILTER (WHERE good AND fresh AND i AND hole > CAST($5 AS BIGINT) * 60000000) AS BIGINT)
FROM g";

    /// <summary>
    /// The last good run at most a day before the start, and whether a lost run follows it: $1 server_id, $2 collector, $3 start,
    /// $4 the run that can have caught up (#12948). Twin of <c>CollectorWatchReader.PriorRunSql</c>.
    /// </summary>
    internal const string CollectorPriorRunSql = @"
WITH runs AS (
    SELECT collection_time AS t, " + CollectorWatchRules.GoodRunPredicateSql + @" AS good, " + CollectorWatchRules.LostRunPredicateSql + @" AS lost
    FROM v_collection_log
    WHERE server_id = $1
    AND   collector_name = $2
    AND   collection_time >= $3 - INTERVAL 1 DAY
    AND   collection_time < $4
), prior AS (
    SELECT MAX(t) AS t
    FROM runs
    WHERE good
    AND   t <= $3
)
SELECT prior.t, (SELECT COUNT(*) FROM runs WHERE lost AND runs.t > (SELECT t FROM prior))
FROM prior";

    /// <summary>
    /// The first good run after the end, whether it is fresh, and the lost runs before it: $1 server_id, $2 collector, $3 end,
    /// $4 <see cref="WatchedRange.LaterRunUntil"/> (#13645). Twin of <c>CollectorWatchReader.LaterRunSql</c>.
    /// </summary>
    internal const string CollectorLaterRunSql = @"
WITH runs AS (
    SELECT collection_time AS t, " + CollectorWatchRules.GoodRunPredicateSql + @" AS good, " + CollectorWatchRules.LostRunPredicateSql + @" AS lost,
           " + CollectorWatchRules.RestartedRunPredicateSql + @" AS fresh
    FROM v_collection_log
    WHERE server_id = $1
    AND   collector_name = $2
    AND   collection_time > $3
    AND   collection_time <= $4
), later AS (
    SELECT MIN(t) AS t, arg_min(fresh, t) AS fresh
    FROM runs
    WHERE good
)
SELECT later.t, COALESCE(later.fresh, false), (SELECT COUNT(*) FROM runs WHERE lost AND runs.t < (SELECT t FROM later))
FROM later";

    /// <summary>
    /// The verdict for one collector, or a failed read's <see cref="WatchVerdict.Unknown"/>. For two collectors combine two calls with
    /// <see cref="WatchVerdict.Either"/> or <see cref="WatchVerdict.Both"/>. <paramref name="formatTime"/> writes a UTC instant in the
    /// screen's display time zone (null: UTC, as the MCP texts do). <paramref name="overRows"/> is for a banner above rows.
    /// <paramref name="needsGridRow"/> is for a comparison baseline (#13253): runs that stored rows with none left are not an all-clear.
    /// <paramref name="spokenName"/> is the collector's name in the sentences (#13313). Twin of <c>CollectorWatchReader.JudgeAsync</c>.
    /// </summary>
    internal async Task<WatchVerdict> JudgeWatchedRangeAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, Func<DateTime, string>? formatTime = null, bool overRows = false,
        bool needsGridRow = false, string? spokenName = null)
    {
        try
        {
            var range = await GetWatchedRangeAsync(serverId, collectorName, startUtc, endUtc, needsGridRow);
            if (spokenName is not null && range is not null)
            {
                range = range with { CollectorName = spokenName };
            }

            return range?.Judge(formatTime, overRows) ?? WatchVerdict.Unknown;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A cancelled scope can also end a running statement with DuckDB's own error. That is a cancel too (#13834). */
            ReadScope.Current.ThrowIfCancellationRequested();
            AppLogger.Warn("LocalDataService", $"The watched range of {collectorName} could not be read: {ex.Message}");
            return WatchVerdict.Unknown;
        }
    }

    /// <summary>The facts behind <see cref="JudgeWatchedRangeAsync"/>. Null for a collector nobody knows.</summary>
    internal async Task<WatchedRange?> GetWatchedRangeAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, bool needsGridRow = false)
    {
        if (!CollectorScheduleDefaults.All.ContainsKey(collectorName))
        {
            return null;
        }

        var interval = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            CollectorScheduleDefaults.ResolveFrequencyMinutes(collectorName, CollectorFrequencyMinutes?.Invoke(serverId, collectorName), fleetOverride: null));
        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Utc);
        var now = DateTime.UtcNow;
        var end = WatchedRange.ClipEnd(DateTime.SpecifyKind(endUtc, DateTimeKind.Utc), now);
        var gap = WatchedRange.Gap(start, end, interval);
        var azureSqlDatabase = collectorName == CpuUtilizationCollector.Instance.Name && await CpuStampsArePlatformUtcAsync(serverId);
        var range = new WatchedRange(
            collectorName, start, end, interval, CollectorWatchRules.CatchesUp(collectorName),
            ServerAddedUtc: RegisteredAtUtcLookup?.Invoke(serverId), MaxCatchup: CollectorWatchRules.MaxCatchup(collectorName, azureSqlDatabase));

        /* #12948: every server card asks this at each refresh, so the hot table answers alone when the archive holds nothing the SQL can
           reach. The log's own start comes from the archive's cached span. A rebuild of the archive views sends the read back to them. */
        var reach = start - (gap > TimeSpan.FromDays(1) ? gap : TimeSpan.FromDays(1));
        var generation = _duckDb.ArchiveViewGeneration;
        var archive = await GetArchiveSpanAsync("collection_log", "collection_time", CancellationToken.None);
        await ReadRunsAsync(CollectorWatchSqlOver(hotRuns: ArchiveHoldsNothingFrom(archive, reach), hotLogStart: archive is not null));
        if (archive is not null && _duckDb.ArchiveViewGeneration != generation)
        {
            archive = null;
            await ReadRunsAsync(CollectorWatchSql);
        }

        if (archive?.Oldest is { } archivedFrom && !(range.LogFromUtc <= archivedFrom))
        {
            range = range with { LogFromUtc = DateTime.SpecifyKind(archivedFrom, DateTimeKind.Utc) };
        }

        if (range.LaterRunUntil(now) is { } until)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = ArchiveHoldsNothingFrom(archive, reach)
                ? CollectorLaterRunSql.Replace("v_collection_log", "collection_log", StringComparison.Ordinal)
                : CollectorLaterRunSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = collectorName });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(until, DateTimeKind.Unspecified) });
            using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync() && !reader.IsDBNull(0) && Convert.ToInt64(reader.GetValue(2)) == 0)
            {
                range = range with { NextOkUtc = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), NextOkFresh = reader.GetBoolean(1) };
            }
        }

        if (range.NeedsPriorRun)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = ArchiveHoldsNothingFrom(archive, reach)
                ? CollectorPriorRunSql.Replace("v_collection_log", "collection_log", StringComparison.Ordinal)
                : CollectorPriorRunSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = collectorName });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(range.FirstCatchUpUtc!.Value, DateTimeKind.Unspecified) });
            using var reader = await command.ExecuteReaderAsync();
            if (await reader.ReadAsync() && !reader.IsDBNull(0) && Convert.ToInt64(reader.GetValue(1)) == 0)
            {
                range = range with { PriorOkUtc = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc) };
            }
        }

        /* Runs that stored nothing have no rows to lose, so the floor is asked only when it can change the verdict. */
        if (range is not { RowsStored: 0 } && (range.LastOkUtc ?? range.PriorOkUtc) is not null)
        {
            /* A run that caught up on the start covers it from the run before, and with no run in the range it lies after the end (#12948). */
            var heldTo = range.LastOkUtc is null && range.NextOkUtc is { } next ? next : end;
            var heldFrom = range.PriorOkUtc is { } prior && prior < start - gap ? prior : start - gap;
            var held = QueryWindowRelationOfCollector(collectorName) is { } relation
                ? await GetQueryWindowFloorAsync(relation, serverId, heldFrom, heldTo, includeAlsoCovered: false)
                : start;
            if (needsGridRow && range.RowsStored > 0 && QueryGridRelation(collectorName) is { } grid && !await HoldsRowAsync(grid, serverId, heldFrom, heldTo))
            {
                held = null;
            }

            range = range with { HeldFromUtc = held is { } at ? DateTime.SpecifyKind(at, DateTimeKind.Utc) : null };
        }

        return range;

        async Task ReadRunsAsync(string sql)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = collectorName });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            command.Parameters.Add(new DuckDBParameter { Value = (long)gap.TotalMinutes });
            using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            range = WithRuns(range, reader);
        }
    }

    /// <summary><paramref name="range"/> with the facts of one <see cref="CollectorWatchSql"/> row.</summary>
    private static WatchedRange WithRuns(WatchedRange range, System.Data.Common.DbDataReader reader)
    {
        DateTime? Time(int ordinal) => reader.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);
        long? Number(int ordinal) => reader.IsDBNull(ordinal) ? null : Convert.ToInt64(reader.GetValue(ordinal));

        DateTime? Before(DateTime? to, long? micros) => to?.AddTicks(-(micros ?? 0) * TimeSpan.TicksPerMicrosecond);

        static TimeSpan Length(long? micros) => TimeSpan.FromTicks((micros ?? 0) * TimeSpan.TicksPerMicrosecond);

        var holeTo = Time(9);
        var freshHoleTo = Time(18);
        return range with
        {
            OkRuns = Number(0) ?? 0,
            OtherRuns = Number(1) ?? 0,
            LostRuns = Number(2) ?? 0,
            FirstOkUtc = Time(3),
            LastOkUtc = Time(4),
            NextOkUtc = Time(5),
            RowsStored = Number(6),
            HoleCount = Number(7) ?? 0,
            HoleFromUtc = Before(holeTo, Number(8)),
            HoleToUtc = holeTo,
            TypicalMinutes = Number(10) / 60_000_000.0,
            LastOtherStatus = reader.IsDBNull(11) ? null : reader.GetString(11),
            LastOtherUtc = Time(12),
            LogFromUtc = Time(13),
            FirstOkFresh = reader.GetBoolean(14),
            NextOkFresh = reader.GetBoolean(15),
            FreshHoleCount = Number(16) ?? 0,
            FreshHoleFromUtc = Before(freshHoleTo, Number(17)),
            FreshHoleToUtc = freshHoleTo,
            HoleTotal = Length(Number(19)),
            FreshHoleTotal = Length(Number(20)),
        };
    }

    /// <summary><see cref="CollectorWatchSql"/> with the runs, the log's own start, or both read from the hot table alone.</summary>
    internal static string CollectorWatchSqlOver(bool hotRuns, bool hotLogStart) => WatchSqlOver(CollectorWatchSql, hotRuns, hotLogStart);

    private static string WatchSqlOver(string watchSql, bool hotRuns, bool hotLogStart)
    {
        const string logStart = "(SELECT MIN(collection_time) FROM v_collection_log)";
        const string logStartMark = "{log start}";
        var sql = watchSql.Replace(logStart, logStartMark, StringComparison.Ordinal);
        sql = hotRuns ? sql.Replace("v_collection_log", "collection_log", StringComparison.Ordinal) : sql;
        return sql.Replace(logStartMark, hotLogStart ? "(SELECT MIN(collection_time) FROM collection_log)" : logStart, StringComparison.Ordinal);
    }

    /// <summary>#13253: the relation behind a Queries grid. Its floor has no collector (query_stats, query_store) or counts runs as well
    /// (procedure_stats), so only its rows show that what the runs stored is still there. Null for any other collector.</summary>
    private static QueryWindowRelation? QueryGridRelation(string collectorName) => collectorName switch
    {
        "query_stats" => QueryWindowRelation.QueryStats,
        "procedure_stats" => QueryWindowRelation.ProcedureStats,
        "query_store" => QueryWindowRelation.QueryStoreStats,
        _ => null,
    };

    /// <summary>#13253: whether <paramref name="relation"/> holds a row of the server in the range, the hot table first and then the archive view.</summary>
    private async Task<bool> HoldsRowAsync(QueryWindowRelation relation, int serverId, DateTime fromUtc, DateTime toUtc)
    {
        var view = QueryWindowRelationView(relation);
        using var connection = await OpenConnectionAsync();
        foreach (var source in new[] { view[2..], view })
        {
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT 1 FROM {source} WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3 LIMIT 1";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(toUtc, DateTimeKind.Unspecified) });
            if (await command.ExecuteScalarAsync() is not null and not DBNull)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The window relation whose rows <paramref name="collectorName"/> stores, or null when no probe covers it.</summary>
    private static QueryWindowRelation? QueryWindowRelationOfCollector(string collectorName)
    {
        foreach (var relation in Enum.GetValues<QueryWindowRelation>())
        {
            if (string.Equals(QueryWindowRelationCollector(relation), collectorName, StringComparison.OrdinalIgnoreCase))
            {
                return relation;
            }
        }

        return null;
    }
}
