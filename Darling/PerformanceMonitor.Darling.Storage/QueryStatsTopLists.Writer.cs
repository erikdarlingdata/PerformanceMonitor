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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

public static partial class QueryStatsTopLists
{
    /// <summary>The most missing older days one tick builds.</summary>
    internal const int OlderDaysPerTick = 2;

    /// <summary>The days after a day on which the io daily's refresh policy can still change it.</summary>
    private const int RefreshedDays = 5;

    /// <summary>The minute from which the io hourly is expected to hold the hour before.</summary>
    private const int SoFarDueMinute = 29;

    /// <summary>The wait after the start of the io daily's refresh, so the refresh has ended.</summary>
    private static readonly TimeSpan DailyRefreshMargin = TimeSpan.FromMinutes(15);

    private static readonly TimeSpan DailyRefreshStart =
        TimescaleSupport.DailyRefreshStartTimeFor(TimescaleSupport.QueryStatsIoDailyView)!.Value;

    /// <summary>What one tick did: the lists it found due, built, left for the next tick and failed to build, and whether a manual refresh held the lock.</summary>
    public sealed record TickResult(int Due, int Built, int Deferred, int Failed, bool Skipped);

    /// <summary>One row of <see cref="ListTable"/>, without its cuts.</summary>
    internal readonly record struct StoredList(bool SoFar, DateTime Bucket, DateTime ThroughAt, DateTime BuiltAt);

    private readonly record struct ListToBuild(string View, bool SoFar, DateTime From, DateTime To);

    /// <summary>
    /// Deletes the lists of days the io daily has to rebuild, builds the lists that are due, each in its own transaction, and then deletes the ones past
    /// <see cref="KeepDays"/>. <paramref name="full"/> looks for missing lists even when <see cref="IsDue"/> finds nothing. A manual refresh that holds the
    /// lock ends the tick.
    /// </summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource source, DateTime nowUtc, bool full, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);

        var stored = await ReadStoredAsync(source, cancellationToken);
        if (!full && !IsDue(stored, nowUtc))
        {
            return new TickResult(0, 0, 0, 0, false);
        }

        var rollups = await TimescaleSupport.DetectRollupsAsync(source, cancellationToken);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(source, rollups, cancellationToken);
        if (coverage.WholeThrough(TimescaleSupport.QueryStatsIoDailyView) is not DateTime dailyEnd
            || coverage.WholeThrough(TimescaleSupport.QueryStatsIoHourlyView) is not DateTime hourlyEnd
            || !coverage.IoDailyUnsettled.TryGetValue(TimescaleSupport.QueryStatsIoDailyView, out var unsettled))
        {
            return new TickResult(0, 0, 0, 0, false);
        }

        var changed = stored.Where(l => !l.SoFar && IsUnsettled(unsettled, l.Bucket)).ToList();
        if (changed.Count > 0)
        {
            await using var connection = await source.OpenConnectionAsync(cancellationToken);
            foreach (var list in changed)
            {
                await DeleteRangeAsync(connection, TimescaleSupport.QueryStatsIoDailyView, list.Bucket, list.Bucket.AddDays(1), cancellationToken);
                stored.Remove(list);
            }
        }

        var (lists, deferred) = Plan(stored, nowUtc, dailyEnd, hourlyEnd, coverage.FloorOf(TimescaleSupport.QueryStatsIoDailyView), unsettled);
        var built = 0;
        var failed = 0;
        var skipped = false;
        foreach (var list in lists)
        {
            try
            {
                if (!await BuildAsync(source, list, nowUtc, cancellationToken))
                {
                    skipped = true;
                    break;
                }

                built++;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                failed++;
                logger?.LogWarning(ex, "The stored top query list from {From:yyyy-MM-dd HH:mm} to {To:yyyy-MM-dd HH:mm} UTC could not be built", list.From, list.To);
            }
        }

        if (built > 0)
        {
            await PruneAsync(source, nowUtc.Date.AddDays(-KeepDays), cancellationToken);
        }

        return new TickResult(lists.Count + deferred, built, deferred, failed, skipped);
    }

    /// <summary>Whether the stored lists alone show that one is missing or old at <paramref name="nowUtc"/>. It reads no rollup.</summary>
    internal static bool IsDue(IReadOnlyList<StoredList> stored, DateTime nowUtc)
    {
        var soFar = stored.Where(l => l.SoFar).Select(l => (DateTime?)l.ThroughAt).Max();
        var settled = nowUtc.AddMinutes(-15);
        var hour = settled.Date.AddHours(settled.Hour);
        if (soFar is not DateTime through
            || (through < hour && (nowUtc.Minute >= SoFarDueMinute || hour - through > TimeSpan.FromHours(1))))
        {
            return true;
        }

        var newest = NewestFinishedDay(nowUtc);
        return !stored.Any(l => !l.SoFar && l.Bucket == newest) || stored.Any(l => IsOutdated(l, nowUtc - DailyRefreshMargin));
    }

    /// <summary>
    /// Deletes the lists that a refresh of <paramref name="view"/> over <c>[from, to)</c> can change: the touched days for the io daily, the list of
    /// today so far for the io hourly. A store without the tables answers 0. Never takes the lock: the refresh path holds it.
    /// </summary>
    public static async Task<int> DeleteRangeAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var lists = view switch
        {
            TimescaleSupport.QueryStatsIoDailyView => "NOT so_far AND bucket >= date_trunc('day', $1::timestamp) AND bucket < $2::timestamp",
            TimescaleSupport.QueryStatsIoHourlyView => "so_far AND through_at > $1::timestamp AND bucket < $2::timestamp",
            _ => throw new ArgumentOutOfRangeException(nameof(view), view, "No stored top query list is built from this view."),
        };

        try
        {
            using var command = new NpgsqlCommand($@"
WITH lists AS (DELETE FROM collect.{ListTable} WHERE {lists} RETURNING so_far, bucket),
pairs AS (DELETE FROM collect.{PairTable} AS p USING lists AS l WHERE p.so_far = l.so_far AND p.bucket = l.bucket)
SELECT count(*)::integer FROM lists", connection)
            {
                CommandTimeout = QueryStatsIoDailyCount.CommandTimeoutSeconds,
            };
            command.Parameters.Add(Timestamp(from));
            command.Parameters.Add(Timestamp(to));
            return (int)(await command.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return 0;
        }
    }

    private static DateTime NewestFinishedDay(DateTime nowUtc) => (nowUtc - DailyRefreshStart).Date.AddDays(-1);

    private static bool IsOutdated(StoredList list, DateTime startedBy) => !list.SoFar && IsOutdated(list.Bucket, list.BuiltAt, startedBy);

    /// <summary>Whether the list of <paramref name="day"/> was built before the end of the newest refresh of the io daily that can change that day,
    /// out of the refreshes that started by <paramref name="startedBy"/>.</summary>
    internal static bool IsOutdated(DateTime day, DateTime builtAt, DateTime startedBy)
    {
        var newest = (startedBy - DailyRefreshStart).Date;
        var last = day.AddDays(RefreshedDays);
        return builtAt < (newest < last ? newest : last) + DailyRefreshStart + DailyRefreshMargin;
    }

    private static bool IsUnsettled(IReadOnlyList<(DateTime From, DateTime To)> unsettled, DateTime day) =>
        unsettled.Any(u => u.From < day.AddDays(1) && u.To > day);

    /// <summary>
    /// The lists to build, in order, and how many missing older days are left for the next tick. With a list of today so far, once an hour, the list
    /// with the oldest build is built again: a restore, an older build or a forced refresh can change a day with nothing left in the log.
    /// </summary>
    private static (List<ListToBuild> Lists, int Deferred) Plan(
        IReadOnlyList<StoredList> stored, DateTime nowUtc, DateTime dailyEnd, DateTime hourlyEnd, DateTime? dailyFloor,
        IReadOnlyList<(DateTime From, DateTime To)> unsettled)
    {
        var lists = new List<ListToBuild>();
        if (dailyEnd < hourlyEnd && !stored.Any(l => l.SoFar && l.Bucket == dailyEnd && l.ThroughAt >= hourlyEnd))
        {
            lists.Add(new ListToBuild(TimescaleSupport.QueryStatsIoHourlyView, true, dailyEnd, hourlyEnd));
        }

        var days = stored.Where(l => IsOutdated(l, nowUtc - DailyRefreshMargin) && l.Bucket < dailyEnd).Select(l => l.Bucket).ToList();
        var deferred = 0;
        if (dailyFloor is DateTime floor)
        {
            var firstDay = floor == floor.Date ? floor : floor.Date.AddDays(1);
            var firstKept = nowUtc.Date.AddDays(-KeepDays);
            var held = stored.Where(l => !l.SoFar).Select(l => l.Bucket).ToHashSet();
            var newest = NewestFinishedDay(nowUtc);
            var older = 0;
            for (var day = dailyEnd.Date.AddDays(-1); day >= firstDay && day >= firstKept; day = day.AddDays(-1))
            {
                if (held.Contains(day) || IsUnsettled(unsettled, day))
                {
                    continue;
                }

                if (day == newest || older++ < OlderDaysPerTick)
                {
                    days.Add(day);
                }
                else
                {
                    deferred++;
                }
            }

            var recheck = stored
                .Where(l => !l.SoFar && l.Bucket >= firstDay && l.Bucket >= firstKept && l.Bucket < dailyEnd && l.BuiltAt < nowUtc.AddDays(-1) && !days.Contains(l.Bucket))
                .OrderBy(l => l.BuiltAt).ThenBy(l => l.Bucket)
                .Take(lists.Count)
                .ToList();
            days.AddRange(recheck.Select(l => l.Bucket));
        }

        lists.AddRange(days.OrderByDescending(d => d).Select(d => new ListToBuild(TimescaleSupport.QueryStatsIoDailyView, false, d, d.AddDays(1))));
        return (lists, deferred);
    }

    private static async Task<List<StoredList>> ReadStoredAsync(NpgsqlDataSource source, CancellationToken cancellationToken)
    {
        await using var command = source.CreateCommand($"SELECT so_far, bucket, through_at, built_at FROM collect.{ListTable}");
        command.CommandTimeout = QueryStatsIoDailyCount.CommandTimeoutSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var stored = new List<StoredList>();
        while (await reader.ReadAsync(cancellationToken))
        {
            stored.Add(new StoredList(reader.GetBoolean(0), reader.GetDateTime(1), reader.GetDateTime(2), reader.GetDateTime(3)));
        }

        return stored;
    }

    /// <summary>
    /// The statement that builds one list. $1 its start, $2 its end, $3 <c>so_far</c>, $4 <c>built_at</c>. A cut is the first sum left out, or the
    /// largest sum of a pair with a NULL name when that is larger.
    /// </summary>
    internal static string BuildSql(string view) => $@"
WITH g AS MATERIALIZED (
    SELECT database_name, query_hash, sum(worker_time_sum) AS w, sum(elapsed_time_sum) AS e, sum(execution_count_sum) AS x
    FROM collect.{view}
    WHERE bucket >= $1 AND bucket < $2 AND sample_count IS NOT NULL
    GROUP BY database_name, query_hash
),
tw AS MATERIALIZED ({TopSql("w")}),
te AS MATERIALIZED ({TopSql("e")}),
tx AS MATERIALIZED ({TopSql("x")}),
listed AS (
    SELECT database_name, query_hash FROM tw WHERE r <= {PairsPerMeasure}
    UNION
    SELECT database_name, query_hash FROM te WHERE r <= {PairsPerMeasure}
    UNION
    SELECT database_name, query_hash FROM tx WHERE r <= {PairsPerMeasure}
),
stored AS (
    INSERT INTO collect.{PairTable} (so_far, bucket, database_name, query_hash, worker_time_sum, elapsed_time_sum, execution_count_sum)
    SELECT $3, $1, g.database_name, g.query_hash, g.w, g.e, g.x
    FROM listed AS l
    JOIN g ON g.database_name = l.database_name AND g.query_hash = l.query_hash
    RETURNING 1
)
INSERT INTO collect.{ListTable} (so_far, bucket, through_at, worker_time_cut, elapsed_time_cut, execution_count_cut, pairs, built_at)
SELECT $3, $1, $2, {CutSql("tw", "w")}, {CutSql("te", "e")}, {CutSql("tx", "x")}, (SELECT count(*)::integer FROM stored), $4";

    private static string TopSql(string measure) => $@"
    SELECT database_name, query_hash, {measure} AS v, row_number() OVER (ORDER BY {measure} DESC, database_name, query_hash) AS r
    FROM g
    WHERE database_name IS NOT NULL AND query_hash IS NOT NULL AND {measure} > 0
    ORDER BY {measure} DESC, database_name, query_hash
    LIMIT {PairsPerMeasure + 1}";

    private static string CutSql(string top, string measure) => $@"
    GREATEST(
        coalesce((SELECT max(v) FILTER (WHERE r = {PairsPerMeasure + 1}) FROM {top}), 0),
        coalesce((SELECT max({measure}) FROM g WHERE database_name IS NULL OR query_hash IS NULL), 0))";

    /// <summary>Replaces one list in one transaction, and every other list of today so far with it. False when a manual refresh holds the lock.</summary>
    private static async Task<bool> BuildAsync(NpgsqlDataSource source, ListToBuild list, DateTime nowUtc, CancellationToken cancellationToken)
    {
        await using var connection = await source.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        using (var @lock = new NpgsqlCommand("SELECT pg_try_advisory_xact_lock_shared($1)", connection, transaction)
        {
            CommandTimeout = QueryStatsIoDailyCount.CommandTimeoutSeconds,
        })
        {
            @lock.Parameters.AddWithValue(QueryStatsIoDailyCount.LockKey);
            if (await @lock.ExecuteScalarAsync(cancellationToken) is not true)
            {
                await transaction.RollbackAsync(CancellationToken.None);
                return false;
            }
        }

        foreach (var table in new[] { PairTable, ListTable })
        {
            using var delete = new NpgsqlCommand($"DELETE FROM collect.{table} WHERE so_far = $1 AND (so_far OR bucket = $2)", connection, transaction)
            {
                CommandTimeout = QueryStatsIoDailyCount.CommandTimeoutSeconds,
            };
            delete.Parameters.AddWithValue(list.SoFar);
            delete.Parameters.Add(Timestamp(list.From));
            await delete.ExecuteNonQueryAsync(cancellationToken);
        }

        using (var build = new NpgsqlCommand(BuildSql(list.View), connection, transaction) { CommandTimeout = QueryStatsIoDailyCount.CommandTimeoutSeconds })
        {
            build.Parameters.Add(Timestamp(list.From));
            build.Parameters.Add(Timestamp(list.To));
            build.Parameters.AddWithValue(list.SoFar);
            build.Parameters.Add(Timestamp(nowUtc));
            await build.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return true;
    }

    private static async Task PruneAsync(NpgsqlDataSource source, DateTime firstKept, CancellationToken cancellationToken)
    {
        await using var command = source.CreateCommand($@"
WITH pairs AS (DELETE FROM collect.{PairTable} WHERE bucket < $1)
DELETE FROM collect.{ListTable} WHERE bucket < $1");
        command.CommandTimeout = QueryStatsIoDailyCount.CommandTimeoutSeconds;
        command.Parameters.Add(Timestamp(firstKept));
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static NpgsqlParameter Timestamp(DateTime value) =>
        new() { Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp };
}
