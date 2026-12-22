/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.ObjectReferences;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The read side of the per-day sums behind <c>get_object_usage</c> (#12402, <see cref="ObjectUsageDaySums"/>): which days of a window take
/// their sums, and the statement and executions SQL with those days' sums in place of their snapshots.
/// </summary>
public partial class LocalDataService
{
    /// <summary>
    /// The days of the window whose sums equal their raw rows now (a catalog fingerprint equal to the one the window's rows give), and the
    /// <c>collection_time</c> ranges of the days read from the raw rows. A store with no usable day, or no sums tables, plans the read
    /// without sums. With <paramref name="open"/> the plan runs on that connection, inside the caller's transaction.
    /// </summary>
    internal async Task<ObjectUsageDayPlan> PlanObjectUsageDaysAsync(int serverId, DateTime windowStartUtc, LockedConnection? open = null)
        => (await PlanObjectUsageDaysWithFingerprintsAsync(serverId, windowStartUtc, open)).Plan;

    /// <summary>
    /// <see cref="ObjectUsageDaySums.PlanSql"/> with each day's row count, newest collection id and execution sum after its other columns,
    /// so a plan keeps the fingerprints it was built from (#12566).
    /// </summary>
    private static readonly string PlanWithFingerprintsSql = ObjectUsageDaySums.PlanSql.Replace(
        "c.null_starts", "c.null_starts, c.row_count, c.max_collection_id, c.exec_sum", StringComparison.Ordinal);

    /// <summary>The plan of <see cref="PlanObjectUsageDaysAsync"/> and the fingerprint of each day it was built from (none when it read no day).</summary>
    internal async Task<ObjectUsagePlanRead> PlanObjectUsageDaysWithFingerprintsAsync(int serverId, DateTime windowStartUtc, LockedConnection? open = null)
    {
        var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
        using var own = open is null ? await OpenConnectionAsync() : null;
        var connection = open ?? own!;
        /* A store that holds only some of the sums tables reads every row. The check runs first: a statement that fails in the caller's transaction can abort it. */
        using (var present = connection.CreateCommand())
        {
            present.CommandText = ObjectUsageDaySums.TablesPresentSql;
            if (Convert.ToInt64(await present.ExecuteScalarAsync(), CultureInfo.InvariantCulture) != ObjectUsageDaySums.AllTables.Length)
            {
                return ObjectUsagePlanRead.NoDays;
            }
        }

        using (var usable = connection.CreateCommand())
        {
            usable.CommandText = ObjectUsageDaySums.UsableDaysSql;
            usable.Parameters.Add(new DuckDBParameter { Value = serverId });
            if (Convert.ToInt64(await usable.ExecuteScalarAsync(), CultureInfo.InvariantCulture) == 0)
            {
                return ObjectUsagePlanRead.NoDays;
            }
        }

        var days = new List<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)>();
        var counts = new List<string>();
        var anyNoStart = false;
        using (var command = connection.CreateCommand())
        {
            command.CommandText = PlanWithFingerprintsSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = start });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                days.Add((reader.GetDateTime(0), reader.GetDateTime(1), reader.GetDateTime(2), reader.GetBoolean(3)));
                anyNoStart |= Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture) > 0;
                counts.Add(string.Join('|', Enumerable.Range(5, 3).Select(i => Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
            }
        }

        /* A day that holds a row of an interval with a no-start snapshot is read from its rows, whichever day that snapshot sits on. */
        if (anyNoStart)
        {
            var tied = new HashSet<DateTime>();
            using var command = connection.CreateCommand();
            command.CommandText = ObjectUsageDaySums.TiedDaysSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = start });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                tied.Add(reader.GetDateTime(0));
            }

            for (var i = 0; i < days.Count; i++)
            {
                if (tied.Contains(days[i].Day))
                {
                    days[i] = (days[i].Day, days[i].MinCt, days[i].MaxCt, false);
                }
            }
        }

        var fingerprints = days.Select((d, i) => new ObjectUsageDayFingerprint(d.Day, counts[i], d.MinCt, d.MaxCt, d.Summed)).ToList();
        return new ObjectUsagePlanRead(ObjectUsageDaySums.BuildPlan(days).LookedAt(days.Count), fingerprints, anyNoStart);
    }

    /// <summary>How many times the split read runs before the single-transaction read takes over (#12566).</summary>
    private const int SplitReadTries = 2;

    /// <summary>
    /// True when two plans of one window leave the reads the same rows (#12566): equal summed days and fingerprints, and each raw range
    /// starting where it did. Rows past a range's upper bound are outside the raw predicate, so growth there or a later range is no change.
    /// </summary>
    internal static bool SameReadDays(ObjectUsagePlanRead first, ObjectUsagePlanRead second)
    {
        if (!first.Plan.SummedDays.SequenceEqual(second.Plan.SummedDays))
        {
            return false;
        }

        if (!first.Plan.UsesSums)
        {
            return true;
        }

        if (!first.Days.Where(d => d.Summed).SequenceEqual(second.Days.Where(d => d.Summed)))
        {
            return false;
        }

        var before = first.Plan.RawRanges;
        var after = second.Plan.RawRanges;
        return after.Count >= before.Count && before.Select((range, i) => range.From == after[i].From && range.To <= after[i].To).All(same => same);
    }

    /// <summary>
    /// The executions and references reads of one window and their plan (#12402), each in its own read-lock hold so a writer gets in between them (#12566),
    /// and a large window in slices of days (#12739). A changed plan or archive view, or a Query Store write (#12715), reruns the split read once,
    /// then the one-transaction read runs. Both reads take their raw rows up to the newest finished Query Store run (#12648, #12758).
    /// <paramref name="afterPlan"/>, <paramref name="betweenReads"/>, <paramref name="betweenBoundReads"/> and <paramref name="beforeSlice"/> are test seams.
    /// </summary>
    internal async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References)> ReadObjectUsageStatementsAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases = null, QueryTextScanCache? scanCache = null,
        Func<Task>? afterPlan = null, Func<Task>? betweenReads = null, Func<Task>? betweenBoundReads = null, Func<string, int, Task>? beforeSlice = null)
    {
        var token = ReadScope.Effective(CancellationToken.None);
        for (var attempt = 0; attempt < SplitReadTries; attempt++)
        {
            var generation = _duckDb.ArchiveViewGeneration;
            var planned = await PlanObjectUsageDaysTimedAsync(serverId, windowStartUtc, phases);
            var plan = planned.Plan;
            if (afterPlan is not null)
            {
                await afterPlan();
            }

            /* The newest finished run's collection_time bounds the raw rows of both reads, so a batch landing between them is outside both (#12648), with sums or without (#12758). */
            /* The write counter is read before the bound: a backfill slice or a delete at or below the bound that lands between the reads moves it (#12715). */
            var writes = _duckDb.QueryStoreRuns.Mark(serverId);
            var through = await ReadObjectUsageCollectedThroughTimedAsync(serverId, windowStartUtc, phases, betweenBoundReads);
            await _duckDb.YieldToPollingWriterAsync(token);
            var slices = await PlanObjectUsageSlicesTiedAsync(serverId, windowStartUtc, planned, phases, token);
            var executions = slices is null
                ? await GetObjectExecutionsAsync(serverId, databaseName, windowStartUtc, phases, plan, throughUtc: through)
                : await GetObjectExecutionsInSlicesAsync(serverId, databaseName, windowStartUtc, phases, plan, slices, through, beforeSlice, token);
            await _duckDb.YieldToPollingWriterAsync(token);
            if (betweenReads is not null)
            {
                await betweenReads();
            }

            var references = slices is null
                ? await GetObjectReferencesAsync(serverId, databaseName, windowStartUtc, executions, phases, scanCache, plan, throughUtc: through)
                : await GetObjectReferencesInSlicesAsync(serverId, databaseName, windowStartUtc, executions, phases, scanCache, plan, slices, through, beforeSlice, token);
            await _duckDb.YieldToPollingWriterAsync(token);

            /* The plan is read again under its own short hold: the reads took the days the first plan named, so an equal fingerprint means no day moved. */
            var again = await PlanObjectUsageDaysTimedAsync(serverId, windowStartUtc, phases);
            if (SameReadDays(planned, again) && generation == _duckDb.ArchiveViewGeneration && _duckDb.QueryStoreRuns.NoWriteSince(serverId, writes))
            {
                return (executions, references);
            }
        }

        return await ReadObjectUsageStatementsInOneTransactionAsync(serverId, databaseName, windowStartUtc, phases, scanCache, afterPlan);
    }

    private Task<ObjectUsagePlanRead> PlanObjectUsageDaysTimedAsync(int serverId, DateTime windowStartUtc, ReadPhaseSplit? phases)
        => phases is null
            ? PlanObjectUsageDaysWithFingerprintsAsync(serverId, windowStartUtc)
            : phases.TimeAsync("day sums plan", () => PlanObjectUsageDaysWithFingerprintsAsync(serverId, windowStartUtc));

    /// <summary>The newest <c>collection_time</c> of the server's rows the window's reads can take (#12648), below <c>$3</c> when it is given. $1 server_id, $2 the window start.</summary>
    private const string ObjectUsageCollectedThroughSql = @"
SELECT MAX(collection_time)
FROM v_query_store_stats
WHERE server_id = $1
AND   collection_time >= $2 - INTERVAL '1 day'/*BELOW*//*RECENT*/";

    /// <summary>
    /// The upper bound of the split read's raw rows (#12648, #12758): the newest <c>collection_time</c> in the window, read under its own short hold,
    /// and below the oldest Query Store run still writing. The runs are read after the newest stamp, so a run whose batch that read took is
    /// still listed or has landed every batch. With no row it is the minimum, which no row is at or below.
    /// </summary>
    internal async Task<DateTime> ReadObjectUsageCollectedThroughAsync(int serverId, DateTime windowStartUtc, Func<Task>? betweenBoundReads)
    {
        var newest = await ReadObjectUsageNewestCollectionAsync(serverId, windowStartUtc, null);
        if (betweenBoundReads is not null)
        {
            await betweenBoundReads();
        }

        if (newest is not { } through || _duckDb.QueryStoreRuns.Oldest(serverId) is not { } inFlight || through < inFlight)
        {
            return newest ?? DateTime.MinValue;
        }

        return await ReadObjectUsageNewestCollectionAsync(serverId, windowStartUtc, inFlight) ?? DateTime.MinValue;
    }

    /// <summary>The newest stamp is looked for in the last 2 days before the bound first: a row there is the window's newest, and the read skips older files (#12779).</summary>
    private async Task<DateTime?> ReadObjectUsageNewestCollectionAsync(int serverId, DateTime windowStartUtc, DateTime? belowUtc)
    {
        var recent = (belowUtc ?? DateTime.UtcNow).AddDays(-2);
        return await ReadObjectUsageNewestCollectionSinceAsync(serverId, windowStartUtc, belowUtc, recent)
            ?? await ReadObjectUsageNewestCollectionSinceAsync(serverId, windowStartUtc, belowUtc, null);
    }

    private async Task<DateTime?> ReadObjectUsageNewestCollectionSinceAsync(int serverId, DateTime windowStartUtc, DateTime? belowUtc, DateTime? sinceUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = ObjectUsageCollectedThroughSql
            .Replace("/*BELOW*/", belowUtc is null ? string.Empty : "\nAND   collection_time < $3", StringComparison.Ordinal)
            .Replace(
                "/*RECENT*/",
                sinceUtc is { } since ? "\nAND   collection_time >= TIMESTAMP '" + since.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'" : string.Empty,
                StringComparison.Ordinal);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
        if (belowUtc is { } below)
        {
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(below, DateTimeKind.Unspecified) });
        }

        return await command.ExecuteScalarAsync() is DateTime newest ? newest : null;
    }

    private Task<DateTime> ReadObjectUsageCollectedThroughTimedAsync(int serverId, DateTime windowStartUtc, ReadPhaseSplit? phases, Func<Task>? betweenBoundReads)
        => phases is null
            ? ReadObjectUsageCollectedThroughAsync(serverId, windowStartUtc, betweenBoundReads)
            : phases.TimeAsync("collected through", () => ReadObjectUsageCollectedThroughAsync(serverId, windowStartUtc, betweenBoundReads));

    /// <summary>
    /// <paramref name="sql"/> with its <c>/*RESIDUAL*/</c> rows limited to <c>collection_time</c> at or below <paramref name="throughUtc"/> (#12648)
    /// and to the days of <paramref name="slice"/> (#12739), or as it is with neither.
    /// </summary>
    internal static string ObjectUsageThroughSqlFor(string sql, DateTime? throughUtc, ObjectUsageSlice? slice = null)
    {
        var limit = (throughUtc is null ? string.Empty : "\n    AND   collection_time <= TIMESTAMP '" + throughUtc.Value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'")
            + (slice is null ? string.Empty : "\n    AND   " + slice.Predicate);
        return limit.Length == 0 ? sql : sql.Replace("/*RESIDUAL*/", limit, StringComparison.Ordinal);
    }

    /// <summary><paramref name="sql"/> with its raw rows limited to the plan's raw days, then as <see cref="ObjectUsageThroughSqlFor"/> limits them.
    /// The summed days are not limited.</summary>
    private static string ObjectUsageRawDaysSqlFor(string sql, ObjectUsageDayPlan plan, DateTime? throughUtc, ObjectUsageSlice? slice)
        => ObjectUsageThroughSqlFor(
            sql.Replace("/*RESIDUAL*/", "\n    AND   " + plan.RawPredicate + "/*RESIDUAL*/", StringComparison.Ordinal), throughUtc, slice);

    /// <summary>The plan, executions and references reads on one connection in one transaction (#12402), so a build of a day between
    /// them cannot change what the reads take from the sums. It holds the read lock for all three reads.</summary>
    private async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References)> ReadObjectUsageStatementsInOneTransactionAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases, QueryTextScanCache? scanCache, Func<Task>? afterPlan)
    {
        using var connection = await OpenConnectionAsync();
        using (var begin = connection.CreateCommand())
        {
            begin.CommandText = "BEGIN TRANSACTION";
            await begin.ExecuteNonQueryAsync();
        }

        var plan = phases is null
            ? await PlanObjectUsageDaysAsync(serverId, windowStartUtc, connection)
            : await phases.TimeAsync("day sums plan", () => PlanObjectUsageDaysAsync(serverId, windowStartUtc, connection));
        if (afterPlan is not null)
        {
            await afterPlan();
        }

        var executions = await GetObjectExecutionsAsync(serverId, databaseName, windowStartUtc, phases, plan, connection);
        var references = await GetObjectReferencesAsync(serverId, databaseName, windowStartUtc, executions, phases, scanCache, plan, connection);
        using (var commit = connection.CreateCommand())
        {
            commit.CommandText = "COMMIT";
            await commit.ExecuteNonQueryAsync();
        }

        return (executions, references);
    }

    /// <summary>
    /// <see cref="ObjectUsageStatementsSql"/> with the plan's summed days read from the sums tables: the raw rows are limited to the plan's
    /// days, the summed days' distinct texts join the window's texts, and their executions join the deduped snapshots' counts. With a slice
    /// and <paramref name="keyCount"/> above 0 it reads only the rows of that many keys, bound from <c>$4</c> as a database name and a query id each (#12739).
    /// </summary>
    internal static string ObjectUsageStatementsSqlFor(ObjectUsageDayPlan? plan, DateTime? throughUtc = null, ObjectUsageSlice? slice = null, int keyCount = 0)
    {
        var template = slice is null ? ObjectUsageStatementsSql : keyCount == 0 ? ObjectUsageStatementsSliceSql : ObjectUsageStatementsCatchUpSql;
        var sql = ObjectUsageStatementsSqlFromTemplate(template, plan, throughUtc, slice);
        return keyCount == 0 ? sql : sql.Replace("/*KEYS*/", ObjectUsageCatchUpKeyRows(keyCount), StringComparison.Ordinal);
    }

    private static string ObjectUsageStatementsSqlFromTemplate(string template, ObjectUsageDayPlan? plan, DateTime? throughUtc, ObjectUsageSlice? slice)
    {
        if (plan is null || !plan.UsesSums)
        {
            return ObjectUsageThroughSqlFor(template, throughUtc, slice);
        }

        var days = slice is null ? plan.DayList : slice.DayList(plan);
        var raw = ObjectUsageRawDaysSqlFor(template, plan, throughUtc, slice);
        if (days.Length == 0)
        {
            return raw;
        }

        return raw
            .Replace(
                "/*SUMS_TEXTS*/",
                " UNION ALL SELECT t.database_name, t.query_id, d.query_text"
                + " FROM (SELECT DISTINCT database_name, query_id, text_hash FROM object_usage_day_texts WHERE server_id = $1 AND day IN (" + days + ")) AS t"
                + " LEFT JOIN object_usage_text_dim AS d ON d.text_hash = t.text_hash",
                StringComparison.Ordinal)
            .Replace(
                "/*SUMS_FROM*/deduped",
                "(SELECT database_name, query_id, newest FROM deduped UNION ALL"
                + " SELECT st.database_name, st.query_id, struct_pack(execution_count := st.executions, last_execution_time := st.last_execution_time)"
                + " FROM object_usage_day_statements AS st"
                + " JOIN wanted AS w ON w.database_name = st.database_name AND w.query_id IS NOT DISTINCT FROM st.query_id"
                + " WHERE st.server_id = $1 AND st.day IN (" + days + ")) AS deduped",
                StringComparison.Ordinal);
    }

    /// <summary><see cref="ObjectUsageExecutionsSql"/> with the plan's summed days' module sums in place of their snapshots.</summary>
    internal static string ObjectUsageExecutionsSqlFor(ObjectUsageDayPlan? plan, DateTime? throughUtc = null, ObjectUsageSlice? slice = null)
    {
        if (plan is null || !plan.UsesSums)
        {
            return ObjectUsageThroughSqlFor(ObjectUsageExecutionsSql, throughUtc, slice);
        }

        var days = slice is null ? plan.DayList : slice.DayList(plan);
        var raw = ObjectUsageRawDaysSqlFor(ObjectUsageExecutionsSql, plan, throughUtc, slice);
        if (days.Length == 0)
        {
            return raw;
        }

        return raw
            .Replace(
                "/*SUMS_FROM*/deduped",
                "(SELECT newest FROM deduped UNION ALL"
                + " SELECT struct_pack(module_name := m.module_name, execution_count := m.executions, last_execution_time := m.last_execution_time)"
                + " FROM object_usage_day_modules AS m"
                + " WHERE m.server_id = $1 AND m.database_name = $2 AND m.day IN (" + days + ")) AS deduped",
                StringComparison.Ordinal);
    }
}

/// <summary>One day of a window as its plan read it (#12566): the fingerprint counts as text, the <c>collection_time</c> bounds, and whether the plan takes its sums.</summary>
internal sealed record ObjectUsageDayFingerprint(DateTime Day, string Counts, DateTime MinCt, DateTime MaxCt, bool Summed);

/// <summary>A plan and the fingerprint of each day it was built from (#12566), and whether any of its rows has no interval start.</summary>
internal sealed record ObjectUsagePlanRead(ObjectUsageDayPlan Plan, IReadOnlyList<ObjectUsageDayFingerprint> Days, bool AnyNoStart = false)
{
    /// <summary>The plan of a store with no usable sums: it read no day.</summary>
    internal static readonly ObjectUsagePlanRead NoDays = new(ObjectUsageDayPlan.None, []);
}
