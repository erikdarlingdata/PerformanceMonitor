/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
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

    /// <summary>The columns of <see cref="ObjectUsageDaySums.FingerprintSql"/> from the groups of <see cref="ArchiveDayRows.SourceSql"/> (#12953).</summary>
    private const string KeptFingerprintSql = @"
SELECT
    day,
    CAST(sum(row_count) AS BIGINT) AS row_count,
    max(max_collection_id) AS max_collection_id,
    sum(exec_sum) AS exec_sum,
    min(min_ct) AS min_ct,
    max(max_ct) AS max_ct,
    CAST(sum(null_starts) AS BIGINT) AS null_starts
FROM ";

    /// <summary>
    /// Runs <paramref name="keptSql"/>, which opens only the archive files it names (#12953), or <paramref name="viewSql"/> when it is null
    /// or fails: a listed file can be gone by the time the statement opens it. DuckDB has the whole result when the reader is returned.
    /// </summary>
    private static async Task<DbDataReader> ExecuteOverKeptFilesAsync(DuckDBCommand command, string? keptSql, string viewSql, string? profileName = null)
    {
        if (keptSql is not null)
        {
            try
            {
                command.CommandText = keptSql;
                return await RunAsync();
            }
            catch (DuckDBException ex) when (!ReadScope.IsCancelled)
            {
                AppLogger.Warn("ObjectUsage", $"Could not read the listed Query Store archive files ({ex.Message}); reading the archive view instead");
            }
        }

        command.CommandText = viewSql;
        return await RunAsync();

        async Task<DbDataReader> RunAsync() =>
            profileName is null ? await command.ExecuteReaderAsync() : await command.ExecuteProfiledReaderAsync(profileName);
    }

    /// <summary><paramref name="sql"/> over the hot table and only the archive files that hold the days <paramref name="plan"/> reads raw (#12953),
    /// those of one <paramref name="database"/> when it is given. Null with no kept rows.</summary>
    private static string? OverKeptFiles(
        string sql, ArchiveDayRows? kept, int serverId, DateTime windowStartUtc, ObjectUsageDayPlan plan, DateTime? throughUtc, string? database = null) =>
        kept is null
            ? null
            : sql.Replace(
                "v_query_store_stats",
                DuckDbInitializer.HotWithArchiveFilesSql("query_store_stats", kept.FilesHolding(serverId, windowStartUtc, throughUtc, plan.SummedDays, database)),
                StringComparison.Ordinal);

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
            /* #12953: the caller's transaction keeps the statement over the view. */
            var kept = open is null ? _duckDb.ArchiveDayRowsNow() : null;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = start });
            using var reader = await ExecuteOverKeptFilesAsync(
                command,
                kept is null
                    ? null
                    : PlanWithFingerprintsSql.Replace(
                        ObjectUsageDaySums.FingerprintSql, KeptFingerprintSql + kept.SourceSql(serverId, start, "$2") + " GROUP BY 1", StringComparison.Ordinal),
                PlanWithFingerprintsSql);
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
        return new ObjectUsagePlanRead(ObjectUsageDaySums.BuildPlan(days).LookedAt(days.Count), fingerprints);
    }

    /// <summary>How many times the split read runs before the single-transaction read takes over (#12566).</summary>
    private const int SplitReadTries = 2;

    /// <summary>
    /// True when the catalog still holds each day the plan summed, usable and with the fingerprint the plan read (#12566). A build or a
    /// removal of a day changes its row. The write mark and the archive generation see the raw rows change, all but those of a run still writing, which the bound leaves out (#12496).
    /// </summary>
    private async Task<bool> SummedDaysStillCatalogedAsync(int serverId, ObjectUsagePlanRead planned)
    {
        if (!planned.Plan.UsesSums)
        {
            return true;
        }

        var cataloged = new HashSet<ObjectUsageDayFingerprint>();
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT CAST(day AS TIMESTAMP), min_ct, max_ct, row_count, max_collection_id, exec_sum FROM object_usage_day_catalog"
            + " WHERE server_id = $1 AND usable AND day IN (" + planned.Plan.DayList + ")";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var counts = string.Join('|', Enumerable.Range(3, 3).Select(i => Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)));
            cataloged.Add(new ObjectUsageDayFingerprint(reader.GetDateTime(0), counts, reader.GetDateTime(1), reader.GetDateTime(2), true));
        }

        return planned.Days.Where(d => d.Summed).All(cataloged.Contains);
    }

    /// <summary>
    /// The executions and references reads of one window and their plan (#12402), each in its own read-lock hold so a writer gets in between them (#12566).
    /// A changed summed day or archive view, or a Query Store write (#12715), reruns the split read once, then the one-transaction read runs.
    /// Both reads take their raw rows up to the newest finished Query Store run (#12648, #12758).
    /// <paramref name="afterPlan"/>, <paramref name="betweenReads"/> and <paramref name="betweenBoundReads"/> are test seams.
    /// </summary>
    internal async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References)> ReadObjectUsageStatementsAsync(
        int serverId, string databaseName, DateTime windowStartUtc, ReadPhaseSplit? phases = null, QueryTextScanCache? scanCache = null,
        Func<Task>? afterPlan = null, Func<Task>? betweenReads = null, Func<Task>? betweenBoundReads = null)
    {
        var token = ReadScope.Effective(CancellationToken.None);
        for (var attempt = 0; attempt < SplitReadTries; attempt++)
        {
            var generation = _duckDb.ArchiveViewGeneration;
            /* The write mark is read before the plan and the bound: a run, a backfill slice or a delete that lands rows after either moves it (#12715, #12496). */
            var writes = _duckDb.QueryStoreRuns.Mark(serverId);
            var planned = await PlanObjectUsageDaysTimedAsync(serverId, windowStartUtc, phases);
            var plan = planned.Plan;
            if (afterPlan is not null)
            {
                await afterPlan();
            }

            /* The newest finished run's collection_time bounds the raw rows of both reads, so a batch landing between them is outside both (#12648), with sums or without (#12758). */
            var through = await ReadObjectUsageCollectedThroughTimedAsync(serverId, windowStartUtc, phases, betweenBoundReads);
            var atBound = _duckDb.QueryStoreRuns.Mark(serverId);
            if (atBound.Count != writes.Count || (plan.UsesSums && atBound.RunsEnded != writes.RunsEnded))
            {
                /* A write fails the check after the reads. The bound takes an ended run's rows, and a summed day may hold some of them (#12496). */
                continue;
            }

            await _duckDb.YieldToPollingWriterAsync(token);
            var executions = await GetObjectExecutionsAsync(serverId, databaseName, windowStartUtc, phases, plan, throughUtc: through);
            await _duckDb.YieldToPollingWriterAsync(token);
            if (betweenReads is not null)
            {
                await betweenReads();
            }

            var references = await GetObjectReferencesAsync(serverId, databaseName, windowStartUtc, executions, phases, scanCache, plan, throughUtc: through);
            await _duckDb.YieldToPollingWriterAsync(token);

            /* The catalog is read again under its own short hold: the reads took the days the plan named, so an equal row means no day moved. */
            var cataloged = phases is null
                ? await SummedDaysStillCatalogedAsync(serverId, planned)
                : await phases.TimeAsync("day sums plan", () => SummedDaysStillCatalogedAsync(serverId, planned));
            if (cataloged && generation == _duckDb.ArchiveViewGeneration && _duckDb.QueryStoreRuns.NoWriteSince(serverId, writes))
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

    /// <summary>
    /// The newest stamp in the window, below <paramref name="belowUtc"/> when given. An archive file can hold a newer one than the hot table
    /// (a backfill slice after a reset, an import), so it is the later of the hot table's and the whole view's, the view's read once per
    /// archive rows generation (#12496). A whole-view stamp at or above the bound answers nothing, and the view is read below the bound.
    /// </summary>
    private async Task<DateTime?> ReadObjectUsageNewestCollectionAsync(int serverId, DateTime windowStartUtc, DateTime? belowUtc)
    {
        var generation = _duckDb.ArchiveRowsGeneration("query_store_stats");
        var stored = await _duckDb.ArchiveSpans.GetOrReadAsync(
            "object_usage_newest:" + serverId.ToString(CultureInfo.InvariantCulture), generation,
            async () => await ReadObjectUsageStoredNewestAsync(serverId)) as DateTime?;
        if (stored is { } newest && belowUtc is { } bound && newest >= bound)
        {
            /* The last 2 days before the bound first: a row there is the newest, and the read skips older files (#12758). */
            return await ReadObjectUsageNewestCollectionSinceAsync(serverId, windowStartUtc, belowUtc, bound.AddDays(-2))
                ?? await ReadObjectUsageNewestCollectionSinceAsync(serverId, windowStartUtc, belowUtc, null);
        }

        var floor = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified).AddDays(-1);
        if (stored < floor)
        {
            stored = null;
        }

        var hot = await ReadObjectUsageHotNewestAsync(serverId, floor, belowUtc);
        return hot is null || stored > hot ? stored : hot;
    }

    /// <summary>The newest stamp of the server's rows, hot and archived.</summary>
    private async Task<object?> ReadObjectUsageStoredNewestAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT MAX(collection_time) FROM v_query_store_stats WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is DateTime newest ? newest : null;
    }

    private async Task<DateTime?> ReadObjectUsageHotNewestAsync(int serverId, DateTime floor, DateTime? belowUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT MAX(collection_time) FROM query_store_stats WHERE server_id = $1 AND collection_time >= $2"
            + (belowUtc is null ? string.Empty : " AND collection_time < $3");
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = floor });
        if (belowUtc is { } below)
        {
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(below, DateTimeKind.Unspecified) });
        }

        return await command.ExecuteScalarAsync() is DateTime newest ? newest : null;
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

    /// <summary><paramref name="sql"/> with its <c>/*RESIDUAL*/</c> rows limited to <c>collection_time</c> at or below <paramref name="throughUtc"/> (#12648), or as it is with none.</summary>
    internal static string ObjectUsageThroughSqlFor(string sql, DateTime? throughUtc)
        => throughUtc is null
            ? sql
            : sql.Replace(
                "/*RESIDUAL*/",
                "\n    AND   collection_time <= TIMESTAMP '" + throughUtc.Value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'",
                StringComparison.Ordinal);

    /// <summary><paramref name="sql"/> with its raw rows limited to the plan's raw days, then as <see cref="ObjectUsageThroughSqlFor"/> limits them.
    /// The summed days are not limited.</summary>
    private static string ObjectUsageRawDaysSqlFor(string sql, ObjectUsageDayPlan plan, DateTime? throughUtc)
        => ObjectUsageThroughSqlFor(
            sql.Replace("/*RESIDUAL*/", "\n    AND   " + plan.RawPredicate + "/*RESIDUAL*/", StringComparison.Ordinal), throughUtc);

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
    /// days, the summed days' distinct texts join the window's texts, and their executions join the deduped snapshots' counts. The sums hold
    /// no executions per text, so on a day an id had several texts each of them gets the id's executions of that day (#14155).
    /// </summary>
    internal static string ObjectUsageStatementsSqlFor(ObjectUsageDayPlan? plan, DateTime? throughUtc = null)
    {
        if (plan is null || !plan.UsesSums)
        {
            return ObjectUsageThroughSqlFor(ObjectUsageStatementsSql, throughUtc);
        }

        var days = plan.DayList;
        return ObjectUsageRawDaysSqlFor(ObjectUsageStatementsSql, plan, throughUtc)
            .Replace(
                "/*SUMS_TEXTS*/",
                " UNION ALL SELECT t.database_name, t.query_id, t.text_hash, d.query_text"
                + " FROM (SELECT DISTINCT database_name, query_id, text_hash FROM object_usage_day_texts WHERE server_id = $1 AND day IN (" + days + ")) AS t"
                + " LEFT JOIN object_usage_text_dim AS d ON d.text_hash = t.text_hash",
                StringComparison.Ordinal)
            .Replace(
                "/*SUMS_FROM*/deduped",
                "(SELECT database_name, query_id, text_key, newest FROM deduped UNION ALL"
                + " SELECT st.database_name, st.query_id, dt.text_key, struct_pack(execution_count := st.executions, last_execution_time := st.last_execution_time)"
                + " FROM object_usage_day_statements AS st"
                + " JOIN wanted AS w ON w.database_name = st.database_name AND w.query_id IS NOT DISTINCT FROM st.query_id"
                + " LEFT JOIN (SELECT x.day, x.database_name, x.query_id, t.text_key FROM object_usage_day_texts AS x"
                + " JOIN statements AS t ON t.database_name = x.database_name AND t.query_id IS NOT DISTINCT FROM x.query_id AND t.text_key = x.text_hash"
                + " WHERE x.server_id = $1 AND x.day IN (" + days + ")) AS dt"
                + " ON dt.day = st.day AND dt.database_name = st.database_name AND dt.query_id IS NOT DISTINCT FROM st.query_id"
                + " WHERE st.server_id = $1 AND st.day IN (" + days + ")) AS deduped",
                StringComparison.Ordinal);
    }

    /// <summary><see cref="ObjectUsageExecutionsSql"/> with the plan's summed days' module sums in place of their snapshots.</summary>
    internal static string ObjectUsageExecutionsSqlFor(ObjectUsageDayPlan? plan, DateTime? throughUtc = null)
    {
        if (plan is null || !plan.UsesSums)
        {
            return ObjectUsageThroughSqlFor(ObjectUsageExecutionsSql, throughUtc);
        }

        return ObjectUsageRawDaysSqlFor(ObjectUsageExecutionsSql, plan, throughUtc)
            .Replace(
                "/*SUMS_FROM*/deduped",
                "(SELECT newest FROM deduped UNION ALL"
                + " SELECT struct_pack(module_name := m.module_name, execution_count := m.executions, last_execution_time := m.last_execution_time)"
                + " FROM object_usage_day_modules AS m"
                + " WHERE m.server_id = $1 AND m.database_name = $2 AND m.day IN (" + plan.DayList + ")) AS deduped",
                StringComparison.Ordinal);
    }
}

/// <summary>One day of a window as its plan read it (#12566): the fingerprint counts as text, the <c>collection_time</c> bounds, and whether the plan takes its sums.</summary>
internal sealed record ObjectUsageDayFingerprint(DateTime Day, string Counts, DateTime MinCt, DateTime MaxCt, bool Summed);

/// <summary>A plan and the fingerprint of each day it was built from (#12566).</summary>
internal sealed record ObjectUsagePlanRead(ObjectUsageDayPlan Plan, IReadOnlyList<ObjectUsageDayFingerprint> Days)
{
    /// <summary>The plan of a store with no usable sums: it read no day.</summary>
    internal static readonly ObjectUsagePlanRead NoDays = new(ObjectUsageDayPlan.None, []);
}
