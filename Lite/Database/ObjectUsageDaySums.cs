/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>Per-day sums for the statement and executions reads of <c>get_object_usage</c> (#12402). A read takes a day's sums only when the day is whole
/// inside the window and its catalog fingerprint equals the one measured over its rows now, and reads every other day from the rows: a day
/// cataloged unusable (an interval on two days, a row with no interval start, a failed build) or tied to such a row's interval.</summary>
internal static class ObjectUsageDaySums
{
    /// <summary>The newest-row fingerprint of each built day.</summary>
    internal const string CatalogTable = "object_usage_day_catalog";

    internal const string StatementsTable = "object_usage_day_statements";
    internal const string ModulesTable = "object_usage_day_modules";
    internal const string TextsTable = "object_usage_day_texts";
    internal const string TextDimTable = "object_usage_text_dim";

    /// <summary>The five tables a read or a build needs together: a store holding only some of them reads and builds nothing from the sums.</summary>
    internal static readonly string[] AllTables = [CatalogTable, StatementsTable, ModulesTable, TextsTable, TextDimTable];

    /// <summary>Counts the sums tables the store holds. Compare with <c>AllTables.Length</c>.</summary>
    internal static readonly string TablesPresentSql =
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_name IN ("
        + string.Join(", ", AllTables.Select(t => "'" + t + "'")) + ")";

    /// <summary>The first day the sums keep at <paramref name="nowUtc"/>: the archive cutoff (<see cref="RetentionService.ArchiveCutoff"/>) rounded up
    /// to a whole day, so a day leaves the sums and their texts when its archive file is deleted (#12402).</summary>
    internal static DateTime FirstKeptDay(DateTime nowUtc)
    {
        var cutoff = RetentionService.ArchiveCutoff(nowUtc);
        return DateTime.SpecifyKind(cutoff == cutoff.Date ? cutoff : cutoff.Date.AddDays(1), DateTimeKind.Unspecified);
    }

    /// <summary>A window with more raw-read days than this reads every row instead.</summary>
    internal const int MaxResidualDays = 14;

    /// <summary>Days back from today the builder re-fingerprints every pass. Older days are re-fingerprinted only when their row count or newest
    /// collection id moved since the last pass, so an idle store is not rescanned.</summary>
    internal const int RecentDays = 3;

    private static T Held<T>(DuckDbInitializer duckDb, Func<DuckDBConnection, T> body) => Held(duckDb, body, out _);

    /// <summary>Runs <paramref name="body"/> on a new connection under one read-lock hold and returns how long the hold lasted.</summary>
    private static T Held<T>(DuckDbInitializer duckDb, Func<DuckDBConnection, T> body, out TimeSpan hold)
    {
        using (duckDb.AcquireReadLock())
        {
            T result;
            var held = Stopwatch.StartNew();
            try
            {
                using var connection = duckDb.CreateConnection();
                connection.Open();
                result = body(connection);
            }
            finally
            {
                hold = held.Elapsed;
            }

            return result;
        }
    }

    /// <summary>The tables, created empty (v95).</summary>
    internal static IEnumerable<string> TableStatements()
    {
        yield return @"CREATE TABLE IF NOT EXISTS object_usage_day_catalog (
    server_id INTEGER NOT NULL,
    day DATE NOT NULL,
    row_count BIGINT NOT NULL,
    max_collection_id BIGINT,
    exec_sum HUGEINT,
    min_ct TIMESTAMP,
    max_ct TIMESTAMP,
    usable BOOLEAN NOT NULL
)";
        yield return @"CREATE TABLE IF NOT EXISTS object_usage_day_statements (
    server_id INTEGER NOT NULL,
    day DATE NOT NULL,
    database_name VARCHAR NOT NULL,
    query_id BIGINT,
    executions BIGINT,
    last_execution_time TIMESTAMP
)";
        yield return @"CREATE TABLE IF NOT EXISTS object_usage_day_modules (
    server_id INTEGER NOT NULL,
    day DATE NOT NULL,
    database_name VARCHAR NOT NULL,
    module_name VARCHAR NOT NULL,
    executions BIGINT,
    last_execution_time TIMESTAMP
)";
        yield return @"CREATE TABLE IF NOT EXISTS object_usage_day_texts (
    server_id INTEGER NOT NULL,
    day DATE NOT NULL,
    database_name VARCHAR NOT NULL,
    query_id BIGINT,
    text_hash UBIGINT
)";
        yield return @"CREATE TABLE IF NOT EXISTS object_usage_text_dim (
    text_hash UBIGINT NOT NULL,
    query_text VARCHAR NOT NULL
)";
    }

    /* The rows a day owns: the interval starts on the day, and the row passes the floor every window that holds the whole day passes. */
    private const string DayRows = @"
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   COALESCE(interval_start_time_utc, collection_time) < $3
AND   collection_time >= $2 - INTERVAL '1 day'";

    private const string IntervalKey = "database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role";

    /// <summary>
    /// The fingerprint of every day of a server's rows from $2 on (the window floor $2 less a day), in the form the catalog stores it, and
    /// how many rows of the day have no interval start.
    /// </summary>
    internal const string FingerprintSql = @"
SELECT
    CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) AS day,
    count(*) AS row_count,
    max(collection_id) AS max_collection_id,
    sum(execution_count) AS exec_sum,
    min(collection_time) AS min_ct,
    max(collection_time) AS max_ct,
    count(*) FILTER (WHERE interval_start_time_utc IS NULL) AS null_starts
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   collection_time >= $2 - INTERVAL '1 day'
GROUP BY 1";

    /// <summary>
    /// The builder's fingerprint of the days from $2 on: the same columns as <see cref="FingerprintSql"/> with each day's own collection_time
    /// floor, the floor the catalog row of the day is built with.
    /// </summary>
    internal const string DueFingerprintSql = @"
SELECT
    CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) AS day,
    count(*) AS row_count,
    max(collection_id) AS max_collection_id,
    sum(execution_count) AS exec_sum,
    min(collection_time) AS min_ct,
    max(collection_time) AS max_ct
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   collection_time >= $2 - INTERVAL '1 day'
AND   collection_time >= CAST(CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) AS TIMESTAMP) - INTERVAL '1 day'
GROUP BY 1";

    /// <summary>
    /// The days of a window, each with the raw rows' collection_time bounds, whether the catalog holds a usable, equal fingerprint for it,
    /// and how many of its rows have no interval start. $1 server_id, $2 the window start.
    /// </summary>
    internal const string PlanSql = @"
WITH c AS (" + FingerprintSql + @")
SELECT CAST(c.day AS TIMESTAMP), c.min_ct, c.max_ct,
       (k.day IS NOT NULL AND CAST(c.day AS TIMESTAMP) >= $2) AS summed,
       c.null_starts
FROM c
LEFT JOIN object_usage_day_catalog AS k
  ON  k.server_id = $1
  AND k.day = c.day
  AND k.usable
  AND k.row_count = c.row_count
  AND k.max_collection_id IS NOT DISTINCT FROM c.max_collection_id
  AND k.exec_sum IS NOT DISTINCT FROM c.exec_sum
  AND k.min_ct = c.min_ct
  AND k.max_ct = c.max_ct
ORDER BY c.day";

    /// <summary><see cref="PlanSql"/> over the days before $3, the old part of a window's plan (#12496).</summary>
    internal static readonly string PlanBeforeSql =
        PlanSql.Replace("GROUP BY 1", "AND   COALESCE(interval_start_time_utc, collection_time) < $3\nGROUP BY 1", StringComparison.Ordinal);

    /// <summary>The days of a window holding a row that shares the dedup key (the seven columns the reads group on) with a row that has no interval
    /// start: its interval's other snapshots can sit on any day, so a summed day would count it twice. Run when <see cref="PlanSql"/> finds a
    /// row with no start. $1 server_id, $2 the window start.</summary>
    internal const string TiedDaysSql = @"
WITH starless AS
(
    SELECT DISTINCT " + IntervalKey + @"
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   interval_start_time_utc IS NULL
    AND   collection_time >= $2
)
SELECT DISTINCT CAST(CAST(COALESCE(r.interval_start_time_utc, r.collection_time) AS DATE) AS TIMESTAMP)
FROM v_query_store_stats AS r
JOIN starless AS n
  ON  r.database_name IS NOT DISTINCT FROM n.database_name
  AND r.query_id IS NOT DISTINCT FROM n.query_id
  AND r.plan_id IS NOT DISTINCT FROM n.plan_id
  AND r.runtime_stats_interval_id IS NOT DISTINCT FROM n.runtime_stats_interval_id
  AND r.first_execution_time IS NOT DISTINCT FROM n.first_execution_time
  AND r.execution_type_desc IS NOT DISTINCT FROM n.execution_type_desc
  AND r.replica_role IS NOT DISTINCT FROM n.replica_role
WHERE r.server_id = $1
AND   COALESCE(r.interval_start_time_utc, r.collection_time) >= $2
AND   r.collection_time >= $2 - INTERVAL '1 day'";

    /// <summary>How many usable days a server's catalog holds. $1 server_id.</summary>
    internal const string UsableDaysSql = "SELECT count(*) FROM object_usage_day_catalog WHERE server_id = $1 AND usable";

    /// <summary>Builds the plan of a window from the days <see cref="PlanSql"/> returned: (day, min_ct, max_ct, summed).</summary>
    internal static ObjectUsageDayPlan BuildPlan(IReadOnlyList<(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed)> days)
    {
        var summed = days.Where(d => d.Summed).Select(d => DateOnly.FromDateTime(d.Day)).ToList();
        var raw = days.Where(d => !d.Summed).OrderBy(d => d.MinCt).ToList();
        if (summed.Count == 0 || raw.Count > MaxResidualDays)
        {
            return ObjectUsageDayPlan.None;
        }

        var ranges = new List<(DateTime From, DateTime To)>();
        foreach (var d in raw)
        {
            if (ranges.Count > 0 && d.MinCt <= ranges[^1].To)
            {
                ranges[^1] = (ranges[^1].From, d.MaxCt > ranges[^1].To ? d.MaxCt : ranges[^1].To);
            }
            else
            {
                ranges.Add((d.MinCt, d.MaxCt));
            }
        }

        return new ObjectUsageDayPlan(summed, ranges);
    }

    /// <summary>
    /// Builds the days of every server that have no equal fingerprint in the catalog, newest first, until <paramref name="maxDays"/> days are
    /// settled or the pass has used <paramref name="budget"/> (null: no time limit), and always at least one. The due scan takes one hold of
    /// the read lock for each server and each build one for each day. Returns the days built. A day whose build fails is logged and cataloged
    /// unusable, so it is read from its rows and no longer blocks the older days. <paramref name="time"/> is the clock the budget runs on.
    /// </summary>
    internal static async Task<int> BuildAsync(
        DuckDbInitializer duckDb, ILogger? logger, int maxDays, DateTime nowUtc, CancellationToken cancellationToken,
        TimeSpan? budget = null, TimeProvider? time = null)
    {
        return await Task.Run(() => Build(duckDb, logger, maxDays, nowUtc, budget, time ?? TimeProvider.System, cancellationToken), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>What a server's old rows (the days before the recent ones) counted at a pass: a change means a day of them may have changed.</summary>
    internal readonly record struct Watermark(long Rows, long? MaxCollectionId);

    /// <summary>One day of a window's plan as the plan query returns it, with how many of its rows have no interval start.</summary>
    internal readonly record struct PlanDay(DateTime Day, DateTime MinCt, DateTime MaxCt, bool Summed, long NullStarts);

    /// <summary>The old part of a window's plan (the days before the recent ones) and what it was read against (#12496): it holds while the
    /// old rows' watermark, the catalog and the archive files are the same.</summary>
    internal sealed record OldPlan(Watermark Mark, long UsableDays, long CatalogGeneration, long ArchiveGeneration, IReadOnlyList<PlanDay> Days);

    private static readonly ConditionalWeakTable<DuckDbInitializer, ConcurrentDictionary<(int ServerId, DateTime Start), OldPlan>> s_oldPlans = new();

    private static readonly ConditionalWeakTable<DuckDbInitializer, StrongBox<long>> s_catalogGenerations = new();

    /// <summary>A window's old plans held per store: a window start moves daily, so older entries are dropped at this count.</summary>
    internal const int MaxCachedPlans = 64;

    internal static ConcurrentDictionary<(int ServerId, DateTime Start), OldPlan> OldPlans(DuckDbInitializer duckDb) => s_oldPlans.GetOrCreateValue(duckDb);

    /// <summary>Counts the catalog writes of a store, so a cached plan made before one is not reused after it.</summary>
    internal static long CatalogGeneration(DuckDbInitializer duckDb) => Interlocked.Read(ref s_catalogGenerations.GetOrCreateValue(duckDb).Value);

    private static void BumpCatalogGeneration(DuckDbInitializer duckDb) => Interlocked.Increment(ref s_catalogGenerations.GetOrCreateValue(duckDb).Value);

    /// <summary>The watermark each store's builder saw per server when it last found nothing left to build in the old days.</summary>
    private static readonly ConditionalWeakTable<DuckDbInitializer, ConcurrentDictionary<int, Watermark>> s_marks = new();

    /* The old days by the day key the due scan uses (#12459): a late row of an old day, collected inside the recent days, moves the
       watermark, so the next pass rebuilds that day. A collection_time bound would not count it. */
    internal const string WatermarkSql = @"
SELECT count(*), max(collection_id)
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   COALESCE(interval_start_time_utc, collection_time) < $3
AND   collection_time >= $2 - INTERVAL '1 day'";

    private static Watermark ReadWatermark(DuckDBConnection connection, int serverId, DateTime floor, DateTime recentFrom)
    {
        using var command = connection.CreateCommand();
        command.CommandText = WatermarkSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = floor });
        command.Parameters.Add(new DuckDBParameter { Value = recentFrom });
        using var reader = command.ExecuteReader();
        reader.Read();
        return new Watermark(
            Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture),
            reader.IsDBNull(1) ? null : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture));
    }

    /// <summary>The closed days from <paramref name="from"/> whose rows have no equal fingerprint in the catalog. $1 server_id, $2 from, $3 today.</summary>
    private static List<DateTime> ReadDueDays(DuckDBConnection connection, int serverId, DateTime from, DateTime today)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT CAST(c.day AS TIMESTAMP)
FROM (" + DueFingerprintSql + @") AS c
LEFT JOIN object_usage_day_catalog AS k
  ON  k.server_id = $1
  AND k.day = c.day
  AND k.row_count = c.row_count
  AND k.max_collection_id IS NOT DISTINCT FROM c.max_collection_id
  AND k.exec_sum IS NOT DISTINCT FROM c.exec_sum
  AND k.min_ct IS NOT DISTINCT FROM c.min_ct
  AND k.max_ct IS NOT DISTINCT FROM c.max_ct
WHERE k.day IS NULL
AND   c.day < CAST($3 AS DATE)";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = from });
        command.Parameters.Add(new DuckDBParameter { Value = today });
        var days = new List<DateTime>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    private static int Build(
        DuckDbInitializer duckDb, ILogger? logger, int maxDays, DateTime nowUtc, TimeSpan? budget, TimeProvider time, CancellationToken cancellationToken)
    {
        var started = time.GetTimestamp();
        var today = nowUtc.Date;
        var floor = FirstKeptDay(nowUtc);
        var recentFrom = DateTime.SpecifyKind(today.AddDays(-RecentDays), DateTimeKind.Unspecified);
        var marks = s_marks.GetOrCreateValue(duckDb);

        var serverIds = Held<List<int>?>(duckDb, connection =>
            Scalar(connection, TablesPresentSql) == AllTables.Length
                ? ReadInts(connection, "SELECT DISTINCT server_id FROM v_query_store_stats WHERE collection_time >= $1 - INTERVAL '1 day'", floor)
                : null);
        if (serverIds is null)
        {
            return 0;
        }

        /* One read-lock hold per server. The old days are fingerprinted only when their watermark moved since the last pass that finished them. */
        var due = new List<(int ServerId, DateTime Day)>();
        var oldScanned = new Dictionary<int, Watermark>();
        foreach (var serverId in serverIds)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Held(duckDb, connection =>
            {
                var mark = ReadWatermark(connection, serverId, floor, recentFrom);
                var rescanOld = !marks.TryGetValue(serverId, out var last) || last != mark;
                foreach (var day in ReadDueDays(connection, serverId, rescanOld ? floor : recentFrom, today))
                {
                    due.Add((serverId, day));
                }

                if (rescanOld)
                {
                    oldScanned[serverId] = mark;
                }

                return 0;
            }, out var hold);
            logger?.LogDebug("Object usage sums due scan of server {ServerId} held the read lock {HoldMs} ms", serverId, hold.TotalMilliseconds);
        }

        var built = 0;
        var settled = new HashSet<(int ServerId, DateTime Day)>();
        foreach (var (serverId, day) in due.OrderByDescending(d => d.Day).Take(maxDays))
        {
            cancellationToken.ThrowIfCancellationRequested();

            /* The next day starts only while the pass is inside its budget (#12496): a store of quick days fills in few passes and a slow one is bounded. */
            if (settled.Count > 0 && budget is { } limit && time.GetElapsedTime(started) >= limit)
            {
                break;
            }

            var dayStart = DateTime.SpecifyKind(day, DateTimeKind.Unspecified);
            try
            {
                Held(duckDb, connection =>
                {
                    BuildDay(connection, serverId, dayStart);
                    return 0;
                });
                built++;
                settled.Add((serverId, day));
                BumpCatalogGeneration(duckDb);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "Could not build the object usage sums of {Day:yyyy-MM-dd} for server {ServerId}; the day is read from its rows", day, serverId);
                try
                {
                    Held(duckDb, connection =>
                    {
                        MarkDayUnusable(connection, serverId, dayStart);
                        return 0;
                    });
                    settled.Add((serverId, day));
                    BumpCatalogGeneration(duckDb);
                }
                catch (Exception markEx) when (markEx is not OperationCanceledException)
                {
                    logger?.LogWarning(markEx, "Could not catalog the object usage day {Day:yyyy-MM-dd} of server {ServerId} as unusable", day, serverId);
                }
            }
        }

        foreach (var (serverId, mark) in oldScanned)
        {
            if (due.All(d => d.ServerId != serverId || settled.Contains(d)))
            {
                marks[serverId] = mark;
            }
            else
            {
                marks.TryRemove(serverId, out _);
            }
        }

        if (settled.Count > 0)
        {
            try
            {
                Held(duckDb, connection =>
                {
                    Prune(connection, nowUtc);
                    return 0;
                });
                BumpCatalogGeneration(duckDb);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "Could not prune the object usage sums");
            }
        }

        return built;
    }

    /// <summary>
    /// Builds one day's sums from the day's rows in one transaction, replacing what the day held. The caller holds the read lock. The
    /// catalog row is written from the same snapshot as the sums, so a row that lands after it makes the fingerprints differ.
    /// </summary>
    internal static void BuildDay(DuckDBConnection connection, int serverId, DateTime dayStart)
    {
        var dayEnd = dayStart.AddDays(1);
        Execute(connection, "BEGIN TRANSACTION");
        try
        {
            foreach (var table in new[] { CatalogTable, StatementsTable, ModulesTable, TextsTable })
            {
                Execute(connection, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", serverId, dayStart);
            }

            var straddle = Scalar(connection, @"
SELECT count(*) FROM
(
    SELECT 1
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $2 - INTERVAL '2 days'
    AND   collection_time < $3 + INTERVAL '2 days'
    GROUP BY " + IntervalKey + @"
    HAVING count(DISTINCT CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE)) > 1
    AND    bool_or(COALESCE(interval_start_time_utc, collection_time) >= $2 AND COALESCE(interval_start_time_utc, collection_time) < $3)
)", serverId, dayStart, dayEnd);

            /* A row with no interval start is placed by its collection time, so a later snapshot of its interval can land on the next day. */
            var nullStarts = Scalar(connection, "SELECT count(*) " + DayRows + "\nAND   interval_start_time_utc IS NULL", serverId, dayStart, dayEnd);
            var usable = straddle == 0 && nullStarts == 0;

            if (usable)
            {
                Execute(connection, @"
INSERT INTO object_usage_day_statements
SELECT $1, CAST($2 AS DATE), database_name, query_id,
       CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT),
       MAX(struct_extract(newest, 'last_execution_time'))
FROM
(
    SELECT database_name, query_id,
           arg_max(struct_pack(execution_count := execution_count, last_execution_time := last_execution_time), (collection_time, COALESCE(execution_count, -1))) AS newest
    " + DayRows + @"
    AND   database_name IS NOT NULL
    GROUP BY " + IntervalKey + @"
)
GROUP BY database_name, query_id", serverId, dayStart, dayEnd);

                Execute(connection, @"
INSERT INTO object_usage_day_modules
SELECT $1, CAST($2 AS DATE), database_name, struct_extract(newest, 'module_name'),
       CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT),
       MAX(struct_extract(newest, 'last_execution_time'))
FROM
(
    SELECT database_name,
           arg_max(struct_pack(module_name := module_name, execution_count := execution_count, last_execution_time := last_execution_time), (collection_time, COALESCE(execution_count, -1))) AS newest
    " + DayRows + @"
    AND   database_name IS NOT NULL
    GROUP BY " + IntervalKey + @"
)
WHERE struct_extract(newest, 'module_name') IS NOT NULL
AND   struct_extract(newest, 'module_name') NOT IN ('Adhoc', 'Unknown')
GROUP BY database_name, struct_extract(newest, 'module_name')", serverId, dayStart, dayEnd);

                Execute(connection, @"
CREATE OR REPLACE TEMP TABLE object_usage_day_text_stage AS
SELECT database_name, query_id, hash(query_text) AS text_hash, any_value(query_text) AS query_text
" + DayRows + @"
AND   database_name IS NOT NULL
GROUP BY database_name, query_id, hash(query_text)", serverId, dayStart, dayEnd);
                Execute(connection, @"
INSERT INTO object_usage_text_dim
SELECT s.text_hash, any_value(s.query_text)
FROM object_usage_day_text_stage AS s
WHERE s.text_hash IS NOT NULL
AND   s.query_text IS NOT NULL
AND   NOT EXISTS (SELECT 1 FROM object_usage_text_dim AS d WHERE d.text_hash = s.text_hash)
GROUP BY s.text_hash");
                Execute(connection, "INSERT INTO object_usage_day_texts SELECT $1, CAST($2 AS DATE), database_name, query_id, text_hash FROM object_usage_day_text_stage", serverId, dayStart);
                Execute(connection, "DROP TABLE object_usage_day_text_stage");
            }

            InsertCatalogRow(connection, serverId, dayStart, dayEnd, usable);
            Execute(connection, "COMMIT");
        }
        catch
        {
            try { Execute(connection, "ROLLBACK"); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    /// <summary>
    /// Catalogs a day as unusable with its fingerprint and no sums, so a read takes the day from its rows and the builder no longer finds it
    /// due. The caller holds the read lock.
    /// </summary>
    internal static void MarkDayUnusable(DuckDBConnection connection, int serverId, DateTime dayStart)
    {
        var dayEnd = dayStart.AddDays(1);
        Execute(connection, "BEGIN TRANSACTION");
        try
        {
            foreach (var table in new[] { CatalogTable, StatementsTable, ModulesTable, TextsTable })
            {
                Execute(connection, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", serverId, dayStart);
            }

            InsertCatalogRow(connection, serverId, dayStart, dayEnd, usable: false);
            Execute(connection, "COMMIT");
        }
        catch
        {
            try { Execute(connection, "ROLLBACK"); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    private static void InsertCatalogRow(DuckDBConnection connection, int serverId, DateTime dayStart, DateTime dayEnd, bool usable) =>
        Execute(connection, @"
INSERT INTO object_usage_day_catalog
SELECT $1, CAST($2 AS DATE), count(*), max(collection_id), sum(execution_count), min(collection_time), max(collection_time), $4
" + DayRows + @"
HAVING count(*) > 0", serverId, dayStart, dayEnd, usable);

    /// <summary>Removes the days before <see cref="FirstKeptDay"/> and the texts no day names.</summary>
    internal static void Prune(DuckDBConnection connection, DateTime nowUtc)
    {
        var horizon = FirstKeptDay(nowUtc);
        foreach (var table in new[] { CatalogTable, StatementsTable, ModulesTable, TextsTable })
        {
            Execute(connection, $"DELETE FROM {table} WHERE day < CAST($1 AS DATE)", horizon);
        }

        Execute(connection, $"DELETE FROM {TextDimTable} AS d WHERE NOT EXISTS (SELECT 1 FROM {TextsTable} AS t WHERE t.text_hash = d.text_hash)");
    }

    private static List<int> ReadInts(DuckDBConnection connection, string sql, params object[] parameters)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in parameters)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        var values = new List<int>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            values.Add(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture));
        }

        return values;
    }

    private static long Scalar(DuckDBConnection connection, string sql, params object[] parameters)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in parameters)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        return Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private static void Execute(DuckDBConnection connection, string sql, params object[] parameters)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in parameters)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        command.ExecuteNonQuery();
    }
}

/// <summary>
/// How one window reads the Query Store rows (#12402): the days whose sums it takes, and the raw rows it still reads (the
/// <c>collection_time</c> ranges of every other day). <see cref="None"/> reads every row of the window, which is the read without sums.
/// </summary>
internal sealed class ObjectUsageDayPlan
{
    internal static readonly ObjectUsageDayPlan None = new([], []);

    internal ObjectUsageDayPlan(IReadOnlyList<DateOnly> summedDays, IReadOnlyList<(DateTime From, DateTime To)> rawRanges)
    {
        SummedDays = summedDays;
        RawRanges = rawRanges;
    }

    /// <summary>The days whose sums the read takes.</summary>
    internal IReadOnlyList<DateOnly> SummedDays { get; }

    /// <summary>The <c>collection_time</c> ranges of the days the read takes from the raw rows.</summary>
    internal IReadOnlyList<(DateTime From, DateTime To)> RawRanges { get; }

    /// <summary>True when the read takes any day's sums.</summary>
    internal bool UsesSums => SummedDays.Count > 0;

    /// <summary>The summed days as a list of DATE literals.</summary>
    internal string DayList => string.Join(", ", SummedDays.Select(d => "DATE '" + d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'"));

    /// <summary>The predicate that keeps the raw rows of the days the sums do not cover, for the statements' <c>collection_time</c> and interval start.</summary>
    internal string RawPredicate
    {
        get
        {
            if (!UsesSums)
            {
                return "true";
            }

            if (RawRanges.Count == 0)
            {
                return "false";
            }

            var ranges = string.Join(" OR ", RawRanges.Select(r =>
                "(collection_time >= TIMESTAMP '" + r.From.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture)
                + "' AND collection_time <= TIMESTAMP '" + r.To.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "')"));
            return "(" + ranges + ") AND CAST(COALESCE(interval_start_time_utc, collection_time) AS DATE) NOT IN (" + DayList + ")";
        }
    }
}
