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
using Microsoft.Extensions.Logging;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Per-day sums for the statement and executions reads of <c>get_object_usage</c> (#12402). A read takes a day's sums only when the day is
/// whole inside the window and its catalog fingerprint equals the one measured over its rows now, and reads every other day from the rows.
/// A day with an interval whose snapshots sit on two days is cataloged unusable. The sums are built from the archive union view into store tables.
/// </summary>
internal static class ObjectUsageDaySums
{
    /// <summary>The newest-row fingerprint of each built day.</summary>
    internal const string CatalogTable = "object_usage_day_catalog";

    internal const string StatementsTable = "object_usage_day_statements";
    internal const string ModulesTable = "object_usage_day_modules";
    internal const string TextsTable = "object_usage_day_texts";
    internal const string TextDimTable = "object_usage_text_dim";

    /// <summary>How many days back the builder looks for days to build.</summary>
    internal const int BuildDaysBack = 120;

    /// <summary>Days kept in the sums tables, past the longest window a read takes.</summary>
    internal const int KeepDays = 400;

    /// <summary>A window with more raw-read days than this reads every row instead.</summary>
    internal const int MaxResidualDays = 14;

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

    /// <summary>The fingerprint of every day of a server's rows from $2 on (the window floor $2 less a day), in the form the catalog stores it.</summary>
    internal const string FingerprintSql = @"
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
GROUP BY 1";

    /// <summary>The days of a window, each with the raw rows' collection_time bounds and whether the catalog holds a usable, equal fingerprint for it. $1 server_id, $2 the window start.</summary>
    internal const string PlanSql = @"
SELECT CAST(c.day AS TIMESTAMP), c.min_ct, c.max_ct, (k.day IS NOT NULL AND CAST(c.day AS TIMESTAMP) >= $2) AS summed
FROM (" + FingerprintSql + @") AS c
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
    /// Builds the days of every server that have no equal fingerprint in the catalog, newest first, at most <paramref name="maxDays"/>, one
    /// hold of the read lock for each day. Returns the days built. A day whose build fails is logged and left for the next pass.
    /// </summary>
    internal static async Task<int> BuildAsync(
        DuckDbInitializer duckDb, ILogger? logger, int maxDays, DateTime nowUtc, CancellationToken cancellationToken)
    {
        return await Task.Run(() => Build(duckDb, logger, maxDays, nowUtc, cancellationToken), cancellationToken).ConfigureAwait(false);
    }

    private static int Build(DuckDbInitializer duckDb, ILogger? logger, int maxDays, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var today = nowUtc.Date;
        var floor = DateTime.SpecifyKind(today.AddDays(-BuildDaysBack), DateTimeKind.Unspecified);
        var due = new List<(int ServerId, DateTime Day)>();
        using (duckDb.AcquireReadLock())
        using (var connection = duckDb.CreateConnection())
        {
            connection.Open();
            if (!TableExists(connection, CatalogTable))
            {
                return 0;
            }

            foreach (var serverId in ReadInts(connection, "SELECT DISTINCT server_id FROM v_query_store_stats WHERE collection_time >= $1 - INTERVAL '1 day'", floor))
            {
                using var command = connection.CreateCommand();
                command.CommandText = @"
SELECT CAST(c.day AS TIMESTAMP)
FROM (" + FingerprintSql + @") AS c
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
                command.Parameters.Add(new DuckDBParameter { Value = floor });
                command.Parameters.Add(new DuckDBParameter { Value = today });
                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    due.Add((serverId, reader.GetDateTime(0)));
                }
            }
        }

        var built = 0;
        foreach (var (serverId, day) in due.OrderByDescending(d => d.Day).Take(maxDays))
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                using (duckDb.AcquireReadLock())
                using (var connection = duckDb.CreateConnection())
                {
                    connection.Open();
                    BuildDay(connection, serverId, DateTime.SpecifyKind(day, DateTimeKind.Unspecified));
                }

                built++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "Could not build the object usage sums of {Day:yyyy-MM-dd} for server {ServerId}; the next pass retries", day, serverId);
            }
        }

        if (built > 0)
        {
            try
            {
                using (duckDb.AcquireReadLock())
                using (var connection = duckDb.CreateConnection())
                {
                    connection.Open();
                    Prune(connection, today);
                }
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
            var usable = straddle == 0;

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
    GROUP BY " + IntervalKey + @"
)
WHERE struct_extract(newest, 'module_name') IS NOT NULL
AND   struct_extract(newest, 'module_name') NOT IN ('Adhoc', 'Unknown')
GROUP BY database_name, struct_extract(newest, 'module_name')", serverId, dayStart, dayEnd);

                Execute(connection, @"
CREATE OR REPLACE TEMP TABLE object_usage_day_text_stage AS
SELECT database_name, query_id, hash(query_text) AS text_hash, any_value(query_text) AS query_text
" + DayRows + @"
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

            Execute(connection, @"
INSERT INTO object_usage_day_catalog
SELECT $1, CAST($2 AS DATE), count(*), max(collection_id), sum(execution_count), min(collection_time), max(collection_time), $4
" + DayRows + @"
HAVING count(*) > 0", serverId, dayStart, dayEnd, usable);
            Execute(connection, "COMMIT");
        }
        catch
        {
            try { Execute(connection, "ROLLBACK"); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    /// <summary>Removes the days past <see cref="KeepDays"/> and the texts no day names.</summary>
    internal static void Prune(DuckDBConnection connection, DateTime todayUtc)
    {
        var horizon = DateTime.SpecifyKind(todayUtc.Date.AddDays(-KeepDays), DateTimeKind.Unspecified);
        foreach (var table in new[] { CatalogTable, StatementsTable, ModulesTable, TextsTable })
        {
            Execute(connection, $"DELETE FROM {table} WHERE day < CAST($1 AS DATE)", horizon);
        }

        Execute(connection, $"DELETE FROM {TextDimTable} AS d WHERE NOT EXISTS (SELECT 1 FROM {TextsTable} AS t WHERE t.text_hash = d.text_hash)");
    }

    private static bool TableExists(DuckDBConnection connection, string table) =>
        Scalar(connection, "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_name = $1", table) > 0;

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
