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

    /// <summary>A window whose raw-read days form more ranges than this reads every row instead: each range is one more test per scanned
    /// row. Raw days beside each other are one range (#12496), so their number does not count (#12913).</summary>
    internal const int MaxRawRanges = 14;

    /// <summary>The newest whole days before today of an asked server that may take the last of the build target (#12496), as far as
    /// <see cref="NeededWindow"/> has room for them (#14204).</summary>
    internal const int NeededDays = 17;

    /// <summary>The largest share of the build target at which a server's newest day, not built yet, goes before the other servers' older days (#14204).</summary>
    internal const double NewestDayShare = 0.25;

    /// <summary>Days back from today the builder re-fingerprints every pass. Older days are re-fingerprinted only when their row count or newest
    /// collection id moved since the last pass, so an idle store is not rescanned.</summary>
    internal const int RecentDays = 3;

    /// <summary>
    /// The bytes the sums tables and their catalog take, counted as the hot store's reset point is: the distinct blocks their segments and string
    /// overflow sit in (a shared block counts whole) times the block size (#12526). A segment no CHECKPOINT has written has no block and counts
    /// nothing, so a pass projects its own growth from the measure at its start (#12536, #12575).
    /// </summary>
    internal static long UsedBytes(DuckDBConnection connection) => Measure(connection).Bytes;

    /// <summary><see cref="UsedBytes"/>, and whether every segment of the sums tables is in the file, so the bytes hold every row (#12772).</summary>
    private static (long Bytes, bool AllInFile) Measure(DuckDBConnection connection)
    {
        var segments = string.Join(" UNION ALL ", AllTables.Select(t =>
            $"SELECT block_id, additional_block_ids, persistent FROM pragma_storage_info('{t}')"));
        using var command = connection.CreateCommand();
        command.CommandText = $@"
WITH s AS MATERIALIZED ({segments})
SELECT
    (SELECT count(DISTINCT b) FROM (SELECT unnest(list_prepend(block_id, coalesce(additional_block_ids, [])))::BIGINT AS b FROM s) WHERE b >= 0)
        * (SELECT block_size FROM pragma_database_size() WHERE database_name = current_database())::BIGINT,
    (SELECT coalesce(bool_and(persistent), true) FROM s)";
        using var reader = command.ExecuteReader();
        reader.Read();
        return (Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture), reader.GetBoolean(1));
    }

    /// <summary>True when <paramref name="usedBytes"/> of sums are within <see cref="ArchiveService.ObjectUsageSumsResetShare"/> of the reset point. The hot store reset keeps
    /// the sums only while this holds (#12536).</summary>
    internal static bool WithinResetShare(long usedBytes, double resetPointMb) =>
        usedBytes <= resetPointMb * ArchiveService.ObjectUsageSumsResetShare * 1024 * 1024;

    /// <summary>The fraction of <see cref="ArchiveService.ObjectUsageSumsResetShare"/> a pass builds toward. The reset guard drops the sums past the full share,
    /// so the builder stops short of it and the guard keeps what the builder built (#12536).</summary>
    internal const double BuilderHeadroom = 0.75;

    /// <summary>The bytes of sums a pass builds toward at <paramref name="resetPointMb"/>.</summary>
    internal static double BuildTargetBytes(double resetPointMb) =>
        resetPointMb * ArchiveService.ObjectUsageSumsResetShare * BuilderHeadroom * 1024 * 1024;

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

    /// <summary>The tables, created empty (v95, <c>text_hash</c> of the statements v99).</summary>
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
    last_execution_time TIMESTAMP,
    text_hash UBIGINT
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

    /// <summary>Gives the statements table its <c>text_hash</c> column (v99, #14155) and fills it. The caller holds the write lock.</summary>
    internal static void AddTextHashes(DuckDBConnection connection, DateTime nowUtc)
    {
        Execute(connection, $"ALTER TABLE {StatementsTable} ADD COLUMN IF NOT EXISTS text_hash UBIGINT");
        FillTextHashes(connection, nowUtc);
    }

    /// <summary>Fills the hashes of sums restored from a copy. The restored catalog vouches for days without a hash until then, so a failure
    /// empties it before it throws: the days are read from their rows (#14155).</summary>
    internal static void FillRestoredTextHashes(DuckDBConnection connection, DateTime nowUtc)
    {
        try
        {
            FillTextHashes(connection, nowUtc);
        }
        catch
        {
            Execute(connection, $"DELETE FROM {CatalogTable}");
            throw;
        }
    }

    /// <summary>Fills the hash of the sums stored without one from the day's texts. A day where such an id has several texts, a NULL one
    /// counted, leaves the sums and is read from its rows until a pass builds it again. The next pass then writes the kept rows again, so the
    /// removed blocks are freed. Changes nothing when every day has its hashes (#14155).</summary>
    private static void FillTextHashes(DuckDBConnection connection, DateTime nowUtc)
    {
        InTransactionDo(connection, () =>
        {
            Execute(connection, UnhashedTextsSql);
            foreach (var table in new[] { CatalogTable, StatementsTable, ModulesTable, TextsTable })
            {
                Execute(connection, $@"
DELETE FROM {table} AS s
USING (SELECT DISTINCT server_id, day FROM object_usage_unhashed_texts WHERE texts > 1) AS u
WHERE s.server_id = u.server_id
AND   s.day = u.day");
            }

            if (Scalar(connection, "SELECT count(*) FROM object_usage_unhashed_texts WHERE texts > 1") > 0)
            {
                MarkRewriteOwed(connection, nowUtc);
            }

            Execute(connection, @"
UPDATE object_usage_day_statements AS s
SET text_hash = u.text_hash
FROM object_usage_unhashed_texts AS u
WHERE s.server_id = u.server_id
AND   s.day = u.day
AND   s.database_name = u.database_name
AND   s.query_id IS NOT DISTINCT FROM u.query_id");
            Execute(connection, "DROP TABLE object_usage_unhashed_texts");
        });
    }

    /* An id with a text always has a hash on one of its rows when its day was built with the column. hash(NULL) is a value, so only a hash
       that the text dimension holds is a text. */
    private const string UnhashedTextsSql = @"
CREATE OR REPLACE TEMP TABLE object_usage_unhashed_texts AS
SELECT t.server_id, t.day, t.database_name, t.query_id, count(*) AS texts, max(d.text_hash) AS text_hash
FROM object_usage_day_texts AS t
LEFT JOIN object_usage_text_dim AS d ON d.text_hash = t.text_hash
WHERE NOT EXISTS
(
    SELECT 1
    FROM object_usage_day_statements AS s
    WHERE s.server_id = t.server_id
    AND   s.day = t.day
    AND   s.database_name = t.database_name
    AND   s.query_id IS NOT DISTINCT FROM t.query_id
    AND   s.text_hash IS NOT NULL
)
GROUP BY t.server_id, t.day, t.database_name, t.query_id
HAVING count(d.text_hash) > 0";

    /* The rows a day owns: the interval starts on the day, and the row passes the floor every window that holds the whole day passes. */
    private const string DayRows = @"
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   COALESCE(interval_start_time_utc, collection_time) < $3
AND   collection_time >= $2 - INTERVAL '1 day'";

    private const string IntervalKey = "database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role";

    /// <summary>Counts at most one interval that has a snapshot on the day and one on another day (#12516). The day's keys are joined to the window's
    /// other-day rows, so the query stops at the first match and never groups the window. $4 and $5 bound the window by collection time.</summary>
    private static readonly string StraddleSql = @"
WITH win AS
(
    SELECT " + IntervalKey + @", COALESCE(interval_start_time_utc, collection_time) AS day_key
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time < $5
),
day_keys AS
(
    SELECT DISTINCT " + IntervalKey + @"
    FROM win
    WHERE day_key >= $2
    AND   day_key < $3
)
SELECT count(*) FROM
(
    SELECT 1
    FROM win AS w
    JOIN day_keys AS d ON " + string.Join(" AND ", IntervalKey.Split(", ").Select(key => $"w.{key} IS NOT DISTINCT FROM d.{key}")) + @"
    WHERE w.day_key < $2
    OR    w.day_key >= $3
    LIMIT 1
)";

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
        if (summed.Count == 0)
        {
            return ObjectUsageDayPlan.None;
        }

        var ranges = new List<(DateTime From, DateTime To)>();
        /* Raw days with no summed day between them share one range, so the scan tests fewer of them (#12496). */
        var joins = false;
        foreach (var d in days.OrderBy(d => d.Day))
        {
            if (d.Summed)
            {
                joins = false;
                continue;
            }

            if (ranges.Count > 0 && (joins || d.MinCt <= ranges[^1].To))
            {
                var (from, to) = ranges[^1];
                ranges[^1] = (d.MinCt < from ? d.MinCt : from, d.MaxCt > to ? d.MaxCt : to);
            }
            else
            {
                ranges.Add((d.MinCt, d.MaxCt));
            }

            joins = true;
        }

        return ranges.Count > MaxRawRanges ? ObjectUsageDayPlan.None : new ObjectUsageDayPlan(summed, ranges);
    }

    /// <summary>Builds the days with no equal fingerprint in the catalog and returns how many it built (#12495, #12771).
    /// <paramref name="moreDueNow"/> runs when the next pass can run at once (#12565), <paramref name="moreDueAfterMeasure"/> when it can
    /// run once <see cref="SumsAreInFileAsync"/> is true (#12772). <paramref name="afterStep"/> is a test seam called after each hold.</summary>
    internal static async Task<int> BuildAsync(
        DuckDbInitializer duckDb, ILogger? logger, int maxDays, DateTime nowUtc, CancellationToken cancellationToken,
        Action<string>? afterStep = null, TimeSpan? budget = null, TimeProvider? time = null, HotStoreResetLimit? resetPoint = null,
        Action? moreDueNow = null, Action? moreDueAfterMeasure = null)
    {
        return await Task.Run(() => Build(duckDb, logger, maxDays, nowUtc, afterStep, budget, time ?? TimeProvider.System, resetPoint, moreDueNow, moreDueAfterMeasure, cancellationToken), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>True when a CHECKPOINT has written every row of the sums, so a measure holds every built day (#12772). Changes nothing.
    /// False when it cannot read the store.</summary>
    internal static async Task<bool> SumsAreInFileAsync(DuckDbInitializer duckDb, ILogger? logger, CancellationToken cancellationToken)
    {
        return await Task.Run(() =>
        {
            try
            {
                return Held(duckDb, Measure, out _).AllInFile;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogDebug(ex, "Could not measure the object usage sums; the next pass runs after its interval");
                return false;
            }
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The days a pass tries before its budget can end it, so a store with many servers still builds the days a fixed pass built.</summary>
    internal const int BudgetFloorTries = 4;

    /// <summary>The newest days a read is most likely to ask for, which a pass builds before older ones (#12565). A server asked about stays
    /// asked for the same number of days (#12771).</summary>
    internal const int AskedDays = 30;

    /// <summary>The share of the build target that servers nobody asked about may fill, so a server asked about later has room (#12771).</summary>
    internal const double UnaskedShare = 0.5;

    /// <summary>The share of the build target an asked server's days may fill when no read needs them. Only a needed day (one of
    /// <see cref="NeededWindow"/>) fills the rest. Making room comes down to this share, so removals stay rare (#12496, #12815).</summary>
    internal const double SpareShare = 0.85;

    /* The rows of collector_state that keep the asked servers over a restart (#12815). */
    private const string AskedCollector = "object_usage_day_sums";
    private const string AskedKey = "asked";

    /* The row that says a removal's rewrite has not finished, so a restart does not forget it (#12815). */
    private const string RewriteOwedKey = "rewrite_owed";

    /* One row for each server with its newest removed day, so a restart on the same UTC day does not build that day again (#14222). */
    private const string RemovedKey = "removed_day";
    private const string RemovedDateFormat = "yyyy-MM-dd";

    /// <summary>How long a failed rewrite waits before its next try (#12815).</summary>
    internal static readonly TimeSpan RewriteRetryWait = TimeSpan.FromHours(1);

    /// <summary>When each server of a store was last asked about. A pass stores it and loads it back (#12771, #12815).</summary>
    private static readonly ConditionalWeakTable<DuckDbInitializer, ConcurrentDictionary<int, DateTime>> s_asked = new();

    /// <summary>Notes that a read asked about <paramref name="serverId"/>, so the next passes build its days first (#12771).</summary>
    internal static void NoteAsked(DuckDbInitializer duckDb, int serverId, DateTime nowUtc) => s_asked.GetOrCreateValue(duckDb)[serverId] = nowUtc;

    /// <summary>The longest hold of a pass that goes to the log at information level.</summary>
    internal static readonly TimeSpan LongHoldLogThreshold = TimeSpan.FromSeconds(1);

    /// <summary>Runs each step of a pass under its own read-lock hold, keeps the longest hold, lets a polling writer take the lock before the next
    /// hold asks for it, and calls the test seam once the hold has ended.</summary>
    private sealed class PassHolds(DuckDbInitializer duckDb, ILogger? logger, Action<string>? afterStep, CancellationToken cancellationToken)
    {
        private TimeSpan _longest;
        private string _longestStep = "";

        internal T Run<T>(string step, Func<DuckDBConnection, T> body)
        {
            var result = Held(duckDb, body, out var hold);
            logger?.LogDebug("Object usage sums step {Step} held the read lock {HoldMs} ms", step, hold.TotalMilliseconds);
            if (hold > _longest)
            {
                _longest = hold;
                _longestStep = step;
            }

            duckDb.YieldToPollingWriterAsync(cancellationToken).GetAwaiter().GetResult();
            afterStep?.Invoke(step);
            return result;
        }

        /// <summary>The rows number of <c>query_store_stats</c>, which an export, an import or a hot store reset moves and a merge of its files does not (#13953). Read before the rows it tags, or inside a hold.</summary>
        internal long RowsGeneration => duckDb.ArchiveRowsGeneration("query_store_stats");

        internal void ReportLongest()
        {
            if (_longest > LongHoldLogThreshold)
            {
                logger?.LogInformation("Object usage day sums: the longest read-lock hold of the pass was {HoldMs} ms ({Step})", (long)_longest.TotalMilliseconds, _longestStep);
            }
        }
    }

    /// <summary>What a server's old rows (the days before the recent ones) counted at a pass: a change means a day of them may have changed.</summary>
    private readonly record struct Watermark(long Rows, long? MaxCollectionId);

    /// <summary>A server's old-days watermark at its last pass, the pass's day range and archive rows generation, and the old days that pass found due
    /// and left unbuilt (#12516). While all four match the next pass, the due scan reads only the recent days and takes those days as due, so a backfill
    /// does not rescan from the floor. A new day range (the day rolled over) or a moved generation (Query Store rows entered or left the archive) drops it.</summary>
    private sealed record Resume(Watermark Mark, DateTime Floor, DateTime RecentFrom, long Generation, List<(DateTime Day, long Rows)> UnbuiltDays);

    /// <summary>The resume point each store's builder keeps per server.</summary>
    private static readonly ConditionalWeakTable<DuckDbInitializer, ConcurrentDictionary<int, Resume>> s_marks = new();

    /* The old days by the day key the due scan uses (#12459): a late row of an old day, collected inside the recent days, moves the
       watermark, so the next pass rebuilds that day. A collection_time bound would not count it. */
    private const string WatermarkSql = @"
SELECT count(*), max(collection_id)
FROM v_query_store_stats
WHERE server_id = $1
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   COALESCE(interval_start_time_utc, collection_time) < $3
AND   collection_time >= $2 - INTERVAL '1 day'";

    /// <summary>The watermark of the old days from <paramref name="floor"/> up to <paramref name="to"/>.</summary>
    private static Watermark ReadWatermark(DuckDBConnection connection, int serverId, DateTime floor, DateTime to)
    {
        using var command = connection.CreateCommand();
        command.CommandText = WatermarkSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = floor });
        command.Parameters.Add(new DuckDBParameter { Value = to });
        using var reader = command.ExecuteReader();
        reader.Read();
        return new Watermark(
            Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture),
            reader.IsDBNull(1) ? null : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture));
    }

    /// <summary>The closed days from <paramref name="from"/> on whose rows have no equal fingerprint in the catalog, each with its row count. $1 server_id, $2 from, $3 today.</summary>
    private static List<(DateTime Day, long Rows)> ReadDueDays(DuckDBConnection connection, int serverId, DateTime from, DateTime today)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT CAST(c.day AS TIMESTAMP), c.row_count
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
        var days = new List<(DateTime Day, long Rows)>();
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            days.Add((reader.GetDateTime(0), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture)));
        }

        return days;
    }

    /// <summary>What a store's last pass reported about the bound, so a stop and a failed measure are each logged when they start and not on every pass after (#12536).</summary>
    private sealed class BoundState
    {
        /// <summary>The limit the last logged stop named (null: not stopped).</summary>
        internal string? StoppedAt;
        internal bool MeasureFailed;

        /// <summary>The last measure known to hold every usable day, the weight of those days (<see cref="SummedDay"/>), and how many days they are.</summary>
        internal bool Measured;
        internal long LastUsed;
        internal double LastWeight;
        internal int LastDays;

        /// <summary>The newest day a pass removed of each asked server, and the UTC day it did. The bytes per unit of weight move when a day goes, so until
        /// midnight no pass builds that day or an older one of the server again (#14204). Stored, and loaded with the asked servers (#14222).</summary>
        internal Dictionary<int, (DateTime On, DateTime Day)> Removed { get; } = [];

        /// <summary>The last UTC day the log said that removed days wait for the next one (#14204).</summary>
        internal DateTime? WaitLoggedOn;

        /// <summary>The new days tried by the passes that ran back to back up to the last one, so the day cap holds across them (#12565).</summary>
        internal int ChainNewTried;

        /// <summary>True after a removal until a measure holds the rewritten rows, so the old blocks cause no second removal (#12496).
        /// A new process starts true: a rewrite before a crash may have no CHECKPOINT yet (#12815).</summary>
        internal bool RewritePending = true;

        /// <summary>True from a removal until a rewrite of every table finishes, which runs before any other removal (#12815).</summary>
        internal bool RewriteOwed;
        internal bool RewriteWarned;
        internal DateTime? RewriteFailedAt;
        internal bool AskedWarned;

        /// <summary>The asked servers as collector_state holds them. Null until a pass has loaded them (#12815).</summary>
        internal Dictionary<int, DateTime>? Stored;
    }

    private static readonly ConditionalWeakTable<DuckDbInitializer, BoundState> s_bound = new();

    /// <summary>The room a pass has: the sums' bytes at its start (the rows no measure holds yet counted in), the target, and the bytes one unit of weight is
    /// expected to add (null: not known). A closed bound admits no new day. Each day the pass tries takes its projected bytes from the room.</summary>
    private sealed class GrowthBound(double target, double used, double? perWeight, bool closed)
    {
        internal static readonly GrowthBound None = new(0, 0, null, false);

        private double _taken;
        private bool _unsizedTried;

        /// <summary>The bytes of the sums with what the pass took.</summary>
        internal double Bytes => used + _taken;

        internal double? PerWeight => perWeight;

        /// <summary>Whether a new day of <paramref name="weight"/> fits <paramref name="share"/> of the target beside what the pass took. With no size to project from, a pass tries one new day
        /// or one grown rebuild (#12655).
        /// <paramref name="capped"/> tells that the day was refused for a cap on days alone (that one try included), which is not a stop at the bound.</summary>
        internal bool TakeNew(double weight, double share, int newDaysTried, int newCap, out bool capped)
        {
            capped = false;
            if (closed || used > target * share)
            {
                return false;
            }

            if (perWeight is not { } bytes)
            {
                capped = !TakeUnsized();
                return !capped;
            }

            capped = newDaysTried >= newCap;
            return !capped && Take(bytes * weight, share);
        }

        /// <summary>Whether a rebuild whose source rows grew by <paramref name="growth"/>, which adds <paramref name="weight"/>, fits. A rebuild whose rows did not grow replaces its own sums.
        /// With no size to project from, a grown rebuild takes the pass's one try, and <paramref name="capped"/> tells that it was taken already (#12655).</summary>
        internal bool TakeRebuild(long growth, double weight, double share, out bool capped)
        {
            capped = false;
            if (growth <= 0)
            {
                return true;
            }

            if (perWeight is not { } bytes)
            {
                capped = !TakeUnsized();
                return !capped;
            }

            return Take(bytes * weight, share);
        }

        /// <summary>Counts a built day at its real weight, <paramref name="difference"/> being that less the expected one.</summary>
        internal void Correct(double difference) => _taken += difference * (perWeight ?? 0);

        private bool TakeUnsized()
        {
            var free = !_unsizedTried;
            _unsizedTried = true;
            return free;
        }

        private bool Take(double bytes, double share)
        {
            if (used + _taken + bytes > target * share)
            {
                return false;
            }

            _taken += bytes;
            return true;
        }
    }

    /// <summary>A day with sums: its source rows, and its weight, the rows it has in the sums tables. The sums' bytes follow the weight.</summary>
    private readonly record struct SummedDay(long Rows, double Weight);

    /// <summary>The weight a day of a server is expected to have, from the weight per source row of that server's days with sums (#14207). A server
    /// with none takes the ratio of all servers, for a day from <paramref name="cappedFrom"/> on at most <paramref name="unknownCap"/>, so its newest
    /// needed day gets its try.</summary>
    private sealed class DaySizes
    {
        private readonly double _unknownCap;
        private readonly DateTime _cappedFrom;
        private readonly Dictionary<int, SummedDay> _servers = [];
        private SummedDay _all;

        internal DaySizes(Dictionary<(int ServerId, DateTime Day), SummedDay> cataloged, double unknownCap, DateTime cappedFrom)
        {
            _unknownCap = unknownCap;
            _cappedFrom = cappedFrom;
            foreach (var (key, day) in cataloged)
            {
                Learn(key.ServerId, default, day);
            }
        }

        internal double Of(int serverId, DateTime day, long rows) =>
            _servers.TryGetValue(serverId, out var server) && server.Rows > 0 ? rows * (server.Weight / server.Rows)
            : Math.Min(day >= _cappedFrom ? _unknownCap : double.PositiveInfinity, _all.Rows > 0 ? rows * (_all.Weight / _all.Rows) : rows);

        /// <summary>Counts a day that was built, in place of <paramref name="before"/> (default: it had no sums).</summary>
        internal void Learn(int serverId, SummedDay before, SummedDay now)
        {
            _servers[serverId] = Replace(_servers.GetValueOrDefault(serverId), before, now);
            _all = Replace(_all, before, now);
        }

        private static SummedDay Replace(SummedDay sum, SummedDay before, SummedDay now) =>
            new(sum.Rows - before.Rows + now.Rows, sum.Weight - before.Weight + now.Weight);
    }

    /// <summary>The server and day of every row that counts as weight.</summary>
    private const string WeightRowsSql =
        $"SELECT server_id, day FROM {StatementsTable} UNION ALL SELECT server_id, day FROM {ModulesTable} UNION ALL SELECT server_id, day FROM {TextsTable}";

    /// <summary>The days that have sums: the catalog's usable days. A day cataloged unusable has none.</summary>
    private static Dictionary<(int ServerId, DateTime Day), SummedDay> ReadCatalogedDays(DuckDBConnection connection)
    {
        var days = new Dictionary<(int ServerId, DateTime Day), SummedDay>();
        using var command = connection.CreateCommand();
        command.CommandText = $@"
SELECT c.server_id, CAST(c.day AS TIMESTAMP), c.row_count, coalesce(w.weight, 0)
FROM {CatalogTable} AS c
LEFT JOIN (SELECT server_id, day, count(*) AS weight FROM ({WeightRowsSql}) AS r GROUP BY server_id, day) AS w
  ON w.server_id = c.server_id AND w.day = c.day
WHERE c.usable";
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            days[(Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture), reader.GetDateTime(1))] = new SummedDay(
                Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture), Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture));
        }

        return days;
    }

    /// <summary>The weight of one day as it was built.</summary>
    private static double ReadDayWeight(DuckDBConnection connection, int serverId, DateTime dayStart)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT count(*) FROM ({WeightRowsSql}) AS r WHERE server_id = $1 AND day = CAST($2 AS DATE)";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = dayStart });
        return Convert.ToDouble(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    /// <summary>The newest day with sums of each of these servers. No pass removes it, so a read server
    /// keeps a day however large its days are (#14204).</summary>
    private static HashSet<(int ServerId, DateTime Day)> NewestSummedDays(
        Dictionary<(int ServerId, DateTime Day), SummedDay> cataloged, Dictionary<int, DateTime> servers) =>
        [.. cataloged.Keys.Where(k => servers.ContainsKey(k.ServerId)).GroupBy(k => k.ServerId).Select(s => s.MaxBy(k => k.Day))];

    /// <summary>The days of the asked servers that have a place in <paramref name="roomWeight"/>: the <paramref name="kept"/> days always, then every
    /// server's newest day, then the next day of the server whose days would weigh the least, so a large server does not crowd out a small
    /// one (#14204). It ends at the first day that does not fit.</summary>
    private static HashSet<(int ServerId, DateTime Day)> NeededWindow(
        Dictionary<(int ServerId, DateTime Day), double> neededDays, HashSet<(int ServerId, DateTime Day)> kept, double roomWeight)
    {
        var ranked = new List<((int ServerId, DateTime Day) Key, double Weight, double ServerWeight, bool Newest)>();
        foreach (var server in neededDays.GroupBy(d => d.Key.ServerId))
        {
            var serverWeight = 0.0;
            foreach (var (key, weight) in server.OrderByDescending(d => d.Key.Day))
            {
                var newest = serverWeight == 0 && weight <= roomWeight * NewestDayShare;
                serverWeight += weight;
                ranked.Add((key, weight, serverWeight, newest));
            }
        }

        var window = new HashSet<(int ServerId, DateTime Day)>();
        var taken = 0.0;
        foreach (var day in ranked.OrderByDescending(d => kept.Contains(d.Key)).ThenByDescending(d => d.Newest).ThenBy(d => d.ServerWeight).ThenBy(d => d.Key.ServerId))
        {
            taken += day.Weight;
            if (taken > roomWeight && !kept.Contains(day.Key))
            {
                break;
            }

            window.Add(day.Key);
        }

        return window;
    }

    private static int Build(
        DuckDbInitializer duckDb, ILogger? logger, int maxDays, DateTime nowUtc, Action<string>? afterStep, TimeSpan? budget, TimeProvider time,
        HotStoreResetLimit? resetPoint, Action? moreDueNow, Action? moreDueAfterMeasure, CancellationToken cancellationToken)
    {
        var holds = new PassHolds(duckDb, logger, afterStep, cancellationToken);
        try
        {
            return BuildPass(holds, duckDb, logger, maxDays, nowUtc, budget, time, resetPoint, moreDueNow, moreDueAfterMeasure, cancellationToken);
        }
        finally
        {
            holds.ReportLongest();
        }
    }

    private static int BuildPass(
        PassHolds holds, DuckDbInitializer duckDb, ILogger? logger, int maxDays, DateTime nowUtc, TimeSpan? budget, TimeProvider time,
        HotStoreResetLimit? resetPoint, Action? moreDueNow, Action? moreDueAfterMeasure, CancellationToken cancellationToken)
    {
        var today = nowUtc.Date;
        var floor = FirstKeptDay(nowUtc);
        var recentFrom = DateTime.SpecifyKind(today.AddDays(-RecentDays), DateTimeKind.Unspecified);
        var marks = s_marks.GetOrCreateValue(duckDb);
        var generation = holds.RowsGeneration;
        var boundState = s_bound.GetOrCreateValue(duckDb);
        SyncAsked(holds, duckDb, boundState, logger, nowUtc);

        if (holds.Run("tables", connection => Scalar(connection, TablesPresentSql)) != AllTables.Length)
        {
            return 0;
        }

        var serverIds = ReadServerIds(holds, floor.AddDays(-1), today);

        /* A removal commits before its rewrite, so an unfinished rewrite runs again, an hour after a failure, before any other removal (#12815). */
        var rewriteRetried = false;
        if (boundState.RewriteOwed
            && (boundState.RewriteFailedAt is not { } failedAt || (nowUtc - failedAt).Duration() >= RewriteRetryWait))
        {
            RewriteSums(holds, boundState, logger, nowUtc);
            rewriteRetried = true;
        }

        /* A server's old days are fingerprinted from the floor unless its watermark, day range and archived rows' number match its last pass. */
        var due = new List<(int ServerId, DateTime Day, long Rows)>();
        var marksRead = new Dictionary<int, Watermark>();
        foreach (var serverId in serverIds)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var mark = holds.Run("watermark", connection => ReadWatermark(connection, serverId, floor, recentFrom));
            marks.TryGetValue(serverId, out var last);
            var resume = last is not null && last.Mark == mark && last.Floor == floor && last.RecentFrom == recentFrom && last.Generation == generation ? last : null;
            var found = holds.Run("due scan", connection => ReadDueDays(connection, serverId, resume is null ? floor : recentFrom, today));
            var days = resume is null ? found : found.Concat(resume.UnbuiltDays.Where(d => d.Day >= floor)).DistinctBy(d => d.Day).ToList();
            due.AddRange(days.Select(d => (serverId, d.Day, d.Rows)));
            marksRead[serverId] = mark;
        }

        /* The sums are measured at the start of a pass: a pass's own days are not in a measure before the CHECKPOINT after it, so the pass projects
           their size from bytes per unit of weight, a row in the sums tables (#12536, #12575, #14207). */
        var cataloged = new Dictionary<(int ServerId, DateTime Day), SummedDay>();
        var bound = GrowthBound.None;
        var bounded = resetPoint is not null && due.Count > 0;
        var resetMb = resetPoint?.Mb ?? 0;
        var target = BuildTargetBytes(resetMb);
        double usedAtStart = 0;
        var newCap = int.MaxValue;
        Exception? measureFailure = null;
        var sized = true;
        var sumsInFile = false;
        if (bounded)
        {
            try
            {
                cataloged = holds.Run("catalog", ReadCatalogedDays);
                var (measure, allInFile) = holds.Run("bound", Measure);
                sumsInFile = allInFile;
                boundState.RewritePending &= !allInFile;
                var weight = cataloged.Values.Sum(d => d.Weight);
                usedAtStart = measure;
                double? perWeight;
                if (boundState.Measured && !allInFile && weight > boundState.LastWeight)
                {
                    /* Some rows are in no block yet (#12575), so the weight the last full measure did not hold counts at its bytes per unit.
                       A last full measure of empty sums has no bytes per unit, so the pass tries one new day, as from empty sums. */
                    perWeight = boundState.LastUsed > 0 && boundState.LastWeight > 0 ? boundState.LastUsed / boundState.LastWeight : null;
                    if (perWeight is { } bytes)
                    {
                        usedAtStart = Math.Max(measure, boundState.LastUsed + bytes * (weight - boundState.LastWeight));
                    }
                }
                else
                {
                    /* A rewrite that is owed, or ran in this pass before any CHECKPOINT, leaves removed rows' blocks in the measure, so it is
                       not kept as a full one (#12815). */
                    if (!boundState.RewriteOwed && !rewriteRetried)
                    {
                        boundState.Measured = true;
                        boundState.LastUsed = measure;
                        boundState.LastWeight = weight;
                        boundState.LastDays = cataloged.Count;
                    }

                    boundState.ChainNewTried = 0;
                    perWeight = weight > 0 && measure > 0 ? measure / weight : null;
                }

                sized = perWeight is not null;
                bound = new GrowthBound(target, usedAtStart, perWeight, closed: false);
                newCap = Math.Max(1, boundState.Measured ? boundState.LastDays : cataloged.Count);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                measureFailure = ex;
                sized = false;
                bound = new GrowthBound(target, 0, null, closed: true);
            }
        }

        /* The last 30 days go first, and asked servers go first within them and within the older days. Recent days of asked servers go
           one server at a time, so a read of the server asked last is served soonest; all other days go newest first (#12771). */
        var recentDaysFrom = DateTime.SpecifyKind(today.AddDays(-AskedDays), DateTimeKind.Unspecified);
        var neededFrom = today.AddDays(-NeededDays);
        var asked = AskedServers(duckDb, nowUtc);
        bool IsRemoved(int serverId, DateTime day) => boundState.Removed.TryGetValue(serverId, out var last) && last.On == today && day <= last.Day;
        var roomWeight = bound.PerWeight is { } unitBytes ? target / unitBytes : double.PositiveInfinity;
        /* No pass removes these days, at any age, so a first day of another server has only the room they leave. */
        var kept = NewestSummedDays(cataloged, asked);
        var firstDayCap = Math.Min(roomWeight * NewestDayShare, Math.Max(0, roomWeight - kept.Sum(k => cataloged[k].Weight)) / 2);
        var sizes = new DaySizes(cataloged, firstDayCap, neededFrom);
        var neededDays = cataloged.Where(c => asked.ContainsKey(c.Key.ServerId) && c.Key.Day >= neededFrom).ToDictionary(c => c.Key, c => c.Value.Weight);
        foreach (var (serverId, day, rows) in due.Where(d => asked.ContainsKey(d.ServerId) && d.Day >= neededFrom))
        {
            var before = cataloged.GetValueOrDefault((serverId, day));
            neededDays[(serverId, day)] = before.Weight + sizes.Of(serverId, day, Math.Max(0, rows - before.Rows));
        }

        foreach (var key in neededDays.Keys.Where(k => IsRemoved(k.ServerId, k.Day)).ToList())
        {
            neededDays.Remove(key);
        }

        foreach (var key in kept)
        {
            neededDays.TryAdd(key, cataloged[key].Weight);
        }

        /* Without a size or the stored asked servers there is nothing to share the target by, so every needed day counts (#14204). */
        var window = bound.PerWeight is not null && boundState.Stored is not null
            ? NeededWindow(neededDays, kept, roomWeight)
            : [.. neededDays.Keys];
        var ordered = due.OrderByDescending(d => d.Day >= recentDaysFrom)
            .ThenByDescending(d => asked.ContainsKey(d.ServerId))
            .ThenByDescending(d => window.Contains((d.ServerId, d.Day)))
            .ThenByDescending(d => d.Day >= recentDaysFrom ? asked.GetValueOrDefault(d.ServerId) : default)
            .ThenByDescending(d => d.Day)
            .ThenBy(d => d.ServerId);

        var built = 0;
        var attempted = 0;
        var newTried = bounded ? boundState.ChainNewTried : 0;
        var newBuilt = 0;
        var heldBack = false;
        var waiting = false;
        var askedHeldBack = false;
        var anyCapped = false;
        var neededHeldBack = false;
        var makeRoom = false;
        var heldNeededWeights = new List<double>();
        /* A needed day can fit when the sums hold it once every spare day is gone (#12496). */
        var spareWeight = cataloged.Where(c => !window.Contains(c.Key)).Sum(c => c.Value.Weight);
        bool Fits(double weight) => bound.PerWeight is { } bytes && bound.Bytes + (weight - spareWeight) * bytes <= target;
        var budgetSpent = false;
        var settled = new HashSet<(int ServerId, DateTime Day)>();
        /* The budget's clock starts after the due scans, so a first pass builds as many days as a later one (#12565). */
        var started = time.GetTimestamp();
        foreach (var (serverId, day, dayRows) in ordered)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (attempted >= maxDays)
            {
                break;
            }

            /* The budget ends a pass between days, after the floor of tries, a failed try or an uncataloged day counting as one (#12496). */
            if (attempted >= BudgetFloorTries && budget is { } limit && time.GetElapsedTime(started) >= limit)
            {
                budgetSpent = true;
                break;
            }

            /* A day that does not fit the target stays as it is: a new day is read from its rows, a cataloged day keeps its sums, which a read takes
               only while they equal its rows. A rebuild counts only its rows' growth; a day cataloged unusable has no sums, so it is new. */
            var isNew = !cataloged.TryGetValue((serverId, day), out var before);
            var growth = dayRows - before.Rows;
            var addedWeight = sizes.Of(serverId, day, Math.Max(0, growth));

            /* A pass tries no more new days than the last full measure held usable days (#12655), so a low bytes per unit cannot build many
               days before a measure corrects it (#12575). With no size to project from, it tries one new day or one grown rebuild.
               A day a cap alone leaves is due at the next pass and is no stop. */
            var capped = false;
            var isAsked = asked.ContainsKey(serverId);
            var needed = window.Contains((serverId, day));

            /* Needed days come first, so no spare day is built in a pass that makes room for one (#12496). */
            if (makeRoom && !needed)
            {
                continue;
            }

            var share = needed ? 1.0 : isAsked ? SpareShare : UnaskedShare;
            if (bounded && isNew && IsRemoved(serverId, day))
            {
                waiting = true;
                continue;
            }

            if (bounded && !(isNew ? bound.TakeNew(addedWeight, share, newTried, newCap, out capped) : bound.TakeRebuild(growth, addedWeight, share, out capped)))
            {
                heldBack |= !capped;
                askedHeldBack |= isAsked && !capped;
                /* A day past the window is held because the size target has no room for it (#14204). */
                neededHeldBack |= isAsked && day >= neededFrom && !capped;
                anyCapped |= capped;
                /* A grown day needs room for its growth, a new day for its whole size (#12815). No room is made before the asked servers are loaded. */
                if (needed && !capped && measureFailure is null)
                {
                    heldNeededWeights.Add(addedWeight);
                    makeRoom |= boundState.Stored is not null && !boundState.RewritePending && !boundState.RewriteOwed && Fits(addedWeight);
                }

                continue;
            }

            attempted++;
            if (isNew)
            {
                newTried++;
            }

            var dayStart = DateTime.SpecifyKind(day, DateTimeKind.Unspecified);
            var dayBuilt = false;
            try
            {
                if (BuildDay(holds, serverId, dayStart))
                {
                    built++;
                    dayBuilt = true;
                    if (isNew)
                    {
                        newBuilt++;
                    }

                    settled.Add((serverId, day));
                }
                else
                {
                    logger?.LogDebug("The object usage sums of {Day:yyyy-MM-dd} for server {ServerId} are not cataloged: the day's rows changed during the build", day, serverId);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "Could not build the object usage sums of {Day:yyyy-MM-dd} for server {ServerId}; the day is read from its rows", day, serverId);
                try
                {
                    holds.Run("day unusable", connection =>
                    {
                        MarkDayUnusable(connection, serverId, dayStart);
                        return 0;
                    });
                    settled.Add((serverId, day));
                }
                catch (Exception markEx) when (markEx is not OperationCanceledException)
                {
                    logger?.LogWarning(markEx, "Could not catalog the object usage day {Day:yyyy-MM-dd} of server {ServerId} as unusable", day, serverId);
                }
            }

            /* The next day is sized with what this one really took, so a pass ends past the target by at most the first day of each server that had none (#14207). */
            if (dayBuilt && bound.PerWeight is not null)
            {
                try
                {
                    var weight = holds.Run("day weight", connection => ReadDayWeight(connection, serverId, dayStart));
                    bound.Correct(weight - before.Weight - addedWeight);
                    /* A day cataloged unusable has no sums, so it tells nothing about the server's next day. */
                    if (weight > 0)
                    {
                        sizes.Learn(serverId, before, new SummedDay(dayRows, weight));
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogDebug(ex, "Could not read the size of the object usage sums of {Day:yyyy-MM-dd} for server {ServerId}, so the pass counts the expected size", day, serverId);
                }
            }
        }

        foreach (var (serverId, mark) in marksRead)
        {
            marks[serverId] = new Resume(mark, floor, recentFrom, generation, due.Where(d => d.ServerId == serverId && d.Day < recentFrom && !settled.Contains((d.ServerId, d.Day))).Select(d => (d.Day, d.Rows)).ToList());
        }

        /* One line when a pass first holds a new day back, none for each pass after it; a pass that builds a new day clears the state. A failed measure is one warning. */
        if (bounded)
        {
            var state = boundState;
            if (newBuilt > 0)
            {
                state.StoppedAt = null;
            }

            if (heldBack && measureFailure is null)
            {
                var (share, limitName) = !askedHeldBack && usedAtStart <= target ? (UnaskedShare, "half of the size target, for servers nobody has read")
                    : askedHeldBack && !neededHeldBack ? (SpareShare, "the share of the size target for days no read needs")
                    : (1.0, "the size target");
                if (state.StoppedAt != limitName)
                {
                    logger?.LogInformation(
                        "Object usage day sums: the sums take {SumsMb:F1} MB and a pass builds no new day or grown rebuild past {LimitMb:F1} MB ({Limit}), {ResetMb:F0} MB being the reset point. The days not built are read from their rows",
                        usedAtStart / (1024.0 * 1024.0), target * share / (1024.0 * 1024.0),
                        limitName, resetMb);
                }

                state.StoppedAt = limitName;
            }

            if (waiting && state.WaitLoggedOn != today)
            {
                logger?.LogInformation("Object usage day sums: the days removed today to make room are not built again before the next UTC day. They are read from their rows");
                state.WaitLoggedOn = today;
            }

            if (measureFailure is not null && !state.MeasureFailed)
            {
                logger?.LogWarning(measureFailure, "Could not read the object usage sums catalog or measure the sums, so a pass builds no new day until it can");
            }

            state.MeasureFailed = measureFailure is not null;
        }

        /* Spare days go, least useful first, and the kept rows are written again so the next CHECKPOINT frees the blocks. The next pass,
           after its interval, finds the room. A removed day is due again, so the server's resume point goes (#12496).

           Rows no CHECKPOINT has written share a row group with their rewritten copy, so their blocks stay taken. A pass that built a day
           leaves the removal to a later one (#14204). */
        if (makeRoom && attempted == 0 && sumsInFile && bound.PerWeight is { } weightBytes)
        {
            /* Read again, so a server first read since the pass began keeps its days. */
            var askedNow = AskedServers(duckDb, nowUtc);
            var keptNow = NewestSummedDays(cataloged, askedNow);
            var projected = bound.Bytes + heldNeededWeights.Where(Fits).Sum() * weightBytes;
            var removing = new List<(int ServerId, DateTime Day)>();
            foreach (var (key, summed) in cataloged
                .Where(c => !window.Contains(c.Key) && !keptNow.Contains(c.Key)
                    && !(c.Key.Day >= neededFrom && askedNow.ContainsKey(c.Key.ServerId) && !asked.ContainsKey(c.Key.ServerId)))
                .OrderBy(c => !askedNow.ContainsKey(c.Key.ServerId) ? 0 : c.Key.Day < recentDaysFrom ? 1 : 2)
                .ThenBy(c => c.Key.Day)
                .ThenBy(c => c.Key.ServerId))
            {
                if (projected <= target * SpareShare)
                {
                    break;
                }

                projected -= summed.Weight * weightBytes;
                removing.Add(key);
            }

            /* The last day removed can leave a gap a smaller one fits, which the next pass would build again, so it stays (#12815). */
            for (var i = removing.Count - 1; i >= 0; i--)
            {
                var back = cataloged[removing[i]].Weight * weightBytes;
                var share = askedNow.ContainsKey(removing[i].ServerId) ? SpareShare : UnaskedShare;
                if (projected + back <= target * share)
                {
                    projected += back;
                    removing.RemoveAt(i);
                }
            }

            var removed = 0;
            try
            {
                foreach (var server in removing.GroupBy(k => k.ServerId))
                {
                    var days = server.Select(k => k.Day).ToList();
                    (DateTime On, DateTime Day)? noted = null;
                    if (askedNow.ContainsKey(server.Key))
                    {
                        var newest = days.Max();
                        noted = (today, IsRemoved(server.Key, newest) ? boundState.Removed[server.Key].Day : newest);
                    }

                    var isRemoved = holds.Run("make room", connection =>
                    {
                        /* Other work runs before this hold gets the lock, so a server can be read for the first time since the plan was made. It keeps its days. */
                        if (!askedNow.ContainsKey(server.Key) && AskedServers(duckDb, nowUtc).ContainsKey(server.Key))
                        {
                            return false;
                        }

                        InTransactionDo(connection, () =>
                        {
                            RemoveDays(connection, server.Key, days);
                            MarkRewriteOwed(connection, nowUtc);
                            StoreRemoved(connection, server.Key, noted, today);
                        });
                        return true;
                    });
                    if (!isRemoved)
                    {
                        continue;
                    }

                    removed += days.Count;
                    boundState.RewritePending = true;
                    boundState.RewriteOwed = true;
                    marks.TryRemove(server.Key, out _);
                    if (noted is { } last)
                    {
                        boundState.Removed[server.Key] = last;
                    }
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "Could not remove object usage sums to make room");
            }

            if (boundState.RewriteOwed)
            {
                RewriteSums(holds, boundState, logger, nowUtc);
            }

            if (removed > 0)
            {
                logger?.LogInformation("Object usage day sums: removed the sums of {Days} days, because a server that was read needs the room for its newest days", removed);
            }
        }

        /* A pass that holds a day back still prunes, so the days that age out of the kept range free the room for the next pass. */
        if (settled.Count > 0 || heldBack || waiting)
        {
            try
            {
                holds.Run("prune", connection =>
                {
                    Prune(connection, nowUtc);
                    return 0;
                });
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "Could not prune the object usage sums");
            }
        }

        /* The size target and the day cap rest on one pass per CHECKPOINT (#12575, #12655). A pass the size target held back waits its interval,
           as does one that built nothing, whose days may always fail. A day of a server nobody asked about, held at its smaller limit, does not
           make the days of an asked server wait (#12771). A pass the day cap ended needs only a full measure, so its caller runs the next one
           once every row of the sums is in the file (#12772). */
        var followOn = budgetSpent && built > 0 && !askedHeldBack && !anyCapped && sized && (!bounded || newTried < newCap) && !duckDb.WriterIsWaiting;
        boundState.ChainNewTried = followOn ? newTried : 0;
        if (followOn)
        {
            moreDueNow?.Invoke();
        }

        /* The budget can end the pass on the day that used up the cap. A writer that waits now is no reason to hold back: the rows reach the
           file only by a CHECKPOINT, and that takes the write lock. */
        var capUsedUp = anyCapped || (bounded && budgetSpent && newTried >= newCap);
        var afterCheckpoint = capUsedUp && !askedHeldBack && built > 0 && measureFailure is null;
        if (afterCheckpoint)
        {
            moreDueAfterMeasure?.Invoke();
        }

        if (built > 0)
        {
            var why = followOn ? "the time budget ended the pass, so the next one runs at the next tick"
                : afterCheckpoint ? "the day cap ended the pass, so the next one runs after the next checkpoint"
                : heldBack ? "the size target held days back, so the next pass runs after its interval"
                : budgetSpent ? "the time budget ended the pass, and the next one runs after its interval"
                : measureFailure is not null ? "the sums could not be measured, so the next pass runs after its interval"
                : waiting ? "the other due days were removed today to make room, so they wait for the next UTC day"
                : attempted >= maxDays && due.Count > attempted ? "the pass reached its limit of days, so the next one runs after its interval"
                : "every due day was tried, so the next pass runs after its interval";
            logger?.LogInformation("Object usage day sums: built {Days} days; {Why}", built, why);
        }

        return built;
    }

    /// <summary>The days of <c>collection_time</c> one hold of the server list reads (#14023).</summary>
    internal const int ServerListSliceDays = 31;

    /// <summary>The servers with Query Store rows from <paramref name="from"/> on, read in slices of <see cref="ServerListSliceDays"/>, each its own
    /// hold (#14023). A row keeps its collection time when it goes to the archive, so one slice reads it whichever side holds it, and a server
    /// found twice counts once. The last slice has no upper bound.</summary>
    private static List<int> ReadServerIds(PassHolds holds, DateTime from, DateTime today)
    {
        const string Sql = "SELECT DISTINCT server_id FROM v_query_store_stats WHERE collection_time >= $1";
        var found = new SortedSet<int>();
        var start = from;
        for (var end = start.AddDays(ServerListSliceDays); end < today; end = start.AddDays(ServerListSliceDays))
        {
            var (sliceStart, sliceEnd) = (start, end);
            found.UnionWith(holds.Run("server list older", connection => ReadInts(connection, Sql + " AND collection_time < $2", sliceStart, sliceEnd)));
            start = end;
        }

        found.UnionWith(holds.Run("server list", connection => ReadInts(connection, Sql, start)));
        return [.. found];
    }

    /// <summary>
    /// Builds one day's sums in slices, each its own read-lock hold and transaction (#12495): clear the day, fingerprint its rows, look for an
    /// interval on two days (#14023), the statements, the modules, the texts, and last the catalog row. The row is written only if the rows still match the first slice's
    /// fingerprint and no archived rows came or went (a hot store reset among them) since it (#12496, #13953), else the day stays unbuilt (false) and is read from its rows.
    /// </summary>
    private static bool BuildDay(PassHolds holds, int serverId, DateTime dayStart)
    {
        var dayEnd = dayStart.AddDays(1);
        var usable = false;
        var fingerprint = "";
        var generation = 0L;
        holds.Run("day clear", connection => InTransactionDo(connection, () => ClearDay(connection, serverId, dayStart)));
        holds.Run("day prepare", connection =>
        {
            generation = holds.RowsGeneration;
            (usable, fingerprint) = FingerprintDay(connection, serverId, dayStart, dayEnd);
            return 0;
        });

        /* Rows that arrive or move to the archive after the fingerprint leave the day uncataloged, so this slice needs no check of its own. */
        if (usable)
        {
            usable = holds.Run("day straddle", connection =>
                Scalar(connection, StraddleSql, serverId, dayStart, dayEnd, dayStart.AddDays(-2), dayEnd.AddDays(2)) == 0);
        }

        if (usable)
        {
            holds.Run("day statements", connection => InTransactionDo(connection, () => InsertStatements(connection, serverId, dayStart, dayEnd)));
            holds.Run("day modules", connection => InTransactionDo(connection, () => InsertModules(connection, serverId, dayStart, dayEnd)));
            holds.Run("day texts", connection => InTransactionDo(connection, () => InsertTexts(connection, serverId, dayStart, dayEnd)));
        }

        return holds.Run("day catalog", connection => holds.RowsGeneration == generation
            && InTransaction(connection, () => InsertCatalogRowIfUnchanged(connection, serverId, dayStart, dayEnd, usable, fingerprint)));
    }

    private static T InTransaction<T>(DuckDBConnection connection, Func<T> body)
    {
        Execute(connection, "BEGIN TRANSACTION");
        try
        {
            var result = body();
            Execute(connection, "COMMIT");
            return result;
        }
        catch
        {
            try { Execute(connection, "ROLLBACK"); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    private static int InTransactionDo(DuckDBConnection connection, Action body) =>
        InTransaction(connection, () =>
        {
            body();
            return 0;
        });

    /// <summary>Removes the day's catalog row and sums. The caller holds the read lock and a transaction.</summary>
    private static void ClearDay(DuckDBConnection connection, int serverId, DateTime dayStart)
    {
        foreach (var table in new[] { CatalogTable, StatementsTable, ModulesTable, TextsTable })
        {
            Execute(connection, $"DELETE FROM {table} WHERE server_id = $1 AND day = CAST($2 AS DATE)", serverId, dayStart);
        }
    }

    /// <summary>The day's fingerprint, and whether every row has an interval start. A row without one is placed by its collection time, so a
    /// later snapshot of its interval can land on the next day.</summary>
    private static (bool Usable, string Fingerprint) FingerprintDay(DuckDBConnection connection, int serverId, DateTime dayStart, DateTime dayEnd)
    {
        using var command = connection.CreateCommand();
        command.CommandText = FingerprintTextSql;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = dayStart });
        command.Parameters.Add(new DuckDBParameter { Value = dayEnd });
        using var reader = command.ExecuteReader();
        reader.Read();
        return (Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture) == 0, reader.GetString(0));
    }

    /* An interval counts for the newest text it was stored with, as in ObjectUsageStatementsSql: arg_max skips a NULL hash (#14155). */
    private static void InsertStatements(DuckDBConnection connection, int serverId, DateTime dayStart, DateTime dayEnd) =>
        Execute(connection, @"
INSERT INTO object_usage_day_statements (server_id, day, database_name, query_id, executions, last_execution_time, text_hash)
SELECT $1, CAST($2 AS DATE), database_name, query_id,
       CAST(SUM(struct_extract(newest, 'execution_count')) AS BIGINT),
       MAX(struct_extract(newest, 'last_execution_time')),
       text_hash
FROM
(
    SELECT database_name, query_id,
           arg_max(CASE WHEN query_text IS NOT NULL THEN hash(query_text) END, (collection_time, COALESCE(execution_count, -1))) AS text_hash,
           arg_max(struct_pack(execution_count := execution_count, last_execution_time := last_execution_time), (collection_time, COALESCE(execution_count, -1))) AS newest
    " + DayRows + @"
    AND   database_name IS NOT NULL
    GROUP BY " + IntervalKey + @"
)
GROUP BY database_name, query_id, text_hash", serverId, dayStart, dayEnd);

    private static void InsertModules(DuckDBConnection connection, int serverId, DateTime dayStart, DateTime dayEnd) =>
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

    private static void InsertTexts(DuckDBConnection connection, int serverId, DateTime dayStart, DateTime dayEnd)
    {
        Execute(connection, @"
CREATE OR REPLACE TEMP TABLE object_usage_day_text_stage AS
SELECT database_name, query_id, hash(query_text) AS text_hash, query_text
" + DayRows + @"
AND   database_name IS NOT NULL
GROUP BY database_name, query_id, query_text", serverId, dayStart, dayEnd);
        Execute(connection, @"
INSERT INTO object_usage_text_dim
SELECT s.text_hash, s.query_text
FROM object_usage_day_text_stage AS s
WHERE s.text_hash IS NOT NULL
AND   s.query_text IS NOT NULL
AND   NOT EXISTS (SELECT 1 FROM object_usage_text_dim AS d WHERE d.text_hash = s.text_hash)
GROUP BY s.text_hash, s.query_text");
        Execute(connection, "INSERT INTO object_usage_day_texts SELECT $1, CAST($2 AS DATE), database_name, query_id, text_hash FROM object_usage_day_text_stage", serverId, dayStart);
        Execute(connection, "DROP TABLE object_usage_day_text_stage");
    }

    /* The rows' fingerprint as one text, so the catalog slice can tell whether the day's rows moved since the first slice. */
    private const string FingerprintExpression = @"concat(count(*), '|', COALESCE(CAST(max(collection_id) AS VARCHAR), ''), '|', COALESCE(CAST(sum(execution_count) AS VARCHAR), ''), '|', COALESCE(CAST(min(collection_time) AS VARCHAR), ''), '|', COALESCE(CAST(max(collection_time) AS VARCHAR), ''))";

    private const string FingerprintTextSql = "SELECT " + FingerprintExpression + ", count(*) FILTER (WHERE interval_start_time_utc IS NULL)" + DayRows;

    /// <summary>The last slice of a day: catalogs it when its rows still have the fingerprint of the first slice, and tells whether it did.</summary>
    private static bool InsertCatalogRowIfUnchanged(
        DuckDBConnection connection, int serverId, DateTime dayStart, DateTime dayEnd, bool usable, string fingerprint)
    {
        Execute(connection, @"
INSERT INTO object_usage_day_catalog
SELECT $1, CAST($2 AS DATE), count(*), max(collection_id), sum(execution_count), min(collection_time), max(collection_time), $4
" + DayRows + @"
HAVING count(*) > 0
AND    " + FingerprintExpression + " = $5", serverId, dayStart, dayEnd, usable, fingerprint);
        return Scalar(connection, "SELECT count(*) FROM object_usage_day_catalog WHERE server_id = $1 AND day = CAST($2 AS DATE)", serverId, dayStart) > 0;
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
            ClearDay(connection, serverId, dayStart);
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

    /// <summary>Loads the stored asked servers and today's removed days once, the later value winning, then stores each server whose row is missing or over a day old and
    /// drops the rows past <see cref="AskedDays"/> (#12815). A failed load or write is tried again at the next pass.</summary>
    private static void SyncAsked(PassHolds holds, DuckDbInitializer duckDb, BoundState state, ILogger? logger, DateTime nowUtc)
    {
        var live = s_asked.GetOrCreateValue(duckDb);
        try
        {
            if (state.Stored is null)
            {
                var (loaded, owed, removed) = holds.Run(
                    "asked load", connection => (ReadAsked(connection, nowUtc), ReadRewriteOwed(connection), ReadRemoved(connection, nowUtc.Date)));
                state.RewriteOwed |= owed;
                foreach (var (serverId, last) in removed)
                {
                    if (!state.Removed.TryGetValue(serverId, out var known) || last.CompareTo(known) > 0)
                    {
                        state.Removed[serverId] = last;
                    }
                }

                foreach (var (serverId, at) in loaded)
                {
                    live.AddOrUpdate(serverId, at, (_, known) => known > at ? known : at);
                }

                state.Stored = loaded;
            }

            var stored = state.Stored;
            var kept = TimeSpan.FromDays(AskedDays);
            var write = live
                .Where(a => nowUtc - a.Value <= kept
                    && (!stored.TryGetValue(a.Key, out var was) || (a.Value > was && nowUtc - was >= TimeSpan.FromDays(1))))
                .ToList();
            var expired = stored.Where(s => nowUtc - s.Value > kept).Select(s => s.Key).ToList();
            if (write.Count == 0 && expired.Count == 0)
            {
                state.AskedWarned = false;
                return;
            }

            holds.Run("asked save", connection => InTransactionDo(connection, () =>
            {
                Execute(connection, "DELETE FROM collector_state WHERE collector_name = $1 AND state_key = $2 AND updated_at < $3",
                    AskedCollector, AskedKey, DateTime.SpecifyKind(nowUtc - kept, DateTimeKind.Unspecified));
                foreach (var (serverId, at) in write)
                {
                    Execute(connection, @"
INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = excluded.state_value, updated_at = excluded.updated_at",
                        serverId, AskedCollector, AskedKey, at.ToString("o", CultureInfo.InvariantCulture), DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
                }
            }));
            expired.ForEach(serverId => stored.Remove(serverId));
            write.ForEach(a => stored[a.Key] = a.Value);
            state.AskedWarned = false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!state.AskedWarned)
            {
                logger?.LogWarning(ex, "Could not load or store which servers' object usage was read; each pass tries again until it can");
            }

            state.AskedWarned = true;
        }
    }

    /// <summary>Stores that the sums are owed a rewrite. The caller holds the store's lock and the removal's transaction.</summary>
    private static void MarkRewriteOwed(DuckDBConnection connection, DateTime nowUtc)
    {
        var at = DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified);
        Execute(connection, @"
INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, $1, $2, $3, $4)
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = excluded.state_value, updated_at = excluded.updated_at",
            AskedCollector, RewriteOwedKey, at.ToString("o", CultureInfo.InvariantCulture), at);
    }

    /// <summary>Stores a server's newest removed day, when there is one, and drops the rows of earlier UTC days. The caller holds the store's lock
    /// and the removal's transaction.</summary>
    private static void StoreRemoved(DuckDBConnection connection, int serverId, (DateTime On, DateTime Day)? removed, DateTime today)
    {
        Execute(connection, "DELETE FROM collector_state WHERE collector_name = $1 AND state_key = $2 AND updated_at < $3",
            AskedCollector, RemovedKey, DateTime.SpecifyKind(today, DateTimeKind.Unspecified));
        if (removed is not { } last)
        {
            return;
        }

        Execute(connection, @"
INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = excluded.state_value, updated_at = excluded.updated_at",
            serverId, AskedCollector, RemovedKey,
            last.On.ToString(RemovedDateFormat, CultureInfo.InvariantCulture) + " " + last.Day.ToString(RemovedDateFormat, CultureInfo.InvariantCulture),
            DateTime.SpecifyKind(last.On, DateTimeKind.Unspecified));
    }

    /// <summary>The newest removed day of each server that lost one on <paramref name="today"/>. A value that does not parse is left out.</summary>
    private static Dictionary<int, (DateTime On, DateTime Day)> ReadRemoved(DuckDBConnection connection, DateTime today)
    {
        var removed = new Dictionary<int, (DateTime On, DateTime Day)>();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT server_id, state_value FROM collector_state WHERE collector_name = $1 AND state_key = $2";
        command.Parameters.Add(new DuckDBParameter { Value = AskedCollector });
        command.Parameters.Add(new DuckDBParameter { Value = RemovedKey });
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            var parts = (reader.IsDBNull(1) ? string.Empty : reader.GetString(1)).Split(' ');
            if (parts.Length == 2 && TryParseDay(parts[0], out var on) && TryParseDay(parts[1], out var day) && on == today)
            {
                removed[reader.GetInt32(0)] = (on, day);
            }
        }

        return removed;

        static bool TryParseDay(string text, out DateTime day) =>
            DateTime.TryParseExact(text, RemovedDateFormat, CultureInfo.InvariantCulture, DateTimeStyles.None, out day);
    }

    private static bool ReadRewriteOwed(DuckDBConnection connection) =>
        Scalar(connection, "SELECT count(*) FROM collector_state WHERE collector_name = $1 AND state_key = $2", AskedCollector, RewriteOwedKey) > 0;

    /// <summary>The stored asked servers. An unparsable or future value is left out. The caller holds the read lock.</summary>
    private static Dictionary<int, DateTime> ReadAsked(DuckDBConnection connection, DateTime nowUtc)
    {
        var asked = new Dictionary<int, DateTime>();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT server_id, state_value FROM collector_state WHERE collector_name = $1 AND state_key = $2";
        command.Parameters.Add(new DuckDBParameter { Value = AskedCollector });
        command.Parameters.Add(new DuckDBParameter { Value = AskedKey });
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            if (DateTime.TryParseExact(reader.GetString(1), "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var at) && at <= nowUtc)
            {
                asked[Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture)] = at;
            }
        }

        return asked;
    }

    /// <summary>Writes every sums table's kept rows again, the unnamed texts gone first, so a CHECKPOINT frees the removed days' blocks.
    /// The last table's transaction deletes the owed row. Warns once while it keeps failing (#12815).</summary>
    private static void RewriteSums(PassHolds holds, BoundState state, ILogger? logger, DateTime nowUtc)
    {
        try
        {
            holds.Run("room prune", connection =>
            {
                Prune(connection, nowUtc);
                return 0;
            });
            foreach (var table in AllTables)
            {
                holds.Run("rewrite", connection => InTransactionDo(connection, () =>
                {
                    RewriteTable(connection, table);
                    if (table == AllTables[^1])
                    {
                        Execute(connection, "DELETE FROM collector_state WHERE collector_name = $1 AND state_key = $2", AskedCollector, RewriteOwedKey);
                    }
                }));
            }

            state.RewritePending = true;
            state.RewriteOwed = false;
            state.RewriteFailedAt = null;
            state.RewriteWarned = false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!state.RewriteWarned)
            {
                logger?.LogWarning(ex, "Could not rewrite the object usage sums to free the removed days' space; no more days are removed until it can");
            }

            state.RewriteWarned = true;
            state.RewriteFailedAt = nowUtc;
        }
    }

    /// <summary>The servers a read asked about in the last <see cref="AskedDays"/> days, each with when.</summary>
    private static Dictionary<int, DateTime> AskedServers(DuckDbInitializer duckDb, DateTime nowUtc) =>
        s_asked.GetOrCreateValue(duckDb)
            .Where(a => nowUtc - a.Value <= TimeSpan.FromDays(AskedDays))
            .ToDictionary(a => a.Key, a => a.Value);

    /// <summary>Removes a server's sums of <paramref name="days"/>. The caller holds the read lock and a transaction.</summary>
    private static void RemoveDays(DuckDBConnection connection, int serverId, IEnumerable<DateTime> days)
    {
        var list = string.Join(", ", days.Select(d => "DATE '" + d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'"));
        foreach (var table in new[] { CatalogTable, StatementsTable, ModulesTable, TextsTable })
        {
            Execute(connection, $"DELETE FROM {table} WHERE server_id = $1 AND day IN ({list})", serverId);
        }
    }

    /// <summary>Writes a table's rows again, as a CHECKPOINT frees a row group's blocks only once none of its rows lives (#12496).
    /// The caller holds the read lock and a transaction, so a read sees the same rows before and after.</summary>
    private static void RewriteTable(DuckDBConnection connection, string table)
    {
        Execute(connection, $"CREATE OR REPLACE TEMP TABLE object_usage_rewrite_stage AS SELECT * FROM {table}");
        Execute(connection, $"DELETE FROM {table}");
        Execute(connection, $"INSERT INTO {table} SELECT * FROM object_usage_rewrite_stage");
        Execute(connection, "DROP TABLE object_usage_rewrite_stage");
    }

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

    /// <summary>How many days with rows the plan looked at (#12565). Null when the plan query did not run.</summary>
    internal int? WindowDays { get; private init; }

    /// <summary>This plan with the count of days it looked at.</summary>
    internal ObjectUsageDayPlan LookedAt(int windowDays) => new(SummedDays, RawRanges) { WindowDays = windowDays };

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
