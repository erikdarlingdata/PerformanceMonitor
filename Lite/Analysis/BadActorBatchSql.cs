using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The batched forms of the two per-bad-actor reads of the drill-down (#11246): the detail read of <see cref="DrillDownSql.BadActorDetail"/> and the
/// plan handle lookup. One statement answers every bad actor of a pass, so the window of the largest table is scanned once and not once per hash.
/// The detail text is derived from the shared text, so its aggregates stay the one both apps run, and its text is the one the shared read shows: the greatest among the pair's rows at its newest time (#11735). Parameters: <c>$1</c> server_id, <c>$2</c> the
/// window start, <c>$3</c> the window end (detail only). The source of every read is the name <see cref="TableView"/>, which the caller swaps.
/// </summary>
internal static class BadActorBatchSql
{
    /// <summary>The relation the statements read, until the caller replaces it with the view, the hot table or a cut archive source.</summary>
    internal const string TableView = "v_query_stats";

    private const string HandleOk = "plan_handle IS NOT NULL AND plan_handle != ''";

    /// <summary>
    /// Which row of a (database, hash) is its newest handle row. Rows of one collection share a time and a hash with several plans, so the time
    /// alone leaves a tie the window function breaks by scan order, which a parallel scan changes between runs. The handle then the statement's
    /// start offset break it the same way every run (#11246).
    /// </summary>
    private const string HandleOrder = "collection_time DESC, plan_handle, statement_start_offset NULLS LAST";

    internal static string HashList(IEnumerable<string> hashes) =>
        string.Join(", ", hashes.Distinct(StringComparer.Ordinal).Select(DuckDbFactCollector.SqlStringConstant));

    private static string Swap(string text, string from, string to)
    {
        if (!text.Contains(from, StringComparison.Ordinal))
            throw new InvalidOperationException("The shared bad actor detail text changed: '" + from + "' is no longer in it, so the batched form cannot be derived.");
        return text.Replace(from, to, StringComparison.Ordinal);
    }

    /// <summary>
    /// One row per (database, hash) of the hashes over the window: <see cref="DrillDownSql.BadActorDetail"/> with its single hash and its database
    /// filter replaced by a hash list, and without its <c>LIMIT 1</c>, so the caller picks each finding's row. Columns 0 to 13 are the shared text's.
    /// </summary>
    internal static string Detail(string hashList)
    {
        var sql = DrillDownSql.BadActorDetail;
        sql = Swap(sql, "AND   query_hash = $4", "AND   query_hash IN (" + hashList + ")");
        sql = Swap(sql, "AND   ($5 = '' OR database_name = $5)", "");
        sql = Swap(sql, "LIMIT 1", "");
        return sql;
    }

    /// <summary>
    /// Pass 1 of the batched read (#11246): the detail aggregates of <see cref="Detail"/> without the text, and for each (database, hash) the
    /// newest in-window collection_time (the rows whose text pass 2 reads) and the newest collection_time at or after the window start with no
    /// upper bound (the rows whose handle pass 2 reads first). It reads numeric columns only, so no string column is decoded for the rows of the
    /// kept files. Columns 0 to 13 are the detail's (text NULL, null when the pair has no row inside the window), 14 the newest in-window time,
    /// 15 the newest time at or after the start, 16 whether the pair has a detail row.
    /// </summary>
    internal static string DetailAndHandleTimes(string hashList)
    {
        var detail = Detail(hashList);
        detail = Swap(detail, "WITH windowed AS", "windowed AS");
        detail = Swap(detail, "FROM " + TableView, "FROM base");
        detail = Swap(detail, "ORDER BY total_cpu_us DESC NULLS LAST", "");
        var withoutText = System.Text.RegularExpressions.Regex.Replace(detail, @"(delta_spills,)\s+query_text,", "$1");
        if (withoutText == detail)
            throw new InvalidOperationException("The shared bad actor detail text changed: its windowed text column is no longer where the two pass form drops it.");
        detail = Swap(withoutText, "MAX(CASE WHEN collection_time = newest_time THEN query_text END) AS query_text,", "CAST(NULL AS VARCHAR) AS query_text,");
        detail = Swap(detail, "AS max_dop_any_plan_last_seen", "AS max_dop_any_plan_last_seen,\n       MAX(collection_time) AS newest_time");
        var cut = detail.LastIndexOf("SELECT database_name, query_hash,", StringComparison.Ordinal);
        var windowed = detail[..cut].TrimEnd();
        var aggregate = detail[cut..];
        return $@"
WITH base AS MATERIALIZED
(
    SELECT server_id, database_name, query_hash, query_plan_hash, collection_time, creation_time, max_dop,
           delta_worker_time, delta_execution_count, delta_elapsed_time, delta_logical_reads, delta_spills
    FROM {TableView}
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   query_hash IN ({hashList})
),
{windowed},
detail AS
(
{aggregate}
),
newest AS
(
    SELECT database_name, query_hash, MAX(collection_time) AS newest_any
    FROM base
    GROUP BY database_name, query_hash
)
SELECT n.database_name, n.query_hash,
       d.query_text, d.exec_count, d.avg_cpu_ms, d.avg_elapsed_ms, d.avg_reads, d.total_cpu_us, d.total_reads, d.total_spills,
       d.max_dop, d.plan_count, d.max_dop_any_plan, d.max_dop_any_plan_last_seen,
       d.newest_time, n.newest_any,
       d.query_hash IS NOT NULL AS has_detail
FROM newest AS n
LEFT JOIN detail AS d
    ON  d.database_name IS NOT DISTINCT FROM n.database_name
    AND d.query_hash = n.query_hash";
    }

    /// <summary>
    /// Pass 2 of the batched read (#11246): the rows of the hashes at the given collection_times, with the text, the plan handle and its offsets.
    /// The times are the ones pass 1 found, so the scan's statistics prune the row groups that hold none of them and the strings are decoded for
    /// the newest rows alone. Parameter <c>$1</c> is the server. Columns: 0 database_name, 1 query_hash, 2 collection_time, 3 plan_handle,
    /// 4 statement_start_offset, 5 statement_end_offset, 6 query_text.
    /// </summary>
    internal static string TextAndHandlesAt(string hashList, IEnumerable<DateTime> times)
    {
        var distinct = times.Distinct().OrderBy(t => t).ToList();
        string Literal(DateTime t) => "TIMESTAMP '" + t.ToString("yyyy-MM-dd HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture) + "'";
        /* The range is what the scan prunes row groups on by their statistics, the list is what keeps the rows between the times out. */
        return $@"
SELECT database_name, query_hash, collection_time, plan_handle, statement_start_offset, statement_end_offset, query_text
FROM {TableView}
WHERE server_id = $1
AND   query_hash IN ({hashList})
AND   collection_time >= {Literal(distinct[0])}
AND   collection_time <= {Literal(distinct[^1])}
AND   collection_time IN ({string.Join(", ", distinct.Select(Literal))})";
    }

    /// <summary>Whether a row has a usable plan handle, the test of <c>HandleOk</c>.</summary>
    internal static bool HasHandle(string? planHandle) => !string.IsNullOrEmpty(planHandle);

    /// <summary>
    /// Orders two texts by code point, the order the shared detail read's text pick follows on both engines (#11735): DuckDB's <c>MAX</c> compares
    /// UTF-8 bytes and Darling's read collates <c>"C"</c>. <see cref="string.CompareOrdinal(string, string)"/> compares UTF-16 code units, which puts
    /// a supplementary character (a surrogate pair, U+D800 to U+DFFF units) before a character in U+E000 to U+FFFF, the reverse of code point order,
    /// so a code unit at or above U+D800 is moved to where its code point sorts before the units are compared.
    /// </summary>
    internal static int CompareCodePoints(string a, string b)
    {
        var length = Math.Min(a.Length, b.Length);
        for (var i = 0; i < length; i++)
        {
            if (a[i] == b[i]) continue;
            return Rank(a[i]).CompareTo(Rank(b[i]));
        }

        return a.Length.CompareTo(b.Length);

        static int Rank(char c) => c >= '\uE000' ? c - 0x800 : c >= '\uD800' ? c + 0x2000 : c;
    }

    /// <summary>The order of <see cref="HandleOrder"/> among the rows of one collection_time: the smaller handle, then the smaller start offset, a NULL last.</summary>
    internal static int CompareHandleRows(string handleA, int? startA, string handleB, int? startB)
    {
        var byHandle = string.CompareOrdinal(handleA, handleB);
        if (byHandle != 0) return byHandle;
        if (startA == startB) return 0;
        if (startA is null) return 1;
        if (startB is null) return -1;
        return startA.Value.CompareTo(startB.Value);
    }

    /// <summary>
    /// Each (database, hash)'s newest row with a plan handle, at or after the window start when <paramref name="windowed"/> and over the whole
    /// history otherwise, with no upper bound either way (a pass anchored in the past finds the handle the lookup always found). Columns: 0
    /// database_name, 1 query_hash, 2 plan_handle, 3 statement_start_offset, 4 statement_end_offset, 5 collection_time.
    /// </summary>
    internal static string Handles(string hashList, bool windowed) => $@"
SELECT database_name, query_hash, plan_handle, statement_start_offset, statement_end_offset, collection_time
FROM {TableView}
WHERE server_id = $1
AND   query_hash IN ({hashList})
AND   {HandleOk}
{(windowed ? "AND   collection_time >= $2" : string.Empty)}
QUALIFY ROW_NUMBER() OVER (PARTITION BY database_name, query_hash ORDER BY {HandleOrder}) = 1";
}

/// <summary>A (database, hash)'s newest plan handle row: the handle and the statement offsets of that one row (#9195), and when it was collected.</summary>
internal readonly record struct BatchHandle(string? Database, string Hash, string PlanHandle, int? StartOffset, int? EndOffset, DateTime CollectedAt);

/// <summary>What the batched reads of a pass returned: the detail rows (columns 0 to 13 of the shared text) and the newest handle row of each (database, hash).</summary>
internal sealed class BadActorBatchRows
{
    /// <summary>The hashes the batch read, so a finding whose hash is not among them reads for itself.</summary>
    internal HashSet<string> Requested { get; } = new(StringComparer.Ordinal);
    internal List<object?[]> Detail { get; } = [];
    internal List<BatchHandle> Handles { get; } = [];

    /// <summary>
    /// The row <c>DrillDownSql.BadActorDetail</c> returns for one hash and database: the finding's database when it names one, else the database
    /// with the most CPU on the hash, a NULL sum behind every known one. A tie takes the first, where the single read took either.
    /// </summary>
    internal object?[]? DetailFor(string hash, string databaseName)
    {
        object?[]? best = null;
        foreach (var row in Detail)
        {
            if (!string.Equals(row[1] as string, hash, StringComparison.Ordinal)) continue;
            if (databaseName.Length > 0 && !string.Equals(row[0] as string, databaseName, StringComparison.Ordinal)) continue;
            if (best is null || CpuRank(row) > CpuRank(best)) best = row;
        }

        return best;
    }

    private static double CpuRank(object?[] row) => row[7] is null or DBNull ? double.NegativeInfinity : Convert.ToDouble(row[7], System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>The newest handle row of the hash in the database the finding names, or in any database when it names none. Null when no row has a handle.</summary>
    internal BatchHandle? HandleFor(string hash, string databaseName)
    {
        BatchHandle? best = null;
        foreach (var handle in Handles)
        {
            if (!string.Equals(handle.Hash, hash, StringComparison.Ordinal)) continue;
            if (databaseName.Length > 0 && !string.Equals(handle.Database, databaseName, StringComparison.Ordinal)) continue;
            /* Equal times across databases (a finding that names none) take the database that sorts first, a NULL one before any name, so the
               pick does not depend on the order the rows came back in (#11246). */
            if (best is null || handle.CollectedAt > best.Value.CollectedAt
                || (handle.CollectedAt == best.Value.CollectedAt && string.CompareOrdinal(handle.Database, best.Value.Database) < 0))
                best = handle;
        }

        return best;
    }

    /// <summary>The 14 detail columns of a row of <see cref="BadActorBatchSql.Detail"/>, as the reader gave them.</summary>
    internal static object?[] DetailColumns(System.Data.Common.DbDataReader reader)
    {
        var row = new object?[14];
        for (var i = 0; i < 14; i++) row[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
        return row;
    }

    internal static BatchHandle ReadHandle(System.Data.Common.DbDataReader reader, int first) => new(
        reader.IsDBNull(first) ? null : reader.GetString(first),
        reader.GetString(first + 1),
        reader.GetString(first + 2),
        reader.IsDBNull(first + 3) || reader.IsDBNull(first + 4) ? null : Convert.ToInt32(reader.GetValue(first + 3)),
        reader.IsDBNull(first + 3) || reader.IsDBNull(first + 4) ? null : Convert.ToInt32(reader.GetValue(first + 4)),
        reader.GetDateTime(first + 5));
}
