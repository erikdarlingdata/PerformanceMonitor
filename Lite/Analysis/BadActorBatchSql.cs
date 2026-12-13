using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// The batched forms of the two per-bad-actor reads of the drill-down (#11246): the detail read of <see cref="DrillDownSql.BadActorDetail"/> and the
/// plan handle lookup. One statement answers every bad actor of a pass, so the window of the largest table is scanned once and not once per hash.
/// The detail text is derived from the shared text, so its aggregates stay the one both apps run. Parameters: <c>$1</c> server_id, <c>$2</c> the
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
    /// The detail rows and, from the same scan, each (database, hash)'s newest row that has a plan handle at or after the window start with no upper
    /// bound, as the handle lookup reads it. The rows at or after the start are read once (<c>MATERIALIZED</c>), and the shared detail text reads
    /// the ones inside the window from that. Columns 0 to 13 are the detail's (null when the pair has no row inside the window), 14 plan_handle,
    /// 15 statement_start_offset, 16 statement_end_offset, 17 the handle row's collection_time, 18 whether the pair has a detail row.
    /// </summary>
    internal static string DetailWithHandles(string hashList)
    {
        var detail = Detail(hashList);
        detail = Swap(detail, "WITH windowed AS", "windowed AS");
        detail = Swap(detail, "FROM " + TableView, "FROM base");
        detail = Swap(detail, "ORDER BY total_cpu_us DESC NULLS LAST", "");
        var cut = detail.LastIndexOf("SELECT database_name, query_hash,", StringComparison.Ordinal);
        var windowed = detail[..cut].TrimEnd();
        var aggregate = detail[cut..];
        return $@"
WITH base AS MATERIALIZED
(
    SELECT server_id, database_name, query_hash, query_plan_hash, collection_time, creation_time, max_dop,
           delta_worker_time, delta_execution_count, delta_elapsed_time, delta_logical_reads, delta_spills,
           query_text, plan_handle, statement_start_offset, statement_end_offset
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
handles AS
(
    SELECT database_name, query_hash, plan_handle, statement_start_offset, statement_end_offset, collection_time
    FROM base
    WHERE {HandleOk}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY database_name, query_hash ORDER BY {HandleOrder}) = 1
)
SELECT COALESCE(d.database_name, h.database_name) AS database_name, COALESCE(d.query_hash, h.query_hash) AS query_hash,
       d.query_text, d.exec_count, d.avg_cpu_ms, d.avg_elapsed_ms, d.avg_reads, d.total_cpu_us, d.total_reads, d.total_spills,
       d.max_dop, d.plan_count, d.max_dop_any_plan, d.max_dop_any_plan_last_seen,
       h.plan_handle, h.statement_start_offset, h.statement_end_offset, h.collection_time AS handle_time,
       d.query_hash IS NOT NULL AS has_detail
FROM detail AS d
FULL OUTER JOIN handles AS h
    ON  h.database_name IS NOT DISTINCT FROM d.database_name
    AND h.query_hash = d.query_hash";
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

    /// <summary>The 14 detail columns of a row of <see cref="BadActorBatchSql.DetailWithHandles"/> or <see cref="BadActorBatchSql.Detail"/>, as the reader gave them.</summary>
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
