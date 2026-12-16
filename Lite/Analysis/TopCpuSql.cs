using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Lite's two statements for the <c>top_cpu_queries</c> drill-down (#11246). Darling runs <c>PgDrillDownCollector.TopCpuQueriesSql</c>
/// (#11897: one statement that ranks on CPU alone and reads every other figure and the text for the five groups), and both apps print the same rows and the same text: the greatest
/// <c>query_text</c> at the group's newest <c>collection_time</c>. Lite reads the figures first and the text of the five second,
/// the shape <see cref="BadActorBatchSql"/> uses. The figures read touches numeric columns only, so no <c>query_text</c> is decoded for the rows of
/// the window, and the text read decodes it for the rows at the five groups' newest times alone.
/// </summary>
internal static class TopCpuSql
{
    /// <summary>
    /// Pass 1: the five (database, query_hash) groups that spent the most CPU in the window, with no text and no window function.
    /// <c>$1</c> server_id, <c>$2</c> and <c>$3</c> the window. The newest row of a group (#3648) is the largest struct of
    /// (collection_time, creation_time, delta_worker_time): DuckDB compares a NULL field as the greatest, so the <c>creation_time IS NOT NULL</c>
    /// field before the compile time puts a NULL one last, as Darling's <c>creation_time DESC NULLS LAST</c> does. The newest row's
    /// <c>max_dop</c> may be NULL and then stays NULL. The cross-plan maximum and when it was last seen come from one struct over the rows
    /// that have a <c>max_dop</c>. Ordinals: 0 database_name, 1 query_hash, 2 total_cpu_us, 3 exec_count, 4 max_dop, 5 spills, 6 plan_count,
    /// 7 max_dop_any_plan, 8 max_dop_any_plan_last_seen, 9 newest collection_time.
    /// </summary>
    internal const string Figures = @"
WITH top_queries AS
(
    SELECT database_name, query_hash,
           SUM(delta_worker_time)::BIGINT AS total_cpu_us,
           SUM(delta_execution_count)::BIGINT AS exec_count,
           SUM(delta_spills)::BIGINT AS spills,
           COUNT(DISTINCT query_plan_hash) AS plan_count,
           max(
           {
               'collection_time': collection_time,
               'has_creation_time': creation_time IS NOT NULL,
               'creation_time': creation_time,
               'worker_time': delta_worker_time,
               'max_dop': max_dop
           }) AS newest,
           max(
           {
               'max_dop': max_dop,
               'collection_time': collection_time
           }) FILTER (WHERE max_dop IS NOT NULL) AS widest
    FROM v_query_stats
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
    AND   delta_worker_time > 0
    GROUP BY database_name, query_hash
    ORDER BY total_cpu_us DESC
    LIMIT 5
)
SELECT database_name, query_hash,
       total_cpu_us,
       exec_count,
       newest.max_dop,
       spills,
       plan_count,
       widest.max_dop,
       widest.collection_time,
       newest.collection_time
FROM top_queries
ORDER BY total_cpu_us DESC";

    /// <summary>
    /// Pass 2: the text of the rows at the given collection_times, with the same server and CPU filter as pass 1. <c>$1</c> is the server.
    /// The range is what the scan prunes row groups on by their statistics, the list keeps the rows between the times out, and the hash list
    /// keeps the other statements of those collections out. A NULL hash is a group of its own, so it is tested apart from the list.
    /// Columns: 0 database_name, 1 query_hash, 2 collection_time, 3 query_text.
    /// </summary>
    internal static string TextAt(IEnumerable<string?> hashes, IEnumerable<DateTime> times)
    {
        var distinct = times.Distinct().OrderBy(t => t).ToList();
        var named = hashes.Where(h => h is not null).Select(h => h!).Distinct(StringComparer.Ordinal).ToList();
        var hashTest = new List<string>();
        if (named.Count > 0) hashTest.Add("query_hash IN (" + BadActorBatchSql.HashList(named) + ")");
        if (hashes.Any(h => h is null)) hashTest.Add("query_hash IS NULL");
        string Literal(DateTime t) => "TIMESTAMP '" + t.ToString("yyyy-MM-dd HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture) + "'";
        return $@"
SELECT database_name, query_hash, collection_time, query_text
FROM v_query_stats
WHERE server_id = $1
AND   delta_worker_time > 0
AND   ({string.Join(" OR ", hashTest)})
AND   collection_time >= {Literal(distinct[0])}
AND   collection_time <= {Literal(distinct[^1])}
AND   collection_time IN ({string.Join(", ", distinct.Select(Literal))})";
    }
}
