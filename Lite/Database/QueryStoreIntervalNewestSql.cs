/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// The one definition of "the newest row of a Query Store interval" and the bounds that make a reduced read exact (#9994 part 2). The
/// hot table <c>qs_interval_newest</c> (kept by <c>QueryStoreIntervalNewest</c>) and the archive's derived files both build their rows
/// from <see cref="AggregateSql"/>, and the PLAN_REGRESSION cost statement takes its struct from <see cref="NewestIntervalRowSql"/>,
/// so the three can never disagree on which row wins.
///
/// <para><b>The key is seven columns.</b> <c>server_id</c> plus the six the cost statement's dedup groups by. The statement pins
/// <c>server_id</c> and <c>execution_type_desc = 'Regular'</c> in its WHERE, so they are not in its GROUP BY, but a file holds every
/// server, so the derived rows key on <c>server_id</c>, and carry <c>execution_type_desc</c> as a constant column so the statement's
/// WHERE applies to them unchanged. <c>replica_role</c>, <c>runtime_stats_interval_id</c> and <c>first_execution_time</c> are nullable:
/// GROUP BY treats NULLs as equal, and a join on the key uses IS NOT DISTINCT FROM.</para>
///
/// <para><b>Struct max, never ROW_NUMBER over the key</b> (#9195). The newest row is the largest (collection_time, execution_count,
/// collection_id), which is the old ORDER BY collection_time DESC, execution_count DESC, collection_id DESC. A NULL execution_count sorted
/// last there, so it is -1 here.</para>
///
/// <para><b>Bounds.</b> Each newest row carries <c>first_ct</c> (the key's earliest collection_time), <c>min_let</c> (its earliest
/// last_execution_time, NULL when any row's is NULL) and <c>max_let</c> (its latest). For a window (S, E) a reader knows a key's newest row
/// is exact when every row passes (<c>min_let &gt;= S AND collection_time &lt;= E</c>), or that no row passes (<c>max_let &lt; S OR first_ct &gt; E</c>);
/// any other key straddles the window and its raw rows are read as well. <c>query_plan_hash</c> is constant within a key: the hash belongs to
/// the plan_id, and a Query Store clear resets the interval ids, so the multi-plan gate sees the same hashes from the newest row as from every row.
/// <c>query_hash</c> (v90, #10262) is constant within a key for the same reason: it belongs to the query_id of one generation, and the cost
/// statement keys its compare by it, so the two statements a renumbered query_id holds are never compared as two plans of one.</para>
/// </summary>
internal static class QueryStoreIntervalNewestSql
{
    /// <summary>The newest-row table.</summary>
    internal const string NewestTable = "qs_interval_newest";

    /// <summary>The rows committed since the last refresh, drained into <see cref="NewestTable"/>.</summary>
    internal const string PendingTable = "qs_interval_pending";

    /// <summary>One row: <c>ready</c> says <see cref="NewestTable"/> plus <see cref="PendingTable"/> hold the newest row of every hot key. A missing row means not ready.</summary>
    internal const string StateTable = "qs_interval_state";

    /// <summary>The seven key columns, in the order the statement groups by them.</summary>
    internal static readonly IReadOnlyList<string> KeyColumns =
    [
        "server_id", "database_name", "query_id", "plan_id", "replica_role", "runtime_stats_interval_id", "first_execution_time",
    ];

    /// <summary>The winner row's columns, <c>collection_time</c> first because it leads the struct.</summary>
    internal static readonly IReadOnlyList<string> PayloadColumns =
    [
        "collection_time", "execution_count", "collection_id", "query_plan_hash", "avg_cpu_time_us", "avg_duration_us", "avg_rowcount",
        "last_execution_time", "is_forced_plan", "force_failure_count", "query_hash",
    ];

    /// <summary>The bounds over the key's rows, carried by the newest table and the derived files, not by the pending table.</summary>
    internal static readonly IReadOnlyList<string> BoundColumns = ["first_ct", "min_let", "max_let"];

    /// <summary>
    /// The struct the cost statement's <c>max(...)</c> takes, braces included: the first three fields order it, the rest ride along as the
    /// winner row's own values.
    /// </summary>
    internal const string NewestIntervalRowSql = @"{
                'collection_time': collection_time,
                'execution_rank': COALESCE(execution_count, -1),
                'collection_id': collection_id,
                'query_plan_hash': query_plan_hash,
                'execution_count': execution_count,
                'avg_cpu_time_us': avg_cpu_time_us,
                'avg_duration_us': avg_duration_us,
                'avg_rowcount': avg_rowcount,
                'last_execution_time': last_execution_time,
                'is_forced_plan': is_forced_plan,
                'force_failure_count': force_failure_count,
                'query_hash': query_hash
            }";

    /// <summary>
    /// One row per key of <paramref name="source"/>'s Regular rows: the key, <c>execution_type_desc</c> as the constant 'Regular', the
    /// newest row's payload, and the bounds. <paramref name="source"/> is a table, a view or a <c>read_parquet(...)</c> call that has the
    /// key and payload columns. The result's column names are the newest table's, so an INSERT BY NAME takes it as it is.
    /// <paramref name="allTypes"/> (the derived files, #11245) keeps the newest row of every execution type instead: the type is part of
    /// the key, <c>execution_type_desc</c> is each row's own, and the bounds are over that type's rows. The Regular rows of the result are
    /// the Regular-only result's rows, column for column, because a type's rows never enter another type's aggregate. The hot table keeps
    /// the Regular-only form: the cost read is its only reader.
    /// </summary>
    internal static string AggregateSql(string source, bool allTypes = false)
    {
        var keys = string.Join(", ", KeyColumns);
        var groupKeys = allTypes ? keys + ", execution_type_desc" : keys;
        return string.Concat(
            "SELECT ", keys, ",\n",
            allTypes ? "    execution_type_desc,\n" : "    'Regular' AS execution_type_desc,\n",
            "    w.collection_time AS collection_time,\n",
            "    w.execution_count AS execution_count,\n",
            "    w.collection_id AS collection_id,\n",
            "    w.query_plan_hash AS query_plan_hash,\n",
            "    w.avg_cpu_time_us AS avg_cpu_time_us,\n",
            "    w.avg_duration_us AS avg_duration_us,\n",
            "    w.avg_rowcount AS avg_rowcount,\n",
            "    w.last_execution_time AS last_execution_time,\n",
            "    w.is_forced_plan AS is_forced_plan,\n",
            "    w.force_failure_count AS force_failure_count,\n",
            "    w.query_hash AS query_hash,\n",
            "    first_ct, min_let, max_let\n",
            "FROM\n(\n    SELECT ", groupKeys, ",\n",
            "        max(", NewestIntervalRowSql, ") AS w,\n",
            "        min(collection_time) AS first_ct,\n",
            "        CASE WHEN count(last_execution_time) < count(*) THEN NULL ELSE min(last_execution_time) END AS min_let,\n",
            "        max(last_execution_time) AS max_let\n",
            "    FROM ", source, "\n",
            allTypes ? "" : "    WHERE execution_type_desc = 'Regular'\n",
            "    GROUP BY ", groupKeys, "\n)");
    }
}
