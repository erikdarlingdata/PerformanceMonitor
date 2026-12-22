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
/// The one definition of the newest row of a Query Store interval and the bounds that make a reduced read exact (#9994).
/// <c>qs_interval_newest</c> and the archive's derived files build from <see cref="AggregateSql"/>, and PLAN_REGRESSION's
/// struct from <see cref="NewestIntervalRowSql"/>, so all agree which row wins.
///
/// <para><b>Key:</b> <c>server_id</c> plus the cost dedup's six. Derived rows carry <c>execution_type_desc</c> as a constant
/// so the statement's WHERE applies. <c>replica_role</c>, <c>runtime_stats_interval_id</c> and <c>first_execution_time</c>
/// are nullable, so a join on the key uses IS NOT DISTINCT FROM.</para>
///
/// <para><b>Struct max, never ROW_NUMBER over the key</b> (#9195): largest (collection_time, execution_count,
/// collection_id), a NULL execution_count counting as -1.</para>
///
/// <para><b>Bounds.</b> Each row carries <c>first_ct</c>, <c>min_let</c> (NULL if any row's is) and <c>max_let</c>. For a
/// window (S, E) it is exact when every row passes (<c>min_let &gt;= S AND collection_time &lt;= E</c>) or none does
/// (<c>max_let &lt; S OR first_ct &gt; E</c>). Otherwise the key's raw rows are read too. <c>query_plan_hash</c> and
/// <c>query_hash</c> (#10262) are constant within a key, so a renumbered query_id is never compared as two plans of one.</para>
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
    /// One row per key of <paramref name="source"/>'s Regular rows (table, view or <c>read_parquet(...)</c>) with the newest
    /// payload and bounds, named like the newest table so INSERT BY NAME takes it.
    /// <paramref name="allTypes"/> (derived files, #11245) keeps each execution type's newest row instead, type in the key.
    /// Its Regular rows match the Regular-only result. The hot table stays Regular-only: only the cost read uses it.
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
