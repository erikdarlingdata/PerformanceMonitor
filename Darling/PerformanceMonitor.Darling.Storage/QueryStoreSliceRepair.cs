/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The stored-row half of #1907 (#1912): collapses the rows the collector wrote before #1907 as two separate rows, Query Store's
/// FLUSHED slice and its still-IN-MEMORY slice of one <c>runtime_stats_interval_id</c>. They are ADDITIVE, and the read-side dedup
/// keeps one row per key, so it reports a fraction of the interval's work.
///
/// <para>The pre-fix signature is exact, so a re-run is safe: two or more rows sharing the ENTIRE read-side dedup key AND
/// <c>collection_time</c> can only be split slices, because since #1907 the collector emits at most one slice per interval per
/// cycle. A second run finds nothing.</para>
///
/// <para><b>Copies are not slices (#9352).</b> The store has no unique index on the key and the backfill writes it with a binary
/// COPY, so a row can be stored twice, equal in every column but <c>collection_id</c>. Rows equal in the key and every measurement
/// (<see cref="IsMeasurement"/>) are reduced to one row before any sum, so copies are dropped, not summed. Lite's collapse follows
/// the same rule.</para>
///
/// <para>Column handling is derived from <see cref="CollectorDefinitionBase{TRow}.PayloadColumns"/> with the same classification as
/// <c>QueryStoreCollector.BuildPayloadBody</c>: <c>execution_count</c> sums, <c>avg_</c> takes the count-weighted mean, <c>min_</c>
/// and <c>max_</c> take the extreme. A new collector column is classified by its prefix (pinned by #1907's test).</para>
/// </summary>
public static class QueryStoreSliceRepair
{
    /// <summary>The store table the repair operates on.</summary>
    public const string Table = "query_store_stats";

    /// <summary>
    /// The dedup key, identical to the read side's <c>PARTITION BY</c> plus the two columns every store row carries.
    /// <c>collection_time</c> makes it "the same interval in ONE cycle" (the pre-fix signature), and
    /// <c>server_id</c>/<c>server_name</c> scope it to one monitored server.
    /// </summary>
    public static readonly string[] KeyColumns =
    [
        "server_id",
        "server_name",
        "collection_time",
        "database_name",
        "query_id",
        "plan_id",
        "runtime_stats_interval_id",
        "first_execution_time",
        "execution_type_desc",
        "replica_role",
    ];

    /// <summary>
    /// The interval's span END, so it takes MAX. It is the one column whose handling does not follow from its prefix.
    /// </summary>
    private const string LastExecutionTime = "last_execution_time";

    private const string ExecutionCount = "execution_count";

    /// <summary>
    /// How each payload column combines, in the store's physical column order.
    /// </summary>
    private static IEnumerable<(string Name, string Expression)> CombinedColumns()
    {
        /* collection_id is the store's own prefix id, not payload: one of the collapsed rows' ids survives,
           which is what a single collected row would have carried anyway. It identifies a collection, and the
           collapsed row belongs to exactly the collection its slices came from. */
        yield return ("collection_id", "min(s.collection_id)");

        foreach (var column in QueryStoreCollector.Instance.PayloadColumns)
        {
            var name = column.Name;

            if (KeyColumns.Contains(name, StringComparer.Ordinal))
            {
                continue;
            }

            yield return (name, CombineExpression(name, column.Type));
        }
    }

    /// <summary>
    /// Whether a column is a MEASUREMENT that has to be recombined when two slices merge, as opposed to an ATTRIBUTE every slice
    /// carries identically. The same rules as <see cref="CombineExpression"/> and Lite's collapse, so both products agree on which
    /// rows are copies (#9352).
    /// </summary>
    internal static bool IsMeasurement(string column)
    {
        ArgumentNullException.ThrowIfNull(column);

        return string.Equals(column, ExecutionCount, StringComparison.Ordinal)
            || string.Equals(column, LastExecutionTime, StringComparison.Ordinal)
            || column.StartsWith("avg_", StringComparison.Ordinal)
            || column.StartsWith("min_", StringComparison.Ordinal)
            || column.StartsWith("max_", StringComparison.Ordinal);
    }

    /// <summary>
    /// The inner projection of the collapse: one row per DISTINCT slice of each key group (#9352). Copies reduce to one row carrying
    /// the lowest <c>collection_id</c> and the copy count (<c>pm_copies</c>). Attributes go through <see cref="CombineExpression"/>
    /// and stay out of the grouping so the wide text columns are never compared.
    /// </summary>
    private static IEnumerable<(string Name, string Expression)> DistinctSliceProjection()
    {
        foreach (var key in KeyColumns)
        {
            yield return (key, "s." + key);
        }

        yield return ("collection_id", "min(s.collection_id)");

        foreach (var column in QueryStoreCollector.Instance.PayloadColumns)
        {
            var name = column.Name;

            if (KeyColumns.Contains(name, StringComparer.Ordinal)
                || string.Equals(name, "collection_id", StringComparison.Ordinal))
            {
                continue;
            }

            yield return (name, IsMeasurement(name) ? "s." + name : CombineExpression(name, column.Type));
        }
    }

    /// <summary>The columns two rows must agree on to be copies of one row: the key and every measurement.</summary>
    private static IEnumerable<string> DistinctSliceColumns() =>
        KeyColumns.Concat(QueryStoreCollector.Instance.PayloadColumns
            .Select(c => c.Name)
            .Where(n => !KeyColumns.Contains(n, StringComparer.Ordinal) && IsMeasurement(n)));

    /// <summary>
    /// The aggregate for one column. Public so the test that pins the classification can assert on the same
    /// function the SQL is built from rather than on a copy of its rules.
    /// </summary>
    public static string CombineExpression(string column, CollectorColumnType type)
    {
        ArgumentNullException.ThrowIfNull(column);

        if (string.Equals(column, ExecutionCount, StringComparison.Ordinal))
        {
            return $"sum(s.{ExecutionCount})";
        }

        if (string.Equals(column, LastExecutionTime, StringComparison.Ordinal))
        {
            return $"max(s.{LastExecutionTime})";
        }

        /* The count-WEIGHTED mean. Query Store stores an average and a count but never a total, so
           avg * count recovers each slice's total and the quotient of the sums is the interval's true
           average — the identical expression QueryStoreCollector.WeightedAverage emits at collection.
           NULLIF guards the divide-by-zero rather than failing a whole repair over a zero-execution row. */
        if (column.StartsWith("avg_", StringComparison.Ordinal))
        {
            return $"(sum(s.{column}::double precision * s.{ExecutionCount}) / NULLIF(sum(s.{ExecutionCount}), 0))::bigint";
        }

        if (column.StartsWith("min_", StringComparison.Ordinal))
        {
            return $"min(s.{column})";
        }

        if (column.StartsWith("max_", StringComparison.Ordinal))
        {
            return $"max(s.{column})";
        }

        /* PostgreSQL has no min()/max() over boolean — unlike DuckDB, which is why the Darling viewer already
           folds is_forced_plan through bool_or(). Classified by the collector's DECLARED TYPE rather than by
           the column's name, so a future boolean cannot land in the min() branch and fail the repair at
           runtime the way this one did the first time it ran. */
        if (type == CollectorColumnType.Boolean)
        {
            return $"bool_or(s.{column})";
        }

        /* Everything else is an attribute of the interval rather than a measurement of it — the query text,
           the plan hash, the failure reason. Every slice of one interval carries the same value, so any of
           them is the value; min() is chosen over an arbitrary pick only because it is deterministic. */
        return $"min(s.{column})";
    }

    /// <summary>
    /// Counts the pre-fix groups and the collection-time range they span, without changing anything: the dry-run report and the
    /// input to the refresh clamp. The range comes from the rows that will be collapsed, so it cannot reach below raw's own extent,
    /// where the refresh would destroy materialized history.
    /// </summary>
    public static string SurveySql =>
        $"""
        SELECT
            count(*) AS split_groups,
            coalesce(sum(rows_in_group), 0) AS split_rows,
            min(collection_time) AS oldest,
            max(collection_time) AS newest
        FROM
        (
            SELECT
                collection_time,
                count(*) AS rows_in_group
            FROM collect.{Table}
            GROUP BY {string.Join(", ", KeyColumns)}
            HAVING count(*) > 1
        ) AS g
        """;

    /// <summary>
    /// The collapse as the three statements that must run in order.
    ///
    /// <para>They are issued separately because Npgsql cannot send a multi-statement command with positional parameters (42601,
    /// and on a failure-isolated path it has died silently). They share one transaction, and the temp table is <c>ON COMMIT DROP</c>.</para>
    /// </summary>
    public static CollapseStatements BuildCollapseStatements()
    {
        var sql = BuildCollapseSql();
        var stage = sql.IndexOf("DELETE FROM", StringComparison.Ordinal);
        var insert = sql.IndexOf("INSERT INTO", StringComparison.Ordinal);

        return new CollapseStatements(
            sql[..stage].TrimEnd().TrimEnd(';'),
            sql[stage..insert].TrimEnd().TrimEnd(';'),
            sql[insert..].TrimEnd().TrimEnd(';'));
    }

    /// <summary>The staging, delete and insert steps, in the order they must run.</summary>
    public sealed record CollapseStatements(string Stage, string Delete, string Insert);

    /// <summary>
    /// The collapse for one collection-time slice, as one script.
    ///
    /// <para>It is staged through a temp table because the DELETE matches on a key with NULLABLE columns
    /// (<c>runtime_stats_interval_id</c> before #1841 tier 2, <c>replica_role</c> before 2022), and <c>IN</c>/<c>=</c> against NULL
    /// yields NULL. Every key comparison is <c>IS NOT DISTINCT FROM</c>, so legacy rows are collapsed, not skipped.</para>
    ///
    /// <para>The wide payload columns ride through the aggregate on purpose (#2876). Lite's equivalent ran out of memory on
    /// <c>query_plan_text</c> at 31,426 split intervals, but PostgreSQL 18 spilled instead (125 MB of temp files for 3,033 MB of plan
    /// text, TOAST keeps the values out of the sort). The full projection is what makes the planner choose <c>GroupAggregate</c>, so
    /// narrowing it would move toward the risk.</para>
    ///
    /// <para>The shipped <see cref="SurveySql"/> over the whole production hypertable returns zero split groups, so the bounded
    /// slicing plus <see cref="SliceStatementTimeoutSeconds"/> is the permanent answer.</para>
    /// </summary>
    public static string BuildCollapseSql()
    {
        var projections = new List<string>();
        projections.AddRange(KeyColumns.Select(k => "s." + k));
        projections.AddRange(CombinedColumns().Select(c => $"{c.Expression} AS {c.Name}"));

        var select = string.Join(",\n            ", projections);

        var joinPredicate = string.Join(
            "\n            AND ",
            KeyColumns.Select(k => $"t.{k} IS NOT DISTINCT FROM r.{k}"));

        /* The insert column list must be the STORE's physical order, which is the prefix columns then the
           payload. Named explicitly rather than relying on SELECT * so a column added to the middle of the
           payload cannot shift values into the wrong column. */
        var insertColumns = new List<string> { "collection_id" };
        insertColumns.AddRange(["collection_time", "server_id", "server_name"]);
        insertColumns.AddRange(QueryStoreCollector.Instance.PayloadColumns
            .Select(c => c.Name)
            .Where(n => !string.Equals(n, "collection_id", StringComparison.Ordinal)));

        var insertList = string.Join(", ", insertColumns);
        var selectBack = string.Join(", ", insertColumns.Select(c => "r." + c));

        var sliceProjection = string.Join(",\n                ", DistinctSliceProjection().Select(c => $"{c.Expression} AS {c.Name}"));
        var sliceGroup = string.Join(", ", DistinctSliceColumns().Select(c => "s." + c));

        /* #9352: the aggregate sums DISTINCT slices. Exact copies of a row reduce to one in the inner query, and
           sum(pm_copies) is still the group's row count, which is what decides whether the group has anything to
           remove: a group of pure copies is rewritten to its one row, so the extra copies are dropped. */
        return $"""
        CREATE TEMP TABLE qs_slice_repair ON COMMIT DROP AS
        SELECT
            {select}
        FROM
        (
            SELECT
                {sliceProjection},
                count(*) AS pm_copies
            FROM collect.{Table} AS s
            WHERE s.collection_time >= $1
            AND   s.collection_time <  $2
            GROUP BY {sliceGroup}
        ) AS s
        GROUP BY {string.Join(", ", KeyColumns.Select(k => "s." + k))}
        HAVING sum(s.pm_copies) > 1;

        DELETE FROM collect.{Table} AS t
        USING qs_slice_repair AS r
        WHERE {joinPredicate};

        INSERT INTO collect.{Table} ({insertList})
        SELECT {selectBack} FROM qs_slice_repair AS r;
        """;
    }

    /// <summary>
    /// Per-statement timeout for the repair's heavy statements (#2105). Npgsql's default 30s killed the STAGE aggregation on a store
    /// fresh off a large catch-up, because a day slice's GROUP BY spools every row including the query-text payloads, and the verb
    /// runs beside the live service. The failure reads as "Exception while reading from stream" after 0 rows. The slice transaction
    /// holds chunk locks, so no timeout is wrong here.
    /// </summary>
    public const int SliceStatementTimeoutSeconds = 900;

    /// <summary>
    /// Runs the collapse over one half-open collection-time slice and returns how many rows it removed.
    ///
    /// <para>One transaction per slice: the DELETE and the INSERT must not be separable, or an abort between them destroys the
    /// interval. Slicing keeps the chunk locks short for a compression job.</para>
    ///
    /// <para>The removed count is <c>deleted - reinserted</c> from the statements' affected-row counts. Two window-wide
    /// <c>COUNT(*)</c> scans cost about 12 s per day-wide scan on the stores this verb exists for.</para>
    /// </summary>
    public static async Task<long> CollapseSliceAsync(
        NpgsqlConnection connection, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        /* #2105 field failure round two: the repair's DELETE touches COMPRESSED chunks (a store old
           enough to need this repair has had its compression policy running the whole time), and
           TimescaleDB caps decompression at 100k tuples per DML transaction by default — the field
           run died at `53400: tuple decompression limit exceeded` four minutes in. Lift it for this
           transaction only (SET LOCAL dies with the transaction), the same rail-lift the retention
           purge's fallback DELETE already does — deliberate bulk decompression is this verb's job.
           On a store without the extension the qualified name is a placeholder GUC, safe everywhere. */
        await using (var lift = new NpgsqlCommand(
            "SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0", connection, transaction) { CommandTimeout = SliceStatementTimeoutSeconds })
        {
            await lift.ExecuteNonQueryAsync(cancellationToken);
        }

        var statements = BuildCollapseStatements();

        await using (var stage = new NpgsqlCommand(statements.Stage, connection, transaction) { CommandTimeout = SliceStatementTimeoutSeconds })
        {
            stage.Parameters.AddWithValue(fromUtc);
            stage.Parameters.AddWithValue(toUtc);
            await stage.ExecuteNonQueryAsync(cancellationToken);
        }

        long deleted;
        await using (var delete = new NpgsqlCommand(statements.Delete, connection, transaction) { CommandTimeout = SliceStatementTimeoutSeconds })
        {
            deleted = await delete.ExecuteNonQueryAsync(cancellationToken);
        }

        long reinserted;
        await using (var insert = new NpgsqlCommand(statements.Insert, connection, transaction) { CommandTimeout = SliceStatementTimeoutSeconds })
        {
            reinserted = await insert.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return deleted - reinserted;
    }

    /// <summary>The survey result: what a dry run reports and what a real run plans from.</summary>
    public sealed record Survey(long SplitGroups, long SplitRows, DateTime? OldestUtc, DateTime? NewestUtc)
    {
        /// <summary>Rows the collapse would remove — one per extra slice, so groups subtracted from rows.</summary>
        public long RowsRemoved => SplitRows - SplitGroups;

        public bool HasWork => SplitGroups > 0;
    }

    public static async Task<Survey> SurveyAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        /* Same #2105 timeout treatment: the survey aggregates the whole table's key columns, and a
           dry run must not die on the store size the repair exists to handle. */
        await using var command = new NpgsqlCommand(SurveySql, connection) { CommandTimeout = SliceStatementTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            return new Survey(0, 0, null, null);
        }

        return new Survey(
            reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
            reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
            reader.IsDBNull(2) ? null : reader.GetDateTime(2),
            reader.IsDBNull(3) ? null : reader.GetDateTime(3));
    }
}
