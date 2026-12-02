/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V331 (#10222): <c>collect.query_store_compose_stamp_hours</c> gains <c>fleet_rows</c> and <c>fleet_rows_seq</c>, the number of fleet rollup
/// rows of the hour and the ledger state that number was counted at. The wide-read guard's fleet estimate
/// (<c>QueryStoreWideReadGuard.FleetServingSql</c>) used to count the fleet rows of every fleet-served hour with a lateral <c>COUNT(*)</c> through the
/// day-partitioned fleet parent, a run-time-pruned Append per hour. For an hour wholly inside the range it now reads the stored count.
///
/// <para><b>The guard.</b> <c>fleet_rows_seq</c> is <see cref="SeqSql"/> over the hour's ledger pairs when the count was written: the sum of
/// the pairs' <c>fleet_built_seq</c> (a pair that has none counts as -1) plus the number of pairs. The reader trusts the count only while
/// the same expression over the hour's pairs still equals it. Every pair's <c>late_seq</c> only grows and a pair is rebuilt only after it
/// grew, so a rebuild of the hour's fleet rows by any build, including one that has never heard of the columns, raises the sum or changes the
/// pair count, and the stored number stops matching without anything writing it.</para>
///
/// <para><b>A missing or stale count is never a wrong number.</b> A NULL <c>fleet_rows</c> (an hour built before the rung, a count whose write
/// failed, a count a writer cleared) and a <c>fleet_rows_seq</c> that no longer equals the live expression both make the reader count the hour
/// live, as before the rung. Every writer of fleet rows either writes the count in the same transaction or clears it: see
/// <see cref="QueryStoreComposeStamp"/> (the full build and the fleet-only build), <see cref="QueryStoreRollupPartitions"/> (a dropped day) and
/// the load test's teardown.</para>
///
/// <para><b>An older build ignores the columns.</b> Its writer names its own column list, so the count and the seq of an hour it rebuilds stay
/// as they were, and the guard above catches that hour by construction: the rollback list needs no line for this rung.</para>
/// </summary>
public static class QueryStoreComposeFleetRows
{
    /// <summary>
    /// The store schema version that adds the columns. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 331;

    /// <summary>
    /// The DDL of the rung: two nullable <c>bigint</c> columns with no default, so no row is rewritten and an hour built before the rung reads NULL
    /// (count it live). The table is plain (one row per hour), so <c>ADD COLUMN</c> holds its lock for an instant. Idempotent.
    /// </summary>
    public const string AddColumnsSql = """
ALTER TABLE collect.query_store_compose_stamp_hours
    ADD COLUMN IF NOT EXISTS fleet_rows bigint,
    ADD COLUMN IF NOT EXISTS fleet_rows_seq bigint;
""";

    /// <summary>The viewer's probe line for the rung: the column exists. Found by catalog, a column never dropped.</summary>
    public const string ProbeSentinelSql = "EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('collect.query_store_compose_stamp_hours') AND attname = 'fleet_rows_seq' AND NOT attisdropped)";

    /// <summary>
    /// The guard expression over one hour's ledger pairs (alias <c>b</c>, one group per hour): the sum of the pairs' <c>fleet_built_seq</c>, a pair
    /// with none counting as -1, plus the number of pairs. Written by <see cref="RecordSql"/> and recomputed by the reader.
    /// </summary>
    public const string SeqSql = "COALESCE(sum(COALESCE(b.fleet_built_seq, -1)), 0)::bigint + count(*)";

    /// <summary>
    /// Records the hour's fleet row count and its seq: $1 the hour, $2 the count of fleet rows the build inserted for the hour. Runs in the build's
    /// transaction after the ledger pairs of the build are written, inside a savepoint, so a failure leaves the NULL the hours upsert wrote and the
    /// hour is counted live. The count is the hour's whole fleet row count because the fleet hour is always deleted and rebuilt whole.
    /// </summary>
    public const string RecordSql = @"
UPDATE collect.query_store_compose_stamp_hours AS h
SET fleet_rows = $2,
    fleet_rows_seq = g.seq
FROM
(
    SELECT " + SeqSql + @" AS seq
    FROM collect.query_store_compose_stamp_built AS b
    WHERE b.hour = $1
) AS g
WHERE h.hour = $1;";

    /// <summary>
    /// Clears the count of every hour in <c>[$1, $2)</c> (a NULL $1 is unbounded below): the fleet rows of a day that is dropped are gone, and no
    /// ledger pair moves when a partition drops, so the guard cannot see it.
    /// </summary>
    public const string ClearRangeSql = @"
UPDATE collect.query_store_compose_stamp_hours
SET fleet_rows = NULL,
    fleet_rows_seq = NULL
WHERE ($1::timestamp IS NULL OR hour >= $1)
  AND hour < $2
  AND (fleet_rows IS NOT NULL OR fleet_rows_seq IS NOT NULL);";
}
