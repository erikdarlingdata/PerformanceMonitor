/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Hourly row-count ledger of <c>collect.query_stats</c> (#4605, V164): <see cref="IntervalRollupCountGuard"/> compares it with the
/// hourly rollup before a long read uses the rollup. It counts rows with <c>sample_interval_seconds IS DISTINCT FROM 0</c>, as the
/// rollup does, in the COPY's own transaction. <c>bucket</c> is naive UTC (<c>date_trunc</c> works without TimescaleDB).
/// <para>A window starting before the state table's <c>counted_since</c> must stay on raw. No backfill with
/// <see cref="RecountSql"/> exists yet.</para>
/// <para>Plain tables in <c>collect</c>, so the blanket SELECT and default privileges cover them.</para>
/// </summary>
public static class QueryStatsHourLedger
{
    /// <summary>The ledger table: one row per (hour, server) with the count of non-restart <c>collect.query_stats</c> rows written into that hour.</summary>
    public const string LedgerTable = "collect.query_stats_hour_ledger";

    /// <summary>The one-row state table: <c>counted_since</c> is the first whole hour from which every row is in the ledger.</summary>
    public const string StateTable = "collect.query_stats_hour_ledger_state";

    /// <summary>
    /// The store schema version of the rung that creates both tables (V164). A store below it has neither table, so a reader checks
    /// the store's schema version against this before it names them (#4605). <c>QueryStatsHourLedgerTests</c> pins it to the version
    /// the rung is registered under.
    /// </summary>
    public const int RungVersion = 164;

    /// <summary>
    /// Both tables and the state row, as the V164 rung runs them. Idempotent: the tables are guarded and the state row is inserted once
    /// (<c>ON CONFLICT DO NOTHING</c>), so a re-run keeps the original <c>counted_since</c>. The rung embeds this text, so editing it
    /// edits a shipped rung: add a new rung instead. <c>QueryStatsHourLedgerTests</c> pins the shape.
    /// </summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS collect.query_stats_hour_ledger
(
    server_id integer NOT NULL,
    server_name text NOT NULL,
    bucket timestamp NOT NULL,
    n bigint NOT NULL,
    CONSTRAINT pk_query_stats_hour_ledger PRIMARY KEY (bucket, server_id, server_name)
);

CREATE TABLE IF NOT EXISTS collect.query_stats_hour_ledger_state
(
    id integer NOT NULL,
    counted_since timestamp NOT NULL,
    CONSTRAINT pk_query_stats_hour_ledger_state PRIMARY KEY (id),
    CONSTRAINT ck_query_stats_hour_ledger_state_single_row CHECK (id = 1)
);

INSERT INTO collect.query_stats_hour_ledger_state (id, counted_since)
VALUES (1, date_trunc('hour', now() AT TIME ZONE 'UTC') + interval '1 hour')
ON CONFLICT (id) DO NOTHING;";

    /// <summary>
    /// Adds one batch's count to its hour: <c>$1</c> server id, <c>$2</c> storage name (as the COPY writes it), <c>$3</c> the batch's
    /// <c>collection_time</c> (naive UTC), <c>$4</c> its rows with a non-zero or NULL interval. A count of 0 or less writes nothing.
    /// Run it on the COPY's transaction after the COPY, so ledger and raw rows commit together or not at all.
    /// </summary>
    public static readonly string UpsertSql = HourLedgerStatements.Upsert(LedgerTable);

    /// <summary>
    /// Sets the ledger to raw for the whole hours covering <c>$1</c> to <c>$2</c> (exclusive, naive UTC): counts replace, and ledger rows
    /// with no raw rows are deleted. Returns rows written and deleted, and leaves the state row alone. Run it over closed hours: a
    /// batch that commits meanwhile can be overwritten, which leaves the ledger low and fails the guard safe.
    /// <para>A backfill runs this before it moves <c>counted_since</c> back.</para>
    /// </summary>
    public static readonly string RecountSql = HourLedgerStatements.Recount(LedgerTable, "collect.query_stats");

    /// <summary>
    /// Retention prune (#4605): deletes ledger buckets below <c>$1</c> (naive UTC, truncated to its hour). The caller passes the
    /// hourly rollup's horizon (<see cref="TimescaleSupport.HourlyRetentionSpan"/>), NOT raw's: a ledger pruned at raw's shorter
    /// horizon would fail every window the rollup still covers.
    /// </summary>
    public static readonly string PruneSql = HourLedgerStatements.Prune(LedgerTable);
}
