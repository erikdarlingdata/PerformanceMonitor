/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The hourly row-count ledger of <c>collect.procedure_stats</c> (#9357), the twin of <see cref="QueryStatsHourLedger"/>
/// (#4605). The hourly-plus-raw-edges read of a procedure cell takes its middle hours from
/// <c>collect.procedure_stats_interval_hourly</c> only when that rollup holds every raw row those hours have.
/// <see cref="IntervalRollupCountGuard"/> proves it per (server, hour) by comparing this ledger with the rollup's
/// <c>sum(sample_count)</c> instead of counting raw. The collector adds each batch's count in the same transaction as its COPY
/// (<see cref="QueryStatsHourLedgerWriter.AddProcedureStatsBatchAsync"/>).
///
/// <para>Counted: the population the rollup counts (<see cref="TimescaleSupport.CreateProcedureStatsIntervalHourlySql"/>),
/// rows whose <c>sample_interval_seconds</c> is not 0 (a NULL interval is counted, as in the rollup's
/// <c>WHERE sample_interval_seconds IS DISTINCT FROM 0</c>). An hour with no counted rows has no ledger row.</para>
///
/// <para>Rows written before the store reached V300 are not in the ledger. The state table's <c>counted_since</c> is the first
/// whole hour from which every row is counted, and a reader treats a window that starts before it as uncounted and stays on raw.</para>
///
/// <para>Plain tables in the <c>collect</c> schema, not hypertables and not collectors, so the blanket SELECT and the owner's
/// default privileges cover them. The key leads with <c>bucket</c>, so the guard's range of hours and the retention prune are
/// index range scans.</para>
/// </summary>
public static class ProcedureStatsHourLedger
{
    /// <summary>The ledger table: one row per (hour, server) with the count of non-restart <c>collect.procedure_stats</c> rows written into that hour.</summary>
    public const string LedgerTable = "collect.procedure_stats_hour_ledger";

    /// <summary>The one-row state table: <c>counted_since</c> is the first whole hour from which every row is in the ledger.</summary>
    public const string StateTable = "collect.procedure_stats_hour_ledger_state";

    /// <summary>
    /// The store schema version of the rung that creates both tables. The runner checks the store's version against it before it
    /// names them. <c>ProcedureStatsHourLedgerTests</c> pins it to the registered rung.
    /// </summary>
    public const int RungVersion = 300;

    /// <summary>
    /// Both tables and the state row, as the V300 rung runs them: the same shape as <see cref="QueryStatsHourLedger.CreateSql"/>.
    /// Idempotent. The rung embeds this text, so editing it edits a shipped rung: add a new rung instead.
    /// </summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS collect.procedure_stats_hour_ledger
(
    server_id integer NOT NULL,
    server_name text NOT NULL,
    bucket timestamp NOT NULL,
    n bigint NOT NULL,
    CONSTRAINT pk_procedure_stats_hour_ledger PRIMARY KEY (bucket, server_id, server_name)
);

CREATE TABLE IF NOT EXISTS collect.procedure_stats_hour_ledger_state
(
    id integer NOT NULL,
    counted_since timestamp NOT NULL,
    CONSTRAINT pk_procedure_stats_hour_ledger_state PRIMARY KEY (id),
    CONSTRAINT ck_procedure_stats_hour_ledger_state_single_row CHECK (id = 1)
);

INSERT INTO collect.procedure_stats_hour_ledger_state (id, counted_since)
VALUES (1, date_trunc('hour', now() AT TIME ZONE 'UTC') + interval '1 hour')
ON CONFLICT (id) DO NOTHING;";

    /// <summary>
    /// Adds one batch's count to its hour, as <see cref="QueryStatsHourLedger.UpsertSql"/> does: <c>$1</c> server id, <c>$2</c>
    /// storage name, <c>$3</c> the batch's <c>collection_time</c>, <c>$4</c> the count of rows whose interval is not 0. A count of
    /// 0 or less writes nothing. Run it on the COPY's transaction after the COPY.
    /// </summary>
    public static readonly string UpsertSql = HourLedgerStatements.Upsert(LedgerTable);

    /// <summary>
    /// Recomputes the ledger from raw for a range of hours, as <see cref="QueryStatsHourLedger.RecountSql"/> does: <c>$1</c> the
    /// start and <c>$2</c> the end (exclusive), widened to whole hours. Leaves the state row alone. Tests seed the ledger with it.
    /// </summary>
    public static readonly string RecountSql = HourLedgerStatements.Recount(LedgerTable, "collect.procedure_stats");

    /// <summary>
    /// The retention prune: deletes every ledger bucket below <c>$1</c> (naive UTC <c>timestamp</c>, truncated to its hour). The
    /// caller passes the successor hourly rollup's horizon, because the guard compares the ledger with the rollup, which outlives raw.
    /// </summary>
    public static readonly string PruneSql = HourLedgerStatements.Prune(LedgerTable);
}
