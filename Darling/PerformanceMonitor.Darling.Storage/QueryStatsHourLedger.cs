/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The hourly row-count ledger of <c>collect.query_stats</c> (#4605): one row per (hour, server) holding how many non-restart rows the
/// collector has written into that hour. A long-window read takes its middle hours from the hourly interval rollup only when the rollup
/// holds every raw row those hours have, which <see cref="IntervalRollupCountGuard"/> proves by comparing, per (server, hour), the
/// ledger's count with the rollup's <c>sum(sample_count)</c>. Counting raw is a scan of millions of rows. The collector adds each
/// batch's count in the same transaction as its COPY, so under one read snapshot the ledger counts every row raw holds from this
/// build's writer (<see cref="IntervalRollupCountGuard"/> names the one case a pass can miss). This class and the V164 rung are the
/// storage half.
/// <para>It counts exactly the rollup's population: rows whose <c>sample_interval_seconds</c> is not 0. A restart row (0) is not counted
/// and a NULL interval is, as in the rollup's <c>WHERE sample_interval_seconds IS DISTINCT FROM 0</c>. An hour with no counted rows
/// has no ledger row, as it has no rollup row.</para>
/// <para><c>bucket</c> is the whole hour, naive UTC. <c>date_trunc('hour', ...)</c> is used because it gives the same hour for a naive
/// timestamp as <c>time_bucket('1 hour', ...)</c> and exists without TimescaleDB. <c>server_name</c> is the storage name the COPY writes
/// into <c>collect.query_stats.server_name</c>, so ledger and rollup rows join on equal keys.</para>
/// <para>The ledger holds nothing for rows written before the store reached V164. The one-row state table's <c>counted_since</c> is the
/// first whole hour from which every row is counted: the rung sets it to the next whole hour after it ran. A reader must treat a window
/// that starts before it as uncounted and stay on raw. No backfill that recounts closed hours with <see cref="RecountSql"/> exists yet.</para>
/// <para>Both tables are plain, not hypertables, not collectors, in the <c>collect</c> schema, so the blanket SELECT and the owner's
/// default privileges cover them. The primary key leads with <c>bucket</c> because the guard reads a range of hours across every server
/// and retention deletes below one hour, so both are index range scans. The writer's conflict target names all three key columns, which
/// matches the key in any order.</para>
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
    /// Adds one batch's count to its hour: <c>$1</c> is the server id, <c>$2</c> the server's storage name (the spelling the COPY
    /// writes), <c>$3</c> the batch's <c>collection_time</c> (naive UTC, truncated to its hour here) and <c>$4</c> the rows the batch
    /// wrote whose <c>sample_interval_seconds</c> is not 0 (a NULL counts). A count of 0 or less writes nothing, because the rollup has
    /// no row for an hour with no counted rows and a ledger row of 0 would not equal that. Run it on the COPY's transaction after the
    /// COPY, so the ledger and the raw rows commit together or not at all.
    /// </summary>
    public static readonly string UpsertSql = HourLedgerStatements.Upsert(LedgerTable);

    /// <summary>
    /// Recomputes the ledger from raw for a range of hours: <c>$1</c> is the start and <c>$2</c> the end (exclusive), naive UTC. The range
    /// is widened to whole hours, because a partial hour would write a count that is too low. Within the range the ledger is made equal
    /// to raw: a (server, hour) with raw rows is set to its count (not added), and a ledger row with no raw rows is deleted. It counts the
    /// rollup's population (<c>sample_interval_seconds IS DISTINCT FROM 0</c>) and writes <c>server_name</c> as raw holds it. Returns the
    /// ledger rows written and deleted.
    /// <para>It does not touch the state row. Run it over closed hours: a batch that commits while it runs can be overwritten, which
    /// leaves the ledger below the rollup and so fails the guard safe. Tests use it to seed the ledger, and a backfill uses it before
    /// it moves <c>counted_since</c> back.</para>
    /// </summary>
    public static readonly string RecountSql = HourLedgerStatements.Recount(LedgerTable, "collect.query_stats");

    /// <summary>
    /// The retention prune (#4605): deletes every ledger bucket below <c>$1</c> (naive UTC, truncated to its hour here so a mid-hour
    /// cutoff never splits a bucket). The caller passes the successor hourly rollup's horizon,
    /// <c>now - <see cref="TimescaleSupport.HourlyRetentionSpan"/></c>, and NOT raw's: the guard compares the ledger with the rollup,
    /// which keeps ninety days against raw's four, so a ledger pruned at raw's horizon would fail every window past four days. A single
    /// DELETE is enough because the primary key leads with <c>bucket</c>, so the predicate is an index range scan.
    /// </summary>
    public static readonly string PruneSql = HourLedgerStatements.Prune(LedgerTable);
}
