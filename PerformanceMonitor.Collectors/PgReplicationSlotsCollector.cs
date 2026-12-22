/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Replication slot state. An abandoned slot can take a server down by itself in two independent ways.
/// <para>Disk exhaustion: a slot retains every WAL segment its consumer has not confirmed. With
/// <c>max_slot_wal_keep_size</c> at its default of <c>-1</c> an inactive slot holds WAL until the volume fills, which
/// <see cref="PgXminHorizonCollector"/> cannot see.</para>
/// <para>Vacuum starvation: the slot pins <c>xmin</c>/<c>catalog_xmin</c>, so nothing is reclaimed cluster-wide. Both
/// counters are recorded here so slot state is legible without a join.</para>
/// <para>Orphans are rarely deliberate: a removed CDC task, a finished blue/green deployment (one slot per database),
/// a decommissioned Debezium consumer, a failed major-version upgrade.</para>
/// <para>Core catalog only, so it runs on any PostgreSQL target.</para>
/// </summary>
public sealed class PgReplicationSlotsCollector : PostgresCollectorDefinitionBase<PgReplicationSlotsCollector.Row>
{
    public static PgReplicationSlotsCollector Instance { get; } = new();

    private PgReplicationSlotsCollector()
    {
    }

    public readonly record struct Row(
        string SlotName,
        string? SlotType,
        string? Plugin,
        string? DatabaseName,
        bool IsActive,
        long ActivePid,
        bool IsTemporary,
        bool TwoPhase,
        string? WalStatus,
        long SafeWalSizeBytes,
        long RetainedWalBytes,
        long XminAge,
        long CatalogXminAge,
        DateTime? InactiveSince,
        string? InvalidationReason,
        bool Conflicting,
        long? SpillTxns,
        long? SpillCount,
        long? SpillBytes,
        long? StreamTxns,
        long? StreamCount,
        long? StreamBytes,
        long? TotalTxns,
        long? TotalBytes,
        DateTime? StatsReset);

    /* Version-gated because the most useful diagnostics are recent additions:
         PG16+ : conflicting
         PG17+ : inactive_since, invalidation_reason

       inactive_since in particular is what turns "this slot is inactive" into "this slot has been
       inactive for three weeks" — the difference between a consumer between polls and an orphan. On 16
       the collector substitutes NULL rather than omitting the column, so the table shape stays constant
       across the fleet and a chart does not change shape at an upgrade.

       Retained WAL is computed rather than read, because the column that would answer it directly
       (safe_wal_size) is NULL whenever max_slot_wal_keep_size is -1, which is the DEFAULT. Relying on it
       would mean reporting nothing on a stock server, precisely where the risk is unbounded.

       The LSN reference switches on recovery state (PgWalPosition). Aurora readers are legitimate targets and keep
       the receive position.

       A slot with no restart_lsn holds no WAL back, so it reads 0. -1 is left for an Aurora reader with no
       receive position, where nothing was measured (#12594). */
    internal static string BuildQueryText(int postgresMajorVersion, bool isAurora = false)
    {
        /* #6206: two_phase arrived in PostgreSQL 14, and wal_status / safe_wal_size in 13 (with
           max_slot_wal_keep_size). Below those majors each is a typed NULL, like the 16 and 17 columns below, so the
           row shape is the same on every target; safe_wal_size then reads as the -1 "not applicable" sentinel. */
        var twoPhase = postgresMajorVersion >= 14 ? "s.two_phase" : "NULL::boolean";
        var walStatus = postgresMajorVersion >= 13 ? "s.wal_status" : "NULL::text";
        var safeWalSize = postgresMajorVersion >= 13 ? "s.safe_wal_size" : "NULL::bigint";
        var conflicting = postgresMajorVersion >= 16 ? "s.conflicting" : "false";
        /* AT TIME ZONE 'UTC', not a bare select and not ::timestamp. inactive_since is
           `timestamp with time zone`, and two things go wrong if that is not converted HERE:

             * Npgsql maps a timestamptz read to DateTime with Kind=Utc, and refuses to write a Kind=Utc
               DateTime into the store's `timestamp without time zone` column — so a bare select fails at
               COPY time on any PG17 target with a slot that has ever been inactive.
             * `::timestamp` would convert, but it renders the instant in the SESSION's TimeZone before
               dropping the offset. The fleet's parameter groups all say UTC today, so it would agree
               today and silently shift the moment one of them did not.

           AT TIME ZONE 'UTC' is the only form that is both correctly typed and timezone-independent. */
        var inactiveSince = postgresMajorVersion >= 17
            ? "(s.inactive_since AT TIME ZONE 'UTC')"
            : "NULL::timestamp";
        var invalidationReason = postgresMajorVersion >= 17 ? "s.invalidation_reason" : "NULL::text";
        var position = PgWalPosition.Sql(isAurora,
            "CASE WHEN pg_is_in_recovery() THEN pg_last_wal_receive_lsn() ELSE pg_current_wal_lsn() END");

        /* #12755: pg_stat_replication_slots is 14+, and a major of 0 (not probed) counts as newest. It lists logical slots
           only, so a physical slot reads NULL. */
        var hasDecodingStats = postgresMajorVersion is 0 or >= 14;
        string Stat(string column) => hasDecodingStats ? "st." + column : "NULL::bigint";
        var statsReset = hasDecodingStats ? "(st.stats_reset AT TIME ZONE 'UTC')" : "NULL::timestamp";
        var statsJoin = hasDecodingStats
            ? "\nLEFT JOIN pg_stat_replication_slots AS st ON st.slot_name = s.slot_name AND s.slot_type = 'logical'"
            : "";

        return $@"
SELECT
    s.slot_name                                                  AS slot_name,
    s.slot_type                                                  AS slot_type,
    s.plugin                                                     AS plugin,
    s.database                                                   AS database_name,
    s.active                                                     AS is_active,
    coalesce(s.active_pid, 0)::bigint                            AS active_pid,
    s.temporary                                                  AS is_temporary,
    {twoPhase}                                                   AS two_phase,
    {walStatus}                                                  AS wal_status,
    coalesce({safeWalSize}, -1)::bigint                          AS safe_wal_size_bytes,
    CASE
        WHEN s.restart_lsn IS NULL THEN 0::bigint
        ELSE coalesce(
            ({position} - s.restart_lsn)::bigint, -1)
    END                                                          AS retained_wal_bytes,
    coalesce(age(s.xmin)::bigint, -1)                            AS xmin_age,
    coalesce(age(s.catalog_xmin)::bigint, -1)                    AS catalog_xmin_age,
    {inactiveSince}                                              AS inactive_since,
    {invalidationReason}                                         AS invalidation_reason,
    coalesce({conflicting}, false)                               AS conflicting,
    {Stat("spill_txns")}                                         AS spill_txns,
    {Stat("spill_count")}                                        AS spill_count,
    {Stat("spill_bytes")}                                        AS spill_bytes,
    {Stat("stream_txns")}                                        AS stream_txns,
    {Stat("stream_count")}                                       AS stream_count,
    {Stat("stream_bytes")}                                       AS stream_bytes,
    {Stat("total_txns")}                                         AS total_txns,
    {Stat("total_bytes")}                                        AS total_bytes,
    {statsReset}                                                 AS stats_reset
FROM pg_replication_slots AS s{statsJoin}
ORDER BY s.slot_name";
    }

    public override string Name => "pg_replication_slots";

    /// <summary>
    /// Not <c>pg_replication_slots</c>, which is the system view <c>pg_catalog.pg_replication_slots</c> this collector reads.
    /// <c>pg_catalog</c> is searched first, so an unqualified reference resolves to the view whatever the store contains:
    /// <c>CREATE INDEX</c> on it fails loudly (42809), and a reader's <c>FROM pg_replication_slots</c> silently returns the
    /// store's own empty slot list, so the retention alert would never fire.
    /// <para>Name and TargetTable differ elsewhere too (query_store to query_store_stats, cpu_utilization to
    /// cpu_utilization_stats).</para>
    /// </summary>
    public override string TargetTable => "pg_replication_slot_stats";

    /// <summary>Core catalog only — any PostgreSQL target.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context)
        => new(BuildQueryText(context.Target.PostgresMajorVersion, context.Target.IsAurora));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("slot_name", CollectorColumnType.Varchar),
        new CollectorColumn("slot_type", CollectorColumnType.Varchar),
        new CollectorColumn("plugin", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("is_active", CollectorColumnType.Boolean),
        new CollectorColumn("active_pid", CollectorColumnType.BigInt),
        new CollectorColumn("is_temporary", CollectorColumnType.Boolean),
        new CollectorColumn("two_phase", CollectorColumnType.Boolean),
        /* The single most diagnostic column: reserved = healthy, extended = WAL is being retained
           BECAUSE of this slot (the disk-fill warning), unreserved = required WAL is already gone,
           lost = the slot is unusable. */
        new CollectorColumn("wal_status", CollectorColumnType.Varchar),
        /* -1 means "not applicable", which on a stock server is the norm: this column is NULL whenever
           max_slot_wal_keep_size is -1. Stored as a sentinel rather than NULL so a consumer cannot
           mistake "no limit configured" for "no data collected". */
        new CollectorColumn("safe_wal_size_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("retained_wal_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("xmin_age", CollectorColumnType.BigInt),
        new CollectorColumn("catalog_xmin_age", CollectorColumnType.BigInt),
        new CollectorColumn("inactive_since", CollectorColumnType.Timestamp),
        new CollectorColumn("invalidation_reason", CollectorColumnType.Varchar),
        new CollectorColumn("conflicting", CollectorColumnType.Boolean),
        /* #12755: cumulative since stats_reset. NULL on a physical slot and below PostgreSQL 14. */
        new CollectorColumn("spill_txns", CollectorColumnType.BigInt),
        new CollectorColumn("spill_count", CollectorColumnType.BigInt),
        new CollectorColumn("spill_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("stream_txns", CollectorColumnType.BigInt),
        new CollectorColumn("stream_count", CollectorColumnType.BigInt),
        new CollectorColumn("stream_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("total_txns", CollectorColumnType.BigInt),
        new CollectorColumn("total_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("stats_reset", CollectorColumnType.Timestamp),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                SlotName: reader.GetString(0),
                SlotType: reader.IsDBNull(1) ? null : reader.GetString(1),
                Plugin: reader.IsDBNull(2) ? null : reader.GetString(2),
                DatabaseName: reader.IsDBNull(3) ? null : reader.GetString(3),
                IsActive: !reader.IsDBNull(4) && reader.GetBoolean(4),
                ActivePid: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                IsTemporary: !reader.IsDBNull(6) && reader.GetBoolean(6),
                TwoPhase: !reader.IsDBNull(7) && reader.GetBoolean(7),
                WalStatus: reader.IsDBNull(8) ? null : reader.GetString(8),
                SafeWalSizeBytes: reader.IsDBNull(9) ? -1 : reader.GetInt64(9),
                RetainedWalBytes: reader.IsDBNull(10) ? -1 : reader.GetInt64(10),
                XminAge: reader.IsDBNull(11) ? -1 : reader.GetInt64(11),
                CatalogXminAge: reader.IsDBNull(12) ? -1 : reader.GetInt64(12),
                InactiveSince: reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                InvalidationReason: reader.IsDBNull(14) ? null : reader.GetString(14),
                Conflicting: !reader.IsDBNull(15) && reader.GetBoolean(15),
                SpillTxns: reader.IsDBNull(16) ? null : reader.GetInt64(16),
                SpillCount: reader.IsDBNull(17) ? null : reader.GetInt64(17),
                SpillBytes: reader.IsDBNull(18) ? null : reader.GetInt64(18),
                StreamTxns: reader.IsDBNull(19) ? null : reader.GetInt64(19),
                StreamCount: reader.IsDBNull(20) ? null : reader.GetInt64(20),
                StreamBytes: reader.IsDBNull(21) ? null : reader.GetInt64(21),
                TotalTxns: reader.IsDBNull(22) ? null : reader.GetInt64(22),
                TotalBytes: reader.IsDBNull(23) ? null : reader.GetInt64(23),
                StatsReset: reader.IsDBNull(24) ? null : reader.GetDateTime(24)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. Retained WAL is a level — it is the size of a hole, not work done — and the useful
           reading is how big it is now plus whether it is still growing, which a trend of this column
           shows directly. */
        writer
            .Value(row.SlotName)
            .Value(row.SlotType)
            .Value(row.Plugin)
            .Value(row.DatabaseName)
            .Value(row.IsActive)
            .Value(row.ActivePid)
            .Value(row.IsTemporary)
            .Value(row.TwoPhase)
            .Value(row.WalStatus)
            .Value(row.SafeWalSizeBytes)
            .Value(row.RetainedWalBytes)
            .Value(row.XminAge)
            .Value(row.CatalogXminAge)
            .Value(row.InactiveSince)
            .Value(row.InvalidationReason)
            .Value(row.Conflicting)
            .Value(row.SpillTxns)
            .Value(row.SpillCount)
            .Value(row.SpillBytes)
            .Value(row.StreamTxns)
            .Value(row.StreamCount)
            .Value(row.StreamBytes)
            .Value(row.TotalTxns)
            .Value(row.TotalBytes)
            .Value(row.StatsReset);
    }
}
