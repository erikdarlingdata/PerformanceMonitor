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
/// The replica's own view of replication (#12099): what a PostgreSQL standby knows about itself, the other half of
/// <see cref="PgReplicationStatsCollector"/>, which is a primary-side view and is empty on a standby. One row per cycle on a server
/// that is in recovery.
///
/// <para><b>What the standby can say that the primary cannot.</b> The primary's <c>pg_stat_replication</c> shows a standby streaming and
/// how far behind it is. Only the standby knows whether its WAL receiver is running (<c>pg_stat_wal_receiver</c>), whether replay is
/// paused (a paused replay leaves the receiver streaming and the primary's <c>state</c> reading <c>streaming</c>), how much it has
/// received and not yet replayed, and how many queries recovery cancelled to get its WAL applied
/// (<c>pg_stat_database_conflicts</c>).</para>
///
/// <para><b>A row is written even with no WAL receiver.</b> A standby fed from an archive, or one whose receiver has stopped, has no row in
/// <c>pg_stat_wal_receiver</c>. The query starts from a single constant row and left-joins the view, so that case is stored with a NULL
/// <c>receiver_status</c> and the read says "no receiver" rather than showing nothing.</para>
///
/// <para><b>Replay lag in bytes and in seconds, and why neither stands alone.</b> The byte figure is received-but-not-replayed WAL
/// (<c>pg_last_wal_receive_lsn</c> against <c>pg_last_wal_replay_lsn</c>). The seconds figure is the age of the last replayed
/// transaction, <c>now() - pg_last_xact_replay_timestamp()</c>, which also grows on a primary that is simply idle. A large age with zero
/// bytes behind is an idle primary, not a stall, so the analysis fact reads the two together.</para>
///
/// <para><b>Conflict cancels are stored cumulative</b>, summed over every database, and differenced when read, the same rule as the other
/// cumulative PostgreSQL counters (<c>pg_database_stats</c>). A dropped database lowers the sum, and the read treats that as a reset.</para>
///
/// <para><b>The sender host is the one address stored</b>, the upstream the receiver is connected to, which is the same kind of value
/// <c>pg_replication_stats.client_addr</c> already holds for a downstream. The connection string (<c>conninfo</c>) is never read: it
/// can carry a password.</para>
///
/// <para>Readable by <c>pg_monitor</c> (it holds <c>pg_read_all_stats</c>, which <c>pg_stat_wal_receiver</c> needs for anything beyond the
/// process id). Runs only when the target is in recovery and is not Aurora: an Aurora reader reports recovery but reads shared storage and
/// has no WAL receiver by design, so the read answers not collected there.</para>
/// </summary>
public sealed class PgStandbyStatsCollector : PostgresCollectorDefinitionBase<PgStandbyStatsCollector.Row>
{
    public static PgStandbyStatsCollector Instance { get; } = new();

    private PgStandbyStatsCollector()
    {
    }

    /// <param name="ReceiverStatus">The WAL receiver's status (<c>streaming</c>, <c>starting</c>, <c>stopping</c>, <c>waiting</c>,
    /// <c>restarting</c>, <c>stopped</c>). NULL when there is no receiver process at all.</param>
    /// <param name="ReplayPauseState"><c>not paused</c>, <c>pause requested</c> or <c>paused</c>. On PostgreSQL 13 only the first and
    /// last exist (<c>pg_is_wal_replay_paused</c>).</param>
    /// <param name="ReplayLagBytes">WAL received and not yet replayed. NULL when nothing has been received (an archive standby).</param>
    /// <param name="ReplayLagSeconds">Age of the last replayed transaction. NULL until one has been replayed. Grows on an idle primary.</param>
    /// <param name="ApplyDelaySeconds"><c>recovery_min_apply_delay</c> in seconds (#12099): how long the standby deliberately waits before applying WAL, so
    /// the age of its last replayed transaction is at least this much on a healthy delayed standby. 0 when unset. NULL on PostgreSQL 10 and 11, where the
    /// setting lives in <c>recovery.conf</c> and is not readable.</param>
    /// <param name="ConflRecordedAll">The six cancel counters summed over every database, cumulative. <c>ConflLogicalSlot</c> is NULL
    /// below PostgreSQL 16, where the column does not exist.</param>
    public readonly record struct Row(
        string? ReceiverStatus,
        string? SenderHost,
        string? SlotName,
        string? WrittenLsn,
        string? FlushedLsn,
        string? ReplayLsn,
        DateTime? LastMsgReceiptTime,
        DateTime? LatestEndTime,
        DateTime? LastReplayTime,
        string? ReplayPauseState,
        long? ReplayLagBytes,
        double? ReplayLagSeconds,
        long? ConflTablespace,
        long? ConflLock,
        long? ConflSnapshot,
        long? ConflBufferpin,
        long? ConflDeadlock,
        long? ConflLogicalSlot,
        double? ApplyDelaySeconds);

    /* #12099: pg_get_wal_replay_pause_state() arrived in 14 and distinguishes a requested pause from a reached one. 13 has only
       pg_is_wal_replay_paused(). confl_active_logicalslot arrived in 16. Each is a typed NULL or the older form below its version, never
       a zero, so a server that cannot say does not read as having no conflicts.

       The base row is a constant so a standby with no WAL receiver still produces a row (see the type header). pg_stat_wal_receiver holds
       at most one row (it exists from 9.6, and the functions used here from 10). pg_stat_database_conflicts has one row per database plus the shared-objects row, and sum() over it is cumulative since
       each database's stats reset. written_lsn and flushed_lsn are the 13+ names. The timestamps are converted to naive UTC, the
       store contract.

       The WHERE at the end makes the query safe on a server that is no longer in recovery (#12099 review). pg_get_wal_replay_pause_state() and
       pg_is_wal_replay_paused() raise 'recovery is not in progress' on a primary, the gate reads a role probed at connect, and pg_promote() does not
       reconnect, so a promoted standby would error every cycle until the next connect. A filtered-out row never evaluates its select list, so the
       promoted server answers zero rows.

       recovery_min_apply_delay is a setting from 12 (a recovery.conf parameter before, so absent from pg_settings and read as NULL). pg_settings
       reports it in milliseconds. */
    internal static string BuildQueryText(int major)
    {
        var pause = major >= 14
            ? "pg_catalog.pg_get_wal_replay_pause_state()::text"
            : "CASE WHEN pg_catalog.pg_is_wal_replay_paused() THEN 'paused' ELSE 'not paused' END";
        var logical = major >= 16 ? "sum(confl_active_logicalslot)::bigint" : "NULL::bigint";
        /* The product supports PostgreSQL 10 and later. pg_stat_wal_receiver gained written_lsn and flushed_lsn in 13 (before that the one
           received_lsn is what 13 calls flushed_lsn) and sender_host in 11, so each is a typed NULL or the older name below its version. */
        var written = major >= 13 ? "w.written_lsn::text" : "NULL::text";
        var flushed = major >= 13 ? "w.flushed_lsn::text" : "w.received_lsn::text";
        var sender = major >= 11 ? "w.sender_host::text" : "NULL::text";

        return @"
SELECT
    w.status::text                                                                          AS receiver_status,
    " + sender + @"                                                                         AS sender_host,
    w.slot_name::text                                                                       AS slot_name,
    " + written + @"                                                                        AS written_lsn,
    " + flushed + @"                                                                        AS flushed_lsn,
    pg_catalog.pg_last_wal_replay_lsn()::text                                               AS replay_lsn,
    (w.last_msg_receipt_time AT TIME ZONE 'UTC')                                            AS last_msg_receipt_time,
    (w.latest_end_time AT TIME ZONE 'UTC')                                                  AS latest_end_time,
    (pg_catalog.pg_last_xact_replay_timestamp() AT TIME ZONE 'UTC')                         AS last_replay_time,
    " + pause + @"                                                                         AS replay_pause_state,
    pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_last_wal_receive_lsn(), pg_catalog.pg_last_wal_replay_lsn())::bigint AS replay_lag_bytes,
    EXTRACT(EPOCH FROM (pg_catalog.now() - pg_catalog.pg_last_xact_replay_timestamp()))::float8 AS replay_lag_seconds,
    c.confl_tablespace, c.confl_lock, c.confl_snapshot, c.confl_bufferpin, c.confl_deadlock, c.confl_logicalslot,
    (SELECT s.setting::float8 / 1000.0 FROM pg_catalog.pg_settings AS s WHERE s.name = 'recovery_min_apply_delay') AS apply_delay_seconds
FROM (SELECT 1) AS base
LEFT JOIN pg_catalog.pg_stat_wal_receiver AS w
  ON true
CROSS JOIN
(
    SELECT sum(confl_tablespace)::bigint AS confl_tablespace,
           sum(confl_lock)::bigint       AS confl_lock,
           sum(confl_snapshot)::bigint   AS confl_snapshot,
           sum(confl_bufferpin)::bigint  AS confl_bufferpin,
           sum(confl_deadlock)::bigint   AS confl_deadlock,
           " + logical + @"             AS confl_logicalslot
    FROM pg_catalog.pg_stat_database_conflicts
) AS c
WHERE pg_catalog.pg_is_in_recovery()";
    }

    public override string Name => "pg_standby_stats";

    public override string TargetTable => "pg_standby_stats";

    /// <summary>A plain table: one row a minute on a standby is about 43,000 rows over the 30 day retention, so a hypertable's chunking buys nothing (#12099).</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets (#12099).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>
    /// A server that is in recovery and is not Aurora (#12099). The role is a fact that changes on a failover and is probed at connect, so a standby
    /// promoted since then still passes this gate until its next connect. The query itself returns no rows once the server is out of recovery. Aurora reports recovery on every reader, but a reader has no WAL
    /// receiver by design, so it is left out and the read says so.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target.IsInRecovery && !target.IsAurora;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("receiver_status", CollectorColumnType.Varchar),
        new CollectorColumn("sender_host", CollectorColumnType.Varchar),
        new CollectorColumn("slot_name", CollectorColumnType.Varchar),
        new CollectorColumn("written_lsn", CollectorColumnType.Varchar),
        new CollectorColumn("flushed_lsn", CollectorColumnType.Varchar),
        new CollectorColumn("replay_lsn", CollectorColumnType.Varchar),
        new CollectorColumn("last_msg_receipt_time", CollectorColumnType.Timestamp),
        new CollectorColumn("latest_end_time", CollectorColumnType.Timestamp),
        new CollectorColumn("last_replay_time", CollectorColumnType.Timestamp),
        new CollectorColumn("replay_pause_state", CollectorColumnType.Varchar),
        new CollectorColumn("replay_lag_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("replay_lag_seconds", CollectorColumnType.Double),
        /* Cumulative since each database's stats reset, differenced by the read. Nullable like every cumulative column. */
        new CollectorColumn("confl_tablespace", CollectorColumnType.BigInt),
        new CollectorColumn("confl_lock", CollectorColumnType.BigInt),
        new CollectorColumn("confl_snapshot", CollectorColumnType.BigInt),
        new CollectorColumn("confl_bufferpin", CollectorColumnType.BigInt),
        new CollectorColumn("confl_deadlock", CollectorColumnType.BigInt),
        new CollectorColumn("confl_logicalslot", CollectorColumnType.BigInt),
        new CollectorColumn("apply_delay_seconds", CollectorColumnType.Double),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                ReceiverStatus: Text(reader, 0),
                SenderHost: Text(reader, 1),
                SlotName: Text(reader, 2),
                WrittenLsn: Text(reader, 3),
                FlushedLsn: Text(reader, 4),
                ReplayLsn: Text(reader, 5),
                LastMsgReceiptTime: Time(reader, 6),
                LatestEndTime: Time(reader, 7),
                LastReplayTime: Time(reader, 8),
                ReplayPauseState: Text(reader, 9),
                ReplayLagBytes: Long(reader, 10),
                ReplayLagSeconds: reader.IsDBNull(11) ? null : reader.GetDouble(11),
                ConflTablespace: Long(reader, 12),
                ConflLock: Long(reader, 13),
                ConflSnapshot: Long(reader, 14),
                ConflBufferpin: Long(reader, 15),
                ConflDeadlock: Long(reader, 16),
                ConflLogicalSlot: Long(reader, 17),
                ApplyDelaySeconds: reader.IsDBNull(18) ? null : reader.GetDouble(18)));
        }

        return rows;

        static string? Text(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetString(ordinal);
        static long? Long(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetInt64(ordinal);
        static DateTime? Time(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetDateTime(ordinal);
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas written: the conflict counters are cumulative and the read differences them, so a window is recomputable. */
        writer
            .Value(row.ReceiverStatus)
            .Value(row.SenderHost)
            .Value(row.SlotName)
            .Value(row.WrittenLsn)
            .Value(row.FlushedLsn)
            .Value(row.ReplayLsn)
            .Value(row.LastMsgReceiptTime)
            .Value(row.LatestEndTime)
            .Value(row.LastReplayTime)
            .Value(row.ReplayPauseState)
            .Value(row.ReplayLagBytes)
            .Value(row.ReplayLagSeconds)
            .Value(row.ConflTablespace)
            .Value(row.ConflLock)
            .Value(row.ConflSnapshot)
            .Value(row.ConflBufferpin)
            .Value(row.ConflDeadlock)
            .Value(row.ConflLogicalSlot)
            .Value(row.ApplyDelaySeconds);
    }
}
