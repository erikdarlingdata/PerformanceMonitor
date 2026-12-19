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
/// The write side of the cluster: checkpoints, background writing, and WAL — the first slice of #2544.
///
/// <para><b>One collector for three views, because they are one story.</b> <c>pg_stat_checkpointer</c>,
/// <c>pg_stat_bgwriter</c> and <c>pg_stat_wal</c> answer a single question between them: is this server
/// keeping up with the writes it is being given. A requested checkpoint climbing against timed ones means
/// <c>max_wal_size</c> is too small; that shows as WAL volume in the same breath, and as buffers the
/// background writer could not clean. Splitting them across three collectors would put the numerator and
/// the denominator of every useful ratio in different tables with different collection times.</para>
///
/// <para><b>All three are cluster-wide singletons</b>, so this is exactly one row per snapshot — which is
/// what makes a single wide row the right shape here, where <see cref="PgIoStatsCollector"/>'s
/// dimensioned view needs many narrow ones.</para>
///
/// <para><b>The version surface is the whole difficulty, and it is worse than a rename.</b> Measured
/// across four majors rather than read from release notes:</para>
///
/// <list type="bullet">
/// <item><b>17 gutted <c>pg_stat_bgwriter</c></b>, taking seven of its eleven columns. Five moved to the new
/// <c>pg_stat_checkpointer</c> under new names; <c>buffers_backend</c> and <c>buffers_backend_fsync</c> moved
/// nowhere — that information now lives in <c>pg_stat_io</c>, which is a different view with a different
/// shape. A rename table alone would silently drop the two columns that say whether backends are writing
/// their own buffers.</item>
/// <item><b>18 removed four columns from <c>pg_stat_wal</c></b> — <c>wal_write</c>, <c>wal_sync</c>,
/// <c>wal_write_time</c>, <c>wal_sync_time</c> — and added <c>num_done</c> and <c>slru_written</c> to
/// <c>pg_stat_checkpointer</c>. So this is a moving surface across at least three majors, not a one-time
/// 16→17 fix-up.</item>
/// </list>
///
/// <para><b>The stored shape is the UNION and never changes.</b> A column a major does not supply is NULL,
/// not zero and not absent: the table has to mean the same thing on a 16 and an 18 target in the same store,
/// and a read that differences a counter cannot tell a real zero from an unavailable one. Every reference is
/// version-gated by a <c>&gt;=</c> floor rather than an equality, so a 19 that keeps 18's shape does not fall
/// off the end into a column that no longer exists.</para>
///
/// <para><b>Post-17 names are canonical.</b> <c>num_timed</c>, not <c>checkpoints_timed</c>. The older names
/// are where most people's knowledge is, but they are the ones PostgreSQL is moving away from, and
/// translating for a reader is a documentation job rather than a reason to freeze a deprecated vocabulary
/// into a schema.</para>
///
/// <para><b>The FLAVOUR surface is a second axis, and it bites the same way.</b> Aurora does not implement
/// <c>pg_stat_wal</c>: reading it raises <c>0A000</c>, because Aurora replaced the WAL layer with its own
/// distributed storage. Because the three views are CROSS JOINed, naming <c>pg_stat_wal</c> puts the
/// checkpointer and bgwriter columns behind the same error even though Aurora supplies them, so on Aurora
/// the WAL columns are typed NULLs and the join is dropped - exactly what the version branches do for a
/// column a major removed.
/// The gate is deliberately NOT narrowed: two thirds of this payload is collectable on Aurora, so
/// <see cref="AppliesTo"/> must keep passing and <see cref="CollectorEngineCapability"/> must keep
/// reporting no gap.</para>
///
/// <para>Runs on standbys deliberately. <c>pg_stat_checkpointer</c>'s <c>restartpoints_*</c> columns exist
/// precisely to describe a replica, and a standby that cannot keep up with restartpoints is exactly the
/// thing nobody is watching.</para>
///
/// <para><b>Which postmaster produced the row (#3955).</b> The last column is <c>pg_postmaster_start_time()</c>,
/// naive UTC. A counter reset is visible in the three <c>stats_reset</c> stamps; a CLEAN restart is not, because
/// the statistics survive it, and it adds a requested checkpoint that WAL did not force: PostgreSQL counts the
/// shutdown checkpoint in <c>num_requested</c> (<c>checkpoints_req</c> through 16), measured +1 per fast stop on
/// 18.6, and that checkpoint's own write and sync time and flushed buffers land in the same counters. The reads
/// difference these rows, so without the start time a monitored server's restart read as WAL pressure. With it,
/// they apply one rule (<c>PostmasterRestart</c> in the Darling store) and treat a restart-spanning interval's
/// requested count and checkpoint phase figures as unknown. The function is readable by any login, Aurora
/// included, and it is the same instant on every row one postmaster writes, so it costs one scalar per
/// snapshot. Appended LAST, so every earlier ordinal and an upgraded store's column order are unchanged.</para>
/// </summary>
public sealed class PgWriteStatsCollector : PostgresCollectorDefinitionBase<PgWriteStatsCollector.Row>
{
    public static PgWriteStatsCollector Instance { get; } = new();

    private PgWriteStatsCollector()
    {
    }

    /// <param name="NumTimed">Checkpoints begun because <c>checkpoint_timeout</c> elapsed.</param>
    /// <param name="NumRequested">Checkpoints begun because WAL volume demanded one — the
    /// <c>max_wal_size</c> signal when it climbs against <paramref name="NumTimed"/>.</param>
    /// <param name="NumDone">Checkpoints completed (18+; NULL below).</param>
    /// <param name="BuffersBackend">Buffers written by a backend itself (≤16; NULL from 17, where the fact
    /// moved to <c>pg_stat_io</c> rather than to the checkpointer).</param>
    /// <param name="PostmasterStartTime"><c>pg_postmaster_start_time()</c>, naive UTC: which postmaster produced the
    /// row, so a read can tell an interval that spans a restart (#3955).</param>
    /// <param name="TimelineId"><c>pg_control_checkpoint().timeline_id</c> (#12106), NULL when the login holds no EXECUTE on it
    /// (<see cref="PgControlCheckpointCapability"/>) or the target is Aurora. A promotion raises it with no restart.</param>
    /// <param name="InRecovery"><c>pg_is_in_recovery()</c> (#12106): true on a standby, so true to false between two samples is a promotion.</param>
    public readonly record struct Row(
        long? NumTimed,
        long? NumRequested,
        long? NumDone,
        long? RestartpointsTimed,
        long? RestartpointsReq,
        long? RestartpointsDone,
        double? CheckpointWriteTimeMs,
        double? CheckpointSyncTimeMs,
        long? BuffersWrittenCheckpoint,
        long? SlruWritten,
        DateTime? CheckpointerStatsReset,
        long? BuffersClean,
        long? MaxwrittenClean,
        long? BuffersAlloc,
        long? BuffersBackend,
        long? BuffersBackendFsync,
        DateTime? BgwriterStatsReset,
        long? WalRecords,
        long? WalFpi,
        decimal? WalBytes,
        long? WalBuffersFull,
        long? WalWrite,
        long? WalSync,
        double? WalWriteTimeMs,
        double? WalSyncTimeMs,
        DateTime? WalStatsReset,
        DateTime? PostmasterStartTime,
        int? TimelineId,
        bool? InRecovery);

    /* The CHECKPOINTER columns are joinless scalar subqueries; pg_stat_bgwriter and pg_stat_wal are
       CROSS JOINed below as b and w. Each of the three views is a guaranteed single row, so the result
       is one row whichever shape is used, but a subquery per column keeps a branch local to the column
       it affects instead of letting it shape the FROM clause.

       That difference is load-bearing rather than stylistic, and the two JOINED views are the proof: a
       source named in FROM cannot be branched away one column at a time, so an engine that rejects it
       fails the whole row and takes the other views' columns down with it. pg_stat_wal on Aurora is
       exactly that case, which is what the isAurora branch below is for - it removes the view from FROM
       rather than only NULLing the columns read from it.

       stats_reset is timestamptz on all three; AT TIME ZONE 'UTC' rather than ::timestamp, because the cast
       renders in the SESSION's TimeZone and the store contract is naive UTC. Same rule as pg_stat_io.

       All three views are kept as separate stats_reset columns. They CAN be reset independently
       (pg_stat_reset_shared takes a target), and a read that differenced across a reset it could not see
       would report a negative interval as a huge positive one. */
    internal static string BuildQueryText(int postgresMajorVersion, bool isAurora, bool controlCheckpointGranted = false)
    {
        var hasCheckpointer = postgresMajorVersion >= 17;
        var has18 = postgresMajorVersion >= 18;

        /* ---- checkpointer: its own view from 17, still inside pg_stat_bgwriter below that ---- */
        var numTimed = hasCheckpointer
            ? "(SELECT num_timed FROM pg_catalog.pg_stat_checkpointer)"
            : "(SELECT checkpoints_timed FROM pg_catalog.pg_stat_bgwriter)";
        var numRequested = hasCheckpointer
            ? "(SELECT num_requested FROM pg_catalog.pg_stat_checkpointer)"
            : "(SELECT checkpoints_req FROM pg_catalog.pg_stat_bgwriter)";
        var checkpointWrite = hasCheckpointer
            ? "(SELECT write_time FROM pg_catalog.pg_stat_checkpointer)"
            : "(SELECT checkpoint_write_time FROM pg_catalog.pg_stat_bgwriter)";
        var checkpointSync = hasCheckpointer
            ? "(SELECT sync_time FROM pg_catalog.pg_stat_checkpointer)"
            : "(SELECT checkpoint_sync_time FROM pg_catalog.pg_stat_bgwriter)";
        var buffersWritten = hasCheckpointer
            ? "(SELECT buffers_written FROM pg_catalog.pg_stat_checkpointer)"
            : "(SELECT buffers_checkpoint FROM pg_catalog.pg_stat_bgwriter)";
        var checkpointerReset = hasCheckpointer
            ? "(SELECT stats_reset AT TIME ZONE 'UTC' FROM pg_catalog.pg_stat_checkpointer)"
            /* Below 17 the checkpoint counters live in pg_stat_bgwriter, so its reset IS theirs. Reporting
               the same instant twice is honest here; reporting NULL would suggest the counters had no known
               reset point, which is a different and wrong claim. */
            : "(SELECT stats_reset AT TIME ZONE 'UTC' FROM pg_catalog.pg_stat_bgwriter)";

        /* restartpoints_* arrived WITH pg_stat_checkpointer. There is no pre-17 equivalent to fall back on:
           a standby's restartpoint activity was simply not exposed. */
        var restartTimed = hasCheckpointer ? "(SELECT restartpoints_timed FROM pg_catalog.pg_stat_checkpointer)" : "NULL::bigint";
        var restartReq = hasCheckpointer ? "(SELECT restartpoints_req FROM pg_catalog.pg_stat_checkpointer)" : "NULL::bigint";
        var restartDone = hasCheckpointer ? "(SELECT restartpoints_done FROM pg_catalog.pg_stat_checkpointer)" : "NULL::bigint";

        var numDone = has18 ? "(SELECT num_done FROM pg_catalog.pg_stat_checkpointer)" : "NULL::bigint";
        var slruWritten = has18 ? "(SELECT slru_written FROM pg_catalog.pg_stat_checkpointer)" : "NULL::bigint";

        /* ---- bgwriter: buffers_backend / buffers_backend_fsync were REMOVED at 17 with no successor in
               the checkpointer. pg_stat_io carries that information now, and PgIoStatsCollector already
               collects it, so it is not lost - but it is not here either, and pretending otherwise with a
               zero would be worse than a NULL a reader can ask about. ---- */
        var buffersBackend = hasCheckpointer ? "NULL::bigint" : "(SELECT buffers_backend FROM pg_catalog.pg_stat_bgwriter)";
        var buffersBackendFsync = hasCheckpointer ? "NULL::bigint" : "(SELECT buffers_backend_fsync FROM pg_catalog.pg_stat_bgwriter)";

        /* ---- WAL: two independent reasons a column here is not selectable, and either one takes the
               WHOLE row down rather than one column, because pg_stat_wal is CROSS JOINed and not read
               per column.

               18 removed the four timing/count columns, which raises 42703 on an 18 target - the hazard
               #2544 was reopened to describe.

               Aurora does not implement pg_stat_wal at all, and reading it raises 0A000: "Function
               pg_stat_get_wal() is currently not supported for Aurora". Aurora replaced the WAL layer
               with its own distributed storage, so this is a permanent FLAVOUR gap and not a version
               floor an upgrade moves - which is why it branches on IsAurora, the one PostgreSQL fact
               nothing an operator does can change.

               Naming the view costs more than the WAL columns themselves, because the CROSS JOIN puts
               every other column in this payload behind the same error: one 0A000 and the checkpointer
               and bgwriter figures go with it, and Aurora supplies those. Hence a typed NULL plus a FROM
               clause that does not name the view, and never a gate that stops the collector - AppliesTo
               has to keep passing on Aurora, or the same two thirds of the payload are lost a second way
               and CollectorEngineCapability reports a permanent gap for a collector that does run. ---- */
        /* #6206: pg_stat_wal arrived in PostgreSQL 14. Below that there is no WAL view to name, which is the same
           shape as Aurora's 0A000: typed NULLs and no join, so the checkpoint and bgwriter figures (which every major
           has) are still collected. A major of 0 (not probed yet) reads as newest. */
        var noWalView = isAurora || postgresMajorVersion is > 0 and < 14;
        var walRecords = noWalView ? "NULL::bigint" : "w.wal_records";
        var walFpi = noWalView ? "NULL::bigint" : "w.wal_fpi";
        var walBuffersFull = noWalView ? "NULL::bigint" : "w.wal_buffers_full";
        var walWrite = noWalView || has18 ? "NULL::bigint" : "w.wal_write";
        var walSync = noWalView || has18 ? "NULL::bigint" : "w.wal_sync";
        var walWriteTime = noWalView || has18 ? "NULL::double precision" : "w.wal_write_time";
        var walSyncTime = noWalView || has18 ? "NULL::double precision" : "w.wal_sync_time";
        var walStatsReset = noWalView ? "NULL::timestamp" : "(w.stats_reset AT TIME ZONE 'UTC')";

        /* wal_bytes is NUMERIC, not bigint - it is allowed to exceed 2^63 over a long uptime, which is
           exactly why upstream chose numeric. Cast to a bounded numeric so the store's column type is
           decidable, and carried through C# as decimal rather than long for the same reason. */
        var walBytes = noWalView ? "NULL::numeric(38,0)" : "w.wal_bytes::numeric(38,0)";

        /* #3955: which postmaster produced this snapshot. Not version- or flavour-gated: the function is core,
           readable by any login, and present on every major this collector applies to and on Aurora. AT TIME ZONE
           'UTC' for the stats_reset stamps' reason, and schema-qualified like every catalog read here. */
        const string postmasterStart = "(pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC')";

        /* #12106: the timeline id a promotion raises, with no restart. pg_control_checkpoint() has no pg_monitor grant, and a CASE
           inside the statement still fails it with 42501, so the call is named only when PgControlCheckpointCapability says the
           login can run it. Aurora replaces the WAL layer and answers failovers its own way, so it is never asked. NULL otherwise,
           which a read treats as unknown. pg_is_in_recovery() is core and needs no grant. */
        var timelineId = controlCheckpointGranted && !isAurora
            ? "(SELECT timeline_id FROM pg_catalog.pg_control_checkpoint())"
            : "NULL::integer";

        /* Naming the view in FROM is itself the 0A000, so the join has to go rather than just its
           columns. The two-line literal keeps the repository's CRLF instead of hardcoding a newline. */
        var fromClause = noWalView
            ? "FROM pg_catalog.pg_stat_bgwriter AS b"
            : @"FROM pg_catalog.pg_stat_bgwriter AS b
CROSS JOIN pg_catalog.pg_stat_wal AS w";

        return $@"
SELECT
    {numTimed}                              AS num_timed,
    {numRequested}                          AS num_requested,
    {numDone}                               AS num_done,
    {restartTimed}                          AS restartpoints_timed,
    {restartReq}                            AS restartpoints_req,
    {restartDone}                           AS restartpoints_done,
    {checkpointWrite}                       AS checkpoint_write_time_ms,
    {checkpointSync}                        AS checkpoint_sync_time_ms,
    {buffersWritten}                        AS buffers_written_checkpoint,
    {slruWritten}                           AS slru_written,
    {checkpointerReset}                     AS checkpointer_stats_reset,
    b.buffers_clean                         AS buffers_clean,
    b.maxwritten_clean                      AS maxwritten_clean,
    b.buffers_alloc                         AS buffers_alloc,
    {buffersBackend}                        AS buffers_backend,
    {buffersBackendFsync}                   AS buffers_backend_fsync,
    (b.stats_reset AT TIME ZONE 'UTC')      AS bgwriter_stats_reset,
    {walRecords}                            AS wal_records,
    {walFpi}                                AS wal_fpi,
    {walBytes}                              AS wal_bytes,
    {walBuffersFull}                        AS wal_buffers_full,
    {walWrite}                              AS wal_write,
    {walSync}                               AS wal_sync,
    {walWriteTime}                          AS wal_write_time_ms,
    {walSyncTime}                           AS wal_sync_time_ms,
    {walStatsReset}                         AS wal_stats_reset,
    {postmasterStart} AS postmaster_start_time,
    {timelineId}                            AS timeline_id,
    pg_catalog.pg_is_in_recovery()          AS in_recovery
{fromClause}";
    }

    public override string Name => "pg_write_stats";

    public override string TargetTable => "pg_write_stats";

    /// <summary>
    /// #6206: every major. <c>pg_stat_wal</c> is PostgreSQL 14+, but <c>pg_stat_bgwriter</c> long predates it, so
    /// below 14 the checkpoint and bgwriter columns are collected and the WAL columns are NULL (the query never
    /// names the missing view). Standbys included: <c>restartpoints_*</c> exists to describe exactly that case.
    /// <para>The floor binds the STOCK path only, since the Aurora path never names <c>pg_stat_wal</c>. It is
    /// left applying to both anyway: every Aurora major in the field is far above 14, and widening a gate
    /// would change what <see cref="CollectorEngineCapability"/> derives for a reason unrelated to the
    /// 0A000 this branch exists for. What matters is the direction it must NOT move - narrowing it to
    /// exclude Aurora would discard the checkpointer and bgwriter columns that Aurora does supply.</para>
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context)
        => new(BuildQueryText(context.Target.PostgresMajorVersion, context.Target.IsAurora, context.PgControlCheckpointGranted));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        /* ---- checkpointer ---- */
        new CollectorColumn("num_timed", CollectorColumnType.BigInt),
        new CollectorColumn("num_requested", CollectorColumnType.BigInt),
        new CollectorColumn("num_done", CollectorColumnType.BigInt),
        new CollectorColumn("restartpoints_timed", CollectorColumnType.BigInt),
        new CollectorColumn("restartpoints_req", CollectorColumnType.BigInt),
        new CollectorColumn("restartpoints_done", CollectorColumnType.BigInt),
        new CollectorColumn("checkpoint_write_time_ms", CollectorColumnType.Double),
        new CollectorColumn("checkpoint_sync_time_ms", CollectorColumnType.Double),
        new CollectorColumn("buffers_written_checkpoint", CollectorColumnType.BigInt),
        new CollectorColumn("slru_written", CollectorColumnType.BigInt),
        new CollectorColumn("checkpointer_stats_reset", CollectorColumnType.Timestamp),

        /* ---- background writer ---- */
        new CollectorColumn("buffers_clean", CollectorColumnType.BigInt),
        /* Times the bgwriter stopped a cleaning round because it hit bgwriter_lru_maxpages. Sustained
           non-zero is the "the background writer is capped, not idle" signal, and it is the one bgwriter
           column people most often never look at. */
        new CollectorColumn("maxwritten_clean", CollectorColumnType.BigInt),
        new CollectorColumn("buffers_alloc", CollectorColumnType.BigInt),
        new CollectorColumn("buffers_backend", CollectorColumnType.BigInt),
        new CollectorColumn("buffers_backend_fsync", CollectorColumnType.BigInt),
        new CollectorColumn("bgwriter_stats_reset", CollectorColumnType.Timestamp),

        /* ---- WAL ---- */
        new CollectorColumn("wal_records", CollectorColumnType.BigInt),
        /* Full-page images. Climbing FPI right after each checkpoint is the classic
           checkpoint_timeout-too-low shape, and it is only legible next to the checkpoint counters above -
           which is the argument for these three views being one collector. */
        new CollectorColumn("wal_fpi", CollectorColumnType.BigInt),
        new CollectorColumn("wal_bytes", CollectorColumnType.Decimal, 38, 0),
        new CollectorColumn("wal_buffers_full", CollectorColumnType.BigInt),
        new CollectorColumn("wal_write", CollectorColumnType.BigInt),
        new CollectorColumn("wal_sync", CollectorColumnType.BigInt),
        new CollectorColumn("wal_write_time_ms", CollectorColumnType.Double),
        new CollectorColumn("wal_sync_time_ms", CollectorColumnType.Double),
        new CollectorColumn("wal_stats_reset", CollectorColumnType.Timestamp),

        /* ---- the postmaster (#3955) ---- */
        /* Which postmaster produced the row. A clean restart keeps the counters and adds the shutdown checkpoint
           to num_requested, so the reads compare this across consecutive rows to tell a restart-spanning interval.
           LAST, so the positional COPY and an upgraded store's V139 ALTER agree on where it sits. */
        new CollectorColumn("postmaster_start_time", CollectorColumnType.Timestamp),

        /* ---- the timeline and the recovery state (#12106) ---- */
        /* A promotion moves neither the postmaster start nor any counter. The timeline id rises and in_recovery goes true to
           false, and the restart list reads both across consecutive rows. LAST, for V372's ALTER, same rule as above. */
        new CollectorColumn("timeline_id", CollectorColumnType.Integer),
        new CollectorColumn("in_recovery", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                NumTimed: Long(reader, 0),
                NumRequested: Long(reader, 1),
                NumDone: Long(reader, 2),
                RestartpointsTimed: Long(reader, 3),
                RestartpointsReq: Long(reader, 4),
                RestartpointsDone: Long(reader, 5),
                CheckpointWriteTimeMs: Double(reader, 6),
                CheckpointSyncTimeMs: Double(reader, 7),
                BuffersWrittenCheckpoint: Long(reader, 8),
                SlruWritten: Long(reader, 9),
                CheckpointerStatsReset: Stamp(reader, 10),
                BuffersClean: Long(reader, 11),
                MaxwrittenClean: Long(reader, 12),
                BuffersAlloc: Long(reader, 13),
                BuffersBackend: Long(reader, 14),
                BuffersBackendFsync: Long(reader, 15),
                BgwriterStatsReset: Stamp(reader, 16),
                WalRecords: Long(reader, 17),
                WalFpi: Long(reader, 18),
                WalBytes: reader.IsDBNull(19) ? null : reader.GetDecimal(19),
                WalBuffersFull: Long(reader, 20),
                WalWrite: Long(reader, 21),
                WalSync: Long(reader, 22),
                WalWriteTimeMs: Double(reader, 23),
                WalSyncTimeMs: Double(reader, 24),
                WalStatsReset: Stamp(reader, 25),
                PostmasterStartTime: Stamp(reader, 26),
                TimelineId: reader.IsDBNull(27) ? null : reader.GetInt32(27),
                InRecovery: reader.IsDBNull(28) ? null : reader.GetBoolean(28)));
        }

        return rows;

        /* Nullable throughout, and never a -1 sentinel. These are cumulative counters that get differenced
           at read time, and a sentinel differenced against a real value produces a garbage interval - the
           same reasoning PgIoStatsCollector records. Here NULL additionally carries a second meaning that
           matters more: "this major does not have this column at all". */
        static long? Long(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetInt64(ordinal);
        static double? Double(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetDouble(ordinal);
        static DateTime? Stamp(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetDateTime(ordinal);
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No stored deltas. Every column is a cumulative counter, and the windowed change is computed at
           read time against the recorded stats_reset - which is why all three resets are stored - and the
           recorded postmaster start, which is what tells a read a clean restart happened in between (#3955). */
        writer
            .Value(row.NumTimed)
            .Value(row.NumRequested)
            .Value(row.NumDone)
            .Value(row.RestartpointsTimed)
            .Value(row.RestartpointsReq)
            .Value(row.RestartpointsDone)
            .Value(row.CheckpointWriteTimeMs)
            .Value(row.CheckpointSyncTimeMs)
            .Value(row.BuffersWrittenCheckpoint)
            .Value(row.SlruWritten)
            .Value(row.CheckpointerStatsReset)
            .Value(row.BuffersClean)
            .Value(row.MaxwrittenClean)
            .Value(row.BuffersAlloc)
            .Value(row.BuffersBackend)
            .Value(row.BuffersBackendFsync)
            .Value(row.BgwriterStatsReset)
            .Value(row.WalRecords)
            .Value(row.WalFpi)
            .Value(row.WalBytes)
            .Value(row.WalBuffersFull)
            .Value(row.WalWrite)
            .Value(row.WalSync)
            .Value(row.WalWriteTimeMs)
            .Value(row.WalSyncTimeMs)
            .Value(row.WalStatsReset)
            .Value(row.PostmasterStartTime)
            .Value(row.TimelineId)
            .Value(row.InRecovery);
    }
}
