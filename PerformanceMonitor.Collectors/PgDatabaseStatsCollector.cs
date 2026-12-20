/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.Concurrent;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Four unrelated questions off one cheap view — <c>pg_stat_database</c> (#2539).
/// <para><b>Temp-file spills are the reason this exists.</b> <c>temp_files</c> / <c>temp_bytes</c> count the
/// work a query had to push to disk because <c>work_mem</c> could not hold its sort or hash. That is the
/// PostgreSQL answer to "why is this query slow", and it is the signal a stock PostgreSQL target had nowhere
/// else: <see cref="PgStatementStatsCollector"/> does carry per-query <c>temp_blks_written</c>, but it reads
/// <c>aurora_stat_statements()</c> and is Aurora-only, and even on Aurora it is a top-N over statements
/// <c>pg_stat_statements</c> still retains. This is the ground truth the per-query numbers are a share of.
/// </para>
/// <para>The other three ride along for free, because they are columns of the same row:
/// <c>blks_hit</c>/<c>blks_read</c> is the cache hit ratio every PostgreSQL DBA looks at first,
/// <c>deadlocks</c> is a server-recorded count we had no PostgreSQL source for at all, and
/// <c>xact_commit</c>/<c>xact_rollback</c> is how a rollback storm becomes visible.</para>
///
/// <para><b>And one level, since V133 (#3691): <c>numbackends</c></b>, the client backends connected to the
/// database at the instant of the read. It is the only column here that is NOT a cumulative counter — a
/// gauge sampled once a minute, never differenced — and it exists because the connection-saturation question
/// ("how full is <c>max_connections</c>") had no honest numerator: <c>pg_session_states</c> captures only the
/// sessions holding an old open transaction, so its count is the exceptions, not the population. Written from
/// this rung; read by nothing yet, so a store climbing through V133 accrues a day of it before any consumer
/// asks.</para>
///
/// <para><b>Per-database rows, stored per database</b> (#2539 asked for this to be argued rather than
/// inherited). Three reasons, in order of weight:</para>
/// <list type="number">
/// <item><b><c>stats_reset</c> is per database.</b> <c>pg_stat_reset()</c> resets the database it is
/// connected to, so each row carries its OWN reset timestamp and they routinely disagree. An aggregate would
/// have to pick one, and a reset of a single database would then corrupt the whole cluster's delta with
/// nothing left in the data to say so. Aggregation does not merely lose detail here, it destroys the one
/// signal that makes the deltas trustworthy.</item>
/// <item><b>The number is only actionable with the database attached.</b> "The cluster wrote 40 GB of temp
/// files" is a fact; "the reporting database wrote 40 GB of temp files while the OLTP database wrote none"
/// is a next step. Same for deadlocks and for a rollback ratio.</item>
/// <item><b>It costs nothing.</b> <c>pg_stat_database</c> is CLUSTER-WIDE — one row per database, readable
/// from whichever single database the collector is connected to. Unlike
/// <see cref="PgAutovacuumStatsCollector"/> this is not a per-database fan-out and opens no extra
/// connections, so the per-database grain is free rather than paid for.</item>
/// </list>
///
/// <para><b>The <c>datname IS NULL</c> row is kept, not filtered.</b> PostgreSQL emits one row with a NULL
/// database name for activity against SHARED relations (<c>pg_database</c>, <c>pg_authid</c>, and the rest of
/// the cluster-wide catalog). Its temp/deadlock/transaction counters are always zero, but its block counters
/// are not, so dropping it would silently understate the cluster's total block accesses and overstate the
/// hit ratio of everything else. It is labelled by the read rather than filtered by the collector, which
/// keeps the stored rows the same set <c>pg_stat_database</c> itself returns.</para>
///
/// <para><b>Cumulative since reset, differenced at read time</b> (every column but <c>numbackends</c>) — the same rule
/// <see cref="PgIoStatsCollector"/> follows, and for the same reason: the raw counter is what the server
/// reports, so storing it keeps every window recomputable and leaves no delta state to get out of step with
/// the samples.</para>
/// </summary>
public sealed class PgDatabaseStatsCollector : PostgresCollectorDefinitionBase<PgDatabaseStatsCollector.Row>
{
    public static PgDatabaseStatsCollector Instance { get; } = new();

    internal PgDatabaseStatsCollector()
    {
    }

    public readonly record struct Row(
        string? DatabaseName,
        long? XactCommit,
        long? XactRollback,
        long? BlksRead,
        long? BlksHit,
        long? TempFiles,
        long? TempBytes,
        long? Deadlocks,
        DateTime? StatsReset,
        int? Numbackends,
        long? Conflicts,
        long? ChecksumFailures,
        long? TupReturned,
        long? TupFetched,
        long? TupInserted,
        long? TupUpdated,
        long? TupDeleted,
        double? SessionTimeMs,
        double? ActiveTimeMs,
        double? IdleInTransactionTimeMs,
        long? Sessions,
        long? SessionsAbandoned,
        long? SessionsFatal,
        long? SessionsKilled,
        int? LockTableEntries = null,
        int? BackgroundWorkerCount = null,
        int? PreparedXactCount = null,
        long? OldestPreparedXactSeconds = null,
        long? ParallelWorkersToLaunch = null,
        long? ParallelWorkersLaunched = null);

    /* VERSION FLOORS, checked column by column rather than assumed, because getting one wrong takes the
       whole collection down every cycle with "column does not exist":

         xact_commit, xact_rollback, blks_read, blks_hit  : PostgreSQL 8.x. Present in every major anyone
                                                            could plausibly monitor.
         numbackends                                      : 8.x as well - the oldest column in the view.
                                                            Selected since V133 (#3691); it needed no gate
                                                            and got none.
         stats_reset                                      : 9.1.
         temp_files, temp_bytes, deadlocks                : 9.2.

       So the newest thing selected here landed well before the oldest major this repo sweeps (13), and
       there is nothing to gate on - which is why AppliesTo below is an unconditional true rather than a
       version floor copied from pg_stat_io. The columns deliberately NOT selected are the ones that would
       have needed a gate, and each was left out on its own merits rather than for the version alone. Since
       V367 (#12053) the session columns (14+) and checksum_failures (12+) are kept behind the
       gates in BuildQueryText, and the tuple counters are selected with no gate. Since V386 (#12134) the two parallel
       worker counters (18+) are kept behind a gate too. Still left out:

         checksum_last_failure                                 : 12+

       blk_read_time / blk_write_time are 9.2 columns and are also left out, for a semantic reason rather
       than a version one: they read 0 both when track_io_timing is OFF and when no I/O happened, and this
       table has no third value to tell those apart. pg_stat_io - already collected on 16+ - carries the same
       measure WITH a NULL for "not tracked", so an ambiguous copy of it here would be strictly worse than
       the source we already have.

       PostgreSQL 15 moved the cumulative statistics system into shared memory and made stats survive a
       clean shutdown; it changed neither the names nor the meanings of any column selected here, so it is
       not a version break for this collector. It IS why a crash restart shows as a reset: the discarded
       counters come back at zero with a fresh stats_reset, which is exactly what the read reports.

       stats_reset is `timestamp with time zone`; AT TIME ZONE 'UTC' rather than ::timestamp, because the
       cast renders in the SESSION's TimeZone and the store contract is naive UTC.

       numbackends is selected LAST, after stats_reset, because it was added LAST (V133, #3691): the payload
       is positional on both the reader ordinal and the COPY column list, and an upgraded store's ALTER can
       only append. It is the one LEVEL in a row of counters - the backends connected to the database at the
       instant of the read, client sessions only (background workers are not counted) - so a reader must
       never difference it; it is the connection-saturation numerator the analysis wanted and
       pg_session_states could not honestly supply. */
    /* #12053 (V367): the tuple counters and conflicts (8.3 and 9.1) need no gate. checksum_failures is a PostgreSQL 12
       column and the seven session columns are 14 and later, so below those they are selected as NULL: NULL means the
       server has no such column and is never a zero. An unknown version (0) takes the NULL form too, the direction that
       cannot fail with "column does not exist". */
    internal static string BuildQueryText(int postgresMajorVersion)
    {
        var checksumColumn = postgresMajorVersion >= 12
            ? "d.checksum_failures"
            : "NULL::bigint";
        var sessionColumns = postgresMajorVersion >= 14
            ? @"d.session_time                         AS session_time,
    d.active_time                          AS active_time,
    d.idle_in_transaction_time             AS idle_in_transaction_time,
    d.sessions                             AS sessions,
    d.sessions_abandoned                   AS sessions_abandoned,
    d.sessions_fatal                       AS sessions_fatal,
    d.sessions_killed                      AS sessions_killed"
            : @"NULL::double precision                 AS session_time,
    NULL::double precision                 AS active_time,
    NULL::double precision                 AS idle_in_transaction_time,
    NULL::bigint                           AS sessions,
    NULL::bigint                           AS sessions_abandoned,
    NULL::bigint                           AS sessions_fatal,
    NULL::bigint                           AS sessions_killed";

        /* #12134 (V386): parallel_workers_to_launch and parallel_workers_launched are PostgreSQL 18 columns, so below 18 (and
           for an unknown version, 0) they are selected as NULL: NULL is "the server has no such column", never zero. */
        var parallelColumns = postgresMajorVersion >= 18
            ? @"d.parallel_workers_to_launch           AS parallel_workers_to_launch,
    d.parallel_workers_launched            AS parallel_workers_launched"
            : @"NULL::bigint                           AS parallel_workers_to_launch,
    NULL::bigint                           AS parallel_workers_launched";

                /* V382 (#12134): the instance-wide capacity gauges, taken once per capture and kept on the shared-objects row
           (datname IS NULL) only, so the other rows of the capture carry NULL and the table does not grow by four columns
           per database. pg_stat_database has emitted that row since PostgreSQL 12, so on 10 and 11 there is no such row and these four gauges are missing, with no message. Each is NULL, never zero,
           when it could not be counted.

           lock_table_entries: pg_locks rows that are not fast-path. A fast-path lock (weak relation locks, up to 16 per
           backend) is held in the backend's own slot and takes no entry in the shared lock table, so counting it would read
           a busy server as full. background_worker_count: the pg_stat_activity rows that hold a max_worker_processes slot,
           which is every backend_type except the client, auxiliary and autovacuum processes listed (parallel workers,
           logical replication launcher and workers, and extension workers such as a scheduler launcher count). The
           autovacuum launcher and workers are limited by autovacuum_max_workers, not by this setting. backend_type is a
           privileged column that reads NULL for a backend the login may not see, and a count over rows with a NULL type
           would read low, so one NULL type makes the whole count NULL. prepared_xact_count and the age of the oldest one
           (seconds, from pg_prepared_xacts.prepared) need no privilege. */
        const string instance = @"
WITH inst AS
(
    SELECT
        (SELECT count(*) FROM pg_catalog.pg_locks AS l WHERE NOT l.fastpath)::int       AS lock_table_entries,
        (SELECT CASE WHEN count(*) FILTER (WHERE a.backend_type IS NULL) > 0 THEN NULL
                     ELSE count(*) FILTER (WHERE a.backend_type NOT IN
                         ('client backend', 'autovacuum launcher', 'autovacuum worker', 'background writer', 'checkpointer',
                          'archiver', 'startup', 'walreceiver', 'walsender', 'walwriter', 'standalone backend',
                          'slotsync worker', 'io worker', 'walsummarizer')) END
         FROM pg_catalog.pg_stat_activity AS a)::int                                  AS background_worker_count,
        (SELECT count(*) FROM pg_catalog.pg_prepared_xacts)::int                      AS prepared_xact_count,
        (SELECT floor(extract(epoch FROM (clock_timestamp() - min(p.prepared))))::bigint
         FROM pg_catalog.pg_prepared_xacts AS p)                                      AS oldest_prepared_xact_seconds
)";
        return instance + $@"
SELECT
    d.datname                              AS database_name,
    d.xact_commit                          AS xact_commit,
    d.xact_rollback                        AS xact_rollback,
    d.blks_read                            AS blks_read,
    d.blks_hit                             AS blks_hit,
    d.temp_files                           AS temp_files,
    d.temp_bytes                           AS temp_bytes,
    d.deadlocks                            AS deadlocks,
    (d.stats_reset AT TIME ZONE 'UTC')     AS stats_reset,
    d.numbackends                          AS numbackends,
    d.conflicts                            AS conflicts,
    {checksumColumn}                    AS checksum_failures,
    d.tup_returned                         AS tup_returned,
    d.tup_fetched                          AS tup_fetched,
    d.tup_inserted                         AS tup_inserted,
    d.tup_updated                          AS tup_updated,
    d.tup_deleted                          AS tup_deleted,
    {sessionColumns},
    CASE WHEN d.datname IS NULL THEN inst.lock_table_entries END              AS lock_table_entries,
    CASE WHEN d.datname IS NULL THEN inst.background_worker_count END         AS background_worker_count,
    CASE WHEN d.datname IS NULL THEN inst.prepared_xact_count END             AS prepared_xact_count,
    CASE WHEN d.datname IS NULL THEN inst.oldest_prepared_xact_seconds END    AS oldest_prepared_xact_seconds,
    {parallelColumns}
FROM pg_catalog.pg_stat_database AS d
CROSS JOIN inst
ORDER BY d.datname";
    }

    /// <summary>The statement for a server whose version is unknown: the checksum and session columns come back NULL.</summary>
    internal static readonly string QueryText = BuildQueryText(0);

    public override string Name => "pg_database_stats";

    /// <summary>
    /// <c>pg_database_stats</c>, NOT <c>pg_stat_database</c>. <c>pg_catalog</c> is searched implicitly and
    /// FIRST, so a store table named after the catalog view would break <c>CREATE INDEX</c> with 42809 and,
    /// far worse, make every unqualified read in the store resolve to the MONITORING store's own
    /// <c>pg_stat_database</c> — returning the store's own statistics as though they were the target's.
    /// <c>CollectorTableCatalogShadowTests</c> asserts this against a live catalog; the <c>_stats</c> suffix
    /// is the house pattern (<c>pg_replication_slots</c> → <c>pg_replication_slot_stats</c>).
    /// </summary>
    public override string TargetTable => "pg_database_stats";

    /// <summary>
    /// Every PostgreSQL target, with no gate at all — and each half of that is a decision rather than an
    /// omission.
    ///
    /// <para><b>No version floor,</b> because there is nothing to floor: the newest column selected arrived
    /// in 9.2 (see the version audit above <see cref="QueryText"/>). Copying
    /// <see cref="PgIoStatsCollector"/>'s PG16 gate by reflex would have gated off a view that has worked
    /// since 2012.</para>
    ///
    /// <para><b>No Aurora gate,</b> because this is core PostgreSQL and is the only temp-file signal a STOCK
    /// PostgreSQL target has at all — <see cref="PgStatementStatsCollector"/> reads
    /// <c>aurora_stat_statements()</c> and is Aurora-only.</para>
    ///
    /// <para><b>No recovery gate,</b> and that is the one worth arguing rather than assuming. A standby keeps
    /// its OWN <c>pg_stat_database</c> counters — its own block reads and hits, and its own
    /// <c>temp_files</c>, because a sort on a read replica spills exactly the way it does on the writer.
    /// Reporting queries are routinely aimed at readers precisely because they are heavy, so the replica is
    /// where a spill is MOST likely and gating it off would blind the collector to the condition on the
    /// instance most likely to have it. This follows <see cref="PgBlockingCollector"/> and
    /// <see cref="PgIoStatsCollector"/>, not <see cref="PgAutovacuumStatsCollector"/>, whose source really
    /// does report zeros on a replica.</para>
    ///
    /// <para>Reading no <see cref="CollectorTargetInfo"/> fact is also what keeps this clear of
    /// <c>EveryFactAPostgresGateReads_IsVariedBySweepOrFixedByKind</c>: there is no fact for the kind sweep
    /// to have to vary, so no swept shape can fail the gate and no permanent-gap claim can be manufactured
    /// from it.</para>
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        /* The row's identity and the key any read differences on. NULL is a legitimate value here — the
           shared-relations row — and PARTITION BY / GROUP BY both treat NULLs as one group, so it keys
           correctly without a sentinel. */
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        /* Commits and rollbacks, whose RATIO is the finding: a rollback storm is invisible in a rollback
           count alone, because a busy database legitimately rolls back more transactions than a quiet one. */
        new CollectorColumn("xact_commit", CollectorColumnType.BigInt),
        new CollectorColumn("xact_rollback", CollectorColumnType.BigInt),
        /* Blocks found in shared_buffers versus blocks that had to be fetched. blks_read is NOT a disk-read
           count: a "miss" here may still be served by the OS page cache or, on Aurora, by the storage
           layer's own cache. It bounds the problem rather than measuring the disk, which is what the read
           says when it reports the ratio. */
        new CollectorColumn("blks_read", CollectorColumnType.BigInt),
        new CollectorColumn("blks_hit", CollectorColumnType.BigInt),
        /* The reason this collector exists. Both are needed: temp_files without temp_bytes cannot separate
           a thousand tiny spills from one enormous one, and those want different answers (a per-query
           work_mem bump versus a plan or index fix). */
        new CollectorColumn("temp_files", CollectorColumnType.BigInt),
        new CollectorColumn("temp_bytes", CollectorColumnType.BigInt),
        /* Server-recorded, unlike pg_blocking's periodic sample: PostgreSQL's deadlock detector increments
           this whether or not anyone was looking, so a zero here really is an all-clear for the window
           rather than "none was sampled". */
        new CollectorColumn("deadlocks", CollectorColumnType.BigInt),
        /* The explicit reset signal, and the load-bearing column of the set. Counter arithmetic can only
           see a reset that made a counter go BACKWARDS; a reset followed by enough activity to climb back
           past the old value inside one collection interval is invisible to the differences and visible
           here. That case is why this is stored rather than inferred. */
        new CollectorColumn("stats_reset", CollectorColumnType.Timestamp),
        /* V133 (#3691): the one LEVEL in the row. pg_stat_database.numbackends is the number of client
           backends connected to this database at the instant of the read - a gauge sampled every minute,
           universal (PostgreSQL 8.x), and the honest numerator for "how full is max_connections", which
           pg_session_states cannot answer because it captures only sessions holding an old open
           transaction. NULL on every row written before the rung, which a reader must read as "not
           sampled" and never as zero connections. Appended LAST, because an ALTER on an existing store can
           only append and the writer is positional. Written from this rung; read by nothing yet - the
           saturation consumer is a follow-on lane. */
        new CollectorColumn("numbackends", CollectorColumnType.Integer),
        /* V367 (#12053): the rest of the row's counters, appended after numbackends for the same reason that column
           was last (a positional writer and an ALTER that can only append). All cumulative since stats_reset, so a
           read differences them. NULL on every row written before the rung and, for the seven session columns,
           on a server older than 14: NULL is "not sampled", never zero. The three time columns are milliseconds
           PostgreSQL accumulates as double precision. */
        new CollectorColumn("conflicts", CollectorColumnType.BigInt),
        new CollectorColumn("checksum_failures", CollectorColumnType.BigInt),
        new CollectorColumn("tup_returned", CollectorColumnType.BigInt),
        new CollectorColumn("tup_fetched", CollectorColumnType.BigInt),
        new CollectorColumn("tup_inserted", CollectorColumnType.BigInt),
        new CollectorColumn("tup_updated", CollectorColumnType.BigInt),
        new CollectorColumn("tup_deleted", CollectorColumnType.BigInt),
        new CollectorColumn("session_time", CollectorColumnType.Double),
        new CollectorColumn("active_time", CollectorColumnType.Double),
        new CollectorColumn("idle_in_transaction_time", CollectorColumnType.Double),
        new CollectorColumn("sessions", CollectorColumnType.BigInt),
        new CollectorColumn("sessions_abandoned", CollectorColumnType.BigInt),
        new CollectorColumn("sessions_fatal", CollectorColumnType.BigInt),
        new CollectorColumn("sessions_killed", CollectorColumnType.BigInt),
        /* V382 (#12134): instance-wide capacity gauges, on the datname IS NULL row of each capture only (NULL on the
           others, on every row written before the rung, and for a count the login could not make). Levels, never
           differenced, and every capture rather than one in FillInterval: they are four numbers a capture. */
        new CollectorColumn("lock_table_entries", CollectorColumnType.Integer),
        new CollectorColumn("background_worker_count", CollectorColumnType.Integer),
        new CollectorColumn("prepared_xact_count", CollectorColumnType.Integer),
        new CollectorColumn("oldest_prepared_xact_seconds", CollectorColumnType.BigInt),
        /* V386 (#12134): the parallel worker counters of PostgreSQL 18 and later, cumulative since stats_reset, appended
           last for the positional writer. to_launch is the workers queries were planned to start, launched the workers
           that started, so the gap is what max_parallel_workers or max_worker_processes refused. NULL below 18 and on a
           row written before the rung: never zero. Kept on the same fill capture as the V367 counters. */
        new CollectorColumn("parallel_workers_to_launch", CollectorColumnType.BigInt),
        new CollectorColumn("parallel_workers_launched", CollectorColumnType.BigInt),
    };

    /* #12053 (V367): the fourteen counters added to this table by V367, and the two parallel worker counters V386 added (#12134), are kept on one capture in FillInterval, not on all of
       them. The table is written every minute, and the columns took about 68 percent more per row, against an agreed
       limit of about 10 percent. A NULL column costs only its null-bitmap bit, so the other captures write NULL.
       The collection_time each target last filled them is kept here, in memory, so the first capture after a start
       fills them too. The counters are cumulative, so a read that differences the filled rows loses nothing but
       resolution. A host restart or a second service only adds a fill. The fill is claimed when the
       capture is read, before the store write, so a write that fails (or a cycle abandoned after the read) loses that
       fill until the next claim, up to FillInterval later. */
    internal static readonly TimeSpan FillInterval = TimeSpan.FromMinutes(15);

    private readonly ConcurrentDictionary<int, DateTime> _lastFilled = new();

    /// <summary>True when this capture of <paramref name="serverId"/> keeps the V367 counters, and records it when so.</summary>
    internal bool ClaimCounterFill(int serverId, DateTime collectionTime)
    {
        var fill = !_lastFilled.TryGetValue(serverId, out var last) || collectionTime - last >= FillInterval;
        if (fill)
        {
            _lastFilled[serverId] = collectionTime;
        }

        return fill;
    }

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                XactCommit: Long(reader, 1),
                XactRollback: Long(reader, 2),
                BlksRead: Long(reader, 3),
                BlksHit: Long(reader, 4),
                TempFiles: Long(reader, 5),
                TempBytes: Long(reader, 6),
                Deadlocks: Long(reader, 7),
                StatsReset: reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                Numbackends: reader.IsDBNull(9) ? null : reader.GetInt32(9),
                Conflicts: Long(reader, 10),
                ChecksumFailures: Long(reader, 11),
                TupReturned: Long(reader, 12),
                TupFetched: Long(reader, 13),
                TupInserted: Long(reader, 14),
                TupUpdated: Long(reader, 15),
                TupDeleted: Long(reader, 16),
                SessionTimeMs: reader.IsDBNull(17) ? null : reader.GetDouble(17),
                ActiveTimeMs: reader.IsDBNull(18) ? null : reader.GetDouble(18),
                IdleInTransactionTimeMs: reader.IsDBNull(19) ? null : reader.GetDouble(19),
                Sessions: Long(reader, 20),
                SessionsAbandoned: Long(reader, 21),
                SessionsFatal: Long(reader, 22),
                SessionsKilled: Long(reader, 23),
                LockTableEntries: reader.IsDBNull(24) ? null : reader.GetInt32(24),
                BackgroundWorkerCount: reader.IsDBNull(25) ? null : reader.GetInt32(25),
                PreparedXactCount: reader.IsDBNull(26) ? null : reader.GetInt32(26),
                OldestPreparedXactSeconds: Long(reader, 27),
                ParallelWorkersToLaunch: Long(reader, 28),
                ParallelWorkersLaunched: Long(reader, 29)));
        }

        if (!ClaimCounterFill(context.ServerId, context.CollectionTime))
        {
            for (var i = 0; i < rows.Count; i++)
            {
                rows[i] = rows[i] with
                {
                    Conflicts = null, ChecksumFailures = null, TupReturned = null, TupFetched = null, TupInserted = null,
                    TupUpdated = null, TupDeleted = null, SessionTimeMs = null, ActiveTimeMs = null, IdleInTransactionTimeMs = null,
                    Sessions = null, SessionsAbandoned = null, SessionsFatal = null, SessionsKilled = null,
                    ParallelWorkersToLaunch = null, ParallelWorkersLaunched = null,
                };
            }
        }

        return rows;

        /* Nullable, like pg_io_stats and for the same reason: these are cumulative counters that get
           differenced, and the -1 "not applicable" sentinel the LEVEL collectors use would produce a
           garbage interval when subtracted from a real value. NULL propagates through the subtraction and
           drops out of the sum instead. stats_reset is genuinely NULL until the first reset ever, which is
           the common case and means "no reset recorded" - a crash restart discards the counters without
           setting it (#7456), which is why the read also watches the counters fall. */
        static long? Long(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetInt64(ordinal);
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DatabaseName)
            .Value(row.XactCommit)
            .Value(row.XactRollback)
            .Value(row.BlksRead)
            .Value(row.BlksHit)
            .Value(row.TempFiles)
            .Value(row.TempBytes)
            .Value(row.Deadlocks)
            .Value(row.StatsReset)
            .Value(row.Numbackends)
            .Value(row.Conflicts)
            .Value(row.ChecksumFailures)
            .Value(row.TupReturned)
            .Value(row.TupFetched)
            .Value(row.TupInserted)
            .Value(row.TupUpdated)
            .Value(row.TupDeleted)
            .Value(row.SessionTimeMs)
            .Value(row.ActiveTimeMs)
            .Value(row.IdleInTransactionTimeMs)
            .Value(row.Sessions)
            .Value(row.SessionsAbandoned)
            .Value(row.SessionsFatal)
            .Value(row.SessionsKilled)
            .Value(row.LockTableEntries)
            .Value(row.BackgroundWorkerCount)
            .Value(row.PreparedXactCount)
            .Value(row.OldestPreparedXactSeconds)
            .Value(row.ParallelWorkersToLaunch)
            .Value(row.ParallelWorkersLaunched);
    }
}
