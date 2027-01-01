/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The <see cref="Fact.Source"/> values a PostgreSQL-target pass emits (#3542), <c>pg_</c>-prefixed so no SQL Server amplifier,
/// tuning-class cap or <see cref="FactAdvice"/> arm matches them.
/// </summary>
/// <remarks>
/// Names end in <c>Source</c> because <c>FactSourceRegistryTests</c> sweeps <c>Source = "…"</c> against
/// <see cref="FactScorer.KnownSources"/>.
/// <c>coverage</c> is engine-neutral (<see cref="WindowCoverage.FactSource"/>). Anomaly facts keep <c>"anomaly"</c>.
/// </remarks>
public static class PgTargetSources
{
    /// <summary>Server-setting facts (<c>CONFIG_PG_*</c>) and the point-in-time registry facts.</summary>
    public const string ConfigSource = "pg_config";

    /// <summary>Durability posture (<c>fsync</c>, <c>full_page_writes</c>, <c>synchronous_commit</c>) — D6:
    /// posture-only, never a performance argument, structurally isolated from every amplifier and edge.</summary>
    public const string PostureSource = "pg_posture";

    /// <summary>Checkpoint / WAL pressure from <c>pg_write_stats</c>.</summary>
    public const string WriteSource = "pg_write";

    /// <summary>Buffer-cache pressure composite (hit ratio, evictions, bgwriter).</summary>
    public const string BufferSource = "pg_buffer";

    /// <summary>Connection saturation and session-state facts from <c>pg_session_states</c>.</summary>
    public const string SessionsSource = "pg_sessions";

    /// <summary>Autovacuum backlog, wraparound trend and xmin hold.</summary>
    public const string VacuumSource = "pg_vacuum";

    /// <summary>Wait-profile facts — Aurora deltas or the stock sampling estimate (<c>is_sampled</c>).</summary>
    public const string WaitsSource = "pg_waits";

    /// <summary>Temp-file spill from <c>pg_database_stats</c>.</summary>
    public const string TempSource = "pg_temp";

    /// <summary>Top statements (<c>PG_BAD_ACTOR_*</c>) from <c>pg_statement_stats</c>.</summary>
    public const string QueriesSource = "pg_queries";

    /// <summary>Per-database counter facts (TPS, hit ratio, deadlock rate) from <c>pg_database_stats</c>.</summary>
    public const string DatabaseSource = "pg_database";

    /// <summary>Instance CPU from <c>pg_cpu_utilization</c> — Aurora / Performance Insights only.</summary>
    public const string CpuSource = "pg_cpu";

    /* ── v2 (#3691) sources, declared by the v2 plumbing lane and filled by lanes 11–13. ── */

    /// <summary>Data-file I/O latency facts from <c>pg_io_stats</c> (<c>pg_stat_io</c>, PostgreSQL 16+; lane 11).</summary>
    public const string IoSource = "pg_io";

    /// <summary>Replication lag and slot-retention facts from <c>pg_replication_stats</c> /
    /// <c>pg_replication_slot_stats</c> (lane 12).</summary>
    public const string ReplicationSource = "pg_replication";

    /// <summary>Table and index bloat TRENDS from <c>pg_table_bloat_stats</c> (hourly) / <c>pg_index_bloat</c>
    /// (daily) — sparser cadences than the one-minute witness, so every fact here states its own sample count
    /// (lane 13).</summary>
    public const string BloatSource = "pg_bloat";

    /* ── wave 3 (#3691) source, declared by the between-waves batch and filled by lane 17. ── */

    /// <summary>Blocking-chain, lock-wait-event and long-running-query facts from <c>pg_blocking_edges</c> (the
    /// sampled chain edges, <c>BlockingChainReconstructor</c>'s input), <c>pg_log_events</c> (the <c>lock_wait</c>
    /// family — the engine's own written blocked-process report) and <c>pg_session_states</c> (design §2a; lane 17).</summary>
    public const string BlockingSource = "pg_blocking";

    /* ── v3 (#3691) sources, declared by the v3 plumbing lane and filled by lanes 27 / 28 / 32. ── */

    /// <summary>Plan-shape facts from <c>pg_plan_capture</c> (auto_explain captures keyed by <c>query_id</c> and
    /// <c>plan_hash</c>) joined to <c>pg_statement_stats</c> (the per-statement counters the step-change is read
    /// from) and, for the predicate side, <c>pg_column_stats</c> / <c>pg_predicate_stats</c> (design §6; lane 27,
    /// with lane 30's Seq-Scan advisory in the same family).</summary>
    public const string PlansSource = "pg_plans";

    /// <summary>Kernel-time facts from <c>pg_kernel_stats</c> — <c>pg_stat_kcache</c>'s per-statement user and
    /// system CPU time, the self-hosted CPU PROXY where the Aurora capacity percent does not exist; the extension's
    /// presence is read from <c>pg_extension_availability</c>, never inferred from the table (lane 28).</summary>
    public const string KernelSource = "pg_kernel";

    /// <summary>Memory-composition and host-memory facts: the arithmetic over <c>pg_server_config</c>
    /// (<c>shared_buffers</c>, <c>max_connections</c>, <c>work_mem</c>, <c>maintenance_work_mem</c>,
    /// <c>autovacuum_max_workers</c>) against the host's <c>memory_total_bytes</c>, which rides <c>pg_cpu_utilization</c>'s
    /// row since V136 (there is NO <c>pg_host_memory</c> table), and the host's free-plus-cached share on Aurora.</summary>
    public const string MemorySource = "pg_memory";

    /// <summary>Object-growth facts from <c>pg_database_size_stats</c>, the hourly per-database size series (V136).
    /// <c>size_bytes</c> is NULL where the monitoring role may not size the database, and <c>total_bytes</c> is NULL on
    /// every row when any database is unsized. The family reads a TREND across a fourteen-day lookback, never a spot size.
    /// Every bar is unmeasured and the family says so on every fact it emits.</summary>
    public const string GrowthSource = "pg_growth";

    /// <summary>The prefix every PostgreSQL-target source carries; the shared scorer routes on it.</summary>
    public const string Prefix = "pg_";

    /// <summary>Every PostgreSQL-target source, sorted ordinally — the shape <see cref="FactScorer.KnownSources"/>
    /// keeps, so the two lists can be compared without re-sorting.</summary>
    public static readonly IReadOnlyList<string> All = new[]
    {
        BloatSource, BlockingSource, BufferSource, ConfigSource, CpuSource, DatabaseSource, GrowthSource, IoSource, KernelSource,
        MemorySource, PlansSource, PostureSource, QueriesSource, ReplicationSource, SessionsSource, TempSource, VacuumSource,
        WaitsSource, WriteSource,
    };

    /// <summary>Whether <paramref name="source"/> is a PostgreSQL-target source.</summary>
    public static bool IsPgSource(string? source) =>
        source is not null && source.StartsWith(Prefix, StringComparison.Ordinal);
}

/// <summary>
/// The PostgreSQL-target fact vocabulary (#3542, #3691), declared once so a renamed key fails to compile instead of orphaning
/// persisted <c>root_fact_key</c> values.
/// </summary>
/// <remarks>No key may collide with a SQL Server key by prefix. A declared key lets a graph edge or advice block stay inert until its fact
/// exists.</remarks>
public static class PgTargetFactKeys
{
    /* ── Plumbing (this lane): the one point-in-time registry fact the skeleton emits. ── */

    /// <summary>The target's PostgreSQL major, from <c>servers.postgres_major_version</c>, the twin of
    /// <c>SERVER_MAJOR_VERSION</c>. Value = major, metadata <c>is_aurora</c> = 0/1 from the registry kind. Base severity 0,
    /// context only, so a PostgreSQL pass always has a fact to score and the flavour disclosure has a fact to hang on.</summary>
    public const string ServerMajorVersion = "PG_SERVER_MAJOR_VERSION";

    /* ── Lane 2 — the two knobs and their workload co-fires. ── */

    public const string ConfigSharedBuffers = "CONFIG_PG_SHARED_BUFFERS";
    public const string ConfigMaxWalSize = "CONFIG_PG_MAX_WAL_SIZE";
    public const string ConfigEffectiveCacheSize = "CONFIG_PG_EFFECTIVE_CACHE_SIZE";
    public const string ConfigRandomPageCost = "CONFIG_PG_RANDOM_PAGE_COST";
    public const string ConfigTrackIoTiming = "CONFIG_PG_TRACK_IO_TIMING";
    public const string ConfigCheckpointTimeout = "CONFIG_PG_CHECKPOINT_TIMEOUT";
    public const string ConfigWalCompression = "CONFIG_PG_WAL_COMPRESSION";
    public const string ConfigStatStatementsMissing = "CONFIG_PG_STAT_STATEMENTS_MISSING";
    /// <summary>pg_stat_statements evicted statements in at least <see cref="EvictionFinding.MinEvictingHours"/> of
    /// the last <see cref="EvictionFinding.WindowHours"/> hours with no statements-epoch change in them. Presence-based
    /// (Value = the evicting hours), scores the 0.4 advisory base, and is never emitted when the eviction count is
    /// unknown. <c>Metadata["max_entries"]</c> carries <c>pg_stat_statements.max</c> when recorded.</summary>
    public const string ConfigStatStatementsEviction = "CONFIG_PG_STAT_STATEMENTS_EVICTION";
    /// <summary>#12050: a database runs one statement (one fingerprint, across databases) markedly slower, by mean execution time, than the median database.
    /// Presence-based: emitted only when the database's extra statement time per hour reaches <see cref="PgTargetScorer.SlowerDatabaseFloorSecondsPerHour"/> (#12213).
    /// Value = multiple of the median, <c>ObjectName</c> = fingerprint, <c>DatabaseName</c> = the slow database, <c>Metadata</c> = <see cref="SlowerDatabaseFinding"/>'s keys.
    /// On <see cref="PgTargetSources.QueriesSource"/>. A measured symptom with no <c>CONFIG_PG_</c> prefix (<c>audit_config</c> never projects it), not an advisory root.</summary>
    public const string SlowerDatabase = "PG_SLOWER_DATABASE";
    /// <summary>#12052: a sequence, or the integer key column it feeds, is in the warning band of <c>get_pg_sequence_capacity</c>.
    /// Presence-based: emitted only when a readable, non-cycling sequence is in that band (Value = 1 warning, 2 critical), so analysis and the read agree.
    /// No <c>CONFIG_PG_</c> prefix, so <c>audit_config</c> never projects it. <c>ObjectName</c> = the worst sequence, <c>DatabaseName</c> its database.</summary>
    public const string SequenceHeadroom = "PG_SEQUENCE_HEADROOM";
    /// <summary>#12099: a PostgreSQL standby has stopped replaying: its WAL receiver is not streaming, replay is paused, or WAL has been received and not replayed
    /// for longer than <c>StandbyStalledFinding.ReplayLagSecondsThreshold</c>. Presence-based like the sequence fact: it exists only when the newest
    /// <c>pg_standby_stats</c> sample shows one of the three, and Value = how many of them hold (1 to 3). Not a <c>CONFIG_PG_</c> key (it is not a setting), and it
    /// scores <see cref="PgTargetScorer.StandbyStalledSeverity"/>, past the 0.5 line, so it roots a card.</summary>
    public const string StandbyStalled = "PG_STANDBY_STALLED";
    /// <summary>#12188: recovery conflicts cancelled queries on a standby inside the window. Value = the cancels summed over the kinds, read from the cumulative
    /// <c>pg_standby_stats</c> counters through <c>DarlingPgStandbyStatsReader</c>, which drops a step across a reset. Presence-based, not a <c>CONFIG_PG_</c> key, and
    /// it scores <see cref="PgTargetScorer.StandbyConflictsSeverity"/>, past the 0.5 line, so it roots a card.</summary>
    public const string StandbyConflicts = "PG_STANDBY_CONFLICTS";
    /// <summary>#12188: <c>synchronous_standby_names</c> requires more synchronous or quorum standbys than the newest <c>pg_stat_replication</c> sample shows connected, so
    /// commits on the primary wait. Value = how many are missing. Not a <c>CONFIG_PG_</c> key (it is a measured shortfall, not a setting check), and it scores
    /// <see cref="PgTargetScorer.SyncStandbyMissingSeverity"/>.</summary>
    public const string SyncStandbyMissing = "PG_SYNC_STANDBY_MISSING";
    /// <summary>#12094: settings the newest <c>pg_server_config</c> snapshot marks <c>pending_restart</c>, where the file and the running server disagree until restart.
    /// Presence-based, Value = how many are pending. <c>ObjectName</c> lists the settings with the value each is running now (the pending file value is not collected).
    /// A <c>CONFIG_PG_</c> key that roots a card on a quiet server (<see cref="ConfigAdvisoryRoots"/> admits only <c>CONFIG_PG_</c> and posture keys).
    /// <c>audit_config</c> lists one row for it, named by <see cref="ConfigPgSettingName"/>.</summary>
    public const string PendingRestart = "CONFIG_PG_PENDING_RESTART";
    /// <summary>#12191: PostgreSQL 17 or later reports <c>huge_pages_status</c> = <c>off</c> while <c>shared_buffers</c> reaches <see cref="PgTargetScorer.HugePagesMinSharedBuffersMb"/>.
    /// Not emitted below 17, on Aurora (the parameter group owns it), or with huge pages in use. Value = <c>shared_buffers</c> in MB,
    /// <c>Metadata["bytes"]</c> its exact size, <c>Metadata["huge_pages_needed"]</c> = <c>shared_memory_size_in_huge_pages</c> (PostgreSQL 15 and later).
    /// A convention-style advisory like <see cref="ConfigSharedBuffers"/>, so it is in <see cref="ConfigAdvisoryRoots"/>.</summary>
    public const string ConfigHugePages = "CONFIG_PG_HUGE_PAGES";
    /// <summary>#13465: a setting whose server value the monitoring login or its database overrides, one fact per setting, named by
    /// <c>ObjectName</c>. Never graded.</summary>
    public const string ConfigHiddenByLogin = "CONFIG_PG_HIDDEN_BY_LOGIN";
    /// <summary>#12816: a <c>pg_security_checks</c> check whose state is <c>warning</c> in the newest stored rows, one fact per check. No CONFIG_PG_ prefix, so
    /// <c>audit_config</c> lists no setting row. In <see cref="ConfigAdvisoryRoots"/>. Value = rules (hba), databases (the two per-database checks) or 1.
    /// <c>ObjectName</c> = where: the first rule's line, or the database names.</summary>
    public const string SecurityHbaNoPassword = "PG_SECURITY_HBA_NO_PASSWORD";
    public const string SecurityHbaClearPassword = "PG_SECURITY_HBA_CLEAR_PASSWORD";
    public const string SecurityPasswordEncryption = "PG_SECURITY_PASSWORD_ENCRYPTION";
    public const string SecurityUnencryptedSessions = "PG_SECURITY_UNENCRYPTED_SESSIONS";
    public const string SecurityPublicSchemaCreate = "PG_SECURITY_PUBLIC_SCHEMA_CREATE";
    /// <summary>#12054: a statement spent at least <see cref="JitShareFinding.MinShare"/> of its execution plus JIT time, and <see cref="JitShareFinding.MinJitMs"/>, compiling with JIT.
    /// A measured finding with no CONFIG_PG_ prefix (that prefix makes <c>audit_config</c> list a setting row), scoring <see cref="PgTargetScorer.JitShareSeverity"/>, so it roots a card.
    /// Value = the worst statement's JIT share (a fraction), <c>ObjectName</c> = its queryid, <c>Metadata["statements"]</c> = how many met the bars.
    /// Never emitted from a window with no JIT figure.</summary>
    public const string JitShare = "PG_JIT_SHARE";
    /// <summary>#12101: a logical replication subscription is enabled with no apply worker running, or its apply or table-sync errors rose in the last day and continue.
    /// A measured finding with no CONFIG_PG_ prefix, scoring <see cref="PgTargetScorer.SubscriptionStalledSeverity"/>, so it roots a card.
    /// Value = subscriptions that met a trigger, <c>ObjectName</c> = the first, <c>DatabaseName</c> its database, <c>Metadata</c> = whether that one has no worker and its own errors.
    /// A disabled subscription with no new errors never fires.</summary>
    public const string SubscriptionStalled = "PG_SUBSCRIPTION_STALLED";
    /// <summary>#12131: an index is invalid (<c>pg_index.indisvalid</c> false), what a failed <c>CREATE INDEX CONCURRENTLY</c> leaves behind.
    /// It must be invalid in the newest sample and in one at least half a collection interval older, so a running build never fires.
    /// A measured finding scoring <see cref="PgTargetScorer.InvalidIndexSeverity"/>, the Critical band <c>get_pg_index_usage</c> ranks the same rows in.
    /// Value = invalid indexes, <c>ObjectName</c> = the largest as <c>schema.index ON table</c>, <c>DatabaseName</c> its database, <c>Ranked</c> the largest three,
    /// <c>Metadata</c> = not-ready count, ready-but-invalid count and their bytes.</summary>
    public const string InvalidIndex = "PG_INVALID_INDEX";
    /// <summary>#12137: an index the stored <c>pg_index_gaps</c> capture marks <c>droppable</c> because another index does its job
    /// (a duplicate, or a btree whose key columns lead a wider one). An index backing a constraint or the replica identity is never counted.
    /// Scored by <see cref="PgTargetScorer.DuplicateIndexSeverity"/> on the index's size and its table's stored write rate, lower when it has scans.
    /// Value = droppable indexes, <c>ObjectName</c> = the highest scoring as <c>schema.index ON table COVERED BY covering_index</c>,
    /// <c>DatabaseName</c> its database, <c>Ranked</c> the top three, <c>Metadata</c> = the subject's sizes, scan counts and write rate.</summary>
    public const string DuplicateIndex = "PG_DUPLICATE_INDEX";
    /// <summary>#12137: a foreign key whose columns no valid btree or hash index leads on the referencing table, so each delete or key update on the parent scans the child. Scored by
    /// <see cref="PgTargetScorer.FkWithoutIndexSeverity"/> on the referencing table's size, raised by the parent's stored updates and deletes and by lock waits on the referencing table.
    /// A measured finding on the config source like <see cref="InvalidIndex"/>. Value = how many foreign keys have no index, <c>ObjectName</c> = the highest scoring as
    /// <c>schema.table (columns) -&gt; schema.parent</c>, <c>DatabaseName</c> its database, <c>Ranked</c> the top three. Never emitted when the newest capture lists none.</summary>
    public const string FkWithoutIndex = "PG_FK_WITHOUT_INDEX";

    /// <summary>#12097: <c>pg_wal</c> grew by at least <see cref="PgTargetAdvice.WalGrowthMinBytes"/> and by a share of its starting size between the oldest and newest
    /// <c>pg_disk_usage</c> snapshot of the last day. A measured trend with no CONFIG_PG_ prefix, scoring <see cref="PgTargetScorer.WalDirectoryGrowthSeverity"/>, so it roots a card.
    /// Value = the growth in bytes, <c>Metadata</c> = both sizes and the span. Not emitted from a snapshot the role could not read (<c>pg_ls_waldir()</c> needs <c>pg_monitor</c>)
    /// or with fewer than two snapshots.</summary>
    public const string WalDirectoryGrowth = "PG_WAL_DIRECTORY_GROWTH";
    /// <summary>#12134: the newest <c>pg_replication_stats</c> sample holds at least <see cref="PgTargetScorer.CapacityHeadroomWarning"/> of <c>max_wal_senders</c> rows,
    /// so a new standby, <c>pg_basebackup</c> or logical subscriber may find no walsender slot. A measured finding with no CONFIG_PG_ prefix, graded on the connection saturation ramp.
    /// Value = rows / <c>max_wal_senders</c>, <c>Metadata</c> = <c>used</c>, <c>limit</c>, whether the setting is <c>pending_restart</c> and the sample's age.
    /// Not emitted when <c>max_wal_senders</c> is 0 or absent from the config snapshot.</summary>
    public const string WalSenderHeadroom = "PG_WAL_SENDER_HEADROOM";
    /// <summary>#12134: the newest <c>pg_replication_slot_stats</c> sample holds at least <see cref="PgTargetScorer.CapacityHeadroomWarning"/> of <c>max_replication_slots</c>
    /// slots. Same shape as <see cref="WalSenderHeadroom"/>: Value = slots / <c>max_replication_slots</c>, a measured finding with no CONFIG_PG_ prefix.</summary>
    public const string ReplicationSlotHeadroom = "PG_REPLICATION_SLOT_HEADROOM";
    /// <summary>#12134: the newest <c>pg_database_stats</c> capture holds at least <see cref="PgTargetScorer.CapacityHeadroomWarning"/> of the shared lock table:
    /// non-fast-path <c>pg_locks</c> rows over <c>max_locks_per_transaction</c> x (MaxBackends + <c>max_prepared_transactions</c>), where MaxBackends is <c>max_connections</c> plus the autovacuum workers, the special worker processes, <c>max_worker_processes</c> and <c>max_wal_senders</c> (<c>PgCapacityHeadroomFinding.LockTableLimit</c>). When one of those terms is not in the settings snapshot the limit falls back to <c>max_locks_per_transaction</c> x (<c>max_connections</c> + <c>max_prepared_transactions</c>), the size the documentation gives, and is flagged as a lower bound.
    /// Past it a statement fails with "out of shared memory". Same shape as <see cref="WalSenderHeadroom"/>: Value = used / limit, <c>Metadata</c> carries <c>used</c>, <c>limit</c>
    /// and the value of <c>max_locks_per_transaction</c>. Never emitted when the count could not be made (NULL), a setting is missing, or the capture is older than the freshness bound.</summary>
    public const string LockTableHeadroom = "PG_LOCK_TABLE_HEADROOM";
    /// <summary>#12134: the newest capture holds at least the warning share of <c>max_worker_processes</c> in background worker rows of <c>pg_stat_activity</c> (parallel workers,
    /// logical replication workers and extension workers). Past it "could not register background process" is raised. Same shape as <see cref="WalSenderHeadroom"/>.</summary>
    public const string BackgroundWorkerHeadroom = "PG_BACKGROUND_WORKER_HEADROOM";
    /// <summary>#12134: the newest capture holds at least the warning share of <c>max_prepared_transactions</c> in <c>pg_prepared_xacts</c> rows. Past it PREPARE TRANSACTION fails with
    /// "maximum number of prepared transactions reached". Same shape as <see cref="WalSenderHeadroom"/>.</summary>
    public const string PreparedTransactionHeadroom = "PG_PREPARED_TRANSACTION_HEADROOM";
    /// <summary>#12134: the oldest prepared transaction of the newest capture is older than <see cref="PgTargetScorer.PreparedTransactionAgeWarningSeconds"/>. A prepared transaction
    /// survives a restart, pins the xmin horizon and keeps its locks until a COMMIT PREPARED or ROLLBACK PREPARED. Value = its age in seconds, <c>Metadata</c> carries the count.</summary>
    public const string PreparedTransactionAge = "PG_PREPARED_TRANSACTION_AGE";
    /// <summary>Context facts (value-bearing, base 0) lane 3's saturation fact reads at SCORE time.</summary>
    public const string ConfigMaxConnections = "CONFIG_PG_MAX_CONNECTIONS";
    public const string ConfigSuperuserReserved = "CONFIG_PG_SUPERUSER_RESERVED";
    public const string BufferCachePressure = "PG_BUFFER_CACHE_PRESSURE";
    public const string CheckpointPressure = "PG_CHECKPOINT_PRESSURE";
    /// <summary>The window's WAL volume against its baseline: a CONTEXT fact (base severity 0) carrying the measured rates for the advice.
    /// The judgment is <see cref="AnomalyWalVolume"/>, which folds onto <see cref="CheckpointPressure"/>. No edge leaves this key or the anomaly,
    /// because a base-0 fact is never in the fired set and an edge from it can never open.</summary>
    public const string WalVolumeShift = "PG_WAL_VOLUME_SHIFT";
    /// <summary>#12136: backends wrote WAL themselves because <c>wal_buffers</c> filled (<c>pg_stat_wal.wal_buffers_full</c>, PostgreSQL 14+). Value = the rate
    /// per hour over the window, <c>Metadata</c> carries the count, the WAL records written beside it, the intervals it rose in and the sync-time evidence. A
    /// measured finding, graded by <c>PgTargetScorer.ScoreWriteFact</c>. Never emitted below 14, on a window where the counter did not rise, or with fewer than two samples.</summary>
    public const string WalBuffersFull = "PG_WAL_BUFFERS_FULL";
    /// <summary>#12136: a backend ran its own <c>fsync</c> because the checkpointer's request queue overflowed (<c>pg_stat_bgwriter.buffers_backend_fsync</c>, PostgreSQL
    /// before 17). Value = the fsyncs counted over the window. Any rise grades at 1.0. Never emitted on 17+ (the column is gone) or when the counter did not rise.</summary>
    public const string BackendFsync = "PG_BACKEND_FSYNC";
    /// <summary>#12136: an SLRU cache (<c>pg_stat_slru</c>, PostgreSQL 13+) is missing: the share of its block accesses that had to read from disk over the window, for
    /// Subtrans, MultiXact member and offset, Xact and CommitTs. Value = the worst read share in percent among the caches that met the block floor. <c>Metadata</c>
    /// carries each watched cache's share, blocks and reads (<c>subtrans_read_pct</c> and its siblings, the worst is the one whose share equals the value), and the 17+ buffer settings from the
    /// config snapshot. Never emitted on a server with no <c>pg_slru_stats</c> rows (below 13, or nothing collected yet), for a cache under the floor, or across a reset.</summary>
    public const string SlruMiss = "PG_SLRU_MISS";
    /// <summary>The one <c>pg_database_stats</c> read (lane 2's <c>Database.cs</c>) emits these four.</summary>
    public const string Tps = "PG_TPS";
    public const string HitRatio = "PG_HIT_RATIO";
    public const string DeadlockRate = "PG_DEADLOCK_RATE";
    public const string TempSpill = "PG_TEMP_SPILL";
    /// <summary>#12130: pages that failed their checksum on a read, summed over the window's increases of <c>pg_stat_database.checksum_failures</c>
    /// (PostgreSQL 12+, NULL when checksums are off). Value = the failures in the window, <c>DatabaseName</c> the database with the most (NULL when
    /// that is the shared catalogs), <c>Metadata["databases_affected"]</c> how many databases had any. A counter reset or restart inside the window
    /// is never read as failures, and a NULL counter never fires. Scores <see cref="PgTargetScorer.ChecksumFailuresBand"/>, the CRITICAL band.</summary>
    public const string ChecksumFailures = "PG_CHECKSUM_FAILURES";
    /// <summary>#12130: errors logged with SQLSTATE <c>XX001</c> (data_corrupted) or <c>XX002</c> (index_corrupted), the <c>corruption</c> family of <c>pg_log_events</c>.
    /// Value = the events, <c>DatabaseName</c> the database with the most, <c>ObjectName</c> the relation file, index or file the newest message names
    /// (null when it names none or is not in a language the lift reads), <c>Metadata["block"]</c> its block number. Needs a log that carries the SQLSTATE
    /// (csvlog, jsonlog, <c>%e</c>, verbose), otherwise nothing is classified. Scores <see cref="PgTargetScorer.CorruptionLogEventsBand"/>, the CRITICAL band.</summary>
    public const string CorruptionLogEvents = "PG_CORRUPTION_LOG_EVENTS";
    /// <summary>#12134: parallel workers that queries were planned to launch and did not get, from the PostgreSQL 18 <c>pg_stat_database</c> counters
    /// <c>parallel_workers_to_launch</c> and <c>parallel_workers_launched</c>. Value = the window's unlaunched share (planned minus launched, over planned).
    /// <c>Metadata</c> = the counts, intervals taken, reset intervals left out, the window in hours and, with a config snapshot, the current <c>max_parallel_workers</c>,
    /// <c>max_worker_processes</c> and <c>max_parallel_workers_per_gather</c>. A reset or falling counter drops that interval. Not emitted below PostgreSQL 18 or when every planned worker launched.
    /// Scores <see cref="PgTargetScorer.ParallelWorkerStarvationShare"/> and <see cref="PgTargetScorer.ParallelWorkerStarvationMinimumUnlaunched"/>, both unmeasured.</summary>
    public const string ParallelWorkerStarvation = "PG_PARALLEL_WORKER_STARVATION";
    /// <summary>#12187: exhaustion errors the server logged, one fact per class from the <c>error</c> family of <c>pg_log_events</c>.
    /// Value = events. <c>Metadata["first_seen_age_s"]</c> and <c>["last_seen_age_s"]</c> are ages at the window's end.
    /// Matched on SQLSTATE, or on the English message for an event with none (<c>text_matched</c> counts those).
    /// <see cref="PgLogDiskFull"/> is 53100, <see cref="PgLogForkFailed"/> the English-only LOG line <c>could not fork</c>.
    /// <see cref="PgLogAuthBurst"/> is 28P01 and fires only when <c>Metadata["max_per_minute"]</c> reaches
    /// <see cref="PgTargetScorer.LogAuthBurstPerMinute"/>.
    /// <c>unavailable</c> = 1 marks an English-only match with <c>lc_messages</c> not English. Score
    /// <see cref="PgTargetScorer.LogExhaustionBand"/>.</summary>
    public const string PgLogDiskFull = "PG_LOG_DISK_FULL";
    /// <summary>#12187: see <see cref="PgLogDiskFull"/>. SQLSTATE 53200 out_of_memory.</summary>
    public const string PgLogOutOfMemory = "PG_LOG_OUT_OF_MEMORY";
    /// <summary>#12187: see <see cref="PgLogDiskFull"/>. SQLSTATE 53300 too_many_connections.</summary>
    public const string PgLogTooManyConnections = "PG_LOG_TOO_MANY_CONNECTIONS";
    /// <summary>#12187: see <see cref="PgLogDiskFull"/>. The postmaster's <c>could not fork</c> LOG line.</summary>
    public const string PgLogForkFailed = "PG_LOG_FORK_FAILED";
    /// <summary>#12187: see <see cref="PgLogDiskFull"/>. SQLSTATE 28P01 invalid_password, a burst only.</summary>
    public const string PgLogAuthBurst = "PG_LOG_AUTH_BURST";
    /// <summary>The newest CloudWatch <c>FreeLocalStorage</c> reading of an Aurora instance, in bytes (#12056). Source <c>pg_temp</c>
    /// (Aurora keeps temp files and sort spill on local storage). A spot value from the stored signal, with no rate.</summary>
    public const string LocalStorageLow = "PG_LOCAL_STORAGE_LOW";

    /// <summary>
    /// Free space on the mount that holds the data directory of a self-hosted target, in bytes, read from the newest <c>pg_host_stats</c> row
    /// in the window (#12100). Source <c>pg_kernel</c> (shown as "PostgreSQL host"). Aurora has no such row and gets no fact.
    /// </summary>
    public const string HostDiskLow = "PG_HOST_DISK_LOW";

    /// <summary>
    /// <c>PG_DISK_FULL_FORECAST</c>: the days until a volume fills at its current growth (#12770), or an RDS, Azure or Google volume that is low or full.
    /// The value is the days left (-1 when a low volume has no date) and the object name is the volume. Source <c>pg_kernel</c>.
    /// </summary>
    public const string DiskFullForecast = "PG_DISK_FULL_FORECAST";

    /// <summary>Days left on the TLS certificate a target last presented to the collector, from <c>config.pg_server_certificate</c> (#12189),
    /// negative once past <c>NotAfter</c>. Source <c>pg_kernel</c> (shown as "PostgreSQL host"). A server reached without TLS gets no fact.</summary>
    public const string TlsCertificateExpiry = "PG_TLS_CERT_EXPIRY";

    /// <summary>Free space on a mount of a self-hosted target's host other than the data directory's (#12186), from the <c>disks</c> of the newest <c>pg_host_stats</c> row.
    /// Value = free bytes of the tightest real file system mount, <c>ObjectName</c> names it and its tablespaces, <see cref="Fact.Ranked"/> the tightest low mounts.
    /// A full pg_wal volume ends in a PANIC.</summary>
    public const string HostMountLow = "PG_HOST_MOUNT_LOW";

    /* ── Lane 3 — connection saturation. ── */

    public const string ConnectionSaturation = "PG_CONNECTION_SATURATION";
    /// <summary>Emitted INSTEAD of a saturation number when the monitoring role could not see session state
    /// (<c>state_is_redacted</c> share ≥ ½ — the documented silent-failure mode).</summary>
    public const string MonitoringPermissions = "PG_MONITORING_PERMISSIONS";
    /// <summary>v2 fact; declared for the saturation and vacuum-chain edges that name it.</summary>
    public const string IdleInTransaction = "PG_IDLE_IN_TRANSACTION";

    /* ── Lane 4 — the vacuum family (D3), constants shared with the Tier-0 alerts (D9). ── */

    public const string AutovacuumBacklog = "PG_AUTOVACUUM_BACKLOG";
    public const string WraparoundTrend = "PG_WRAPAROUND_TREND";
    public const string XminHold = "PG_XMIN_HOLD";
    /// <summary>A table with stale planner statistics (#12135): modifications since its last ANALYZE sit past the table's own analyze trigger line for consecutive
    /// hourly samples, or it holds rows and has never been analyzed. Source <c>pg_vacuum</c> (the <c>pg_autovacuum_stats</c> read), no co-fire edges.</summary>
    public const string StaleStatistics = "PG_STALE_STATISTICS";
    /// <summary>A partitioned parent with stale planner statistics (#12135). Autovacuum never analyzes a partitioned parent, so either it has never been analyzed
    /// while its partitions hold rows, or its partitions' live rows moved past the analyze line from its last ANALYZE estimate in consecutive hourly samples.
    /// Source <c>pg_vacuum</c>, no co-fire edges.</summary>
    public const string StalePartitionedStatistics = "PG_STALE_PARTITIONED_STATISTICS";
    public const string ConfigAutovacuumOff = "CONFIG_PG_AUTOVACUUM_OFF";
    /// <summary>Evidence-gated on <see cref="AutovacuumBacklog"/> (D5); NOT an advisory root.</summary>
    public const string ConfigMaintWorkMem = "CONFIG_PG_MAINT_WORK_MEM";
    /// <summary>A table whose <c>autovacuum_enabled</c> reloption is off AND which sits persistently past its own trigger line (#3691).
    /// Source <c>pg_vacuum</c>, not <c>pg_config</c>: read per table from <c>pg_autovacuum_stats</c>, and the fact exists only when the backlog does.
    /// The workload co-fire is built into the emission, so it is NOT in <see cref="ConfigAdvisoryRoots"/>. The <c>CONFIG_PG_</c> prefix stays because an operator set it with
    /// <c>ALTER TABLE … SET (autovacuum_enabled = off)</c>, so it routes through the config prefix arms. The vacuum advice dispatcher names it like <see cref="ConfigAutovacuumOff"/>.</summary>
    public const string ConfigAutovacuumDisabled = "CONFIG_PG_AUTOVACUUM_DISABLED";

    /// <summary>#12132: every autovacuum worker slot busy across consecutive per-minute samples of <c>pg_autovacuum_workers</c> (source <c>pg_vacuum</c>).
    /// Value = the longest such run in minutes. Samples from a login that could not see other backends are unmeasured, never counted as "no workers".</summary>
    public const string AutovacuumWorkersSaturated = "PG_AUTOVACUUM_WORKERS_SATURATED";
    /// <summary>
    /// #12132: one autovacuum worker still running on one relation past the bar (source <c>pg_vacuum</c>), from the worker's
    /// own <c>xact_start</c> and its phase. Value = hours running. An anti-wraparound run rides the same fact with its flag set.
    /// </summary>
    public const string AutovacuumLongRun = "PG_AUTOVACUUM_LONG_RUN";

    /* ── Lane 5 — wait profile. Dynamic keys under one prefix; see WaitKey. ── */

    /// <summary>Every wait fact's key starts with this; the type rollup is <c>PG_WAIT_LOCK</c>, a named
    /// standout <c>PG_WAIT_LOCK_RELATION</c>.</summary>
    public const string WaitKeyPrefix = "PG_WAIT_";

    /* ── Lane 6 — temp spill's config co-fire. ── */

    /// <summary>Evidence-gated on <see cref="TempSpill"/> (D5); NOT an advisory root.</summary>
    public const string ConfigWorkMem = "CONFIG_PG_WORK_MEM";

    /* ── Lane 7 — top statements. Dynamic keys under one prefix; see BadActorKey. ── */

    public const string BadActorKeyPrefix = "PG_BAD_ACTOR_";

    /* ── Between-waves shared-vocabulary block (#3542, after wave A). Additions here are delimited so a lane
       landing concurrently can rebase around one block rather than a scatter. ── */

    /// <summary>The stable ALIAS an edge names when its destination is "the bad actor", whichever <c>PG_BAD_ACTOR_&lt;queryid&gt;</c> fact the pass emitted.
    /// It is never a fact's key: <see cref="BadActorKeyPrefix"/> does not match it (no trailing underscore), so the queries scorer, advice and tool-recommendation arms cannot claim it.
    /// <see cref="RelationshipGraph.AddEdge"/> takes an exact destination string and this family's keys are dynamic, so edges from <c>PG_TEMP_SPILL</c> and <c>PG_CPU_PERCENT</c> go INTO this alias,
    /// and <see cref="PgTargetRelationshipGraph.GetActiveEdges"/> resolves it at story-build time to the highest-severity bad actor present, or drops the edge when none is.</summary>
    public const string BadActorFamily = "PG_BAD_ACTOR";

    /// <summary>The PostgreSQL 16+ second carve-out of connection slots (<c>reserved_connections</c>, for members of
    /// <c>pg_use_reserved_connections</c>, default 0, absent before 16). Context, base 0, read at collect time beside
    /// <see cref="ConfigMaxConnections"/> and <see cref="ConfigSuperuserReserved"/>:
    /// <c>usable = max_connections − superuser_reserved_connections − reserved_connections</c>.</summary>
    public const string ConfigReservedConnections = "CONFIG_PG_RESERVED_CONNECTIONS";

    /* ── Lane 8 — durability posture (D6): posture-only, isolated from every amplifier and edge. ── */

    public const string PostureFsync = "PG_POSTURE_FSYNC";
    public const string PostureFullPageWrites = "PG_POSTURE_FULL_PAGE_WRITES";
    public const string PostureSynchronousCommit = "PG_POSTURE_SYNCHRONOUS_COMMIT";
    /// <summary>#12130: <c>data_checksums = off</c> from the config snapshot. A cluster without page checksums cannot detect silent page corruption.
    /// Advisory band, and PostgreSQL 18's <c>initdb</c> turns checksums on by default.</summary>
    public const string PostureDataChecksums = "PG_POSTURE_DATA_CHECKSUMS";

    /* ── Lane 9 — baselines and anomalies. ── */

    /// <summary>Instance CPU percent — Aurora / Performance Insights only; absent on stock.</summary>
    public const string CpuPercent = "PG_CPU_PERCENT";
    public const string AnomalyTps = "ANOMALY_PG_TPS";
    public const string AnomalySessionSpike = "ANOMALY_PG_SESSION_SPIKE";
    /// <summary>New sessions per minute far above this server's normal (#12769).</summary>
    public const string AnomalyConnectionStorm = "ANOMALY_PG_CONNECTION_STORM";
    /// <summary>Sessions that ended abandoned, fatal or killed (#12769).</summary>
    public const string SessionsDropped = "PG_SESSIONS_DROPPED";
    public const string AnomalyCpuSpike = "ANOMALY_PG_CPU_SPIKE";
    public const string AnomalyDeadlockRate = "ANOMALY_PG_DEADLOCK_RATE";
    public const string AnomalyWaitProfile = "ANOMALY_PG_WAIT_PROFILE";

    /* ── Lane 24 (#3691) — stock PostgreSQL's SAMPLED wait profile, the sibling of the Aurora one above. ── */

    /// <summary>The stock wait profile: the <c>pg_wait_sampling</c> ESTIMATE rated per second sampled (<c>sampled_ms</c>, V133) against its own baseline
    /// (<c>pg_sampled_wait_ms_per_sec</c>). It has its OWN key, metric and bar, never <see cref="AnomalyWaitProfile"/>'s, because a per-backend-sample count quantised at the
    /// sampling period has a different noise distribution from a measured microsecond sum, and mixing them is a unit error (#3689). It folds per story onto its dominant
    /// contributor through <see cref="WaitProfileFamilies"/>, not as a STATIC <see cref="AnomalyToFamilies"/> entry (<see cref="IsWaitProfileAnomaly"/> is what the reconciler and scorer route on).</summary>
    public const string AnomalySampledWaitProfile = "ANOMALY_PG_SAMPLED_WAIT_PROFILE";

    /// <summary>Whether <paramref name="key"/> is one of the two wait-profile anomalies, the Aurora
    /// <see cref="AnomalyWaitProfile"/> or the stock <see cref="AnomalySampledWaitProfile"/>. They share one SHAPE (a ratio
    /// / modified-z family with <c>contrib_Type:event</c> metadata, folding onto the dominant wait) and differ in
    /// instrument, metric name and bar. Shared switches that route on the shape ask this predicate.</summary>
    public static bool IsWaitProfileAnomaly(string? key) =>
        key is AnomalyWaitProfile or AnomalySampledWaitProfile;

    /* ── v2 (#3691) vocabulary, declared once by the v2 plumbing lane so lanes 11–16 reference constants and
       never edit this file. The comment beside each key names the lane that fills its collector / scorer /
       advice and the table it reads; a key declared for a later wave says so and has no stub. ── */

    /* Lane 11 — data-file I/O latency (design §3.9), from pg_io_stats (pg_stat_io, PostgreSQL 16+). */

    /// <summary>Mean data-file READ latency (ms per read) over the window, from the reset-aware
    /// <c>pg_io_stats</c> counter differences; absent below PostgreSQL 16. Lane 11.</summary>
    public const string IoReadLatencyMs = "PG_IO_READ_LATENCY_MS";
    /// <summary>Mean data-file WRITE latency (ms per write) over the window, the same read. Lane 11.</summary>
    public const string IoWriteLatencyMs = "PG_IO_WRITE_LATENCY_MS";
    /// <summary>Read latency against its own per-server baseline (<c>pg_io_read_latency</c>) — z-score shape,
    /// graded by the shared deviation ramp. Lane 11.</summary>
    public const string AnomalyIoLatency = "ANOMALY_PG_IO_LATENCY";

    /* Lane 12 — replication (design §3.10), from pg_replication_stats and pg_replication_slot_stats. */

    /// <summary>Replay lag on the standbys (bytes, from <c>pg_replication_stats</c>); the fact names the worst
    /// standby. Lane 12.</summary>
    public const string ReplicationLag = "PG_REPLICATION_LAG";
    /// <summary>WAL retained by an inactive or lagging replication slot (<c>pg_replication_slot_stats</c>) — the
    /// disk-fill path. Lane 12.</summary>
    public const string SlotRetention = "PG_SLOT_RETENTION";
    /// <summary>A slot's <c>xmin</c> / <c>catalog_xmin</c> holding back vacuum — the replication-side twin of
    /// <see cref="XminHold"/>, kept a separate key so the two causes are never conflated. Lane 12.</summary>
    public const string SlotXmin = "PG_SLOT_XMIN";
    /// <summary>#12755: a logical slot whose decoding spilled to disk in the window (<c>pg_stat_replication_slots</c>).</summary>
    public const string SlotDecodingSpill = "PG_SLOT_DECODING_SPILL";
    /// <summary>Replay lag against its own baseline (<c>pg_replay_lag_bytes</c>) — z-score shape. Lane 12.</summary>
    public const string AnomalyReplicationLag = "ANOMALY_PG_REPLICATION_LAG";

    /* Lane 13 — bloat trends (design §3.12), from pg_table_bloat_stats (hourly) and pg_index_bloat (daily). */

    /// <summary>Table bloat GROWING across the window's hourly samples — a trend, never a point estimate; the
    /// fact states its own sample count. Lane 13.</summary>
    public const string BloatTrend = "PG_BLOAT_TREND";
    /// <summary>Index bloat growing across the daily samples, the same shape. Lane 13.</summary>
    public const string IndexBloatTrend = "PG_INDEX_BLOAT_TREND";

    /* Lane 15 — the WAL-volume detector behind the v1-declared WalVolumeShift fact (design §3.11). */

    /// <summary>WAL bytes per second against its own baseline (<c>pg_wal_bytes_per_sec</c>) — the detector
    /// behind <see cref="WalVolumeShift"/>, z-score shape; folds onto <see cref="CheckpointPressure"/>
    /// because WAL volume is the leading edge of checkpoint pressure (§3.11). Lane 15.</summary>
    public const string AnomalyWalVolume = "ANOMALY_PG_WAL_VOLUME";

    /* ── Wave 3 (#3691) vocabulary, declared by the between-waves batch so lane 17 references constants and never
       edits this file (the v2 plumbing's shape, #3715). Design §2a: active-query facts; blocking facts plus the
       BlockingChainReconstructor port. Every stub the family fills carries the "filled by lane 17" marker. ── */

    /* Lane 17 — blocking / active queries, from pg_blocking_edges, pg_log_events (lock_wait) and pg_session_states. */

    /// <summary>A blocking chain reconstructed from the window's sampled <c>pg_blocking_edges</c> — the root blocker
    /// attributed (pid, state, application, statement fingerprint), the sessions behind it, the depth; the fact
    /// names the root and states how many captures it was the root of, so one stuck session and a recurring pattern
    /// grade differently. A SAMPLE, never an event log (the collector's own caveat). Lane 17.</summary>
    public const string BlockingChain = "PG_BLOCKING_CHAIN";
    /// <summary>The <c>lock_wait</c> family of <c>pg_log_events</c> (#3601: <c>log_lock_waits</c>' "still waiting for
    /// … after N ms" lines) at EVENT grain — written by the engine, not sampled, so it sees what the chain sample
    /// between two captures cannot; a rate over observed time, with the statement fingerprint. Lane 17.</summary>
    public const string LockWaitEvents = "PG_LOCK_WAIT_EVENTS";
    /// <summary>An active statement running far longer than the window's norm for it (<c>pg_session_states</c>'s
    /// active rows by <c>query_start</c>), named by fingerprint — the active-query half of §2a, distinct from the
    /// idle holder <see cref="IdleInTransaction"/> names. Lane 17.</summary>
    public const string LongRunningQuery = "PG_LONG_RUNNING_QUERY";
    /// <summary>Blocked sessions per capture against their own baseline (<c>pg_blocked_sessions</c>) — z-score
    /// shape; folds onto <see cref="BlockingChain"/>. Lane 17.</summary>
    public const string AnomalyBlocking = "ANOMALY_PG_BLOCKING";

    /* ── v3 (#3691) vocabulary, declared by the v3 plumbing lane so lanes 27 / 28 / 29 / 30 / 32 reference constants
       and never edit this file (the v2 plumbing's shape, #3715; the wave-3 batch's, #3737). Design §6 (plans), the
       kernel-stats CPU decomposition and self-hosted CPU proxy, and §4b (composition checks). Every stub a family
       fills carries its "filled by lane N" marker. NOT declared, deliberately: a max_wal_size-vs-disk composition
       key — disk free is not collected, and a key nothing can measure is a lie waiting for a lane. Lane 29 (buffer
       composition) declares nothing either: it is a drill-down on BufferCachePressure over pg_buffer_usage, lane
       16's deadlock shape. ── */

    /* Lane 27 — plans, from pg_plan_capture × pg_statement_stats (regression), pg_column_stats (sensitivity); lane 30
       adds the Seq-Scan advisory from plan_json × pg_predicate_stats in the same family. */

    /// <summary>A statement whose per-call cost STEP-CHANGED across the window (<c>pg_statement_stats</c>' reset-aware
    /// mean-ms difference) at the same moment its captured <c>plan_hash</c> flipped (<c>pg_plan_capture</c>) — the
    /// two readings together are a plan regression; either alone is not. Named by <c>query_id</c> through the
    /// <c>ObjectName</c> seam; the advice must say <c>queryid</c> is not stable across major upgrades. Lane 27.</summary>
    public const string PlanRegression = "PG_PLAN_REGRESSION";
    /// <summary>A statement captured under SEVERAL <c>plan_hash</c> values in the window whose predicate columns show
    /// a skewed <c>top_value_frequency</c> in <c>pg_column_stats</c> — the PostgreSQL reading of parameter
    /// sensitivity (no plan cache to force, so the remedy is the statement's shape, never a forced plan). Lane 27.</summary>
    public const string ParameterSensitivity = "PG_PARAMETER_SENSITIVITY";
    /// <summary>A <c>plan_json</c> Seq Scan over a large relation under a selective predicate (<c>pg_predicate_stats</c>' evaluation count and selectivity beside it).
    /// EVIDENCE FIRST: predicate, rows, selectivity and estimate error from the measured-slow plan (#3805). A candidate index is corroboration, never the driver,
    /// and is stated WITH its cost only where <c>pg_qualstats</c> named the columns. An impact figure is labelled as one operator's estimate, a sample count as sampled,
    /// and every suggestion says a new index can cause regressions elsewhere and must be tested. An advisory band: one card per relation.</summary>
    public const string SeqScanAdvisory = "PG_SEQ_SCAN_ADVISORY";
    /// <summary>A large table read whole again and again, from the hourly scan counters in <c>pg_table_bloat_stats</c> (#14430). It needs no
    /// <c>auto_explain</c> and cannot name the statement. It leaves a table <see cref="SeqScanAdvisory"/> fires on to that finding.</summary>
    public const string TableScans = "PG_TABLE_SCANS";
    /// <summary>A statement's mean execution ms against its own baseline (<c>pg_statement_mean_ms</c>) — z-score
    /// shape; folds onto <see cref="PlanRegression"/>, the regular fact that names the plan flip behind the
    /// deviation. The detector is lane 27's.</summary>
    public const string AnomalyPlanRegression = "ANOMALY_PG_PLAN_REGRESSION";

    /* Lane 28 — kernel, from pg_kernel_stats (pg_stat_kcache; availability from pg_extension_availability). */

    /// <summary>User-plus-system CPU seconds per WALL second over the window (cores busy) from the reset-aware
    /// <c>pg_kernel_stats</c> differences summed across statements. It is the self-hosted CPU PROXY where
    /// <see cref="CpuPercent"/> (Aurora's capacity percent) does not exist, and the second confirmer a stock target's load
    /// storm needs to cross the page line. Rated over <c>ObservedDurationMs</c>, never the nominal window.</summary>
    public const string CpuBurnCores = "PG_CPU_BURN_CORES";
    /// <summary>Burning versus waiting: the window's kernel CPU time against its measured wait time, so the operator
    /// learns whether the box is out of CPU or the backends are parked — the decomposition that decides whether a
    /// wait card or a CPU card is the story. A context reading beside <see cref="CpuBurnCores"/>. Lane 28.</summary>
    public const string CpuDecomposition = "PG_CPU_DECOMPOSITION";
    /// <summary>Cores busy against their own baseline (<c>pg_cpu_burn_cores</c>) — z-score shape; folds onto
    /// <see cref="CpuBurnCores"/>. Lane 28.</summary>
    public const string AnomalyCpuBurn = "ANOMALY_PG_CPU_BURN";

    /* Lane 32 — memory composition (§4b) and host memory, from pg_server_config × pg_cpu_utilization's V136 memory columns
       (memory_total_bytes, memory_free_bytes, memory_cached_bytes, memory_buffers_bytes, memory_active_bytes,
       configured_memory_bytes — lane R5; no separate table). */

    /// <summary>The composition check: <c>shared_buffers + max_connections × work_mem</c> (plus <c>maintenance_work_mem × autovacuum_max_workers</c>) against the host's
    /// <c>memory_total_bytes</c>, a configuration that CAN exceed the box. A CONFIG advisory: low on its own (it is in <see cref="ConfigAdvisoryRoots"/>), and past the card line
    /// only when a workload co-fire (<see cref="HostMemoryPressure"/> or <see cref="TempSpill"/>) says the arithmetic is being felt (D5).</summary>
    public const string ConfigMemoryOvercommit = "CONFIG_PG_MEMORY_OVERCOMMIT";
    /// <summary>The host's free-plus-cached share of total memory over the window (<c>pg_cpu_utilization</c>'s
    /// <c>memory_free_bytes + memory_cached_bytes</c> over <c>memory_total_bytes</c>, V136; Aurora only,
    /// where the host metrics exist) — the measured half of the composition story, and the co-fire that lifts
    /// <see cref="ConfigMemoryOvercommit"/> past its advisory base. Lane 32.</summary>
    public const string HostMemoryPressure = "PG_HOST_MEMORY_PRESSURE";

    /* Lane 34 (#3691, ruled 2026-09-20) — the bad actor graded against its OWN normal. The one root edit the lane was
       granted: this key, its AnomalyToFamilies entry below, and the deviation-scored membership in PgTargetScorer.Anomaly.cs. */

    /// <summary>ONE statement's share of the window's execution time against its OWN hour-of-week share baseline (<c>pg_statement_share</c>, keyed by <c>queryid</c>),
    /// the z-score shape on the #3653 PAIR gate (peak per-collection share AND mean must both clear the cutoff). Emitted at most ONCE per pass, for the candidate
    /// furthest beyond its own normal, with its <c>queryid</c> on <see cref="Fact.ObjectName"/> (a 64-bit id is not exact in a double). It folds onto the statement's
    /// <c>PG_BAD_ACTOR_&lt;queryid&gt;</c> card through the <see cref="BadActorFamily"/> alias: the edge <c>ANOMALY_PG_BAD_ACTOR_SHARE → PG_BAD_ACTOR</c> resolves at story-build time.
    /// The card's own grade is a CONTEXT band, and the deviation is the grade.</summary>
    public const string AnomalyBadActorShare = "ANOMALY_PG_BAD_ACTOR_SHARE";
    /* Lane 38 — object growth, from pg_database_size_stats (V136, lane R5). Declared BY the content lane itself: the v3
       plumbing declared no stub for this family (P3), so the lane adds the vocabulary, the partials and the root arms in
       one PR — the same root edits the plumbing lanes made, with no stub in between. */

    /// <summary>A database (or the instance total) whose size grew past the line across the lookback of <c>pg_database_size_stats</c>: a TREND, never a spot size.
    /// It compares the latest <c>size_bytes</c> with the earliest sample in the lookback, in bytes and as a fraction of the start, with the straight-line days-to-double.
    /// Unsized databases (NULL <c>size_bytes</c>) are excluded and COUNTED, never read as zero growth. Too few samples is <c>insufficient_samples</c>, not a trend.
    /// The worst database is named through <see cref="Fact.ObjectName"/> / <see cref="Fact.DatabaseName"/>, and the top databases by growth ride in metadata.
    /// Every bar is measured (#4404), <c>threshold_lineage = 1</c> on every fact.</summary>
    public const string DatabaseGrowth = "PG_DATABASE_GROWTH";
    /// <summary>The instance total's growth rate against its own baseline (<c>pg_database_growth_bytes_per_day</c>:
    /// the per-collection <c>total_bytes</c> difference of <c>pg_database_size_stats</c>, rated per day) — z-score
    /// shape; folds onto <see cref="DatabaseGrowth"/>. Silent where the instance total is NULL (a managed target with
    /// a database the role may not size) — the trend fact still speaks for the databases it can see. Lane 38.</summary>
    public const string AnomalyDatabaseGrowth = "ANOMALY_PG_DATABASE_GROWTH";

    /* #12132 — the autovacuum worker profile against its own baseline. */

    /// <summary>The share of <c>autovacuum_max_workers</c> slots busy per readable <c>pg_autovacuum_workers</c> sample against the same hour-of-week baseline:
    /// the z-score shape on the pair gate (peak per-sample share and mean must both clear the cutoff). Folds onto <see cref="AutovacuumWorkersSaturated"/>.
    /// Samples with <c>readable</c> false are left out of the window and the baseline alike, never read as zero. The value carries the <c>ANOMALY_PG_</c> prefix anomalies route on.</summary>
    public const string MaintenanceShapeShift = "ANOMALY_PG_MAINTENANCE_SHAPE_SHIFT";

    /* ── Prefixes and predicates the shared switches route on. ── */

    public const string MeasuredPrefix = "PG_";
    public const string ConfigPrefix = "CONFIG_PG_";
    public const string AnomalyPrefix = "ANOMALY_PG_";

    /// <summary>Whether <paramref name="key"/> belongs to the PostgreSQL-target vocabulary — any of the
    /// three prefixes. Ordinal: the keys are declared upper-case and stamped from these constants.</summary>
    public static bool IsPgKey(string? key) =>
        key is not null
        && (key.StartsWith(MeasuredPrefix, StringComparison.Ordinal)
            || key.StartsWith(ConfigPrefix, StringComparison.Ordinal)
            || key.StartsWith(AnomalyPrefix, StringComparison.Ordinal));

    /// <summary>Whether <paramref name="key"/> is a PostgreSQL-target anomaly.</summary>
    public static bool IsPgAnomalyKey(string? key) =>
        key is not null && key.StartsWith(AnomalyPrefix, StringComparison.Ordinal);

    /// <summary>
    /// The <c>pg_settings</c> name behind a <c>CONFIG_PG_*</c> fact key, or <c>null</c> for an unknown key (the caller renders the KEY,
    /// since a guessed setting name is a wrong instruction).
    /// </summary>
    /// <remarks>Keys that are not one setting are spelled so they cannot be mistaken for a <c>pg_settings</c> row (#3691).</remarks>
    public static string? ConfigPgSettingName(string? key) => key switch
    {
        ConfigSharedBuffers => "shared_buffers",
        ConfigMaxWalSize => "max_wal_size",
        ConfigEffectiveCacheSize => "effective_cache_size",
        ConfigRandomPageCost => "random_page_cost",
        ConfigTrackIoTiming => "track_io_timing",
        ConfigCheckpointTimeout => "checkpoint_timeout",
        ConfigWalCompression => "wal_compression",
        ConfigAutovacuumOff => "autovacuum",
        ConfigMaxConnections => "max_connections",
        ConfigWorkMem => "work_mem",
        ConfigMaintWorkMem => "maintenance_work_mem",
        ConfigSuperuserReserved => "superuser_reserved_connections",
        ConfigReservedConnections => "reserved_connections",
        ConfigStatStatementsMissing => "shared_preload_libraries (pg_stat_statements)",
        ConfigStatStatementsEviction => "pg_stat_statements.max",
        PendingRestart => "settings waiting for a restart (pending_restart)",
        ConfigHugePages => "huge_pages_status",
        ConfigHiddenByLogin => "setting hidden by the monitoring login",
        ConfigMemoryOvercommit => "worst-case memory (composite)",
        ConfigAutovacuumDisabled => "autovacuum_enabled (table reloption)",
        _ => null,
    };

    /// <summary>
    /// The wait fact key for a PostgreSQL wait: the type rollup when <paramref name="waitEvent"/> is null or empty (<c>PG_WAIT_LOCK</c>),
    /// the named standout otherwise (<c>PG_WAIT_LOCK_RELATION</c>). Upper-cased invariantly with non-alphanumeric runs collapsed to one underscore,
    /// because Aurora renamed wait events between majors while keeping their identity, and a key differing only in case or a colon would split one wait's history.
    /// </summary>
    public static string WaitKey(string waitType, string? waitEvent)
    {
        var builder = new StringBuilder(WaitKeyPrefix, 48);
        AppendNormalised(builder, waitType);
        if (!string.IsNullOrWhiteSpace(waitEvent))
        {
            builder.Append('_');
            AppendNormalised(builder, waitEvent);
        }

        return builder.ToString();
    }

    /// <summary>The per-statement bad-actor key, keyed on <c>pg_stat_statements.queryid</c> the way the SQL
    /// Server family keys on <c>query_hash</c>. The advice must say that <c>queryid</c> is not stable across
    /// major upgrades, so occurrence tracking restarts at one.</summary>
    public static string BadActorKey(long queryId) =>
        BadActorKeyPrefix + queryId.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// The <c>CONFIG_PG_*</c> and posture keys that root a standalone advisory card at ANY positive severity, the PostgreSQL arm of
    /// <c>InferenceEngine.ConfigAdvisoryRootKeys</c> consulted through <see cref="IsConfigAdvisoryRoot"/>. A CONVENTION check (a knob at its shipped default,
    /// an extension missing, a durability setting off) may root a card on a quiet server. An EVIDENCE-gated check (<c>work_mem</c>, <c>maintenance_work_mem</c>)
    /// may not, because it scores above zero only when its workload co-fire exists, and then the co-fire is the root (D5). Context facts score 0 and are not here.
    /// </summary>
    public static readonly IReadOnlyList<string> ConfigAdvisoryRoots = new[]
    {
        ConfigSharedBuffers,
        ConfigMaxWalSize,
        ConfigEffectiveCacheSize,
        ConfigRandomPageCost,
        ConfigTrackIoTiming,
        ConfigCheckpointTimeout,
        ConfigWalCompression,
        ConfigStatStatementsMissing,
        ConfigStatStatementsEviction,
        PendingRestart,
        ConfigHugePages,
        SecurityHbaNoPassword,
        SecurityHbaClearPassword,
        SecurityPasswordEncryption,
        SecurityUnencryptedSessions,
        SecurityPublicSchemaCreate,
        ConfigAutovacuumOff,
        PostureFsync,
        PostureFullPageWrites,
        PostureSynchronousCommit,
        PostureDataChecksums,
        /* v3 (#3691) plumbing: the §4b composition check is a CONVENTION reading of five knobs against the host —
           it may root a card on a quiet server at the 0.4 advisory base, and only a workload co-fire lifts it (D5).
           Lane 32 fills the bar; membership is routing, decided here so the lane never edits this file. */
        ConfigMemoryOvercommit,
    };

    private static readonly HashSet<string> s_configAdvisoryRoots = new(ConfigAdvisoryRoots, StringComparer.Ordinal);

    /// <summary>Whether <paramref name="key"/> is in <see cref="ConfigAdvisoryRoots"/>.</summary>
    public static bool IsConfigAdvisoryRoot(string? key) =>
        key is not null && s_configAdvisoryRoots.Contains(key);

    /// <summary>
    /// The PostgreSQL arm of <c>AnomalyIncidentReconciler.AnomalyToFamilies</c>: the regular family an <c>ANOMALY_PG_*</c> story folds
    /// into, in priority order. An absent anomaly stays a solo card (<see cref="AnomalyTps"/> has no regular twin),
    /// except wait profiles, which resolve per story (<see cref="WaitProfileFamilies"/>).
    /// <para><see cref="AnomalyWalVolume"/> folds onto <see cref="CheckpointPressure"/> because WAL volume leads checkpoint pressure.
    /// <see cref="AnomalyCpuBurn"/> also folds onto <see cref="CpuDecomposition"/>, as the cores fact is base-0 context (#3691).</para>
    /// <para><see cref="AnomalyBadActorShare"/> names the <see cref="BadActorFamily"/> alias, which no story path carries. The alias edge
    /// in <c>PgTargetRelationshipGraph.Query.cs</c> joins the anomaly to its statement's card.</para>
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string[]> AnomalyToFamilies =
        new Dictionary<string, string[]>(StringComparer.Ordinal)
        {
            [AnomalyDeadlockRate] = [DeadlockRate],
            [AnomalyCpuSpike] = [CpuPercent],
            [AnomalySessionSpike] = [ConnectionSaturation],
            [AnomalyConnectionStorm] = [ConnectionSaturation],
            [AnomalyIoLatency] = [IoReadLatencyMs],
            [AnomalyReplicationLag] = [ReplicationLag],
            [AnomalyWalVolume] = [CheckpointPressure],
            [AnomalyBlocking] = [BlockingChain],
            [AnomalyPlanRegression] = [PlanRegression],
            [AnomalyCpuBurn] = [CpuBurnCores, CpuDecomposition],
            [AnomalyBadActorShare] = [BadActorFamily],
            /* lane 38 (#3691): the growth-rate deviation is the statistical reading of the trend the regular fact names. */
            [AnomalyDatabaseGrowth] = [DatabaseGrowth],
            /* #12132: the worker busy share against its own hour-of-week normal is the statistical reading of the saturation the regular fact names. */
            [MaintenanceShapeShift] = [AutovacuumWorkersSaturated],
        };

    /// <summary>The metadata prefix the wait-profile detector stamps its top contributors under —
    /// <c>contrib_Type:event</c> (value = milliseconds), the SQL Server profile's <c>contrib_TYPE</c> shape with
    /// the event appended (<c>PgTargetAnomalyDetector</c>, lane 9).</summary>
    internal const string WaitContributorMetadataPrefix = "contrib_";

    /// <summary>
    /// The regular wait fact(s) a wait-profile anomaly story folds into, from its dominant (largest-ms) <c>contrib_Type:event</c> entry:
    /// the named standout first, then the type rollup, as the scorer grades one wait once. No event yields the rollup alone, ties break
    /// ordinally, and no contributor metadata gives an empty array.
    /// </summary>
    public static string[] WaitProfileFamilies(IReadOnlyDictionary<string, double>? metadata)
    {
        if (metadata is null || metadata.Count == 0)
            return Array.Empty<string>();

        string? dominant = null;
        var dominantValue = double.NegativeInfinity;
        foreach (var (metaKey, value) in metadata)
        {
            if (!metaKey.StartsWith(WaitContributorMetadataPrefix, StringComparison.Ordinal))
                continue;

            var name = metaKey.Substring(WaitContributorMetadataPrefix.Length);
            if (name.Length == 0)
                continue;

            if (dominant is null
                || value > dominantValue
                || (value == dominantValue && string.CompareOrdinal(name, dominant) < 0))
            {
                dominantValue = value;
                dominant = name;
            }
        }

        if (dominant is null)
            return Array.Empty<string>();

        var colon = dominant.IndexOf(':');
        if (colon <= 0 || colon == dominant.Length - 1)
            return [WaitKey(colon <= 0 ? dominant : dominant[..colon], null)];

        var waitType = dominant[..colon];
        var waitEvent = dominant[(colon + 1)..];
        return [WaitKey(waitType, waitEvent), WaitKey(waitType, null)];
    }

    private static void AppendNormalised(StringBuilder builder, string text)
    {
        var pendingUnderscore = false;
        foreach (var c in text)
        {
            if (char.IsLetterOrDigit(c))
            {
                if (pendingUnderscore && builder.Length > WaitKeyPrefix.Length && builder[^1] != '_')
                    builder.Append('_');
                pendingUnderscore = false;
                builder.Append(char.ToUpperInvariant(c));
            }
            else
            {
                pendingUnderscore = true;
            }
        }
    }
}

/// <summary>
/// The metadata names that carry connection holders' names (#12769). <see cref="Fact.Metadata"/> is doubles, so the name is the key's suffix
/// and the count its value.
/// </summary>
public static class PgTargetConnectionNames
{
    public const string UserHolder = "holder_user:";
    public const string UserHolderIdle = "holder_user_idle:";
    public const string ApplicationHolder = "holder_app:";
    public const string ApplicationHolderIdle = "holder_app_idle:";
    public const string HoldersTotal = "holders_total";
    public const string HoldersLongIdle = "holders_long_idle";
    /// <summary>Connections of the capture in groups past the collector's cap, stored without a name (#13474).</summary>
    public const string HoldersUnnamed = "holders_unnamed";
    public const string NewByApplication = "new_app:";
    public const string NewByClient = "new_client:";
    /// <summary>New connections of the capture in groups past the collector's cap, stored without a name (#13474).</summary>
    public const string NewUnnamed = "new_unnamed";

    /// <summary>True when the largest name stays the largest even if every unnamed connection belongs to one other name.</summary>
    public static bool LargestIsCertain(IReadOnlyList<double> namedDescending, double unnamed) =>
        namedDescending.Count > 0 && namedDescending[0] - (namedDescending.Count > 1 ? namedDescending[1] : 0) >= unnamed;
}
