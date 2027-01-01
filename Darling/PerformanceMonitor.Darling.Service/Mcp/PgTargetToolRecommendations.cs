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
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The <c>next_tools</c> table for the PostgreSQL-target fact vocabulary (#3542), the arm <see cref="ToolRecommendations.GetForStoryPath"/>
/// consults before its SQL Server prefix arms, so a PostgreSQL story never names <c>get_wait_stats</c>. Keyed by <see cref="PgTargetFactKeys"/>,
/// with the two dynamic families (<see cref="PgTargetFactKeys.WaitKeyPrefix"/>, <see cref="PgTargetFactKeys.BadActorKeyPrefix"/>) resolved by prefix.
/// A key no row claims yields null and the caller skips it.
/// </summary>
internal static class PgTargetToolRecommendations
{
    private static readonly Dictionary<string, List<ToolRecommendation>> ByFactKey = new(StringComparer.Ordinal)
    {
        [PgTargetFactKeys.ServerMajorVersion] =
        [
            new("get_pg_extensions", "Which extensions this target has installed and available: the readiness picture behind the facts"),
        ],
        [PgTargetFactKeys.ConfigSharedBuffers] = ConfigReads(),
        [PgTargetFactKeys.ConfigMaxWalSize] = ConfigReads(),
        [PgTargetFactKeys.ConfigEffectiveCacheSize] = ConfigReads(),
        [PgTargetFactKeys.ConfigRandomPageCost] = ConfigReads(),
        [PgTargetFactKeys.ConfigTrackIoTiming] = ConfigReads(),
        [PgTargetFactKeys.ConfigCheckpointTimeout] = ConfigReads(),
        [PgTargetFactKeys.ConfigWalCompression] = ConfigReads(),
        [PgTargetFactKeys.ConfigAutovacuumOff] = ConfigReads(),
        [PgTargetFactKeys.ConfigMaxConnections] = ConfigReads(),
        [PgTargetFactKeys.ConfigSuperuserReserved] = ConfigReads(),
        [PgTargetFactKeys.ConfigReservedConnections] = ConfigReads(),
        [PgTargetFactKeys.ConfigWorkMem] = ConfigReads(),
        [PgTargetFactKeys.ConfigMaintWorkMem] = ConfigReads(),
        [PgTargetFactKeys.ConfigStatStatementsMissing] =
        [
            new("get_pg_extensions", "Whether pg_stat_statements is installed, available, or one CREATE EXTENSION away"),
            new("get_pg_server_config", "shared_preload_libraries and the settings that gate statement tracking"),
        ],
        [PgTargetFactKeys.ConfigStatStatementsEviction] =
        [
            new("get_pg_top_queries", "Which statements the totals cover, with the eviction passes the window recorded"),
            new("get_pg_server_config", "pg_stat_statements.max and whether a restart is pending"),
        ],
        [PgTargetFactKeys.SlowerDatabase] =
        [
            new("get_pg_top_queries", "group_by=fingerprint: the statement across this server's databases, with the fastest and slowest database mean"),
            new("get_pg_plans", "The plan shapes the statement ran with in the slow database and in one at the median"),
            new("get_pg_table_bloat", "How much dead space the tables the statement reads hold in the slow database"),
            new("get_pg_autovacuum_health", "When those tables were last analyzed, and the analyze backlog"),
        ],
        [PgTargetFactKeys.SequenceHeadroom] =
        [
            new("get_pg_sequence_capacity", "Every sequence and key column by percent used, with the days left at the recent rate and the grant for one the monitoring role cannot read"),
        ],
        /* #12099: get_pg_standby_stats is named in the advice text and not listed on this row: a recommendation adds it to the /core closure, which would then pass the ruled 70 to 90 band. */
        [PgTargetFactKeys.StandbyStalled] =
        [
            new("get_pg_replication_stats", "The primary's view of the same standby, which keeps reading streaming while a paused replay applies nothing"),
            new("get_pg_server_config", "max_standby_streaming_delay and hot_standby_feedback, which decide how long replay waits for a query and whether it cancels it"),
        ],
        [PgTargetFactKeys.StandbyConflicts] =
        [
            new("get_pg_server_config", "hot_standby_feedback, max_standby_streaming_delay and max_standby_archive_delay on the standby, which decide whether replay cancels a query or waits for it"),
        ],
        [PgTargetFactKeys.SyncStandbyMissing] =
        [
            new("get_pg_replication_stats", "Each connected standby with its sync_state, to see which named standby is missing"),
            new("get_pg_server_config", "synchronous_standby_names and synchronous_commit as configured"),
        ],
        [PgTargetFactKeys.JitShare] =
        [
            new("get_pg_top_queries", "jit_time_ms and jit_pct_of_exec_time for each statement in the window, to see which ones compile"),
            new("get_pg_server_config", "jit and jit_above_cost, including any role or database override"),
        ],
        /* #12101: get_pg_subscriptions is named in the advice text and not listed here: a recommendation adds it to the /core closure, which is then 91 tools and past the ruled 70 to 90 band. */
        [PgTargetFactKeys.SubscriptionStalled] =
        [
            new("get_pg_replication_slots", "On the publisher, the slot a stalled subscription leaves holding WAL"),
        ],
        /* #12097: get_pg_disk_usage is named in the advice text and not listed here: a recommendation adds it to the /core closure, which is then 91 tools and past the ruled 70 to 90 band. */
        [PgTargetFactKeys.WalDirectoryGrowth] =
        [
            new("get_pg_replication_slots", "A slot that retains WAL because its consumer is behind or gone"),
            new("get_pg_server_config", "max_wal_size, wal_keep_size and archive_command as configured"),
        ],
        [PgTargetFactKeys.WalSenderHeadroom] =
        [
            new("get_pg_replication_stats", "Each connected standby and subscriber, the walsenders the limit counts"),
            new("get_pg_server_config", "max_wal_senders as configured, and whether a restart is pending"),
        ],
        [PgTargetFactKeys.ReplicationSlotHeadroom] =
        [
            new("get_pg_replication_slots", "Every slot, active or not, with the WAL each retains, to find one to drop before raising the limit"),
            new("get_pg_server_config", "max_replication_slots as configured, and whether a restart is pending"),
        ],
        [PgTargetFactKeys.LockTableHeadroom] =
        [
            new("get_pg_lock_stats", "The locks held by type and mode, to find the transaction or statement that holds the most"),
            new("get_pg_server_config", "max_locks_per_transaction, max_connections and max_prepared_transactions as configured"),
        ],
        [PgTargetFactKeys.BackgroundWorkerHeadroom] =
        [
            new("get_pg_session_states", "Sessions by backend type, including the parallel and logical replication workers the limit counts"),
            new("get_pg_server_config", "max_worker_processes, max_parallel_workers and the replication limits as configured"),
        ],
        [PgTargetFactKeys.PreparedTransactionHeadroom] =
        [
            new("get_pg_xmin_horizon", "The oldest prepared transaction among the holders of the xmin horizon"),
            new("get_pg_server_config", "max_prepared_transactions as configured, and whether a restart is pending"),
        ],
        [PgTargetFactKeys.PreparedTransactionAge] =
        [
            new("get_pg_xmin_horizon", "The oldest prepared transaction among the holders of the xmin horizon, with its gid and owner"),
            new("get_pg_lock_stats", "The locks a prepared transaction still holds, which wait for its COMMIT PREPARED or ROLLBACK PREPARED"),
        ],
        [PgTargetFactKeys.PendingRestart] =
        [
            new("get_pg_server_config", "Each setting marked pending_restart with the value the server is running now, and its source file and line"),
        ],
        [PgTargetFactKeys.SecurityHbaNoPassword] =
        [
            new("get_pg_security_checks", "Each pg_hba.conf rule that uses trust, with its line number"),
        ],
        [PgTargetFactKeys.SecurityHbaClearPassword] =
        [
            new("get_pg_security_checks", "Each pg_hba.conf rule that uses password, with its line number"),
        ],
        [PgTargetFactKeys.SecurityPasswordEncryption] =
        [
            new("get_pg_security_checks", "The password_encryption check and how to fix it"),
        ],
        [PgTargetFactKeys.SecurityUnencryptedSessions] =
        [
            new("get_pg_security_checks", "The unencrypted sessions per database by user, application and client address"),
        ],
        [PgTargetFactKeys.SecurityPublicSchemaCreate] =
        [
            new("get_pg_security_checks", "Each database where PUBLIC can create in the public schema"),
        ],
        [PgTargetFactKeys.ConfigHiddenByLogin] =
        [
            new("get_pg_server_config", "The source of the setting, and the per-role and per-database overrides"),
        ],
        [PgTargetFactKeys.ConfigHugePages] =
        [
            new("get_pg_server_config", "huge_pages, huge_pages_status, shared_buffers and shared_memory_size_in_huge_pages as configured, and whether a restart is pending"),
        ],
        [PgTargetFactKeys.InvalidIndex] =
        [
            new("get_pg_index_usage", "Each invalid index, whether it is ready, its size and its table, ranked Critical"),
        ],
        [PgTargetFactKeys.DuplicateIndex] =
        [
            new("get_pg_index_gaps", "Each duplicate and overlapping index with the index that covers it, both sizes, both scan counts since the statistics reset, and whether a drop is suggested"),
            new("get_pg_index_usage", "The scan counts and last scan of every index on the table, to check that nothing reads the redundant one"),
        ],
        [PgTargetFactKeys.FkWithoutIndex] =
        [
            new("get_pg_index_gaps", "Each foreign key with no supporting index: its columns in key order, the referenced table, the referencing table's size and the CREATE INDEX CONCURRENTLY line"),
            new("get_pg_lock_stats", "Lock waits on the referencing table"),
        ],
        [PgTargetFactKeys.PostureFsync] = ConfigReads(),
        [PgTargetFactKeys.PostureFullPageWrites] = ConfigReads(),
        [PgTargetFactKeys.PostureSynchronousCommit] = ConfigReads(),
        [PgTargetFactKeys.PostureDataChecksums] = ConfigReads(),
        [PgTargetFactKeys.CheckpointPressure] =
        [
            new("get_pg_write_stats", "Checkpoint counts, WAL bytes and bgwriter activity over the window"),
            new("get_pg_server_config", "max_wal_size, checkpoint_timeout and checkpoint_completion_target as configured"),
        ],
        [PgTargetFactKeys.WalVolumeShift] =
        [
            new("get_pg_write_stats", "WAL bytes per interval over the window"),
        ],
        [PgTargetFactKeys.WalBuffersFull] =
        [
            new("get_pg_write_stats", "wal_buffers_full, WAL records and the WAL write and sync times over the window"),
            new("get_pg_server_config", "wal_buffers and track_wal_io_timing as configured"),
        ],
        [PgTargetFactKeys.SlruMiss] =
        [
            new("get_pg_write_stats", "The slru list: each SLRU cache's blocks, reads and read share over the window"),
            new("get_pg_wait_stats", "SubtransSLRU and MultiXact LWLock waits beside the cache misses"),
        ],
        [PgTargetFactKeys.BackendFsync] =
        [
            new("get_pg_write_stats", "buffers_backend_fsync, checkpoint counts and bgwriter activity over the window"),
            new("get_pg_server_config", "checkpoint_timeout, max_wal_size and the flush settings as configured"),
        ],
        [PgTargetFactKeys.BufferCachePressure] =
        [
            new("get_pg_database_stats", "Per-database block hits and reads: the hit-ratio arm"),
            new("get_pg_io_stats", "Evictions and reads by backend type and context (PG 16+)"),
            new("get_pg_buffer_usage", "What the buffer cache holds right now, by relation"),
            /* Lane 29 of #3691: the composition drill-down names the relation that holds the pool; this is the read for what reads it. */
            new("get_pg_top_queries", "The heaviest statements with their shared_blks_read beside shared_blks_hit, which of them is missing the cache"),
        ],
        [PgTargetFactKeys.Tps] = DatabaseReads(),
        [PgTargetFactKeys.HitRatio] = DatabaseReads(),
        [PgTargetFactKeys.DeadlockRate] =
        [
            new("get_pg_database_stats", "The engine's per-database deadlock counter the rate is derived from"),
            new("get_pg_deadlocks", "The deadlock graphs the log captured: exemplars, not the count"),
            new("get_pg_deadlock_detail", "One captured deadlock's full graph and statements"),
        ],
        [PgTargetFactKeys.ChecksumFailures] =
        [
            new("get_pg_database_stats", "The per-database checksum_failures counter and the window it rose in"),
        ],
        [PgTargetFactKeys.ParallelWorkerStarvation] =
        [
            new("get_pg_database_stats", "The per-database parallel_workers_to_launch and parallel_workers_launched counters the share is derived from (PostgreSQL 18 and later)"),
            new("get_pg_server_config", "max_parallel_workers, max_worker_processes and max_parallel_workers_per_gather, with any role or database override"),
        ],
        [PgTargetFactKeys.CorruptionLogEvents] =
        [
            new("get_pg_log_events", "The corruption family (SQLSTATE XX001, XX002): each error's time, database and message, which name the relation file, index or block"),
            new("get_pg_database_stats", "The per-database checksum_failures counter, the independent check for damaged pages"),
        ],
        /* #12187: get_pg_host_stats is named in the advice text and not listed here: a recommendation adds it to the /core closure, which is then 91 tools and past the ruled 70 to 90 band. */
        [PgTargetFactKeys.PgLogDiskFull] =
        [
            new("get_pg_log_events", "The error family (SQLSTATE 53100): each error's time, database and message"),
            new("get_pg_server_config", "temp_file_limit and the other settings the advice names"),
        ],
        [PgTargetFactKeys.PgLogOutOfMemory] =
        [
            new("get_pg_log_events", "The error family (SQLSTATE 53200): each error's time, database and message"),
            new("get_pg_server_config", "work_mem, hash_mem_multiplier, maintenance_work_mem, max_connections and max_locks_per_transaction"),
        ],
        [PgTargetFactKeys.PgLogTooManyConnections] =
        [
            new("get_pg_log_events", "The error family (SQLSTATE 53300): each refusal's time and message"),
            new("get_pg_session_states", "Who holds the connection slots, and whether they are idle or idle in transaction"),
        ],
        [PgTargetFactKeys.PgLogForkFailed] =
        [
            new("get_pg_log_events", "The error family: each could not fork line with the OS error it ends in"),
        ],
        [PgTargetFactKeys.PgLogAuthBurst] =
        [
            new("get_pg_log_events", "The error family (SQLSTATE 28P01): each failure's time and user, and the connection family for client addresses where log_connections is on"),
        ],
        [PgTargetFactKeys.TempSpill] =
        [
            new("get_pg_database_stats", "Per-database temp files and temp bytes over the window"),
            new("get_pg_top_queries", "The statements writing the most temp blocks"),
            new("get_pg_server_config", "work_mem as configured"),
        ],
        /* #12056: local storage holds the temp files on Aurora, so the temp-file log events come first. */
        [PgTargetFactKeys.LocalStorageLow] =
        [
            new("get_pg_log_events", "Temp file log events (family temp_file): the statements that wrote them and the file sizes"),
            new("get_pg_instance_events", "The newest FreeLocalStorage reading with the time it was published"),
            new("get_pg_server_config", "work_mem as configured"),
        ],
        /* #12100: free space on the data directory mount of a self-hosted target. */
        [PgTargetFactKeys.HostDiskLow] =
        [
            new("get_pg_replication_slots", "Retained WAL per slot, when an inactive slot is holding it"),
            new("get_pg_table_bloat", "The relations whose rebuild would give space back"),
        ],
        /* #12770: only tools already in the /core closure; get_pg_capacity_forecast is named in the advice prose. */
        [PgTargetFactKeys.DiskFullForecast] =
        [
            new("get_pg_replication_slots", "Retained WAL per slot, when an inactive slot is holding it"),
            new("get_pg_table_bloat", "The relations whose rebuild would give space back"),
        ],
        /* #12189: the certificate itself, with the time it was seen. */
        [PgTargetFactKeys.TlsCertificateExpiry] =
        [
            new("get_pg_server_config", "The certificate's subject, issuer, validity dates and thumbprint, with the time the collector saw it"),
        ],
        /* #12186: a mount of the host other than the data directory's, usually a pg_wal or tablespace volume. Only tools
           already in the /core closure: get_pg_disk_usage and get_pg_host_stats are named in the advice prose, which the
           closure does not read, so the closure stays inside its ruled band. */
        [PgTargetFactKeys.HostMountLow] =
        [
            new("get_pg_replication_slots", "Retained WAL per slot, when an inactive slot is holding it"),
            new("get_pg_table_bloat", "The relations whose rebuild would give space back, for a tablespace volume"),
        ],
        [PgTargetFactKeys.ConnectionSaturation] =
        [
            new("get_pg_connections", "Who holds the connections, by user, application, state and database"),
            new("get_pg_session_states", "Sessions by state over the window, and the redacted share"),
            new("get_pg_server_config", "max_connections and superuser_reserved_connections as configured"),
        ],
        [PgTargetFactKeys.MonitoringPermissions] =
        [
            new("get_pg_session_states", "How much of pg_stat_activity the monitoring role could see"),
        ],
        /* #3691 between waves (lane 14's report): the idle fact names two of three chains its advice sends the operator
           to — the xmin claim and the blocking leaf — so the reads for both follow the session read. */
        [PgTargetFactKeys.IdleInTransaction] =
        [
            new("get_pg_session_states", "Idle-in-transaction sessions and how long they have held"),
            new("get_pg_xmin_horizon", "Whether the parked transaction is the session holding the xmin horizon back"),
            new("get_pg_blocking", "Whether the parked transaction is the root of a captured blocking chain"),
        ],
        [PgTargetFactKeys.AutovacuumBacklog] =
        [
            new("get_pg_autovacuum_health", "Per-table dead tuples against each table's own threshold, and when autovacuum last ran"),
            new("get_pg_table_bloat", "How much space the backlog has already cost"),
        ],
        /* #3691 step 22: the per-table reloption card reads the same two tools as the backlog it sits beside — the
           per-table list (disabled tables first, so the operator sees the rest of the set) and what it has cost. */
        [PgTargetFactKeys.ConfigAutovacuumDisabled] =
        [
            new("get_pg_autovacuum_health", "Every disabled table past its own line, with dead tuples, threshold and when autovacuum last ran"),
            new("get_pg_table_bloat", "How much space the unvacuumed table has already cost"),
        ],
        /* #12132: the per-minute worker sample is its own read, not the hourly table one. */
        [PgTargetFactKeys.AutovacuumWorkersSaturated] =
        [
            new("get_pg_autovacuum_workers", "Each running autovacuum worker with its table, phase and progress, and how often every slot was busy"),
            new("get_pg_autovacuum_health", "Which tables are past their own trigger line while the workers are busy"),
        ],
        [PgTargetFactKeys.AutovacuumLongRun] =
        [
            new("get_pg_autovacuum_workers", "The worker's table, phase, heap blocks scanned and index vacuum passes, and the longest runs in the window"),
            new("get_pg_xmin_horizon", "Whether a held horizon is keeping the run from removing what it finds"),
        ],
        [PgTargetFactKeys.StaleStatistics] =
        [
            new("get_pg_autovacuum_health", "Modifications since the last analyze per table, against each table's own analyze line, and when it last ran"),
        ],
        [PgTargetFactKeys.StalePartitionedStatistics] =
        [
            new("get_pg_autovacuum_health", "How the partitions themselves are kept analyzed: modifications since each one's last analyze and when it ran"),
            new("get_pg_extensions", "Whether pg_cron is installed to schedule the ANALYZE of the parent"),
        ],
        [PgTargetFactKeys.WraparoundTrend] =
        [
            new("get_pg_wraparound_risk", "XID and MultiXact age per database against autovacuum_freeze_max_age"),
            new("get_pg_autovacuum_health", "Whether the freeze work is keeping up"),
        ],
        [PgTargetFactKeys.XminHold] =
        [
            new("get_pg_xmin_horizon", "What is holding the horizon back, by source"),
            new("get_pg_replication_slots", "Slot xmin and retained WAL, when the holder is a slot"),
            new("get_pg_session_states", "The idle-in-transaction session, when the holder is a backend"),
        ],
        [PgTargetFactKeys.CpuPercent] =
        [
            new("get_pg_cpu_utilization", "Instance CPU over the window (Aurora, RDS and Azure)"),
            new("get_pg_top_queries", "The statements consuming the most execution time"),
        ],
        [PgTargetFactKeys.AnomalyTps] = DatabaseReads(),
        [PgTargetFactKeys.AnomalySessionSpike] =
        [
            new("get_pg_connections", "Who holds the connections, by state, database, user, application and client"),
        ],
        [PgTargetFactKeys.AnomalyConnectionStorm] =
        [
            new("get_pg_connections", "The clients and applications opening the new connections"),
        ],
        [PgTargetFactKeys.SessionsDropped] =
        [
            new("get_pg_database_stats", "The abandoned, fatal and killed session counts per database over the window"),
        ],
        [PgTargetFactKeys.AnomalyCpuSpike] =
        [
            new("get_pg_cpu_utilization", "Instance CPU over the window against the usual level for this hour"),
        ],
        [PgTargetFactKeys.AnomalyDeadlockRate] =
        [
            new("get_pg_database_stats", "The deadlock counter deltas the ratio is computed from"),
            new("get_pg_deadlocks", "The captured deadlock graphs"),
        ],
        [PgTargetFactKeys.AnomalyWaitProfile] = WaitReads(),
        /* lane 24 (#3691): the stock SAMPLED wait profile reads the same three wait tools; get_pg_wait_sampling is the one
           that carries its rows. */
        [PgTargetFactKeys.AnomalySampledWaitProfile] = WaitReads(),

        /* v2 (#3691), pre-filled by the v2 plumbing as the v1 rows were: which get_pg_* read a family's table is
           a fact about the product, not a threshold, and PgTargetMcpSurfaceTests requires a row for every key
           the day it is declared. The content lanes (11 I/O, 12 replication, 13 bloat, 15 WAL) may sharpen a
           reason in their own PR; the tool names are the tables' reads. */
        [PgTargetFactKeys.IoReadLatencyMs] = IoReads(),
        [PgTargetFactKeys.IoWriteLatencyMs] = IoReads(),
        [PgTargetFactKeys.AnomalyIoLatency] =
        [
            new("get_pg_io_stats", "Reads, read time and evictions by backend type and context (PG 16+)"),
        ],
        [PgTargetFactKeys.ReplicationLag] =
        [
            new("get_pg_replication_stats", "Per-standby write, flush and replay lag over the window"),
            new("get_pg_write_stats", "How much WAL the primary is producing for the standbys to replay"),
        ],
        [PgTargetFactKeys.SlotRetention] =
        [
            new("get_pg_replication_slots", "Each slot's retained WAL, activity and safe_wal_size"),
            new("get_pg_server_config", "max_slot_wal_keep_size and wal_keep_size as configured"),
        ],
        [PgTargetFactKeys.SlotDecodingSpill] =
        [
            new("get_pg_replication_slots", "Bytes each logical slot decoded, spilled and streamed in the window"),
            new("get_pg_server_config", "logical_decoding_work_mem as configured"),
        ],
        [PgTargetFactKeys.SlotXmin] =
        [
            new("get_pg_replication_slots", "Each slot's xmin and catalog_xmin, and whether it is active"),
            new("get_pg_xmin_horizon", "The horizon by holder: the slot against the other candidates"),
        ],
        [PgTargetFactKeys.AnomalyReplicationLag] =
        [
            new("get_pg_replication_stats", "Replay lag over the window against the usual level for this hour"),
        ],
        [PgTargetFactKeys.BloatTrend] =
        [
            new("get_pg_table_bloat", "Estimated table bloat by relation, sampled hourly"),
            new("get_pg_autovacuum_health", "Whether autovacuum is keeping up on the growing tables"),
        ],
        [PgTargetFactKeys.IndexBloatTrend] =
        [
            new("get_pg_index_bloat", "Estimated index bloat by index, sampled daily"),
            new("get_pg_index_usage", "Whether the bloated index is read at all"),
        ],
        [PgTargetFactKeys.AnomalyWalVolume] =
        [
            new("get_pg_write_stats", "WAL bytes per interval over the window against the usual level for this hour"),
        ],
        /* #12132: the busy-share deviation reads the per-minute worker sample first, then the tables that need the workers. */
        [PgTargetFactKeys.MaintenanceShapeShift] =
        [
            new("get_pg_autovacuum_workers", "Each worker's table and phase, the share of samples with every slot busy and the longest runs in the window"),
            new("get_pg_autovacuum_health", "Which tables are past their own trigger line, and what changed: a bulk load or delete, more tables needing a vacuum"),
        ],
        /* Wave 3 (#3691, between waves): the blocking family's rows, declared with its stubs — PgTargetMcpSurfaceTests
           requires a row the day a key is declared, and which get_pg_* read a family's table is a fact about the
           product, not a threshold. Lane 17 may reorder or extend them when the advice names its first question. */
        [PgTargetFactKeys.BlockingChain] = BlockingReads(),
        [PgTargetFactKeys.LockWaitEvents] =
        [
            new("get_pg_log_events", "The lock_wait family: log_lock_waits' own 'still waiting' lines, written by the engine rather than sampled"),
            new("get_pg_blocking", "The sampled chains over the same window, root blocker attributed"),
        ],
        [PgTargetFactKeys.LongRunningQuery] =
        [
            new("get_pg_session_states", "Active sessions and how long each statement has been running"),
            new("get_pg_blocking", "Whether the long runner is the root of a captured blocking chain"),
        ],
        [PgTargetFactKeys.AnomalyBlocking] = BlockingReads(),
        /* v3 (#3691 plumbing): the plan, kernel and memory families' rows, declared with their stubs — the same rule as
           wave 3's. Every tool named here was verified registered (rg over the Mcp folder); the plan read is
           get_pg_plans (there is no get_pg_plan_captures), and the host-memory columns ride pg_cpu_utilization's row
           (V136), so the host read is get_pg_cpu_utilization — no memory tool exists or is needed. The content lanes
           may reorder or extend. */
        [PgTargetFactKeys.PlanRegression] = PlanReads(),
        [PgTargetFactKeys.ParameterSensitivity] =
        [
            new("get_pg_plans", "Every plan_hash captured for the statement over the window, and when each appeared"),
            new("get_pg_column_stats", "The predicate columns' top_value_frequency and n_distinct: the skew behind the flip"),
            new("get_pg_top_queries", "The statement's calls and mean time beside its neighbours"),
        ],
        [PgTargetFactKeys.SeqScanAdvisory] =
        [
            new("get_pg_plans", "The captured plan with the Seq Scan node, its Filter (literals redacted), its row estimate and actual rows"),
            new("get_pg_predicate_stats", "Which columns the predicate names, how often it was evaluated and how selective it was (pg_qualstats): the only source an index column is named from"),
            new("get_pg_top_queries", "The statement's text, calls and mean time: what the scan costs per hour"),
            new("get_pg_table_bloat", "The relation's heap size and dead-tuple share: the size gate and the write side of the index's cost"),
            new("get_pg_column_stats", "The scanned columns' distribution, whether the selective predicate is selective for every value or only the common one"),
        ],
        [PgTargetFactKeys.TableScans] =
        [
            new("get_pg_top_queries", "The statements with many rows or buffers per call: the candidates for the one that reads the table whole"),
            new("get_pg_table_bloat", "The table's seq_scan, seq_tup_read and idx_scan over the window beside its heap size"),
            new("get_pg_plans", "Captured plans with a Seq Scan on the table, when auto_explain is loaded"),
        ],
        [PgTargetFactKeys.AnomalyPlanRegression] = PlanReads(),
        [PgTargetFactKeys.CpuBurnCores] = KernelReads(),
        [PgTargetFactKeys.CpuDecomposition] =
        [
            new("get_pg_kernel_stats", "User and system CPU time by statement over the window"),
            new("get_pg_wait_stats", "The wait time the CPU time is decomposed against"),
        ],
        [PgTargetFactKeys.AnomalyCpuBurn] = KernelReads(),
        /* lane 34 (#3691): the bad actor's own-normal deviation reads what its statement's card reads — the trend
           question first (mean stepped or calls did), the statement beside the window's others, the captured plan. */
        [PgTargetFactKeys.AnomalyBadActorShare] = BadActorReads(),
        [PgTargetFactKeys.ConfigMemoryOvercommit] =
        [
            new("get_pg_server_config", "shared_buffers, max_connections, work_mem, maintenance_work_mem and autovacuum_max_workers as set"),
            new("get_pg_cpu_utilization", "The host's memory_total_bytes the sum is measured against (the memory columns ride the capacity row)"),
            new("get_pg_session_states", "How many of max_connections are in use: the ceiling's distance from the load"),
        ],
        [PgTargetFactKeys.HostMemoryPressure] =
        [
            new("get_pg_cpu_utilization", "Host memory free, cached and total per capture over the window: the pressure reading itself"),
            new("get_pg_server_config", "The memory knobs the host's free-plus-cached share is measured against"),
            new("get_pg_buffer_usage", "What the shared cache holds while the host is short"),
        ],
        /* lane 38 (#3691): the object-growth family's rows. There is no get_pg_database_size tool yet (verified by rg over
           the Mcp folder — pg_database_size_stats has no served read; ServerPageTabsTests carries the sequencing exemption),
           so the first read is the fact itself through get_analysis_facts, and the bloat read answers the question the
           card asks first. */
        [PgTargetFactKeys.DatabaseGrowth] = GrowthReads(),
        [PgTargetFactKeys.AnomalyDatabaseGrowth] = GrowthReads(),
    };

    private static List<ToolRecommendation> GrowthReads() =>
    [
        new("get_analysis_facts", "source=pg_growth, the trend fact itself: size at both ends of the lookback, growth per day, days-to-double, the top databases by name and the instance total"),
        new("get_pg_table_bloat", "Whether the new bytes are live rows or dead ones: the bloat question the card asks first, and the database's tables by measured heap size"),
        new("get_pg_autovacuum_health", "Whether autovacuum is keeping up on the tables that grew"),
    ];

    private static List<ToolRecommendation> PlanReads() =>
    [
        new("get_pg_plans", "The captured plans for the statement, both plan_hash values and when the flip was captured"),
        new("get_pg_top_queries", "The statement's mean time and calls over the window against its neighbours"),
        new("get_pg_query_duration_trend", "The statement's duration over time, where the step is"),
    ];

    private static List<ToolRecommendation> KernelReads() =>
    [
        new("get_pg_kernel_stats", "User and system CPU time by statement (pg_stat_kcache), who burned the cores"),
        new("get_pg_top_queries", "The same statements by calls and mean time"),
        new("get_pg_extensions", "Whether pg_stat_kcache is installed and loaded: the reading exists only where it is"),
    ];

    private static List<ToolRecommendation> BlockingReads() =>
    [
        new("get_pg_blocking", "Captured blocking chains with the root blocker attributed and its recurrence across captures"),
        new("get_pg_lock_stats", "Which lock modes and relations were contended over the window"),
        new("get_pg_log_events", "The engine's written lock_wait events between the samples"),
    ];

    /* #12769: get_pg_io_trend left this row. /core's closure sits at the ruled 90 and the connections read took its place there.
       The trend is the same reads and timings as a series, and the stats read above carries them. */
    private static List<ToolRecommendation> IoReads() =>
    [
        new("get_pg_io_stats", "Reads, writes and their timings by backend type and context (PG 16+)"),
        new("get_pg_server_config", "track_io_timing, without it the timings are zero, not fast"),
    ];

    /// <summary>The reads for a story-path key, or null when no row and no prefix claims it.</summary>
    public static List<ToolRecommendation>? GetForKey(string key)
    {
        if (ByFactKey.TryGetValue(key, out var recommendations))
            return recommendations;

        if (key.StartsWith(PgTargetFactKeys.WaitKeyPrefix, StringComparison.Ordinal))
            return WaitReads();

        if (key.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal))
            return BadActorReads();

        return null;
    }

    /// <summary>Every distinct tool name this table's <c>next_tools</c> can name (#3898), read by the <c>/core</c> profile's closure computation.
    /// The prefix-matched fallbacks are reachable through their own <see cref="ByFactKey"/> entries, so the values alone are complete.</summary>
    internal static IReadOnlyCollection<string> AllToolNames { get; } =
        ByFactKey.Values
            .SelectMany(recommendations => recommendations)
            .Select(recommendation => recommendation.Tool)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>The queries family's reads, for a <c>PG_BAD_ACTOR_*</c> card and (lane 34) for the own-normal anomaly
    /// that walks into it. The advice (PgTargetAdvice.Queries.cs) ends on "which is the first question": whether the
    /// mean STEPPED (a plan change) or the calls did (a workload change). The read that answers it leads.</summary>
    private static List<ToolRecommendation> BadActorReads() =>
    [
        new("get_pg_query_duration_trend", "Whether this statement's mean execution time stepped or its call count did: the first question"),
        new("get_pg_top_queries", "This statement's deltas beside the rest of the window's top statements"),
        new("get_pg_plans", "Captured plans for the statement, when plan capture is configured"),
    ];

    private static List<ToolRecommendation> ConfigReads() =>
    [
        new("get_pg_server_config", "The current setting, its source and whether a restart is pending"),
        new("get_pg_server_config_changes", "When the setting last changed and from what"),
    ];

    /* #12132: get_pg_database_trend left this row. /core's closure sits at the ruled 90 and the autovacuum workers read
       took its place there. The trend is the same counters as a series, and the stats read above carries them. */
    private static List<ToolRecommendation> DatabaseReads() =>
    [
        new("get_pg_database_stats", "Per-database transaction, block and temp counters over the window"),
    ];

    /* #12137: get_pg_wait_trend left this row. /core's closure sits at the ruled 90 and the index gaps read took its place
       there. The trend is the wait profile as a series, and the two wait reads above already name the waits. */
    private static List<ToolRecommendation> WaitReads() =>
    [
        new("get_pg_wait_stats", "Wait events over the window (Aurora deltas)"),
        new("get_pg_wait_sampling", "Sampled wait events over the window (stock PostgreSQL)"),
    ];
}
