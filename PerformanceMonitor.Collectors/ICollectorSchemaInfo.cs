/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The engine-neutral schema surface of a collector definition: what a storage host needs to create the destination
/// table and address the prefix columns without the row type. <see cref="CollectorCatalog.All"/> enumerates
/// definitions through it, and Darling generates its Postgres DDL from it.
/// </summary>
public interface ICollectorSchemaInfo
{
    /// <summary>Collector name as used in schedules and collection logs (e.g. "wait_stats").</summary>
    string Name { get; }

    /// <summary>
    /// The engine whose dialect this definition's query text is written in. A definition is only dispatched at a target
    /// whose <see cref="CollectorTargetInfo.Engine"/> matches (see
    /// <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>).
    /// </summary>
    CollectorTargetEngine TargetEngine => CollectorTargetEngine.SqlServer;

    /// <summary>
    /// Whether the collector runs once per database, reachable without the row type so a fault sentence can say whether
    /// an extension must be created in one database or in each. <see cref="ICollectorDefinition{TRow}"/> declares the
    /// same member.
    /// </summary>
    bool RunsPerDatabase(CollectorTargetInfo target) => false;

    /// <summary>
    /// The query this definition builds for <paramref name="context"/>, reachable without its row type (#7681): the
    /// service registers the shape of every PostgreSQL collector's statement at startup. Null when it builds none.
    /// </summary>
    CollectorQuery? BuildQueryUntyped(CollectorContext context) => null;

    /// <summary>Destination table; hosts prepend their standard prefix columns when writing.</summary>
    string TargetTable { get; }

    /// <summary>
    /// Whether the target table's standard prefix includes an id as its first column
    /// (running_jobs is keyed by (collection_time, server) alone and has none).
    /// </summary>
    bool IncludesCollectionId { get; }

    /// <summary>
    /// Name of the prefix id column in the destination schema: "collection_id" almost everywhere, "deadlock_id" and
    /// "blocked_report_id" for the XE tables, "config_id" for the config snapshots. Only hosts that generate DDL or
    /// address columns by name use it, and Darling's names mirror Lite's so analysis SQL twins without translation.
    /// </summary>
    string PrefixIdColumnName { get; }

    /// <summary>
    /// Name of the prefix timestamp column in the destination schema. "collection_time" almost
    /// everywhere; the config snapshots use "capture_time".
    /// </summary>
    string PrefixTimeColumnName { get; }

    /// <summary>Payload columns in exactly the order the definition emits them.</summary>
    IReadOnlyList<CollectorColumn> PayloadColumns { get; }

    /// <summary>
    /// Whether this collector applies to the target at all, the single target gate both SKUs share (for example
    /// memory_pressure_events is false on Azure SQL DB, which has no <c>sys.dm_os_ring_buffers</c>). Hosts skip the cycle
    /// when false, Lite through <see cref="CollectorCatalog.AppliesTo(string, CollectorTargetInfo)"/>. It is declared on
    /// this non-generic surface so it can be evaluated by name without the row type.
    /// </summary>
    bool AppliesTo(CollectorTargetInfo target);

    /// <summary>
    /// True when the collector's query sets a short <c>SET LOCK_TIMEOUT</c>, so SQL error 1222 is a deliberate yield (#1805).
    /// Hosts log it as <c>YIELDED</c>, outside the error counts, and ask by name
    /// (<see cref="CollectorCatalog.YieldsOnLockTimeout(string)"/>). A 1222 from any other collector stays an ERROR.
    /// </summary>
    bool YieldsOnLockTimeout { get; }

    /// <summary>
    /// Wall-clock ceiling for one unit of work: watermark refresh, command and drain (#2150). Null = unbounded.
    ///
    /// <para><c>CommandTimeout</c> does not bound this: SqlClient resets it on every read, so a trickling result set
    /// never trips it (#2150).</para>
    ///
    /// <para>Exceeding it fails that item only and does not advance its watermark, so the range is re-read. For
    /// <c>query_store</c> it counts toward the #2111 consecutive failures that narrow the window.</para>
    ///
    /// <para>The host enforces it, since it owns the cancellation token. On the base interface so a host can ask by
    /// collector name (#2864).</para>
    /// </summary>
    TimeSpan? PerItemWallClockBudget { get; }

    /// <summary>
    /// Wall-clock ceiling for one whole per-database pass (#6875), on top of <see cref="PerItemWallClockBudget"/>. A spent
    /// pass starts no further database and the next resumes after the last one started (<see cref="PassBudget"/>). Null means
    /// no ceiling and no rotation. Declared on <see cref="CollectorDefinitionBase{TRow}"/> too.
    /// </summary>
    TimeSpan? PassWallClockBudget => null;

    /// <summary>
    /// True when the rows of all databases of a run are written in one store write after the last database (#13661, #14196), on
    /// the per-database and the enumerated path. For a snapshot whose readers take the newest <c>collection_time</c> as complete.
    /// False writes each database before the next is read. Declared on <see cref="CollectorDefinitionBase{TRow}"/> too.
    /// </summary>
    bool StoresPassAsOneBatch => false;

    /// <summary>
    /// Per-server collector state the host loads before the query is built (<see cref="CollectorContext.State"/>) and persists
    /// after the cycle (<see cref="CollectorContext.PendingState"/>). Not derivable from the collected rows.
    ///
    /// <para>default_trace_events keeps its last-seen trace file path here, which a zero-row cycle must still record
    /// (#1962).</para>
    ///
    /// <para>Empty means no state query. On the non-generic surface so <see cref="CollectorCatalog.All"/> can enumerate
    /// them.</para>
    /// </summary>
    IReadOnlyList<string> StateKeys { get; }

    /// <summary>
    /// PostgreSQL extensions this collector's query cannot run without, with each one's install cost (#3187).
    ///
    /// <para>A missing one degrades to a non-fatal <c>PERMISSIONS</c> skip that stores nothing, so it is declared.
    /// <c>Darling/README.md</c>'s permissions paragraph is pinned to this: the build fails until it names a new one.</para>
    ///
    /// <para>Not the roster of <c>PgExtensionAvailabilityCollector</c> (see <see cref="PgExtensionDependency"/>).</para>
    /// </summary>
    IReadOnlyList<PgExtensionDependency> RequiredPgExtensions => Array.Empty<PgExtensionDependency>();

    /// <summary>
    /// True when this collector's table stays a plain table: no hypertable, compression or TimescaleDB retention, and it is
    /// purged by the time-sliced DELETE path (#5640). For low-volume collectors. The hypertable count drives compression
    /// and worker sizing (#3035, #3044, #3107), so a test counts the exceptions.
    /// </summary>
    bool StaysPlainTable => false;

    /// <summary>
    /// True when this collector's table is a hypertable outside the compression grid: no phase slot, not counted in worker
    /// sizing, not in <c>TimescaleSupport.HypertableTables</c>, and compressed by its own step (#8967, #9216). Taking a
    /// grid slot is a grid decision (#3035, #3044, #3107). Only meaningful with <see cref="StaysPlainTable"/> false.
    /// </summary>
    bool CompressionOffGrid => false;

    /// <summary>
    /// True when only Darling stores and schedules this collector: Lite creates no table, lists no schedule row and never
    /// dispatches it (#5632). The holder is <c>query_store_forced_plans</c>, whose reader is a Darling MCP read.
    /// </summary>
    bool IsDarlingOnly => false;

    /// <summary>
    /// True when this PostgreSQL collector calls Aurora built-in functions on an Aurora target (#6143), so the host reads
    /// each one's schema from <c>pg_catalog.pg_proc</c> before building the query
    /// (<see cref="CollectorContext.PgFunctionSchemas"/>).
    /// </summary>
    bool ReadsAuroraFunctions => false;

    /// <summary>
    /// When set, the host runs this PostgreSQL collector's read with a local <c>work_mem</c> sized from the target's
    /// <c>pg_stat_statements.max</c> and this many bytes an entry (#9062), so a function in FROM that returns one row per
    /// entry keeps its result in memory instead of spilling a temp file on every call. Null leaves the setting alone.
    /// </summary>
    int? ReadWorkMemBytesPerEntry => null;

    /// <summary>
    /// Whether the query built for <paramref name="context"/> reads an object of <paramref name="extension"/> (#6888). False
    /// where this target uses another source. The host reports an extension that is not created as missing, without sending
    /// the query, only for one the query reads.
    /// </summary>
    bool ReadsPgExtension(PgExtensionDependency extension, CollectorContext context) => true;

    /// <summary>
    /// True when this definition writes query-tag sightings (#9705): it overrides <c>DescribeQueryTagSightings</c>, so its
    /// rows put keys into <c>collect.query_tag_sightings</c>. The retention sweep asks the catalog by name which collectors
    /// feed that table and keeps a sighting as long as the longest of their raw retentions.
    /// <see cref="CollectorDefinitionBase{TRow}"/> derives it from the override.
    /// </summary>
    bool WritesQueryTagSightings => false;

    /// <summary>
    /// Time column whose latest stored value the host reads before building the query, exposed as
    /// <see cref="CollectorContext.Watermark"/>. Null when the collector needs no watermark.
    /// </summary>
    string? WatermarkColumn => null;

    /// <summary>True when the collector stores its own read position and each run reads on from it, with no watermark column (#14144).</summary>
    bool ResumesFromStoredPosition => false;
}
