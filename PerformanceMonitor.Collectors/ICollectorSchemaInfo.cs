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
    /// True when the collector's own query carries a short <c>SET LOCK_TIMEOUT</c> guard, so SQL error 1222 is a
    /// deliberate yield and not a failure (#1805). Hosts record it as a <c>YIELDED</c> collection_log row, counted
    /// apart and excluded from the error counts behind collector health. Declared here, like <see cref="AppliesTo"/>,
    /// so catch sites evaluate it by name (<see cref="CollectorCatalog.YieldsOnLockTimeout(string)"/>). Only
    /// query_snapshots sets the guard, so a 1222 from any other collector stays an ERROR.
    /// </summary>
    bool YieldsOnLockTimeout { get; }

    /// <summary>
    /// Wall-clock ceiling for one unit of work: the watermark refresh, the command, and the whole drain (#2150).
    /// Null = unbounded.
    ///
    /// <para><c>CommandTimeout</c> does not bound this. SqlClient resets it on every read that arrives, so a result set
    /// that trickles rows never trips it (#2150 shows per-database passes of up to 99.8 minutes under a 30-second
    /// timeout).</para>
    ///
    /// <para>Exceeding it abandons the item as a per-item failure and the cycle continues to the next database. A
    /// collector with a watermark did not advance it, so the range is re-read next cycle. For <c>query_store</c> the
    /// failure feeds the #2111 consecutive-failure count, so the window narrows on the next pass.</para>
    ///
    /// <para>The host enforces it, because only the host owns the cancellation token and the loop. It is on the base
    /// interface (#2864) because the catalog is keyed by name, so a host knowing only which collector ran can ask
    /// whether it is budgeted without a hardcoded name list.</para>
    /// </summary>
    TimeSpan? PerItemWallClockBudget { get; }

    /// <summary>
    /// Wall-clock ceiling for one whole per-database pass (#6875), on top of <see cref="PerItemWallClockBudget"/> for
    /// one database. A pass that has spent it starts no further database, and the next pass resumes after the last one
    /// started and wraps, so a server with hundreds of databases is covered over several passes. See
    /// <see cref="PassBudget"/>. Null means no pass ceiling and no rotation (every collector but <c>identity_capacity</c>).
    /// Declared on <see cref="CollectorDefinitionBase{TRow}"/> too, the <see cref="IsDarlingOnly"/> pair.
    /// </summary>
    TimeSpan? PassWallClockBudget => null;

    /// <summary>
    /// Named pieces of per-server collector state the host loads before the query is built
    /// (<see cref="CollectorContext.State"/>) and persists after the cycle (<see cref="CollectorContext.PendingState"/>).
    /// Unlike <see cref="ICollectorDefinition{TRow}.WatermarkColumn"/> it is not derivable from the collected rows.
    ///
    /// <para>default_trace_events is the one declaring collector: its last-seen trace file path decides whether the cycle
    /// reads only the current rollover file, and a cycle that collects zero rows must still record it (#1962).</para>
    ///
    /// <para>Empty means the host runs no state query. Keys are declared so the load is a fixed set, and on this
    /// non-generic surface so <see cref="CollectorCatalog.All"/> can enumerate them.</para>
    /// </summary>
    IReadOnlyList<string> StateKeys { get; }

    /// <summary>
    /// PostgreSQL extensions this collector's query cannot run without, each with what installing it costs (#3187).
    /// Empty for every SQL Server definition and for PostgreSQL ones that read core catalogs and Aurora's built-in
    /// functions.
    ///
    /// <para>A collector missing an extension degrades to a non-fatal <c>PERMISSIONS</c> skip and stores nothing, so the
    /// dependency is declared. <c>Darling/README.md</c>'s permissions paragraph is pinned to it, and a new collector
    /// with a dependency fails the build until the paragraph names it.</para>
    ///
    /// <para>This is not the roster of <c>PgExtensionAvailabilityCollector</c>, which lists extensions no collector reads
    /// and omits some that one does (see <see cref="PgExtensionDependency"/>).</para>
    ///
    /// <para>A default interface implementation, declared beside <see cref="AppliesTo"/> and <see cref="StateKeys"/> so
    /// the set is enumerable off <see cref="CollectorCatalog.All"/> without the row type.</para>
    /// </summary>
    IReadOnlyList<PgExtensionDependency> RequiredPgExtensions => Array.Empty<PgExtensionDependency>();

    /// <summary>
    /// True when this collector's table stays a plain table on every store: no hypertable, no compression and no
    /// TimescaleDB retention policy, and its rows are purged by the time-sliced DELETE path (#5640).
    ///
    /// <para>Every catalog entry becomes a hypertable (<c>TimescaleSupport.HypertableTables</c>) and the hypertable count
    /// drives the compression band, the worker sizing and the refresh watch lines (#3035, #3044, #3107), so an exception
    /// is named in one place and counted by a test. The holders are low-volume collectors such as the forced-plans and
    /// hints tables.</para>
    /// </summary>
    bool StaysPlainTable => false;

    /// <summary>
    /// True when this collector's table becomes a TimescaleDB hypertable (<c>TimescaleSupport.ConvertToHypertablesAsync</c>)
    /// but joins no part of the compression grid: no phase slot and no count in the worker sizing (#8967). Such a table is
    /// not in <c>TimescaleSupport.HypertableTables</c>. Its compression comes from a step of its own (the attention
    /// table's is <c>TimescaleSupport.EnsureAttentionEventsCompressionAsync</c>, #9216). A table takes a grid slot only by
    /// a grid decision (#3035, #3044, #3107). Only meaningful with <see cref="StaysPlainTable"/> false.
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
    /// Whether the query <see cref="ICollectorDefinition{TRow}.BuildQuery"/> builds for <paramref name="context"/> reads an
    /// object of <paramref name="extension"/> (#6888). True except where the collector runs without it on this target:
    /// the Aurora-native source in place of pg_stat_statements, the service-side sampler in place of pg_wait_sampling.
    /// The host answers a declared extension that is not created in the connected database with the missing-extension
    /// outcome without sending the query, but only for an extension the query reads.
    /// </summary>
    bool ReadsPgExtension(PgExtensionDependency extension, CollectorContext context) => true;

    /// <summary>
    /// True when this definition writes query-tag sightings (#9705): it overrides <c>DescribeQueryTagSightings</c>, so its
    /// rows put keys into <c>collect.query_tag_sightings</c>. The retention sweep asks the catalog by name which collectors
    /// feed that table and keeps a sighting as long as the longest of their raw retentions.
    /// <see cref="CollectorDefinitionBase{TRow}"/> derives it from the override.
    /// </summary>
    bool WritesQueryTagSightings => false;
}
