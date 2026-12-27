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
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The shared, engine-neutral definition of one collector: the T-SQL, the row mapping, the delta rules and the
/// payload column order. Lite and Darling run the same definition. Definitions are stateless and thread-safe,
/// and per-cycle state rides in <see cref="CollectorContext"/>.
/// </summary>
/// <typeparam name="TRow">The definition's materialized result-row shape.</typeparam>
public interface ICollectorDefinition<TRow> : ICollectorSchemaInfo
{
    /// <summary>
    /// Per-collector command timeout override in seconds (index_object_stats: 300 s per database, #1135).
    /// Null = the host's default. Enumeration queries always use the host default.
    /// </summary>
    int? CommandTimeoutSecondsOverride { get; }

    /* AppliesTo(CollectorTargetInfo) is declared on the base ICollectorSchemaInfo — the single
       authoritative target gate, evaluable by name off CollectorCatalog.All without the row type. */

    /// <summary>
    /// True when the query must run once per database on its own connection, because Azure SQL DB scopes some DMVs
    /// to the connected database (dm_io_virtual_file_stats). A database that errors is skipped and logged.
    /// </summary>
    new bool RunsPerDatabase(CollectorTargetInfo target);

    /// <summary>
    /// True when the per-database read on an Azure SQL Database logical server skips the databases monitored as
    /// their own servers (<c>AzureMasterScope.SeparatelyMonitoredDatabases</c>). Those registrations read them.
    /// <c>master</c> stays in the list unless <see cref="SkipsMasterDatabase"/> is true.
    /// </summary>
    bool SkipsSeparatelyMonitoredDatabases { get; }

    /// <summary>
    /// True when the per-database read on an Azure SQL Database logical server leaves out <c>master</c>, which cannot
    /// host a database-scoped Extended Events session (#6312). False for deadlocks, whose master item reads the
    /// server-wide telemetry blob.
    /// </summary>
    bool SkipsMasterDatabase { get; }

    /// <summary>
    /// The PostgreSQL setting that names the one database this collector reads (#12103), or null for every listed
    /// database. pg_cron exists in <c>cron.database_name</c> only, so sweeping the others fails on every run.
    /// With no value the host reads the first listed database, which answers as a missing extension.
    /// </summary>
    string? SingleDatabaseSetting { get; }

    /// <summary>
    /// UTC column beside <see cref="WatermarkColumn"/>, preferred as the watermark where non-null (#3778) and signalled through
    /// <see cref="CollectorContext.WatermarkFromUtcColumn"/>. The local column repeats an hour at autumn fall-back, and the UTC column
    /// alone would be NULL on a store with only older rows and re-collect them, hence both. Server-scoped watermark
    /// read only: never declare it with <see cref="PerDatabaseWatermarkColumn"/>.
    /// </summary>
    string? UtcWatermarkColumn { get; }

    /// <summary>
    /// Numeric (bigint) column whose latest stored value the host reads before building the query, exposed as
    /// <see cref="CollectorContext.NumericWatermark"/> (job_history's <c>instance_id</c>). The bigint twin of
    /// <see cref="WatermarkColumn"/>. Null when the collector needs none.
    /// </summary>
    string? NumericWatermarkColumn { get; }

    /// <summary>
    /// Reads <see cref="WatermarkColumn"/> off one materialized row (#4197 part b), so the host can take a batch's max
    /// watermark from the rows it wrote. Null opts the collector out of the in-memory server-scoped watermark cache.
    /// <c>pg_cpu_utilization</c> declares none: <c>Targets/RdsCpuIngestor.cs</c> is a second writer under the same
    /// collector name, so a cached value could go stale.
    /// </summary>
    Func<TRow, DateTime?>? WatermarkValueAccessor => null;

    /// <summary>
    /// The numeric twin of <see cref="WatermarkValueAccessor"/>, for <see cref="NumericWatermarkColumn"/>. Null opts out.
    /// </summary>
    Func<TRow, long?>? NumericWatermarkValueAccessor => null;

    /* StateKeys is declared on the base ICollectorSchemaInfo — like AppliesTo and YieldsOnLockTimeout,
       so the declaring collectors are enumerable off CollectorCatalog.All without the row type. */

    /// <summary>
    /// Column that scopes <see cref="WatermarkColumn"/> per database for per-database or enumerating collectors, so one database's newer
    /// event cannot watermark past another's older one still in its ring buffer. Only query_store's per-item value is
    /// clamped to the catch-up horizon. Null keeps one server-wide watermark.
    /// </summary>
    string? PerDatabaseWatermarkColumn { get; }

    /// <summary>
    /// Per-database row count at or above which the host logs a WARNING (#1556): the definition's server-side backstop
    /// (query_store's <c>TOP</c>) trimmed the oldest rows. One const with the SQL <c>TOP</c>. Applies to the enumerated
    /// item loop and the Azure per-database loop (#1836). Null = no cap.
    /// </summary>
    int? PerItemRowCountWarnThreshold { get; }

    /// <summary>
    /// Cumulative per-database text byte budget (#1556), the primary memory bound since a row cap does not bound bytes. Enforced
    /// client-side in <see cref="ReadItemAsync"/>, or <see cref="ReadAsync"/> on the Azure per-database path (#1836),
    /// and signalled by <see cref="CollectorContext.PerItemTextBudgetExceeded"/>. Null = no budget.
    /// </summary>
    int? PerItemTextByteBudget { get; }

    /// <summary>
    /// Builds the T-SQL (and any bound parameters) for this cycle.
    /// </summary>
    CollectorQuery BuildQuery(CollectorContext context);

    /// <summary><see cref="ICollectorSchemaInfo.BuildQueryUntyped"/>, from <see cref="BuildQuery"/> (#7681).</summary>
    CollectorQuery? ICollectorSchemaInfo.BuildQueryUntyped(CollectorContext context) => BuildQuery(context);

    /// <summary>
    /// Optional second query run best-effort on the same connection after <see cref="ReadAsync"/> (server_properties'
    /// health probe). Its failure is logged at debug and never fails the collector. Not run for per-database collectors.
    /// </summary>
    CollectorQuery? BuildSupplementalQuery(CollectorContext context);

    /// <summary>Merges the supplemental reader's data into the already-read rows.</summary>
    ValueTask ApplySupplementalAsync(List<TRow> rows, DbDataReader reader, CollectorContext context, CancellationToken cancellationToken);

    /// <summary>
    /// True when the batch may return a trailing (item_name, error_text) set naming items it could not probe (#1851). Declared, because
    /// a payload reader can have several result sets of its own. Returning only the payload counts as zero failures. Not read on the
    /// per-database or enumeration paths.
    /// </summary>
    bool EmitsProbeFailures { get; }

    /// <summary>
    /// Optional enumeration shape (the "[db].sys.sp_executesql" idiom). When non-null the host runs this query first
    /// (one string column, e.g. database names), then <see cref="BuildPerItemQuery"/> once per item on the same
    /// connection, feeding each reader to <see cref="ReadItemAsync"/>. An item whose query throws a SqlException is
    /// skipped with a warning, and zero items short-circuits the cycle. <see cref="ReadAsync"/> is not called.
    /// </summary>
    CollectorQuery? BuildEnumerationQuery(CollectorContext context);

    /// <summary>
    /// Optional scalar probe on the enumeration path, run once after items are listed and before the per-item loop
    /// (query_store's PRODUCTVERSION check, probed each cycle because cached connection status can be version-unknown).
    /// Best-effort with a short timeout, exposed as <see cref="CollectorContext.EnumerationProbeResult"/>, which stays
    /// null on failure. Null = no probe.
    /// </summary>
    CollectorQuery? BuildEnumerationProbe(CollectorContext context);

    /// <summary>Builds the per-item query for one enumerated item (e.g. one database).</summary>
    CollectorQuery BuildPerItemQuery(string item, CollectorContext context);

    /// <summary>Reads one enumerated item's result rows, appending to the shared accumulator.</summary>
    ValueTask ReadItemAsync(string item, DbDataReader reader, List<TRow> rows, CollectorContext context, CancellationToken cancellationToken);

    /// <summary>
    /// Materializes result rows from the query's reader, applying any definition-owned filtering.
    /// Runs entirely in the SQL phase so hosts can time SQL and storage phases separately.
    /// </summary>
    ValueTask<List<TRow>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken);

    /// <summary>
    /// Turns the rows of all databases of one per-database pass into the rows to store, for a table that has no database
    /// column (#13667). Called only with <see cref="ICollectorSchemaInfo.StoresPassAsOneBatch"/>, and never with zero rows.
    /// </summary>
    List<TRow> MergePassRows(List<TRow> rows);

    /// <summary>
    /// True when the stored rows are a total of the whole server, so a pass that did not read every database adds the last rows of
    /// the others from <see cref="PassRowMemory"/> (#13667). False for a collector whose old rows are not true now, such as
    /// blocking. Used only with <see cref="ICollectorSchemaInfo.StoresPassAsOneBatch"/>.
    /// </summary>
    bool CompletesPartialPass { get; }

    /// <summary>
    /// Emits one row's payload through the writer in <see cref="PayloadColumns"/> order,
    /// computing any deltas via <see cref="CollectorContext.Deltas"/>.
    /// </summary>
    void WritePayload(TRow row, ICollectorRowWriter writer, CollectorContext context);

    /// <summary>
    /// The oversized-plan backlog entry for a read row (#3392), or null when the plan XML was not measured, is within
    /// <see cref="QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes"/>, or has no usable cached handles. It is on the definition because a
    /// deferred fetch must pass the same plan-fetch arguments. Writes nothing, so it needs no table only one SKU has.
    /// </summary>
    OversizedPlanObservation? DescribeOversizedPlan(TRow row) => null;

    /// <summary>
    /// Describes the query keys and caller fields one already-read row saw (#5980, part of #5971): a hash sighting for
    /// a row with a query_hash, an object sighting for a procedure row, a caller sighting per application, login and host
    /// for a row with no query_hash (blocking and deadlock rows). Null when the row has no key. Reads a row only, like
    /// <see cref="DescribeOversizedPlan"/>, and each store builds its tag map from the sightings (#5985, #5990).
    /// </summary>
    IReadOnlyList<QueryTagSighting>? DescribeQueryTagSightings(TRow row) => null;
}
