/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Where a read's coverage starts: the instant from which the store holds everything the collector wrote for the servers in
/// scope. The caller compares it with the window start (<see cref="RawWindowFloor.IsTruncated"/>).
///
/// <para>Coverage, not the oldest row: waiting_tasks and query_snapshots hold rows only while something waits or runs. A
/// server's start is the latest of these instants, moved earlier only by its rows in the window:</para>
/// <list type="bullet">
/// <item><b>First collection:</b> <c>collect.servers.created_date</c>, which no purge touches (collection_log can be kept
/// shorter).</item>
/// <item><b>Table edge:</b> the purge cutoff (<see cref="DarlingRetentionHorizons.ResolveFleetRetentionDays"/>). Rollups, raw
/// relations the gated purge owns and <see cref="DarlingRetentionHorizons.BaselineServingRawCollectors"/> have no schedule
/// edge. They use the server's oldest row at or before the window end (<see cref="FloorSql"/>), valid because these are
/// dense. With no such row, a raw relation whose collector stored rows in the window holds nothing of it (#12963).
/// The two sparse baseline collectors read their runs instead (#12887).</item>
/// <item><b>The collector's first run in the window</b> (#12846, a source with a schedule edge and a collector): counted when the
/// collector logged no run in the lookback before the window (a day, or two default intervals if longer) and the log shows the
/// server there at least one interval before the window. So a collector stopped longer than the lookback that restarts inside the
/// window counts too. A schedule override too slow for the lookback does not count, nor does a shorter log. A failed run is a run.</item>
/// </list>
///
/// <para>A server counts when it holds a row in [start, end] or a logged run there, so a stopped server's old rows cannot hide a
/// newer server's late start. The answer is the earliest start among counted servers, null when none counts or the start is at
/// or after the window end.</para>
///
/// <para>Probed per server through <c>collect.servers</c> because every panel table is indexed on <c>(server_id, time)</c> and
/// <c>server_name</c> has no index. So a renamed server's earlier rows count toward coverage.</para>
///
/// <para>Lives in Storage because the web runner and the viewer both use it (#1661 / #2530).</para>
/// </summary>
public static class DataWindowFloor
{
    /// <summary>
    /// One relation the probe reads, with the column its rows are stamped on. Built only by the factories, which check the name
    /// against the collector catalog or the rollup registry, so nothing else is spliced into the probe's SQL.
    /// </summary>
    public sealed class Source
    {
        private Source(
            string relation, string timeColumn, bool endExclusive, string? collectorName = null, int? retentionDefaultDays = null,
            DateTime? lowerBoundUtc = null, string? logCollectorName = null, bool pairsCollectionTime = false, int? retentionFloorDays = null,
            string? rowsRelation = null, int? baselineDefaultDays = null)
        {
            BaselineDefaultDays = baselineDefaultDays;
            RetentionFloorDays = retentionFloorDays;
            RowsRelation = rowsRelation;
            Relation = relation;
            TimeColumn = timeColumn;
            EndExclusive = endExclusive;
            CollectorName = collectorName;
            RetentionDefaultDays = retentionDefaultDays;
            LowerBoundUtc = lowerBoundUtc;
            LogCollectorName = logCollectorName;
            PairsCollectionTime = pairsCollectionTime;
        }

        /// <summary>
        /// The one collector whose runs a collection-log source counts (#5022), lower case as the log stores it; null otherwise and
        /// for the log read whole (<see cref="ForCollectionLog"/>). A server that logged other collectors' runs but never this one
        /// does not count. Only <see cref="ForCollectorRuns"/> and <see cref="ForSparseCollectorRuns"/> set it, from a catalog name, so it is spliced into SQL like
        /// <see cref="CollectorName"/>.
        /// </summary>
        public string? LogCollectorName { get; }

        /// <summary>The fewest days the purge keeps, whatever the schedule says: set for a sparse collector
        /// (<see cref="ForSparseCollectorRuns"/>) and for a dense one floored at the baseline window, null for every other source.</summary>
        public int? RetentionFloorDays { get; }

        /// <summary>The schedule's default retention days of a dense collector floored at the baseline window, whose purge cutoff
        /// bounds the fallback when the server holds no row at or before the window's end; null for every other source.</summary>
        public int? BaselineDefaultDays { get; }

        /// <summary>The sparse table whose rows the runs stand for (#12880): its oldest row in the window can move the start earlier,
        /// since whole chunks outlive the purge edge. Set only by <see cref="ForSparseCollectorRuns"/>.</summary>
        public string? RowsRelation { get; }

        /// <summary>
        /// True when the window read pairs the time column with a <c>collection_time</c> floor (#5022): the table is partitioned on
        /// <c>collection_time</c> but read on another column (memory pressure events' <c>sample_time</c>), so a bound on that column
        /// alone lets the planner skip no chunk. The floor is the window's start less <see cref="EventWindowFloor.SkewAllowance"/>
        /// (<see cref="EventWindowFloor.For"/>) and cannot drop a row the window holds.
        /// </summary>
        public bool PairsCollectionTime { get; }

        /// <summary>
        /// The instant (naive UTC) from which a panel reads this relation, for the successor half of a stitched rollup read. Null
        /// when the panel reads it whole. The window read and the oldest-row walk both start there, so a bucket below it that the
        /// panel did not read moves neither the answer nor coverage. Bound as a parameter (<see cref="FloorSql"/>). Only a rollup
        /// carries one (<see cref="TryForRollup"/>), and it has no schedule edge, so the bound always applies to the walk.
        /// </summary>
        public DateTime? LowerBoundUtc { get; }

        /// <summary>
        /// The collector that writes the table, whose runs collection_log records; null for a rollup, which no
        /// collector writes, and for the collection log itself (not for <see cref="ForSparseCollectorRuns"/>, which reads a table's edge).
        /// </summary>
        public string? CollectorName { get; }

        /// <summary>
        /// The collector's default retention days when the probe reads the retention edge from the schedule, or the collection
        /// log's fixed horizon. Null when the schedule gives no edge (a rollup, a raw relation the gated purge owns, a dense collector
        /// floored at the baseline window): the probe walks to the oldest row at or before the window's end instead.
        /// </summary>
        public int? RetentionDefaultDays { get; }

        /// <summary>True when coverage starts at the server's oldest row, so the probe walks to it.</summary>
        internal bool WalksToOldestRow => RetentionDefaultDays is null;

        /// <summary>The unqualified <c>collect.*</c> relation name.</summary>
        public string Relation { get; }

        /// <summary>The column the probe orders and bounds on.</summary>
        public string TimeColumn { get; }

        /// <summary>
        /// True for a rollup: a bucket is stamped at its START, so a bucket at the window's end lies after the
        /// window, the same end-exclusive rule the Custom Views compiler applies to a rollup read.
        /// </summary>
        public bool EndExclusive { get; }

        /// <summary>
        /// The two config snapshot tables the probe reads without an index. They hold one snapshot per server a day. A window
        /// read carries its bounds, and <see cref="OldestRowAsync"/> reads one server's oldest row of them without one (#13185).
        /// </summary>
        private static readonly HashSet<string> s_configSnapshotTables =
            new HashSet<string>(StringComparer.Ordinal) { "server_config", "database_config" };

        /// <summary>The baseline-floored collectors that write a row only while the thing exists (blocking, a standby), so their
        /// oldest row is not where coverage starts (#12887).</summary>
        private static readonly HashSet<string> s_sparseBaselineCollectors =
            new HashSet<string>(StringComparer.Ordinal) { "pg_blocking", "pg_replication_stats" };

        /// <summary>
        /// The raw collector table <paramref name="table"/>, or false when the catalog does not list it or its index does not lead
        /// with <c>(server_id, time)</c> (<see cref="PgSchemaGenerator.CreateIndex"/>). The config snapshot tables are
        /// exempt. index_object_stats orders by object before time, so a probe would read every row of the
        /// server. The collection log has its own factory (<see cref="ForCollectionLog"/>). A sparse baseline collector's table is
        /// answered by <see cref="ForSparseCollectorRuns"/>.
        /// </summary>
        public static bool TryForCollectorTable(string table, out Source source)
        {
            source = null!;
            var schema = CollectorCatalog.All.FirstOrDefault(c => string.Equals(c.TargetTable, table, StringComparison.Ordinal));
            if (schema is null
                || (PgSchemaGenerator.CreateIndex(schema)?.EndsWith($"(server_id, {schema.PrefixTimeColumnName});", StringComparison.Ordinal) != true
                    && !s_configSnapshotTables.Contains(schema.TargetTable)))
            {
                return false;
            }

            if (s_sparseBaselineCollectors.Contains(schema.Name))
            {
                source = ForSparseCollectorRuns(schema.Name, CollectorScheduleBounds.RetentionFloorDays(schema.Name));
                return true;
            }

            /* The schedule's horizon is the purge's only where the daily sweep applies it as written: the gated
               purge owns the raw relations under TimescaleDB, and the baseline-serving collectors are floored at
               the baseline window. */
            int? retentionDefaultDays =
                !TimescaleSupport.RawRelations.Contains(schema.TargetTable)
                && !DarlingRetentionHorizons.BaselineServingRawCollectors.Contains(schema.Name)
                && CollectorScheduleDefaults.All.TryGetValue(schema.Name, out var schedule)
                    ? schedule.RetentionDays
                    : null;
            var baselineDefaultDays = retentionDefaultDays is null && DarlingRetentionHorizons.BaselineServingRawCollectors.Contains(schema.Name)
                ? CollectorScheduleDefaults.All[schema.Name].RetentionDays
                : (int?)null;
            source = new Source(
                schema.TargetTable, schema.PrefixTimeColumnName, endExclusive: false, schema.Name, retentionDefaultDays,
                retentionFloorDays: baselineDefaultDays is null ? null : CollectorScheduleBounds.RetentionFloorDays(schema.Name),
                baselineDefaultDays: baselineDefaultDays);
            return true;
        }

        /// <summary><see cref="TryForCollectorTable"/>, throwing for a table it refuses.</summary>
        public static Source ForCollectorTable(string table) =>
            TryForCollectorTable(table, out var source)
                ? source
                : throw new ArgumentException($"'{table}' is not a collector table the data-start probe can read.", nameof(table));

        /// <summary>
        /// The collection log itself, which every collector writes a row to. <see cref="TryForCollectorTable"/> refuses it. Its edge
        /// is its fixed horizon (<see cref="DarlingRetentionHorizons.CollectionLogRetentionDays"/>), and a server counts by its own
        /// rows in the window. The read rides <c>idx_collection_log_time (server_id, collection_time)</c>: one index descent per server.
        /// </summary>
        public static Source ForCollectionLog() =>
            new("collection_log", "collection_time", endExclusive: false, retentionDefaultDays: DarlingRetentionHorizons.CollectionLogRetentionDays);

        /// <summary>
        /// The collection log narrowed to one collector's runs (#5022), since the unscoped log counts any collector's run. Same
        /// horizon and edge as <see cref="ForCollectionLog"/>, read through <c>idx_collection_log_watermark</c>.
        /// </summary>
        /// <param name="collectorName">A collector the catalog lists, in any case.</param>
        public static Source ForCollectorRuns(string collectorName)
        {
            var schema = CollectorCatalog.All.FirstOrDefault(c => string.Equals(c.Name, collectorName, StringComparison.OrdinalIgnoreCase))
                ?? throw new ArgumentException($"'{collectorName}' is not a collector the data-start probe can read the runs of.", nameof(collectorName));
            return new Source(
                "collection_log", "collection_time", endExclusive: false, retentionDefaultDays: DarlingRetentionHorizons.CollectionLogRetentionDays,
                logCollectorName: schema.Name.ToLowerInvariant());
        }

        /// <summary>
        /// A sparse table (a row only while the thing exists), read by its collector's runs with the TABLE's purge edge (#12880): a
        /// run older than the edge does not count, because its rows are gone, and the edge can lie before or after the log's horizon.
        /// </summary>
        /// <param name="collectorName">A collector the catalog lists, in any case.</param>
        /// <param name="retentionFloorDays">The fewest days the purge keeps this table.</param>
        public static Source ForSparseCollectorRuns(string collectorName, int retentionFloorDays)
        {
            var name = ForCollectorRuns(collectorName).LogCollectorName!;
            var schema = CollectorCatalog.All.First(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase));
            return new Source(
                "collection_log", "collection_time", endExclusive: false, schema.Name, CollectorScheduleDefaults.All[schema.Name].RetentionDays,
                logCollectorName: name, retentionFloorDays: retentionFloorDays, rowsRelation: schema.TargetTable);
        }

        /// <summary>
        /// The memory pressure events table, probed on <c>sample_time</c> (#4966), so <see cref="TryForCollectorTable"/> must keep
        /// refusing it: its index is <c>(server_id, sample_time)</c>.
        /// <para>Its edge is the purge cutoff, never its oldest row, because the table is sparse. An event can predate the first
        /// collection (ring buffer history). A server counts by an event or a logged run.</para>
        /// <para>The <c>collection_time</c> floor (<see cref="PairsCollectionTime"/>, #5022, <see cref="EventWindowFloor"/>) cannot drop
        /// an answer and lets TimescaleDB skip chunks.</para>
        /// </summary>
        public static Source ForMemoryPressureEvents()
        {
            var schema = CollectorCatalog.All.Single(c => string.Equals(c.TargetTable, "memory_pressure_events", StringComparison.Ordinal));
            return new Source(
                schema.TargetTable, "sample_time", endExclusive: false, schema.Name, CollectorScheduleDefaults.All[schema.Name].RetentionDays,
                pairsCollectionTime: true);
        }

        /// <summary>
        /// The continuous aggregate <paramref name="view"/>, or false when <see cref="RollupAvailability"/> does not know the name.
        /// Every rollup a panel reads keeps a <c>(server_id, bucket)</c> index. <paramref name="lowerBoundUtc"/> is set for a rollup
        /// read only from that instant up (<see cref="LowerBoundUtc"/>), null for one read whole.
        /// </summary>
        public static bool TryForRollup(string view, out Source source, DateTime? lowerBoundUtc = null)
        {
            source = null!;
            if (string.IsNullOrEmpty(view) || !RollupAvailability.All.Has(view))
            {
                return false;
            }

            source = new Source(view, "bucket", endExclusive: true, lowerBoundUtc: lowerBoundUtc);
            return true;
        }
    }

    /// <summary>Which servers the probe asks about.</summary>
    public enum Scope
    {
        /// <summary>Every registered server: a fleet-wide panel.</summary>
        Fleet,

        /// <summary>The servers named in <c>$4</c> (<c>text[]</c>): a panel scoped by name.</summary>
        ServerNames,

        /// <summary>The one server in <c>$4</c> (<c>int</c>): the desktop viewer's server tab.</summary>
        ServerId,
    }

    /// <summary>
    /// The probe over <paramref name="sources"/>: $1 window end, $2 start, $3 probe clock (naive UTC), $4 the scope's servers when
    /// given. The earliest answer across sources wins. A source with <see cref="Source.RetentionDefaultDays"/> takes the later of
    /// the purge cutoff, first collection and (with a collector) <see cref="FirstRunSql"/>; otherwise the server's oldest row.
    /// <para>Each <see cref="Source.LowerBoundUtc"/> adds a naive UTC parameter after the scope's ($4 fleet, $5 otherwise).</para>
    /// <para><paramref name="perServer"/> (#7010) returns (server name, coverage start) rows, so a fleet panel reads once.</para>
    /// <para><paramref name="goodRunsOnly"/> (#13185) leaves failed runs out: they neither count a server nor start its coverage.</para>
    /// <para><paramref name="firstLook"/> (#14090) ends each walk to the oldest row at a naive UTC parameter of its own, after the lower
    /// bounds, and adds a last column: whether the answer is the one the open walk gives.</para>
    /// </summary>
    public static string FloorSql(IReadOnlyList<Source> sources, Scope scope, bool perServer = false, bool goodRunsOnly = false, bool firstLook = false)
    {
        ArgumentNullException.ThrowIfNull(sources);
        if (sources.Count == 0)
        {
            throw new ArgumentException("the data-start probe needs at least one source.", nameof(sources));
        }

        var scopeClause = scope switch
        {
            Scope.Fleet => null,
            Scope.ServerNames => "s.server_name = ANY($4)",
            Scope.ServerId => "s.server_id = $4",
            _ => throw new ArgumentOutOfRangeException(nameof(scope), scope, "unknown data-start scope"),
        };

        var schema = PgSchemaGenerator.CollectSchema;
        var goodRun = GoodRunClause(goodRunsOnly);
        var sql = new StringBuilder();
        /* u.q is a time no unread start lies before: an answer at or before every one of them is the earliest. */
        sql.Append(perServer ? "SELECT u.n, MIN(u.t)" : "SELECT MIN(u.t)")
            .Append(firstLook ? ", COALESCE(MIN(u.t) <= MIN(u.q), MIN(u.q) IS NULL)" : string.Empty)
            .Append("\nFROM\n(\n");
        var nextBoundParameter = scope == Scope.Fleet ? 4 : 5;
        var nextLookParameter = nextBoundParameter + sources.Count(s => s.LowerBoundUtc is not null);
        for (var i = 0; i < sources.Count; i++)
        {
            var source = sources[i];
            if (i > 0)
            {
                sql.Append("    UNION ALL\n");
            }

            /* The collector name and the default days come from the collector catalog and its schedule table,
               never from a caller, so splicing them is safe (Source's factories are the only constructors). */
            var collector = source.CollectorName?.ToLowerInvariant();
            var time = source.TimeColumn;
            var endBound = source.EndExclusive ? " < $1" : " <= $1";

            /* A relation the panel reads only from an instant up starts there, in the window read and in the walk, so
               a row it holds below that instant (one the panel did not read) moves neither. The instant is a bind
               parameter, numbered after the scope's; the caller adds the values in the same order. */
            var lowerBound = source.LowerBoundUtc is null
                ? null
                : "$" + (nextBoundParameter++).ToString(System.Globalization.CultureInfo.InvariantCulture);

            /* The table's collector runs in the window; null for a rollup and for a source that reads the log itself. */
            var runsInWindow = collector is null || source.LogCollectorName is not null
                ? null
                : $"FROM {schema}.collection_log AS c WHERE c.server_id = s.server_id AND c.collector_name = '{collector}' AND c.collection_time > $2 AND c.collection_time <= $1{goodRun}";

            string coverage;
            string? sparseEdge = null;
            string? look = null;
            string? lookWalk = null;
            if (source.RetentionDefaultDays is int days)
            {
                /* The table's edge is the purge cutoff: the schedule's horizon is the purge's, as written (the
                   collection log's is its own fixed constant, with no schedule row to ask). The later of it and the
                   server's first collection is where coverage starts; a row older than it moves the answer earlier. */
                var horizon = HorizonSql(source, days);
                if (source.RetentionFloorDays is not null)
                {
                    sparseEdge = $"$3 - make_interval(days => {horizon})";
                }

                /* #12846: a runs source's window read (w) is already the collector's first run; a table source reads it once (r). */
                var runs = source.LogCollectorName ?? collector;
                var firstRun = runs is null ? string.Empty : ", " + FirstRunSql(runs, source.LogCollectorName is null ? "r.t" : "w.t", goodRun);
                coverage = $"GREATEST($3 - make_interval(days => {horizon}), s.created_date{firstRun})";
            }
            else
            {
                /* No schedule edge (a rollup, a raw relation the gated purge owns, a dense baseline-floored collector): the
                   edge is the oldest row the server holds at or before the window's end, the rule before this probe
                   read coverage. Right for these dense tables, where a running server writes a row every collection
                   (every hour, for a rollup), so the oldest row IS where the table's coverage starts and a quiet
                   start is not in play; and these panels would otherwise lose the notice they had (the tier notice
                   covers a rollup route on a TimescaleDB store, not these collectors, and not a store without
                   TimescaleDB). Unbounded below, so the walk starts at the table's oldest chunk. It sits in the select
                   list, so it runs only for a server that survives the WHERE below (one that counts). With no row at
                   all, coverage falls back to the server's first collection, and for a baseline-floored collector to
                   the later of that and the purge cutoff: its rows before the cutoff are gone, though the runs stay logged.
                   #12963: a raw relation has no cutoff to compute, so the log decides. A run in the window that stored rows,
                   with none left, means they were purged: the start is then the window's end, which answers "nothing held". */
                var walkLowerBound = lowerBound is null ? string.Empty : $" AND h.{time} >= {lowerBound}";
                var fallback = source.BaselineDefaultDays is int baselineDays
                    ? $"GREATEST($3 - make_interval(days => {HorizonSql(source, baselineDays)}), s.created_date)"
                    : runsInWindow is null
                        ? "s.created_date"
                        : $"CASE WHEN EXISTS (SELECT 1 {runsInWindow} AND c.rows_collected > 0) THEN $1 ELSE s.created_date END";
                if (firstLook)
                {
                    look = "$" + (nextLookParameter++).ToString(System.Globalization.CultureInfo.InvariantCulture);
                    walkLowerBound += $" AND h.{time} <= {look}";
                }

                var walk = $"SELECT h.{time} FROM {schema}.{source.Relation} AS h WHERE h.server_id = s.server_id AND h.{time}{endBound}{walkLowerBound} ORDER BY h.{time} LIMIT 1";
                lookWalk = firstLook ? walk : null;
                coverage = $"COALESCE({(firstLook ? "e.t" : $"({walk})")}, {fallback})";
            }

            var oldestRow = source.RowsRelation is null ? string.Empty : ", o.t";
            var start = $"LEAST({coverage}, w.t{oldestRow})";
            sql.Append(perServer ? "    SELECT s.server_name AS n, " : "    SELECT ");
            if (look is not null)
            {
                /* No row up to the look's end leaves the start unread: after that end, or no earlier than the first collection when no row is left. */
                var unread = $"e.t IS NULL AND {look} < $1";
                sql.Append($"CASE WHEN {unread} THEN NULL ELSE {start} END AS t, CASE WHEN {unread} THEN CASE WHEN w.t IS NULL THEN LEAST({look}, s.created_date) ELSE {look} END END AS q\n");
            }
            else
            {
                sql.Append(start).Append(firstLook ? " AS t, NULL::timestamp AS q\n" : " AS t\n");
            }

            sql.Append("    FROM ").Append(schema).Append(".servers AS s\n");
            sql.Append("    LEFT JOIN LATERAL\n");
            sql.Append("    (\n");
            sql.Append("        SELECT f.").Append(time).Append(" AS t\n");
            sql.Append("        FROM ").Append(schema).Append('.').Append(source.Relation).Append(" AS f\n");
            sql.Append("        WHERE f.server_id = s.server_id\n");
            if (source.LogCollectorName is { } logCollector)
            {
                /* #5022: one collector's runs, not every collector's. The name comes from the collector catalog (ForCollectorRuns checks
                   it), never from a caller, so splicing it is safe. */
                sql.Append("        AND   f.collector_name = '").Append(logCollector).Append('\'').Append(goodRun).Append('\n');
            }

            sql.Append("        AND   f.").Append(time).Append(source.EndExclusive ? " >= $2\n" : " > $2\n");
            if (sparseEdge is not null)
            {
                /* #12880: a run from before the table's purge edge says nothing about the rows. */
                sql.Append("        AND   f.").Append(time).Append(" >= ").Append(sparseEdge).Append('\n');
            }

            if (source.PairsCollectionTime)
            {
                /* #5022: the table is partitioned on collection_time, so the time column's bound alone skips no chunk. The floor is
                   EventWindowFloor.For($2) in SQL: a row is collected at or after its own stamp, bar the skew the allowance covers. */
                sql.Append("        AND   f.collection_time >= $2 - make_interval(secs => ")
                    .Append(((long)EventWindowFloor.SkewAllowance.TotalSeconds).ToString(System.Globalization.CultureInfo.InvariantCulture))
                    .Append(")\n");
            }

            if (lowerBound is not null)
            {
                sql.Append("        AND   f.").Append(time).Append(" >= ").Append(lowerBound).Append('\n');
            }

            sql.Append("        AND   f.").Append(time).Append(endBound).Append('\n');
            sql.Append("        ORDER BY f.").Append(time).Append('\n');
            sql.Append("        LIMIT 1\n");
            sql.Append("    ) AS w ON TRUE\n");
            if (lookWalk is not null)
            {
                sql.Append("    LEFT JOIN LATERAL (").Append(lookWalk).Append(") AS e (t) ON TRUE\n");
            }

            if (source.RowsRelation is { } rows)
            {
                /* #12880: not bounded by the purge edge, so a row still there is never older than the start. One index descent per chunk. */
                sql.Append("    LEFT JOIN LATERAL\n");
                sql.Append("    (\n");
                sql.Append("        SELECT h.collection_time AS t FROM ").Append(schema).Append('.').Append(rows)
                    .Append(" AS h WHERE h.server_id = s.server_id AND h.collection_time > $2 AND h.collection_time <= $1 ORDER BY h.collection_time LIMIT 1\n");
                sql.Append("    ) AS o ON TRUE\n");
            }

            /* #12846: a schedule-edge table's collector run in the window both counts the server and may start its coverage. */
            var runsJoined = runsInWindow is not null && source.RetentionDefaultDays is not null;
            if (runsJoined)
            {
                sql.Append("    LEFT JOIN LATERAL\n");
                sql.Append("    (\n");
                sql.Append("        SELECT c.collection_time AS t ").Append(runsInWindow).Append(" ORDER BY c.collection_time LIMIT 1\n");
                sql.Append("    ) AS r ON TRUE\n");
            }

            sql.Append("    WHERE (w.t IS NOT NULL");
            if (source.RowsRelation is not null)
            {
                sql.Append(" OR o.t IS NOT NULL");
            }

            if (runsInWindow is not null)
            {
                sql.Append("\n           OR ").Append(runsJoined ? "r.t IS NOT NULL" : "EXISTS (SELECT 1 " + runsInWindow + ")");
            }

            sql.Append(")\n");
            if (scopeClause is not null)
            {
                sql.Append("    AND   ").Append(scopeClause).Append('\n');
            }
        }

        sql.Append(") AS u");
        if (perServer)
        {
            sql.Append("\nGROUP BY u.n");
        }

        return sql.ToString();
    }

    /* The purge horizon in days, as SQL: the schedule's override or the default, never below the source's floor. */
    private static string HorizonSql(Source source, int days)
    {
        var collector = source.CollectorName?.ToLowerInvariant();
        var horizon = collector is null
            ? days.ToString(System.Globalization.CultureInfo.InvariantCulture)
            : $"COALESCE((SELECT LEAST(o.retention_days, {CollectorScheduleDefaults.MaxRetentionDays}) FROM config.config_collector_schedules AS o WHERE o.server_id IS NULL AND lower(o.collector_name) = '{collector}' AND o.retention_days >= 1 LIMIT 1), {days.ToString(System.Globalization.CultureInfo.InvariantCulture)})";
        return source.RetentionFloorDays is int floor
            ? $"GREATEST({horizon}, {floor.ToString(System.Globalization.CultureInfo.InvariantCulture)})"
            : horizon;
    }

    private static string GoodRunClause(bool goodRunsOnly) => goodRunsOnly ? $" AND {CollectorWatchRules.GoodRunPredicateSql}" : string.Empty;

    /* A collector's interval in minutes, as SQL: the server's override, the fleet's, or the default. An on-load collector (0) counts as a day. */
    private static string IntervalSql(string collector, int minutes, string serverId) =>
        $"COALESCE(NULLIF(COALESCE((SELECT LEAST(o.frequency_minutes, {CollectorScheduleDefaults.MaxFrequencyMinutes}) FROM config.config_collector_schedules AS o WHERE (o.server_id = {serverId} OR o.server_id IS NULL) AND lower(o.collector_name) = '{collector}' AND o.frequency_minutes >= 0 ORDER BY o.server_id NULLS LAST LIMIT 1), {minutes.ToString(System.Globalization.CultureInfo.InvariantCulture)}), 0), 1440)";

    /// <summary>
    /// #13455: one server's first row in [start, end] when it comes later than two collection intervals and <paramref name="minimumGap"/>
    /// after the start, else null. For a table that gets a row on every run. One index descent.
    /// </summary>
    public static async Task<DateTime?> FirstSampleAfterGapAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime startUtc, DateTime endUtc, TimeSpan minimumGap, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(source);

        var collector = source.CollectorName?.ToLowerInvariant() ?? throw new ArgumentException("the source names no collector.", nameof(source));
        var minutes = CollectorScheduleDefaults.All.TryGetValue(collector, out var entry) ? entry.FrequencyMinutes : 0;
        await using var command = postgres.CreateCommand(
            $"SELECT f.t FROM (SELECT r.{source.TimeColumn} AS t FROM {PgSchemaGenerator.CollectSchema}.{source.Relation} AS r"
            + $" WHERE r.server_id = $1 AND r.{source.TimeColumn} >= $2 AND r.{source.TimeColumn} <= $3 ORDER BY r.{source.TimeColumn} LIMIT 1) AS f"
            + $" WHERE f.t > $2 + GREATEST(make_interval(mins => 2 * {IntervalSql(collector, minutes, "$1")}), $4)");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(minimumGap);
        return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    /// <summary>
    /// #13455: one server's first good run in [start, end], or null when it comes within two collection intervals or <paramref name="minimumGap"/> of the
    /// start, or no more than <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> after the run before it. For a table of stored differences: after
    /// a longer gap the difference is stored as 0. A row stored in that gap says that only the log is short, so there is none to report.
    /// </summary>
    public static async Task<DateTime?> FirstRunAfterGapAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime startUtc, DateTime endUtc, TimeSpan minimumGap, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(source);

        var schema = PgSchemaGenerator.CollectSchema;
        var collector = source.CollectorName?.ToLowerInvariant() ?? throw new ArgumentException("the source names no collector.", nameof(source));
        var minutes = CollectorScheduleDefaults.All.TryGetValue(collector, out var entry) ? entry.FrequencyMinutes : 0;
        var runs = $"FROM {schema}.collection_log WHERE server_id = $1 AND collector_name = '{collector}'{GoodRunClause(true)}";
        /* The bounds that name only parameters let the planner leave out the other chunks. */
        await using var command = postgres.CreateCommand(
            $"SELECT f.t FROM (SELECT collection_time AS t {runs} AND collection_time >= $2 AND collection_time <= $3 ORDER BY collection_time LIMIT 1) AS f"
            + $" CROSS JOIN (SELECT GREATEST(make_interval(mins => 2 * {IntervalSql(collector, minutes, "$1")}), $4) AS late) AS m"
            + " WHERE f.t > $2 + m.late"
            + $" AND NOT EXISTS (SELECT 1 {runs} AND collection_time >= $2 - $5 AND collection_time < $2 AND collection_time >= f.t - $5)"
            + $" AND NOT EXISTS (SELECT 1 FROM {schema}.{source.Relation} AS r WHERE r.server_id = $1 AND r.{source.TimeColumn} >= $2 - $5 AND r.{source.TimeColumn} <= $3"
            + $" AND r.{source.TimeColumn} >= LEAST($2, f.t - $5) AND r.{source.TimeColumn} < f.t - m.late)");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(minimumGap);
        command.Parameters.AddWithValue(TimeSpan.FromSeconds(CollectorDeltaCalculator.DefaultMaxGapSeconds));
        return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    /// <summary>#13625: whether one server's collector has a good run in [start, end].</summary>
    public static async Task<bool> HoldsGoodRunAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(source);

        await using var command = postgres.CreateCommand(
            $"SELECT EXISTS (SELECT 1 FROM {PgSchemaGenerator.CollectSchema}.collection_log WHERE server_id = $1 AND collector_name = $4{GoodRunClause(true)}"
            + " AND collection_time >= $2 AND collection_time <= $3)");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(source.CollectorName?.ToLowerInvariant() ?? throw new ArgumentException("the source names no collector.", nameof(source)));
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// #13575: one server's last row (or, with <paramref name="runs"/>, last good run) in [start, end] when it comes more than two collection intervals
    /// and <paramref name="minimumGap"/> before the end, else null. Null too when the window holds none. One index descent.
    /// </summary>
    public static async Task<DateTime?> LastSampleBeforeGapAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime startUtc, DateTime endUtc, TimeSpan minimumGap, bool runs, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(source);

        var schema = PgSchemaGenerator.CollectSchema;
        var collector = source.CollectorName?.ToLowerInvariant() ?? throw new ArgumentException("the source names no collector.", nameof(source));
        var minutes = CollectorScheduleDefaults.All.TryGetValue(collector, out var entry) ? entry.FrequencyMinutes : 0;
        var time = runs ? "collection_time" : source.TimeColumn;
        var from = runs ? $"{schema}.collection_log" : $"{schema}.{source.Relation}";
        var only = runs ? $" AND r.collector_name = '{collector}'{GoodRunClause(true)}" : string.Empty;
        await using var command = postgres.CreateCommand(
            $"SELECT f.t FROM (SELECT r.{time} AS t FROM {from} AS r"
            + $" WHERE r.server_id = $1{only} AND r.{time} >= $2 AND r.{time} <= $3 ORDER BY r.{time} DESC LIMIT 1) AS f"
            + $" WHERE f.t < $3 - GREATEST(make_interval(mins => 2 * {IntervalSql(collector, minutes, "$1")}), $4)");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(minimumGap);
        return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    /* #12846: firstRun (the collector's first run in the window), or NULL (which GREATEST ignores). Both log reads are bounded by
       constants around $2, so the planner prunes every other chunk. The names and intervals come from the catalog, never a caller. */
    private static string FirstRunSql(string collector, string firstRun, string goodRun)
    {
        var schema = PgSchemaGenerator.CollectSchema;
        var minutes = CollectorScheduleDefaults.All.TryGetValue(collector, out var entry) ? entry.FrequencyMinutes : 0;
        /* An on-load collector (0), by default or by override, runs about once a day. */
        var period = minutes == 0 ? 1440 : minutes;
        var lookback = Math.Max(2 * period, 1440).ToString(System.Globalization.CultureInfo.InvariantCulture);
        var interval = IntervalSql(collector, minutes, "s.server_id");
        var from = $"$2 - make_interval(mins => {lookback})";
        return $"CASE WHEN NOT EXISTS (SELECT 1 FROM {schema}.collection_log AS g WHERE g.server_id = s.server_id AND g.collector_name = '{collector}' AND g.collection_time >= {from} AND g.collection_time <= $2{goodRun})"
            + $" AND EXISTS (SELECT 1 FROM {schema}.collection_log AS p WHERE p.server_id = s.server_id AND p.collection_time >= {from} AND p.collection_time <= $2 - make_interval(mins => {period.ToString(System.Globalization.CultureInfo.InvariantCulture)}))"
            + $" AND 2 * {interval} <= {lookback} THEN {firstRun} END";
    }

    /// <summary>
    /// The earliest coverage start among servers in <paramref name="serverNames"/> (all when null or empty) that hold a row or
    /// logged a run in the window. Null when no server counts, or when that start is at or after <paramref name="endUtc"/>:
    /// <c>collection_log</c> outlives shorter tables, so the edge can fall after the window.
    /// </summary>
    public static Task<DateTime?> GetAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, IReadOnlyList<string>? serverNames, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        GetAsync(postgres, sources, serverNames, startUtc, endUtc, commandTimeoutSeconds, goodRunsOnly: false, cancellationToken);

    /// <summary>The same read, with failed runs left out when <paramref name="goodRunsOnly"/> is set (#13185).</summary>
    public static async Task<DateTime?> GetAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, IReadOnlyList<string>? serverNames, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, bool goodRunsOnly, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var scoped = serverNames is { Count: > 0 };
        var rows = await ReadStartsAsync(
            postgres, sources, scoped ? Scope.ServerNames : Scope.Fleet, scoped ? serverNames!.ToArray() : null, startUtc, endUtc,
            commandTimeoutSeconds, perServer: false, goodRunsOnly, cancellationToken);
        return CoverageWithin(rows[0].Start, endUtc);
    }

    /// <summary>
    /// Where coverage starts for each registered server that counts (#7010): the answers of <see cref="GetAsync"/>'s query, one per
    /// server name (<see cref="FloorSql"/> with <c>perServer</c>), with the same null rule for a start at or after
    /// <paramref name="endUtc"/>. A server with no row and no logged run in the window is absent. One read of the sources.
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, DateTime?>> GetPerServerAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var floors = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
        foreach (var (name, start) in await ReadStartsAsync(
            postgres, sources, Scope.Fleet, null, startUtc, endUtc, commandTimeoutSeconds, perServer: true, goodRunsOnly: false, cancellationToken))
        {
            floors[name!] = CoverageWithin(start, endUtc);
        }

        return floors;
    }

    /// <summary>
    /// Where coverage of <paramref name="source"/> starts for one server: the desktop viewer's server-tab form of
    /// <see cref="GetAsync"/>, with the same answers, null included for a window wholly before the coverage.
    /// </summary>
    public static Task<DateTime?> GetForServerAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(source);
        return GetForServerAsync(postgres, [source], serverId, startUtc, endUtc, commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>#13201: the earliest start over <paramref name="sources"/>, for a read that takes one window from more than one relation.</summary>
    public static Task<DateTime?> GetForServerAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        GetForServerAsync(postgres, sources, serverId, startUtc, endUtc, commandTimeoutSeconds, goodRunsOnly: false, cancellationToken);

    /// <summary>The same read, with failed runs left out when <paramref name="goodRunsOnly"/> is set (#14556).</summary>
    public static async Task<DateTime?> GetForServerAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, bool goodRunsOnly, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(sources);

        /* #4966: a window no longer than the truncation slack can never get a coverage note. The answer is at or before the window's
           end, and RawWindowFloor.IsTruncated needs it MORE than the slack after the window's start, so the tab's banner could not
           show it. The probe would read the store for nothing: it starts no query. */
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return null;
        }

        return await ReadForServerAsync(postgres, sources, serverId, startUtc, endUtc, commandTimeoutSeconds, goodRunsOnly, cancellationToken);
    }

    /// <summary>
    /// <see cref="GetForServerAsync"/> for a window of any length, the short ones included: a caller with an empty grid asks
    /// whether the store holds the window at all.
    /// </summary>
    public static Task<DateTime?> ReadForServerAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default) =>
        ReadForServerAsync(postgres, [source], serverId, startUtc, endUtc, commandTimeoutSeconds, cancellationToken);

    /// <summary>The same over more than one relation: the earliest start (#13253).</summary>
    public static Task<DateTime?> ReadForServerAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        ReadForServerAsync(postgres, sources, serverId, startUtc, endUtc, commandTimeoutSeconds, goodRunsOnly: false, cancellationToken);

    private static async Task<DateTime?> ReadForServerAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, bool goodRunsOnly, CancellationToken cancellationToken)
    {
        var rows = await ReadStartsAsync(
            postgres, sources, Scope.ServerId, serverId, startUtc, endUtc, commandTimeoutSeconds, perServer: false, goodRunsOnly, cancellationToken);
        return CoverageWithin(rows[0].Start, endUtc);
    }

    /// <summary>
    /// #14090: runs <see cref="FloorSql"/>. An open walk to the oldest row makes the planner take every chunk, so a source that walks is
    /// first read up to a bound just past its oldest chunk. The open walk runs only when that look does not prove the answer.
    /// </summary>
    private static async Task<List<(string? Name, object? Start)>> ReadStartsAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, Scope scope, object? servers, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, bool perServer, bool goodRunsOnly, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        int SecondsLeft() => commandTimeoutSeconds <= 0 ? commandTimeoutSeconds : Math.Max(1, commandTimeoutSeconds - (int)clock.Elapsed.TotalSeconds);

        if (await LookEndsAsync(postgres, sources, scope, servers, startUtc, endUtc, perServer, SecondsLeft, cancellationToken) is { } lookEnds)
        {
            var (rows, proven) = await RunAsync(lookEnds);
            if (proven)
            {
                return rows;
            }
        }

        return (await RunAsync(null)).Rows;

        async Task<(List<(string? Name, object? Start)> Rows, bool Proven)> RunAsync(List<DateTime>? ends)
        {
            await using var command = postgres.CreateCommand(FloorSql(sources, scope, perServer, goodRunsOnly, firstLook: ends is not null));
            command.CommandTimeout = SecondsLeft();
            AddWindow(command, startUtc, endUtc);
            if (servers is not null)
            {
                command.Parameters.AddWithValue(servers);
            }

            AddLowerBounds(command, sources);
            foreach (var end in ends ?? [])
            {
                command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            }

            var rows = new List<(string? Name, object? Start)>();
            var proven = true;
            var at = perServer ? 1 : 0;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add((perServer ? reader.GetString(0) : null, reader.IsDBNull(at) ? null : reader.GetValue(at)));
                proven &= ends is null || reader.GetBoolean(at + 1);
            }

            return (rows, proven);
        }
    }

    /* The stores seen with TimescaleDB, so the catalog is asked for once per data source. */
    private static readonly ConditionalWeakTable<NpgsqlDataSource, object> s_chunkedStores = new();

    /// <summary>
    /// Where the first look at each walking source ends, in source order: past its oldest chunk, and a day past the servers' first
    /// collection and the source's own lower bound. Null when no look would leave out a chunk before the window.
    /// </summary>
    private static async Task<List<DateTime>?> LookEndsAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, Scope scope, object? servers, DateTime startUtc, DateTime endUtc,
        bool perServer, Func<int> secondsLeft, CancellationToken cancellationToken)
    {
        var walks = sources.Where(s => s.WalksToOldestRow).ToArray();
        if (walks.Length == 0)
        {
            return null;
        }

        if (!s_chunkedStores.TryGetValue(postgres, out _))
        {
            await using var ask = postgres.CreateCommand("SELECT to_regclass('_timescaledb_catalog.dimension_slice') IS NOT NULL");
            ask.CommandTimeout = secondsLeft();
            if (await ask.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return null;
            }

            s_chunkedStores.AddOrUpdate(postgres, postgres.GetType());
        }

        await using var command = postgres.CreateCommand(LookEndSql(scope, perServer));
        command.CommandTimeout = secondsLeft();
        command.Parameters.AddWithValue(walks.Select(s => s.Relation).ToArray());
        if (servers is not null)
        {
            command.Parameters.AddWithValue(servers);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
        {
            return null;
        }

        var added = reader.GetDateTime(0).AddDays(1);
        var chunkEnds = reader.GetFieldValue<DateTime?[]>(1);
        var ends = new List<DateTime>(walks.Length);
        var bounded = false;
        for (var i = 0; i < walks.Length; i++)
        {
            var end = endUtc;
            if (chunkEnds[i] is { } chunkEnd)
            {
                var look = chunkEnd.AddMicroseconds(-1);
                look = added > look ? added : look;
                look = walks[i].LowerBoundUtc is { } lower && lower.AddDays(1) > look ? lower.AddDays(1) : look;
                if (look < startUtc)
                {
                    end = look;
                    bounded = true;
                }
            }

            ends.Add(end);
        }

        return bounded ? ends : null;
    }

    /// <summary>
    /// #14090: $1 the walking relations, $2 the scope's servers when given. The first collection (the last server's when each server gets
    /// an answer) and the end of each relation's oldest chunk, null for one with no chunk. A rollup's chunks belong to its materialization.
    /// </summary>
    internal static string LookEndSql(Scope scope, bool perServer) =>
        $@"SELECT {(perServer ? "MAX" : "MIN")}(s.created_date), ARRAY
(
    SELECT
    (
        SELECT 'epoch'::timestamp + ds.range_end * interval '1 microsecond'
        FROM _timescaledb_catalog.dimension AS d
        JOIN _timescaledb_catalog.dimension_slice AS ds ON ds.dimension_id = d.id
        WHERE d.interval_length IS NOT NULL
        AND   d.hypertable_id = COALESCE
        (
            (SELECT a.mat_hypertable_id FROM _timescaledb_catalog.continuous_agg AS a WHERE a.user_view_schema = '{PgSchemaGenerator.CollectSchema}' AND a.user_view_name = r.name),
            (SELECT t.id FROM _timescaledb_catalog.hypertable AS t WHERE t.schema_name = '{PgSchemaGenerator.CollectSchema}' AND t.table_name = r.name)
        )
        ORDER BY ds.range_end
        LIMIT 1
    )
    FROM unnest($1::text[]) WITH ORDINALITY AS r (name, n)
    ORDER BY r.n
)
FROM {PgSchemaGenerator.CollectSchema}.servers AS s"
        + scope switch
        {
            Scope.ServerNames => "\nWHERE s.server_name = ANY($2)",
            Scope.ServerId => "\nWHERE s.server_id = $2",
            _ => string.Empty,
        };

    /// <summary>#13303: one part of a panel whose collector asks a provider that keeps a history, so its first run that read the part reaches back.</summary>
    /// <param name="Panel">The name the answer is filed under, one look for each.</param>
    /// <param name="Table">The table the collector fills, for its purge edge.</param>
    /// <param name="LookBack">How far before itself that run read.</param>
    /// <param name="WholeRun">False when a run that stored rows counts whatever its status: AWS can refuse the maintenance list after it gave the
    /// instances. True when such a run, or one with a note that it did not look, does not count.</param>
    public sealed record FirstLook(string Panel, string Table, TimeSpan LookBack, bool WholeRun = false);

    /// <summary>
    /// #13303: where the data of each panel in <paramref name="looks"/> starts for one server: the first run that read it less its look back, or
    /// <paramref name="startUtc"/> when an earlier run read it. A panel that no run has read for this window is absent. One read of the run log.
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, DateTime>> FirstLookStartsAsync(
        NpgsqlDataSource postgres, IReadOnlyList<FirstLook> looks, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(looks);

        var now = DateTime.UtcNow;

        /* The log loses its oldest runs, so near its end the first run in it need not be the first one there was. */
        var logTellsFirst = startUtc > now.AddDays(1 - DarlingRetentionHorizons.CollectionLogRetentionDays);

        /* The names come from the collector catalog, never from a caller. */
        var parts = looks.Select((look, i) =>
        {
            var source = Source.ForCollectorTable(look.Table);
            var log = $"FROM {PgSchemaGenerator.CollectSchema}.collection_log WHERE server_id = $1 AND collector_name = '{source.CollectorName!.ToLowerInvariant()}'";
            var runs = log + (look.WholeRun
                ? $"{GoodRunClause(true)} AND COALESCE(error_message, '') NOT LIKE '%{CollectorHealthClassifier.DidNotLookNoteWords}%'"
                : $" AND ({CollectorWatchRules.GoodRunPredicateSql} OR COALESCE(rows_collected, 0) > 0)");
            /* A run before the first one that read says that the log still holds the beginning. */
            var fromAdded = logTellsFirst ? "FALSE" : $"NOT EXISTS (SELECT 1 {log} AND collection_time < f.first_read)";
            var edge = source.RetentionDefaultDays is int days ? $"$3 - make_interval(days => {HorizonSql(source, days)})" : "NULL::timestamp";
            return $"SELECT {i.ToString(System.Globalization.CultureInfo.InvariantCulture)}, s.created_date, {edge}, EXISTS (SELECT 1 {runs} AND collection_time <= $2), f.first_read, {fromAdded}"
                + $" FROM {PgSchemaGenerator.CollectSchema}.servers AS s"
                + $" CROSS JOIN LATERAL (SELECT (SELECT collection_time {runs} AND collection_time > $2 ORDER BY collection_time LIMIT 1) AS first_read) AS f"
                + " WHERE s.server_id = $1";
        });
        await using var command = postgres.CreateCommand(string.Join("\nUNION ALL\n", parts));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(now, DateTimeKind.Unspecified));

        var starts = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var look = looks[reader.GetInt32(0)];
            if (reader.IsDBNull(4))
            {
                continue;
            }

            var reached = reader.GetDateTime(4) - look.LookBack;
            if (reached >= endUtc)
            {
                continue;
            }

            var start = reader.GetBoolean(3) ? startUtc : reached;
            if (reader.GetBoolean(5) && !reader.IsDBNull(1) && reader.GetDateTime(1) < start)
            {
                start = reader.GetDateTime(1);
            }

            if (!reader.IsDBNull(2) && reader.GetDateTime(2) > start)
            {
                start = reader.GetDateTime(2);
            }

            if (start < endUtc)
            {
                starts[look.Panel] = DateTime.SpecifyKind(start, DateTimeKind.Utc);
            }
        }

        return starts;
    }

    /// <summary>
    /// The time of one server's oldest stored row in <paramref name="source"/>'s table, or null when it holds none (#13185). Logged runs do
    /// not count.
    /// </summary>
    public static async Task<DateTime?> OldestRowAsync(
        NpgsqlDataSource postgres, Source source, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(source);

        /* The names come from the collector catalog, never from a caller (Source's factories are the only constructors). */
        var (table, time) = source.RowsRelation is { } rows ? (rows, "collection_time") : (source.Relation, source.TimeColumn);
        await using var command = postgres.CreateCommand(
            $"SELECT f.{time} FROM {PgSchemaGenerator.CollectSchema}.{table} AS f WHERE f.server_id = $1 ORDER BY f.{time} LIMIT 1");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    /// <summary>
    /// Whether <paramref name="source"/> holds a row of one server at or before <paramref name="instantUtc"/> (#12836): a good logged run
    /// for a <see cref="Source.ForCollectorRuns"/> source. For a sparse one (#12880), a run from the purge edge up, or a row the purge
    /// has not taken yet: chunks go oldest first, so what follows that row is still stored. One index descent per chunk.
    /// </summary>
    public static async Task<bool> HoldsRowAtOrBeforeAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime instantUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(source);

        /* The names come from the collector catalog, never from a caller (Source's factories are the only constructors). */
        var runs = source.LogCollectorName is { } collector ? $" AND f.collector_name = '{collector}'{GoodRunClause(true)}" : string.Empty;
        var edge = source is { RetentionFloorDays: not null, RetentionDefaultDays: int days }
            ? $" AND f.{source.TimeColumn} >= $3 - make_interval(days => {HorizonSql(source, days)})"
            : string.Empty;
        var kept = source.RowsRelation is { } rows
            ? $" OR EXISTS (SELECT 1 FROM {PgSchemaGenerator.CollectSchema}.{rows} AS h WHERE h.server_id = $1 AND h.collection_time <= $2)"
            : string.Empty;
        await using var command = postgres.CreateCommand(
            $"SELECT EXISTS (SELECT 1 FROM {PgSchemaGenerator.CollectSchema}.{source.Relation} AS f WHERE f.server_id = $1{runs} AND f.{source.TimeColumn} <= $2{edge}){kept}");
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(instantUtc, DateTimeKind.Unspecified));
        if (edge.Length > 0)
        {
            command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        }

        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /* The probe's answer when it starts before the window's end, null otherwise (and for no answer at all). */
    /* PostgreSQL keeps microseconds, so an end sent as $1 comes back without its last digit. Compared as sent, it would read as a start (#12963). */
    private static DateTime? CoverageWithin(object? value, DateTime endUtc) =>
        value is DateTime start && start < endUtc.AddTicks(-(endUtc.Ticks % TimeSpan.TicksPerMicrosecond)) ? start : null;

    /* SpecifyKind(Unspecified), not the bare value: Npgsql infers timestamptz from Kind=Utc and PostgreSQL then
       zone-shifts the bounds against the store's NAIVE timestamp columns (RawWindowFloor.GetAsync says the same). */
    private static void AddWindow(NpgsqlCommand command, DateTime startUtc, DateTime endUtc)
    {
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
    }

    /* One parameter per source that reads its relation only from an instant up, in source order, after the scope's:
       the numbering FloorSql gave them. Unspecified for the same reason as the window's bounds. */
    private static void AddLowerBounds(NpgsqlCommand command, IReadOnlyList<Source> sources)
    {
        foreach (var source in sources)
        {
            if (source.LowerBoundUtc is DateTime lowerBound)
            {
                command.Parameters.AddWithValue(DateTime.SpecifyKind(lowerBound, DateTimeKind.Unspecified));
            }
        }
    }
}
