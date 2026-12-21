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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Where a read's coverage starts: the instant from which the store holds everything the table's collector wrote for the servers
/// in scope. A chart over 30 days of a table that keeps 7 draws 7 days, and the caller compares this with the window's start
/// (<see cref="RawWindowFloor.IsTruncated"/>) to say so. Retention and a server added last week look the same.
///
/// <para>Coverage, not the oldest row: waiting_tasks and query_snapshots hold a row only while something waits or runs, so an idle
/// server's first row can come hours after the window starts though the store covered it. Each server's coverage starts at the
/// later of two instants, and its rows only move that earlier:</para>
/// <list type="bullet">
/// <item><b>Its first collection:</b> the registry's <c>created_date</c>. No purge touches <c>collect.servers</c>. collection_log
/// is not used because it keeps 60 days and a fleet override can keep a table longer.</item>
/// <item><b>The table's edge:</b> for a collector table the schedule governs, the purge cutoff: the probe's clock less the
/// fleet retention days (<see cref="DarlingRetentionHorizons.ResolveFleetRetentionDays"/>, defaults in
/// <see cref="CollectorScheduleDefaults"/>). The purge applies one horizon per table, so it is the same for every server. Three
/// kinds of source have no schedule edge: a rollup (the tier notice measures its reach), the raw relations the gated purge owns,
/// and the collectors floored at the baseline window (<see cref="DarlingRetentionHorizons.BaselineServingRawCollectors"/>). Their
/// edge is the oldest row the server holds at or before the window's end, a walk to the oldest chunk (see
/// <see cref="FloorSql"/>). That is right because these tables are dense: every collection writes a row for a running server.
/// Without it an old server would get no notice, and these panels would lose the one they had on a store without TimescaleDB.</item>
/// <item><b>Its first row in the window:</b> a row proves the store covered the server from that row on.</item>
/// </list>
///
/// <para>A server counts when it holds a row in [start, end] or, for a collector table, when collection_log records a run of the
/// collector for it there. A server stopped before the window does not count, so its old rows cannot hide a newer server's late
/// start. The answer is the earliest coverage start among counted servers, null when none counts, and null when that start is at
/// or after the window's end (<see cref="GetAsync"/>): collection_log outlives a table the purge keeps shorter.</para>
///
/// <para>Per server through <c>collect.servers</c> because every collect table a panel reads is indexed on <c>(server_id, time)</c>
/// (the two config snapshot tables hold one snapshot a day and are read bounded by the window), continuous aggregates keep
/// <c>(server_id, bucket)</c>, and collection_log keeps <c>(server_id, collection_time)</c>. A LATERAL per server reads the first
/// index entry in the window. Filtering by <c>server_name</c> has no index. So the probe answers by <c>server_id</c> while the
/// panel filters by stored <c>server_name</c>: for a renamed server, rows from before the rename count toward coverage.</para>
///
/// <para>It lives in Storage because the web Custom Views runner and the desktop viewer both ask it and the viewer does not
/// reference the service assembly (#1661 / #2530), like <see cref="RawWindowFloor"/>.</para>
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
            DateTime? lowerBoundUtc = null, string? logCollectorName = null, bool pairsCollectionTime = false)
        {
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
        /// does not count. Only <see cref="ForCollectorRuns"/> sets it, from a catalog name, so it is spliced into SQL like
        /// <see cref="CollectorName"/>.
        /// </summary>
        public string? LogCollectorName { get; }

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
        /// collector writes, and for the collection log itself.
        /// </summary>
        public string? CollectorName { get; }

        /// <summary>
        /// The collector's default retention days when the probe reads the retention edge from the schedule, or the collection
        /// log's fixed horizon. Null when the schedule gives no edge (a rollup, a raw relation the gated purge owns, a collector
        /// floored at the baseline window): the probe walks to the oldest row at or before the window's end instead.
        /// </summary>
        public int? RetentionDefaultDays { get; }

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
        /// The two config snapshot tables the probe reads without an index. They hold one snapshot per server a day and every
        /// read carries the window's bounds, so the oldest-row walk (a whole-table read) never applies to them.
        /// </summary>
        private static readonly HashSet<string> s_configSnapshotTables =
            new HashSet<string>(StringComparer.Ordinal) { "server_config", "database_config" };

        /// <summary>
        /// The raw collector table <paramref name="table"/>, or false when the catalog does not list it or its index does not lead
        /// with <c>(server_id, time)</c> (<see cref="PgSchemaGenerator.CreateIndex"/>). The config snapshot tables are exempt and
        /// read bounded by the window. index_object_stats orders by object before time, so a probe would read every row of the
        /// server. The collection log has its own factory (<see cref="ForCollectionLog"/>).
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

            /* The schedule's horizon is the purge's only where the daily sweep applies it as written: the gated
               purge owns the raw relations under TimescaleDB, and the baseline-serving collectors are floored at
               the baseline window. */
            int? retentionDefaultDays =
                !TimescaleSupport.RawRelations.Contains(schema.TargetTable)
                && !DarlingRetentionHorizons.BaselineServingRawCollectors.Contains(schema.Name)
                && CollectorScheduleDefaults.All.TryGetValue(schema.Name, out var schedule)
                    ? schedule.RetentionDays
                    : null;
            source = new Source(schema.TargetTable, schema.PrefixTimeColumnName, endExclusive: false, schema.Name, retentionDefaultDays);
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
        /// The collection log narrowed to one collector's runs (#5022), for a panel whose figures come from that collector alone.
        /// The unscoped log counts any collector's run, so a server that never ran this one would get a "Showing since" note above
        /// an empty panel. Same horizon and edge as <see cref="ForCollectionLog"/>, and the read rides
        /// <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c>.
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
        /// The memory pressure events table, probed on <c>sample_time</c> (#4966). <see cref="TryForCollectorTable"/> must keep
        /// refusing it: its index is <c>(server_id, sample_time)</c>, not its prefix time column <c>collection_time</c>.
        ///
        /// <para>Its edge is the purge's cutoff, never its oldest row. The table is sparse: a server goes days with no event, so a
        /// walk would name the first event after a quiet stretch as where the store begins. It is in neither group the schedule gives
        /// no edge to (<see cref="TimescaleSupport.RawRelations"/>, <see cref="DarlingRetentionHorizons.BaselineServingRawCollectors"/>),
        /// so the sweep applies the schedule's horizon (<see cref="CollectorScheduleDefaults"/>, 30 days). Coverage starts at the later
        /// of that cutoff and the first collection, moved earlier by an event stamped in the window (the first collection stores the
        /// ring buffer's history, so an event can predate it). A server counts by an event or a logged run of the collector.</para>
        ///
        /// <para>The window read pairs <c>sample_time</c> with a <c>collection_time</c> floor (<see cref="PairsCollectionTime"/>,
        /// #5022, <see cref="EventWindowFloor"/>). The probe asks only for the first event inside the window, so the floor cannot drop
        /// an answer, and it lets TimescaleDB skip chunks that a bound on <c>sample_time</c> alone does not.</para>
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
    /// The probe over <paramref name="sources"/>: $1 the window's end, $2 its start, $3 the probe's clock (all naive UTC), $4 the
    /// scope's servers when <paramref name="scope"/> names any. Several sources (the halves of a stitched rollup read) are probed
    /// side by side and the earliest answer wins. One arm per source, over the servers that count (a row in ($2, $1], [$2, $1) for a
    /// source placed by its bucket, or a logged run of the collector in ($2, $1]). Where the schedule governs: the later of the
    /// purge cutoff and the first collection, moved earlier by the first row in the window. Otherwise (see
    /// <see cref="Source.RetentionDefaultDays"/>): the oldest row at or before the window's end, a walk that runs only for a server
    /// that counts, or the first collection when the server holds no row.
    ///
    /// <para>A source with <see cref="Source.LowerBoundUtc"/> takes that instant as a further naive UTC parameter, numbered after the
    /// scope's ($4 for a fleet probe, $5 otherwise, then one per such source in order). <see cref="GetAsync"/> and
    /// <see cref="GetForServerAsync"/> bind them.</para>
    ///
    /// <para><paramref name="perServer"/> (#7010) returns (server name, coverage start) rows instead of the earliest start, from the
    /// same arms and parameters, so a fleet panel reads the relation once (<see cref="GetPerServerAsync"/>).</para>
    /// </summary>
    public static string FloorSql(IReadOnlyList<Source> sources, Scope scope, bool perServer = false)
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
        var sql = new StringBuilder();
        sql.Append(perServer ? "SELECT u.n, MIN(u.t)\nFROM\n(\n" : "SELECT MIN(u.t)\nFROM\n(\n");
        var nextBoundParameter = scope == Scope.Fleet ? 4 : 5;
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

            string coverage;
            if (source.RetentionDefaultDays is int days)
            {
                /* The table's edge is the purge cutoff: the schedule's horizon is the purge's, as written (the
                   collection log's is its own fixed constant, with no schedule row to ask). The later of it and the
                   server's first collection is where coverage starts; a row older than it moves the answer earlier. */
                var horizon = collector is null
                    ? days.ToString(System.Globalization.CultureInfo.InvariantCulture)
                    : $"COALESCE((SELECT LEAST(o.retention_days, {CollectorScheduleDefaults.MaxRetentionDays}) FROM config.config_collector_schedules AS o WHERE o.server_id IS NULL AND lower(o.collector_name) = '{collector}' AND o.retention_days >= 1 LIMIT 1), {days.ToString(System.Globalization.CultureInfo.InvariantCulture)})";
                coverage = $"GREATEST($3 - make_interval(days => {horizon}), s.created_date)";
            }
            else
            {
                /* No schedule edge (a rollup, a raw relation the gated purge owns, a baseline-floored collector): the
                   edge is the oldest row the server holds at or before the window's end, the rule before this probe
                   read coverage. Right for these dense tables, where a running server writes a row every collection
                   (every hour, for a rollup), so the oldest row IS where the table's coverage starts and a quiet
                   start is not in play; and these panels would otherwise lose the notice they had (the tier notice
                   covers a rollup route on a TimescaleDB store, not these collectors, and not a store without
                   TimescaleDB). Unbounded below, so the walk starts at the table's oldest chunk. It sits in the select
                   list, so it runs only for a server that survives the WHERE below (one that counts). With no row at
                   all, coverage falls back to the server's first collection. */
                var walkLowerBound = lowerBound is null ? string.Empty : $" AND h.{time} >= {lowerBound}";
                coverage = $"COALESCE((SELECT h.{time} FROM {schema}.{source.Relation} AS h WHERE h.server_id = s.server_id AND h.{time}{endBound}{walkLowerBound} ORDER BY h.{time} LIMIT 1), s.created_date)";
            }

            sql.Append(perServer ? "    SELECT s.server_name AS n, LEAST(" : "    SELECT LEAST(").Append(coverage).Append(", w.t) AS t\n");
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
                sql.Append("        AND   f.collector_name = '").Append(logCollector).Append("'\n");
            }

            sql.Append("        AND   f.").Append(time).Append(source.EndExclusive ? " >= $2\n" : " > $2\n");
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
            sql.Append("    WHERE (w.t IS NOT NULL");
            if (collector is not null)
            {
                sql.Append("\n           OR EXISTS (SELECT 1 FROM ").Append(schema).Append(".collection_log AS c WHERE c.server_id = s.server_id AND c.collector_name = '")
                    .Append(collector).Append("' AND c.collection_time > $2 AND c.collection_time <= $1)");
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

    /// <summary>
    /// Where coverage starts for the servers named in <paramref name="serverNames"/>, or every registered server when null or empty:
    /// the earliest start among the servers that hold a row or logged a run in [<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>]. At or before the start means the window is covered, rows or not. Null when no server counts.
    ///
    /// <para>Null too when that start is at or after <paramref name="endUtc"/>. <c>collection_log</c> outlives a table the purge keeps
    /// shorter, so a window whose rows are purged still counts a server through its logged runs, and the coverage found is the purge
    /// edge, after the window ends. Reporting it would show a "Showing since" banner naming a time after its own range.</para>
    /// </summary>
    public static async Task<DateTime?> GetAsync(
        NpgsqlDataSource postgres, IReadOnlyList<Source> sources, IReadOnlyList<string>? serverNames, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var scoped = serverNames is { Count: > 0 };
        await using var command = postgres.CreateCommand(FloorSql(sources, scoped ? Scope.ServerNames : Scope.Fleet));
        command.CommandTimeout = commandTimeoutSeconds;
        AddWindow(command, startUtc, endUtc);
        if (scoped)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = serverNames!.ToArray() });
        }

        AddLowerBounds(command, sources);

        return CoverageWithin(await command.ExecuteScalarAsync(cancellationToken), endUtc);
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

        await using var command = postgres.CreateCommand(FloorSql(sources, Scope.Fleet, perServer: true));
        command.CommandTimeout = commandTimeoutSeconds;
        AddWindow(command, startUtc, endUtc);
        AddLowerBounds(command, sources);

        var floors = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            floors[reader.GetString(0)] = CoverageWithin(reader.IsDBNull(1) ? null : reader.GetValue(1), endUtc);
        }

        return floors;
    }

    /// <summary>
    /// Where coverage of <paramref name="source"/> starts for one server: the desktop viewer's server-tab form of
    /// <see cref="GetAsync"/>, with the same answers, null included for a window wholly before the coverage.
    /// </summary>
    public static async Task<DateTime?> GetForServerAsync(
        NpgsqlDataSource postgres, Source source, int serverId, DateTime startUtc, DateTime endUtc,
        int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(source);

        /* #4966: a window no longer than the truncation slack can never get a coverage note. The answer is at or before the window's
           end, and RawWindowFloor.IsTruncated needs it MORE than the slack after the window's start, so the tab's banner could not
           show it. The probe would read the store for nothing: it starts no query. */
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return null;
        }

        await using var command = postgres.CreateCommand(FloorSql([source], Scope.ServerId));
        command.CommandTimeout = commandTimeoutSeconds;
        AddWindow(command, startUtc, endUtc);
        command.Parameters.AddWithValue(serverId);
        AddLowerBounds(command, [source]);

        return CoverageWithin(await command.ExecuteScalarAsync(cancellationToken), endUtc);
    }

    /* The probe's answer when it starts before the window's end, null otherwise (and for no answer at all). */
    private static DateTime? CoverageWithin(object? value, DateTime endUtc) =>
        value is DateTime start && start < endUtc ? start : null;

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
