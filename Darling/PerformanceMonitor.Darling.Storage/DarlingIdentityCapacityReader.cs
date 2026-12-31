/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// One identity column above 10 percent used, in its database's newest scan inside the window (#6875), with the SAME column's oldest
/// stored sample in the window beside it for the rate. <see cref="FirstValue"/> and <see cref="FirstAt"/> equal the newest sample when
/// the window holds only one.
/// </summary>
public sealed record IdentityColumnFact(
    string DatabaseName,
    string? SchemaName,
    string? TableName,
    string? ColumnName,
    string? DataType,
    int? TypePrecision,
    BigInteger? LastValue,
    BigInteger? SeedValue,
    BigInteger? IncrementValue,
    double? StoredPercent,
    DateTime CapturedAt,
    BigInteger? FirstValue,
    DateTime? FirstAt)
{
    /// <summary>
    /// The capacity from the stored value, seed and increment. Null when the value was not stored: the collector stores NULL for a value
    /// past what a CLR decimal holds (about 7.9e28) while it keeps <see cref="StoredPercent"/> exact, so a NULL value is that case and
    /// never "nothing used".
    /// </summary>
    public IdentityCapacity? Capacity =>
        LastValue is null || SeedValue is null || IncrementValue is null
            ? null
            : IdentityCapacityMath.Calculate(DataType, TypePrecision ?? 0, SeedValue.Value, IncrementValue.Value, LastValue);

    /// <summary>Percent used: the exact figure from <see cref="Capacity"/>, else the one the collector stored.</summary>
    public double? PercentUsed => Capacity?.PercentUsed ?? StoredPercent;

    /// <summary>Inserts left before the engine raises an arithmetic overflow: null when the value was not stored.</summary>
    public BigInteger? ValuesRemaining => Capacity?.Remaining;

    /// <summary>#8928: no value is left, so the next insert fails: 0 remaining, or 100 percent used when the remaining count was not stored. The only column the reason line may call "at its limit".</summary>
    public bool AtLimit => ValuesRemaining is { } remaining ? remaining <= 0 : PercentUsed >= 100.0;

    /// <summary>
    /// The percent and days-left grades together, the worse winning (#8818): ok, warning (70 percent used or under 30 days left) or critical (90 percent
    /// or under 7 days). Null when no percent is known. With no <see cref="Exhaustion"/> the percent grades alone.
    /// </summary>
    public IdentityBand? Graded => PercentUsed is double percent ? IdentityCapacityMath.Grade(percent, Exhaustion?.DaysLeft) : null;

    /// <summary>ok, warning or critical from <see cref="Graded"/>; null when no percent is known.</summary>
    public string? Band => Graded?.Band;

    /// <summary>"percent" or "days": the grade that set <see cref="Band"/>. Null when the band is ok or unknown.</summary>
    public string? BandReason => Graded?.Reason;

    /// <summary>The rate and the days left, null with one sample or a value that did not move toward the end (see <see cref="IdentityCapacityMath.EstimateExhaustion"/>).</summary>
    public IdentityExhaustion? Exhaustion =>
        SeedValue is null || IncrementValue is null || FirstAt is null
            ? null
            : IdentityCapacityMath.EstimateExhaustion(
                DataType, TypePrecision ?? 0, SeedValue.Value, IncrementValue.Value, FirstValue, FirstAt.Value, LastValue, CapturedAt);

    /// <summary>
    /// #10154: the exclusion that covers this column, or null. <see cref="Band"/> stays the column's true grade, so a surface can still show how
    /// full it is; a surface that bands the server (the card, the fleet tile, the alert) skips a column that has one.
    /// </summary>
    public IdentityCapacityExclusion? Exclusion { get; init; }

    /// <summary>#10154: an exclusion covers this column, so it bands nothing.</summary>
    public bool IsExcluded => Exclusion is not null;

    /// <summary>#10154: <see cref="Band"/>, or null for an excluded column: the band a surface counts toward the server's.</summary>
    public string? CountedBand => IsExcluded ? null : Band;
}

/// <summary>A database with a scan marker in the window: it was scanned, whether or not it has a column above 10 percent.</summary>
/// <param name="DatabaseName">The database.</param>
/// <param name="ScannedAt">Its newest marker in the window (UTC).</param>
public sealed record IdentityScannedDatabase(string DatabaseName, DateTime ScannedAt);

/// <summary>
/// An online database with no scan marker in the window that the collector did not skip on purpose: the pass budget's rotation has not
/// reached it yet. It is never "clean".
/// </summary>
public sealed record IdentityNotYetScannedDatabase(string DatabaseName, DateTime? LastScannedAt);

/// <summary>A database with no marker in the window that the collector skipped on purpose: never "clean" or "not yet scanned".</summary>
/// <param name="DatabaseName">The database.</param>
/// <param name="Reason">The reason word the collector stored (<see cref="IdentityCapacityCollector.SkipSecondary"/>,
/// <see cref="IdentityCapacityCollector.SkipSnapshot"/>, <see cref="IdentityCapacityCollector.SkipNoAccess"/>).</param>
/// <param name="LastScannedAt">Its newest marker before the window (UTC), null when the store holds none.</param>
public sealed record IdentitySkippedDatabase(string DatabaseName, string Reason, DateTime? LastScannedAt)
{
    /// <summary>"not scanned: readable secondary" and its siblings, the reason word itself for one this build does not know.</summary>
    public string Text => IdentityCapacityCollector.SkipReasonText(Reason) ?? "not scanned: " + Reason;
}

/// <summary>What <see cref="DarlingIdentityCapacityReader.ReadAsync"/> found.</summary>
/// <param name="Columns">Columns above 10 percent in each scanned database's newest scan, fullest first, excluded ones (#10154)
/// marked.</param>
/// <param name="Databases">The databases with a marker in the window, by name.</param>
/// <param name="OmittedDatabases">Scanned databases left out as dropped or OFFLINE (#10247).</param>
/// <param name="OfflineDatabases">Those the newest state snapshot records OFFLINE, not dropped (#10247).</param>
/// <param name="OfflineAsOf">That snapshot's time (UTC), set when <paramref name="OfflineDatabases"/> is not empty.</param>
/// <param name="NotYetScanned">Online databases (newest config capture) with no marker in the window, with any older scan time. Empty with
/// no capture.</param>
public sealed record IdentityCapacityRead(
    IReadOnlyList<IdentityColumnFact> Columns,
    IReadOnlyList<IdentityScannedDatabase> Databases,
    IReadOnlyList<IdentityNotYetScannedDatabase>? NotYetScanned = null,
    IReadOnlyList<IdentitySkippedDatabase>? SkippedOnPurpose = null,
    IReadOnlyList<string>? OmittedDatabases = null,
    IReadOnlyList<string>? OfflineDatabases = null,
    DateTime? OfflineAsOf = null)
{
    /// <summary>The omitted databases the newest state snapshot records OFFLINE (#10247), never null. A dropped database is in <see cref="Omitted"/> only.</summary>
    public IReadOnlyList<string> Offline => OfflineDatabases ?? Array.Empty<string>();

    /// <summary>
    /// The scanned databases the read left out because the server no longer has them or its newest state snapshot says they are OFFLINE
    /// (#7547, #10247), never null. A read with no scanned database left but one of these still judged something: the alert clears what it
    /// had open for them.
    /// </summary>
    public IReadOnlyList<string> Omitted => OmittedDatabases ?? Array.Empty<string>();

    /// <summary>The databases the collector skipped on purpose with a stored reason, never null.</summary>
    public IReadOnlyList<IdentitySkippedDatabase> Skipped => SkippedOnPurpose ?? Array.Empty<IdentitySkippedDatabase>();

    /// <summary>The databases with no marker in the window, never null.</summary>
    public IReadOnlyList<IdentityNotYetScannedDatabase> Unscanned => NotYetScanned ?? Array.Empty<IdentityNotYetScannedDatabase>();

    /// <summary>At least one database was scanned in the window.</summary>
    public bool HasScan => Databases.Count > 0;
}

/// <summary>
/// #6875: reads <c>collect.identity_capacity</c>. An all-NULL marker row (<c>column_name</c> NULL) per scanned database separates "scanned,
/// nothing high" from "not scanned", and each database is judged by its own newest marker in the window. A pass stamps every row with one
/// <c>collection_time</c>. The rate compares a column with its OWN oldest sample in the window. Values are read as text:
/// <c>numeric(38,0)</c> is wider than a CLR decimal.
/// </summary>
public static class DarlingIdentityCapacityReader
{
    /// <summary>
    /// Each scanned database's newest marker and that scan's columns, each beside its oldest sample in the window (a marker with no column
    /// is one row of NULL column fields). $1 server, $2 start, $3 end, $4 database filter. No CTE is read more than
    /// once (#6875): PostgreSQL materializes such a one
    /// and the per-column lookup rescans it unindexed. The window bound on the join lets the planner use <c>idx_identity_capacity_time</c>.
    /// </summary>
    public static string ScanSql(DatabaseFilter databases) => $@"
SELECT n.database_name, n.scanned_at, c.schema_name, c.table_name, c.column_name, c.data_type, c.type_precision,
       c.last_value::text, c.seed_value::text, c.increment_value::text, c.percent_used, f.collection_time, f.last_value
FROM (
    SELECT DISTINCT ON (m.database_name) m.database_name, m.collection_time AS scanned_at
    FROM collect.identity_capacity AS m
    WHERE m.server_id = $1 AND m.collection_time > $2 AND m.collection_time <= $3
    AND   m.column_name IS NULL AND m.skip_reason IS NULL{databases.Clause("m.database_name", 4)}
    ORDER BY m.database_name, m.collection_time DESC) AS n
LEFT JOIN collect.identity_capacity AS c
  ON c.server_id = $1 AND c.collection_time = n.scanned_at AND c.collection_time > $2 AND c.collection_time <= $3
  AND c.database_name = n.database_name AND c.column_name IS NOT NULL
LEFT JOIN (
    SELECT DISTINCT ON (w.database_name, w.schema_name, w.table_name, w.column_name)
           w.database_name, w.schema_name, w.table_name, w.column_name, w.collection_time, w.last_value::text AS last_value
    FROM collect.identity_capacity AS w
    WHERE w.server_id = $1 AND w.collection_time >= $2 AND w.collection_time <= $3 AND w.column_name IS NOT NULL{databases.Clause("w.database_name", 4)}
    ORDER BY w.database_name, w.schema_name, w.table_name, w.column_name, w.collection_time) AS f
  ON f.database_name = c.database_name AND f.schema_name = c.schema_name AND f.table_name = c.table_name AND f.column_name = c.column_name
ORDER BY c.percent_used DESC NULLS LAST, n.database_name, c.schema_name, c.table_name, c.column_name";

    /// <summary>The collector's own database scope of server $1 (#3477): one row, the lower-case <c>names</c>, empty when there is no scope.</summary>
    private const string ScopeSql = @"(
        SELECT COALESCE(array_agg(lower(btrim(s.name, E' \t\r\n'))) FILTER (WHERE btrim(s.name, E' \t\r\n') <> ''), ARRAY[]::text[]) AS names
        FROM unnest(COALESCE(
            (SELECT cs.databases FROM config.config_collector_schedules AS cs WHERE cs.collector_name = 'identity_capacity' AND cs.server_id = $1),
            (SELECT cs.databases FROM config.config_collector_schedules AS cs WHERE cs.collector_name = 'identity_capacity' AND cs.server_id IS NULL),
            ARRAY[]::text[])) AS s(name))";

    /// <summary>
    /// Which of the databases in $2 the collector leaves out on purpose (#14256): outside its scope, or its newest skip row in the window
    /// ($3 start, $4 end) has a reason in $5 and comes from the collector's newest run. $1 server. Asked only for databases without a scan
    /// in the window. A run is logged after its rows, within the 10 minutes, and a run that reads nothing shows only in the log.
    /// </summary>
    public const string LeftOutSql = @"
SELECT a.database_name
FROM unnest($2::text[]) AS a(database_name)
CROSS JOIN " + ScopeSql + @" AS scope
WHERE (cardinality(scope.names) > 0 AND lower(a.database_name) <> ALL(scope.names))
OR    EXISTS (
    SELECT 1
    FROM (
        SELECT i.skip_reason, i.collection_time FROM collect.identity_capacity AS i
        WHERE i.server_id = $1 AND i.database_name = a.database_name AND i.column_name IS NULL AND i.skip_reason IS NOT NULL
        AND   i.collection_time > $3 AND i.collection_time <= $4
        ORDER BY i.collection_time DESC LIMIT 1) AS newest
    WHERE newest.skip_reason = ANY($5::text[])
    AND   NOT EXISTS (
        SELECT 1 FROM collect.collection_log AS l
        WHERE l.server_id = $1 AND l.collector_name = 'identity_capacity'
        AND   l.collection_time > $3 AND l.collection_time <= $4
        AND   l.collection_time > newest.collection_time + interval '10 minutes'))";

    /// <summary>
    /// Which of the databases in $2 an Azure SQL Database server no longer lists (#14256): the newest complete run logged in the window ($3 start,
    /// $4 end) has no row for it. $1 server. A run is complete when it succeeded without a note. Its rows are all newer than the log row before
    /// it, looked up outside the window too, since <c>duration_ms</c> leaves out the time to connect. Elsewhere a RESTORING database is not listed either.
    /// </summary>
    public const string DroppedOnAzureSql = @"
SELECT a.database_name
FROM unnest($2::text[]) AS a(database_name)
CROSS JOIN (
    SELECT COALESCE((
        SELECT p.collection_time FROM collect.collection_log AS p
        WHERE p.server_id = $1 AND p.collector_name = 'identity_capacity' AND p.collection_time < l.collection_time
        ORDER BY p.collection_time DESC LIMIT 1), '-infinity'::timestamp) AS started_after
    FROM collect.collection_log AS l
    WHERE l.server_id = $1 AND l.collector_name = 'identity_capacity'
    AND   l.collection_time > $3 AND l.collection_time <= $4
    AND   l.status = 'SUCCESS' AND l.error_message IS NULL
    ORDER BY l.collection_time DESC LIMIT 1) AS run
WHERE EXISTS (SELECT 1 FROM collect.servers AS s WHERE s.server_id = $1 AND s.sql_engine_edition = 5)
AND   NOT EXISTS (
    SELECT 1 FROM collect.identity_capacity AS i
    WHERE i.server_id = $1 AND i.database_name = a.database_name
    AND   i.collection_time > run.started_after AND i.collection_time <= $4)";

    /// <summary>
    /// Online user databases in the newest config capture at or before the end, each with its newest marker up to then and the window's
    /// newest skip reason (the reader drops those marked in the window). A skip row has NULL <c>column_name</c> too, so a marker read adds
    /// <c>skip_reason IS NULL</c>. $1 server, $2 end, $3 database filter, $4 names never scanned, $5 window start.
    /// <para>A database outside the collector's scope (#3477, <c>config_collector_schedules.databases</c>, server row then fleet, empty
    /// means no scope) is not listed, or it reads "not yet scanned" for good. Names compare without case, erring toward listing.
    /// Server-level exclusions are already absent from <c>v_database_config</c>.</para>
    /// </summary>
    public static string ListedDatabasesSql(DatabaseFilter databases) => $@"
SELECT d.database_name,
       (SELECT MAX(i.collection_time) FROM collect.identity_capacity AS i
        WHERE i.server_id = $1 AND i.database_name = d.database_name AND i.column_name IS NULL AND i.skip_reason IS NULL AND i.collection_time <= $2),
       (SELECT i.skip_reason FROM collect.identity_capacity AS i
        WHERE i.server_id = $1 AND i.database_name = d.database_name AND i.column_name IS NULL AND i.skip_reason IS NOT NULL
        AND   i.collection_time > $5 AND i.collection_time <= $2
        ORDER BY i.collection_time DESC LIMIT 1),
       d.capture_time
FROM (
    SELECT DISTINCT v.database_name, v.capture_time FROM v_database_config AS v
    CROSS JOIN {ScopeSql} AS scope
    WHERE v.server_id = $1
    AND   v.capture_time = (SELECT MAX(capture_time) FROM v_database_config WHERE server_id = $1 AND capture_time <= $2)
    AND   v.state_desc = 'ONLINE'
    AND   v.database_name IS NOT NULL
    AND   v.database_name <> ALL($4){databases.Clause("v.database_name", 3)}
    AND   (cardinality(scope.names) = 0 OR lower(v.database_name) = ANY(scope.names))) AS d
ORDER BY lower(d.database_name), d.database_name";

    /// <summary>
    /// The newest scan's columns of every database with a marker in the window, and nothing else (#6875): the read behind the self-alert
    /// sweep and the Viewer Overview card, which judge the columns and never look at databases waiting or skipped. One statement,
    /// <see cref="ScanSql"/>. <see cref="IdentityCapacityRead.NotYetScanned"/> and <see cref="IdentityCapacityRead.SkippedOnPurpose"/>
    /// are null, so a caller that needs them uses <see cref="ReadAsync"/>.
    /// </summary>
    /// <param name="alerted">Databases with an open alert (#14256). One without a scan in the window is still named in
    /// <see cref="IdentityCapacityRead.Omitted"/> when it is dropped, OFFLINE, excluded or left out by the collector on purpose.</param>
    public static async Task<IdentityCapacityRead> ReadNewestScansAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        ILogger? logger = null,
        IReadOnlySet<string>? alerted = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var (scanned, columns) = await ReadScansAsync(postgres, serverId, databases, start, end, commandTimeoutSeconds, cancellationToken);
        var current = await ReadCurrentDatabasesAsync(postgres, serverId, databases, end, logger, cancellationToken);
        var notOnline = await ReadNotOnlineDatabasesAsync(postgres, serverId, databases, end, logger, cancellationToken);
        /* An alerted database with no scan takes part in the dropped and OFFLINE check only, then leaves the scanned list again. */
        var unscanned = (alerted ?? new HashSet<string>()).Where(name => scanned.TryAdd(name, DateTime.MinValue)).ToList();
        var gone = OmitGone(scanned, columns, current, notOnline);
        foreach (var name in unscanned)
            scanned.Remove(name);

        var unjudged = unscanned.Except(gone.Omitted, StringComparer.Ordinal).ToArray();
        if (unjudged.Length > 0)
            gone.Omitted.AddRange(await ReadLeftOutAsync(postgres, serverId, unjudged, start, end, commandTimeoutSeconds, cancellationToken));

        await MarkExcludedAsync(postgres, serverId, columns, commandTimeoutSeconds, cancellationToken);
        return Assemble(scanned, columns, null, null, gone);
    }

    /// <summary>The databases in <paramref name="names"/> the collector will not scan again: on the server's Excluded Databases list, left out on
    /// purpose (<see cref="LeftOutSql"/>) or dropped on Azure SQL Database (<see cref="DroppedOnAzureSql"/>). Each read asks only for the rest.</summary>
    private static async Task<List<string>> ReadLeftOutAsync(
        NpgsqlDataSource postgres, int serverId, string[] names, DateTime start, DateTime end, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var excluded = await DarlingDatabaseProtectionReader.ReadExcludedAsync(postgres, serverId, commandTimeoutSeconds, cancellationToken);
        var leftOut = names.Where(name => DatabaseNamePattern.MatchesAny(excluded, name)).ToList();
        await AddAsync(LeftOutSql, new[] { IdentityCapacityCollector.SkipSecondary, IdentityCapacityCollector.SkipSnapshot });
        await AddAsync(DroppedOnAzureSql);
        return leftOut;

        async Task AddAsync(string sql, string[]? skipReasons = null)
        {
            var rest = names.Except(leftOut, StringComparer.Ordinal).ToArray();
            if (rest.Length == 0)
                return;

            await using var command = postgres.CreateCommand(sql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, rest);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            if (skipReasons is not null)
                command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, skipReasons);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
                leftOut.Add(reader.GetString(0));
        }
    }

    /// <summary>
    /// #11968: <see cref="ScanSql"/> for every id in $5 in one statement: the per-server statement run once per id as a lateral probe, so each server's scan
    /// is the index read it was and the rows are the same rows, each led by its server id. $2 start, $3 end, $4 the database filter (all).
    /// </summary>
    public static readonly string FleetScanSql =
        "SELECT s.server_id, x.* FROM unnest($5::int[]) AS s(server_id) CROSS JOIN LATERAL (" + ScanSql(DatabaseFilter.All).Replace("$1", "s.server_id") + ") AS x";

    /// <summary>
    /// #11968: the newest <c>database_states</c> snapshot at or before $3 (newer than $2) of every id in $1, every database of it with its
    /// state: the snapshot <see cref="CurrentDatabaseScope.ReadSnapshotAsync"/> and <see cref="CurrentDatabaseScope.ReadNotOnlineAsync"/>
    /// each read for one server. The window bound is repeated on the outer read: a column compared with a subquery that correlates on the
    /// lateral's server id gives the planner nothing to exclude a chunk by, so every compressed chunk of <c>database_states</c> was read.
    /// </summary>
    public const string FleetSnapshotSql = @"
SELECT s.server_id, d.database_name, d.collection_time, d.state_desc
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN LATERAL
(
    SELECT database_name, collection_time, state_desc
    FROM database_states
    WHERE server_id = s.server_id
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   collection_time = (SELECT MAX(collection_time) FROM database_states WHERE server_id = s.server_id AND collection_time > $2 AND collection_time <= $3)
) AS d";

    /// <summary>
    /// #11968: <see cref="ReadNewestScansAsync"/> for every server in <paramref name="serverIds"/> (every database) from one scan
    /// statement, one snapshot statement over the servers that have a scanned database, and one exclusions read when any column came back.
    /// Each answer equals the per-server one. A failed snapshot read leaves nothing out, as it does per server. A server with no scanned
    /// database has an empty answer.
    /// </summary>
    public static async Task<Dictionary<int, IdentityCapacityRead>> ReadNewestScansFleetAsync(
        NpgsqlDataSource postgres, IReadOnlyList<int> serverIds, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var ids = serverIds.Distinct().ToArray();
        var scans = ids.ToDictionary(id => id, _ => (Scanned: new Dictionary<string, DateTime>(StringComparer.Ordinal), Columns: new List<IdentityColumnFact>()));
        if (ids.Length == 0)
            return new Dictionary<int, IdentityCapacityRead>();

        await using (var command = postgres.CreateCommand(FleetScanSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(0); // $1 is spelled s.server_id in the statement: the placeholder keeps $2 to $5 where ScanSql has them
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            command.Parameters.Add(DatabaseFilter.All.Parameter());
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = ids });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var (scanned, columns) = scans[reader.GetInt32(0)];
                ReadScanRow(reader, 1, scanned, columns);
            }
        }

        var withScans = ids.Where(id => scans[id].Scanned.Count > 0).ToArray();
        var snapshots = await ReadFleetSnapshotsAsync(postgres, withScans, end, commandTimeoutSeconds, logger, cancellationToken);
        var exclusions = withScans.Any(id => scans[id].Columns.Count > 0)
            ? await IdentityCapacityExclusionStore.ReadAsync(postgres, null, commandTimeoutSeconds, cancellationToken)
            : new List<IdentityCapacityExclusion>();

        var answers = new Dictionary<int, IdentityCapacityRead>(ids.Length);
        foreach (var id in ids)
        {
            var (scanned, columns) = scans[id];
            snapshots.TryGetValue(id, out var snapshot);
            var gone = OmitGone(scanned, columns, snapshot.Current, snapshot.NotOnline);
            if (columns.Count > 0)
            {
                for (var i = 0; i < columns.Count; i++)
                {
                    var c = columns[i];
                    if (IdentityCapacityExclusionStore.Find(exclusions, id, c.DatabaseName, c.SchemaName, c.TableName, c.ColumnName) is { } exclusion)
                        columns[i] = c with { Exclusion = exclusion };
                }
            }

            answers[id] = Assemble(scanned, columns, null, null, gone);
        }

        return answers;
    }

    /// <summary>The newest snapshot of each server in <paramref name="ids"/> as <see cref="CurrentDatabaseScope.ReadSnapshotAsync"/> and <see cref="CurrentDatabaseScope.ReadNotOnlineAsync"/> shape it. A failed read is an empty answer: nothing is left out.</summary>
    private static async Task<Dictionary<int, (CurrentDatabaseScope.Snapshot? Current, CurrentDatabaseScope.NotOnlineStates? NotOnline)>> ReadFleetSnapshotsAsync(
        NpgsqlDataSource postgres, int[] ids, DateTime end, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        var answers = new Dictionary<int, (CurrentDatabaseScope.Snapshot?, CurrentDatabaseScope.NotOnlineStates?)>();
        if (ids.Length == 0)
            return answers;

        var rows = new Dictionary<int, (HashSet<string> Names, HashSet<string> NotOnline, HashSet<string> Offline, DateTime TakenAt)>();
        try
        {
            await using var command = postgres.CreateCommand(FleetSnapshotSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = ids });
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end - CurrentDatabaseScope.SnapshotHorizon, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(1))
                    continue;

                var serverId = reader.GetInt32(0);
                if (!rows.TryGetValue(serverId, out var row))
                    rows[serverId] = row = (new HashSet<string>(StringComparer.Ordinal), new HashSet<string>(StringComparer.Ordinal), new HashSet<string>(StringComparer.Ordinal), default);

                var name = reader.GetString(1);
                row.Names.Add(name);
                if (!reader.IsDBNull(3) && !string.Equals(reader.GetString(3), "ONLINE", StringComparison.Ordinal))
                {
                    row.NotOnline.Add(name);
                    if (string.Equals(reader.GetString(3), CurrentDatabaseScope.OfflineState, StringComparison.Ordinal))
                        row.Offline.Add(name);
                }

                rows[serverId] = (row.Names, row.NotOnline, row.Offline, reader.GetDateTime(2));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("DarlingIdentityCapacityReader: the fleet database_states snapshot read failed, so no dropped or offline database is left out: {Message}", ex.Message);
            return answers;
        }

        foreach (var (serverId, row) in rows)
        {
            var current = new CurrentDatabaseScope.Snapshot(row.Names, row.TakenAt);
            var notOnline = row.NotOnline.Count == 0
                ? null
                : new CurrentDatabaseScope.NotOnlineStates(new CurrentDatabaseScope.Snapshot(row.NotOnline, row.TakenAt), row.Offline.Count == 0 ? null : new CurrentDatabaseScope.Snapshot(row.Offline, row.TakenAt));
            answers[serverId] = (current, notOnline);
        }

        return answers;
    }

    /// <summary>Reads the newest scan of every database with a marker in the window <paramref name="start"/> to <paramref name="end"/> (UTC), and the databases still waiting or skipped on purpose.</summary>
    public static async Task<IdentityCapacityRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, DateTime start, DateTime end,
        int commandTimeoutSeconds = StorageCommandDeadlines.McpReadSeconds,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var (scanned, columns) = await ReadScansAsync(postgres, serverId, databases, start, end, commandTimeoutSeconds, cancellationToken);
        var current = await ReadCurrentDatabasesAsync(postgres, serverId, databases, end, logger, cancellationToken);
        var notOnline = await ReadNotOnlineDatabasesAsync(postgres, serverId, databases, end, logger, cancellationToken);
        var gone = OmitGone(scanned, columns, current, notOnline);
        await MarkExcludedAsync(postgres, serverId, columns, commandTimeoutSeconds, cancellationToken);

        // A database the rotation has not reached has no marker, so the scan answer alone would leave it out and the server could look
        // clean. The server's database list is its newest database config capture (every online database, once per capture).
        var notYetScanned = new List<IdentityNotYetScannedDatabase>();
        var skipped = new List<IdentitySkippedDatabase>();
        await using (var listing = postgres.CreateCommand(ListedDatabasesSql(databases)))
        {
            listing.CommandTimeout = commandTimeoutSeconds;
            listing.Parameters.AddWithValue(serverId);
            listing.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            listing.Parameters.Add(databases.Parameter());
            listing.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = IdentityCapacityCollector.SkippedDatabaseNames.ToArray() });
            listing.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            await using var names = await listing.ExecuteReaderAsync(cancellationToken);
            while (await names.ReadAsync(cancellationToken))
            {
                var name = names.GetString(0);
                if (scanned.ContainsKey(name))
                    continue;

                /* #7547: a database the snapshot does not name is dropped, unless the config capture that lists it is newer than the snapshot
                   (it may have been created since), the same guard OmitDropped gives a marker. */
                if (CurrentDatabaseScope.IsDropped(current?.Databases, name) && !(current is not null && names.GetDateTime(3) > current.TakenAt))
                    continue;

                /* #10247: a database the newest state snapshot records in any state but ONLINE (the config capture that lists it as online is older,
                   or it would have been taken after the state change) is not waiting for a scan: the collector skips it silently. This listing clears
                   nothing, so it skips RECOVERING and the rest too, where the omission below leaves out only OFFLINE. */
                if (CurrentDatabaseScope.IsNotOnline(notOnline, name, names.GetDateTime(3)))
                    continue;

                var lastScannedAt = names.IsDBNull(1) ? null : (DateTime?)names.GetDateTime(1);
                if (names.IsDBNull(2))
                    notYetScanned.Add(new IdentityNotYetScannedDatabase(name, lastScannedAt));
                else
                    skipped.Add(new IdentitySkippedDatabase(name, names.GetString(2), lastScannedAt));
            }
        }

        return Assemble(scanned, columns, notYetScanned, skipped, gone);
    }

    /// <summary>
    /// The databases the server has now (#7547): its newest <c>database_states</c> snapshot at or before <paramref name="end"/>, the one
    /// <see cref="CurrentDatabaseScope"/> gives every other read of stored history. Null (nothing is left out) when a database filter is
    /// chosen, because naming a database is a question about its history, and when the snapshot is unknown: none stored, older than its
    /// horizon, or the read failed.
    /// </summary>
    private static Task<CurrentDatabaseScope.Snapshot?> ReadCurrentDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, DateTime end, ILogger? logger, CancellationToken cancellationToken) =>
        databases.IsAll
            ? CurrentDatabaseScope.ReadSnapshotAsync(postgres, serverId, asOfUtc: end, logger: logger, cancellationToken: cancellationToken)
            : Task.FromResult<CurrentDatabaseScope.Snapshot?>(null);

    /// <summary>
    /// #10247: the databases the server's newest state snapshot records as not ONLINE, and the OFFLINE ones among them. Null (nothing is left out)
    /// under a database filter, as <see cref="ReadCurrentDatabasesAsync"/>, and when no database is not online or the snapshot is unknown.
    /// </summary>
    private static Task<CurrentDatabaseScope.NotOnlineStates?> ReadNotOnlineDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, DateTime end, ILogger? logger, CancellationToken cancellationToken) =>
        databases.IsAll
            ? CurrentDatabaseScope.ReadNotOnlineAsync(postgres, serverId, end, logger, cancellationToken)
            : Task.FromResult<CurrentDatabaseScope.NotOnlineStates?>(null);

    /// <summary>
    /// Takes a dropped database out of the scan answer (#7547), or its last marker and columns would stay for the whole window and a full
    /// column on a dropped database would hold the server critical for seven days. A marker stamped after the snapshot is kept, because its
    /// database may have been created since.
    /// </summary>
    private static (List<string> Omitted, List<string> Offline, DateTime? OfflineAsOf) OmitGone(
        Dictionary<string, DateTime> scanned, List<IdentityColumnFact> columns, CurrentDatabaseScope.Snapshot? current, CurrentDatabaseScope.NotOnlineStates? notOnline)
    {
        if (current is null && notOnline is null)
            return (new List<string>(), new List<string>(), null);

        /* #10247: a database the server holds but records as OFFLINE (set so after its last scan) is left out the same way: its last scan stays
           the newest for the whole window because the collector never scans it again, and its columns would keep warning. Only OFFLINE: a database
           RECOVERING or RESTORING is passing through a restart or failover, and clearing an open alert there would fire it again on the next
           snapshot. A marker newer than the state snapshot was written while the database was ONLINE, so it stays. */
        var dropped = current is null
            ? new HashSet<string>(StringComparer.Ordinal)
            : scanned.Where(d => CurrentDatabaseScope.IsDropped(current.Databases, d.Key) && d.Value <= current.TakenAt)
                .Select(d => d.Key).ToHashSet(StringComparer.Ordinal);
        var offline = scanned.Where(d => !dropped.Contains(d.Key) && CurrentDatabaseScope.IsOffline(notOnline, d.Key, d.Value))
            .Select(d => d.Key).ToHashSet(StringComparer.Ordinal);
        if (dropped.Count == 0 && offline.Count == 0)
            return (new List<string>(), new List<string>(), null);

        foreach (var name in dropped.Concat(offline))
            scanned.Remove(name);

        columns.RemoveAll(c => dropped.Contains(c.DatabaseName) || offline.Contains(c.DatabaseName));
        return (
            dropped.Concat(offline).OrderBy(n => n, StringComparer.Ordinal).ToList(),
            offline.OrderBy(n => n, StringComparer.Ordinal).ToList(),
            offline.Count == 0 ? null : notOnline!.Offline!.TakenAt);
    }

    /// <summary>
    /// #10154: marks each column an exclusion covers (<see cref="IdentityColumnFact.Exclusion"/>), from the exclusions of this server and of every
    /// server. The column stays in the answer with its true band, so the tab and the tool still show how full it is; what bands the server skips it.
    /// </summary>
    private static async Task MarkExcludedAsync(
        NpgsqlDataSource postgres, int serverId, List<IdentityColumnFact> columns, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (columns.Count == 0)
            return;

        var exclusions = await IdentityCapacityExclusionStore.ReadAsync(postgres, serverId, commandTimeoutSeconds, cancellationToken);
        for (var i = 0; i < columns.Count; i++)
        {
            var c = columns[i];
            if (IdentityCapacityExclusionStore.Find(exclusions, serverId, c.DatabaseName, c.SchemaName, c.TableName, c.ColumnName) is { } exclusion)
                columns[i] = c with { Exclusion = exclusion };
        }
    }

    private static async Task<(Dictionary<string, DateTime> Scanned, List<IdentityColumnFact> Columns)> ReadScansAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases, DateTime start, DateTime end,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(ScanSql(databases));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        command.Parameters.Add(databases.Parameter());

        var scanned = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var columns = new List<IdentityColumnFact>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            ReadScanRow(reader, 0, scanned, columns);
        }

        return (scanned, columns);
    }

    /// <summary>One <see cref="ScanSql"/> row into the scanned databases and the columns. <paramref name="offset"/> is the ordinal of its first column (1 under the fleet read, which leads with the server id).</summary>
    private static void ReadScanRow(NpgsqlDataReader reader, int offset, Dictionary<string, DateTime> scanned, List<IdentityColumnFact> columns)
    {
        var database = reader.GetString(offset);
        var scannedAt = reader.GetDateTime(offset + 1);
        scanned[database] = scannedAt;
        if (reader.IsDBNull(offset + 4))
            return; // the marker alone: scanned, no column above 10 percent

        string? Text(int i) => reader.IsDBNull(offset + i) ? null : reader.GetString(offset + i);
        BigInteger? Big(int i) => reader.IsDBNull(offset + i) ? null : BigInteger.Parse(reader.GetString(offset + i), CultureInfo.InvariantCulture);
        columns.Add(new IdentityColumnFact(
            database, Text(2), Text(3), Text(4), Text(5), reader.IsDBNull(offset + 6) ? null : reader.GetInt32(offset + 6),
            Big(7), Big(8), Big(9), reader.IsDBNull(offset + 10) ? null : reader.GetDouble(offset + 10), scannedAt,
            Big(12), reader.IsDBNull(offset + 11) ? null : reader.GetDateTime(offset + 11)));
    }

    private static IdentityCapacityRead Assemble(
        Dictionary<string, DateTime> scanned, List<IdentityColumnFact> columns,
        List<IdentityNotYetScannedDatabase>? notYetScanned, List<IdentitySkippedDatabase>? skipped,
        (List<string> Omitted, List<string> Offline, DateTime? OfflineAsOf) gone) =>
        new(
            columns.OrderByDescending(c => c.PercentUsed ?? -1)
                .ThenBy(c => c.DatabaseName, StringComparer.Ordinal).ThenBy(c => c.SchemaName, StringComparer.Ordinal)
                .ThenBy(c => c.TableName, StringComparer.Ordinal).ThenBy(c => c.ColumnName, StringComparer.Ordinal).ToList(),
            scanned.OrderBy(d => FoldAscii(d.Key), StringComparer.Ordinal).ThenBy(d => d.Key, StringComparer.Ordinal).Select(d => new IdentityScannedDatabase(d.Key, d.Value)).ToList(),
            notYetScanned,
            skipped,
            gone.Omitted,
            gone.Offline,
            gone.OfflineAsOf);

    /// <summary>
    /// Lower-cases only A-Z (#7550). The SQL lists in the same card sort on <c>lower()</c>, which under a managed store's <c>LC_CTYPE C</c>
    /// folds only ASCII letters, so the scanned list folds the same way and a name that starts with a non-ASCII capital lands in one place in all three.
    /// </summary>
    private static string FoldAscii(string name) =>
        string.Create(name.Length, name, static (span, source) =>
        {
            for (var i = 0; i < source.Length; i++)
                span[i] = source[i] is >= 'A' and <= 'Z' ? (char)(source[i] + ('a' - 'A')) : source[i];
        });
}
