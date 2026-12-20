/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What a self-hosted PostgreSQL server is using on its own disk, and whether its WAL archiver is keeping up (#12096, #12097). One row per server per
/// snapshot. Two families of facts share the row because they share the failure: a failing <c>archive_command</c> piles WAL up in <c>pg_wal</c> until the
/// volume fills, so the backlog and the directory size are read together.
///
/// <para><b>Archiving</b> comes from <c>pg_stat_archiver</c> (readable by any role, every version) and the <c>.ready</c> files of
/// <c>pg_ls_archive_statusdir()</c> (PostgreSQL 12 and later, <c>pg_monitor</c>), which are the real backlog. <c>archive_mode</c> is stored with the row, so
/// the read can say "archiving is off" when it is, which is not the same as a healthy archiver.</para>
///
/// <para><b>Disk</b> is what PostgreSQL itself is using: <c>pg_ls_waldir()</c>, <c>pg_ls_tmpdir()</c> (the default tablespace's <c>pgsql_tmp</c>),
/// <c>pg_ls_logdir()</c> and <c>pg_tablespace_size()</c> per tablespace, measured at most once an hour per target (#12107) and carried onto the rows between. Free space on the volume is not in core PostgreSQL in any version, so nothing here
/// states it.</para>
///
/// <para><b>An unreadable part is NULL, never zero.</b> A directory function the monitoring login may not execute would raise 42501 and fail the whole row,
/// so each listing is a string handed to <c>query_to_xml</c> behind a <c>has_function_privilege</c> test inside a <c>CASE</c>, which PostgreSQL evaluates lazily, and the matching
/// <c>*_readable</c> flag says which it was (#12190: a listing written as a plain <c>FROM pg_ls_waldir()</c> is checked for EXECUTE when the plan starts, so even behind a
/// one-time filter it raised 42501 and no row was stored). The log directory is also gated on <c>logging_collector</c>: with it off the directory can be missing, and
/// <c>pg_ls_logdir()</c> raises 58P01 for a directory that legitimately does not exist (the same gate <see cref="PgDeadlocksCollector"/> keeps).</para>
///
/// <para><b>Aurora is out.</b> Aurora has no local <c>pg_wal</c> to fill and no archiver that means anything, so <see cref="AppliesTo"/> is false there and the
/// read answers not_collected with the engine as the reason. RDS stays in: its archiver and directories answer, and the flags say what the login can read.</para>
/// </summary>
public sealed class PgDiskUsageCollector : PostgresCollectorDefinitionBase<PgDiskUsageCollector.Row>
{
    public static PgDiskUsageCollector Instance { get; } = new();

    private PgDiskUsageCollector()
    {
    }

    /// <param name="ArchiveMode"><c>off</c>, <c>on</c> or <c>always</c>.</param>
    /// <param name="ArchiveReadyFiles">The <c>.ready</c> files waiting in <c>archive_status</c>, NULL when the login cannot list it.</param>
    /// <param name="Tablespaces">A JSON array of <c>{"name":..., "bytes":...}</c>, one entry per tablespace, NULL when the login may not size them. Measured at most once an
    /// hour per target (#12107) and carried onto the rows in between, so every stored row has them.</param>
    /// <param name="TablespaceMeasuredAt">The collection time of the run that measured <paramref name="Tablespaces"/>, NULL when they are not stored on this row.</param>
    /// <param name="BaseBackup">#12190: the newest <c>.backup</c> history file of <c>pg_wal</c> as the one JSON element <see cref="WithBaseBackup"/> adds to the stored <c>tablespaces</c> array
    /// (no store column of its own). Not a payload column: <see cref="WritePayload"/> merges it into <c>tablespaces</c>. NULL when the main statement did not return it.</param>
    public readonly record struct Row(
        string? ArchiveMode,
        long? ArchivedCount,
        long? FailedCount,
        DateTime? LastArchivedTime,
        string? LastFailedWal,
        DateTime? LastFailedTime,
        DateTime? ArchiverStatsReset,
        long? ArchiveReadyFiles,
        bool? ArchiveStatusReadable,
        long? WalDirBytes,
        long? WalDirFiles,
        bool? WalReadable,
        long? TempDirBytes,
        long? TempDirFiles,
        bool? TempReadable,
        long? LogDirBytes,
        long? LogDirFiles,
        bool? LogReadable,
        bool? LoggingCollector,
        string? Tablespaces,
        bool? TablespacesReadable,
        DateTime? TablespaceMeasuredAt,
        string? BaseBackup = null);

    /// <summary>The first major with <c>pg_ls_tmpdir()</c> and <c>pg_ls_archive_statusdir()</c>. <c>pg_ls_waldir()</c> and <c>pg_ls_logdir()</c> are older (PostgreSQL 10).</summary>
    internal const int DirectoryListingsMajorVersion = 12;

    /// <summary>The statement for a current server (PostgreSQL 12 and later), for the live test that runs it against a real one.</summary>
    internal static readonly string QueryText = BuildQueryText(DirectoryListingsMajorVersion);

    /// <summary>How often a target's tablespaces are sized (#12107). <c>pg_tablespace_size</c> stats every file of every relation in the tablespace, so it is most of this collector's
    /// time and grows with the relation count, while a tablespace's size moves slowly against a five-minute snapshot.</summary>
    internal static readonly TimeSpan TablespaceInterval = TimeSpan.FromHours(1);

    /* The last tablespace measurement of each target, kept in memory like PgDatabaseStatsCollector keeps its fill times: nothing stored is needed to know it, and the
       first run after a service start measures. The JSON is the whole array, so a row written between measurements is as complete as the one that measured. */
    private readonly ConcurrentDictionary<int, (DateTime MeasuredAt, string Json)> _tablespaces = new();

    /* The timestamps are converted with AT TIME ZONE 'UTC' for the reason PgReplicationSlotsCollector gives: a bare timestamptz reads as Kind=Utc, which the
       store's timestamp column refuses, and ::timestamp renders in the session's zone. The to_regprocedure lookups make a function that a server has but the
       login may not run read as "not readable" rather than raise.
       #12096: PostgreSQL resolves every function name at parse time, whatever CASE branch it sits in, so pg_ls_tmpdir() and pg_ls_archive_statusdir() (PostgreSQL 12)
       make the whole statement fail with 42883 on PostgreSQL 10 and 11 even behind the privilege test. Below 12 the two parts are a typed NULL with the readable
       flag false, and the rest of the row is stored. An unknown version (0) takes that shape too, the way the other version-gated collectors treat it. */
    internal static string BuildQueryText(int postgresMajorVersion)
    {
        var listings = postgresMajorVersion >= DirectoryListingsMajorVersion;
        var canArchive = listings
            ? "coalesce(pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('pg_catalog.pg_ls_archive_statusdir()')::oid, 'EXECUTE'), false)"
            : "false";
        var canTmp = listings
            ? "coalesce(pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('pg_catalog.pg_ls_tmpdir()')::oid, 'EXECUTE'), false)"
            : "false";
        /* #12190: PostgreSQL checks EXECUTE on a function when the plan starts, so a LATERAL listing behind a one-time filter on the privilege flag still raised 42501 for a login
           without the grant (pg_ls_archive_statusdir, pg_ls_waldir, pg_ls_tmpdir, pg_ls_logdir) and the whole row was lost. Each listing is now the text of a query run by
           query_to_xml, which executes under the calling login and only when its CASE branch is reached. A NULL column is left out of the XML, so a denied or absent
           value reads back as NULL. #12107: one listing per directory, the sum and the count from the same scan.
           The values are read back with substring() over the row's text, not xpath(): xpath() needs a server built with libxml and raises 0A000 without it, which would lose
           the whole row for a login that has the grant, while query_to_xml is core and its row format is fixed (PgStatementStatsCollector reads it the same way). A text column
           (a file name) is XML-escaped by query_to_xml, so it is unescaped here. */
        static string Read(string column, string type)
        {
            var raw = $"pg_catalog.substring(q.x::pg_catalog.text, '<{column}>([^<]+)</{column}>')";
            return type == "text"
                ? $"pg_catalog.replace(pg_catalog.replace(pg_catalog.replace({raw}, '&lt;', '<'), '&gt;', '>'), '&amp;', '&')"
                : $"{raw}::{type}";
        }

        static string Listing(string gate, string query, params (string Column, string Type)[] columns) =>
            "(SELECT " + string.Join(", ", columns.Select(c => Read(c.Column, c.Type) + " AS " + c.Column))
            + " FROM (SELECT CASE WHEN " + gate + " THEN pg_catalog.query_to_xml($q$" + query + "$q$, false, true, '') END AS x) AS q)";

        var readyFiles = listings
            ? Listing("p.can_archive", "SELECT count(*) AS n FROM pg_catalog.pg_ls_archive_statusdir() AS s WHERE s.name LIKE '%.ready'", ("n", "bigint"))
            : "NULL";
        var tmpJoin = listings
            ? "LEFT JOIN LATERAL " + Listing("p.can_tmp", "SELECT sum(t.size)::bigint AS bytes, count(*) AS files FROM pg_catalog.pg_ls_tmpdir() AS t", ("bytes", "bigint"), ("files", "bigint")) + " AS tmp ON true"
            : "";
        var tmpBytes = listings ? "coalesce(tmp.bytes, 0)" : "NULL";
        var tmpFiles = listings ? "tmp.files" : "NULL";
        var walJoin = "LEFT JOIN LATERAL " + Listing("p.can_wal",
            "SELECT sum(w.size)::bigint AS bytes, count(*) AS files, "
            + "to_char(max(w.modification) FILTER (WHERE w.name LIKE '%.backup') AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS backup_at, "
            + "(array_agg(w.name ORDER BY w.modification DESC, w.name DESC) FILTER (WHERE w.name LIKE '%.backup'))[1] AS backup_name FROM pg_catalog.pg_ls_waldir() AS w",
            ("bytes", "bigint"), ("files", "bigint"), ("backup_at", "text"), ("backup_name", "text")) + " AS w ON true";
        /* The WHERE repeats the logging_on test's question to the server, so this literal names log_directory itself: Lite.Tests' PgServerLogPathPinTests wants every SQL literal that
           lists the log directory to ask where it is, and the flag now sits in another statement of this method. */
        var logJoin = "LEFT JOIN LATERAL " + Listing("p.can_log AND p.logging_on",
            "SELECT sum(l.size)::bigint AS bytes, count(*) AS files FROM pg_catalog.pg_ls_logdir() AS l WHERE pg_catalog.current_setting('log_directory') <> ''",
            ("bytes", "bigint"), ("files", "bigint")) + " AS l ON true";

        return $@"
WITH priv AS
(
    SELECT
        {canArchive}                                                                                                                         AS can_archive,
        coalesce(pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('pg_catalog.pg_ls_waldir()')::oid, 'EXECUTE'), false)           AS can_wal,
        {canTmp}                                                                                                                             AS can_tmp,
        coalesce(pg_catalog.has_function_privilege(pg_catalog.to_regprocedure('pg_catalog.pg_ls_logdir()')::oid, 'EXECUTE'), false)          AS can_log,
        pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')                                                                  AS can_tablespaces,
        (pg_catalog.current_setting('logging_collector') = 'on' AND pg_catalog.current_setting('log_directory') <> '')                       AS logging_on
)
SELECT
    pg_catalog.current_setting('archive_mode')::text                                                        AS archive_mode,
    a.archived_count::bigint                                                                                AS archived_count,
    a.failed_count::bigint                                                                                  AS failed_count,
    (a.last_archived_time AT TIME ZONE 'UTC')                                                               AS last_archived_time,
    a.last_failed_wal::text                                                                                 AS last_failed_wal,
    (a.last_failed_time AT TIME ZONE 'UTC')                                                                 AS last_failed_time,
    (a.stats_reset AT TIME ZONE 'UTC')                                                                      AS archiver_stats_reset,
    CASE WHEN p.can_archive
         THEN {readyFiles} END::bigint AS archive_ready_files,
    p.can_archive                                                                                           AS archive_status_readable,
    CASE WHEN p.can_wal THEN coalesce(w.bytes, 0) END::bigint                                                  AS wal_dir_bytes,
    CASE WHEN p.can_wal THEN w.files END::bigint                                                               AS wal_dir_files,
    p.can_wal                                                                                               AS wal_readable,
    CASE WHEN p.can_tmp THEN {tmpBytes} END::bigint    AS temp_dir_bytes,
    CASE WHEN p.can_tmp THEN {tmpFiles} END::bigint                    AS temp_dir_files,
    p.can_tmp                                                                                               AS temp_readable,
    CASE WHEN p.can_log AND p.logging_on THEN coalesce(l.bytes, 0) END::bigint                                  AS log_dir_bytes,
    CASE WHEN p.can_log AND p.logging_on THEN l.files END::bigint                                               AS log_dir_files,
    p.can_log                                                                                               AS log_readable,
    p.logging_on                                                                                            AS logging_collector,
    p.can_tablespaces                                                                                       AS tablespaces_readable,
    jsonb_build_object('base_backup', CASE WHEN p.can_wal
        THEN jsonb_build_object('readable', true, 'name', w.backup_name,
                                'modified', w.backup_at)
        ELSE jsonb_build_object('readable', false) END)::text                                                 AS base_backup
FROM pg_catalog.pg_stat_archiver AS a
CROSS JOIN priv AS p
{walJoin}
{tmpJoin}
{logJoin}";
    }

    /// <summary>The tablespace sizes, the statement that is run at most once an hour per target (#12107). NULL when the login may not size them (the same <c>pg_read_all_stats</c> test the main statement reports).</summary>
    internal const string TablespaceQueryText = @"
SELECT CASE WHEN pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')
            THEN (SELECT coalesce(jsonb_agg(jsonb_build_object('name', ts.spcname, 'bytes', pg_catalog.pg_tablespace_size(ts.oid)) || CASE WHEN pg_catalog.pg_tablespace_location(ts.oid) <> '' THEN jsonb_build_object('location', pg_catalog.pg_tablespace_location(ts.oid)) ELSE '{}'::jsonb END ORDER BY ts.spcname), '[]'::jsonb)::text
                  FROM pg_catalog.pg_tablespace AS ts) END AS tablespaces";

    public override string Name => "pg_disk_usage";

    public override string TargetTable => "pg_disk_usage";

    /// <summary>A plain table on every store: one row per server per five minutes, so a hypertable would add nothing.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets (#12096).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Every PostgreSQL target but Aurora, which has no local WAL volume and no archiver to read (#12096).</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsAurora;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion));

    /// <summary>The tablespace statement, only when this target's last measurement is an hour old or more, or there is none (#12107).</summary>
    public override CollectorQuery? BuildSupplementalQuery(CollectorContext context) =>
        _tablespaces.TryGetValue(context.ServerId, out var last) && context.CollectionTime - last.MeasuredAt < TablespaceInterval
            ? null
            : new CollectorQuery(TablespaceQueryText);

    /// <summary>Keeps the sizes the tablespace statement returned and stamps them on the rows. A login that may not size tablespaces gets NULL back and keeps nothing.</summary>
    public override async ValueTask ApplySupplementalAsync(List<Row> rows, DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
        {
            return;
        }

        var measured = (context.CollectionTime, reader.GetString(0));
        _tablespaces[context.ServerId] = measured;
        FillTablespaces(rows, measured);
    }

    private static void FillTablespaces(List<Row> rows, (DateTime MeasuredAt, string Json) measured)
    {
        for (var i = 0; i < rows.Count; i++)
        {
            if (rows[i].TablespacesReadable == true)
            {
                rows[i] = rows[i] with { Tablespaces = measured.Json, TablespaceMeasuredAt = measured.MeasuredAt };
            }
        }
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("archive_mode", CollectorColumnType.Varchar),
        new CollectorColumn("archived_count", CollectorColumnType.BigInt),
        new CollectorColumn("failed_count", CollectorColumnType.BigInt),
        new CollectorColumn("last_archived_time", CollectorColumnType.Timestamp),
        new CollectorColumn("last_failed_wal", CollectorColumnType.Varchar),
        new CollectorColumn("last_failed_time", CollectorColumnType.Timestamp),
        new CollectorColumn("archiver_stats_reset", CollectorColumnType.Timestamp),
        new CollectorColumn("archive_ready_files", CollectorColumnType.BigInt),
        new CollectorColumn("archive_status_readable", CollectorColumnType.Boolean),
        new CollectorColumn("wal_dir_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("wal_dir_files", CollectorColumnType.BigInt),
        new CollectorColumn("wal_readable", CollectorColumnType.Boolean),
        new CollectorColumn("temp_dir_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("temp_dir_files", CollectorColumnType.BigInt),
        new CollectorColumn("temp_readable", CollectorColumnType.Boolean),
        new CollectorColumn("log_dir_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("log_dir_files", CollectorColumnType.BigInt),
        new CollectorColumn("log_readable", CollectorColumnType.Boolean),
        new CollectorColumn("logging_collector", CollectorColumnType.Boolean),
        new CollectorColumn("tablespaces", CollectorColumnType.Varchar),
        new CollectorColumn("tablespaces_readable", CollectorColumnType.Boolean),
        new CollectorColumn("tablespace_measured_at", CollectorColumnType.Timestamp),
    };

    /// <summary>
    /// #12190: the base-backup element goes into the <c>tablespaces</c> JSON the collector already writes, so the store needs no new column. It is one array element with the
    /// key <c>base_backup</c> and no <c>name</c>, which the readers that list tablespaces skip (every tablespace has a name). A login that may not size tablespaces has no array,
    /// so the element is the whole array. <paramref name="baseBackup"/> is the element's JSON object, NULL leaves <paramref name="tablespaces"/> as it is.
    /// </summary>
    internal static string? WithBaseBackup(string? tablespaces, string? baseBackup)
    {
        if (baseBackup is null)
        {
            return tablespaces;
        }

        var array = tablespaces is null ? new JsonArray() : (JsonNode.Parse(tablespaces) as JsonArray ?? new JsonArray());
        array.Add(JsonNode.Parse(baseBackup));
        return array.ToJsonString();
    }

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            bool? B(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : reader.GetDateTime(i);

            rows.Add(new Row(
                S(0), L(1), L(2), T(3), S(4), T(5), T(6), L(7), B(8), L(9), L(10), B(11),
                L(12), L(13), B(14), L(15), L(16), B(17), B(18), null, B(19), null, S(20)));
        }

        /* #12107: the last measurement goes on every row, so a row written between two measurements has the sizes too. The statement that measures again runs after this
           and replaces them. A measurement that failed leaves the older one, stamped with the time it was taken. */
        if (_tablespaces.TryGetValue(context.ServerId, out var kept))
        {
            FillTablespaces(rows, kept);
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas: the archiver counters are cumulative and the read differences two stored rows, so a stats reset stays visible. */
        writer
            .Value(row.ArchiveMode)
            .Value(row.ArchivedCount)
            .Value(row.FailedCount)
            .Value(row.LastArchivedTime)
            .Value(row.LastFailedWal)
            .Value(row.LastFailedTime)
            .Value(row.ArchiverStatsReset)
            .Value(row.ArchiveReadyFiles)
            .Value(row.ArchiveStatusReadable)
            .Value(row.WalDirBytes)
            .Value(row.WalDirFiles)
            .Value(row.WalReadable)
            .Value(row.TempDirBytes)
            .Value(row.TempDirFiles)
            .Value(row.TempReadable)
            .Value(row.LogDirBytes)
            .Value(row.LogDirFiles)
            .Value(row.LogReadable)
            .Value(row.LoggingCollector)
            .Value(WithBaseBackup(row.Tablespaces, row.BaseBackup))
            .Value(row.TablespacesReadable)
            .Value(row.TablespaceMeasuredAt);
    }
}
