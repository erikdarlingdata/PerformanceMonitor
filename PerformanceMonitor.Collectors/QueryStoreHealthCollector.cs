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
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-database Query Store health from <c>sys.database_query_store_options</c> (#2319): <c>actual_state</c> vs
/// <c>desired_state</c> (desired READ_WRITE with actual READ_ONLY after the storage cap hit, with
/// <c>readonly_reason</c> saying why), storage vs cap, cleanup settings and the runtime-stats interval length.
///
/// <para><b>Two execution shapes, one payload (#3764).</b> On-prem, RDS and Managed Instance list databases first,
/// then EXECUTE <c>[db].sys.sp_executesql</c> per database. Azure SQL DB resolves a three-part reference only when
/// the named database is the connection's current one, so there the host connects per database
/// (<see cref="RunsPerDatabase"/>) and <see cref="BuildQuery"/> runs the payload bare.
/// <see cref="BuildEnumerationQuery"/> returns null on Azure. Both shapes come from the single
/// <see cref="PayloadBody"/> (the on-prem wrapper only quote-doubles it).</para>
///
/// <para><b>Database set.</b> On the per-database branch the host owns the list: a registration naming a database
/// sweeps that one (#2220), a logical-server registration lists every online database from master, master
/// included. The on-prem list screens system databases out (<c>database_id > 4 OR database_id = 2</c>), and the
/// payload repeats that screen on <c>DB_ID()</c>. It is redundant on-prem and load-bearing on an Azure
/// logical-server registration.</para>
///
/// <para><b>No <c>is_query_store_on = 1</c> filter.</b> The view returns one row even when Query Store is off
/// (<c>actual_state_desc = 'OFF'</c>), so OFF is recorded as OFF and an absent row means "not collected".
/// <see cref="AppliesTo"/> gates on 2016+. <c>wait_stats_capture_mode_desc</c> arrived in SQL Server 2017, and a body
/// naming a missing column fails to compile for the whole database, so <see cref="HasWaitStatsCaptureMode"/> gates
/// the SELECT, the ordinal read and the stored NULL (the <see cref="DatabaseConfigCollector"/> idiom). #3796</para>
///
/// <para><b>Capture modes (#3796).</b> <c>query_capture_mode_desc</c> is stored verbatim so a reader can tell a
/// plan-churn factory (<c>ALL</c> on an ad-hoc workload) from <c>AUTO</c>. The 2019+ <c>capture_policy_*</c> knobs are
/// not collected. The clutter view (#3797) is the consumer.</para>
///
/// <para>Hourly, because <c>actual_state</c>, <c>readonly_reason</c> and <c>current_storage_size_mb</c> change by
/// themselves and an on-load snapshot would miss the cap-hit transition to READ_ONLY.</para>
/// </summary>
public sealed class QueryStoreHealthCollector : CollectorDefinitionBase<QueryStoreHealthCollector.Row>
{
    public static QueryStoreHealthCollector Instance { get; } = new();

    private QueryStoreHealthCollector()
    {
    }

    public sealed class Row
    {
        public string DbName { get; set; } = "";
        public string? ActualState { get; set; }
        public string? DesiredState { get; set; }
        public int ReadonlyReason { get; set; }
        public long CurrentStorageMb { get; set; }
        public long MaxStorageMb { get; set; }
        public string? SizeBasedCleanupMode { get; set; }
        public long StaleQueryThresholdDays { get; set; }
        public long MaxPlansPerQuery { get; set; }
        public long IntervalLengthMinutes { get; set; }

        /// <summary>V137 (#3796): <c>query_capture_mode_desc</c> verbatim — <c>ALL</c>, <c>AUTO</c>, <c>CUSTOM</c>
        /// or <c>NONE</c>. 2016+, so always selected; NULL only where the engine returned NULL.</summary>
        public string? QueryCaptureMode { get; set; }

        /// <summary>V137 (#3796): <c>wait_stats_capture_mode_desc</c> verbatim — <c>ON</c> or <c>OFF</c>. 2017+ (v14):
        /// NULL on a 2016 target, where the column does not exist and the SELECT never names it, and that
        /// NULL means "the engine cannot say", not OFF.</summary>
        public string? WaitStatsCaptureMode { get; set; }
    }

    private const string OnPremDatabaseListQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

" + NoDatabaseAccessNote.ScopeProjection + @"
FROM sys.databases AS d
LEFT JOIN sys.dm_hadr_database_replica_states AS drs
    ON d.database_id = drs.database_id
    AND drs.is_local = 1
WHERE (d.database_id > 4 OR d.database_id = 2)
AND   d.database_id < 32761
AND   d.name <> N'PerformanceMonitor'
" + DatabaseScopeFilter.VendorControlledDatabaseScreen + @"
AND   d.state_desc = N'ONLINE'
AND
(
    drs.database_id IS NULL          /*not in any AG*/
    OR drs.is_primary_replica = 1    /*primary replica*/
)
/*EXCLUSION_FILTER*/
ORDER BY d.name
OPTION(RECOMPILE);" + NoDatabaseAccessNote.ScopeResults;

    /// <summary>
    /// The per-database read, the one body both execution paths run (#3764). <see cref="BuildPerItemQuery"/>
    /// quote-doubles it to nest inside <c>[db].sys.sp_executesql N'...'</c> for on-prem, so both forms select the
    /// same reader ordinals in the same order. It returns one row always, except for a readable secondary replica
    /// (<c>readonly_reason</c> bit 8, #6252): the replica's READ_ONLY beside the primary's desired READ_WRITE would
    /// read as the storage-cap failure this collector exists to catch.
    ///
    /// <para>The <c>DB_ID()</c> screen carries the on-prem list's system-database predicate onto the row read (see the
    /// class remarks).</para>
    ///
    /// <para>The body is built, because its last column is version-gated (#3796): <see cref="PayloadBody"/> appends
    /// <c>wait_stats_capture_mode</c> as ordinal 10 only where <see cref="HasWaitStatsCaptureMode"/> allows. The ten
    /// ungated ordinals are this text, in <see cref="ReadRowsAsync"/>'s order.</para>
    /// </summary>
    private const string UngatedPayloadBodyText = @"
SELECT /* PerformanceMonitorLite */
    actual_state = PerformanceMonitorLite.actual_state_desc,
    desired_state = PerformanceMonitorLite.desired_state_desc,
    readonly_reason = PerformanceMonitorLite.readonly_reason,
    current_storage_size_mb = PerformanceMonitorLite.current_storage_size_mb,
    max_storage_size_mb = PerformanceMonitorLite.max_storage_size_mb,
    size_based_cleanup_mode = PerformanceMonitorLite.size_based_cleanup_mode_desc,
    stale_query_threshold_days = PerformanceMonitorLite.stale_query_threshold_days,
    max_plans_per_query = PerformanceMonitorLite.max_plans_per_query,
    interval_length_minutes = PerformanceMonitorLite.interval_length_minutes,
    query_capture_mode = PerformanceMonitorLite.query_capture_mode_desc";

    /// <summary>The 2017+ ordinal (#3796), appended to <see cref="UngatedPayloadBodyText"/> only where the
    /// engine has the column; see <see cref="HasWaitStatsCaptureMode"/>.</summary>
    private const string WaitStatsCaptureModeColumnText = @",
    wait_stats_capture_mode = PerformanceMonitorLite.wait_stats_capture_mode_desc";

    private const string PayloadBodyTailText = @"
FROM sys.database_query_store_options AS PerformanceMonitorLite
WHERE (DB_ID() > 4 OR DB_ID() = 2)
AND   PerformanceMonitorLite.readonly_reason & 8 = 0 /*#6252 (#1558): bit 8 = a readable secondary replica, the engine's flag for every kind (an availability group, a cloud read replica, a geo-secondary) where the HADR join in the list sees only the first. Its Query Store options are the primary's, replicated, so the row repeats the primary's health row. Skipped, not reported: a database with no health row reads as not collected. A storage-cap READ_ONLY has other bits (readonly_reason 65536) and still reports.*/
OPTION(RECOMPILE);";

    /// <summary>The per-database body for this target, shared by <see cref="BuildQuery"/> and <see cref="BuildPerItemQuery"/>.</summary>
    private static string PayloadBody(CollectorTargetInfo target) =>
        UngatedPayloadBodyText
        + (HasWaitStatsCaptureMode(target) ? WaitStatsCaptureModeColumnText : string.Empty)
        + PayloadBodyTailText;

    /// <summary>
    /// V137 (#3796): whether <c>sys.database_query_store_options.wait_stats_capture_mode_desc</c> exists. It arrived in
    /// SQL Server 2017 (v14), both Azure flavours have it, and an unknown version (0) is assumed newest like
    /// <see cref="AppliesTo"/>. A 2016 target stores NULL, which readers publish as "engine predates the option", never
    /// as OFF. It cannot be a <c>CASE</c> inside the SELECT: the column reference itself fails the compile.
    /// </summary>
    public static bool HasWaitStatsCaptureMode(CollectorTargetInfo target)
    {
        if (target is null)
        {
            throw new ArgumentNullException(nameof(target));
        }

        return target.MeetsMinimumVersion(14, unknownIsNewest: true);
    }

    /// <summary>
    /// Query Store shipped in SQL Server 2016 (v13). Without this gate a pre-2016 target errors once per database per
    /// hour. Same condition as QueryStoreCollector, so Lite and Darling skip identically. 0 = unknown = assume newest.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.MeetsMinimumVersion(13, unknownIsNewest: true);

    public override string Name => "query_store_health";

    public override string TargetTable => "query_store_health";

    /// <summary>The config snapshots' prefix is config_id/capture_time in Lite's schema; Darling mirrors it.</summary>
    public override string PrefixIdColumnName => "config_id";

    public override string PrefixTimeColumnName => "capture_time";

    /// <summary>
    /// Azure SQL DB only (#3764): the host opens one connection per database and drives <see cref="BuildQuery"/>.
    /// Every other target keeps the single connection and the enumeration/per-item pair.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /// <summary>
    /// The Azure SQL DB per-database query (#3764): the shared payload, bare, against the connection's current
    /// database. Throws on any other target rather than silently collecting master's catalog as the whole instance.
    /// </summary>
    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        if (!context.Target.IsAzureSqlDb)
        {
            throw new NotSupportedException("query_store_health enumerates databases on this target; BuildEnumerationQuery drives the cycle.");
        }

        return new CollectorQuery(PayloadBody(context.Target));
    }

    /// <summary>
    /// On-prem / RDS / Managed Instance only: list the online user databases the login can enter (AG-aware), then
    /// collect each through <see cref="BuildPerItemQuery"/>. Null on Azure SQL DB, which rejects the three-part
    /// reference the per-item query uses (#3764).
    /// </summary>
    public override CollectorQuery? BuildEnumerationQuery(CollectorContext context)
    {
        if (context.Target.IsAzureSqlDb)
        {
            return null;
        }

        /* #3477: the composed scope+exclusion predicate rides the same splice point the exclusion
           always used — the placeholder keeps its name because it marks WHERE the filter lands, and
           the composition (allow-list AND NOT excluded) is DatabaseScopeFilter's to state once. */
        var (exclusionClause, exclusionParameters) = DatabaseScopeFilter.BuildEnumerationPredicate(context, "d.name");
        var text = OnPremDatabaseListQueryText
            .Replace("/*EXCLUSION_FILTER*/", exclusionClause, StringComparison.Ordinal);

        return new CollectorQuery(text, exclusionParameters);
    }

    /// <summary>
    /// On-prem / RDS / Managed Instance: the same body <see cref="BuildQuery"/> runs on Azure, quote-doubled and nested
    /// inside <c>[db].sys.sp_executesql</c> so one connection reaches every database. Azure SQL DB rejects the
    /// three-part reference, so <see cref="RunsPerDatabase"/> routes around this method (#3764).
    /// </summary>
    public override CollectorQuery BuildPerItemQuery(string item, CollectorContext context)
    {
        /* Double single quotes so the body survives nesting inside [db].sys.sp_executesql N'...' */
        var escapedBody = PayloadBody(context.Target).Replace("'", "''", StringComparison.Ordinal);
        var escapedDbName = item.Replace("]", "]]", StringComparison.Ordinal);

        var text = $@"
EXECUTE [{escapedDbName}].sys.sp_executesql
    N'{escapedBody}'";

        return new CollectorQuery(text);
    }

    /// <summary>On-prem / RDS / MI: the enumerated item IS the database the per-item query ran in.</summary>
    public override ValueTask ReadItemAsync(string item, DbDataReader reader, List<Row> rows, CollectorContext context, CancellationToken cancellationToken)
        => new(ReadRowsAsync(item, reader, rows, HasWaitStatsCaptureMode(context.Target), cancellationToken));

    /// <summary>
    /// Azure SQL DB per-database path (#3764). The payload has no database_name column, so it comes from
    /// <see cref="CollectorContext.CurrentDatabaseName"/>. Same reader contract as the enumerated path.
    ///
    /// <para>Throws when the host left CurrentDatabaseName unset: rows under a blank database_name would be
    /// indistinguishable in the health surfaces and hide a READ_ONLY transition.</para>
    /// </summary>
    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var databaseName = context.CurrentDatabaseName;
        if (string.IsNullOrEmpty(databaseName))
        {
            throw new InvalidOperationException(
                "query_store_health rows read on the per-database path need CollectorContext.CurrentDatabaseName; the host must set it before reading.");
        }

        var rows = new List<Row>();
        await ReadRowsAsync(databaseName, reader, rows, HasWaitStatsCaptureMode(context.Target), cancellationToken);
        return rows;
    }

    /// <summary>
    /// The row loop both paths share. Ordinals 0-9 are always present. Ordinal 10 is read only when
    /// <paramref name="hasWaitStatsCaptureMode"/> says the SELECT carried it, so a 2016 target's
    /// <see cref="Row.WaitStatsCaptureMode"/> is NULL rather than an out-of-range read.
    /// </summary>
    private static async Task ReadRowsAsync(string databaseName, DbDataReader reader, List<Row> rows, bool hasWaitStatsCaptureMode, CancellationToken cancellationToken)
    {
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row
            {
                DbName = databaseName,
                ActualState = reader.IsDBNull(0) ? null : reader.GetString(0),
                DesiredState = reader.IsDBNull(1) ? null : reader.GetString(1),
                ReadonlyReason = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture),
                CurrentStorageMb = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture),
                MaxStorageMb = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture),
                SizeBasedCleanupMode = reader.IsDBNull(5) ? null : reader.GetString(5),
                StaleQueryThresholdDays = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6), CultureInfo.InvariantCulture),
                MaxPlansPerQuery = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7), CultureInfo.InvariantCulture),
                IntervalLengthMinutes = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8), CultureInfo.InvariantCulture),
                QueryCaptureMode = reader.IsDBNull(9) ? null : reader.GetString(9),
                WaitStatsCaptureMode = hasWaitStatsCaptureMode && !reader.IsDBNull(10) ? reader.GetString(10) : null,
            });
        }
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("actual_state", CollectorColumnType.Varchar),
        new CollectorColumn("desired_state", CollectorColumnType.Varchar),
        new CollectorColumn("readonly_reason", CollectorColumnType.Integer),
        new CollectorColumn("current_storage_size_mb", CollectorColumnType.BigInt),
        new CollectorColumn("max_storage_size_mb", CollectorColumnType.BigInt),
        new CollectorColumn("size_based_cleanup_mode", CollectorColumnType.Varchar),
        new CollectorColumn("stale_query_threshold_days", CollectorColumnType.BigInt),
        new CollectorColumn("max_plans_per_query", CollectorColumnType.BigInt),
        new CollectorColumn("interval_length_minutes", CollectorColumnType.BigInt),
        /* V137 / Lite v64 (#3796): the two capture modes, appended LAST in this order so the positional
           writers (Darling's binary COPY, Lite's appender) and an upgraded store's ALTER agree on where
           they sit. Nullable on both stores; wait_stats_capture_mode is NULL by construction on a 2016
           engine (HasWaitStatsCaptureMode). */
        new CollectorColumn("query_capture_mode", CollectorColumnType.Varchar),
        new CollectorColumn("wait_stats_capture_mode", CollectorColumnType.Varchar),
    };

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DbName)                    /* database_name VARCHAR */
            .Value(row.ActualState)               /* actual_state VARCHAR */
            .Value(row.DesiredState)              /* desired_state VARCHAR */
            .Value(row.ReadonlyReason)            /* readonly_reason INTEGER */
            .Value(row.CurrentStorageMb)          /* current_storage_size_mb BIGINT */
            .Value(row.MaxStorageMb)              /* max_storage_size_mb BIGINT */
            .Value(row.SizeBasedCleanupMode)      /* size_based_cleanup_mode VARCHAR */
            .Value(row.StaleQueryThresholdDays)   /* stale_query_threshold_days BIGINT */
            .Value(row.MaxPlansPerQuery)          /* max_plans_per_query BIGINT */
            .Value(row.IntervalLengthMinutes)     /* interval_length_minutes BIGINT */
            .Value(row.QueryCaptureMode)          /* query_capture_mode VARCHAR (V137, 2016+) */
            .Value(row.WaitStatsCaptureMode);     /* wait_stats_capture_mode VARCHAR (V137, 2017+; NULL where the engine predates it) */
    }
}
