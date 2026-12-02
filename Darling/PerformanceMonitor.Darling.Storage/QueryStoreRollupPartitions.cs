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
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The day partitions of the eight Query Store rollups (#10222). The compose group is <c>query_store_compose_stamp</c>,
/// <c>query_store_compose_fleet</c>, <c>query_store_top_hourly</c> and <c>query_store_hash_hourly</c>. The hourly clutter group is
/// <c>query_store_clutter_plan_hourly</c> and <c>query_store_clutter_collections_hourly</c>, the heatmap group is <c>query_heatmap_hourly</c> and the
/// host group is <c>query_stats_host_hourly</c>. Each table is written in time order, and removing every row below the retention floor by a DELETE would cost as much as the inserts did
/// (a delete record, a page image and a dead index entry per row, and a vacuum pass over
/// the same pages), so a day partition is dropped whole instead.
///
/// <para><b>Migration (V330).</b> Catalog-only and in the shape of V171: each table is renamed to <c>X_legacy</c>, an empty partitioned parent
/// <c>X</c> takes its name, and the legacy table is attached as <c>MINVALUE..MAXVALUE</c> with its indexes. An empty DEFAULT partition is created
/// beside it. No row is copied, moved or scanned, so the rung holds its locks for milliseconds whatever the table size. No table has an ON CONFLICT
/// arm, and every unique index (the hourly clutter, heatmap and host tables) already holds the partition key.</para>
///
/// <para><b>Background conversion.</b> Rows keep landing in the legacy table until day partitions take over, and a partition can only be dropped
/// whole, so the legacy table is bounded the way #5571 bounds the interval tables: <see cref="ConvertAsync"/> adds
/// <c>CHECK (time &lt; S) NOT VALID</c> (a brief lock), proves the old rows with a VALIDATE (a heap read under SHARE UPDATE EXCLUSIVE, which blocks
/// no writer) and promotes: DETACH, ATTACH as <c>MINVALUE..S</c> (no scan, the valid CHECK implies the bound) and the day partitions from S through
/// today plus <see cref="DaysAhead"/>, in one transaction under a <see cref="LockTimeoutSeconds"/> s lock timeout. S is <see cref="ArmDays"/> days after
/// today's midnight. Until the table is promoted the CHECK is a wall at S that refuses every insert at or after it, so a table that is still not
/// promoted with S closer than <see cref="ReArmWithin"/> is armed again, whether its CHECK is valid or not (a valid one costs a new VALIDATE), and a
/// VALIDATE never starts when S is closer than <see cref="ValidateGuard"/>. The VALIDATE runs only in the background loop
/// (<see cref="RunDelayedAsync"/>), never in the hourly tick, and a promotion that hits a lock timeout there is tried again
/// <see cref="PromoteRetries"/> times, <see cref="PromoteRetryDelay"/> apart. These are the interval tables' rules and settings.</para>
///
/// <para><b>Upkeep.</b> <see cref="CreateAheadAsync"/> creates the days through today plus <see cref="DaysAhead"/> with no holes, before each
/// tick's builds. A day the job missed is not an error: its rows land in the DEFAULT partition, and the next creation moves them into the new day
/// (create, move, attach) before the attach. <see cref="DropExpiredAsync"/> drops every partition whose upper bound is at or below the retention
/// floor, the legacy table included once S is at or below it. <see cref="DeleteBelowFloorAsync"/> removes by row only what a partition drop cannot:
/// the legacy table's rows below the floor while it exists, and the DEFAULT partition's. The background loop also runs the interval tables' ANALYZE
/// steps (<see cref="MaintainAsync"/>): the parent once a day and the day partition that holds the clock every hour.</para>
///
/// <para><b>Retention is a whole day.</b> The compose group's floor (<see cref="QueryStoreComposeStamp.FloorHour"/>) moves one hour per tick, and the
/// other groups' floor (<see cref="HorizonFloor"/>, the first whole hour inside the days raw is held) does too. A day
/// partition is dropped when the whole day is below it, so the day that contains the floor keeps its rows below the floor until the day ends, up to
/// 23 hours longer than a row delete kept them. No reader reaches those rows: a read trusts an hour only through its ledger rows
/// (<c>query_store_compose_stamp_hours</c> and <c>_built</c>, <c>query_store_clutter_hour_built</c>, <c>query_heatmap_hourly_built</c> and
/// <c>query_stats_host_hourly_built</c>), which the cleanup still removes at the floor. The hourly clutter, heatmap and host groups remove their
/// ledger rows in slices before they drop a partition (<see cref="DropExpiredAsync"/> runs once no slice is left), so a ledger row never names an
/// hour whose rows are gone.</para>
///
/// <para><b>No legacy-maximum guard.</b> The interval tables read the legacy table's newest <c>first_execution_time</c> before they arm
/// (<see cref="QueryStoreIntervalPartitions.ArmBoundFor"/>, #5589) because that column is a monitored target's clock, which can run ahead of
/// the store's. No column of these tables is a target's time: every partition key is the hour a build covers, and a build covers only an hour
/// that is closed on the builder's own clock. The compose planner builds an hour only once the store's clock is
/// <see cref="QueryStoreComposeStamp.BuildLag"/> past it (<c>query_store_compose_stamp</c> and <c>query_store_compose_fleet</c> hold the exact stamp
/// times inside that hour, <c>query_store_top_hourly</c> and <c>query_store_hash_hourly</c> the hour itself). The clutter, heatmap and host hourly
/// builders plan the hours up to the service's clock minus their grace and one hour (<c>query_store_clutter_plan_hourly</c> and
/// <c>query_store_clutter_collections_hourly</c> by <c>hour_utc</c>, <c>query_heatmap_hourly</c> and <c>query_stats_host_hourly</c> by <c>bucket</c>).
/// A row reaches S only if the builder's clock passes S, and S is at least <see cref="ReArmWithin"/> past the service's clock after every pass,
/// so the CHECK needs no wider bound than <see cref="ArmBound"/>.</para>
/// </summary>
public static class QueryStoreRollupPartitions
{
    /// <summary>The store schema version that partitions the eight tables (V330, #10222).</summary>
    public const int Version = 330;

    /// <summary>How far ahead of the clock the day partitions are created (today plus this many days).</summary>
    public const int DaysAhead = 3;

    /// <summary>The arm's bound S: this many whole days after today's UTC midnight.</summary>
    public const int ArmDays = 3;

    /// <summary>Arm the CHECK again, valid or not, once the table is still not promoted and S is closer than this.</summary>
    public static readonly TimeSpan ReArmWithin = TimeSpan.FromHours(12);

    /// <summary>The lock wait of every DDL step, in seconds.</summary>
    public const int LockTimeoutSeconds = 5;

    /// <summary>The validate's command deadline (a heap read of the legacy table), in seconds.</summary>
    public const int ValidateTimeoutSeconds = 7200;

    /// <summary>
    /// A VALIDATE never starts when S is closer than this: its deadline plus <see cref="ReArmWithin"/> (14 h). A VALIDATE that starts is over
    /// before the re-arm window opens, so no hourly pass queues its ACCESS EXCLUSIVE lock behind a running VALIDATE (a queued request stalls every
    /// insert for the whole lock wait), and the re-arm that follows a failed one is not racing S. The interval tables' rule (#5571).
    /// </summary>
    public static readonly TimeSpan ValidateGuard = TimeSpan.FromSeconds(ValidateTimeoutSeconds) + ReArmWithin;

    /// <summary>How many times a promotion that hit a lock timeout is tried again in one background pass: the interval tables' count.</summary>
    public const int PromoteRetries = QueryStoreIntervalPartitions.PromoteRetries;

    /// <summary>How far apart those tries are: the interval tables' delay.</summary>
    public static readonly TimeSpan PromoteRetryDelay = QueryStoreIntervalPartitions.PromoteRetryDelay;

    /// <summary>Deadline for the catalog reads and the short DDL, in seconds.</summary>
    public const int ShortTimeoutSeconds = 60;

    /// <summary>Deadline for moving one missed day's rows out of DEFAULT, in seconds.</summary>
    public const int DrainTimeoutSeconds = 600;

    /// <summary>How often the background loop runs the conversion steps again, until shutdown.</summary>
    public static readonly TimeSpan BackgroundInterval = TimeSpan.FromHours(1);

    /// <summary>What a step did.</summary>
    public enum StepOutcome
    {
        /// <summary>The step ran and changed something.</summary>
        Done,

        /// <summary>The step's goal already held.</summary>
        NothingToDo,

        /// <summary>A lock wait timed out or a deadlock was resolved against this step; run it again later.</summary>
        RetryLater,

        /// <summary>The store is not in a state the step applies to.</summary>
        NotReady,

        /// <summary>A precondition failed and the step rolled back and logged.</summary>
        Refused,

        /// <summary>A VALIDATE was not started because S is too close for it to finish safely; the CHECK is armed again first.</summary>
        ReArmFirst,
    }

    /// <summary>A step's outcome, a line for the log or a test, and a count (days created, partitions dropped).</summary>
    public readonly record struct StepResult(StepOutcome Outcome, string Detail, int Count = 0);

    /// <summary>
    /// The rollups that share one retention floor and one writer. A group's tick creates its tables' days ahead and drops its expired days, and
    /// the floors differ: <see cref="Compose"/> keeps <see cref="QueryStoreComposeStamp.FloorHour"/>, the others keep the first whole hour inside
    /// the days raw is held (<see cref="HorizonFloor"/>).
    /// </summary>
    public enum RollupGroup
    {
        /// <summary>The four compose rollups, written by <see cref="QueryStoreComposeStamp"/>.</summary>
        Compose,

        /// <summary>The two hourly clutter rollups, written by <see cref="QueryStoreClutterHourly"/>.</summary>
        Clutter,

        /// <summary>The heatmap's hourly cells, written by <see cref="QueryHeatmapHourly"/>.</summary>
        Heatmap,

        /// <summary>The host hourly rollup, written by <see cref="QueryStatsHostHourly"/>.</summary>
        Host,
    }

    /// <summary>One index of a rollup table: the legacy table keeps it under <c>Name_legacy</c>, and the parent's is created <c>ON ONLY</c> and attached to it.</summary>
    /// <param name="Name">The index's name inside <c>collect</c>.</param>
    /// <param name="Columns">The index's column list.</param>
    /// <param name="Unique">Whether the index is unique (its column list holds the table's partition key).</param>
    /// <param name="NullsNotDistinct">Whether two NULLs are one key (<c>NULLS NOT DISTINCT</c>, a unique index only).</param>
    public sealed record RollupIndex(string Name, string Columns, bool Unique = false, bool NullsNotDistinct = false)
    {
        /// <summary>The statement that creates the index on the partitioned parent <paramref name="table"/> without building anything.</summary>
        public string CreateOnOnlySql(string table) =>
            $"CREATE {(Unique ? "UNIQUE " : string.Empty)}INDEX {Name} ON ONLY collect.{table} ({Columns}){(NullsNotDistinct ? " NULLS NOT DISTINCT" : string.Empty)};";
    }

    /// <summary>One partitioned rollup table.</summary>
    /// <param name="Name">The table's name inside <c>collect</c>.</param>
    /// <param name="TimeColumn">The partition key: the column every write, read and cleanup of the table is bounded by.</param>
    /// <param name="Indexes">The table's indexes, each of which the legacy table keeps under its own name plus <c>_legacy</c>.</param>
    /// <param name="Group">The group that writes the table and sets its retention floor.</param>
    /// <param name="DayStorageOptions">The storage parameters each day partition, a day made by the DEFAULT drain, and the DEFAULT partition are created with, or null for none: the table's own tuning, set on each partition because a partitioned parent refuses storage parameters.</param>
    /// <param name="AnalyzeColumns">The column list of the parent's ANALYZE before PostgreSQL 18, or null for every column: the columns that a read of the parent groups, joins or filters on, so the ANALYZE that recurses into every day partition samples only those for the parent's inherited statistics. PostgreSQL 18 keeps <c>ANALYZE ONLY</c> over every column.</param>
    public sealed record RollupTable(
        string Name, string TimeColumn, IReadOnlyList<RollupIndex> Indexes, RollupGroup Group = RollupGroup.Compose, string? DayStorageOptions = null, string? AnalyzeColumns = null)
    {
        /// <summary>The schema every rollup table is in.</summary>
        public const string Schema = "collect";

        /// <summary>The storage clause of a day partition and of the DEFAULT partition, empty for a table that carries no tuning.</summary>
        public string DayStorageClause => string.IsNullOrEmpty(DayStorageOptions) ? string.Empty : $" WITH ({DayStorageOptions})";

        /// <summary>The parent, schema-qualified.</summary>
        public string Parent => $"{Schema}.{Name}";

        /// <summary>The renamed pre-partitioning table.</summary>
        public string Legacy => $"{Schema}.{Name}_legacy";

        /// <summary>The DEFAULT partition.</summary>
        public string Default => $"{Schema}.{Name}_default";

        /// <summary>The CHECK that bounds the legacy table.</summary>
        public string CheckName => $"ck_{Name}_legacy_before";

        /// <summary>The day partition's schema-qualified name for the day starting at <paramref name="day"/>.</summary>
        public string DayPartition(DateTime day)
        {
            var suffix = day.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
            return $"{Schema}.{Name}_p{suffix}";
        }

        /// <summary>
        /// The table as the interval tables' upkeep (<see cref="QueryStoreIntervalPartitions"/>) takes it. Every name that upkeep reads
        /// (<c>X_legacy</c>, <c>X_default</c>, the CHECK's name, the day partitions' bounds) is the same for a rollup, so the ANALYZE steps
        /// run on a rollup unchanged. <paramref name="retentionDays"/> is the horizon the interval record carries.
        /// </summary>
        public QueryStoreIntervalPartitions.IntervalTable AsIntervalTable(int retentionDays) => new(Name, retentionDays, AnalyzeColumns);
    }

    /// <summary>The early autovacuum trigger the compose tables carried before they were partitioned.</summary>
    private const string AutovacuumOptions = "autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 10000";

    /// <summary>The stamp-grain rollup, partitioned on its exact stamp time.</summary>
    public static readonly RollupTable Stamp = new(
        "query_store_compose_stamp", "collection_time", [new("ix_query_store_compose_stamp_time_server", "collection_time, server_id")],
        RollupGroup.Compose, AutovacuumOptions, "collection_time, server_id");

    /// <summary>The fleet rollup, partitioned on its exact stamp time.</summary>
    public static readonly RollupTable Fleet = new(
        "query_store_compose_fleet", "collection_time", [new("ix_query_store_compose_fleet_time", "collection_time")],
        RollupGroup.Compose, AutovacuumOptions, "collection_time, query_hash");

    /// <summary>The hourly summary of the statement list, partitioned on its hour.</summary>
    public static readonly RollupTable TopHourly = new(
        "query_store_top_hourly", "hour", [new("ix_query_store_top_hourly_hour_server", "hour, server_id")], RollupGroup.Compose, AnalyzeColumns: "hour, server_id");

    /// <summary>The narrow hourly source of the fleet tag roll-up, partitioned on its hour.</summary>
    public static readonly RollupTable HashHourly = new(
        "query_store_hash_hourly", "hour", [new("ix_query_store_hash_hourly_hour_server", "hour, server_id")], RollupGroup.Compose, AutovacuumOptions, "hour, server_id, query_hash");

    /// <summary>The hourly clutter plans, partitioned on their hour. The day partitions carry the insert tuning the table carried before.</summary>
    public static readonly RollupTable ClutterPlan = new(
        "query_store_clutter_plan_hourly", "hour_utc",
        [new("ux_query_store_clutter_plan_hourly", "server_id, hour_utc, database_name, query_id, plan_id", Unique: true, NullsNotDistinct: true)],
        RollupGroup.Clutter, PgTableTuning.InsertTuningOptions, "server_id, hour_utc, database_name");

    /// <summary>The hourly clutter collection counts, partitioned on their hour.</summary>
    public static readonly RollupTable ClutterCollections = new(
        "query_store_clutter_collections_hourly", "hour_utc",
        [new("ux_query_store_clutter_collections_hourly", "server_id, hour_utc, database_name", Unique: true, NullsNotDistinct: true)],
        RollupGroup.Clutter, AnalyzeColumns: "server_id, hour_utc, database_name");

    /// <summary>The Query Heatmap's hourly cells, partitioned on their hour.</summary>
    public static readonly RollupTable Heatmap = new(
        "query_heatmap_hourly", "bucket",
        [
            new("ux_query_heatmap_hourly", "server_id, metric, database_name, bucket, time_bin, bucket_index", Unique: true, NullsNotDistinct: true),
            new("idx_query_heatmap_hourly_hour", "server_id, bucket"),
        ],
        RollupGroup.Heatmap, AnalyzeColumns: "server_id, bucket, metric, database_name");

    /// <summary>The hourly host rollup of <c>query_stats</c>, partitioned on its hour.</summary>
    public static readonly RollupTable HostHourly = new(
        "query_stats_host_hourly", "bucket",
        [new("ux_query_stats_host_hourly", "server_id, bucket, database_name, query_hash, host_object_name", Unique: true, NullsNotDistinct: true)],
        RollupGroup.Host, AnalyzeColumns: "server_id, bucket, database_name");

    /// <summary>The eight tables, in the order the steps run them.</summary>
    public static readonly IReadOnlyList<RollupTable> All = new[] { Stamp, Fleet, TopHourly, HashHourly, ClutterPlan, ClutterCollections, Heatmap, HostHourly };

    /// <summary>The tables of one group, in the order of <see cref="All"/>.</summary>
    public static IReadOnlyList<RollupTable> InGroup(RollupGroup group) => All.Where(table => table.Group == group).ToArray();

    /// <summary>What the catalogs say about one table.</summary>
    public sealed record State(
        char? ParentKind, bool LegacyExists, bool CheckPresent, bool CheckValid, DateTime? CheckBound, bool LegacyUnbounded)
    {
        /// <summary>True when the parent is a partitioned table (relkind <c>p</c>).</summary>
        public bool ParentIsPartitioned => ParentKind == 'p';
    }

    // ---------------------------------------------------------------------------------------------------------------
    // The migration text
    // ---------------------------------------------------------------------------------------------------------------

    /// <summary>
    /// The body of the V330 rung, plain literal DDL after token substitution (the data-moving census reads the shipped text). Every statement
    /// is catalog-only. A table that is already partitioned, or does not exist, is skipped, so a re-run is a no-op. The parent is built
    /// <c>LIKE</c> the live table, so the column order is the live attnum order that the positional writers use. The parent's index is made
    /// <c>ON ONLY</c> and attached to the legacy table's, never built.
    /// </summary>
    internal static string MigrationBodySql { get; } = BuildMigrationBodySql();

    private static string BuildMigrationBodySql()
    {
        const string template = @"
DO $rung$
BEGIN
    IF (SELECT c.relkind FROM pg_class c WHERE c.oid = to_regclass('collect.__TABLE__')) IS DISTINCT FROM 'r' THEN
        RETURN;
    END IF;

    ALTER TABLE collect.__TABLE__ RENAME TO __TABLE___legacy;
__RENAMES__
    CREATE TABLE collect.__TABLE__ (LIKE collect.__TABLE___legacy INCLUDING DEFAULTS INCLUDING STORAGE)
        PARTITION BY RANGE (__COLUMN__);
    ALTER TABLE collect.__TABLE__ ATTACH PARTITION collect.__TABLE___legacy FOR VALUES FROM (MINVALUE) TO (MAXVALUE);
__ATTACHES__
    CREATE TABLE collect.__TABLE___default PARTITION OF collect.__TABLE__ DEFAULT__STORAGE__;
END
$rung$;";

        const string renameTemplate = @"    IF to_regclass('collect.__INDEX__') IS NOT NULL THEN
        ALTER INDEX collect.__INDEX__ RENAME TO __INDEX___legacy;
    END IF;
";

        const string attachTemplate = @"
    IF to_regclass('collect.__INDEX___legacy') IS NOT NULL THEN
        __CREATE__
        ALTER INDEX collect.__INDEX__ ATTACH PARTITION collect.__INDEX___legacy;
    END IF;
";

        return string.Concat(All.Select(table => template
            .Replace("__RENAMES__", string.Concat(table.Indexes.Select(index => renameTemplate.Replace("__INDEX__", index.Name, StringComparison.Ordinal))), StringComparison.Ordinal)
            .Replace(
                "__ATTACHES__",
                string.Concat(table.Indexes.Select(index => attachTemplate
                    .Replace("__CREATE__", index.CreateOnOnlySql(table.Name), StringComparison.Ordinal)
                    .Replace("__INDEX__", index.Name, StringComparison.Ordinal))),
                StringComparison.Ordinal)
            .Replace("__STORAGE__", table.DayStorageClause, StringComparison.Ordinal)
            .Replace("__COLUMN__", table.TimeColumn, StringComparison.Ordinal)
            .Replace("__TABLE__", table.Name, StringComparison.Ordinal)));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Pure helpers
    // ---------------------------------------------------------------------------------------------------------------

    /// <summary>S: today's UTC midnight plus <see cref="ArmDays"/> days.</summary>
    public static DateTime ArmBound(DateTime utcNow) => QueryStoreIntervalPartitions.DayStart(utcNow).AddDays(ArmDays);

    /// <summary>
    /// The retention floor of the hourly clutter, heatmap and host groups: the first whole hour inside <paramref name="horizonDays"/> of
    /// <paramref name="utcNow"/>, the same hour their sliced prunes remove the ledger rows below.
    /// </summary>
    public static DateTime HorizonFloor(DateTime utcNow, int horizonDays) => QueryHeatmapHourly.HorizonCutoff(utcNow, horizonDays);

    /// <summary>Whether an armed CHECK that is not valid should be dropped and added again with a new S: its S is closer than <see cref="ReArmWithin"/>.</summary>
    public static bool ShouldReArm(DateTime checkBound, DateTime utcNow) =>
        checkBound - DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified) < ReArmWithin;

    /// <summary>Whether a VALIDATE may start: S is at least <see cref="ValidateGuard"/> away.</summary>
    public static bool CanStartValidate(DateTime checkBound, DateTime utcNow) =>
        checkBound - DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified) >= ValidateGuard;

    /// <summary>The CHECK's S read back from <c>pg_get_constraintdef</c> text for <paramref name="table"/>'s time column, or null.</summary>
    public static DateTime? ParseCheckBound(RollupTable table, string? constraintDefinition)
    {
        ArgumentNullException.ThrowIfNull(table);
        if (string.IsNullOrEmpty(constraintDefinition))
        {
            return null;
        }

        var match = Regex.Match(
            constraintDefinition,
            @"\b" + Regex.Escape(table.TimeColumn) + @"\s*<\s*'(?<ts>[^']+)'",
            RegexOptions.CultureInvariant);
        return match.Success
            && DateTime.TryParseExact(match.Groups["ts"].Value, "yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture, DateTimeStyles.None, out var bound)
            ? bound
            : null;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // SQL
    // ---------------------------------------------------------------------------------------------------------------

    /* One read of the whole decision: $1 parent, $2 legacy, $3 the CHECK's name. Every name is bound. */
    internal const string StateSql = @"
SELECT
    (SELECT c.relkind::text FROM pg_class AS c WHERE c.oid = to_regclass($1)) AS parent_kind,
    to_regclass($2) IS NOT NULL AS legacy_exists,
    (SELECT pg_get_constraintdef(k.oid) FROM pg_constraint AS k WHERE k.conrelid = to_regclass($2) AND k.conname = $3) AS check_def,
    (SELECT k.convalidated FROM pg_constraint AS k WHERE k.conrelid = to_regclass($2) AND k.conname = $3) AS check_valid,
    (SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class AS c WHERE c.oid = to_regclass($2)) AS legacy_bound;";

    private static string LockTimeoutSql => LockTimeoutFor(TimeSpan.FromSeconds(LockTimeoutSeconds));

    private static string LockTimeoutFor(TimeSpan timeout) => $"SET LOCAL lock_timeout = '{(long)timeout.TotalMilliseconds}ms';";

    internal static string AddCheckSql(RollupTable table, DateTime s) =>
        $"ALTER TABLE {table.Legacy} ADD CONSTRAINT {table.CheckName} CHECK ({table.TimeColumn} < '{QueryStoreIntervalPartitions.Literal(s)}'::timestamp) NOT VALID;";

    internal static string DropCheckSql(RollupTable table) =>
        $"ALTER TABLE {table.Legacy} DROP CONSTRAINT IF EXISTS {table.CheckName};";

    internal static string ValidateSql(RollupTable table) =>
        $"ALTER TABLE {table.Legacy} VALIDATE CONSTRAINT {table.CheckName};";

    internal static string CreateDaySql(RollupTable table, DateTime day) =>
        $"CREATE TABLE {table.DayPartition(day)} PARTITION OF {table.Parent} "
        + $"FOR VALUES FROM ('{QueryStoreIntervalPartitions.Literal(day)}') TO ('{QueryStoreIntervalPartitions.Literal(day.AddDays(1))}'){table.DayStorageClause};";

    internal static string DayRangeWhereSql(RollupTable table, DateTime day) =>
        $"{table.TimeColumn} >= '{QueryStoreIntervalPartitions.Literal(day)}'::timestamp AND {table.TimeColumn} < '{QueryStoreIntervalPartitions.Literal(day.AddDays(1))}'::timestamp";

    // ---------------------------------------------------------------------------------------------------------------
    // Connection steps
    // ---------------------------------------------------------------------------------------------------------------

    private static bool IsLockContention(Exception ex) =>
        ex is PostgresException pg && (pg.SqlState == PostgresErrorCodes.LockNotAvailable || pg.SqlState == PostgresErrorCodes.DeadlockDetected);

    /* The object a statement creates already exists: a competing pass did the step first. */
    private static bool IsAlreadyDone(PostgresException ex) =>
        ex.SqlState == PostgresErrorCodes.DuplicateTable || ex.SqlState == PostgresErrorCodes.DuplicateObject;

    /// <summary>
    /// A test seam: a delegate set in a test's own async flow, awaited with the step's cancellation token at each named point of the upkeep:
    /// <c>upkeep-lock-reply</c> (the server's answer to the upkeep lock request is read, granted or not), <c>arm</c>, <c>validate</c>, <c>promote</c>
    /// (each inside its transaction, before the statement that does the work), <c>create</c> (inside a day's transaction, before the probe of DEFAULT),
    /// <c>create-day</c> (the probe found no DEFAULT row of the day, before the CREATE), <c>drain-before-attach</c> (the day's rows are moved out of
    /// DEFAULT, before the ATTACH), <c>drop</c> (inside the DROP's transaction, before the statement), <c>analyze</c>, <c>current partition analyze</c>
    /// and <c>closed partition vacuum</c> (before the interval tables' ANALYZE step, the current partition's VACUUM (ANALYZE) and the closed
    /// partition's). Production code never sets it, so each point costs one read of an unset slot.
    /// </summary>
    internal static readonly AsyncLocal<Func<string, CancellationToken, Task>?> StepSeam = new();

    private static Task AtAsync(string point, CancellationToken cancellationToken) =>
        StepSeam.Value is { } seam ? seam(point, cancellationToken) : Task.CompletedTask;

    private static async Task ExecuteAsync(
        NpgsqlConnection connection, string sql, int timeoutSeconds, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = timeoutSeconds };
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static NpgsqlParameter Text(string value) => new() { NpgsqlDbType = NpgsqlDbType.Text, Value = value };

    /// <summary>Reads the catalogs for one table. <paramref name="connection"/> must be open.</summary>
    public static async Task<State> ReadStateAsync(
        NpgsqlConnection connection, RollupTable table, CancellationToken cancellationToken, NpgsqlTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(table);
        await using var command = new NpgsqlCommand(StateSql, connection, transaction) { CommandTimeout = ShortTimeoutSeconds };
        command.Parameters.Add(Text(table.Parent));
        command.Parameters.Add(Text(table.Legacy));
        command.Parameters.Add(Text(table.CheckName));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);

        char? kind = reader.IsDBNull(0) ? null : reader.GetString(0)[0];
        var checkPresent = !reader.IsDBNull(2);
        var checkValid = !reader.IsDBNull(3) && reader.GetBoolean(3);
        DateTime? checkBound = checkPresent ? ParseCheckBound(table, reader.GetString(2)) : null;
        var legacyUnbounded = !reader.IsDBNull(4)
            && QueryStoreIntervalPartitions.TryParsePartitionBound(reader.GetString(4), out _, out _, out _, out var upperUnbounded)
            && upperUnbounded;
        return new State(kind, reader.GetBoolean(1), checkPresent, checkValid, checkBound, legacyUnbounded);
    }

    /// <summary>Every partition directly under the parent.</summary>
    public static async Task<IReadOnlyList<QueryStoreIntervalPartitions.PartitionInfo>> ReadPartitionsAsync(
        NpgsqlConnection connection, RollupTable table, CancellationToken cancellationToken, NpgsqlTransaction? transaction = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(table);
        var partitions = new List<QueryStoreIntervalPartitions.PartitionInfo>();
        await using var command = new NpgsqlCommand(QueryStoreIntervalPartitions.PartitionsSql, connection, transaction) { CommandTimeout = ShortTimeoutSeconds };
        command.Parameters.Add(Text(table.Parent));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!reader.IsDBNull(1)
                && QueryStoreIntervalPartitions.TryParsePartitionBound(reader.GetString(1), out var isDefault, out var lower, out var upper, out var upperUnbounded))
            {
                partitions.Add(new QueryStoreIntervalPartitions.PartitionInfo(reader.GetString(0), isDefault, lower, upper, upperUnbounded));
            }
        }

        return partitions;
    }

    /// <summary>
    /// Bounds the legacy table, proves the bound and promotes it, the way the interval tables do (<see cref="QueryStoreIntervalPartitions"/>,
    /// #5571). The hourly tick calls it with <paramref name="validate"/> false, as <c>ConvergeUnpromotedAsync</c>: arm when there is no CHECK,
    /// arm again when the CHECK is not valid and S is closer than <see cref="ReArmWithin"/>, one promotion of a valid CHECK, and, when the table
    /// is still not promoted and S is closer than <see cref="ReArmWithin"/>, arm again whether the CHECK is valid or not (a valid one costs a
    /// new VALIDATE). Until the table is promoted the CHECK is the only thing between a row at or after S and a refused insert, so a promotion
    /// that waited out its lock, was refused or failed never leaves S behind the clock. The background loop calls it with
    /// <paramref name="validate"/> true, as <c>RunPromotionAsync</c>: the same, plus the VALIDATE (never started when S is closer than
    /// <see cref="ValidateGuard"/>), a lock timeout of the promotion retried <see cref="PromoteRetries"/> times <paramref name="promoteRetryDelay"/>
    /// apart, and one ANALYZE of the parent after the promotion. A table with no unbounded legacy partition returns
    /// <see cref="StepOutcome.NothingToDo"/>.
    /// </summary>
    public static Task<StepResult> ConvertAsync(
        NpgsqlConnection connection, RollupTable table, DateTime utcNow, bool validate, ILogger logger, CancellationToken cancellationToken) =>
        ConvertAsync(connection, table, utcNow, validate, logger, PromoteRetryDelay, TimeSpan.FromSeconds(LockTimeoutSeconds), cancellationToken);

    internal static async Task<StepResult> ConvertAsync(
        NpgsqlConnection connection,
        RollupTable table,
        DateTime utcNow,
        bool validate,
        ILogger logger,
        TimeSpan promoteRetryDelay,
        TimeSpan promoteLockTimeout,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(logger);
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.ParentIsPartitioned)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not a partitioned table yet");
        }

        if (!state.LegacyUnbounded)
        {
            return new StepResult(StepOutcome.NothingToDo, "already promoted");
        }

        var arm = !state.CheckPresent
            || !state.CheckBound.HasValue
            || (!state.CheckValid && ShouldReArm(state.CheckBound.Value, utcNow));
        if (arm)
        {
            var armed = await ArmAsync(connection, table, utcNow, state.CheckPresent, logger, cancellationToken).ConfigureAwait(false);
            if (armed.Outcome != StepOutcome.Done)
            {
                return armed;
            }

            state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        }

        if (!state.CheckValid)
        {
            if (!validate)
            {
                return new StepResult(StepOutcome.NothingToDo, "armed; the background validate proves it");
            }

            if (!state.CheckBound.HasValue)
            {
                return new StepResult(StepOutcome.NotReady, "the legacy bound could not be read");
            }

            if (!CanStartValidate(state.CheckBound.Value, utcNow))
            {
                return new StepResult(
                    StepOutcome.ReArmFirst,
                    $"the bound {QueryStoreIntervalPartitions.Literal(state.CheckBound.Value)} is too close for a validate to finish: re-arm first");
            }

            var validated = await ValidateAsync(connection, table, logger, cancellationToken).ConfigureAwait(false);
            if (validated.Outcome != StepOutcome.Done)
            {
                return validated;
            }
        }

        StepResult promote;
        try
        {
            promote = await PromoteWithRetriesAsync(
                connection, table, utcNow, validate ? PromoteRetries : 0, promoteRetryDelay, promoteLockTimeout, logger, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A promotion that fails for any reason but a lock wait must not skip the re-arm below: at S a valid CHECK refuses every current row. */
            logger.LogWarning(
                "Query Store rollup table {Table}: the promotion failed ({Message}); the CHECK is armed again if S is close, and the next pass tries again.",
                table.Parent, ex.Message);
            promote = new StepResult(StepOutcome.Refused, $"the promotion failed: {ex.Message}");
        }

        if (promote.Outcome == StepOutcome.Done)
        {
            if (validate)
            {
                await AnalyzeParentAfterPromotionAsync(connection, table, logger, cancellationToken).ConfigureAwait(false);
            }

            return promote;
        }

        if (promote.Outcome == StepOutcome.NothingToDo)
        {
            return promote;
        }

        /* Not promoted: a lock wait, a refusal, an error, or a bound that changed under the lock. Read the CHECK again, because the arm above or a
           concurrent pass may have moved it, and arm it again, valid or not, when S is closer than ReArmWithin. */
        var current = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (current.LegacyUnbounded && current.CheckBound.HasValue && ShouldReArm(current.CheckBound.Value, utcNow))
        {
            var rearmed = await ArmAsync(connection, table, utcNow, current.CheckPresent, logger, cancellationToken).ConfigureAwait(false);
            if (rearmed.Outcome == StepOutcome.Done)
            {
                return rearmed;
            }
        }

        return promote;
    }

    /* Promotion attempts: one try plus up to `retries` more, `delay` apart, while the step ends in a lock wait. */
    private static async Task<StepResult> PromoteWithRetriesAsync(
        NpgsqlConnection connection,
        RollupTable table,
        DateTime utcNow,
        int retries,
        TimeSpan delay,
        TimeSpan lockTimeout,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        StepResult promote = default;
        for (var attempt = 0; attempt <= retries; attempt++)
        {
            promote = await PromoteAsync(connection, table, utcNow, lockTimeout, logger, cancellationToken).ConfigureAwait(false);
            if (promote.Outcome != StepOutcome.RetryLater)
            {
                break;
            }

            if (attempt < retries)
            {
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }

        return promote;
    }

    /* The parent's statistics exist only when an ANALYZE writes them (autovacuum never analyzes a partitioned table), so the promotion is
       followed by one, on the interval tables' machinery. A failure is logged: the daily ANALYZE of the background loop retries it. */
    private static async Task AnalyzeParentAfterPromotionAsync(
        NpgsqlConnection connection, RollupTable table, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            await QueryStoreIntervalPartitions.AnalyzeAsync(connection, table.AsIntervalTable(QueryStoreIntervalPartitions.WideHorizonDays), logger, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(
                "Query Store rollup table {Table}: analyzing the parent after the promotion failed ({Message}); the daily ANALYZE retries.",
                table.Parent, ex.Message);
        }
    }

    private static async Task<StepResult> ArmAsync(
        NpgsqlConnection connection, RollupTable table, DateTime utcNow, bool reArm, ILogger logger, CancellationToken cancellationToken)
    {
        var s = ArmBound(utcNow);
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await AtAsync("arm", cancellationToken).ConfigureAwait(false);
            if (reArm)
            {
                await ExecuteAsync(connection, DropCheckSql(table), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            }

            await ExecuteAsync(connection, AddCheckSql(table, s), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation("Query Store rollup table {Table}: arming the legacy bound hit a lock wait; the next pass retries.", table.Parent);
            return new StepResult(StepOutcome.RetryLater, "lock wait");
        }

        logger.LogInformation("Query Store rollup table {Table}: armed the legacy bound S = {Bound:O}.", table.Parent, s);
        return new StepResult(StepOutcome.Done, $"{(reArm ? "re-armed" : "armed")} at {QueryStoreIntervalPartitions.Literal(s)}", 1);
    }

    /// <summary>How long the client waits for the VALIDATE beyond the server's <c>statement_timeout</c>, in seconds: the server's cancel (57014) arrives first, so a timeout is always reported as one.</summary>
    internal const int ValidateClientMarginSeconds = QueryStoreIntervalPartitions.ValidateClientMarginSeconds;

    private static Task<StepResult> ValidateAsync(
        NpgsqlConnection connection, RollupTable table, ILogger logger, CancellationToken cancellationToken) =>
        ValidateAsync(connection, table, logger, ValidateTimeoutSeconds, cancellationToken);

    /* The VALIDATE runs under SET LOCAL statement_timeout of timeoutSeconds. The server's cancel at that limit (57014) is a timeout of the step: the transaction
       rolls back, the NOT VALID bound stays armed and the next pass tries again, so it is reported as a retry and not as a failed step. */
    internal static async Task<StepResult> ValidateAsync(
        NpgsqlConnection connection, RollupTable table, ILogger logger, int timeoutSeconds, CancellationToken cancellationToken)
    {
        var watch = Stopwatch.StartNew();
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(
                connection, $"SET LOCAL statement_timeout = '{timeoutSeconds}s';", ShortTimeoutSeconds, transaction, cancellationToken)
                .ConfigureAwait(false);
            await AtAsync("validate", cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, ValidateSql(table), timeoutSeconds + ValidateClientMarginSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation("Query Store rollup table {Table}: validating the legacy bound hit a lock wait; the background loop retries.", table.Parent);
            return new StepResult(StepOutcome.RetryLater, "lock wait");
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.QueryCanceled)
        {
            logger.LogWarning(
                "Query Store rollup table {Table}: validating the legacy bound of {Legacy} timed out after {Seconds} s; the bound stays armed and the background loop tries again on its next pass.",
                table.Parent, table.Legacy, timeoutSeconds);
            return new StepResult(StepOutcome.RetryLater, $"validate timed out after {timeoutSeconds} s");
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.CheckViolation)
        {
            /* A row at or after S: do not leave a CHECK armed that can never validate. The next pass arms again. */
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, DropCheckSql(table), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            logger.LogWarning("Query Store rollup table {Table}: {Legacy} holds a row at or after the legacy bound, so the bound was dropped and is armed again next pass.", table.Parent, table.Legacy);
            return new StepResult(StepOutcome.Refused, "a legacy row is at or after the bound");
        }

        logger.LogInformation("Query Store rollup table {Table}: validated the legacy bound in {Seconds:F1}s.", table.Parent, watch.Elapsed.TotalSeconds);
        return new StepResult(StepOutcome.Done, "validated");
    }

    private static async Task<StepResult> PromoteAsync(
        NpgsqlConnection connection, RollupTable table, DateTime utcNow, TimeSpan lockTimeout, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutFor(lockTimeout), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, $"LOCK TABLE {table.Parent} IN ACCESS EXCLUSIVE MODE;", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await AtAsync("promote", cancellationToken).ConfigureAwait(false);

            var locked =await ReadStateAsync(connection, table, cancellationToken, transaction).ConfigureAwait(false);
            if (!locked.LegacyUnbounded)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                return new StepResult(StepOutcome.NothingToDo, "already promoted");
            }

            if (!locked.CheckValid || !locked.CheckBound.HasValue)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                return new StepResult(StepOutcome.NotReady, "the legacy bound is not valid yet");
            }

            /* An index of the parent without a valid child on the legacy table would be built on the whole legacy heap by the re-attach. */
            var missing = new List<string>();
            await using (var probe = new NpgsqlCommand(QueryStoreIntervalPartitions.MissingLegacyChildSql, connection, transaction) { CommandTimeout = ShortTimeoutSeconds })
            {
                probe.Parameters.Add(Text(table.Parent));
                probe.Parameters.Add(Text(table.Legacy));
                await using var reader = await probe.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    missing.Add(reader.GetString(0));
                }
            }

            if (missing.Count > 0)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                logger.LogWarning(
                    "Query Store rollup table {Table}: not promoted, {Legacy} has no valid copy of {Indexes}; the re-attach would build it over the whole table.",
                    table.Parent, table.Legacy, string.Join(", ", missing));
                return new StepResult(StepOutcome.Refused, "a parent index has no legacy child");
            }

            var s = locked.CheckBound.Value;
            await ExecuteAsync(connection, $"ALTER TABLE {table.Parent} DETACH PARTITION {table.Legacy};", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(
                connection,
                $"ALTER TABLE {table.Parent} ATTACH PARTITION {table.Legacy} FOR VALUES FROM (MINVALUE) TO ('{QueryStoreIntervalPartitions.Literal(s)}');",
                ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            var days = QueryStoreIntervalPartitions.PromotionDays(s, utcNow);
            foreach (var day in days)
            {
                await ExecuteAsync(connection, CreateDaySql(table, day), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            logger.LogInformation("Query Store rollup table {Table}: promoted, {Legacy} holds rows below {Bound:O}, {Days} day partition(s) created.", table.Parent, table.Legacy, s, days.Count);
            return new StepResult(StepOutcome.Done, $"promoted at {QueryStoreIntervalPartitions.Literal(s)}", days.Count);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation("Query Store rollup table {Table}: the promotion hit a lock wait and rolled back; it is tried again.", table.Parent);
            return new StepResult(StepOutcome.RetryLater, "lock wait");
        }
    }

    /// <summary>
    /// Creates the day partitions from the newest bound through today plus <see cref="DaysAhead"/>, with no holes. A day that has rows in the
    /// DEFAULT partition (a day the job missed) is created standalone, takes those rows, and is attached, so the attach finds DEFAULT empty of the day.
    /// A writer's row for the day that reaches DEFAULT after the move and before the attach (or after the probe and before the create) fails the
    /// default partition's check with 23514: the day's transaction rolls back whole and the result is <see cref="StepOutcome.RetryLater"/>, so the next
    /// pass drains the day again. A table with an unbounded legacy partition is not ready.
    /// </summary>
    public static async Task<StepResult> CreateAheadAsync(
        NpgsqlConnection connection, RollupTable table, DateTime utcNow, int retentionDays, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(logger);
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.ParentIsPartitioned || state.LegacyUnbounded)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not promoted yet");
        }

        var partitions = await ReadPartitionsAsync(connection, table, cancellationToken).ConfigureAwait(false);
        var hasDefault = partitions.Any(p => p.IsDefault);
        var created = 0;
        foreach (var day in QueryStoreIntervalPartitions.CreateAheadDays(QueryStoreIntervalPartitions.NewestUpper(partitions), utcNow, retentionDays))
        {
            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await AtAsync("create", cancellationToken).ConfigureAwait(false);
                var drain = false;
                if (hasDefault)
                {
                    await using var probe = new NpgsqlCommand(
                        $"SELECT EXISTS (SELECT 1 FROM {table.Default} WHERE {DayRangeWhereSql(table, day)});", connection, transaction) { CommandTimeout = ShortTimeoutSeconds };
                    drain = (bool)(await probe.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
                }

                if (drain)
                {
                    var name = table.DayPartition(day);
                    await ExecuteAsync(connection, $"CREATE TABLE {name} (LIKE {table.Parent} INCLUDING DEFAULTS INCLUDING STORAGE){table.DayStorageClause};", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                    await ExecuteAsync(
                        connection,
                        $"WITH moved AS (DELETE FROM {table.Default} WHERE {DayRangeWhereSql(table, day)} RETURNING *) INSERT INTO {name} SELECT * FROM moved;",
                        DrainTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                    await AtAsync("drain-before-attach", cancellationToken).ConfigureAwait(false);
                    await ExecuteAsync(
                        connection,
                        $"ALTER TABLE {table.Parent} ATTACH PARTITION {name} FOR VALUES FROM ('{QueryStoreIntervalPartitions.Literal(day)}') TO ('{QueryStoreIntervalPartitions.Literal(day.AddDays(1))}');",
                        DrainTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await AtAsync("create-day", cancellationToken).ConfigureAwait(false);
                    await ExecuteAsync(connection, CreateDaySql(table, day), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                created++;
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                logger.LogInformation("Query Store rollup table {Table}: creating the day {Day:yyyy-MM-dd} hit a lock wait; the next pass retries.", table.Parent, day);
                return new StepResult(StepOutcome.RetryLater, "lock wait", created);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.CheckViolation)
            {
                /* The day is not a partition until it is created or attached, so a writer's row for it lands in DEFAULT. A row committed after the probe or the
                   DELETE and before the CREATE or the ATTACH is in the default partition's check scan, which fails with 23514. The day's transaction rolls
                   back whole (the standalone table, the moved rows and the row that arrived all stay where they were), so the next pass drains the day again. */
                logger.LogWarning(
                    "Query Store rollup table {Table}: a row for the day {Day:yyyy-MM-dd} reached the DEFAULT partition while the day was being created, so the day's transaction was rolled back; the next pass drains it again.",
                    table.Parent, day);
                return new StepResult(StepOutcome.RetryLater, $"a row of {day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)} reached the DEFAULT partition during its creation", created);
            }
            catch (PostgresException ex) when (IsAlreadyDone(ex))
            {
                /* A pass that does not take the upkeep lock (an older build) made the day between the read of the partitions and this statement. */
                logger.LogInformation("Query Store rollup table {Table}: the day {Day:yyyy-MM-dd} already exists; a competing pass created it.", table.Parent, day);
            }
        }

        return created == 0
            ? new StepResult(StepOutcome.NothingToDo, "the days ahead exist")
            : new StepResult(StepOutcome.Done, $"{created} day partition(s) created", created);
    }

    /// <summary>
    /// Drops every partition whose upper bound is at or below <paramref name="floor"/>: a whole expired day, and the legacy table once its bound is
    /// at or below it. DEFAULT and an unbounded legacy table are never dropped, and the day that contains the floor is kept whole. The read of the
    /// partitions waits behind a lock another session holds on the parent (a promote holds ACCESS EXCLUSIVE on it until its commit), so it runs under
    /// the same <see cref="LockTimeoutSeconds"/> s lock timeout as each DROP, and a lock timeout or a deadlock on either is
    /// <see cref="StepOutcome.RetryLater"/>, not a fault.
    /// </summary>
    public static Task<StepResult> DropExpiredAsync(
        NpgsqlConnection connection, RollupTable table, DateTime floor, ILogger logger, CancellationToken cancellationToken) =>
        DropExpiredAsync(connection, table, floor, logger, TimeSpan.FromSeconds(LockTimeoutSeconds), cancellationToken);

    internal static async Task<StepResult> DropExpiredAsync(
        NpgsqlConnection connection, RollupTable table, DateTime floor, ILogger logger, TimeSpan readLockTimeout, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(logger);
        IReadOnlyList<QueryStoreIntervalPartitions.PartitionInfo> partitions;
        try
        {
            await using var read = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutFor(readLockTimeout), ShortTimeoutSeconds, read, cancellationToken).ConfigureAwait(false);
            partitions = await ReadPartitionsAsync(connection, table, cancellationToken, read).ConfigureAwait(false);
            await read.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation("Query Store rollup table {Table}: reading its partitions to drop the expired ones hit a lock wait; the next pass retries.", table.Parent);
            return new StepResult(StepOutcome.RetryLater, "lock wait", 0);
        }

        var dropped = 0;
        foreach (var partition in QueryStoreIntervalPartitions.ExpiredPartitions(partitions, floor))
        {
            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await using (var relationLock = new NpgsqlCommand(DropLockSql, connection, transaction) { CommandTimeout = ShortTimeoutSeconds })
                {
                    relationLock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = RelationLockClass });
                    relationLock.Parameters.Add(Text(table.Parent));
                    await relationLock.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                /* V331 (#10222): the hours of a dropped fleet partition lose their stored fleet row count in the same transaction. No ledger pair moves when a
                   partition drops, so the count's seq guard cannot see the rows go, and the retention cleanup removes the hours rows only afterwards. */
                if (string.Equals(table.Name, Fleet.Name, StringComparison.Ordinal))
                {
                    await using var clearCount = new NpgsqlCommand(QueryStoreComposeFleetRows.ClearRangeSql, connection, transaction) { CommandTimeout = ShortTimeoutSeconds };
                    clearCount.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (object?)partition.Lower ?? DBNull.Value });
                    clearCount.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = partition.Upper.GetValueOrDefault() });
                    await clearCount.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await AtAsync("drop", cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, $"DROP TABLE IF EXISTS {partition.Name};", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                dropped++;
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                logger.LogInformation("Query Store rollup table {Table}: dropping {Partition} hit a lock wait; the next pass retries.", table.Parent, partition.Name);
                return new StepResult(StepOutcome.RetryLater, "lock wait", dropped);
            }
        }

        return dropped == 0
            ? new StepResult(StepOutcome.NothingToDo, "no partition is wholly below the floor")
            : new StepResult(StepOutcome.Done, $"{dropped} partition(s) dropped", dropped);
    }

    /// <summary>
    /// <see cref="DropExpiredAsync(NpgsqlConnection, RollupTable, DateTime, ILogger, CancellationToken)"/> for each of <paramref name="tables"/>,
    /// each failure-isolated and logged. A hourly writer's prune calls it once its sliced delete has no slice left, so the ledger rows of the
    /// hours in the dropped days are already gone. Only cancellation propagates.
    /// </summary>
    public static async Task<IReadOnlyList<StepResult>> DropExpiredAsync(
        NpgsqlConnection connection, IReadOnlyList<RollupTable> tables, DateTime floor, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(logger);
        var results = new List<StepResult>();
        foreach (var table in tables)
        {
            results.Add(await TryStepAsync(table, "drop expired", () => DropExpiredAsync(connection, table, floor, logger, cancellationToken), logger).ConfigureAwait(false));
        }

        return results;
    }

    /// <summary>
    /// One slice of an hourly writer's prune for <paramref name="table"/>: removes by row the rows of the servers in <paramref name="serverIds"/>
    /// whose time is in <c>[from, to)</c> from every relation <see cref="RowDeleteTargetsAsync"/> names, inside the caller's transaction. The
    /// predicate leads with <c>server_id</c> so each relation reads a range of its index. A day partition is not a target: it is dropped whole by
    /// <see cref="DropExpiredAsync(NpgsqlConnection, IReadOnlyList{RollupTable}, DateTime, ILogger, CancellationToken)"/> once the slices have
    /// cleared the ledger. Returns the rows removed.
    /// </summary>
    public static async Task<long> DeleteSliceAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, RollupTable table, int[] serverIds, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(serverIds);
        long removed = 0;
        foreach (var target in await RowDeleteTargetsAsync(connection, transaction, table, cancellationToken).ConfigureAwait(false))
        {
            await using var delete = new NpgsqlCommand(
                $"DELETE FROM {target} WHERE server_id = ANY($1::integer[]) AND {table.TimeColumn} >= $2::timestamp AND {table.TimeColumn} < $3::timestamp;",
                connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = serverIds });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(from, DateTimeKind.Unspecified) });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(to, DateTimeKind.Unspecified) });
            removed += await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return removed;
    }

    /// <summary>
    /// Removes by row the compose rollups' rows below <paramref name="floor"/> that a partition drop cannot remove, inside the caller's
    /// transaction. See <see cref="DeleteBelowFloorAsync(NpgsqlConnection, NpgsqlTransaction, IReadOnlyList{RollupTable}, DateTime, int, CancellationToken)"/>.
    /// </summary>
    public static Task<long> DeleteBelowFloorAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime floor, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        DeleteBelowFloorAsync(connection, transaction, InGroup(RollupGroup.Compose), floor, commandTimeoutSeconds, cancellationToken);

    /// <summary>The row delete of one relation <see cref="RowDeleteTargetsAsync"/> names: every row whose <paramref name="timeColumn"/> is below <c>$1</c>, the retention floor.
    /// It deletes by the floor and not by the hours the ledger returned, so a row of an hour that a build before V221 retired without deleting its rows still goes after a roll forward.</summary>
    internal static string DeleteBelowFloorSql(string target, string timeColumn) => $"DELETE FROM {target} WHERE {timeColumn} < $1;";

    /// <summary>
    /// Removes by row the rows of <paramref name="tables"/> below <paramref name="floor"/> that a partition drop cannot remove, inside the caller's
    /// transaction: the legacy table's and the DEFAULT partition's, while they exist. A day partition is never row-deleted. A table that is still a
    /// plain table (a store that has not run V330) is deleted from directly. Returns the rows removed.
    /// </summary>
    public static async Task<long> DeleteBelowFloorAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, IReadOnlyList<RollupTable> tables, DateTime floor, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(tables);
        long removed = 0;
        foreach (var table in tables)
        {
            foreach (var target in await RowDeleteTargetsAsync(connection, transaction, table, cancellationToken).ConfigureAwait(false))
            {
                await using var delete = new NpgsqlCommand(DeleteBelowFloorSql(target, table.TimeColumn), connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
                removed += await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        return removed;
    }

    /// <summary>
    /// The relations a retention delete removes <paramref name="table"/>'s rows from by row, inside the caller's transaction: the legacy table
    /// and the DEFAULT partition of a partitioned parent, while they exist (a day partition is dropped whole, never row-deleted), or the table
    /// itself when it is still a plain table. Nothing for a table the store does not have. The sliced prunes of the hourly tables delete by
    /// slice from these relations, so no slice reads a day partition.
    /// </summary>
    public static async Task<IReadOnlyList<string>> RowDeleteTargetsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, RollupTable table, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(table);

        /* The probes below and the deletes that follow them are not one atomic step, so the transaction holds the table's relation lock shared
           until it ends. The DROP of the legacy table takes it exclusive, so a drop in flight is waited out and a drop that comes later waits for
           this transaction, and no delete here names a relation that a drop removed between its probe and its DELETE. */
        await using (var relationLock = new NpgsqlCommand(RowDeleteLockSql, connection, transaction) { CommandTimeout = ShortTimeoutSeconds })
        {
            relationLock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = RelationLockClass });
            relationLock.Parameters.Add(Text(table.Parent));
            await relationLock.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        string? kind;
        await using (var probe = new NpgsqlCommand("SELECT c.relkind::text FROM pg_class AS c WHERE c.oid = to_regclass($1);", connection, transaction) { CommandTimeout = ShortTimeoutSeconds })
        {
            probe.Parameters.Add(Text(table.Parent));
            kind = (string?)await probe.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        }

        if (kind is null)
        {
            return [];
        }

        if (kind != "p")
        {
            return [table.Parent];
        }

        var targets = new List<string>();
        foreach (var target in new[] { table.Legacy, table.Default })
        {
            await using var exists = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL;", connection, transaction) { CommandTimeout = ShortTimeoutSeconds };
            exists.Parameters.Add(Text(target));
            if ((bool)(await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!)
            {
                targets.Add(target);
            }
        }

        return targets;
    }

    /// <summary>
    /// One maintenance pass over the compose group: <see cref="MaintainAsync(NpgsqlConnection, IReadOnlyList{RollupTable}, DateTime, DateTime?, int, ILogger, bool, CancellationToken)"/>
    /// with the group's retention floor, <see cref="QueryStoreComposeStamp.FloorHour"/>, as the drop floor.
    /// </summary>
    public static Task<IReadOnlyList<StepResult>> MaintainAsync(
        NpgsqlConnection connection, DateTime utcNow, int retentionDays, ILogger logger, bool validate, CancellationToken cancellationToken) =>
        MaintainAsync(
            connection, InGroup(RollupGroup.Compose), utcNow, QueryStoreComposeStamp.FloorHour(utcNow, retentionDays), retentionDays, logger, validate, cancellationToken);

    /// <summary>
    /// One maintenance pass over <paramref name="tables"/>: convert (<paramref name="validate"/> allows the VALIDATE), create ahead, drop expired
    /// at <paramref name="dropFloor"/> (no drop step when it is null: the hourly clutter, heatmap and host groups drop in their own prune, after
    /// the ledger rows of the expired hours are removed), and, on
    /// the background pass (<paramref name="validate"/> true), the interval tables' upkeep steps (#5571, #5594, #7353): the parent's daily
    /// ANALYZE, the ANALYZE of each day partition that changed since its own last ANALYZE
    /// (<see cref="QueryStoreIntervalPartitions.AnalyzeRollupIfDueAsync"/>), and the hourly <c>VACUUM</c> of the day partition that holds <paramref name="utcNow"/>, with
    /// <c>ANALYZE</c> when it was never analyzed or its changes since reach its own analyze threshold (an ANALYZE sets no all-visible
    /// bit, so an index-only scan of an insert-only partition would fetch every row's heap page until a VACUUM ran, and the vacuum runs outside a
    /// transaction block, <see cref="QueryStoreIntervalPartitions.VacuumCurrentPartitionAsync"/>), followed by the vacuum of the day that
    /// closed for the rows of its last hour, which also analyzes it once (<see cref="QueryStoreIntervalPartitions.VacuumClosedPartitionAsync"/>). Autovacuum never analyzes a
    /// partitioned parent, and a new day's partition can wait a day for its first analyze, so without them the planner reads the parent and
    /// today's partition on stale or missing statistics. Before any table's convert the pass also analyzes every parent that holds no inherited statistics, promoted or not
    /// (<see cref="QueryStoreIntervalPartitions.AnalyzeIfUnanalyzedAsync"/>), so a VALIDATE that runs for hours never delays a parent's first
    /// statistics. These run through <see cref="QueryStoreIntervalPartitions"/> and keep its rules: a lock wait below half of
    /// <c>deadlock_timeout</c>, no lock request while <c>pg_stat_progress_vacuum</c> or <c>pg_stat_progress_analyze</c> shows a worker on the
    /// target, and no ANALYZE by a role that may not run it. Each step of each table is failure-isolated and logged, a lock wait is not an error,
    /// and only cancellation propagates.
    /// </summary>
    public static async Task<IReadOnlyList<StepResult>> MaintainAsync(
        NpgsqlConnection connection, IReadOnlyList<RollupTable> tables, DateTime utcNow, DateTime? dropFloor, int retentionDays, ILogger logger, bool validate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(logger);
        var results = new List<StepResult>();
        if (validate)
        {
            results.AddRange(await AnalyzeUnanalyzedParentsAsync(connection, tables, utcNow, retentionDays, logger, cancellationToken).ConfigureAwait(false));
        }

        results.AddRange(await MaintainAsync(connection, tables, () => utcNow, dropFloor, retentionDays, logger, validate, cancellationToken).ConfigureAwait(false));
        return results;
    }

    /// <summary>
    /// <see cref="MaintainAsync(NpgsqlConnection, IReadOnlyList{RollupTable}, DateTime, DateTime?, int, ILogger, bool, CancellationToken)"/> with the
    /// time read from <paramref name="clock"/> once for each table, when its upkeep lock is held. One table's VALIDATE can run for
    /// <see cref="ValidateTimeoutSeconds"/> and a pass over eight tables can run for hours, so a table that waits behind the others judges
    /// <see cref="CanStartValidate"/>, <see cref="ShouldReArm"/> and its days ahead on the time its own steps start. <paramref name="dropFloor"/> is
    /// computed by the caller once for the pass: a floor from an earlier reading is never later than the current one, so it can only keep a partition longer.
    /// The first analyze of the parents runs before this method, in the overload above and in <see cref="RunPassAsync"/>.
    /// </summary>
    internal static async Task<IReadOnlyList<StepResult>> MaintainAsync(
        NpgsqlConnection connection, IReadOnlyList<RollupTable> tables, Func<DateTime> clock, DateTime? dropFloor, int retentionDays, ILogger logger, bool validate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(logger);
        var results = new List<StepResult>();
        foreach (var table in tables)
        {
            /* The hourly tick and the background loop (and a second service on the same store) both run this pass, so a table's steps run under a
               session advisory lock. A pass that finds it held skips the table and leaves it to the pass that holds it: every step is idempotent
               and the next pass retries. The request is inside the try: a token that fires after the server granted the lock and before the reply
               is read ends the request with an exception while the session holds the lock, so every way out of the request but the server's
               answer that another session holds it runs the release. */
            var mayHoldLock = true;
            try
            {
                if (!await TryTakeUpkeepLockAsync(connection, table, cancellationToken).ConfigureAwait(false))
                {
                    mayHoldLock = false;
                    logger.LogInformation("Query Store rollup table {Table}: another pass holds its upkeep; the next pass retries it.", table.Parent);
                    results.Add(new StepResult(StepOutcome.RetryLater, "another pass holds the upkeep of the table"));
                    continue;
                }

                var utcNow = clock();
                results.Add(await TryStepAsync(table, "convert", () => ConvertAsync(connection, table, utcNow, validate, logger, cancellationToken), logger).ConfigureAwait(false));
                results.Add(await TryStepAsync(table, "create ahead", () => CreateAheadAsync(connection, table, utcNow, retentionDays, logger, cancellationToken), logger).ConfigureAwait(false));
                if (dropFloor is { } floor)
                {
                    results.Add(await TryStepAsync(table, "drop expired", () => DropExpiredAsync(connection, table, floor, logger, cancellationToken), logger).ConfigureAwait(false));
                }

                if (validate)
                {
                    var interval = table.AsIntervalTable(retentionDays);
                    results.Add(await TryStepAsync(
                        table,
                        "analyze",
                        async () =>
                        {
                            await AtAsync("analyze", cancellationToken).ConfigureAwait(false);
                            return FromInterval(await QueryStoreIntervalPartitions.AnalyzeRollupIfDueAsync(connection, interval, utcNow, logger, cancellationToken).ConfigureAwait(false));
                        },
                        logger).ConfigureAwait(false));
                    results.Add(await TryStepAsync(
                        table,
                        "current partition analyze",
                        async () =>
                        {
                            await AtAsync("current partition analyze", cancellationToken).ConfigureAwait(false);
                            return FromInterval(await QueryStoreIntervalPartitions.VacuumCurrentPartitionAsync(connection, interval, utcNow, logger, cancellationToken).ConfigureAwait(false));
                        },
                        logger).ConfigureAwait(false));
                    results.Add(await TryStepAsync(
                        table,
                        "closed partition vacuum",
                        async () =>
                        {
                            await AtAsync("closed partition vacuum", cancellationToken).ConfigureAwait(false);
                            return FromInterval(await QueryStoreIntervalPartitions.VacuumClosedPartitionAsync(connection, interval, utcNow, logger, cancellationToken).ConfigureAwait(false));
                        },
                        logger).ConfigureAwait(false));
                }
            }
            finally
            {
                if (mayHoldLock)
                {
                    await ReleaseUpkeepLockAsync(connection, table).ConfigureAwait(false);
                }
            }
        }

        return results;
    }

    /* A parent has statistics only once an ANALYZE of it has written them (autovacuum never analyzes a partitioned table), and the daily ANALYZE of
       an unpromoted table waits for the promotion, so a parent that V330 made would plan on defaults above its scans (a grouping, a join) until its
       own convert is done. The background pass analyzes every parent that has none before the first table's convert, because one table's VALIDATE
       can run for hours and no parent waits behind another's. The ANALYZE holds no upkeep lock: it is idempotent, and a lock that a DDL step of
       another pass holds ends it in a lock timeout, which is a retry on the next pass. */
    internal static async Task<IReadOnlyList<StepResult>> AnalyzeUnanalyzedParentsAsync(
        NpgsqlConnection connection, IReadOnlyList<RollupTable> tables, DateTime utcNow, int retentionDays, ILogger logger, CancellationToken cancellationToken)
    {
        var results = new List<StepResult>();
        foreach (var table in tables)
        {
            var interval = table.AsIntervalTable(retentionDays);
            results.Add(await TryStepAsync(
                table, "first analyze", async () => FromInterval(await QueryStoreIntervalPartitions.AnalyzeIfUnanalyzedAsync(connection, interval, utcNow, logger, cancellationToken).ConfigureAwait(false)), logger).ConfigureAwait(false));
        }

        return results;
    }

    /// <summary>The first key of the session advisory lock one table's upkeep pass holds. The second key is <c>hashtext</c> of the table's schema-qualified name.</summary>
    internal const int UpkeepLockClass = 5582174;

    /// <summary>The first key of the transaction advisory lock that orders the row deletes of a table's retention against the DROP of its partitions. The second key is <c>hashtext</c> of the table's schema-qualified name.</summary>
    internal const int RelationLockClass = 5582175;

    /// <summary>What a partition DROP takes inside its transaction (exclusive): <c>$1</c> is <see cref="RelationLockClass"/>, <c>$2</c> the table's schema-qualified name.</summary>
    internal const string DropLockSql = "SELECT pg_advisory_xact_lock($1::integer, hashtext($2));";

    /// <summary>What a row delete of the retention takes inside its transaction (shared), with the same parameters as <see cref="DropLockSql"/>.</summary>
    internal const string RowDeleteLockSql = "SELECT pg_advisory_xact_lock_shared($1::integer, hashtext($2));";

    /// <summary>Takes the upkeep lock of one table without waiting: <c>$1</c> is <see cref="UpkeepLockClass"/>, <c>$2</c> the table's schema-qualified name.</summary>
    internal const string TryUpkeepLockSql = "SELECT pg_try_advisory_lock($1::integer, hashtext($2));";

    /// <summary>Releases the upkeep lock of one table, with the same parameters as <see cref="TryUpkeepLockSql"/>.</summary>
    internal const string ReleaseUpkeepLockSql = "SELECT pg_advisory_unlock($1::integer, hashtext($2));";

    private static async Task<bool> TryTakeUpkeepLockAsync(NpgsqlConnection connection, RollupTable table, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(TryUpkeepLockSql, connection) { CommandTimeout = ShortTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = UpkeepLockClass });
        command.Parameters.Add(Text(table.Parent));
        var granted = (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
        await AtAsync("upkeep-lock-reply", cancellationToken).ConfigureAwait(false);
        return granted;
    }

    /* Runs after cancellation too, so it takes no token. A connection that broke ends its session, and the session's locks end with it. */
    private static async Task ReleaseUpkeepLockAsync(NpgsqlConnection connection, RollupTable table)
    {
        try
        {
            await using var command = new NpgsqlCommand(ReleaseUpkeepLockSql, connection) { CommandTimeout = ShortTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = UpkeepLockClass });
            command.Parameters.Add(Text(table.Parent));
            await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            /* The connection is gone. */
        }
    }

    /* The interval upkeep's result in this class's own terms. The switch names every member of the interval enum and has no catch-all arm, so a
       member added there without a case here is compiler error CS8509 (warnings are errors in this build) and never a run-time failure inside a
       step. CS8524, the warning for a value that has no name, stays off for this one switch: the enum's values come from the interval code. */
#pragma warning disable CS8524
    internal static StepResult FromInterval(QueryStoreIntervalPartitions.StepResult result) =>
        new(
            result.Outcome switch
            {
                QueryStoreIntervalPartitions.StepOutcome.Done => StepOutcome.Done,
                QueryStoreIntervalPartitions.StepOutcome.NothingToDo => StepOutcome.NothingToDo,
                QueryStoreIntervalPartitions.StepOutcome.RetryLater => StepOutcome.RetryLater,
                QueryStoreIntervalPartitions.StepOutcome.Refused => StepOutcome.Refused,
                QueryStoreIntervalPartitions.StepOutcome.NotReady => StepOutcome.NotReady,
                QueryStoreIntervalPartitions.StepOutcome.ReArmFirst => StepOutcome.ReArmFirst,
            },
            result.Detail,
            result.Count);
#pragma warning restore CS8524

    private static async Task<StepResult> TryStepAsync(RollupTable table, string step, Func<Task<StepResult>> run, ILogger logger)
    {
        try
        {
            return await run().ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Query Store rollup table {Table}: the {Step} step failed; the next pass retries it.", table.Parent, step);
            return new StepResult(StepOutcome.Refused, ex.Message);
        }
    }

    /// <summary>
    /// One pass of the background loop over all eight tables with the VALIDATE allowed: the compose group (which also drops its expired days), then
    /// the other groups (whose drops run in their own hourly prunes). Each table reads <paramref name="clock"/> when its own steps start
    /// (<see cref="MaintainAsync(NpgsqlConnection, IReadOnlyList{RollupTable}, Func{DateTime}, DateTime?, int, ILogger, bool, CancellationToken)"/>),
    /// and the first analyze of the parents and the compose group's drop floor take one reading at the start of the pass.
    /// </summary>
    internal static async Task RunPassAsync(
        NpgsqlConnection connection, Func<DateTime> clock, int retentionDays, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(logger);
        var passStart = clock();

        /* Both groups' parents are analyzed before the first VALIDATE of the pass: the compose group's converts can run for hours, and the hourly
           groups' parents would wait behind them. The two passes below find the statistics there. */
        await AnalyzeUnanalyzedParentsAsync(connection, All, passStart, retentionDays, logger, cancellationToken).ConfigureAwait(false);
        await MaintainAsync(
            connection, InGroup(RollupGroup.Compose), clock, QueryStoreComposeStamp.FloorHour(passStart, retentionDays), retentionDays, logger, validate: true, cancellationToken)
            .ConfigureAwait(false);
        await MaintainAsync(
            connection, All.Where(table => table.Group != RollupGroup.Compose).ToArray(), clock, dropFloor: null, retentionDays, logger, validate: true, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// The background loop: after <paramref name="delay"/>, and then every <see cref="BackgroundInterval"/> until shutdown, one maintenance pass
    /// over every group with the VALIDATE allowed. The compose group drops its expired days in the pass. The other groups' converts, create-ahead
    /// and ANALYZE steps run here and their drops run in their own hourly prunes. <paramref name="retentionDays"/> is the compose retention. It never throws.
    /// </summary>
    public static async Task RunDelayedAsync(
        NpgsqlDataSource dataSource, ILogger logger, TimeSpan delay, int retentionDays, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        try
        {
            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.ComposeRollup, cancellationToken).ConfigureAwait(false);
                    await RunPassAsync(connection, static () => DateTime.UtcNow, retentionDays, logger, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "Query Store rollup partitions: the background pass failed; the next pass retries it.");
                }

                /* The interval tables' pacing (#7353): an hour, or less when the UTC day changes sooner, so a new day's partition is analyzed within a minute of midnight. */
                await Task.Delay(QueryStoreIntervalPartitions.NextPassDelay(DateTime.UtcNow, BackgroundInterval), cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            /* Shutdown. */
        }
    }
}
