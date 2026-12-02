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
/// The day partitions of the four Query Store compose rollups (#10222): <c>query_store_compose_stamp</c>, <c>query_store_compose_fleet</c>,
/// <c>query_store_top_hourly</c> and <c>query_store_hash_hourly</c>. Each table is written in time order and used to be kept by a retention
/// DELETE of every row below the floor, so the delete volume equalled the insert volume: a delete record, a page image and a dead index entry
/// per row, and a vacuum pass over the same pages. A day partition is dropped whole instead.
///
/// <para><b>Migration (V330).</b> Catalog-only and in the shape of V171: each table is renamed to <c>X_legacy</c>, an empty partitioned parent
/// <c>X</c> takes its name, and the legacy table is attached as <c>MINVALUE..MAXVALUE</c> with its index. An empty DEFAULT partition is created
/// beside it. No row is copied, moved or scanned, so the rung holds its locks for milliseconds whatever the table size. None of the four tables has
/// a unique index or an ON CONFLICT arm, so the partition key never has to appear in a key.</para>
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
/// <para><b>Retention is a whole day.</b> The rollup's floor (<see cref="QueryStoreComposeStamp.FloorHour"/>) moves one hour per tick. A day
/// partition is dropped when the whole day is below it, so the day that contains the floor keeps its rows below the floor until the day ends, up to
/// 23 hours longer than a row delete kept them. No reader reaches those rows: a read trusts an hour only through its ledger rows
/// (<c>query_store_compose_stamp_hours</c> and <c>_built</c>), which the cleanup still removes at the floor.</para>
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
    /// <summary>The store schema version that partitions the four tables (V330, #10222).</summary>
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

    /// <summary>One partitioned rollup table.</summary>
    /// <param name="Name">The table's name inside <c>collect</c>.</param>
    /// <param name="TimeColumn">The partition key: the column every write, read and cleanup of the table is bounded by.</param>
    /// <param name="IndexName">The table's one index, which the legacy table keeps under <c>IndexName_legacy</c>.</param>
    /// <param name="IndexColumns">That index's column list.</param>
    /// <param name="AutovacuumTuned">Whether each day partition carries the early autovacuum trigger the table carried before it was partitioned (a partitioned parent refuses storage parameters).</param>
    public sealed record RollupTable(string Name, string TimeColumn, string IndexName, string IndexColumns, bool AutovacuumTuned = true)
    {
        /// <summary>The schema every rollup table is in.</summary>
        public const string Schema = "collect";

        /// <summary>The storage clause of a day partition, empty for a table that carries no tuning.</summary>
        public string DayStorageClause => AutovacuumTuned
            ? " WITH (autovacuum_vacuum_scale_factor = 0.05, autovacuum_vacuum_threshold = 10000)"
            : string.Empty;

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
        public QueryStoreIntervalPartitions.IntervalTable AsIntervalTable(int retentionDays) => new(Name, retentionDays);
    }

    /// <summary>The stamp-grain rollup, partitioned on its exact stamp time.</summary>
    public static readonly RollupTable Stamp = new(
        "query_store_compose_stamp", "collection_time", "ix_query_store_compose_stamp_time_server", "collection_time, server_id");

    /// <summary>The fleet rollup, partitioned on its exact stamp time.</summary>
    public static readonly RollupTable Fleet = new(
        "query_store_compose_fleet", "collection_time", "ix_query_store_compose_fleet_time", "collection_time");

    /// <summary>The hourly summary of the statement list, partitioned on its hour.</summary>
    public static readonly RollupTable TopHourly = new(
        "query_store_top_hourly", "hour", "ix_query_store_top_hourly_hour_server", "hour, server_id", AutovacuumTuned: false);

    /// <summary>The narrow hourly source of the fleet tag roll-up, partitioned on its hour.</summary>
    public static readonly RollupTable HashHourly = new(
        "query_store_hash_hourly", "hour", "ix_query_store_hash_hourly_hour_server", "hour, server_id");

    /// <summary>The four tables, in the order the steps run them.</summary>
    public static readonly IReadOnlyList<RollupTable> All = new[] { Stamp, Fleet, TopHourly, HashHourly };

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
    IF to_regclass('collect.__INDEX__') IS NOT NULL THEN
        ALTER INDEX collect.__INDEX__ RENAME TO __INDEX___legacy;
    END IF;

    CREATE TABLE collect.__TABLE__ (LIKE collect.__TABLE___legacy INCLUDING DEFAULTS INCLUDING STORAGE)
        PARTITION BY RANGE (__COLUMN__);
    ALTER TABLE collect.__TABLE__ ATTACH PARTITION collect.__TABLE___legacy FOR VALUES FROM (MINVALUE) TO (MAXVALUE);

    IF to_regclass('collect.__INDEX___legacy') IS NOT NULL THEN
        CREATE INDEX __INDEX__ ON ONLY collect.__TABLE__ (__COLUMNS__);
        ALTER INDEX collect.__INDEX__ ATTACH PARTITION collect.__INDEX___legacy;
    END IF;

    CREATE TABLE collect.__TABLE___default PARTITION OF collect.__TABLE__ DEFAULT;
END
$rung$;";

        return string.Concat(All.Select(table => template
            .Replace("__INDEX__", table.IndexName, StringComparison.Ordinal)
            .Replace("__COLUMNS__", table.IndexColumns, StringComparison.Ordinal)
            .Replace("__COLUMN__", table.TimeColumn, StringComparison.Ordinal)
            .Replace("__TABLE__", table.Name, StringComparison.Ordinal)));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Pure helpers
    // ---------------------------------------------------------------------------------------------------------------

    /// <summary>S: today's UTC midnight plus <see cref="ArmDays"/> days.</summary>
    public static DateTime ArmBound(DateTime utcNow) => QueryStoreIntervalPartitions.DayStart(utcNow).AddDays(ArmDays);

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
        NpgsqlConnection connection, RollupTable table, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(table);
        var partitions = new List<QueryStoreIntervalPartitions.PartitionInfo>();
        await using var command = new NpgsqlCommand(QueryStoreIntervalPartitions.PartitionsSql, connection) { CommandTimeout = ShortTimeoutSeconds };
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

    private static async Task<StepResult> ValidateAsync(
        NpgsqlConnection connection, RollupTable table, ILogger logger, CancellationToken cancellationToken)
    {
        var watch = Stopwatch.StartNew();
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(
                connection, $"SET LOCAL statement_timeout = '{ValidateTimeoutSeconds}s';", ShortTimeoutSeconds, transaction, cancellationToken)
                .ConfigureAwait(false);
            await ExecuteAsync(connection, ValidateSql(table), ValidateTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation("Query Store rollup table {Table}: validating the legacy bound hit a lock wait; the background loop retries.", table.Parent);
            return new StepResult(StepOutcome.RetryLater, "lock wait");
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

            var locked = await ReadStateAsync(connection, table, cancellationToken, transaction).ConfigureAwait(false);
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
    /// A table with an unbounded legacy partition is not ready.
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
                    await ExecuteAsync(connection, $"CREATE TABLE {name} (LIKE {table.Parent} INCLUDING DEFAULTS INCLUDING STORAGE);", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                    await ExecuteAsync(
                        connection,
                        $"WITH moved AS (DELETE FROM {table.Default} WHERE {DayRangeWhereSql(table, day)} RETURNING *) INSERT INTO {name} SELECT * FROM moved;",
                        DrainTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                    await ExecuteAsync(
                        connection,
                        $"ALTER TABLE {table.Parent} ATTACH PARTITION {name} FOR VALUES FROM ('{QueryStoreIntervalPartitions.Literal(day)}') TO ('{QueryStoreIntervalPartitions.Literal(day.AddDays(1))}');",
                        DrainTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                }
                else
                {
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
        }

        return created == 0
            ? new StepResult(StepOutcome.NothingToDo, "the days ahead exist")
            : new StepResult(StepOutcome.Done, $"{created} day partition(s) created", created);
    }

    /// <summary>
    /// Drops every partition whose upper bound is at or below <paramref name="floor"/>: a whole expired day, and the legacy table once its bound is
    /// at or below it. DEFAULT and an unbounded legacy table are never dropped, and the day that contains the floor is kept whole.
    /// </summary>
    public static async Task<StepResult> DropExpiredAsync(
        NpgsqlConnection connection, RollupTable table, DateTime floor, ILogger logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(logger);
        var dropped = 0;
        foreach (var partition in QueryStoreIntervalPartitions.ExpiredPartitions(await ReadPartitionsAsync(connection, table, cancellationToken).ConfigureAwait(false), floor))
        {
            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, $"DROP TABLE {partition.Name};", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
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
    /// Removes by row the rollup rows below <paramref name="floor"/> that a partition drop cannot remove, inside the caller's transaction: the
    /// legacy table's and the DEFAULT partition's, while they exist. A day partition is never row-deleted. A table that is still a plain table (a
    /// store that has not run V330) is deleted from directly. Returns the rows removed.
    /// </summary>
    public static async Task<long> DeleteBelowFloorAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime floor, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        long removed = 0;
        foreach (var table in All)
        {
            string? kind;
            await using (var probe = new NpgsqlCommand("SELECT c.relkind::text FROM pg_class AS c WHERE c.oid = to_regclass($1);", connection, transaction) { CommandTimeout = ShortTimeoutSeconds })
            {
                probe.Parameters.Add(Text(table.Parent));
                kind = (string?)await probe.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            }

            if (kind is null)
            {
                continue;
            }

            var targets = kind == "p" ? new[] { table.Legacy, table.Default } : new[] { table.Parent };
            foreach (var target in targets)
            {
                if (kind == "p")
                {
                    await using var exists = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL;", connection, transaction) { CommandTimeout = ShortTimeoutSeconds };
                    exists.Parameters.Add(Text(target));
                    if (!(bool)(await exists.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!)
                    {
                        continue;
                    }
                }

                await using var delete = new NpgsqlCommand($"DELETE FROM {target} WHERE {table.TimeColumn} < $1;", connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
                removed += await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        return removed;
    }

    /// <summary>
    /// One maintenance pass over the four tables: convert (<paramref name="validate"/> allows the VALIDATE), create ahead, drop expired, and, on
    /// the background pass (<paramref name="validate"/> true), the interval tables' ANALYZE steps (#5571, #5594, #7353): the parent's daily
    /// ANALYZE and the hourly ANALYZE of the day partition that holds <paramref name="utcNow"/>. Autovacuum never analyzes a partitioned parent,
    /// and a new day's partition can wait a day for its first analyze, so without them the planner reads the parent and today's partition on stale
    /// or missing statistics. Both run through <see cref="QueryStoreIntervalPartitions"/> and keep its rules: a lock wait below half of
    /// <c>deadlock_timeout</c>, no lock request while <c>pg_stat_progress_vacuum</c> or <c>pg_stat_progress_analyze</c> shows a worker on the
    /// target, and no ANALYZE by a role that may not run it. Each step of each table is failure-isolated and logged, a lock wait is not an error,
    /// and only cancellation propagates.
    /// </summary>
    public static async Task<IReadOnlyList<StepResult>> MaintainAsync(
        NpgsqlConnection connection, DateTime utcNow, int retentionDays, ILogger logger, bool validate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(logger);
        var floor = QueryStoreComposeStamp.FloorHour(utcNow, retentionDays);
        var results = new List<StepResult>();
        foreach (var table in All)
        {
            results.Add(await TryStepAsync(table, "convert", () => ConvertAsync(connection, table, utcNow, validate, logger, cancellationToken), logger).ConfigureAwait(false));
            results.Add(await TryStepAsync(table, "create ahead", () => CreateAheadAsync(connection, table, utcNow, retentionDays, logger, cancellationToken), logger).ConfigureAwait(false));
            results.Add(await TryStepAsync(table, "drop expired", () => DropExpiredAsync(connection, table, floor, logger, cancellationToken), logger).ConfigureAwait(false));
            if (validate)
            {
                var interval = table.AsIntervalTable(retentionDays);
                results.Add(await TryStepAsync(
                    table, "analyze", async () => FromInterval(await QueryStoreIntervalPartitions.AnalyzeIfDueAsync(connection, interval, utcNow, logger, cancellationToken).ConfigureAwait(false)), logger).ConfigureAwait(false));
                results.Add(await TryStepAsync(
                    table, "current partition analyze", async () => FromInterval(await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, interval, utcNow, logger, cancellationToken).ConfigureAwait(false)), logger).ConfigureAwait(false));
            }
        }

        return results;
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
    /// The background loop: after <paramref name="delay"/>, and then every <see cref="BackgroundInterval"/> until shutdown, one
    /// <see cref="MaintainAsync"/> pass with the VALIDATE allowed. It never throws.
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
                    await MaintainAsync(connection, DateTime.UtcNow, retentionDays, logger, validate: true, cancellationToken).ConfigureAwait(false);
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
