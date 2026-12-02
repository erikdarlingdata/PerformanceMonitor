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
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The background steps behind the day-partitioned Query Store interval tables (#5571): arm, validate and promote the
/// legacy table, create the day partitions ahead of the clock (draining DEFAULT as each is created), drop the expired
/// ones, and ANALYZE the parent. The migration rungs (V171 wide, V172 latest) only RENAME each table to <c>X_legacy</c>,
/// create the partitioned parent <c>X</c> and attach the legacy table as <c>MINVALUE..MAXVALUE</c>: they copy no data and
/// scan nothing. Everything that needs a heap read or a wait is done here instead, in short transactions under a 5 s
/// <c>lock_timeout</c>, so no step can hold a collector's upsert for longer than that.
///
/// <para><b>Why the legacy table is bounded before it can be dropped.</b> A partition can only be dropped as a whole.
/// The legacy table holds up to 9 (wide) or 15 (latest) days of rows and rows keep landing in it until a day partition
/// takes over. So <see cref="ArmAsync"/> adds <c>CHECK (first_execution_time &lt; S) NOT VALID</c> (a brief lock; every
/// new row is checked from then on, so the table stops growing past S),
/// <see cref="ValidateAsync"/> proves the old rows (a heap read under <c>SHARE UPDATE EXCLUSIVE</c>, which blocks no
/// upsert), and <see cref="PromoteAsync"/> re-attaches legacy as <c>MINVALUE..S</c> in one millisecond-long
/// transaction. The valid CHECK plus the column's NOT NULL imply the new partition constraint, so the re-attach scans
/// nothing. A row at or after S that arrives before promotion is refused (23514); the collector's pending path holds it
/// and replays it after promotion (the pending horizon is the table's horizon, so nothing is lost).</para>
///
/// <para><b>Why a CHECK never refuses a current row (#5571 review H1).</b> Until the table is promoted the CHECK is a
/// wall at S, and S is 24 to 48 h away when it is armed. So two loops keep S ahead of the clock. The hourly convergence
/// step (<see cref="ConvergeUnpromotedAsync"/>, on the sweep loop, bounded by 5 s lock waits) arms when there is no CHECK,
/// tries one promote of a valid CHECK, and re-arms (valid or not, a valid one costs a new VALIDATE) when the table is
/// still not promoted and S is closer than <see cref="ReArmWithin"/>. The background loop
/// (<see cref="RunDelayedAsync(NpgsqlDataSource, ILogger, TimeSpan, IReadOnlyList{QueryStoreBackgroundIndexes.IndexSpec}, CancellationToken)"/>,
/// off the sweep loop, every hour until shutdown) does the long work: a VALIDATE, which never starts when S is closer than
/// <see cref="ValidateGuard"/> (it re-arms first), and the promotion retries. S is the later of <see cref="ArmBound"/> and
/// the day after the legacy table's newest first_execution_time, read under the arm's own lock through the legacy
/// first-execution index (and once before the lock, to refuse a far-future row without it: #5589); a maximum more than one retention horizon past the normal S is not armed over (see
/// <see cref="IsLegacyMaxBeyondHorizon"/>: the table stays unpartitioned, with one warning, until that row is gone). A
/// VALIDATE that fails with 23514 drops its CHECK and logs that newest time; when the time could be read the same
/// background pass arms again with a later S, and when it could not the next pass does. No day partition is created below S (<see cref="CreateAheadDays"/> starts at the newest upper bound,
/// which is S while only the legacy table bounds it), and the legacy table is dropped only when S is at or below the cutoff.</para>
///
/// <para><b>Locks.</b> Arm: first an unlocked read of the legacy maximum, which returns not-ready for a row beyond the
/// horizon without any lock request (a request for ACCESS EXCLUSIVE cancels a running autovacuum, and a stuck table would
/// ask hourly: #5589); then ACCESS EXCLUSIVE on legacy for the ADD CONSTRAINT, 5 s lock_timeout, 55P03 retried three
/// times 30 s apart. Validate: SHARE UPDATE EXCLUSIVE on legacy (upserts and reads continue), lock_timeout 5 s, a
/// 7200 s command deadline. Promote: ACCESS EXCLUSIVE on the parent for the DETACH, ATTACH and the CREATEs, held for
/// milliseconds plus a lock wait of 5 s at most. Create-ahead: SHARE UPDATE EXCLUSIVE on the parent and ACCESS
/// EXCLUSIVE on DEFAULT and on the new table, for the drain and the attach. Drop: ACCESS EXCLUSIVE on the parent for
/// the DROP. A lock timeout is never an error: the step returns <see cref="StepOutcome.RetryLater"/>.</para>
///
/// <para><b>Whole-table identity.</b> The upsert's identity includes <c>first_execution_time</c>, and no ON CONFLICT
/// update assigns it, so a row never changes partition. A day's rows are in exactly one partition, so the parent's
/// unique index is a real uniqueness proof. A <c>ctid</c> repeats across partitions, so any
/// <c>DELETE ... WHERE ctid IN (SELECT ctid ...)</c> must name <c>X_legacy</c>, never the parent.</para>
///
/// <para><b>Precision.</b> The key is a naive-UTC <c>timestamp</c>. FROM is inclusive and TO exclusive, so
/// 23:59:59.999999 is in day d and 00:00:00 is in day d+1, with no tie. Every bound written here is a whole day, so
/// no microsecond is ever lost to a literal.</para>
/// </summary>
public static class QueryStoreIntervalPartitions
{
    /// <summary>How far ahead of the clock the day partitions are created (today plus this many days).</summary>
    public const int DaysAhead = 3;

    /// <summary>The Phase A arm, S = this many whole days after today's UTC midnight.</summary>
    public const int ArmDays = 2;

    /// <summary>Re-arm a CHECK that is still not valid once S is closer than this.</summary>
    public static readonly TimeSpan ReArmWithin = TimeSpan.FromHours(12);

    /// <summary>The lock wait of every DDL step, in seconds.</summary>
    public const int LockTimeoutSeconds = 5;

    /// <summary>How many times an arm that hit a lock timeout is retried, and how far apart.</summary>
    public const int ArmRetries = 3;

    /// <summary>The delay between those retries.</summary>
    public static readonly TimeSpan ArmRetryDelay = TimeSpan.FromSeconds(30);

    /// <summary>How many times <see cref="RunPromotionAsync"/> retries a promotion that hit a lock timeout, and how far apart.</summary>
    public const int PromoteRetries = 5;

    /// <summary>The delay between those retries.</summary>
    public static readonly TimeSpan PromoteRetryDelay = TimeSpan.FromSeconds(60);

    /// <summary>The validate's command deadline (a heap read of the legacy table), in seconds.</summary>
    public const int ValidateTimeoutSeconds = 7200;

    /// <summary>Deadline for the catalog reads and the short DDL, in seconds.</summary>
    public const int ShortTimeoutSeconds = 60;

    /// <summary>Deadline for moving one day's rows out of DEFAULT, in seconds (normally no rows).</summary>
    public const int DrainTimeoutSeconds = 600;

    /// <summary>Deadline for an ANALYZE of the parent, in seconds.</summary>
    public const int AnalyzeTimeoutSeconds = 1800;

    /// <summary>How long a parent's statistics are kept before <see cref="AnalyzeIfDueAsync"/> refreshes them.</summary>
    public static readonly TimeSpan AnalyzeEvery = TimeSpan.FromHours(24);

    /// <summary>
    /// A VALIDATE never starts when S is closer than this: its deadline plus <see cref="ReArmWithin"/> (14 h). A VALIDATE
    /// that starts is then over before the re-arm window opens, so no hourly convergence pass ever queues its ACCESS
    /// EXCLUSIVE lock behind a running VALIDATE (which stalls the upserts for the whole lock wait), and the re-arm that has
    /// to follow a failed one is not racing S (#5571 review H1, round 2 L1).
    /// </summary>
    public static readonly TimeSpan ValidateGuard = TimeSpan.FromSeconds(ValidateTimeoutSeconds) + ReArmWithin;

    /// <summary>How often the background loop runs Phase A again (and the daily ANALYZE check) until shutdown.</summary>
    public static readonly TimeSpan BackgroundInterval = TimeSpan.FromHours(1);

    /// <summary><c>statement_timeout</c>, in seconds, of the read of the legacy table's newest first_execution_time.</summary>
    public const int LegacyMaxTimeoutSeconds = 5;

    /// <summary>The first PostgreSQL major version whose <c>ANALYZE ONLY</c> leaves the partitions of a partitioned table alone.</summary>
    public const int AnalyzeOnlyMajorVersion = 18;

    /// <summary>What a step did.</summary>
    public enum StepOutcome
    {
        /// <summary>The step ran and changed (or proved) something.</summary>
        Done,

        /// <summary>There was nothing to do: the step's goal already held.</summary>
        NothingToDo,

        /// <summary>A lock wait timed out (55P03); not an error, run the step again later.</summary>
        RetryLater,

        /// <summary>A precondition failed and the step rolled back and logged (a parent index without a legacy child).</summary>
        Refused,

        /// <summary>The store is not in a state the step applies to (no partitioned parent yet, or not promoted yet).</summary>
        NotReady,

        /// <summary>A VALIDATE was not started because S is too close for it to finish safely; arm again with a later S first.</summary>
        ReArmFirst,
    }

    /// <summary>A step's outcome, a line for the log or a test, and a count (days created, partitions dropped, rows drained).</summary>
    public readonly record struct StepResult(StepOutcome Outcome, string Detail, int Count = 0);

    /// <summary>One partitioned interval table.</summary>
    /// <param name="Name">The table's name inside <c>collect</c>.</param>
    /// <param name="HorizonDays">How many days of <c>first_execution_time</c> the table keeps (the retention horizon).</param>
    public sealed record IntervalTable(string Name, int HorizonDays, string? AnalyzeColumns = null)
    {
        /// <summary>The schema every interval table is in.</summary>
        public const string Schema = "collect";

        /// <summary>The parent, schema-qualified.</summary>
        public string Parent => $"{Schema}.{Name}";

        /// <summary>The renamed pre-partitioning table.</summary>
        public string Legacy => $"{Schema}.{Name}_legacy";

        /// <summary>The DEFAULT partition.</summary>
        public string Default => $"{Schema}.{Name}_default";

        /// <summary>The legacy table's btree on <c>(first_execution_time)</c>, which answers its newest row in one index probe.</summary>
        public string LegacyFirstExecIndex => $"{Schema}.idx_{Name}_first_exec_legacy";

        /// <summary>The NOT VALID CHECK that bounds the legacy table.</summary>
        public string CheckName => $"ck_{Name}_legacy_before";

        /// <summary>The day partition's schema-qualified name for the day starting at <paramref name="day"/>.</summary>
        public string DayPartition(DateTime day) => $"{Schema}.{Name}_p{day:yyyyMMdd}";
    }

    /// <summary>
    /// The wide table's retention horizon in days: the ONE constant behind the partition maintenance (<see cref="Wide"/>), the
    /// purge and the wide read's floor (<c>DarlingRetention.QueryStoreIntervalWideRetentionDays</c>), and the compose rollup's floor
    /// (<see cref="QueryStoreComposeStamp.FloorHour"/>, #5582): a rollup hour must not outlive, or start below, what the table keeps.
    /// Raising it can build a closed day from a table the purge has already thinned (#9287): a day inside the old thinned zone passes
    /// <see cref="QueryStoreClosedDayRollup.MayBeThinned"/> under the larger value, but its rows below the old edge are gone.
    /// </summary>
    public const int WideHorizonDays = 10;

    /// <summary>The wide table (<see cref="WideHorizonDays"/> days).</summary>
    public static readonly IntervalTable Wide = new("query_store_interval_wide", WideHorizonDays);

    /// <summary>The latest-snapshot table (15 days).</summary>
    public static readonly IntervalTable Latest = new("query_store_interval_latest", 15);

    /// <summary>Both tables, in the order the background steps run them.</summary>
    public static readonly IReadOnlyList<IntervalTable> All = new[] { Wide, Latest };

    /// <summary>
    /// What the catalogs say about one table. <see cref="Promoted"/> means the parent is partitioned and the legacy table,
    /// if it still exists, is bounded.
    /// </summary>
    public sealed record PartitionState(
        char? ParentKind,
        bool LegacyExists,
        bool CheckPresent,
        bool CheckValid,
        DateTime? CheckBound,
        bool LegacyUnbounded,
        DateTime? LegacyUpper,
        bool DefaultExists)
    {
        /// <summary>True when the parent is a partitioned table (relkind <c>p</c>).</summary>
        public bool ParentIsPartitioned => ParentKind == 'p';

        /// <summary>True when the parent is partitioned and no unbounded legacy partition is left under it.</summary>
        public bool Promoted => ParentIsPartitioned && !LegacyUnbounded;
    }

    /// <summary>One partition read from the catalog.</summary>
    /// <param name="Name">The schema-qualified name.</param>
    /// <param name="IsDefault">True for the DEFAULT partition.</param>
    /// <param name="Lower">The inclusive lower bound; null for MINVALUE and for DEFAULT.</param>
    /// <param name="Upper">The exclusive upper bound; null for MAXVALUE and for DEFAULT.</param>
    /// <param name="UpperUnbounded">True when the upper bound is MAXVALUE.</param>
    public sealed record PartitionInfo(string Name, bool IsDefault, DateTime? Lower, DateTime? Upper, bool UpperUnbounded);

    // ---------------------------------------------------------------------------------------------------------------
    // Pure helpers (no connection): the arm bound, the bound parsers, the days to create, the partitions to drop.
    // ---------------------------------------------------------------------------------------------------------------

    private static readonly string[] TimestampFormats =
    {
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd HH:mm:ss.f",
        "yyyy-MM-dd HH:mm:ss.ff",
        "yyyy-MM-dd HH:mm:ss.fff",
        "yyyy-MM-dd HH:mm:ss.ffff",
        "yyyy-MM-dd HH:mm:ss.fffff",
        "yyyy-MM-dd HH:mm:ss.ffffff",
    };

    private static readonly Regex CheckBoundPattern = new(
        @"first_execution_time\s*<\s*'(?<ts>[^']+)'",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    private static readonly Regex RangeBoundPattern = new(
        @"^FOR VALUES FROM \((?:MINVALUE|'(?<lo>[^']+)')\) TO \((?:MAXVALUE|'(?<hi>[^']+)')\)$",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    /// <summary>A date at midnight with no kind, the form a naive-UTC <c>timestamp</c> has when Npgsql reads it.</summary>
    public static DateTime DayStart(DateTime value) => DateTime.SpecifyKind(value.Date, DateTimeKind.Unspecified);

    /// <summary>S: today's UTC midnight plus <see cref="ArmDays"/> days.</summary>
    public static DateTime ArmBound(DateTime utcNow) => DayStart(utcNow).AddDays(ArmDays);

    /// <summary>The expiry cutoff: a partition whose upper bound is at or before this holds only expired rows.</summary>
    public static DateTime Cutoff(DateTime utcNow, int horizonDays) =>
        DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified).AddDays(-horizonDays);

    /// <summary>The CHECK's S read back from <c>pg_get_constraintdef</c> text, or false when it has none.</summary>
    public static bool TryParseCheckBound(string? constraintDefinition, out DateTime bound)
    {
        bound = default;
        if (string.IsNullOrEmpty(constraintDefinition))
        {
            return false;
        }

        var match = CheckBoundPattern.Match(constraintDefinition);
        return match.Success && TryParseTimestamp(match.Groups["ts"].Value, out bound);
    }

    /// <summary>
    /// A partition bound read from <c>pg_get_expr(relpartbound, oid)</c>: <c>DEFAULT</c>, or
    /// <c>FOR VALUES FROM (MINVALUE|'ts') TO (MAXVALUE|'ts')</c>. False for text this code did not write.
    /// </summary>
    public static bool TryParsePartitionBound(
        string? boundExpression, out bool isDefault, out DateTime? lower, out DateTime? upper, out bool upperUnbounded)
    {
        isDefault = false;
        lower = null;
        upper = null;
        upperUnbounded = false;
        if (string.IsNullOrEmpty(boundExpression))
        {
            return false;
        }

        if (string.Equals(boundExpression, "DEFAULT", StringComparison.Ordinal))
        {
            isDefault = true;
            return true;
        }

        var match = RangeBoundPattern.Match(boundExpression);
        if (!match.Success)
        {
            return false;
        }

        if (match.Groups["lo"].Success)
        {
            if (!TryParseTimestamp(match.Groups["lo"].Value, out var parsedLower))
            {
                return false;
            }

            lower = parsedLower;
        }

        if (match.Groups["hi"].Success)
        {
            if (!TryParseTimestamp(match.Groups["hi"].Value, out var parsedUpper))
            {
                return false;
            }

            upper = parsedUpper;
        }
        else
        {
            upperUnbounded = true;
        }

        return true;
    }

    private static bool TryParseTimestamp(string text, out DateTime value) =>
        DateTime.TryParseExact(text, TimestampFormats, CultureInfo.InvariantCulture, DateTimeStyles.None, out value);

    /// <summary>A timestamp literal. Every bound written by this class is a whole day, so seconds are enough.</summary>
    internal static string Literal(DateTime day) => day.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    /// <summary>
    /// Whether an armed CHECK should be dropped and added again with a new S: its S is closer than
    /// <see cref="ReArmWithin"/>. It applies to a valid CHECK as well, once the table could not be promoted in time: until
    /// the table is promoted the CHECK is the only thing between a current row and a refusal (#5571 review H1).
    /// </summary>
    public static bool ShouldReArm(DateTime checkBound, DateTime utcNow) =>
        checkBound - DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified) < ReArmWithin;

    /// <summary>Whether a VALIDATE may start: S is at least <see cref="ValidateGuard"/> away.</summary>
    public static bool CanStartValidate(DateTime checkBound, DateTime utcNow) =>
        checkBound - DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified) >= ValidateGuard;

    /// <summary>
    /// The bound S to arm: <see cref="ArmBound"/>, or the day after the legacy table's newest first_execution_time when
    /// that is later (a monitored clock ahead of the store's put a row there; with the normal S the VALIDATE would fail
    /// on it). No day partition is ever created below S, so a later S only lets the legacy table keep the rows up to it.
    /// A maximum too close to the end of <see cref="DateTime"/> to add a day to is ignored.
    /// </summary>
    public static DateTime ArmBoundFor(DateTime utcNow, DateTime? legacyMax)
    {
        var normal = ArmBound(utcNow);
        if (!legacyMax.HasValue || legacyMax.Value > DateTime.MaxValue.AddDays(-ArmDays - 1))
        {
            return normal;
        }

        var afterMax = DayStart(legacyMax.Value).AddDays(1);
        return afterMax > normal ? afterMax : normal;
    }

    /// <summary>
    /// Whether the legacy table's newest first_execution_time is too far ahead to arm over: S would land more than one
    /// retention horizon (<paramref name="horizonDays"/>) past the normal bound, or the maximum is so close to the end of
    /// <see cref="DateTime"/> that <see cref="ArmBoundFor"/> ignores it (the CHECK could then never validate). A
    /// promoted table is never re-armed, so one such row would keep every new row in the legacy table for as long as it
    /// is dated ahead, and deleting it afterwards would not help. The arm waits until the row is gone instead
    /// (#5571 review round 2 M1). A maximum inside the horizon is armed over, with S the day after it. The arm checks this
    /// before it takes the ACCESS EXCLUSIVE lock as well as under it (#5589): a later row only moves the maximum later, so
    /// a verdict without the lock holds under it, and the hourly retry of a stuck table does not cancel autovacuum.
    /// </summary>
    public static bool IsLegacyMaxBeyondHorizon(DateTime utcNow, DateTime? legacyMax, int horizonDays)
    {
        if (!legacyMax.HasValue)
        {
            return false;
        }

        return legacyMax.Value > DateTime.MaxValue.AddDays(-ArmDays - 1)
            || ArmBoundFor(utcNow, legacyMax) > ArmBound(utcNow).AddDays(horizonDays);
    }

    /// <summary>The table name and maximum last warned about by <see cref="ArmCoreAsync"/> (a row dated too far ahead), so the hourly pass logs it once per start and again only when the maximum changes.</summary>
    private static readonly ConcurrentDictionary<string, DateTime> FarFutureMaxWarned = new(StringComparer.Ordinal);

    /// <summary>Forget what was warned about; for tests only.</summary>
    internal static void ResetFarFutureMaxWarnings() => FarFutureMaxWarned.Clear();

    /// <summary>
    /// The day partitions the promotion creates: every day from S through today plus <see cref="DaysAhead"/>, with no
    /// holes. Empty when S is already past that.
    /// </summary>
    public static IReadOnlyList<DateTime> PromotionDays(DateTime s, DateTime utcNow) => DaysBetween(s, DayStart(utcNow).AddDays(DaysAhead));

    /// <summary>
    /// The days the create-ahead step adds: from the newest partition's upper bound through today plus
    /// <see cref="DaysAhead"/>, with no holes, so a catch-up row after an outage never falls into DEFAULT. Days older than
    /// the horizon are not created (the next drop would remove them at once).
    /// </summary>
    public static IReadOnlyList<DateTime> CreateAheadDays(DateTime? newestUpper, DateTime utcNow, int horizonDays)
    {
        var today = DayStart(utcNow);
        var floor = DayStart(Cutoff(utcNow, horizonDays));
        var start = newestUpper.HasValue ? DayStart(newestUpper.Value) : today;
        if (start < floor)
        {
            start = floor;
        }

        return DaysBetween(start, today.AddDays(DaysAhead));
    }

    private static List<DateTime> DaysBetween(DateTime first, DateTime lastInclusive)
    {
        var days = new List<DateTime>();
        for (var d = first; d <= lastInclusive; d = d.AddDays(1))
        {
            days.Add(d);
        }

        return days;
    }

    /// <summary>
    /// The partitions to drop, oldest first: a bounded partition whose upper bound is at or before <paramref name="cutoff"/>.
    /// That is a whole expired day, and the legacy table once S is at or before the cutoff. DEFAULT and an unbounded
    /// legacy table are never returned, and a day that straddles the cutoff is kept.
    /// </summary>
    public static IReadOnlyList<PartitionInfo> ExpiredPartitions(IEnumerable<PartitionInfo> partitions, DateTime cutoff) =>
        partitions
            .Where(p => !p.IsDefault && !p.UpperUnbounded && p.Upper.HasValue && p.Upper.Value <= cutoff)
            .OrderBy(p => p.Upper)
            .ToList();

    /// <summary>The newest finite upper bound among the partitions, or null when there is none.</summary>
    public static DateTime? NewestUpper(IEnumerable<PartitionInfo> partitions)
    {
        DateTime? newest = null;
        foreach (var partition in partitions)
        {
            if (!partition.IsDefault && !partition.UpperUnbounded && partition.Upper.HasValue
                && (newest is null || partition.Upper.Value > newest.Value))
            {
                newest = partition.Upper.Value;
            }
        }

        return newest;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // SQL
    // ---------------------------------------------------------------------------------------------------------------

    /* One read of the whole decision: $1 parent, $2 legacy, $3 the CHECK's name, $4 DEFAULT. Every name is bound. */
    internal const string StateSql = @"
SELECT
    (SELECT c.relkind::text FROM pg_class AS c WHERE c.oid = to_regclass($1)) AS parent_kind,
    to_regclass($2) IS NOT NULL AS legacy_exists,
    (SELECT pg_get_constraintdef(k.oid) FROM pg_constraint AS k WHERE k.conrelid = to_regclass($2) AND k.conname = $3) AS check_def,
    (SELECT k.convalidated FROM pg_constraint AS k WHERE k.conrelid = to_regclass($2) AND k.conname = $3) AS check_valid,
    (SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class AS c WHERE c.oid = to_regclass($2)) AS legacy_bound,
    to_regclass($4) IS NOT NULL AS default_exists;";

    /* The partitions directly under $1, with their bound text. */
    internal const string PartitionsSql = @"
SELECT format('%I.%I', n.nspname, c.relname), pg_get_expr(c.relpartbound, c.oid)
FROM pg_inherits AS i
JOIN pg_class AS c ON c.oid = i.inhrelid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE i.inhparent = to_regclass($1)
ORDER BY c.relname;";

    /* Every index on the parent ($1) that has no VALID child on the legacy table ($2): the re-attach would build each of
       these on the whole legacy heap. */
    internal const string MissingLegacyChildSql = @"
SELECT pi.indexrelid::regclass::text
FROM pg_index AS pi
WHERE pi.indrelid = to_regclass($1)
AND   NOT EXISTS
(
    SELECT 1
    FROM pg_inherits AS ih
    JOIN pg_index AS ci ON ci.indexrelid = ih.inhrelid
    WHERE ih.inhparent = pi.indexrelid
    AND   ci.indrelid = to_regclass($2)
    AND   ci.indisvalid
)
ORDER BY 1;";

    /* $1 the legacy first-execution index, $2 the legacy table: true when it is valid, ready, not partial, on that table
       and led by first_execution_time, which is what makes max(first_execution_time) one backward index probe. */
    internal const string LegacyFirstExecIndexUsableSql = @"
SELECT COALESCE
(
    (
        SELECT i.indisvalid AND i.indisready AND i.indpred IS NULL AND i.indrelid = to_regclass($2)
               AND i.indkey[0] = (SELECT a.attnum FROM pg_attribute AS a WHERE a.attrelid = i.indrelid AND a.attname = 'first_execution_time')
        FROM pg_index AS i
        WHERE i.indexrelid = to_regclass($1)
    ),
    false
);";

    /* ANALYZE of the parent; ONLY (PostgreSQL 18+) leaves the partitions to autovacuum and keeps every column. Before 18 the statement recurses
       into every partition and samples them all again for the parent's inherited statistics, so a table that names its columns
       (IntervalTable.AnalyzeColumns) analyzes only those: the inherited statistics of the columns that a read groups, joins or filters the parent on. */
    internal static string AnalyzeSql(IntervalTable table, bool only) =>
        only ? $"ANALYZE ONLY {table.Parent};"
        : string.IsNullOrWhiteSpace(table.AnalyzeColumns) ? $"ANALYZE {table.Parent};"
        : $"ANALYZE {table.Parent} ({table.AnalyzeColumns});";

    private static string LockTimeoutSql => $"SET LOCAL lock_timeout = '{LockTimeoutSeconds}s';";

    internal static string AddCheckSql(IntervalTable table, DateTime s) =>
        $"ALTER TABLE {table.Legacy} ADD CONSTRAINT {table.CheckName} CHECK (first_execution_time < '{Literal(s)}'::timestamp) NOT VALID;";

    internal static string DropCheckSql(IntervalTable table) =>
        $"ALTER TABLE {table.Legacy} DROP CONSTRAINT IF EXISTS {table.CheckName};";

    internal static string ValidateSql(IntervalTable table) =>
        $"ALTER TABLE {table.Legacy} VALIDATE CONSTRAINT {table.CheckName};";

    internal static string CreateDaySql(IntervalTable table, DateTime day) =>
        $"CREATE TABLE {table.DayPartition(day)} PARTITION OF {table.Parent} "
        + $"FOR VALUES FROM ('{Literal(day)}') TO ('{Literal(day.AddDays(1))}') WITH (fillfactor = 50);";

    internal static string CreateDefaultSql(IntervalTable table) =>
        $"CREATE TABLE {table.Default} PARTITION OF {table.Parent} DEFAULT WITH (fillfactor = 50);";

    // ---------------------------------------------------------------------------------------------------------------
    // Connection steps
    // ---------------------------------------------------------------------------------------------------------------

    private static bool IsLockTimeout(Exception ex) => ex is PostgresException pg && pg.SqlState == PostgresErrorCodes.LockNotAvailable;

    /* #6317: with TimescaleDB loaded a DDL step that waits on a lock can deadlock (40P01) with another session's DDL on the same
       parent, where plain PostgreSQL would only queue. The deadlock detector aborts one session: if it is this one, the step
       rolled back and nothing is lost, exactly as after a lock timeout, so both end as RetryLater and the next pass retries. */
    private static bool IsLockContention(Exception ex) =>
        IsLockTimeout(ex) || (ex is PostgresException pg && pg.SqlState == PostgresErrorCodes.DeadlockDetected);

    private static string LockReason(Exception ex) => IsLockTimeout(ex) ? "lock timeout" : "deadlock";

    private static NpgsqlCommand Command(NpgsqlConnection connection, string sql, int timeoutSeconds, NpgsqlTransaction? transaction = null) =>
        new(sql, connection, transaction) { CommandTimeout = timeoutSeconds };

    private static void AddText(NpgsqlCommand command, string value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = value });

    private static async Task ExecuteAsync(
        NpgsqlConnection connection, string sql, int timeoutSeconds, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        await using var command = Command(connection, sql, timeoutSeconds, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Reads the catalogs for one table. <paramref name="connection"/> must be open.</summary>
    public static async Task<PartitionState> ReadStateAsync(
        NpgsqlConnection connection, IntervalTable table, CancellationToken cancellationToken, NpgsqlTransaction? transaction = null)
    {
        await using var command = Command(connection, StateSql, ShortTimeoutSeconds, transaction);
        AddText(command, table.Parent);
        AddText(command, table.Legacy);
        AddText(command, table.CheckName);
        AddText(command, table.Default);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);

        char? kind = reader.IsDBNull(0) ? null : reader.GetString(0)[0];
        var legacyExists = reader.GetBoolean(1);
        var checkPresent = !reader.IsDBNull(2);
        var checkValid = !reader.IsDBNull(3) && reader.GetBoolean(3);
        DateTime? checkBound = checkPresent && TryParseCheckBound(reader.GetString(2), out var parsedBound) ? parsedBound : null;

        var legacyUnbounded = false;
        DateTime? legacyUpper = null;
        if (!reader.IsDBNull(4)
            && TryParsePartitionBound(reader.GetString(4), out _, out _, out var upper, out var upperUnbounded))
        {
            legacyUnbounded = upperUnbounded;
            legacyUpper = upper;
        }

        return new PartitionState(kind, legacyExists, checkPresent, checkValid, checkBound, legacyUnbounded, legacyUpper, reader.GetBoolean(5));
    }

    /// <summary>Every partition directly under the parent.</summary>
    public static async Task<IReadOnlyList<PartitionInfo>> ReadPartitionsAsync(
        NpgsqlConnection connection, IntervalTable table, CancellationToken cancellationToken, NpgsqlTransaction? transaction = null)
    {
        var partitions = new List<PartitionInfo>();
        await using var command = Command(connection, PartitionsSql, ShortTimeoutSeconds, transaction);
        AddText(command, table.Parent);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!reader.IsDBNull(1)
                && TryParsePartitionBound(reader.GetString(1), out var isDefault, out var lower, out var upper, out var upperUnbounded))
            {
                partitions.Add(new PartitionInfo(reader.GetString(0), isDefault, lower, upper, upperUnbounded));
            }
        }

        return partitions;
    }

    /// <summary>
    /// What <see cref="ArmCoreAsync"/> does with the state it read: an early result (nothing to arm, or not ready), or
    /// whether to drop the present CHECK first (a re-arm).
    /// </summary>
    private static (StepResult? Early, bool ReArm) DecideArm(IntervalTable table, PartitionState state, DateTime utcNow, bool reArmValid)
    {
        /* Promoted before everything else: once the legacy table is dropped the parent is still promoted, and that is not
           "not ready" (#5571 review L2). */
        if (state.Promoted)
        {
            return (new StepResult(StepOutcome.NothingToDo, "already promoted"), false);
        }

        if (!state.ParentIsPartitioned || !state.LegacyExists)
        {
            return (new StepResult(StepOutcome.NotReady, $"{table.Parent} is not a partitioned table with a legacy table yet"), false);
        }

        var reArm = state.CheckPresent && state.CheckBound.HasValue
            && ShouldReArm(state.CheckBound.Value, utcNow) && (reArmValid || !state.CheckValid);
        if (state.CheckPresent && !reArm)
        {
            return (new StepResult(StepOutcome.NothingToDo, state.CheckValid ? "already armed and valid" : "already armed"), false);
        }

        return (null, reArm);
    }

    /// <summary>
    /// The legacy table's newest <c>first_execution_time</c>, read through the legacy first-execution index
    /// (<c>idx_X_first_exec_legacy</c>, which leads with the column, so the maximum is one backward index probe) under
    /// <c>SET LOCAL statement_timeout</c> of <see cref="LegacyMaxTimeoutSeconds"/> s. Null when the table is empty, when
    /// that index is missing, invalid, partial or not led by the column (the read would scan the heap, so it is not
    /// attempted), and when the read times out (rolled back to a savepoint, so the caller's transaction and its lock
    /// survive). <paramref name="transaction"/> is required: the timeout is transaction-local and is reset afterwards.
    /// </summary>
    internal static async Task<DateTime?> ReadLegacyMaxAsync(
        NpgsqlConnection connection, IntervalTable table, NpgsqlTransaction transaction, ILogger logger, CancellationToken cancellationToken)
    {
        bool usable;
        await using (var probe = Command(connection, LegacyFirstExecIndexUsableSql, ShortTimeoutSeconds, transaction))
        {
            AddText(probe, table.LegacyFirstExecIndex);
            AddText(probe, table.Legacy);
            usable = (bool)(await probe.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
        }

        if (!usable)
        {
            logger.LogWarning(
                "Query Store interval table {Table}: {Index} is missing or unusable, so the newest first_execution_time of {Legacy} was not read.",
                table.Parent, table.LegacyFirstExecIndex, table.Legacy);
            return null;
        }

        await ExecuteAsync(connection, "SAVEPOINT legacy_max;", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
        try
        {
            await ExecuteAsync(
                connection, $"SET LOCAL statement_timeout = '{LegacyMaxTimeoutSeconds}s';", ShortTimeoutSeconds, transaction, cancellationToken)
                .ConfigureAwait(false);
            object? value;
            await using (var read = Command(connection, $"SELECT max(first_execution_time) FROM {table.Legacy};", LegacyMaxTimeoutSeconds + 5, transaction))
            {
                value = await read.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            }

            /* The timeout was for this read only: the DDL after it keeps the session's own. */
            await ExecuteAsync(connection, "RESET statement_timeout;", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, "RELEASE SAVEPOINT legacy_max;", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            return value is DateTime max ? DateTime.SpecifyKind(max, DateTimeKind.Unspecified) : null;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.QueryCanceled)
        {
            await ExecuteAsync(connection, "ROLLBACK TO SAVEPOINT legacy_max;", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            logger.LogWarning(
                "Query Store interval table {Table}: reading the newest first_execution_time of {Legacy} took longer than {Seconds} s and was cancelled.",
                table.Parent, table.Legacy, LegacyMaxTimeoutSeconds);
            return null;
        }
    }

    /// <summary>
    /// <see cref="ReadLegacyMaxAsync"/> in its own short transaction that takes no lock beyond the read's ACCESS SHARE
    /// (#5589): the arm's far-future check before it requests ACCESS EXCLUSIVE, which would cancel a running autovacuum.
    /// The transaction is only there for the transaction-local statement timeout and is rolled back.
    /// </summary>
    private static async Task<DateTime?> ReadLegacyMaxUnlockedAsync(
        NpgsqlConnection connection, IntervalTable table, ILogger logger, CancellationToken cancellationToken)
    {
        await using var read = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var max = await ReadLegacyMaxAsync(connection, table, read, logger, cancellationToken).ConfigureAwait(false);
        await read.RollbackAsync(cancellationToken).ConfigureAwait(false);
        return max;
    }

    /// <summary>
    /// Phase A step 1. Adds <c>CHECK (first_execution_time &lt; S) NOT VALID</c> to the legacy table, or re-arms a CHECK
    /// that is still not valid with S closer than <see cref="ReArmWithin"/>. A valid CHECK is left alone here
    /// (<see cref="ConvergeUnpromotedAsync"/> re-arms a valid one that cannot be promoted in time). S is
    /// <see cref="ArmBoundFor"/>: the normal bound, or the day after the legacy table's newest row when that is later.
    /// A lock timeout is retried <see cref="ArmRetries"/> times, <see cref="ArmRetryDelay"/> apart, then returns
    /// <see cref="StepOutcome.RetryLater"/>.
    /// </summary>
    public static Task<StepResult> ArmAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken) =>
        ArmAsync(connection, table, utcNow, logger, ArmRetryDelay, cancellationToken);

    internal static Task<StepResult> ArmAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, TimeSpan retryDelay, CancellationToken cancellationToken) =>
        ArmCoreAsync(connection, table, utcNow, logger, retryDelay, ArmRetries, reArmValid: false, cancellationToken);

    /// <summary>
    /// First, before any lock, the far-future check (#5589): the legacy maximum is read with no ACCESS EXCLUSIVE and, when
    /// it is beyond the horizon, the step returns <see cref="StepOutcome.NotReady"/> without locking (a lock request
    /// cancels a running autovacuum, and a table stuck in that state would ask every hour). Otherwise it arms or re-arms
    /// in one transaction: <c>lock_timeout</c>, <c>LOCK TABLE legacy IN ACCESS EXCLUSIVE MODE</c> (so no
    /// row can arrive between the next two reads and the CHECK), the state again (a concurrent arm, re-arm or promotion
    /// wins and this step does nothing), the legacy maximum, then the DROP of the old CHECK when re-arming and the ADD
    /// of the new one. <paramref name="retries"/> lock timeouts are retried <paramref name="retryDelay"/> apart; the
    /// hourly convergence step passes 0 so it never sleeps inside its budget. <paramref name="reArmValid"/> lets a
    /// valid CHECK be re-armed (it costs a new VALIDATE).
    /// </summary>
    internal static async Task<StepResult> ArmCoreAsync(
        NpgsqlConnection connection,
        IntervalTable table,
        DateTime utcNow,
        ILogger logger,
        TimeSpan retryDelay,
        int retries,
        bool reArmValid,
        CancellationToken cancellationToken)
    {
        for (var attempt = 0; ; attempt++)
        {
            var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
            var (early, _) = DecideArm(table, state, utcNow, reArmValid);
            if (early is { } decided)
            {
                return decided;
            }

            /* The far-future check first, with no lock (#5589). A newest time beyond the horizon stays beyond it under the
               lock (a later row only moves it later), so a table in that state returns here every hour without ever
               requesting ACCESS EXCLUSIVE. That request cancels a running autovacuum, and while the table is unpromoted
               the legacy table is the whole live table, so a ~5.5 h autovacuum would never finish. The read under the lock
               below stays the one the arm trusts; a null here (no usable index, timeout, empty) falls through to it. */
            var preMax = await ReadLegacyMaxUnlockedAsync(connection, table, logger, cancellationToken).ConfigureAwait(false);
            if (IsLegacyMaxBeyondHorizon(utcNow, preMax, table.HorizonDays))
            {
                WarnFarFutureMax(logger, table, preMax!.Value, utcNow);
                return new StepResult(
                    StepOutcome.NotReady, $"{table.Legacy} holds a row dated {Literal(preMax.Value)}, too far ahead to arm over");
            }

            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(
                    connection, $"LOCK TABLE {table.Legacy} IN ACCESS EXCLUSIVE MODE;", ShortTimeoutSeconds, transaction, cancellationToken)
                    .ConfigureAwait(false);

                var locked = await ReadStateAsync(connection, table, cancellationToken, transaction).ConfigureAwait(false);
                var (raced, reArm) = DecideArm(table, locked, utcNow, reArmValid);
                if (raced is { } already)
                {
                    await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                    return already;
                }

                var legacyMax = await ReadLegacyMaxAsync(connection, table, transaction, logger, cancellationToken).ConfigureAwait(false);
                if (IsLegacyMaxBeyondHorizon(utcNow, legacyMax, table.HorizonDays))
                {
                    await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                    WarnFarFutureMax(logger, table, legacyMax!.Value, utcNow);
                    return new StepResult(
                        StepOutcome.NotReady, $"{table.Legacy} holds a row dated {Literal(legacyMax.Value)}, too far ahead to arm over");
                }

                var normal = ArmBound(utcNow);
                var s = ArmBoundFor(utcNow, legacyMax);
                if (reArm)
                {
                    await ExecuteAsync(connection, DropCheckSql(table), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                }

                await ExecuteAsync(connection, AddCheckSql(table, s), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                if (s > normal)
                {
                    logger.LogWarning(
                        "Query Store interval table {Table}: the legacy table holds first_execution_time up to {Max:O} (a monitored clock ahead of the store's), "
                        + "so the legacy bound S is {Bound:O} instead of {Normal:O}. The day partitions start at S.",
                        table.Parent, legacyMax, s, normal);
                }

                logger.LogInformation(
                    "Query Store interval table {Table}: armed the legacy bound S = {Bound:O} ({Action}).",
                    table.Parent, s, reArm ? "re-armed" : "armed");
                return new StepResult(StepOutcome.Done, $"{(reArm ? "re-armed" : "armed")} at {Literal(s)}", 1);
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                if (attempt >= retries)
                {
                    logger.LogWarning(
                        "Query Store interval table {Table}: arming the legacy bound hit a {Reason} {Attempts} time(s); the next pass retries.",
                        table.Parent, LockReason(ex), attempt + 1);
                    return new StepResult(StepOutcome.RetryLater, LockReason(ex));
                }

                logger.LogInformation(
                    "Query Store interval table {Table}: arming the legacy bound hit a {Reason}; retrying in {Seconds:F0}s.",
                    table.Parent, LockReason(ex), retryDelay.TotalSeconds);
                await Task.Delay(retryDelay, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static void WarnFarFutureMax(ILogger logger, IntervalTable table, DateTime legacyMax, DateTime utcNow)
    {
        var seen = FarFutureMaxWarned.TryGetValue(table.Parent, out var last) && last == legacyMax;
        FarFutureMaxWarned[table.Parent] = legacyMax;
        if (seen)
        {
            return;
        }

        logger.LogWarning(
            "Query Store interval table {Table}: {Legacy} holds a row with first_execution_time {Max:O}, more than {Horizon} days past the normal "
            + "legacy bound {Normal:O}. The table stays unpartitioned until that row is gone: arming over it would keep every new row in the legacy "
            + "table for that long, and a promoted table is never re-armed. Delete the row (or let the retention horizon reach it); the first "
            + "hourly pass after that arms the table.",
            table.Parent, table.Legacy, legacyMax, table.HorizonDays, ArmBound(utcNow));
    }

    /// <summary>
    /// The hourly convergence step for a table that is not promoted (#5571 review H1), cheap and bounded by 5 s lock
    /// waits, with no VALIDATE and no sleeping: no CHECK, arm; a valid CHECK, one promote; and when the table is still
    /// not promoted and S is closer than <see cref="ReArmWithin"/>, re-arm with a later S, valid or not (a valid one
    /// costs a new VALIDATE, which is accepted). That is what keeps the CHECK from ever refusing a current row while
    /// the table waits for its promotion. A promoted table returns <see cref="StepOutcome.NothingToDo"/>.
    /// </summary>
    public static async Task<StepResult> ConvergeUnpromotedAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.ParentIsPartitioned)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not a partitioned table with a legacy table yet");
        }

        if (state.Promoted)
        {
            return new StepResult(StepOutcome.NothingToDo, "already promoted");
        }

        if (!state.CheckPresent)
        {
            return await ArmCoreAsync(connection, table, utcNow, logger, TimeSpan.Zero, 0, reArmValid: false, cancellationToken).ConfigureAwait(false);
        }

        StepResult? promoteResult = null;
        if (state.CheckValid)
        {
            try
            {
                var promote = await PromoteAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
                if (promote.Outcome is StepOutcome.Done or StepOutcome.NothingToDo)
                {
                    return promote;
                }

                promoteResult = promote;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* A promote that fails for any reason but a lock wait must not skip the re-arm below: at S a valid CHECK refuses
                   every current row (#5571 review round 2 L3). */
                logger.LogWarning(
                    "Query Store interval table {Table}: the promotion failed ({Message}); the CHECK is re-armed if S is close, and the next pass tries again.",
                    table.Parent, ex.Message);
                promoteResult = new StepResult(StepOutcome.Refused, $"the promotion failed: {ex.Message}");
            }
        }

        if (state.CheckBound.HasValue && ShouldReArm(state.CheckBound.Value, utcNow))
        {
            return await ArmCoreAsync(connection, table, utcNow, logger, TimeSpan.Zero, 0, reArmValid: true, cancellationToken).ConfigureAwait(false);
        }

        return promoteResult ?? new StepResult(StepOutcome.NothingToDo, "armed; the background validate proves it");
    }

    /// <summary>
    /// Phase A step 2, run only by the background loop, never by a convergence step. Validates the legacy CHECK: a heap
    /// read of the legacy table under SHARE UPDATE EXCLUSIVE, so upserts and reads continue. It never starts when S is
    /// closer than <see cref="ValidateGuard"/> (the command deadline plus <see cref="ReArmWithin"/>): the result is
    /// <see cref="StepOutcome.ReArmFirst"/>. The transaction also sets <c>statement_timeout</c> to the deadline, so the
    /// server ends an orphaned VALIDATE itself. A lock timeout (autovacuum, a concurrent index build) returns
    /// <see cref="StepOutcome.RetryLater"/>. A 23514 means the legacy table holds a row at or after S: the CHECK is
    /// dropped, the table's newest <c>first_execution_time</c> is logged, and the result is
    /// <see cref="StepOutcome.Refused"/> when that time was read (the loop re-arms with a later S at once), or
    /// <see cref="StepOutcome.RetryLater"/> when it was not (a second VALIDATE would fail the same way). A VALIDATE that reaches
    /// the statement timeout (57014) is a timeout of the step, not a failed one: the transaction rolls back, the NOT VALID bound
    /// stays armed and the result is <see cref="StepOutcome.RetryLater"/> for the next pass.
    /// </summary>
    public static Task<StepResult> ValidateAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken) =>
        ValidateAsync(connection, table, utcNow, logger, ValidateTimeoutSeconds, cancellationToken);

    /// <summary>
    /// How long the client waits for the VALIDATE beyond the server's <c>statement_timeout</c>, in seconds: the server's cancel (57014) arrives
    /// first, so a timeout is always reported as one and never as a client timeout.
    /// </summary>
    internal const int ValidateClientMarginSeconds = 30;

    /* The VALIDATE runs under SET LOCAL statement_timeout of timeoutSeconds, and the command's own deadline is that plus ValidateClientMarginSeconds. */
    internal static async Task<StepResult> ValidateAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, int timeoutSeconds, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (state.Promoted)
        {
            return new StepResult(StepOutcome.NothingToDo, "already promoted");
        }

        if (!state.ParentIsPartitioned || !state.LegacyExists || !state.CheckPresent || !state.CheckBound.HasValue)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Legacy} has no armed bound yet");
        }

        if (state.CheckValid)
        {
            return new StepResult(StepOutcome.NothingToDo, "already validated");
        }

        var s = state.CheckBound.Value;
        if (!CanStartValidate(s, utcNow))
        {
            return new StepResult(StepOutcome.ReArmFirst, $"the bound {Literal(s)} is too close for a validate to finish: re-arm first");
        }

        var started = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            /* The server enforces the deadline too: a VALIDATE orphaned by a killed service or a lost cancel request would
               otherwise keep its SHARE UPDATE EXCLUSIVE lock, and every re-arm would hit a lock timeout (#5571 review round 2 L2). */
            await ExecuteAsync(
                connection, $"SET LOCAL statement_timeout = '{timeoutSeconds}s';", ShortTimeoutSeconds, transaction, cancellationToken)
                .ConfigureAwait(false);
            await ExecuteAsync(connection, ValidateSql(table), timeoutSeconds + ValidateClientMarginSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogWarning(
                "Query Store interval table {Table}: validating the legacy bound hit a {Reason}; the background loop retries it.", table.Parent, LockReason(ex));
            return new StepResult(StepOutcome.RetryLater, LockReason(ex));
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.QueryCanceled)
        {
            logger.LogWarning(
                "Query Store interval table {Table}: validating the legacy bound of {Legacy} timed out after {Seconds} s; the bound stays armed and the background loop tries again on its next pass.",
                table.Parent, table.Legacy, timeoutSeconds);
            return new StepResult(StepOutcome.RetryLater, $"validate timed out after {timeoutSeconds} s");
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.CheckViolation)
        {
            return await DropViolatedCheckAsync(connection, table, s, logger, cancellationToken).ConfigureAwait(false);
        }

        logger.LogInformation(
            "Query Store interval table {Table}: validated the legacy bound in {Seconds:F1}s.", table.Parent, started.Elapsed.TotalSeconds);
        return new StepResult(StepOutcome.Done, "validated");
    }

    /// <summary>
    /// A VALIDATE failed with 23514: the legacy table holds a row at or after S (a monitored clock ahead of the store's).
    /// Do not leave a CHECK armed that can never validate. Read the table's newest first_execution_time for the log (it
    /// is only for the log, and it is the value the next arm uses for S), then drop the CHECK. If the drop hits a lock
    /// timeout the CHECK stays, and the next background pass finds the same failure and tries the drop again.
    /// </summary>
    private static async Task<StepResult> DropViolatedCheckAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime s, ILogger logger, CancellationToken cancellationToken)
    {
        DateTime? legacyMax = null;
        try
        {
            await using var read = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            legacyMax = await ReadLegacyMaxAsync(connection, table, read, logger, cancellationToken).ConfigureAwait(false);
            await read.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning("Query Store interval table {Table}: the legacy maximum could not be read: {Message}", table.Parent, ex.Message);
        }

        var dropped = false;
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, DropCheckSql(table), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            dropped = true;
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            /* Left armed; the next pass drops it. */
        }

        logger.LogWarning(
            "Query Store interval table {Table}: the legacy bound S = {Bound:O} could not be validated, because {Legacy} holds a row at or "
            + "after it (newest first_execution_time {Max}). {Action}",
            table.Parent, s, table.Legacy,
            legacyMax.HasValue ? legacyMax.Value.ToString("O", CultureInfo.InvariantCulture) : "unknown",
            dropped
                ? "The CHECK was dropped; the next arm uses a later S when the newest row can be read."
                : "The CHECK could not be dropped (lock timeout); the next pass tries again.");

        /* With the maximum unknown the re-arm would use the normal S and the VALIDATE would fail the same way, so the background
           loop must not run Phase A a second time in this pass: one heap read per pass, not two (#5571 review round 2 L4). */
        if (!legacyMax.HasValue)
        {
            return new StepResult(StepOutcome.RetryLater, dropped ? "a legacy row is at or after S, newest unknown; the check was dropped" : "a legacy row is at or after S, newest unknown");
        }

        return new StepResult(StepOutcome.Refused, dropped ? "a legacy row is at or after S; the check was dropped" : "a legacy row is at or after S");
    }

    /// <summary>
    /// Phase A step 3. In one transaction under a 5 s lock timeout: LOCK the parent, refuse (ROLLBACK, log) when a parent
    /// index has no valid child on the legacy table (the re-attach would build it on the whole legacy heap), DETACH
    /// legacy, ATTACH it <c>MINVALUE..S</c>, create the day partitions S through today plus
    /// <see cref="DaysAhead"/>, and create DEFAULT last. A lock timeout returns <see cref="StepOutcome.RetryLater"/>.
    /// Needs a valid CHECK; otherwise <see cref="StepOutcome.NotReady"/>.
    /// </summary>
    public static async Task<StepResult> PromoteAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (state.Promoted)
        {
            return new StepResult(StepOutcome.NothingToDo, "already promoted");
        }

        if (!state.ParentIsPartitioned || !state.LegacyExists)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not a partitioned table with a legacy table yet");
        }

        if (!state.CheckPresent || !state.CheckValid || !state.CheckBound.HasValue)
        {
            return new StepResult(StepOutcome.NotReady, "the legacy bound is not armed and valid yet");
        }

        var s = state.CheckBound.Value;
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(
                connection, $"LOCK TABLE {table.Parent} IN ACCESS EXCLUSIVE MODE;", ShortTimeoutSeconds, transaction, cancellationToken)
                .ConfigureAwait(false);

            /* The parent's lock takes the legacy table's too, so nothing changes from here on. A convergence step or the
               background loop may have promoted, or re-armed, since the state above was read: the re-attach below is only
               a metadata operation while the VALID CHECK for exactly this S is on the table (a re-armed CHECK is NOT
               VALID, and the attach would then scan the whole legacy heap under this lock). */
            var locked = await ReadStateAsync(connection, table, cancellationToken, transaction).ConfigureAwait(false);
            if (locked.Promoted)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                return new StepResult(StepOutcome.NothingToDo, "already promoted");
            }

            if (!locked.CheckValid || locked.CheckBound != s)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                return new StepResult(StepOutcome.NotReady, "the legacy bound changed under the lock; the next pass decides");
            }

            var missing = new List<string>();
            await using (var check = Command(connection, MissingLegacyChildSql, ShortTimeoutSeconds, transaction))
            {
                AddText(check, table.Parent);
                AddText(check, table.Legacy);
                await using var reader = await check.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    missing.Add(reader.GetString(0));
                }
            }

            if (missing.Count > 0)
            {
                await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                logger.LogWarning(
                    "Query Store interval table {Table}: promotion refused and rolled back, because the parent index(es) {Indexes} have no valid "
                    + "child on {Legacy}, and the re-attach would build them on its whole heap. The background index step attaches them; "
                    + "promotion is tried again.",
                    table.Parent, string.Join(", ", missing), table.Legacy);
                return new StepResult(StepOutcome.Refused, "parent index without a legacy child: " + string.Join(", ", missing));
            }

            await ExecuteAsync(
                connection, $"ALTER TABLE {table.Parent} DETACH PARTITION {table.Legacy};", ShortTimeoutSeconds, transaction, cancellationToken)
                .ConfigureAwait(false);
            await ExecuteAsync(
                connection,
                $"ALTER TABLE {table.Parent} ATTACH PARTITION {table.Legacy} FOR VALUES FROM (MINVALUE) TO ('{Literal(s)}');",
                ShortTimeoutSeconds,
                transaction,
                cancellationToken).ConfigureAwait(false);

            var days = PromotionDays(s, utcNow);
            foreach (var day in days)
            {
                await ExecuteAsync(connection, CreateDaySql(table, day), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            }

            await ExecuteAsync(connection, CreateDefaultSql(table), ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);

            /* #5594: the day partitions and DEFAULT cloned the parent's BRIN index with its autosummarize option (on when V171
               made the parent). The LOCK TABLE above holds every partition, so turning the whole family off waits for nothing. */
            await QueryStoreIntervalBrin.TurnOffInTransactionAsync(connection, transaction, table.Parent, cancellationToken).ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            logger.LogInformation(
                "Query Store interval table {Table}: promoted. {Legacy} is bounded below {Bound:O}; {Days} day partition(s) and DEFAULT created.",
                table.Parent, table.Legacy, s, days.Count);
            return new StepResult(StepOutcome.Done, $"promoted at {Literal(s)}", days.Count);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogWarning(
                "Query Store interval table {Table}: promotion hit a {Reason} and rolled back; it is tried again.", table.Parent, LockReason(ex));
            return new StepResult(StepOutcome.RetryLater, LockReason(ex));
        }
    }

    /// <summary>
    /// ANALYZE of the parent. Autovacuum never analyzes a partitioned table, so the parent's statistics only exist when
    /// this runs. In one transaction under a <c>lock_timeout</c> of half of <c>deadlock_timeout</c>
    /// (<see cref="QueryStoreIntervalBrin.SummarizeLockTimeoutMs"/>, #7353): a leaf held by a vacuum, an anti-wraparound vacuum or
    /// an index build gives <see cref="StepOutcome.RetryLater"/>, not a wait, and a <c>deadlock_timeout</c> too short to wait
    /// below is <see cref="StepOutcome.NotReady"/>. The locks differ by version. On PostgreSQL 18 and later it is
    /// <c>ANALYZE ONLY parent</c>: the leaves are analyzed by autovacuum already, and the statement takes only the parent's
    /// SHARE UPDATE EXCLUSIVE lock and an AccessShareLock on each leaf to sample it. Before 18 the statement is <c>ANALYZE parent</c> over the table's named columns when it has them (<see cref="IntervalTable.AnalyzeColumns"/>),
    /// which recurses into the partitions, and each is analyzed as a table of its own, under
    /// SHARE UPDATE EXCLUSIVE, which a regular autovacuum on the current partition holds (#5571 review M1: it samples every
    /// leaf again, the 91 GB legacy table included). A waiter that sits past <c>deadlock_timeout</c> there makes PostgreSQL
    /// cancel that autovacuum (#5594), so the wait is below it on every version. A retry is the next hourly pass of
    /// <see cref="AnalyzeIfDueAsync"/>, which reads <c>last_analyze</c> again. Never called from a convergence step: it runs on
    /// the background loop and once after a promotion.
    /// </summary>
    public static async Task<StepResult> AnalyzeAsync(
        NpgsqlConnection connection, IntervalTable table, ILogger logger, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.ParentIsPartitioned)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not a partitioned table");
        }

        /* The #5594 rule, as AnalyzeCurrentPartitionAsync has it: wait at most half of deadlock_timeout, so this is never the waiter
           that cancels a regular autovacuum on a leaf. No busy check: a leaf that is taken is a lock timeout, which is RetryLater. */
        var deadlockMs = await QueryStoreIntervalBrin.ReadDeadlockTimeoutMsAsync(connection, cancellationToken).ConfigureAwait(false);
        var lockMs = QueryStoreIntervalBrin.SummarizeLockTimeoutMs(deadlockMs);
        if (lockMs == 0)
        {
            return new StepResult(
                StepOutcome.NotReady, $"deadlock_timeout is {deadlockMs} ms, too short to wait for a lock below it, so the ANALYZE of {table.Parent} does not run");
        }

        var started = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, $"SET LOCAL lock_timeout = '{lockMs}ms';", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(
                connection, AnalyzeSql(table, connection.PostgreSqlVersion.Major >= AnalyzeOnlyMajorVersion), AnalyzeTimeoutSeconds, transaction, cancellationToken)
                .ConfigureAwait(false);
            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation(
                "Query Store interval table {Table}: analyzing the parent hit a {Reason} after at most {LockMs} ms (deadlock_timeout is {DeadlockMs} ms); the next background pass retries.",
                table.Parent, LockReason(ex), lockMs, deadlockMs);
            return new StepResult(StepOutcome.RetryLater, $"{LockReason(ex)} after at most {lockMs} ms");
        }

        logger.LogInformation(
            "Query Store interval table {Table}: analyzed the parent in {Seconds:F1}s.", table.Parent, started.Elapsed.TotalSeconds);
        return new StepResult(StepOutcome.Done, "analyzed");
    }

    /// <summary>
    /// The once-a-day ANALYZE, for promoted tables: runs <see cref="AnalyzeAsync"/> when the parent was last analyzed more
    /// than <see cref="AnalyzeEvery"/> ago, or never. Not promoted is <see cref="StepOutcome.NotReady"/>.
    /// </summary>
    public static async Task<StepResult> AnalyzeIfDueAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.Promoted)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not promoted yet");
        }

        return await IsAnalyzeDueAsync(connection, table, utcNow, cancellationToken).ConfigureAwait(false)
            ? await AnalyzeAsync(connection, table, logger, cancellationToken).ConfigureAwait(false)
            : new StepResult(StepOutcome.NothingToDo, "analyzed within the last day");
    }

    /* The day partitions of the parent $1 that hold changes since their last ANALYZE, by hand or by autovacuum, as quoted names, except the
       partition $2 that holds the clock, which the hourly step analyzes, and the partition $3 of the day that closed while its closing vacuum
       is still due (its latest vacuum, by hand or by autovacuum, is before $4, one hour past its end): the closed partition step analyzes it on
       the pass that ends that wait, once, with the rows of its last hour in it. The statistics system counts every insert, update and delete
       since the last ANALYZE, so a partition that nothing has written to since reads 0 and is left alone. */
    internal const string ChangedLeavesSql = @"
SELECT format('%I.%I', n.nspname, c.relname)
FROM pg_inherits AS i
JOIN pg_class AS c ON c.oid = i.inhrelid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
JOIN pg_stat_user_tables AS s ON s.relid = c.oid
WHERE i.inhparent = to_regclass($1)
AND   c.relkind = 'r'
AND   c.oid IS DISTINCT FROM to_regclass($2)
AND   (
          c.oid IS DISTINCT FROM to_regclass($3)
          OR COALESCE(GREATEST(s.last_vacuum, s.last_autovacuum) >= $4::timestamptz, false)
      )
AND   s.n_mod_since_analyze > 0
ORDER BY c.relname;";

    /// <summary>
    /// The statistics step of a rollup table's background pass (#10222): the parent's ANALYZE once a day, as <see cref="AnalyzeIfDueAsync"/> has it,
    /// and the ANALYZE of each day partition that changed since its own last ANALYZE (<see cref="ChangedLeavesSql"/>). The rows of a closed day
    /// never change, so a partition nothing was written to is not read again. The hourly steps cover the partition that holds the clock and the
    /// closed day's vacuum covers the day that just closed (it is left out here while that vacuum is due), and this one covers a late write into
    /// an older partition on the pass after it, without waiting for the daily rule. From PostgreSQL 18 the parent's
    /// statement is <c>ANALYZE ONLY</c> and leaves the partitions alone, so the changed ones are analyzed after it. Before 18 the parent's ANALYZE
    /// recurses into every partition, so the changed ones are analyzed only on a pass where it did not run. Each partition keeps the guards of
    /// the hourly step: a lock wait below half of <c>deadlock_timeout</c>, no lock request while a vacuum or an analyze works on it, and no
    /// ANALYZE by a role that may not run it. Not promoted is <see cref="StepOutcome.NotReady"/>.
    /// </summary>
    public static async Task<StepResult> AnalyzeRollupIfDueAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.Promoted)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not promoted yet");
        }

        StepResult? parent = null;
        if (await IsAnalyzeDueAsync(connection, table, utcNow, cancellationToken).ConfigureAwait(false))
        {
            parent = await AnalyzeAsync(connection, table, logger, cancellationToken).ConfigureAwait(false);
        }

        var recursed = parent is { Outcome: StepOutcome.Done } && connection.PostgreSqlVersion.Major < AnalyzeOnlyMajorVersion;
        var leaves = recursed ? 0 : await AnalyzeChangedLeavesAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
        if (parent is { } ran)
        {
            return ran.Outcome == StepOutcome.Done ? ran with { Count = leaves } : ran;
        }

        return leaves > 0
            ? new StepResult(StepOutcome.Done, $"analyzed {leaves} changed day partition(s) of {table.Parent}", leaves)
            : new StepResult(StepOutcome.NothingToDo, "analyzed within the last day");
    }

    /* Each changed day partition of the parent is analyzed in a transaction of its own under the lock timeout of the hourly step. A partition that
       is busy, held, or not the service role's to analyze is left for the next pass. Returns how many were analyzed. */
    internal static async Task<int> AnalyzeChangedLeavesAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var deadlockMs = await QueryStoreIntervalBrin.ReadDeadlockTimeoutMsAsync(connection, cancellationToken).ConfigureAwait(false);
        var lockMs = QueryStoreIntervalBrin.SummarizeLockTimeoutMs(deadlockMs);
        if (lockMs == 0)
        {
            return 0;
        }

        var changed = new List<string>();
        await using (var read = Command(connection, ChangedLeavesSql, ShortTimeoutSeconds))
        {
            AddText(read, table.Parent);
            AddText(read, table.DayPartition(DayStart(utcNow)));
            AddText(read, table.DayPartition(DayStart(utcNow).AddDays(-1)));
            read.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz,
                Value = DateTime.SpecifyKind(DayStart(utcNow).AddHours(1), DateTimeKind.Utc),
            });
            await using var reader = await read.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                changed.Add(reader.GetString(0));
            }
        }

        var analyzed = 0;
        foreach (var leaf in changed)
        {
            bool allowed;
            await using (var command = Command(connection, CanAnalyzeSql, ShortTimeoutSeconds))
            {
                AddText(command, leaf);
                allowed = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
            }

            bool busy;
            await using (var check = Command(connection, PartitionBusySql, ShortTimeoutSeconds))
            {
                AddText(check, leaf);
                busy = await check.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
            }

            if (!allowed || busy)
            {
                continue;
            }

            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, $"SET LOCAL lock_timeout = '{lockMs}ms';", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, $"ANALYZE {leaf};", AnalyzeTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                analyzed++;
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                logger.LogInformation(
                    "Query Store interval table {Table}: analyzing the changed day partition {Partition} hit a {Reason} after at most {LockMs} ms (deadlock_timeout is {DeadlockMs} ms); the next background pass retries.",
                    table.Parent, leaf, LockReason(ex), lockMs, deadlockMs);
            }
        }

        return analyzed;
    }

    /* Whether the parent was last analyzed more than AnalyzeEvery before utcNow, or never. */
    private static async Task<bool> IsAnalyzeDueAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, CancellationToken cancellationToken)
    {
        await using var command = Command(
            connection,
            "SELECT COALESCE((SELECT s.last_analyze AT TIME ZONE 'UTC' FROM pg_stat_user_tables AS s WHERE s.relid = to_regclass($1)) < $2, true);",
            ShortTimeoutSeconds);
        AddText(command, table.Parent);
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp,
            Value = DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified) - AnalyzeEvery,
        });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
    }

    /* Whether the relation $1 (schema-qualified) holds inherited statistics, the only kind an ANALYZE of a partitioned parent writes: the parent has no
       rows of its own. pg_stats is the view of pg_statistic that every role reads for the columns it may select. */
    internal const string InheritedStatisticsSql = @"
SELECT EXISTS
(
    SELECT 1
    FROM pg_stats AS s
    WHERE s.schemaname || '.' || s.tablename = $1
    AND   s.inherited
);";

    /// <summary>
    /// The first ANALYZE of a parent, whether or not it is promoted. A partitioned parent has statistics only once an ANALYZE writes them
    /// (autovacuum never does), and <see cref="AnalyzeIfDueAsync"/> waits for the promotion, so a parent made by a migration plans on the
    /// defaults above its scans (a grouping, a join) until its convert is done. This runs <see cref="AnalyzeAsync"/> when the parent is
    /// partitioned, holds no inherited statistics and was not analyzed within <see cref="AnalyzeEvery"/>: a parent with no rows is analyzed
    /// no more than once a day and not on every pass. A parent that has statistics is <see cref="StepOutcome.NothingToDo"/>, so the daily
    /// rule of <see cref="AnalyzeIfDueAsync"/> is the only one that analyzes it again.
    /// </summary>
    public static async Task<StepResult> AnalyzeIfUnanalyzedAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        bool hasStatistics;
        await using (var command = Command(connection, InheritedStatisticsSql, ShortTimeoutSeconds))
        {
            AddText(command, table.Parent);
            hasStatistics = (bool)(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
        }

        if (hasStatistics)
        {
            return new StepResult(StepOutcome.NothingToDo, $"{table.Parent} has statistics");
        }

        return await IsAnalyzeDueAsync(connection, table, utcNow, cancellationToken).ConfigureAwait(false)
            ? await AnalyzeAsync(connection, table, logger, cancellationToken).ConfigureAwait(false)
            : new StepResult(StepOutcome.NothingToDo, "analyzed within the last day");
    }

    /// <summary>
    /// The partition of <paramref name="partitions"/> whose bounds hold <paramref name="utcNow"/>: a day partition with both
    /// bounds, never the DEFAULT and never the legacy table (its lower bound is MINVALUE). Null when no day partition holds
    /// it. The partition is found by its bounds, never by its name (#7353).
    /// </summary>
    public static PartitionInfo? CurrentPartition(IEnumerable<PartitionInfo> partitions, DateTime utcNow)
    {
        foreach (var partition in partitions)
        {
            if (!partition.IsDefault && !partition.UpperUnbounded
                && partition.Lower.HasValue && partition.Upper.HasValue
                && partition.Lower.Value <= utcNow && utcNow < partition.Upper.Value)
            {
                return partition;
            }
        }

        return null;
    }

    /* Whether the connected role may ANALYZE the relation $1. ANALYZE by a role that may not does not fail: PostgreSQL skips the
       relation with a WARNING and the statement succeeds, so the answer has to come from the catalogs. The rule is the engine's:
       the owner (or a member of the owner role), the owner of the database, or on PostgreSQL 17 and later the MAINTAIN privilege.
       The privilege name sits inside a CASE so a server before 17, which has no such privilege, never evaluates it. */
    internal const string CanAnalyzeSql = @"
SELECT pg_has_role(c.relowner, 'USAGE')
    OR pg_has_role((SELECT d.datdba FROM pg_database AS d WHERE d.datname = current_database()), 'USAGE')
    OR CASE WHEN current_setting('server_version_num')::int >= 170000 THEN has_table_privilege(c.oid, 'MAINTAIN') ELSE false END
FROM pg_class AS c
WHERE c.oid = to_regclass($1);";

    /* Whether a VACUUM, an autovacuum or an auto-analyze is working on the relation $1 right now (#5594). The progress views are per
       database. A role that may not see another role's worker reads NULL there, which only means the lock timeout decides instead. */
    internal const string PartitionBusySql = @"
SELECT EXISTS
(
    SELECT 1
    FROM pg_stat_progress_vacuum AS v
    WHERE v.datid = (SELECT d.oid FROM pg_database AS d WHERE d.datname = current_database())
    AND   v.relid = to_regclass($1)
)
OR EXISTS
(
    SELECT 1
    FROM pg_stat_progress_analyze AS a
    WHERE a.datid = (SELECT d.oid FROM pg_database AS d WHERE d.datname = current_database())
    AND   a.relid = to_regclass($1)
);";

    /// <summary>How recent the last ANALYZE of the current partition must be for its statistics to count as fresh, in seconds (#7353):
    /// twice the background pass's hour, so one pass that lost a lock or found a vacuum running does not make them stale.</summary>
    public const int FreshStatisticsSeconds = 2 * 3600;

    /* Seconds from the last ANALYZE of the relation $1, by hand or by autovacuum, to $2 (the database's now() when $2 is NULL). NULL when
       it never was analyzed, or the counters were reset. */
    internal const string StatisticsAgeSql = @"
SELECT EXTRACT(EPOCH FROM COALESCE($2::timestamptz, now()) - GREATEST(s.last_analyze, s.last_autoanalyze))::double precision
FROM pg_stat_user_tables AS s
WHERE s.relid = to_regclass($1);";

    /// <summary>
    /// Whether the day partition of <paramref name="table"/> that holds <paramref name="utcNow"/> was analyzed within
    /// <see cref="FreshStatisticsSeconds"/> (#7353). The partition is the one <see cref="AnalyzeCurrentPartitionAsync"/> analyzes,
    /// found by the same bounds. False when no day partition holds the clock, or the partition was never analyzed: the wide read's
    /// tail is only cheap with statistics, so the guard prices it at the cold rate then. <paramref name="utcNow"/> picks the partition
    /// and, unless <paramref name="ageClock"/> is given, the age is measured to the database's <c>now()</c>; a test passes
    /// <paramref name="ageClock"/> to put the age on either side of <see cref="FreshStatisticsSeconds"/>.
    /// </summary>
    public static async Task<bool> CurrentPartitionHasFreshStatisticsAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, CancellationToken cancellationToken, DateTime? ageClock = null)
    {
        var current = CurrentPartition(await ReadPartitionsAsync(connection, table, cancellationToken).ConfigureAwait(false), utcNow);
        if (current is null)
        {
            return false;
        }

        await using var command = Command(connection, StatisticsAgeSql, ShortTimeoutSeconds);
        AddText(command, current.Name);
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz,
            Value = ageClock is { } at ? DateTime.SpecifyKind(at, DateTimeKind.Utc) : DBNull.Value,
        });
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is double age && age <= FreshStatisticsSeconds;
    }

    /* One warning per table per process: a store whose role may not ANALYZE would otherwise repeat it every hour. */
    private static readonly ConcurrentDictionary<string, byte> NotPermittedWarned = new(StringComparer.Ordinal);

    internal static void ResetNotPermittedWarnings() => NotPermittedWarned.Clear();

    /// <summary>
    /// The hourly ANALYZE of the day partition that holds <paramref name="utcNow"/> (#7353). Autovacuum can leave a new day's
    /// partition without statistics for most of the day when its workers are busy on bigger tables, and the planner then
    /// estimated a few hundred rows for millions and chose the wrong index. The partition is found by its bounds
    /// (<see cref="CurrentPartition"/>), so it works the same on every store, and only that one partition is analyzed: never
    /// the legacy table, never the DEFAULT. One transaction under a <c>lock_timeout</c> of half of <c>deadlock_timeout</c>
    /// (<see cref="QueryStoreIntervalBrin.SummarizeLockTimeoutMs"/>, so it is never the waiter that cancels a regular autovacuum,
    /// #5594) and the <see cref="AnalyzeTimeoutSeconds"/> deadline. A partition that <c>pg_stat_progress_vacuum</c> or
    /// <c>pg_stat_progress_analyze</c> shows a worker on is not asked for a lock, and a lock timeout is
    /// <see cref="StepOutcome.RetryLater"/> too, the one of the catalog read of the partitions included (a partition held under
    /// ACCESS EXCLUSIVE blocks that read, which waits under the same bound). A role that may not ANALYZE the partition (a store the service does not own) is
    /// <see cref="StepOutcome.NotReady"/>, logged once per process, and so is a <c>deadlock_timeout</c> too short to wait below.
    /// </summary>
    public static Task<StepResult> AnalyzeCurrentPartitionAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken) =>
        StepOnPartitionAsync(connection, table, utcNow, logger, LeafStep.Analyze, cancellationToken);

    /// <summary>
    /// <see cref="AnalyzeCurrentPartitionAsync"/> with <c>VACUUM</c> in place of <c>ANALYZE</c>, for the rollup tables' day partitions
    /// (the interval tables' step stays an ANALYZE). ANALYZE writes statistics and sets no all-visible bit, and the rollup partitions are
    /// insert-only, so an index-only scan of the current day's partition fetches the heap page of every row until a VACUUM has been through it,
    /// which autovacuum's insert trigger leaves to a fifth of the partition's rows. Every pass vacuums the partition; the statement is
    /// <c>VACUUM (ANALYZE)</c> only when its statistics are due (<see cref="HourlyAnalyzeDueSql"/>): it was never analyzed, or the rows changed since
    /// its last ANALYZE reach its own analyze threshold, the one autovacuum applies. The statement cannot run in a transaction block, so its
    /// <c>lock_timeout</c> is a session setting put back to the value it had, and every guard, the lock wait, the busy check, the permission
    /// check, the <see cref="AnalyzeTimeoutSeconds"/> deadline and the outcomes are those of the ANALYZE step.
    /// </summary>
    public static Task<StepResult> VacuumCurrentPartitionAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken) =>
        StepOnPartitionAsync(connection, table, utcNow, logger, LeafStep.Vacuum, cancellationToken);

    /// <summary>
    /// One last <c>VACUUM</c> of the day partition that closed before <paramref name="utcNow"/>'s day, for the rows of its last hour:
    /// the hourly rollups write an hour after it ends, so the partition's final hour lands after the day changed and after the last vacuum of
    /// the current-partition step. It runs while the partition's latest vacuum, by hand or by autovacuum, is older than one hour past its end
    /// (<see cref="StepOutcome.NothingToDo"/> after that), with the guards of <see cref="VacuumCurrentPartitionAsync"/>. That is one pass before
    /// the hour is out and one after it, and the statement is <c>VACUUM (ANALYZE)</c> only for a partition that was never analyzed and on the pass
    /// that ends the wait (the clock is one hour past the day's end) when rows changed since its last ANALYZE (<see cref="ClosedAnalyzeDueSql"/>).
    /// The changed-partition step of <see cref="AnalyzeRollupIfDueAsync"/> leaves the partition to this step while the wait lasts, so the day
    /// that closed is analyzed once, with its last hour in it.
    /// </summary>
    public static Task<StepResult> VacuumClosedPartitionAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken) =>
        StepOnPartitionAsync(connection, table, utcNow, logger, LeafStep.VacuumClosed, cancellationToken);

    private enum LeafStep
    {
        Analyze,
        Vacuum,
        VacuumClosed,
    }

    /// <summary>
    /// A test seam: awaited just before the <c>VACUUM</c> statement of <see cref="VacuumCurrentPartitionAsync"/> and <see cref="VacuumClosedPartitionAsync"/>,
    /// on the step's own connection, with the session's <c>lock_timeout</c> already set. Production code never sets it.
    /// </summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> BeforeVacuumSeam = new();

    /* Whether the day partition $1 was last vacuumed (by hand or by autovacuum) before $2, or never: a relation with no statistics row counts as
       never vacuumed. */
    internal const string VacuumDueSql = @"
SELECT COALESCE
(
    (
        SELECT GREATEST(s.last_vacuum, s.last_autovacuum) IS NULL OR GREATEST(s.last_vacuum, s.last_autovacuum) < $2::timestamptz
        FROM pg_stat_user_tables AS s
        WHERE s.relid = to_regclass($1)
    ),
    true
);";

    /* Whether the hourly step also analyzes the day partition $1: when it was never analyzed (no ANALYZE and no autoanalyze on record, or no
       statistics row at all), or when the rows changed since its last ANALYZE reach the partition's own analyze threshold, the one autovacuum
       applies: autovacuum_analyze_threshold + autovacuum_analyze_scale_factor * reltuples, each read from the partition's reloptions and else
       from the server setting. Read from the catalogs in the statement, so no process remembers it and a restart repeats nothing. */
    internal const string HourlyAnalyzeDueSql = @"
SELECT COALESCE
(
    (
        SELECT (s.last_analyze IS NULL AND s.last_autoanalyze IS NULL)
            OR s.n_mod_since_analyze >=
               COALESCE((SELECT o.option_value::float8 FROM pg_options_to_table(c.reloptions) AS o WHERE o.option_name = 'autovacuum_analyze_threshold'),
                        current_setting('autovacuum_analyze_threshold')::float8)
             + COALESCE((SELECT o.option_value::float8 FROM pg_options_to_table(c.reloptions) AS o WHERE o.option_name = 'autovacuum_analyze_scale_factor'),
                        current_setting('autovacuum_analyze_scale_factor')::float8)
             * GREATEST(c.reltuples, 0)
        FROM pg_class AS c
        JOIN pg_stat_user_tables AS s ON s.relid = c.oid
        WHERE c.oid = to_regclass($1)
    ),
    true
);";

    /* Whether the closed day's step also analyzes the day partition $1: when it was never analyzed, or when the vacuum about to run is the one
       that ends the wait ($2 is true: the clock is one hour past the day's end, so the rows of its last hour are in) and rows changed since its
       last ANALYZE. The changed-partition step leaves the partition to this step while the wait lasts, so one ANALYZE covers the closed day. */
    internal const string ClosedAnalyzeDueSql = @"
SELECT COALESCE
(
    (
        SELECT (s.last_analyze IS NULL AND s.last_autoanalyze IS NULL) OR ($2::boolean AND s.n_mod_since_analyze > 0)
        FROM pg_stat_user_tables AS s
        WHERE s.relid = to_regclass($1)
    ),
    true
);";

    /* VACUUM cannot run in a transaction block, so SET LOCAL is not available: the lock timeout is a session setting around the statement,
       put back to the value the session had also when the statement fails, hits the timeout or is cancelled. The ANALYZE option is added
       only when the caller's rule says the partition's statistics are due. */
    private static async Task VacuumAsync(NpgsqlConnection connection, string partition, int lockMs, bool analyze, CancellationToken cancellationToken)
    {
        string previous;
        await using (var read = Command(connection, "SELECT current_setting('lock_timeout');", ShortTimeoutSeconds))
        {
            previous = Convert.ToString(await read.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture) ?? "0";
        }

        await ExecuteAsync(connection, $"SET lock_timeout = '{lockMs}ms';", ShortTimeoutSeconds, null, cancellationToken).ConfigureAwait(false);
        try
        {
            if (BeforeVacuumSeam.Value is { } seam)
            {
                await seam(cancellationToken).ConfigureAwait(false);
            }

            await ExecuteAsync(connection, analyze ? $"VACUUM (ANALYZE) {partition};" : $"VACUUM {partition};", AnalyzeTimeoutSeconds, null, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            /* Runs after cancellation too, so it takes no token. A connection that broke ends its session, and its settings with it. */
            try
            {
                await using var restore = Command(connection, "SELECT set_config('lock_timeout', $1, false);", ShortTimeoutSeconds);
                AddText(restore, previous);
                await restore.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                /* The connection is gone. */
            }
        }
    }

    private static async Task<StepResult> StepOnPartitionAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, LeafStep step, CancellationToken cancellationToken)
    {
        /* The #5594 rule, the BRIN summarize's: an ANALYZE asks for SHARE UPDATE EXCLUSIVE, which a VACUUM or an auto-analyze holds, and a
           backend that waits on a regular autovacuum worker for longer than deadlock_timeout makes PostgreSQL cancel the worker. The
           current partition takes every insert, so insert-driven autovacuum keeps coming back to it, and this step must never be the
           waiter that cancels one. So it reads deadlock_timeout at run time, waits at most half of it, and does not ask at all while
           pg_stat_progress_vacuum or pg_stat_progress_analyze shows a worker on the partition. The wait covers the catalog read of the
           partitions too: a leaf held under ACCESS EXCLUSIVE blocks that read, and it ends as a lock timeout, which is RetryLater. */
        var deadlockMs = await QueryStoreIntervalBrin.ReadDeadlockTimeoutMsAsync(connection, cancellationToken).ConfigureAwait(false);
        var lockMs = QueryStoreIntervalBrin.SummarizeLockTimeoutMs(deadlockMs);
        if (lockMs == 0)
        {
            return new StepResult(
                StepOutcome.NotReady, $"deadlock_timeout is {deadlockMs} ms, too short to wait for a lock below it, so the {(step == LeafStep.Analyze ? "ANALYZE" : "VACUUM")} of a day partition of {table.Parent} does not run");
        }

        var verb = step == LeafStep.Analyze ? "analyzing" : "vacuuming";
        IReadOnlyList<PartitionInfo> partitions;
        try
        {
            await using var read = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await ExecuteAsync(connection, $"SET LOCAL lock_timeout = '{lockMs}ms';", ShortTimeoutSeconds, read, cancellationToken).ConfigureAwait(false);
            partitions = await ReadPartitionsAsync(connection, table, cancellationToken, read).ConfigureAwait(false);
            await read.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation(
                "Query Store interval table {Table}: reading the partitions to start {Verb} the current one hit a {Reason} after at most {LockMs} ms (deadlock_timeout is {DeadlockMs} ms); the next background pass retries.",
                table.Parent, verb, LockReason(ex), lockMs, deadlockMs);
            return new StepResult(StepOutcome.RetryLater, $"{LockReason(ex)} reading the partitions after at most {lockMs} ms");
        }

        var day = step == LeafStep.VacuumClosed ? utcNow.Date.AddDays(-1) : utcNow;
        var current = CurrentPartition(partitions, day);
        if (current is null)
        {
            return new StepResult(StepOutcome.NothingToDo, $"no day partition of {table.Parent} holds {Literal(day)}");
        }

        if (step == LeafStep.VacuumClosed)
        {
            bool due;
            await using (var probe = Command(connection, VacuumDueSql, ShortTimeoutSeconds))
            {
                AddText(probe, current.Name);
                probe.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz,
                    Value = DateTime.SpecifyKind(current.Upper!.Value.AddHours(1), DateTimeKind.Utc),
                });
                due = await probe.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
            }

            if (!due)
            {
                return new StepResult(StepOutcome.NothingToDo, $"{current.Name} was vacuumed after its day ended");
            }
        }

        bool allowed;
        await using (var command = Command(connection, CanAnalyzeSql, ShortTimeoutSeconds))
        {
            AddText(command, current.Name);
            allowed = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
        }

        if (!allowed)
        {
            var detail = $"the service role may not ANALYZE {current.Name}";
            if (NotPermittedWarned.TryAdd(table.Parent, 0))
            {
                logger.LogWarning(
                    "Query Store interval table {Table}: {Detail} (it is neither the owner nor holds MAINTAIN), so the hourly ANALYZE of the current partition is skipped. "
                    + "Collection is not affected. Give the service role ownership of the partitions, or MAINTAIN on PostgreSQL 17 and later, to keep the planner's statistics current.",
                    table.Parent, detail);
            }

            return new StepResult(StepOutcome.NotReady, detail);
        }

        bool busy;
        await using (var check = Command(connection, PartitionBusySql, ShortTimeoutSeconds))
        {
            AddText(check, current.Name);
            busy = await check.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
        }

        if (busy)
        {
            logger.LogDebug(
                "Query Store interval table {Table}: {Partition} is being vacuumed or analyzed, so its ANALYZE waits for the next background pass.", table.Parent, current.Name);
            return new StepResult(StepOutcome.RetryLater, $"{current.Name} is being vacuumed or analyzed, so it was not asked for a lock");
        }

        var started = System.Diagnostics.Stopwatch.StartNew();
        var analyzed = true;
        try
        {
            if (step == LeafStep.Analyze)
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, $"SET LOCAL lock_timeout = '{lockMs}ms';", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, $"ANALYZE {current.Name};", AnalyzeTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                analyzed = await VacuumAnalyzesAsync(connection, current, step, utcNow, cancellationToken).ConfigureAwait(false);
                await VacuumAsync(connection, current.Name, lockMs, analyzed, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (PostgresException ex) when (IsLockContention(ex))
        {
            logger.LogInformation(
                "Query Store interval table {Table}: {Verb} {Partition} hit a {Reason} after at most {LockMs} ms (deadlock_timeout is {DeadlockMs} ms); the next background pass retries.",
                table.Parent, verb, current.Name, LockReason(ex), lockMs, deadlockMs);
            return new StepResult(StepOutcome.RetryLater, $"{LockReason(ex)} after at most {lockMs} ms");
        }

        return new StepResult(
            StepOutcome.Done, $"{(step == LeafStep.Analyze ? "analyzed" : analyzed ? "vacuumed and analyzed" : "vacuumed")} {current.Name} in {started.Elapsed.TotalSeconds:F1} s", 1);
    }

    /* Whether the VACUUM of a day partition also analyzes it. The hourly step's rule is HourlyAnalyzeDueSql; the closed day's is
       ClosedAnalyzeDueSql, with the flag that the clock is one hour past the day's end. */
    private static async Task<bool> VacuumAnalyzesAsync(
        NpgsqlConnection connection, PartitionInfo partition, LeafStep step, DateTime utcNow, CancellationToken cancellationToken)
    {
        var closed = step == LeafStep.VacuumClosed;
        await using var command = Command(connection, closed ? ClosedAnalyzeDueSql : HourlyAnalyzeDueSql, ShortTimeoutSeconds);
        AddText(command, partition.Name);
        if (closed)
        {
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Boolean,
                Value = utcNow >= partition.Upper!.Value.AddHours(1),
            });
        }

        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }

    /// <summary>
    /// Phase A as one call, one pass of the background loop: arm (or re-arm a not-yet-valid CHECK that is close to S),
    /// validate (never when S is closer than <see cref="ValidateGuard"/>), promote (a lock timeout is retried
    /// <see cref="PromoteRetries"/> times, <see cref="PromoteRetryDelay"/> apart), and ANALYZE the parent only when this
    /// call did the promotion (#5571 review L1). When the table is still not promoted and S is closer than
    /// <see cref="ReArmWithin"/>, the CHECK is re-armed, valid or not. Stops at the first step that is not done and
    /// returns it; the next pass of the loop continues from the catalogs' state.
    /// </summary>
    public static Task<StepResult> RunPromotionAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken) =>
        RunPromotionAsync(connection, table, utcNow, logger, ArmRetryDelay, PromoteRetryDelay, cancellationToken);

    internal static async Task<StepResult> RunPromotionAsync(
        NpgsqlConnection connection,
        IntervalTable table,
        DateTime utcNow,
        ILogger logger,
        TimeSpan armRetryDelay,
        TimeSpan promoteRetryDelay,
        CancellationToken cancellationToken)
    {
        var arm = await ArmAsync(connection, table, utcNow, logger, armRetryDelay, cancellationToken).ConfigureAwait(false);
        if (arm.Outcome is StepOutcome.RetryLater or StepOutcome.NotReady)
        {
            return arm;
        }

        var validate = await ValidateAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
        if (validate.Outcome is StepOutcome.RetryLater or StepOutcome.NotReady or StepOutcome.Refused or StepOutcome.ReArmFirst)
        {
            return validate;
        }

        StepResult promote = default;
        for (var attempt = 0; attempt <= PromoteRetries; attempt++)
        {
            promote = await PromoteAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
            if (promote.Outcome != StepOutcome.RetryLater)
            {
                break;
            }

            if (attempt < PromoteRetries)
            {
                await Task.Delay(promoteRetryDelay, cancellationToken).ConfigureAwait(false);
            }
        }

        if (promote.Outcome == StepOutcome.Done)
        {
            try
            {
                await AnalyzeAsync(connection, table, logger, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(
                    "Query Store interval table {Table}: analyzing the parent after the promotion failed ({Message}); the daily ANALYZE retries.",
                    table.Parent, ex.Message);
            }

            return promote;
        }

        if (promote.Outcome is StepOutcome.RetryLater or StepOutcome.Refused)
        {
            var current = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
            if (!current.Promoted && current.CheckBound.HasValue && ShouldReArm(current.CheckBound.Value, utcNow))
            {
                await ArmCoreAsync(connection, table, utcNow, logger, armRetryDelay, 0, reArmValid: true, cancellationToken).ConfigureAwait(false);
            }
        }

        return promote;
    }

    /// <summary>
    /// Phase B, create-ahead. Creates every missing day from the newest partition's upper bound through today plus
    /// <see cref="DaysAhead"/>. Each day is one transaction under a 5 s lock timeout: <c>CREATE TABLE ... (LIKE parent)</c>
    /// with fillfactor 50, LOCK DEFAULT, move the day's rows out of DEFAULT into the new table (so the ATTACH's DEFAULT
    /// scan finds none and the attach cannot fail), then ATTACH. Any DEFAULT row is logged at Warning. Only after
    /// promotion; before it the result is <see cref="StepOutcome.NotReady"/>. Count is the days created.
    /// </summary>
    public static async Task<StepResult> CreateAheadAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.Promoted)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not promoted yet");
        }

        var partitions = await ReadPartitionsAsync(connection, table, cancellationToken).ConfigureAwait(false);
        var existing = new HashSet<string>(partitions.Select(p => p.Name), StringComparer.Ordinal);
        var created = 0;
        var drainedTotal = 0;
        foreach (var day in CreateAheadDays(NewestUpper(partitions), utcNow, table.HorizonDays))
        {
            var name = table.DayPartition(day);
            if (existing.Contains(name))
            {
                continue;
            }

            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(
                    connection,
                    $"CREATE TABLE {name} (LIKE {table.Parent} INCLUDING DEFAULTS) WITH (fillfactor = 50);",
                    ShortTimeoutSeconds,
                    transaction,
                    cancellationToken).ConfigureAwait(false);

                var drained = 0;
                if (state.DefaultExists)
                {
                    await ExecuteAsync(
                        connection, $"LOCK TABLE {table.Default} IN ACCESS EXCLUSIVE MODE;", ShortTimeoutSeconds, transaction, cancellationToken)
                        .ConfigureAwait(false);
                    await using var drain = Command(
                        connection,
                        $"WITH moved AS (DELETE FROM {table.Default} WHERE first_execution_time >= '{Literal(day)}'::timestamp "
                        + $"AND first_execution_time < '{Literal(day.AddDays(1))}'::timestamp RETURNING *) "
                        + $"INSERT INTO {name} SELECT * FROM moved;",
                        DrainTimeoutSeconds,
                        transaction);
                    drained = await drain.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await ExecuteAsync(
                    connection,
                    $"ALTER TABLE {table.Parent} ATTACH PARTITION {name} FOR VALUES FROM ('{Literal(day)}') TO ('{Literal(day.AddDays(1))}');",
                    ShortTimeoutSeconds,
                    transaction,
                    cancellationToken).ConfigureAwait(false);

                /* #5594: the attach cloned the parent's BRIN index with the parent's autosummarize, which is on when V171 made
                   the parent. The partitioned parent index cannot be altered, so the new leaf's copy is turned off here, in the
                   transaction that makes it, while nothing else can hold it. */
                await QueryStoreIntervalBrin.TurnOffInTransactionAsync(connection, transaction, name, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                created++;
                drainedTotal += drained;
                if (drained > 0)
                {
                    logger.LogWarning(
                        "Query Store interval table {Table}: moved {Rows} row(s) for {Day:yyyy-MM-dd} out of DEFAULT into {Partition}. "
                        + "Rows only reach DEFAULT when the clock is more than {DaysAhead} days ahead of the store or this step stalled.",
                        table.Parent, drained, day, name, DaysAhead);
                }
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                logger.LogWarning(
                    "Query Store interval table {Table}: creating {Partition} hit a {Reason} and rolled back; the next pass retries.",
                    table.Parent, name, LockReason(ex));
                return new StepResult(StepOutcome.RetryLater, LockReason(ex), created);
            }
        }

        if (state.DefaultExists)
        {
            await ReportDefaultRowsAsync(connection, table, logger, cancellationToken).ConfigureAwait(false);
        }

        return created > 0
            ? new StepResult(StepOutcome.Done, $"created {created} day partition(s), drained {drainedTotal} row(s)", created)
            : new StepResult(StepOutcome.NothingToDo, "the days ahead already exist", 0);
    }

    private static async Task ReportDefaultRowsAsync(
        NpgsqlConnection connection, IntervalTable table, ILogger logger, CancellationToken cancellationToken)
    {
        await using var command = Command(
            connection, $"SELECT count(*) FROM (SELECT 1 FROM {table.Default} LIMIT 1000) AS d;", ShortTimeoutSeconds);
        var rows = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
        if (rows > 0)
        {
            logger.LogWarning(
                "Query Store interval table {Table}: DEFAULT holds {Rows}{More} row(s). They are outside the day partitions "
                + "(a monitored clock far from the store's, or a stalled maintenance step); retention deletes them once they expire.",
                table.Parent, rows, rows >= 1000 ? "+" : string.Empty);
        }
    }

    /// <summary>
    /// Retention for the partitions: drops every bounded partition whose upper bound is at or before
    /// <c>utcNow - HorizonDays</c> (a whole expired day, and the legacy table once S is at or before the cutoff), oldest
    /// first, each in its own transaction under a 5 s lock timeout. A day that straddles the cutoff is kept until the whole
    /// day has expired. A lock timeout, or a deadlock with another session (#6317), stops the pass with <see cref="StepOutcome.RetryLater"/> (not an error); the rest
    /// waits for the next pass. Only after promotion. Count is the partitions dropped.
    /// </summary>
    public static async Task<StepResult> DropExpiredAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(connection, table, cancellationToken).ConfigureAwait(false);
        if (!state.Promoted)
        {
            return new StepResult(StepOutcome.NotReady, $"{table.Parent} is not promoted yet");
        }

        var partitions = await ReadPartitionsAsync(connection, table, cancellationToken).ConfigureAwait(false);
        var dropped = 0;
        foreach (var partition in ExpiredPartitions(partitions, Cutoff(utcNow, table.HorizonDays)))
        {
            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, LockTimeoutSql, ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, $"DROP TABLE IF EXISTS {partition.Name};", ShortTimeoutSeconds, transaction, cancellationToken).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                dropped++;
                logger.LogInformation(
                    "Query Store interval table {Table}: dropped expired partition {Partition} (upper bound {Upper:O}).",
                    table.Parent, partition.Name, partition.Upper);
            }
            catch (PostgresException ex) when (IsLockContention(ex))
            {
                /* #6317: the DROP is aborted as the deadlock victim under TimescaleDB when another session drops the same partition. */
                logger.LogInformation(
                    "Query Store interval table {Table}: dropping {Partition} hit a {Reason}; the next pass retries.",
                    table.Parent, partition.Name, LockReason(ex));
                return new StepResult(StepOutcome.RetryLater, LockReason(ex), dropped);
            }
        }

        return dropped > 0
            ? new StepResult(StepOutcome.Done, $"dropped {dropped} partition(s)", dropped)
            : new StepResult(StepOutcome.NothingToDo, "no partition has fully expired", 0);
    }

    /// <summary>
    /// Phase B as one call, for the start step and the hourly pass: converge a table that is not promoted yet
    /// (<see cref="ConvergeUnpromotedAsync"/>), then create-ahead and drop-expired. Returns the create-ahead result unless
    /// it was not done, then the drop's; a convergence that changed something adds to the count.
    /// </summary>
    public static async Task<StepResult> RunMaintenanceAsync(
        NpgsqlConnection connection, IntervalTable table, DateTime utcNow, ILogger logger, CancellationToken cancellationToken)
    {
        var converge = await ConvergeUnpromotedAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
        var ahead = await CreateAheadAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
        if (ahead.Outcome == StepOutcome.NotReady)
        {
            return converge.Outcome == StepOutcome.NotReady ? ahead : converge;
        }

        var drop = await DropExpiredAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);

        /* A pass that created days AND dropped days reports both counts, so the hourly "changed" tally is not short by
           the drops (#5571). */
        var result = ahead.Outcome == StepOutcome.Done ? ahead with { Count = ahead.Count + drop.Count } : drop;
        return converge.Outcome == StepOutcome.Done
            ? new StepResult(StepOutcome.Done, converge.Detail + "; " + result.Detail, Math.Max(converge.Count, 1) + (result.Outcome == StepOutcome.Done ? result.Count : 0))
            : result;
    }

    /// <summary>What one <see cref="RunMaintenancePassAsync"/> did: partitions created or dropped, and tables whose step failed.</summary>
    public readonly record struct PassResult(int Changed, int Failed);

    /// <summary>
    /// The hourly step (#5571): for each table, in order, <see cref="RunMaintenanceAsync"/> (converge a table that is not
    /// promoted: arm, one promote of a valid CHECK, re-arm before S; then create ahead with the DEFAULT drain, then drop
    /// expired days and the legacy table once it is bounded below the cutoff). It never validates and never ANALYZEs: both
    /// run on the background loop, off the sweep loop (#5571 review H1, M1). One table's failure is logged and counted and
    /// never stops the other table; a lock timeout (55P03) is <see cref="StepOutcome.RetryLater"/>, already logged once by
    /// the step, and is not a failure. If a failure closed the connection it is reopened for the next table. Shutdown
    /// (cancellation) propagates.
    /// </summary>
    public static Task<PassResult> RunMaintenancePassAsync(
        NpgsqlConnection connection, DateTime utcNow, ILogger logger, CancellationToken cancellationToken) =>
        RunMaintenancePassAsync(connection, All, utcNow, logger, cancellationToken);

    internal static async Task<PassResult> RunMaintenancePassAsync(
        NpgsqlConnection connection,
        IReadOnlyList<IntervalTable> tables,
        DateTime utcNow,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        var changed = 0;
        var failed = 0;
        foreach (var table in tables)
        {
            /* #5594: first, before any partition work, so the cancel loop ends even when the rest of the pass finds nothing to
               do or fails. Its own catch: a BRIN step that cannot run (a lock, a permission) is counted as a failure but never
               stops the table's partitions from being maintained. */
            try
            {
                var brin = await QueryStoreIntervalBrin.TurnOffAutosummarizeAsync(connection, table, logger, cancellationToken).ConfigureAwait(false);

                /* RetryLater still altered the indexes it got to (a lock timeout or a skipped index does not undo the others). */
                if (brin.Outcome is StepOutcome.Done or StepOutcome.RetryLater)
                {
                    changed += brin.Count;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger.LogWarning(
                    "Query Store interval table {Table}: turning BRIN autosummarize off failed ({Message}); the partitions are still maintained and the next pass retries.",
                    table.Parent, ex.Message);
                await ReopenAsync(connection, logger, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                var result = await RunMaintenanceAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
                if (result.Outcome == StepOutcome.Done)
                {
                    changed += result.Count;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger.LogWarning(
                    "Query Store interval table {Table}: partition maintenance failed ({Message}); the other table still runs and the next pass retries.",
                    table.Parent, ex.Message);

                await ReopenAsync(connection, logger, cancellationToken).ConfigureAwait(false);
            }

            /* #8549: after the partitions are maintained (a day dropped at retention is not built on, a new one is seen), the covering
               index on the wide table's closed day leaves. Its own catch, like the BRIN step: a build that cannot run never fails
               the partition work above, and a lock timeout is RetryLater, not a failure. */
            try
            {
                var cover = await QueryStoreIntervalWideCoverIndex.EnsureAsync(connection, table, utcNow, logger, cancellationToken).ConfigureAwait(false);
                if (cover.Outcome is StepOutcome.Done or StepOutcome.RetryLater)
                {
                    changed += cover.Count;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger.LogWarning(
                    "Query Store interval table {Table}: building the covering index on its closed day leaves failed ({Message}); the next pass retries.",
                    table.Parent, ex.Message);
                await ReopenAsync(connection, logger, cancellationToken).ConfigureAwait(false);
            }
        }

        return new PassResult(changed, failed);
    }

    /* A failure that closed the connection leaves the next table (and the next step) nothing to run on, so it is reopened. */
    private static async Task ReopenAsync(NpgsqlConnection connection, ILogger logger, CancellationToken cancellationToken)
    {
        if (connection.State == System.Data.ConnectionState.Open)
        {
            return;
        }

        try
        {
            await connection.CloseAsync().ConfigureAwait(false);
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception reopen) when (reopen is not OperationCanceledException)
        {
            logger.LogWarning("Query Store interval partition maintenance could not reopen its connection: {Message}", reopen.Message);
        }
    }

    /// <summary>
    /// The background task (#5571), launched at start, never awaited on the startup path and never throwing: wait
    /// <paramref name="delay"/>, then loop until shutdown, every <see cref="BackgroundInterval"/>: Phase A for each table
    /// that is not promoted (arm, validate, promote; each table on its own connection, one table's failure never stops the
    /// other), then, on the first pass and after any refusal, the Query Store index ensures
    /// (<see cref="QueryStoreBackgroundIndexes.RunDelayedAsync(NpgsqlDataSource, ILogger, TimeSpan, IReadOnlyList{QueryStoreBackgroundIndexes.IndexSpec}, CancellationToken)"/>)
    /// and promotion again for any table whose promotion was <see cref="StepOutcome.Refused"/> (a parent index had no
    /// legacy child, which the index ensure has just built), then the once-a-day ANALYZE of each promoted parent and the hourly
    /// ANALYZE of each table's current day partition (<see cref="AnalyzeCurrentPartitionAsync"/>, #7353). The
    /// VALIDATE and a concurrent <c>CREATE INDEX CONCURRENTLY</c> on the legacy table conflict, so the indexes wait for
    /// Phase A. The loop is serial, so one VALIDATE runs at a time per table, and none of it ever runs inside a
    /// convergence step's budget (#5571 review H1, M1).
    /// </summary>
    public static Task RunDelayedAsync(
        NpgsqlDataSource postgres,
        ILogger logger,
        TimeSpan delay,
        IReadOnlyList<QueryStoreBackgroundIndexes.IndexSpec> specs,
        CancellationToken cancellationToken) =>
        RunDelayedAsync(
            logger,
            delay,
            BackgroundInterval,
            All,
            async (table, token) =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStorePartitions, token).ConfigureAwait(false);
                return await RunPromotionAsync(connection, table, DateTime.UtcNow, logger, token).ConfigureAwait(false);
            },
            async (table, token) =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStorePartitions, token).ConfigureAwait(false);
                return await AnalyzeIfDueAsync(connection, table, DateTime.UtcNow, logger, token).ConfigureAwait(false);
            },
            token => QueryStoreBackgroundIndexes.RunDelayedAsync(postgres, logger, TimeSpan.Zero, specs, token),
            cancellationToken,
            async (table, token) =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStorePartitions, token).ConfigureAwait(false);
                return await QueryStoreIntervalBrin.SummarizeNewRangesAsync(connection, table, logger, token).ConfigureAwait(false);
            },
            async (table, token) =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStorePartitions, token).ConfigureAwait(false);
                return await AnalyzeCurrentPartitionAsync(connection, table, DateTime.UtcNow, logger, token).ConfigureAwait(false);
            },
            async (table, token) =>
            {
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStorePartitions, token).ConfigureAwait(false);
                return await AnalyzeIfUnanalyzedAsync(connection, table, DateTime.UtcNow, logger, token).ConfigureAwait(false);
            });

    /// <summary>
    /// <see cref="RunDelayedAsync(NpgsqlDataSource, ILogger, TimeSpan, IReadOnlyList{QueryStoreBackgroundIndexes.IndexSpec}, CancellationToken)"/> with the actions injected, so the order, the repetition and the isolation run without a store.
    /// <paramref name="analyzeFirst"/> runs for every table at the top of each pass, before the pass's first promotion step: a parent that holds no inherited statistics
    /// (<see cref="AnalyzeIfUnanalyzedAsync"/>) is analyzed before any arm, VALIDATE or promotion, because one table's VALIDATE can run for hours and the other table's
    /// parent would plan on defaults until it ended.
    /// </summary>
    internal static async Task RunDelayedAsync(
        ILogger logger,
        TimeSpan delay,
        TimeSpan interval,
        IReadOnlyList<IntervalTable> tables,
        Func<IntervalTable, CancellationToken, Task<StepResult>> promote,
        Func<IntervalTable, CancellationToken, Task<StepResult>> analyze,
        Func<CancellationToken, Task> ensureIndexes,
        CancellationToken cancellationToken,
        Func<IntervalTable, CancellationToken, Task<StepResult>>? summarize = null,
        Func<IntervalTable, CancellationToken, Task<StepResult>>? analyzeCurrent = null,
        Func<IntervalTable, CancellationToken, Task<StepResult>>? analyzeFirst = null)
    {
        try
        {
            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);

            var indexesEnsured = false;
            for (var pass = 0; ; pass++)
            {
                var quiet = pass > 0;
                if (analyzeFirst is not null)
                {
                    foreach (var table in tables)
                    {
                        await TryStepAsync(logger, table, "first analyze", analyzeFirst, quiet: true, cancellationToken).ConfigureAwait(false);
                    }
                }

                var refused = new List<IntervalTable>();
                foreach (var table in tables)
                {
                    if (await TryStepAsync(logger, table, "promotion", promote, quiet, cancellationToken).ConfigureAwait(false) == StepOutcome.Refused)
                    {
                        refused.Add(table);
                    }
                }

                if (!indexesEnsured || refused.Count > 0)
                {
                    try
                    {
                        await ensureIndexes(cancellationToken).ConfigureAwait(false);
                        indexesEnsured = true;
                    }
                    catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                    {
                        logger.LogWarning("Query Store index ensure failed after the partition steps: {Message}", ex.Message);
                    }
                }

                foreach (var table in refused)
                {
                    await TryStepAsync(logger, table, "promotion", promote, quiet, cancellationToken).ConfigureAwait(false);
                }

                foreach (var table in tables)
                {
                    await TryStepAsync(logger, table, "analyze", analyze, quiet: true, cancellationToken).ConfigureAwait(false);
                }

                /* #7353: the hourly ANALYZE of the day partition that holds now. Autovacuum's analyze of a new day's partition can wait
                   a day behind busier tables, and the planner then reads the wide table's newest hours with no statistics. A failure
                   is logged by TryStepAsync and never stops the BRIN summarize below or the next pass. */
                if (analyzeCurrent is not null)
                {
                    foreach (var table in tables)
                    {
                        await TryStepAsync(logger, table, "current partition analyze", analyzeCurrent, quiet: true, cancellationToken).ConfigureAwait(false);
                    }
                }

                /* #5594: the BRIN indexes are summarized here, hourly, because autosummarize is off and a VACUUM only summarizes
                   when it finishes. Never the waiter that cancels an autovacuum (see QueryStoreIntervalBrin). */
                if (summarize is not null)
                {
                    foreach (var table in tables)
                    {
                        await TryStepAsync(logger, table, "BRIN summarize", summarize, quiet: true, cancellationToken).ConfigureAwait(false);
                    }
                }

                await Task.Delay(NextPassDelay(DateTime.UtcNow, interval), cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            logger.LogInformation("Query Store interval partition background task was cancelled at shutdown; the next start continues from the catalogs' state.");
        }
        catch (Exception ex)
        {
            logger.LogInformation(
                "Query Store interval partition background task stopped at shutdown: {ExceptionType}: {Message}; the next start continues.",
                ex.GetType().Name, ex.Message);
        }
    }

    /// <summary>How long after 00:00 UTC the background pass that analyzes the new day's partition runs.</summary>
    public static readonly TimeSpan DayChangeGrace = TimeSpan.FromMinutes(1);

    /// <summary>
    /// The wait before the next background pass (#7353): <paramref name="interval"/>, or less when the UTC day changes sooner. A new
    /// day's partition has no statistics until the hourly ANALYZE reaches it, and a pass that fell anywhere in the hour left the wide
    /// read's newest hours without them for up to an hour after midnight. A pass <see cref="DayChangeGrace"/> past midnight closes
    /// that to about a minute. The clock is passed in, so the figure is a pure function of it.
    /// </summary>
    internal static TimeSpan NextPassDelay(DateTime utcNow, TimeSpan interval)
    {
        var dayChange = utcNow.Date + DayChangeGrace;
        if (dayChange <= utcNow)
        {
            dayChange = dayChange.AddDays(1);
        }

        var untilDayChange = dayChange - utcNow;
        return untilDayChange < interval ? untilDayChange : interval;
    }

    private static async Task<StepOutcome?> TryStepAsync(
        ILogger logger,
        IntervalTable table,
        string what,
        Func<IntervalTable, CancellationToken, Task<StepResult>> step,
        bool quiet,
        CancellationToken cancellationToken)
    {
        try
        {
            var result = await step(table, cancellationToken).ConfigureAwait(false);
            var level = quiet && result.Outcome is StepOutcome.NothingToDo or StepOutcome.NotReady ? LogLevel.Debug : LogLevel.Information;
            logger.Log(
                level, "Query Store interval table {Table}: {Step} step ended {Outcome} ({Detail}).", table.Parent, what, result.Outcome, result.Detail);
            return result.Outcome;
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger.LogWarning(
                "Query Store interval table {Table}: the {Step} step failed ({Message}); the other table still runs and the background task tries again in an hour.",
                table.Parent, what, ex.Message);
            return null;
        }
    }
}
