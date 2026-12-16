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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The exact stamp-grain rollup of <c>collect.query_store_interval_wide</c> (#5582, V173): per (collection_time, server,
/// database, module, query_hash), the PARTIALS a Query Store panel combines (counts, sums, minima, maxima and the
/// execution-weighted products), so a fleet-day panel reads about a sixth of the bytes per wide row it replaces
/// (the field numbers are in the PR for #5582). The grain is the exact stamp, not the hour, so a bucketed panel gets the
/// same minute buckets the wide read gives. The compiler combines these partials with the same expressions it combines
/// the single-scan base CTE's partials with, so the answer is the wide table's answer.
///
/// <para><b>Validity is per (server, hour).</b> <c>collect.query_store_compose_stamp_built</c> keeps one row per pair with
/// <c>late_seq</c> (the number of transactions that landed a late row in the pair, bumped by the row triggers on the wide
/// table, once per pair per transaction) and <c>built_seq</c> (the value the builder read BEFORE it
/// aggregated). A pair is valid only while the two are equal. <c>collect.query_store_compose_stamp_hours</c> records which
/// hours the builder has done. The keys are per server for V168's reason: each server's apply is its own transaction, and a
/// fleet-wide hour row would queue 43 appliers on one tuple.</para>
///
/// <para><b>The build, one transaction per hour</b> (<see cref="BuildHourAsync"/>): (0) a transaction advisory lock on the hour,
/// so two services never build one hour at once; (0b) the margin guard (<see cref="OpenWriterSql"/>), which defers the hour while
/// a writing transaction that could hold an unmarked row of it is open; (1) a plain <c>SELECT</c> of each of the hour's pairs'
/// <c>late_seq</c>, BEFORE the aggregation (that order is what keeps the rollup exact: see <see cref="ReadPairsSql"/>); (2) delete the hour's rollup rows; (3) insert them from the
/// wide table; (4) upsert every pair of the hour with <c>built_seq</c> = the value read in (1), 0 for a pair that did not
/// exist; (5) upsert the hour. A writer whose bump is not committed at (1), or whose pair appears after (1), leaves the pair
/// stale (its <c>late_seq</c> ends above the <c>built_seq</c> written in (4), or its row is inserted with <c>built_seq</c>
/// NULL), which is safe: the next tick rebuilds the hour. A writer that bumps a pair the build has already upserted waits for the
/// build's commit on that row, from (4) on.</para>
///
/// <para><b>Whole hour or stale servers.</b> A build of an hour the hours table has not recorded, and a build of an hour whose pairs are ALL stale (every
/// hour after a rung that adds a ledger column), covers every server of the hour with no server filter. A build of a recorded hour with some valid pairs
/// covers only the servers whose pair is stale (the <c>stale</c> column of <see cref="ReadPairsSql"/>, read in the same statement as <c>late_seq</c>): the
/// server filter (<see cref="ServerFilterSql"/>) is on the stamp, hash-hourly and top-hourly deletes and inserts, and the upsert of step (4) names only
/// those servers, so a valid pair's rows and ledger row are not written. The fleet table spans servers: its hour is rebuilt whole from the hour's stamp rows
/// (no wide-table read) whenever any server was rebuilt. A pair a late writer bumps or creates after step (1) is outside the set or above the value
/// step (4) writes, so it stays stale for the next tick.</para>
///
/// <para><b>Order:</b> stale hours first (a stale hour is one the compiler can no longer serve from the rollup), then the hours
/// the builder has never done, newest first, so the default one-day window is servable after about 21 builds rather than after
/// the whole backlog. An hour is built once it is <see cref="BuildLag"/> (90 minutes, #7762) old, when most rows of it have stopped
/// changing (about H + 1:05 to H + 1:15, estimated). The trigger (V251) marks every row of an hour written from H + 1 h on, so a write after the build
/// makes the hour stale and the next tick (a 15-minute timer, #7762) rebuilds it; not every hour is rebuilt, and an hour is built 1 + p times, p the
/// share of hours written after their first build.</para>
///
/// <para><b>The partial columns come from one table</b> (<see cref="PartialColumnMap"/>): the CREATE TABLE in the V173 rung is a
/// literal (a shipped migration is never regenerated), a test pins it equal to the map, and the builder's expressions and the
/// compiler's lookups are generated from the map. They are never <c>double precision</c>.</para>
///
/// <para><b>No Lite twin:</b> Lite has no PostgreSQL store.</para>
/// </summary>
public static class QueryStoreComposeStamp
{
    /// <summary>The store schema version of the rung that creates the tables and the triggers (V173).</summary>
    public const int RungVersion = 173;

    public const string Table = "collect.query_store_compose_stamp";
    public const string BuiltTable = "collect.query_store_compose_stamp_built";
    public const string HoursTable = "collect.query_store_compose_stamp_hours";
    public const string TriggerFunction = "collect.query_store_compose_stamp_mark_late";
    public const string InsertTrigger = "trg_query_store_compose_stamp_late_ins";
    public const string UpdateTrigger = "trg_query_store_compose_stamp_late_upd";

    /// <summary>The minutes behind <see cref="BuildLag"/>. The one number: <see cref="PlanSql"/> is built from it, so the constant and the
    /// planner cannot drift.</summary>
    public const int BuildLagMinutes = 90;

    /// <summary>The same lag as SQL text, for <see cref="PlanSql"/> (a constant cannot be built from the int). A live test builds an hour at the lag and one
    /// minute before it, so a change to one and not the other fails.</summary>
    internal const string BuildLagSql = "interval '90 minutes'";

    /// <summary>How old an hour must be before the builder does it: build hour H once now is at least H + this (#7762: 90 minutes, from 3 hours, so
    /// the newest hours leave the panel's tail sooner).
    /// <para><b>Why 90 minutes is safe.</b> The row trigger (V251, <see cref="WhenOffset"/> zero) marks every row of hour H written from H + 1 h on. A row
    /// of H written before H + 1 h is unmarked, and the writer that wrote it began its transaction before H + 1 h. The build starts at H + 1 h 30 min at the
    /// earliest, so a transaction that began in hour H must stay open for over 30 minutes to be open at the build. The collector's transactions last
    /// seconds (a command times out at 10 s), so that margin only sets how often a build defers. The correctness is the open-writer guard
    /// (<see cref="OpenWriterSql"/>, <see cref="WriterGuardSql"/>): it defers the build while any writer that began before H + 1 h is open, so after it
    /// passes every writer of an unmarked row of H has finished and every later writer's rows are marked. The lag never carries the proof.</para>
    /// </summary>
    public static readonly TimeSpan BuildLag = TimeSpan.FromMinutes(BuildLagMinutes);

    /// <summary>The trigger marks a row whose hour is more than this before the hour of the writer's clock (the <c>WHEN</c> offset). Zero from V251
    /// (#7762), one hour in V173's literal: a row is marked from H + 1 h on (it was H + 2 h). More rows are marked, each costing one upsert per (server,
    /// hour) per transaction, so a build or two more an hour rebuilds an hour that was written after its first build (estimated 1 + p builds an hour,
    /// p the share of hours written after their first build). The offset is a literal in the rung (a shipped migration is never edited);
    /// <see cref="LateMarkThresholdSql"/> is the same text, kept here for a test to compare to the rung. The rung does not read it.</summary>
    public static readonly TimeSpan WhenOffset = TimeSpan.Zero;

    /// <summary>The row trigger's threshold from V251: the hour of the writer's clock (UTC). A row older than it is marked.</summary>
    public const string LateMarkThresholdSql = "date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC')";

    /// <summary>
    /// How far past the start of hour H an open writer can still hold an UNMARKED row of H: one hour (the hour itself) plus <see cref="WhenOffset"/>.
    /// A row of H is unmarked only while the writer's clock is before H + 1 h, and the writer's transaction began no later than that write. Both
    /// guards (<see cref="OpenWriterSql"/> and <see cref="BlockedByWriterTail"/>) take this one literal, so they cannot disagree.
    /// </summary>
    public const string WriterGuardSql = "interval '1 hour'";

    /// <summary>The most hours one tick builds (about 2.6 s each cold, 400 K wide rows at 6.5 us).</summary>
    public const int MaxBuildsPerTick = 6;

    /// <summary>The wall-clock budget of one tick: no new build starts once this has passed.</summary>
    public static readonly TimeSpan MaxTickDuration = TimeSpan.FromMinutes(10);

    /// <summary>The most backlog hours (see <see cref="Build.Backlog"/>) one tick builds on top of its <see cref="MaxBuildsPerTick"/> (#6865).</summary>
    public const int MaxExtraBacklogBuilds = 24;

    /// <summary>The wall-clock budget of a tick's extra backlog builds (#6865): no extra build starts once they have run this long. It is a fraction of
    /// <see cref="MaxTickDuration"/> (the normal six builds take about 21 s of it). At that speed (about 3.5 s a build) the budget would allow about 50
    /// hours, so <see cref="MaxExtraBacklogBuilds"/> (24, which makes 6 + 24 = 30 hours a tick) is what ends the extras, and the budget binds only when a
    /// build takes more than about 7.5 s (3 minutes over 24 builds).</summary>
    public static readonly TimeSpan ExtraBacklogBudget = TimeSpan.FromMinutes(3);

    /// <summary>The server-side <c>statement_timeout</c> each build's transaction runs under.</summary>
    public const int BuildStatementTimeoutSeconds = 60;

    private const int CommandTimeoutSeconds = BuildStatementTimeoutSeconds + 30;

    /// <summary>The store schema version of the rung that creates <see cref="FailuresTable"/> (V189, #5867). The number is the next
    /// free rung when this was written; it is renumbered at merge if another rung took it first.</summary>
    public const int FailuresRungVersion = 189;

    /// <summary>The failure record of each hour whose last build threw (#5867): one row per hour, removed when the hour builds.</summary>
    public const string FailuresTable = "collect.query_store_compose_stamp_failures";

    /// <summary>How often the service runs the compose build (#7762): the 15-minute timer's period. The worker's timer reads this.</summary>
    public static readonly TimeSpan ComposeTickInterval = TimeSpan.FromMinutes(15);

    /// <summary>How long failures of one compose hour (or one hash day) go on before it is retried once a day (#5867, #7762): three hours. Three,
    /// because the failures a retry cures (a deadlock, a lock or serialization failure, a dropped connection, a restart of the store) clear
    /// within an hour or two: past that, a retry every tick only repeats the error and spends the build's timeout every tick. It was three
    /// failures of an hourly tick, and it stays three hours of the 15-minute tick (#7762) so a short fault does not hold an hour or a day back for a day.</summary>
    public static readonly TimeSpan ComposeBackoffAfter = TimeSpan.FromHours(3);

    /// <summary>The consecutive compose-build failures after which an hour is retried once a day: <see cref="ComposeBackoffAfter"/> at one
    /// attempt per <see cref="ComposeTickInterval"/> (twelve). The compose rollup's failure record, the hash daily rollup's
    /// failure record (<c>QueryStoreHashDaily</c>, which runs in the same tick), the self-alert and <c>get_store_metrics</c> all read this one count.</summary>
    public static readonly int ComposeFailuresBeforeBackoff = (int)(ComposeBackoffAfter / ComposeTickInterval);

    /// <summary>How long an hour in backoff waits between attempts (#5867): one attempt, and one WARN, a day.</summary>
    public static readonly TimeSpan BackoffInterval = TimeSpan.FromDays(1);

    /// <summary>
    /// The <c>statement_timeout</c> of the attempt that follows a statement timeout (#5867): four times <see cref="BuildStatementTimeoutSeconds"/>,
    /// 240 s. The normal timeout is sized for the normal hour (about 2.6 s cold); an hour that runs past 60 s is over 20 times that,
    /// and four times the timeout gives it room up to about 90 times the normal hour while staying well under the tick's
    /// <see cref="MaxTickDuration"/> of 10 minutes, so even this attempt, which the tick runs after the other hours, leaves most of the
    /// budget. A build that times out under it too backs off at once: the next tick's attempt would be the same build under the same timeout.
    /// </summary>
    public const int ExtendedBuildStatementTimeoutSeconds = BuildStatementTimeoutSeconds * 4;

    /// <summary>PostgreSQL's SQLSTATE for a statement cancelled by <c>statement_timeout</c> (<c>query_canceled</c>).</summary>
    public const string StatementTimeoutSqlState = "57014";

    internal static string StatementTimeoutSql(int seconds) =>
        "SET LOCAL statement_timeout = '" + seconds.ToString(System.Globalization.CultureInfo.InvariantCulture) + "s'";

    /// <summary>The alias the compiler gives the fact relation in a partial's text (<c>ComposeCompiler.FactAlias</c>). The
    /// map's <see cref="PartialColumn.FactExpression"/> is written over it, verbatim the text <c>TryBuildPartialValueExpr</c>
    /// adds to its <c>PartialColumns</c>, and the builder reads the wide table under the same alias.</summary>
    public const string FactAlias = "f";

    /// <summary>
    /// The server filter of every wide-table build statement (the stamp, hash-hourly and top-hourly inserts): <c>$2</c> is the servers to
    /// build, or NULL for every server of the hour. A NULL array applies no filter, so a whole-hour build reads every server. The parameter is
    /// typed by its cast, so a NULL binds as an untyped array.
    /// </summary>
    internal const string ServerFilterSql = "($2::integer[] IS NULL OR " + FactAlias + ".server_id = ANY($2::integer[]))";

    /// <summary>One partial a Query Store panel can ask for, and the rollup column that holds it.</summary>
    /// <param name="Column">The rollup column.</param>
    /// <param name="SqlType">The column's type: <c>numeric</c> for a sum (<c>SUM(bigint)</c> is numeric), <c>bigint</c> for
    /// a count, a minimum or a maximum. Never <c>double precision</c>.</param>
    /// <param name="FactExpression">The aggregate over one group of wide rows, over <see cref="FactAlias"/>, as the
    /// compiler writes it. The compiler finds its partial in the map by this text.</param>
    public sealed record PartialColumn(string Column, string SqlType, string FactExpression);

    /// <summary>
    /// The one table that says which rollup column holds which partial (#5582). Every partial that
    /// <c>ComposeCompiler.TryBuildPartialValueExpr</c> can ask for over a Query Store measure and a valid aggregate is here
    /// (a test walks the compiler and fails on one that is not): the cumulative <c>execution_count</c> (Sum, Avg, Min, Max;
    /// Count is <c>wide_rows</c>), the gauges <c>max_duration_us</c> and <c>max_cpu_time_us</c> (Avg, Min, Max), and the
    /// execution-weighted products <c>avg_duration_us * execution_count</c> and <c>avg_cpu_time_us * execution_count</c>,
    /// whose weight is <c>SUM(execution_count)</c>, which is <c>ec_sum</c>. An average partial is the sum and the count of
    /// NON-NULL values, so a NULL is not averaged. Order is the column order of the table: the 8-byte columns first.
    /// </summary>
    public static IReadOnlyList<PartialColumn> PartialColumnMap { get; } = new[]
    {
        new PartialColumn("wide_rows", "bigint", "COUNT(*)"),
        new PartialColumn("ec_count", "bigint", "COUNT(f.execution_count)"),
        new PartialColumn("ec_min", "bigint", "MIN(f.execution_count)"),
        new PartialColumn("ec_max", "bigint", "MAX(f.execution_count)"),
        new PartialColumn("maxdur_count", "bigint", "COUNT(f.max_duration_us)"),
        new PartialColumn("maxdur_min", "bigint", "MIN(f.max_duration_us)"),
        new PartialColumn("maxdur_max", "bigint", "MAX(f.max_duration_us)"),
        new PartialColumn("maxcpu_count", "bigint", "COUNT(f.max_cpu_time_us)"),
        new PartialColumn("maxcpu_min", "bigint", "MIN(f.max_cpu_time_us)"),
        new PartialColumn("maxcpu_max", "bigint", "MAX(f.max_cpu_time_us)"),
        new PartialColumn("ec_sum", "numeric", "SUM(f.execution_count)"),
        new PartialColumn("maxdur_sum", "numeric", "SUM(f.max_duration_us)"),
        new PartialColumn("maxcpu_sum", "numeric", "SUM(f.max_cpu_time_us)"),
        new PartialColumn("dur_wsum", "numeric", "SUM(f.avg_duration_us * f.execution_count)"),
        new PartialColumn("cpu_wsum", "numeric", "SUM(f.avg_cpu_time_us * f.execution_count)"),
    };

    /// <summary>The key columns of the grain, after <c>collection_time</c>.</summary>
    public static readonly IReadOnlyList<string> DimensionColumns = new[] { "server_id", "database_name", "module_name", "query_hash" };

    /// <summary>The rollup column that holds <paramref name="factExpression"/> (the compiler's text of a partial), or null.</summary>
    public static PartialColumn? ColumnFor(string factExpression) =>
        PartialColumnMap.FirstOrDefault(c => string.Equals(c.FactExpression, factExpression, StringComparison.Ordinal));

    /// <summary>
    /// The three tables, the index, the trigger function and the two row triggers, as the V173 rung runs them. Idempotent,
    /// catalog-only: the tables are created empty and the triggers are created on the partitioned PARENT, which clones them
    /// onto every leaf that exists and onto every leaf created or attached later. The rung writes no GRANT (the <c>collect</c>
    /// schema's blanket SELECT covers a new table). A shipped migration is never edited: change the rollup in a new rung.
    /// </summary>
    public const string CreateSql = """
/* V173 (#5582): the exact stamp-grain rollup of query_store_interval_wide, its per-(server, hour) validity record, the
   hours the builder has done, and the row triggers that mark a pair stale when a row lands in (or leaves) an hour that
   the builder may already have done. Naive UTC throughout. The service builds the rollup; the function writes only the
   validity table, the rung's own bookkeeping. */
CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp
(
    collection_time timestamp NOT NULL,
    wide_rows bigint NOT NULL,
    ec_count bigint,
    ec_min bigint,
    ec_max bigint,
    maxdur_count bigint,
    maxdur_min bigint,
    maxdur_max bigint,
    maxcpu_count bigint,
    maxcpu_min bigint,
    maxcpu_max bigint,
    server_id integer NOT NULL,
    database_name text,
    module_name text,
    query_hash text,
    ec_sum numeric,
    maxdur_sum numeric,
    maxcpu_sum numeric,
    dur_wsum numeric,
    cpu_wsum numeric
);

/* No unique index: a one-day range read scans the index leaves in range, and a five-column unique key is about a third
   more cold I/O than the read it would guard. The grain is held by the builder's GROUP BY and its one-transaction
   DELETE and INSERT under the validity rows' locks. The index is B-tree-deduplicated (about 2,600 distinct keys a day). */
CREATE INDEX IF NOT EXISTS ix_query_store_compose_stamp_time_server
ON collect.query_store_compose_stamp (collection_time, server_id);

CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp_built
(
    server_id integer NOT NULL,
    hour timestamp NOT NULL,
    late_seq bigint NOT NULL DEFAULT 0,
    built_seq bigint,
    built_at timestamp,
    source_rows bigint,
    stamp_rows bigint,
    CONSTRAINT pk_query_store_compose_stamp_built PRIMARY KEY (server_id, hour)
);

CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp_hours
(
    hour timestamp NOT NULL,
    built_at timestamp NOT NULL,
    CONSTRAINT pk_query_store_compose_stamp_hours PRIMARY KEY (hour)
);

CREATE OR REPLACE FUNCTION collect.query_store_compose_stamp_mark_late() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $f$
/* A (server, hour) is bumped at most once per transaction, for V168's reason: an apply is one statement, so tens of
   thousands of late rows would otherwise update the same validity row again and again, each update leaving another
   version of the tuple inside the one transaction, and the batch grows quadratically. One bump is enough: the builder
   reads late_seq before it aggregates, and the batch's rows commit together with the bump. The pairs
   already bumped are kept in a transaction-local setting (set_config(.., true)), which a rolled-back savepoint undoes
   together with the bump it recorded. Each key is server_id:hour-number between commas (hour-number is whole hours since
   1970-01-01), so one lookup is a substring test. After a commit the setting reads back as an empty string, not NULL.
   An UPDATE marks the hour it moves a row OUT of (OLD) as well as the hour it lands in (NEW): the open interval's row is
   refreshed with a newer collection_time, so a built hour loses a row. The threshold is the writer's own clock, not the
   transaction start: a writer transaction open longer than the build lag could otherwise land a row in a built hour
   unmarked. */
DECLARE
    threshold timestamp := date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC') - interval '1 hour';
    marked text := coalesce(nullif(current_setting('darling.query_store_compose_stamp_marked', true), ''), ',');
    sn integer;
    hn timestamp;
    kn text;
    so integer;
    ho timestamp;
    ko text;
BEGIN
    IF NEW.collection_time < threshold THEN
        sn := NEW.server_id;
        hn := date_trunc('hour', NEW.collection_time);
        kn := ',' || sn || ':' || (extract(epoch FROM hn)::bigint / 3600) || ',';
        IF position(kn IN marked) > 0 THEN
            kn := NULL;
        END IF;
    END IF;

    IF TG_OP = 'UPDATE' THEN
        IF OLD.collection_time < threshold THEN
            so := OLD.server_id;
            ho := date_trunc('hour', OLD.collection_time);
            ko := ',' || so || ':' || (extract(epoch FROM ho)::bigint / 3600) || ',';
            IF position(ko IN marked) > 0 OR ko IS NOT DISTINCT FROM kn THEN
                ko := NULL;
            END IF;
        END IF;
    END IF;

    IF kn IS NULL AND ko IS NULL THEN
        RETURN NULL;
    END IF;

    INSERT INTO collect.query_store_compose_stamp_built AS b (server_id, hour, late_seq)
    SELECT v.s, v.h, 1
    FROM (VALUES (sn, hn, kn), (so, ho, ko)) AS v (s, h, k)
    WHERE v.k IS NOT NULL
    ON CONFLICT (server_id, hour) DO UPDATE SET late_seq = b.late_seq + 1;

    PERFORM set_config('darling.query_store_compose_stamp_marked',
        marked || CASE WHEN kn IS NOT NULL THEN substr(kn, 2) ELSE '' END || CASE WHEN ko IS NOT NULL THEN substr(ko, 2) ELSE '' END, true);
    RETURN NULL;
END
$f$;

/* On the partitioned PARENT, as V172 does for the latest table: a row trigger on a partitioned table fires for rows written
   through it, and is cloned onto every existing leaf (the legacy table, DEFAULT, each day) and onto every leaf created or
   attached later. WHEN reads the writer's clock (clock_timestamp), not the transaction start. No DELETE trigger: retention
   removes only hours that no eligible window reads, and a partition move does not change the table's content. */
DROP TRIGGER IF EXISTS trg_query_store_compose_stamp_late_ins ON collect.query_store_interval_wide;
CREATE TRIGGER trg_query_store_compose_stamp_late_ins
    AFTER INSERT ON collect.query_store_interval_wide
    FOR EACH ROW
    WHEN (NEW.collection_time < date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC') - interval '1 hour')
    EXECUTE FUNCTION collect.query_store_compose_stamp_mark_late();

DROP TRIGGER IF EXISTS trg_query_store_compose_stamp_late_upd ON collect.query_store_interval_wide;
CREATE TRIGGER trg_query_store_compose_stamp_late_upd
    AFTER UPDATE ON collect.query_store_interval_wide
    FOR EACH ROW
    WHEN (OLD.collection_time < date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC') - interval '1 hour'
          OR NEW.collection_time < date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC') - interval '1 hour')
    EXECUTE FUNCTION collect.query_store_compose_stamp_mark_late();
""";

    /// <summary>
    /// The version of the rung that moves the row trigger's threshold to the hour of the writer's clock (#7762): V251.
    /// </summary>
    public const int LateMarkOffsetZeroRungVersion = 251;

    /// <summary>
    /// V251 (#7762): the V173 trigger function and both row triggers again, with the threshold at the hour of the writer's clock
    /// (<see cref="LateMarkThresholdSql"/>) instead of one hour before it. A row of hour H written from H + 1 h on is marked (it was H + 2 h), so the
    /// builder can read H at H + 1 h 30 min (<see cref="BuildLag"/>) and the open-writer guard is one hour (<see cref="WriterGuardSql"/>). V173's text is
    /// never edited: this is the same function and the same two triggers, replaced. Only the three thresholds differ from <see cref="CreateSql"/>.
    /// <b>Catalog-only</b>: <c>CREATE OR REPLACE FUNCTION</c> and <c>CREATE TRIGGER</c> on the partitioned parent (cloned onto each leaf without a
    /// scan, SHARE ROW EXCLUSIVE on the parent and each leaf, so the rung's lock timeout is V173's). Idempotent.
    /// <b>No gap at the switch:</b> a row written under the old threshold and left unmarked (hour H, written between H + 1 h and H + 2 h) belongs to a
    /// transaction that committed before this rung's DDL could take its lock (a writer that has written holds ROW EXCLUSIVE on the table, which the
    /// trigger DDL waits for), and the rung runs before the planner of the build that carries it, so every hour built from then on reads those rows.
    /// An hour already built stays valid until a marked write moves it. An older build run on a V251 store marks more than it expects and keeps its
    /// own three-hour lag and two-hour guard, which are the safe side.
    /// </summary>
    public const string LateMarkOffsetZeroSql = """
CREATE OR REPLACE FUNCTION collect.query_store_compose_stamp_mark_late() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $f$
/* A (server, hour) is bumped at most once per transaction, for V168's reason: an apply is one statement, so tens of
   thousands of late rows would otherwise update the same validity row again and again, each update leaving another
   version of the tuple inside the one transaction, and the batch grows quadratically. One bump is enough: the builder
   reads late_seq before it aggregates, and the batch's rows commit together with the bump. The pairs
   already bumped are kept in a transaction-local setting (set_config(.., true)), which a rolled-back savepoint undoes
   together with the bump it recorded. Each key is server_id:hour-number between commas (hour-number is whole hours since
   1970-01-01), so one lookup is a substring test. After a commit the setting reads back as an empty string, not NULL.
   An UPDATE marks the hour it moves a row OUT of (OLD) as well as the hour it lands in (NEW): the open interval's row is
   refreshed with a newer collection_time, so a built hour loses a row. The threshold is the writer's own clock, not the
   transaction start, and (V251, #7762) the hour of it with no offset: a row of an earlier hour is marked. */
DECLARE
    threshold timestamp := date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC');
    marked text := coalesce(nullif(current_setting('darling.query_store_compose_stamp_marked', true), ''), ',');
    sn integer;
    hn timestamp;
    kn text;
    so integer;
    ho timestamp;
    ko text;
BEGIN
    IF NEW.collection_time < threshold THEN
        sn := NEW.server_id;
        hn := date_trunc('hour', NEW.collection_time);
        kn := ',' || sn || ':' || (extract(epoch FROM hn)::bigint / 3600) || ',';
        IF position(kn IN marked) > 0 THEN
            kn := NULL;
        END IF;
    END IF;

    IF TG_OP = 'UPDATE' THEN
        IF OLD.collection_time < threshold THEN
            so := OLD.server_id;
            ho := date_trunc('hour', OLD.collection_time);
            ko := ',' || so || ':' || (extract(epoch FROM ho)::bigint / 3600) || ',';
            IF position(ko IN marked) > 0 OR ko IS NOT DISTINCT FROM kn THEN
                ko := NULL;
            END IF;
        END IF;
    END IF;

    IF kn IS NULL AND ko IS NULL THEN
        RETURN NULL;
    END IF;

    INSERT INTO collect.query_store_compose_stamp_built AS b (server_id, hour, late_seq)
    SELECT v.s, v.h, 1
    FROM (VALUES (sn, hn, kn), (so, ho, ko)) AS v (s, h, k)
    WHERE v.k IS NOT NULL
    ON CONFLICT (server_id, hour) DO UPDATE SET late_seq = b.late_seq + 1;

    PERFORM set_config('darling.query_store_compose_stamp_marked',
        marked || CASE WHEN kn IS NOT NULL THEN substr(kn, 2) ELSE '' END || CASE WHEN ko IS NOT NULL THEN substr(ko, 2) ELSE '' END, true);
    RETURN NULL;
END
$f$;

DROP TRIGGER IF EXISTS trg_query_store_compose_stamp_late_ins ON collect.query_store_interval_wide;
CREATE TRIGGER trg_query_store_compose_stamp_late_ins
    AFTER INSERT ON collect.query_store_interval_wide
    FOR EACH ROW
    WHEN (NEW.collection_time < date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC'))
    EXECUTE FUNCTION collect.query_store_compose_stamp_mark_late();

DROP TRIGGER IF EXISTS trg_query_store_compose_stamp_late_upd ON collect.query_store_interval_wide;
CREATE TRIGGER trg_query_store_compose_stamp_late_upd
    AFTER UPDATE ON collect.query_store_interval_wide
    FOR EACH ROW
    WHEN (OLD.collection_time < date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC')
          OR NEW.collection_time < date_trunc('hour', clock_timestamp() AT TIME ZONE 'UTC'))
    EXECUTE FUNCTION collect.query_store_compose_stamp_mark_late();
""";

    /// <summary>
    /// V189 (#5867): the failure record of the hours whose build threw. One row per hour, written by <see cref="RecordFailureSql"/>
    /// after the failed build rolled back, and deleted by the build that succeeds (in its own transaction) or by the cleanup once the
    /// hour falls below the floor. <c>retry_at</c> is on the store's clock, as the plan's "now" is; the plan skips an hour
    /// until it is due. <c>last_timeout_seconds</c> is the <c>statement_timeout</c> the failed attempt ran under. Naive UTC.
    /// </summary>
    public const string FailuresCreateSql = """
/* V189 (#5867): one row per Query Store compose hour whose last build failed: how many times in a row, the last error, and when
   the builder tries it again. The builder deletes the row when the hour builds. Naive UTC throughout. */
CREATE TABLE IF NOT EXISTS collect.query_store_compose_stamp_failures
(
    hour timestamp NOT NULL,
    failures integer NOT NULL,
    last_sqlstate text,
    last_reason text NOT NULL,
    last_timeout_seconds integer NOT NULL,
    first_failed_at timestamp NOT NULL,
    last_failed_at timestamp NOT NULL,
    retry_at timestamp NOT NULL,
    CONSTRAINT pk_query_store_compose_stamp_failures PRIMARY KEY (hour)
);
""";

    /// <summary>
    /// V221 (#6800): the narrow hourly source of the fleet tag roll-up, <c>collect.query_store_hash_hourly</c>, and the ledger column
    /// that says whether its pair of an hour is valid, <c>hash_built_seq</c>. One block, so a later table of the same family (the daily
    /// one) extends this text while the rung is un-landed and a landed rung is never edited. Idempotent, catalog-only: the table is
    /// created empty, the index is built over it, and the new column is nullable with no default, so no row is rewritten and nothing is
    /// scanned. The rung writes no GRANT (the <c>collect</c> schema's blanket SELECT covers a new table).
    /// </summary>
    public const string HashHourlyCreateSql = """
/* V221 (#6800): one row per (hour, server, query_hash) of the wide Query Store table with exactly the sums the fleet tag roll-up reads,
   built by the same hourly pass as the stamp rollup, in the same transaction. Plain table on every store kind. Naive UTC.
   hour is the hour start the builder was given. mem_max is the MAX of max_query_max_used_memory, the others are exact sums
   (the source columns are bigint, so adding hours gives the same total). query_hash NULL is its own group. */
CREATE TABLE IF NOT EXISTS collect.query_store_hash_hourly
(
    hour timestamp NOT NULL,
    wide_rows bigint NOT NULL,
    mem_max bigint,
    server_id integer NOT NULL,
    query_hash text,
    ec_sum numeric,
    cpu_wsum numeric,
    dur_wsum numeric,
    reads_wsum numeric,
    writes_wsum numeric
);

/* No unique index, as the stamp table: the grain is held by the builder's GROUP BY and its one-transaction DELETE and INSERT. */
CREATE INDEX IF NOT EXISTS ix_query_store_hash_hourly_hour_server
ON collect.query_store_hash_hourly (hour, server_id);

/* The ledger's second sequence: the late_seq this table's pair was built against. NULL on an hour built before V221 and on an hour a
   build that does not know this table rebuilt (it writes built_seq only), so both read as stale for this table. */
ALTER TABLE collect.query_store_compose_stamp_built
    ADD COLUMN IF NOT EXISTS hash_built_seq bigint;

/* The day table (#6800, the page's 7 and 30 day windows): the same partial columns as the hourly table, one row per (UTC day, server,
   query_hash), the sum of the day's 24 hourly rows (MAX for mem_max, exact numeric sums). day is the UTC day start, naive UTC. Built by
   QueryStoreHashDaily in one transaction with its ledger rows. */
CREATE TABLE IF NOT EXISTS collect.query_store_hash_daily
(
    day timestamp NOT NULL,
    wide_rows bigint NOT NULL,
    mem_max bigint,
    server_id integer NOT NULL,
    query_hash text,
    ec_sum numeric,
    cpu_wsum numeric,
    dur_wsum numeric,
    reads_wsum numeric,
    writes_wsum numeric
);

CREATE INDEX IF NOT EXISTS ix_query_store_hash_daily_day_server
ON collect.query_store_hash_daily (day, server_id);

/* The day table's ledger: per (day, server), the fingerprint of the server's pairs of the day at the build: how many pairs the server had
   in the day's 24 hours and the sum of their hash_built_seq. A day's rows of a server may be read only while the server's pairs of the day
   all have hash_built_seq = late_seq and still have this count and this sum. hash_built_seq only grows and a late write adds a pair
   (count) or raises late_seq, which a rebuild copies into hash_built_seq (sum), so any change to the hourly rows the day summed moves the
   fingerprint. A server with no pair in the day has no row here, which reads as (0, 0). */
CREATE TABLE IF NOT EXISTS collect.query_store_hash_daily_built
(
    day timestamp NOT NULL,
    server_id integer NOT NULL,
    pair_count integer NOT NULL,
    seq_sum bigint NOT NULL,
    built_at timestamp NOT NULL,
    CONSTRAINT pk_query_store_hash_daily_built PRIMARY KEY (day, server_id)
);

/* The day build's failure record, the shape of collect.query_store_compose_stamp_failures keyed by day. Kept apart from that table so a
   day cannot clear or delay the build of the hour that starts it. */
CREATE TABLE IF NOT EXISTS collect.query_store_hash_daily_failures
(
    day timestamp NOT NULL,
    failures integer NOT NULL,
    last_sqlstate text,
    last_reason text NOT NULL,
    last_timeout_seconds integer NOT NULL,
    first_failed_at timestamp NOT NULL,
    last_failed_at timestamp NOT NULL,
    retry_at timestamp NOT NULL,
    CONSTRAINT pk_query_store_hash_daily_failures PRIMARY KEY (day)
);
""";

    /// <summary>Clears the hour's rows of the hash-hourly table before they are rebuilt: $1 the hour, $2 the servers to clear (NULL: every server of the hour).
    /// Served by the (hour, server_id) index.</summary>
    public const string DeleteHashHourSql = @"
DELETE FROM collect.query_store_hash_hourly
WHERE hour = $1
  AND ($2::integer[] IS NULL OR server_id = ANY($2::integer[]));";

    /// <summary>
    /// Fills the hash-hourly table for one hour from the wide table: $1 the hour, $2 the servers to build (NULL: every server). The same rows as <see cref="BuildHourInsertSql"/>
    /// (its bounds, the <c>first_execution_time</c> floor included), grouped by <c>server_id, query_hash</c>. The measure expressions are
    /// the ones the tag roll-up's Query Store statement (<c>QueryTagRollupSql.QueryStoreSql</c>) sums, without the COALESCE and the cast,
    /// which the read applies after adding the hours.
    /// </summary>
    public static readonly string BuildHashHourInsertSql = $@"
INSERT INTO collect.query_store_hash_hourly (hour, wide_rows, mem_max, server_id, query_hash, ec_sum, cpu_wsum, dur_wsum, reads_wsum, writes_wsum)
SELECT $1, count(*), MAX({FactAlias}.max_query_max_used_memory), {FactAlias}.server_id, {FactAlias}.query_hash,
       SUM({FactAlias}.execution_count),
       SUM({FactAlias}.avg_cpu_time_us * {FactAlias}.execution_count),
       SUM({FactAlias}.avg_duration_us * {FactAlias}.execution_count),
       SUM({FactAlias}.avg_logical_io_reads * {FactAlias}.execution_count),
       SUM({FactAlias}.avg_logical_io_writes * {FactAlias}.execution_count)
FROM collect.query_store_interval_wide AS {FactAlias}
WHERE {FactAlias}.collection_time >= $1
  AND {FactAlias}.collection_time < $1 + interval '1 hour'
  AND {FactAlias}.first_execution_time >= $1 - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
  AND {ServerFilterSql}
GROUP BY {FactAlias}.server_id, {FactAlias}.query_hash;";

    /// <summary>
    /// Removes every hash-hourly row below the floor: $1 the floor, served by the (hour, server_id) index. By the floor and not by
    /// the hours <see cref="GcHoursSql"/> returned in one call, as <see cref="GcBuiltSql"/> and the day cleanup do: a build before
    /// V221 (a documented rollback) retires hours without touching this table, and those rows must still go after a roll forward.
    /// </summary>
    public const string GcHashHourlySql = @"
DELETE FROM collect.query_store_hash_hourly
WHERE hour < $1;";

    /// <summary>The store schema version that has <see cref="FleetTable"/> (V239, #7146).</summary>
    public const int FleetRungVersion = 239;

    /// <summary>The fleet rollup of the stamp (V239, #7146): the stamp's partials combined across servers, databases and modules, one
    /// row per exact stamp time and <c>query_hash</c>.</summary>
    public const string FleetTable = "collect.query_store_compose_fleet";

    /// <summary>
    /// V239 (#7146): the fleet rollup of <see cref="Table"/> and the ledger column that says which pairs it covers. A PLAIN table on
    /// every store, as the stamp and the hash-hourly table are (no hypertable, no compression, no Timescale policy): the builder's
    /// own cleanup removes it by the retention floor (<see cref="GcFleetSql"/>). Same partial columns, names and types as the stamp
    /// (<see cref="PartialColumnMap"/>), so the compiler combines them with the expressions it uses on the stamp. The grain is the exact
    /// stamp time and <c>query_hash</c>, never the hour. No unique index, as the stamp: the grain is held by the builder's GROUP BY and
    /// its one-transaction DELETE and INSERT. <c>fleet_built_seq</c> is the late_seq this table's pair was built against: NULL on every
    /// pair built before V239 and on a pair a build that does not know the table rebuilt, so the planner rebuilds those hours through the
    /// ordinary tick and the read does not trust the table for them. Naive UTC.
    /// </summary>
    public const string FleetCreateSql = """
/* V239 (#7146): the fleet rollup of the compose stamp, one row per exact stamp time and query_hash, the stamp's partials combined with
   sum(), min() and max(). Built by the hourly pass in the stamp's transaction. Plain table on every store kind. Naive UTC. */
CREATE TABLE IF NOT EXISTS collect.query_store_compose_fleet
(
    collection_time timestamp NOT NULL,
    wide_rows bigint NOT NULL,
    ec_count bigint,
    ec_min bigint,
    ec_max bigint,
    maxdur_count bigint,
    maxdur_min bigint,
    maxdur_max bigint,
    maxcpu_count bigint,
    maxcpu_min bigint,
    maxcpu_max bigint,
    query_hash text,
    ec_sum numeric,
    maxdur_sum numeric,
    maxcpu_sum numeric,
    dur_wsum numeric,
    cpu_wsum numeric
);

CREATE INDEX IF NOT EXISTS ix_query_store_compose_fleet_time
ON collect.query_store_compose_fleet (collection_time);

/* The ledger's third sequence: the late_seq this table's pair was built against. NULL on a pair built before V239. */
ALTER TABLE collect.query_store_compose_stamp_built
    ADD COLUMN IF NOT EXISTS fleet_built_seq bigint;
""";

    /// <summary>Clears the hour's fleet rows before they are rebuilt: $1 the hour. Served by the (collection_time) index.</summary>
    public const string DeleteFleetHourSql = @"
DELETE FROM collect.query_store_compose_fleet
WHERE collection_time >= $1
  AND collection_time < $1 + interval '1 hour';";

    /// <summary>
    /// Fills the fleet table for one hour from the hour's NEW stamp rows, in the build's transaction: $1 the hour. Counts and sums combine
    /// with <c>sum()</c>, minima with <c>min()</c>, maxima with <c>max()</c>, each cast back to the stamp column's type, so a fleet
    /// column is exactly the aggregate of the stamp column over the same rows. The kind comes from the partial's aggregate in
    /// <see cref="PartialColumnMap"/>.
    /// </summary>
    public static readonly string BuildFleetHourInsertSql = $@"
INSERT INTO collect.query_store_compose_fleet (collection_time, {string.Join(", ", PartialColumnMap.Select(c => c.Column))}, query_hash)
SELECT s.collection_time, {string.Join(", ", PartialColumnMap.Select(c => $"({FleetCombine(c)}(s.{c.Column}))::{c.SqlType}"))}, s.query_hash
FROM collect.query_store_compose_stamp AS s
WHERE s.collection_time >= $1
  AND s.collection_time < $1 + interval '1 hour'
GROUP BY s.collection_time, s.query_hash;";

    /// <summary>The aggregate that combines a stamp column across servers, databases and modules: min for a minimum, max for a maximum,
    /// sum for a count or a sum.</summary>
    private static string FleetCombine(PartialColumn column) =>
        column.FactExpression.StartsWith("MIN(", StringComparison.Ordinal) ? "min"
        : column.FactExpression.StartsWith("MAX(", StringComparison.Ordinal) ? "max"
        : "sum";

    /// <summary>
    /// Marks the hour's fleet rows as built from the stamp rows the hour's pairs were built from (#7146): $1 the hour. Sets <c>fleet_built_seq</c>
    /// to <c>built_seq</c> and nothing else, never <c>late_seq</c>. A writer that bumped a pair's <c>late_seq</c> before or during the fleet-only build
    /// leaves <c>built_seq</c> behind it, so the pair stays stale for every table and the full build takes the hour. The UPDATE waits for a
    /// writer's open row lock on the pair and then reads the committed <c>built_seq</c>, so the mark can never put a pair level with a newer <c>late_seq</c>.
    /// </summary>
    public const string MarkFleetBuiltSql = @"
UPDATE collect.query_store_compose_stamp_built
SET fleet_built_seq = built_seq
WHERE hour = $1;";

    /// <summary>Removes every fleet row below the floor: $1 the floor, served by the (collection_time) index. By the floor, as
    /// <see cref="GcHashHourlySql"/>, so rows of an hour a build that predates the table retired still go.</summary>
    public const string GcFleetSql = @"
DELETE FROM collect.query_store_compose_fleet
WHERE collection_time < $1;";

    /// <summary>The store schema version that has <see cref="TopHourlyTable"/> (V296, #9280).</summary>
    public const int TopHourlyRungVersion = 296;

    /// <summary>The hourly summary of the Query Store statement list (V296, #9280): one row per (hour, server, statement key).</summary>
    public const string TopHourlyTable = "collect.query_store_top_hourly";

    /// <summary>
    /// V296 (#9280): <c>collect.query_store_top_hourly</c>, the per-hour summary the daily read's edge hours are served from, its
    /// <c>(hour, server_id)</c> index, and <c>top_built_seq</c> on <c>collect.query_store_compose_stamp_built</c>. A PLAIN table on every store, as
    /// the hash-hourly and fleet tables are. The key columns are <c>query_store_top_daily</c>'s (V161's types); the measures are the ones the read
    /// uses: the wide-row count, the execution-count sum, the six execution-weighted sums (V240's expressions), the newest execution time and the
    /// plan hash. No unique index: the grain is held by the builder's GROUP BY and its one-transaction DELETE and INSERT. <c>top_built_seq</c> is the
    /// <c>late_seq</c> this table's pair was built against: NULL on every hour built before V296 and on a pair a build that does not know the table
    /// rebuilt, so the planner rebuilds those hours through the ordinary tick and the read does not trust the table for them. Naive UTC.
    /// </summary>
    public const string TopHourlyCreateSql = """
/* V296 (#9280): one row per (hour, server, statement key) of the wide Query Store table, built by the hourly pass beside the stamp rows. Plain
   table on every store kind. Naive UTC. hour is the hour start the builder was given. */
CREATE TABLE IF NOT EXISTS collect.query_store_top_hourly
(
    hour timestamp NOT NULL,
    server_id integer NOT NULL,
    database_name text,
    query_id bigint,
    plan_id bigint,
    query_hash text,
    execution_type_desc text,
    replica_role text,
    module_name text,
    wide_rows bigint NOT NULL,
    execution_count_sum numeric,
    avg_duration_us_wsum numeric,
    avg_cpu_time_us_wsum numeric,
    avg_logical_io_reads_wsum numeric,
    avg_logical_io_writes_wsum numeric,
    avg_physical_io_reads_wsum numeric,
    avg_rowcount_wsum numeric,
    last_execution_time_max timestamp,
    query_plan_hash_max text
);

/* No unique index, as the stamp table. One index serves the build (hour =), the cleanup (hour <) and the read (hour = ANY and server_id =). */
CREATE INDEX IF NOT EXISTS ix_query_store_top_hourly_hour_server
ON collect.query_store_top_hourly (hour, server_id);

/* The ledger's fourth sequence: the late_seq this table's pair was built against. NULL on a pair built before V296. */
ALTER TABLE collect.query_store_compose_stamp_built
    ADD COLUMN IF NOT EXISTS top_built_seq bigint;
""";

    /// <summary>The store schema version that has <c>start_hour</c> on <see cref="TopHourlyTable"/> and <c>top_start_built_seq</c> on the ledger (#10929).</summary>
    public const int TopStartHourRungVersion = 345;

    /// <summary>
    /// The rung of <see cref="TopStartHourRungVersion"/> (#10929): <c>start_hour</c> on <c>collect.query_store_top_hourly</c>, the hour of the row's
    /// interval start (<c>COALESCE(interval_start_time_utc, collection_time)</c>) as a finer grain inside the collection hour, and
    /// <c>top_start_built_seq</c> on <c>collect.query_store_compose_stamp_built</c>, the <c>late_seq</c> a pair's top rows were built against with
    /// <c>start_hour</c> filled. Both nullable with no default, so catalog only. NULL on every pair built before the rung, so the planner rebuilds those
    /// hours through the ordinary tick and the interval-start read does not trust them. A build that does not know the column leaves it as it was and
    /// writes its top rows with a NULL <c>start_hour</c>. That is safe because the column only ever equals <c>late_seq</c> while <c>built_seq</c>,
    /// <c>hash_built_seq</c>, <c>fleet_built_seq</c> and <c>top_built_seq</c> do (<see cref="UpsertBuiltSql"/> writes all five together and
    /// <see cref="MarkTopBuiltSql"/> only when the other three are level): the older build rebuilds a pair only when one of those four trails
    /// <c>late_seq</c>, and <c>late_seq</c> never falls, so a pair it rewrites trails for the column until the next build writes it again.
    /// The ledger ALTER takes an ACCESS EXCLUSIVE lock on the table the late-row triggers write, so the rung runs it under V296's lock timeout.
    /// </summary>
    public const string TopStartHourSql = """
/* #10929: the hour of the row's interval start, a grain column inside the collection hour. NULL on rows a build that predates it wrote. */
ALTER TABLE collect.query_store_top_hourly
    ADD COLUMN IF NOT EXISTS start_hour timestamp;

/* The ledger's fifth sequence: the late_seq the pair's top rows were built against with start_hour filled. NULL on a pair built before this rung. */
ALTER TABLE collect.query_store_compose_stamp_built
    ADD COLUMN IF NOT EXISTS top_start_built_seq bigint;
""";

    /// <summary>Clears the hour's top-hourly rows before they are rebuilt: $1 the hour, $2 the servers to clear (NULL: every server of the hour). Served by the (hour, server_id) index.</summary>
    public const string DeleteTopHourSql = @"
DELETE FROM collect.query_store_top_hourly
WHERE hour = $1
  AND ($2::integer[] IS NULL OR server_id = ANY($2::integer[]));";

    /// <summary>
    /// Fills the top-hourly table for one hour from the wide table (#9280): $1 the hour, $2 the servers to build (NULL: every server). The same rows as <see cref="BuildHourInsertSql"/> (its bounds,
    /// the <c>first_execution_time</c> floor included), grouped by the key of <c>collect.query_store_top_daily</c> plus <c>server_id</c>. The measure
    /// expressions are <see cref="QueryStoreTopDaily.BuildDaySql"/>'s, so a day of these rows sums to the day table's. The key columns hold NULLs and two
    /// NULLs are one group, as GROUP BY has it. <c>ORDER BY server_id</c> lays each (hour, server) down together for the read's per-server probe.
    /// <c>start_hour</c> (#10929) is a grain column inside the collection hour: the hour of the row's interval start, so the read by interval-start hour
    /// takes the rows of a whole start hour from the collection hours that hold them, and the edges read, which sums an hour's rows, reads the same totals.
    /// </summary>
    public static readonly string BuildTopHourInsertSql = $@"
INSERT INTO collect.query_store_top_hourly
(
    hour, start_hour, server_id, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
    wide_rows, execution_count_sum,
    avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum,
    avg_physical_io_reads_wsum, avg_rowcount_wsum,
    last_execution_time_max, query_plan_hash_max
)
SELECT $1, date_trunc('hour', COALESCE({FactAlias}.interval_start_time_utc, {FactAlias}.collection_time)), {FactAlias}.server_id, {FactAlias}.database_name,
       {FactAlias}.query_id, {FactAlias}.plan_id, {FactAlias}.query_hash,
       {FactAlias}.execution_type_desc, {FactAlias}.replica_role, {FactAlias}.module_name,
       count(*), sum({FactAlias}.execution_count),
       sum({FactAlias}.avg_duration_us::numeric * {FactAlias}.execution_count), sum({FactAlias}.avg_cpu_time_us::numeric * {FactAlias}.execution_count),
       sum({FactAlias}.avg_logical_io_reads::numeric * {FactAlias}.execution_count), sum({FactAlias}.avg_logical_io_writes::numeric * {FactAlias}.execution_count),
       sum({FactAlias}.avg_physical_io_reads::numeric * {FactAlias}.execution_count), sum({FactAlias}.avg_rowcount::numeric * {FactAlias}.execution_count),
       max({FactAlias}.last_execution_time), max({FactAlias}.query_plan_hash)
FROM collect.query_store_interval_wide AS {FactAlias}
WHERE {FactAlias}.collection_time >= $1
  AND {FactAlias}.collection_time < $1 + interval '1 hour'
  AND {FactAlias}.first_execution_time >= $1 - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
  AND {ServerFilterSql}
GROUP BY {FactAlias}.server_id, date_trunc('hour', COALESCE({FactAlias}.interval_start_time_utc, {FactAlias}.collection_time)), {FactAlias}.database_name,
         {FactAlias}.query_id, {FactAlias}.plan_id, {FactAlias}.query_hash,
         {FactAlias}.execution_type_desc, {FactAlias}.replica_role, {FactAlias}.module_name
ORDER BY {FactAlias}.server_id;";

    /// <summary>
    /// Marks the hour's pairs as built for the top-hourly table (#9280): $1 the hour, $2 the servers whose <c>late_seq</c> the build read before it
    /// aggregated, $3 those <c>late_seq</c> values. Sets <c>top_built_seq</c> to the value READ BEFORE the aggregate and nothing else, never
    /// <c>late_seq</c> or <c>built_seq</c>. A writer that bumped a pair's <c>late_seq</c> after that read leaves the pair stale for the table, so the
    /// next tick builds it again. A pair a late writer created after the read is not in the arrays and stays stale.
    /// <c>top_start_built_seq</c> (#10929) moves to the value read only when <c>built_seq</c>, <c>hash_built_seq</c> and <c>fleet_built_seq</c> equal it
    /// too, so a pair is level for the interval-start read only while a build that does not know the column also reads it as built. A late writer that
    /// bumps <c>late_seq</c> between the plan and the read of this pass leaves <c>built_seq</c> behind: marking the column anyway would let an older
    /// build, which rebuilds that pair for its <c>built_seq</c> and writes the top rows with a NULL <c>start_hour</c>, leave it level with rows the
    /// interval-start read would then drop. Left behind, the full build writes all five sequences together at the next tick.
    /// </summary>
    public const string MarkTopBuiltSql = @"
UPDATE collect.query_store_compose_stamp_built AS b
SET top_built_seq = u.late_seq,
    top_start_built_seq = CASE WHEN b.built_seq = u.late_seq AND b.hash_built_seq = u.late_seq AND b.fleet_built_seq = u.late_seq
                               THEN u.late_seq ELSE b.top_start_built_seq END
FROM unnest($2::integer[], $3::bigint[]) AS u (server_id, late_seq)
WHERE b.hour = $1
  AND b.server_id = u.server_id;";

    /// <summary>Removes every top-hourly row below the floor: $1 the floor, served by the (hour, server_id) index. By the floor, as
    /// <see cref="GcHashHourlySql"/>, so rows of an hour a build that predates the table retired still go.</summary>
    public const string GcTopHourlySql = @"
DELETE FROM collect.query_store_top_hourly
WHERE hour < $1;";

    /// <summary>The savepoint the top-hourly insert of a full build runs under (#9280).</summary>
    private const string TopSavepoint = "top_hourly_build";

    /// <summary>Clears the hour's comparison rows before they are rebuilt (V361, #11493): $1 the hour, $2 the servers to clear (NULL: every server of the hour). Served by the (hour, server_id) index.</summary>
    public const string DeleteCmpHourSql = @"
DELETE FROM collect.query_store_comparison_hourly
WHERE hour = $1
  AND ($2::integer[] IS NULL OR server_id = ANY($2::integer[]));";

    /// <summary>
    /// Fills the comparison table for one hour from the wide table and returns each server's first-execution range (V361, #11493): $1 the hour, $2 the servers to build
    /// (NULL: every server). The rows are the wide rows of the hour (the bounds and the <c>first_execution_time</c> floor of <see cref="BuildHourInsertSql"/>) with
    /// <c>execution_count &gt; 0</c>, grouped by (server, database, query hash, query id): the execution-count sum, the three execution-weighted sums as
    /// <c>double precision</c> (the comparison read's own expressions, integer-valued from bigint sources) and <c>max(query_text)</c>. One data-modifying
    /// statement: the grouped rows are read once (<c>MATERIALIZED</c>), inserted, and returned as a (server, min, max) of <c>first_execution_time</c> over the same rows,
    /// the pair <see cref="MarkCmpBuiltSql"/> and <see cref="UpsertBuiltSql"/> write to the ledger. A server whose rows all have a zero count has no row here and no range.
    /// </summary>
    public static readonly string BuildCmpHourSql = $@"
WITH g AS MATERIALIZED
(
    SELECT {FactAlias}.server_id, {FactAlias}.database_name, {FactAlias}.query_hash, {FactAlias}.query_id,
           sum({FactAlias}.execution_count) AS exec_count,
           sum({FactAlias}.execution_count * {FactAlias}.avg_duration_us::double precision) AS duration_weight,
           sum({FactAlias}.execution_count * {FactAlias}.avg_cpu_time_us::double precision) AS cpu_weight,
           sum({FactAlias}.execution_count * {FactAlias}.avg_logical_io_reads::double precision) AS reads_weight,
           max({FactAlias}.query_text) AS inline_text,
           min({FactAlias}.first_execution_time) AS fe_min,
           max({FactAlias}.first_execution_time) AS fe_max
    FROM collect.query_store_interval_wide AS {FactAlias}
    WHERE {FactAlias}.collection_time >= $1
      AND {FactAlias}.collection_time < $1 + interval '1 hour'
      AND {FactAlias}.first_execution_time >= $1 - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
      AND {FactAlias}.execution_count > 0
      AND {ServerFilterSql}
    GROUP BY {FactAlias}.server_id, {FactAlias}.database_name, {FactAlias}.query_hash, {FactAlias}.query_id
),
ins AS
(
    INSERT INTO collect.query_store_comparison_hourly
        (hour, server_id, database_name, query_hash, query_id, exec_count, duration_weight, cpu_weight, reads_weight, inline_text)
    SELECT $1, g.server_id, g.database_name, g.query_hash, g.query_id, g.exec_count, g.duration_weight, g.cpu_weight, g.reads_weight, g.inline_text
    FROM g
    ORDER BY g.server_id
)
SELECT g.server_id, min(g.fe_min), max(g.fe_max)
FROM g
GROUP BY g.server_id
ORDER BY g.server_id;";

    /// <summary>
    /// Marks the hour's pairs as built for the comparison table (V361, #11493): $1 the hour, $2 the servers whose <c>late_seq</c> the build read before it aggregated,
    /// $3 those <c>late_seq</c> values, $4 to $6 the servers that have rolled rows, their oldest and their newest <c>first_execution_time</c>
    /// (<see cref="BuildCmpHourSql"/>'s result). Sets <c>cmp_built_seq</c> to the value READ BEFORE the aggregate, never <c>late_seq</c> or any other
    /// sequence, and the range columns to the range of the rows the aggregate read (NULL for a covered server with no rolled row). A writer that bumped a pair's
    /// <c>late_seq</c> after that read leaves the pair stale for the table, so the next tick builds it again. A pair a late writer created after the read is not
    /// in the arrays and stays stale.
    /// </summary>
    public const string MarkCmpBuiltSql = @"
UPDATE collect.query_store_compose_stamp_built AS b
SET cmp_built_seq = u.late_seq,
    cmp_fe_min = f.fe_min,
    cmp_fe_max = f.fe_max
FROM unnest($2::integer[], $3::bigint[]) AS u (server_id, late_seq)
LEFT JOIN unnest($4::integer[], $5::timestamp[], $6::timestamp[]) AS f (server_id, fe_min, fe_max) ON f.server_id = u.server_id
WHERE b.hour = $1
  AND b.server_id = u.server_id;";

    /// <summary>Removes every comparison row below the floor (V361, #11493): $1 the floor, served by the (hour, server_id) index. By the floor, as
    /// <see cref="GcTopHourlySql"/>, so rows of an hour a build that predates the table retired still go.</summary>
    public const string GcComparisonHourlySql = @"
DELETE FROM collect.query_store_comparison_hourly
WHERE hour < $1;";

    /// <summary>The savepoint the comparison insert of a full build runs under (V361, #11493).</summary>
    private const string CmpSavepoint = "comparison_hourly_build";

    /// <summary>The insert column list: <c>collection_time</c>, the partials in map order, then the dimensions.</summary>
    private static string InsertColumns() =>
        "collection_time, " + string.Join(", ", PartialColumnMap.Select(c => c.Column)) + ", " + string.Join(", ", DimensionColumns);

    /// <summary>
    /// Takes the hour's transaction advisory lock: $1 the hour, as whole hours since 1970-01-01 (<see cref="HourNumber"/>).
    /// Two services (or a manual run) building one hour would otherwise both delete nothing and both insert, which doubles
    /// the hour's rows when the hour has no validity rows to lock.
    /// </summary>
    public const string HourLockSql = "SELECT pg_advisory_xact_lock(5582173, $1::integer);";

    /// <summary>
    /// The sessions of THIS database, other than the caller, that hold a granted <c>RowExclusiveLock</c> on the wide table or on any of
    /// its partitions (#5582 review round 2): one row each, with the start of the transaction and who it is. An insert, an update, a delete
    /// and a <c>COPY</c> into the wide table all take that lock on the table they name, and keep it to the end of the transaction, so
    /// "holds the lock" is "is a writer of the wide table that has not finished". Inserts go through the parent, so the parent's lock is the
    /// main signal; the leaves cover a write straight into one. <c>pg_partition_tree</c> returns NOTHING for a table that is not
    /// partitioned, so the table itself is listed apart from it, and <c>to_regclass</c> turns a missing table into an empty list.
    /// The session's query text is never read.
    /// </summary>
    private const string WideWriterRowsSql = @"
    SELECT DISTINCT a.pid, a.xact_start, a.application_name, a.backend_type
    FROM pg_locks AS l
    JOIN pg_stat_activity AS a ON a.pid = l.pid
    WHERE l.locktype = 'relation'
      AND l.mode = 'RowExclusiveLock'
      AND l.granted
      AND l.relation IN
      (
          SELECT to_regclass('collect.query_store_interval_wide')::oid
          UNION
          SELECT t.relid::oid FROM pg_partition_tree(to_regclass('collect.query_store_interval_wide')) AS t
      )
      AND a.datname = current_database()
      AND a.pid <> pg_backend_pid()";

    /// <summary>
    /// The writer cutoff (#5582 review round 2) the planner (<see cref="PlanSql"/>) uses, which runs as the store owner and sees every session:
    /// a one-row <c>SELECT</c> of <c>since</c>, the start of the oldest open writer of the wide table. No writer is <c>infinity</c>, and a
    /// writer whose <c>xact_start</c> reads NULL is <c>-infinity</c> (it counts as open from before every hour, see <see cref="OpenWriterSql"/>).
    /// Used as a CTE named <c>cutoff</c>, with <see cref="BlockedByWriterTail"/>. The fleet rollup read uses <see cref="ReaderWriterCutoffSql"/> (#6945).
    /// </summary>
    internal const string WriterCutoffSql = @"SELECT coalesce(min(coalesce(w.xact_start AT TIME ZONE 'UTC', '-infinity'::timestamp)), 'infinity'::timestamp) AS since
    FROM (" + WideWriterRowsSql + @"
    ) AS w";

    /// <summary>
    /// The writer cutoff for a READER that cannot see every session (#6945): the fleet rollup read (<c>QueryTagRollupHashRoute.LedgerSql</c>),
    /// which runs as the <c>mcp</c> or <c>viewer</c> role. Like <see cref="WriterCutoffSql"/> it is a one-row <c>SELECT</c> of <c>since</c>, but a
    /// writer whose <c>xact_start</c> reads NULL counts for nothing. PostgreSQL shows another role's <c>xact_start</c> only to a superuser or a
    /// member of <c>pg_read_all_stats</c>, and the service writes the wide table as the store owner, so for these two roles EVERY open writer reads
    /// NULL: under <see cref="WriterCutoffSql"/> the cutoff is <c>-infinity</c>, every built hour is blocked, and the backlog cut (#6865) never
    /// applies whenever a collector transaction happens to be open at the read. A writer the role can see still counts, as before.
    /// <para>Why that is safe on the read: <c>blocked</c> has one consumer, the backlog filter in <c>QueryTagRollupHashRoute.TryPlanAsync</c>. It
    /// only keeps an hour out of the backlog, which decides where the answer starts. It never decides which rows an hour contributes: that is
    /// the ledger's validity facts and the data statement, which share the read's one REPEATABLE READ snapshot, and an hour left out of the
    /// answer is named in its note. The planner builds an hour only once the store's clock is <see cref="BuildLag"/> (90 minutes) past it, so
    /// a built hour H is over by at least 90 minutes, and a writer defers it only when <c>xact_start &lt; H + 1 h</c>, which takes a transaction
    /// open for over 30 minutes. The collector's transactions last seconds, so the one case this ignores is an unreadable writer open for over
    /// 30 minutes, which holds the cut back until it closes. The code has no bound on a writer's whole transaction to size a guess by
    /// (<c>ServiceCommandDeadlines.CollectionSweepSeconds</c> bounds one command and nothing encloses the transaction), so the read does not
    /// guess one.</para>
    /// </summary>
    internal const string ReaderWriterCutoffSql = @"SELECT coalesce(min(w.xact_start AT TIME ZONE 'UTC'), 'infinity'::timestamp) AS since
    FROM (" + WideWriterRowsSql + @"
    ) AS w";

    /// <summary>
    /// What follows an hour expression to say "an open writer would defer this hour" against the <c>cutoff</c> CTE
    /// (<see cref="WriterCutoffSql"/>): the row trigger (V251) skips a row of the writer's own hour, so a row of hour H can land
    /// unmarked only while the store's clock is before H + 1 h (<see cref="OpenWriterSql"/>, <see cref="WriterGuardSql"/>). The planner and the fleet rollup read both
    /// use it, so an hour the builder will not build because of a writer is the same hour the read does not wait for.
    /// </summary>
    internal const string BlockedByWriterTail = " + " + WriterGuardSql + " > cutoff.since";

    /// <summary>
    /// The margin guard (#5582 review round 1, narrowed in round 2): the oldest open WRITER OF THE WIDE TABLE (<see cref="WideWriterRowsSql"/>)
    /// that could hold an unmarked row of the hour, if there is one: $1 the hour. The row trigger skips a row whose
    /// <c>collection_time</c> is in the hour of the writer's clock (<see cref="WhenOffset"/> is zero from V251), so a row of hour H can land
    /// unmarked only while the store's clock is before H + 1 h (<see cref="WriterGuardSql"/>), and the writer's transaction began before that. If such a transaction is
    /// still open when the build starts, its rows may commit after the build read them, and nothing would ever mark the pair: the hour
    /// would read as current with the rows missing. So the build waits (it is deferred to the next tick) until no such transaction is
    /// open. After the check passes, every writer of an unmarked row of H has finished, and a writer that starts later writes marked
    /// rows, because the store's clock is past H + 1 h 30 min when the plan picks the hour, and a row written from H + 1 h on is marked. A lock is released after the commit is visible
    /// to other snapshots, so a build that does not see the lock sees the writer's committed rows.
    ///
    /// <para>Round 1 counted every transaction with an xid, so a write to ANY table (or a <c>CREATE TEMP TABLE</c>) deferred the
    /// newest hours for as long as it stayed open; the lock on the wide table is what makes a transaction a writer of it. A writer whose
    /// <c>xact_start</c> reads NULL counts as open: another role's session reads NULL without <c>pg_read_all_stats</c>, and so does every
    /// session while <c>track_activities</c> is off, and a start time nobody can read cannot be shown to be late enough. That fails toward
    /// speed, the safe side. <c>datname = current_database()</c> keeps another database of the instance out of it, and
    /// <c>pid &lt;&gt; pg_backend_pid()</c> the build itself. <c>pg_stat_activity</c> is read once per transaction, and this is the
    /// build's first read of it, after the advisory lock. A transaction prepared with <c>PREPARE TRANSACTION</c> has no session and is
    /// not seen; the service never prepares one and <c>max_prepared_transactions</c> defaults to 0.</para>
    /// </summary>
    public const string OpenWriterSql = @"
SELECT w.pid, w.xact_start, w.application_name, w.backend_type
FROM (" + WideWriterRowsSql + @"
) AS w
WHERE w.xact_start IS NULL
   OR (w.xact_start AT TIME ZONE 'UTC') < $1 + " + WriterGuardSql + @"
ORDER BY w.xact_start NULLS FIRST, w.pid
LIMIT 1;";

    /// <summary>
    /// The oldest open writer of the wide table whatever the hour, with how long its transaction has been open by the STORE's clock:
    /// what the log names when hours are held back (<see cref="OpenWriterSql"/> says whether an hour defers; this says who).
    /// </summary>
    public const string OldestWriterSql = @"
SELECT w.pid, w.xact_start, w.application_name, w.backend_type, now() - w.xact_start AS open_for
FROM (" + WideWriterRowsSql + @"
) AS w
ORDER BY w.xact_start NULLS FIRST, w.pid
LIMIT 1;";

    /// <summary>
    /// Reads each of the hour's pairs' <c>late_seq</c>: $1 the hour. <c>stale</c> is true for a pair that any of the four tables' sequences
    /// (<c>built_seq</c>, <c>hash_built_seq</c>, <c>fleet_built_seq</c>, <c>top_built_seq</c>, <c>cmp_built_seq</c>) trails, and <c>top_stale</c> for one that
    /// <c>top_built_seq</c> trails, and <c>cmp_stale</c> (V361, #11493) for one that <c>cmp_built_seq</c> trails: all come from the same snapshot as <c>late_seq</c>, so a pair that reads valid here and is bumped
    /// afterwards is stale for the next tick, and a pair that reads stale is built against the <c>late_seq</c> read with it. A plain <c>SELECT</c>, with no row lock: the hour's advisory
    /// lock already serializes builders, and what keeps the rollup exact is the ORDER, this read before the aggregation's
    /// snapshot. A bump committed before this read has its rows committed with it, so the aggregation sees them. A bump not
    /// committed at this read leaves <c>late_seq</c> above the <c>built_seq</c> the build writes (the upsert waits for that
    /// writer's row lock, then updates <c>built_seq</c> only), so the pair ends stale and the next tick rebuilds it. A
    /// <c>FOR UPDATE</c> here would save only that one rebuild, and would make every late writer that has to bump one of the
    /// hour's pairs wait for the whole build, under the collector's 5 s lock timeout (#5582 review round 1).
    /// </summary>
    public const string ReadPairsSql = @"
SELECT server_id, late_seq,
       (built_seq IS DISTINCT FROM late_seq OR hash_built_seq IS DISTINCT FROM late_seq OR fleet_built_seq IS DISTINCT FROM late_seq OR top_built_seq IS DISTINCT FROM late_seq OR top_start_built_seq IS DISTINCT FROM late_seq
        OR cmp_built_seq IS DISTINCT FROM late_seq) AS stale,
       (top_built_seq IS DISTINCT FROM late_seq OR top_start_built_seq IS DISTINCT FROM late_seq) AS top_stale,
       (cmp_built_seq IS DISTINCT FROM late_seq) AS cmp_stale
FROM collect.query_store_compose_stamp_built
WHERE hour = $1
ORDER BY server_id;";

    /// <summary>
    /// Whether the hours table has recorded the hour: $1 the hour. Read under the hour's advisory lock, which every writer of the row holds, so
    /// the answer cannot change before the build ends. An hour that is not recorded is built for every server, whatever its pairs say: a server
    /// with no pair row yet has wide rows the build must still roll up.
    /// </summary>
    public const string HourRecordedSql = @"
SELECT EXISTS (SELECT 1 FROM collect.query_store_compose_stamp_hours WHERE hour = $1);";

    /// <summary>Clears the hour's rollup rows before they are rebuilt: $1 the hour, $2 the servers to clear (NULL: every server of the hour). Served by the (collection_time, server_id) index.</summary>
    public const string DeleteHourSql = @"
DELETE FROM collect.query_store_compose_stamp
WHERE collection_time >= $1
  AND collection_time < $1 + interval '1 hour'
  AND ($2::integer[] IS NULL OR server_id = ANY($2::integer[]));";

    /// <summary>
    /// Rolls up one hour of the wide table: $1 the hour, $2 the servers to roll up (NULL: every server). The partial expressions are
    /// the map's <see cref="PartialColumn.FactExpression"/> verbatim (the compiler's text), so a rollup column is exactly the
    /// aggregate the single-scan read computes over the same rows. <c>ORDER BY collection_time, server_id</c> lays the
    /// rows down in index order.
    ///
    /// <para>The <c>first_execution_time</c> floor is the one every per-server read of the wide table carries
    /// (<see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>): with the table partitioned by day on that column it
    /// lets the planner skip the leaves that cannot hold a row of the hour (the legacy table above all), and it drops no
    /// row, because every stored row has <c>first_execution_time</c> within <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>
    /// before its <c>collection_time</c> (the argument is on that member). There is no upper bound: the compiler's wide read has
    /// none either, and the rollup must hold what the wide read holds.</para>
    /// </summary>
    public static readonly string BuildHourInsertSql = $@"
INSERT INTO collect.query_store_compose_stamp ({InsertColumns()})
SELECT {FactAlias}.collection_time, {string.Join(", ", PartialColumnMap.Select(c => c.FactExpression))}, {string.Join(", ", DimensionColumns.Select(d => FactAlias + "." + d))}
FROM collect.query_store_interval_wide AS {FactAlias}
WHERE {FactAlias}.collection_time >= $1
  AND {FactAlias}.collection_time < $1 + interval '1 hour'
  AND {FactAlias}.first_execution_time >= $1 - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
  AND {ServerFilterSql}
GROUP BY {FactAlias}.collection_time, {string.Join(", ", DimensionColumns.Select(d => FactAlias + "." + d))}
ORDER BY {FactAlias}.collection_time, {FactAlias}.server_id;";

    /// <summary>The wide rows the hour's rollup rows cover, every server's, as the sum of the rollup's <c>wide_rows</c>: $1 the hour. On a
    /// build of the stale servers it counts the servers left as they were as well as the ones rebuilt. A separate statement from the
    /// insert, on the hour's rollup rows (a few thousand).</summary>
    public const string SourceRowsSql = @"
SELECT COALESCE(sum(wide_rows), 0)::bigint
FROM collect.query_store_compose_stamp
WHERE collection_time >= $1
  AND collection_time < $1 + interval '1 hour';";

    /// <summary>
    /// Records the hour's validity rows: $1 the hour, $2 built_at, $3 the servers the build covered and read in step 1, $4 their <c>late_seq</c>, $6 true
    /// for a whole-hour build. A whole-hour build gives every server of step 1 and every server in the new rollup rows a row. A build of the stale
    /// servers (<c>$6</c> false) gives a row to the servers of $3 only, and counts their rollup rows alone, so a valid pair's row is not written.
    /// <c>built_seq</c> is the value read in step
    /// 1, 0 for a server that had no row, and <c>late_seq</c> is not touched: a row a writer created or bumped after step 1
    /// therefore stays stale. <c>hash_built_seq</c> (V221, #6800) is written with the same value as <c>built_seq</c>: the hash-hourly rows
    /// were built in the same pass from the same rows. A build that sets <c>built_seq</c> only (a service host that predates V221) leaves
    /// <c>hash_built_seq</c> behind, so the pair reads as stale for the hash-hourly table and <see cref="PlanSql"/> rebuilds it. <c>top_built_seq</c> (V296, #9280)
    /// is written with the same value when the top-hourly rows built in the same pass ($5 true) and left NULL when their insert failed (the savepoint in <see cref="BuildHourAsync"/>), so the top-only path builds them later.
    /// <c>cmp_built_seq</c> (V361, #11493) is written the same way for the comparison rows ($7 true, NULL when their own savepoint failed, so the comparison-only path builds them later),
    /// with <c>cmp_fe_min</c> and <c>cmp_fe_max</c> from $8 to $10 (the servers with rolled rows and their range, <see cref="BuildCmpHourSql"/>'s result). A build that does not know the columns leaves all three as they were,
    /// so the pair it rewrites trails <c>late_seq</c> for the comparison table whenever a row moved in the hour and the comparison-only path rebuilds it.
    /// </summary>
    public const string UpsertBuiltSql = @"
INSERT INTO collect.query_store_compose_stamp_built AS b (server_id, hour, late_seq, built_seq, hash_built_seq, fleet_built_seq, top_built_seq, top_start_built_seq, built_at, source_rows, stamp_rows,
                                                         cmp_built_seq, cmp_fe_min, cmp_fe_max)
SELECT x.server_id, $1, 0, COALESCE(l.late_seq, 0), COALESCE(l.late_seq, 0), COALESCE(l.late_seq, 0), CASE WHEN $5 THEN COALESCE(l.late_seq, 0) END,
       CASE WHEN $5 THEN COALESCE(l.late_seq, 0) END, $2, COALESCE(r.source_rows, 0), COALESCE(r.stamp_rows, 0),
       CASE WHEN $7 THEN COALESCE(l.late_seq, 0) END, CASE WHEN $7 THEN c.fe_min END, CASE WHEN $7 THEN c.fe_max END
FROM
(
    SELECT u.server_id FROM unnest($3::integer[]) AS u (server_id)
    UNION
    SELECT s.server_id
    FROM collect.query_store_compose_stamp AS s
    WHERE $6::boolean
      AND s.collection_time >= $1
      AND s.collection_time < $1 + interval '1 hour'
) AS x
LEFT JOIN unnest($3::integer[], $4::bigint[]) AS l (server_id, late_seq) ON l.server_id = x.server_id
LEFT JOIN unnest($8::integer[], $9::timestamp[], $10::timestamp[]) AS c (server_id, fe_min, fe_max) ON c.server_id = x.server_id
LEFT JOIN
(
    SELECT s.server_id, sum(s.wide_rows) AS source_rows, count(*) AS stamp_rows
    FROM collect.query_store_compose_stamp AS s
    WHERE s.collection_time >= $1
      AND s.collection_time < $1 + interval '1 hour'
      AND ($6::boolean OR s.server_id = ANY($3::integer[]))
    GROUP BY s.server_id
) AS r ON r.server_id = x.server_id
ON CONFLICT (server_id, hour) DO UPDATE
SET built_seq = EXCLUDED.built_seq,
    hash_built_seq = EXCLUDED.hash_built_seq,
    fleet_built_seq = EXCLUDED.fleet_built_seq,
    top_built_seq = EXCLUDED.top_built_seq,
    top_start_built_seq = EXCLUDED.top_start_built_seq,
    cmp_built_seq = EXCLUDED.cmp_built_seq,
    cmp_fe_min = EXCLUDED.cmp_fe_min,
    cmp_fe_max = EXCLUDED.cmp_fe_max,
    built_at = EXCLUDED.built_at,
    source_rows = EXCLUDED.source_rows,
    stamp_rows = EXCLUDED.stamp_rows;";

    /// <summary>Records the hour: $1 the hour, $2 built_at.</summary>
    public const string UpsertHourSql = @"
INSERT INTO collect.query_store_compose_stamp_hours (hour, built_at)
VALUES ($1, $2)
ON CONFLICT (hour) DO UPDATE SET built_at = EXCLUDED.built_at;";

    /// <summary>
    /// The hours to build, as (hour, stale): $1 the floor (<see cref="FloorHour"/>), $2 the cap PER KIND, so at most that many
    /// stale hours and at most that many never-built hours (backlog hours: see the sixth column); <see cref="ChooseBuilds"/> splits one tick's builds between the two.
    /// First the stale hours (an hour the builder has done that has a pair with <c>built_seq IS DISTINCT FROM late_seq</c>, or with
    /// <c>hash_built_seq IS DISTINCT FROM late_seq</c> for the hash-hourly table: NULL on every hour built before V221, so those plan as
    /// stale, newest first, and the backfill is the ordinary tick),
    /// newest first; then the hours the builder has never done that are at least <see cref="BuildLag"/> old, newest first. Neither goes
    /// below the floor or below the hour of the earliest wide-table coverage claim (<c>filled_since</c>) of an enabled
    /// server, since the rollup cannot speak for earlier hours. A pair of an hour that is not in the hours table is not
    /// stale: it was created by a late writer before the builder reached the hour, and the hour's first build covers it.
    ///
    /// <para>"Now" is the STORE's clock (<c>now()</c>), not the service's: the trigger's <c>WHEN</c> reads the store's clock too, so
    /// the trigger and this plan share one clock and the skew between the service and the store drops out of the margin. A service
    /// clock that ran ahead used to shrink the margin by the skew (#5582 review round 1).</para>
    ///
    /// <para>$3 is NULL in the service. A test passes a store clock of its own (<see cref="TickOptions.StoreNow"/>), because a writer
    /// blocks a plannable hour only once it has been open for over an hour, and a test cannot wait that long.</para>
    ///
    /// <para>The sixth column, <c>backlog</c> (#6865), is true for a stale hour whose pairs are stale only for the hash-hourly table (<c>built_seq</c>
    /// equals <c>late_seq</c> but <c>hash_built_seq</c> is NULL or different): the hours every store has after V221, and the hours a service host that
    /// predates V221 built. No writer touched them, so the rollup itself is right and only the hash table waits. A stale hour with any pair whose
    /// <c>built_seq</c> differs from <c>late_seq</c> is a late-write hour, not backlog. $5 is <see cref="MaxExtraBacklogBuilds"/>: backlog hours are
    /// capped at $2 plus $5, the others at $2, so the tick can build its extra backlog hours (<see cref="ChooseExtraBacklog"/>).</para>
    ///
    /// <para>The seventh column, <c>fleet_only</c> (#7146), is true for a stale hour whose pairs all have <c>built_seq</c> and <c>hash_built_seq</c>
    /// equal to <c>late_seq</c> and differ only in <c>fleet_built_seq</c>: every hour built before V239. The stamp and the hash-hourly rows of such an
    /// hour are right, so the tick rebuilds only its fleet rows from its stamp rows (<see cref="BuildFleetHourAsync"/>) and reads no wide-table row.
    /// It is still a backlog hour for the caps and the order. Any other stale hour takes the full build.</para>
    ///
    /// <para>The eighth column, <c>top_only</c> (#9280), is true for a stale hour whose pairs all have <c>built_seq</c>, <c>hash_built_seq</c> and
    /// <c>fleet_built_seq</c> equal to <c>late_seq</c> and differ only in <c>top_built_seq</c>: every hour built before V296. The stamp, hash-hourly and fleet
    /// rows of such an hour are right, so the tick rebuilds only its top rows (<see cref="BuildTopHourAsync"/>). It is still a backlog hour for the caps and
    /// the order, so the backfill runs newest first inside the per-tick limits. <c>fleet_only</c> also requires <c>top_built_seq</c> equal to <c>late_seq</c>, so each
    /// flag means that table is the ONLY one that differs. An hour stale in two ways takes the full build.</para>
    ///
    /// <para>The ninth column, <c>cmp_only</c> (V361, #11493), is true for a stale hour whose pairs all have <c>built_seq</c>, <c>hash_built_seq</c>, <c>fleet_built_seq</c>,
    /// <c>top_built_seq</c> and <c>top_start_built_seq</c> equal to <c>late_seq</c> and differ only in <c>cmp_built_seq</c>: every hour built before V361, and every pair a build that does
    /// not know the column rewrote. The other tables' rows of such an hour are right, so the tick rebuilds only its comparison rows (<see cref="BuildCmpHourAsync"/>). It is a backlog
    /// hour for the caps and the order (the other four sequences are level, so <c>built_seq</c> is), so the backfill runs newest first inside the extra-backlog budget.
    /// <c>fleet_only</c> also requires <c>cmp_built_seq</c> equal to <c>late_seq</c>, so each flag means that table is the ONLY one that differs, and an hour stale in two ways takes the full build
    /// (<c>top_only</c> alone does not look at the comparison sequence: an hour stale for the top and the comparison tables builds its top rows, then its comparison rows on the next tick).</para>
    ///
    /// <para>The third column, <c>blocked</c>, is true for an hour an open writer of the wide table would defer (<see cref="OpenWriterSql"/>:
    /// the oldest writer started before the hour plus one hour (<see cref="WriterGuardSql"/>); a writer with no readable start blocks every hour). The cap is per kind AND
    /// per blocked, so hours that cannot build do not take the build slots of the hours that can: an old, never-built hour still builds
    /// while a writer pins the newest ones (#5582 review round 2). The blocked rows are only counted, for the log; the per-build check stays,
    /// because a writer can start between the plan and the build.</para>
    ///
    /// <para>An hour with a failure record (<see cref="FailuresTable"/>, #5867) is planned only once its <c>retry_at</c> is due by
    /// the same clock, so an hour in backoff is not planned at all between its daily attempts. The fourth column is its consecutive
    /// failures (0 for none), which <see cref="ChooseBuilds"/> uses to run it after the other hours; the fifth is true when its last
    /// failure was a statement timeout (its SQLSTATE is $4, <see cref="StatementTimeoutSqlState"/>), so its next attempt runs under <see cref="ExtendedBuildStatementTimeoutSeconds"/>.</para>
    /// </summary>
    public const string PlanSql = @"
WITH bounds AS
(
    SELECT greatest($1::timestamp, date_trunc('hour', min(c.filled_since))) AS floor_hour
    FROM collect.query_store_interval_wide_coverage AS c
    JOIN collect.servers AS sv ON sv.server_id = c.server_id
    WHERE sv.is_enabled
    HAVING min(c.filled_since) IS NOT NULL
),
clock AS
(
    SELECT coalesce($3::timestamp, now() AT TIME ZONE 'UTC') AS at
),
cutoff AS
(
    " + WriterCutoffSql + @"
),
stale AS
(
    SELECT b.hour, true AS stale, (b.hour" + BlockedByWriterTail + @") AS blocked,
           NOT bool_or(b.built_seq IS DISTINCT FROM b.late_seq) AS backlog,
           NOT bool_or(b.built_seq IS DISTINCT FROM b.late_seq OR b.hash_built_seq IS DISTINCT FROM b.late_seq OR b.top_built_seq IS DISTINCT FROM b.late_seq
                       OR b.top_start_built_seq IS DISTINCT FROM b.late_seq OR b.cmp_built_seq IS DISTINCT FROM b.late_seq) AS fleet_only,
           NOT bool_or(b.built_seq IS DISTINCT FROM b.late_seq OR b.hash_built_seq IS DISTINCT FROM b.late_seq OR b.fleet_built_seq IS DISTINCT FROM b.late_seq) AS top_only,
           NOT bool_or(b.built_seq IS DISTINCT FROM b.late_seq OR b.hash_built_seq IS DISTINCT FROM b.late_seq OR b.fleet_built_seq IS DISTINCT FROM b.late_seq OR b.top_built_seq IS DISTINCT FROM b.late_seq
                       OR b.top_start_built_seq IS DISTINCT FROM b.late_seq) AS cmp_only
    FROM collect.query_store_compose_stamp_built AS b
    JOIN collect.query_store_compose_stamp_hours AS h ON h.hour = b.hour
    CROSS JOIN bounds
    CROSS JOIN cutoff
    WHERE (b.built_seq IS DISTINCT FROM b.late_seq OR b.hash_built_seq IS DISTINCT FROM b.late_seq OR b.fleet_built_seq IS DISTINCT FROM b.late_seq OR b.top_built_seq IS DISTINCT FROM b.late_seq
           OR b.top_start_built_seq IS DISTINCT FROM b.late_seq OR b.cmp_built_seq IS DISTINCT FROM b.late_seq)
      AND b.hour >= bounds.floor_hour
    GROUP BY b.hour, cutoff.since
),
missing AS
(
    SELECT g AS hour, false AS stale, (g" + BlockedByWriterTail + @") AS blocked, false AS backlog, false AS fleet_only, false AS top_only, false AS cmp_only
    FROM bounds
    CROSS JOIN cutoff
    CROSS JOIN clock
    CROSS JOIN LATERAL generate_series(bounds.floor_hour, date_trunc('hour', clock.at - " + BuildLagSql + @"), interval '1 hour') AS g
    WHERE NOT EXISTS (SELECT 1 FROM collect.query_store_compose_stamp_hours AS h WHERE h.hour = g)
)
SELECT p.hour, p.stale, p.blocked, p.failures, p.extended, p.backlog, p.fleet_only, p.top_only, p.cmp_only
FROM
(
    SELECT u.hour, u.stale, u.blocked, u.backlog, u.fleet_only, u.top_only, u.cmp_only, coalesce(f.failures, 0) AS failures,
           coalesce(f.last_sqlstate = $4::text, false) AS extended,
           row_number() OVER (PARTITION BY u.stale, u.blocked, u.backlog ORDER BY u.hour DESC) AS rn
    FROM (SELECT * FROM stale UNION ALL SELECT * FROM missing) AS u
    LEFT JOIN collect.query_store_compose_stamp_failures AS f ON f.hour = u.hour
    CROSS JOIN clock
    WHERE f.hour IS NULL
       OR f.retry_at <= clock.at
) AS p
WHERE p.rn <= CASE WHEN p.backlog THEN $2::integer + $5::integer ELSE $2::integer END
ORDER BY p.stale DESC, p.blocked, p.hour DESC;";

    /// <summary>
    /// Records a failed build of an hour (#5867) and returns its consecutive failures, its next attempt, and whether that is a backoff:
    /// $1 the hour, $2 the SQLSTATE (NULL when the error had none), $3 the error message, $4 the <c>statement_timeout</c> the attempt ran
    /// under, $5 the store clock a test passes (NULL in the service: the store's own, as <see cref="PlanSql"/>'s), $6
    /// <see cref="ComposeFailuresBeforeBackoff"/>, $7 <see cref="ExtendedBuildStatementTimeoutSeconds"/>, $8 <see cref="BackoffInterval"/>, $9 <see cref="StatementTimeoutSqlState"/>. The
    /// next attempt is the next tick (<c>retry_at</c> = now) until the hour has failed <see cref="ComposeFailuresBeforeBackoff"/> times in
    /// a row, or until a build under the extended timeout has timed out too; from then on it is one attempt a day. Runs after the
    /// build's transaction rolled back.
    /// </summary>
    public const string RecordFailureSql = @"
INSERT INTO collect.query_store_compose_stamp_failures AS f
    (hour, failures, last_sqlstate, last_reason, last_timeout_seconds, first_failed_at, last_failed_at, retry_at)
SELECT $1, 1, $2::text, $3::text, $4::integer, c.at, c.at,
       c.at + CASE WHEN 1 >= $6::integer OR ($2::text = $9::text AND $4::integer >= $7::integer) THEN $8::interval ELSE interval '0' END
FROM (SELECT coalesce($5::timestamp, now() AT TIME ZONE 'UTC') AS at) AS c
ON CONFLICT (hour) DO UPDATE
SET failures = f.failures + 1,
    last_sqlstate = EXCLUDED.last_sqlstate,
    last_reason = EXCLUDED.last_reason,
    last_timeout_seconds = EXCLUDED.last_timeout_seconds,
    last_failed_at = EXCLUDED.last_failed_at,
    retry_at = EXCLUDED.last_failed_at
        + CASE WHEN f.failures + 1 >= $6::integer OR (EXCLUDED.last_sqlstate = $9::text AND EXCLUDED.last_timeout_seconds >= $7::integer)
               THEN $8::interval ELSE interval '0' END
RETURNING f.failures, f.retry_at, f.retry_at > f.last_failed_at AS backed_off;";

    /// <summary>A successful build clears the hour's failure record (#5867): $1 the hour. In the build's own transaction.</summary>
    public const string ClearFailureSql = @"
DELETE FROM collect.query_store_compose_stamp_failures
WHERE hour = $1;";

    /// <summary>Removes the failure records below the floor (#5867): $1 the floor. An hour the rollup no longer holds has nothing to retry.</summary>
    public const string GcFailuresSql = @"
DELETE FROM collect.query_store_compose_stamp_failures
WHERE hour < $1;";

    /// <summary>
    /// Every hour with a failure record (#5867), newest first: what <c>get_store_metrics</c> lists and the self-alert reads. An hour is
    /// in backoff when its next attempt is later than its last failure (it has failed <see cref="ComposeFailuresBeforeBackoff"/> times in a row,
    /// or timed out under the extended timeout); the others are retried next tick.
    /// </summary>
    public const string ReadFailuresSql = @"
SELECT f.hour, f.failures, f.last_sqlstate, f.last_reason, f.last_timeout_seconds, f.first_failed_at, f.last_failed_at, f.retry_at,
       f.retry_at > f.last_failed_at AS in_backoff
FROM collect.query_store_compose_stamp_failures AS f
ORDER BY f.hour DESC;";

    /// <summary>
    /// The first step of the cleanup: removes the hours below the floor from the hours table and returns them: $1 the floor.
    /// The second step removes each returned hour's rollup rows by the (collection_time, server_id) index
    /// (<see cref="GcRollupSql"/>), so the cleanup is driven from the small tables (the #5507 shape, as
    /// <c>PlanRegressionDaily</c> and <c>QueryStoreTopDaily</c>): a delete on the rollup with a bare
    /// <c>collection_time &lt; floor</c> predicate would read an index range even when nothing is due.
    /// </summary>
    public const string GcHoursSql = @"
DELETE FROM collect.query_store_compose_stamp_hours
WHERE hour < $1
RETURNING hour;";

    /// <summary>Removes the validity rows below the floor: $1 the floor. The table is small (a pair per server and hour).</summary>
    public const string GcBuiltSql = @"
DELETE FROM collect.query_store_compose_stamp_built
WHERE hour < $1;";

    /// <summary>Removes one expired hour of rollup rows, every server's: $1 the hour. Served by the (collection_time, server_id) index.</summary>
    public const string GcRollupSql = @"
DELETE FROM collect.query_store_compose_stamp
WHERE collection_time >= $1
  AND collection_time < $1 + interval '1 hour';";

    /// <summary>One planned build: <paramref name="Failures"/> is the hour's consecutive failed builds (#5867, 0 for none), and
    /// <paramref name="Extended"/> is true when the last one was a statement timeout, so this attempt runs under
    /// <see cref="ExtendedBuildStatementTimeoutSeconds"/>. <paramref name="Backlog"/> (#6865) is a stale hour that is stale only for the
    /// hash-hourly table (see <see cref="PlanSql"/>); it is also <paramref name="Stale"/>. <paramref name="FleetOnly"/> (#7146) is a stale hour that is
    /// stale only for the fleet table: the tick builds just its fleet rows. <paramref name="TopOnly"/> (#9280) is a stale hour that is stale only for the top-hourly table: the tick builds just its top rows. <paramref name="CmpOnly"/> (V361, #11493) is a stale hour that is stale only for the comparison table: the tick builds just its comparison rows.</summary>
    public readonly record struct Build(DateTime Hour, bool Stale, int Failures = 0, bool Extended = false, bool Backlog = false, bool FleetOnly = false, bool TopOnly = false, bool CmpOnly = false);

    /// <summary>One hour's failure record (<see cref="ReadFailuresSql"/>, #5867). Times are naive UTC on the store's clock.</summary>
    public readonly record struct HourFailure(
        DateTime Hour, int Failures, string? LastSqlState, string LastReason, int LastTimeoutSeconds,
        DateTime FirstFailedAt, DateTime LastFailedAt, DateTime NextAttemptAt, bool InBackoff);

    /// <summary>What <see cref="RecordFailureAsync"/> wrote: the consecutive failures, the next attempt, and whether that is a backoff.</summary>
    public readonly record struct FailureOutcome(int Failures, DateTime NextAttemptAt, bool BackedOff);

    /// <summary>What one tick did.</summary>
    public readonly record struct TickResult(int BuiltStale, int BuiltMissing, int Failed, long HoursRemoved, int Deferred = 0, int DeferredForWriters = 0, int HeldBack = 0, int BackedOff = 0, int DaysBuilt = 0, int DaysFailed = 0, int BuiltBacklog = 0)
    {
        public int Built => BuiltStale + BuiltMissing + BuiltBacklog;
    }

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>Whole hours since 1970-01-01 of <paramref name="hour"/>: the same number the trigger puts in its key and the
    /// build uses for its advisory lock.</summary>
    public static int HourNumber(DateTime hour) =>
        checked((int)((DateTime.SpecifyKind(hour, DateTimeKind.Utc) - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerHour));

    /// <summary>
    /// The earliest hour the rollup holds at <paramref name="nowUtc"/>: the retention horizon of the wide table (which purges
    /// on <c>first_execution_time</c>) moved forward by <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>, rounded up to
    /// the hour. A row collected from that hour on started after the horizon, so retention has not touched any row of
    /// the hour, and the hour's rollup is whole. Hours below it are not built and are removed by <see cref="GcAsync"/>.
    /// </summary>
    public static DateTime FloorHour(DateTime nowUtc, int retentionDays)
    {
        var edge = Unspecified(nowUtc).AddDays(-retentionDays) + QueryStoreIntervalWide.PurgeEdgeMargin;
        var hour = new DateTime(edge.Year, edge.Month, edge.Day, edge.Hour, 0, 0, DateTimeKind.Unspecified);
        return hour < edge ? hour.AddHours(1) : hour;
    }

    /// <summary>
    /// One tick's builds out of the planned candidates (<see cref="PlanSql"/>): stale hours first, newest first, then never-built hours
    /// newest first, at most <paramref name="max"/> in all. While never-built hours are waiting, stale hours take at most half of the
    /// tick's builds, so a storm of late writes (a backfill, a pending replay) that keeps marking built hours stale cannot starve the
    /// never-built backlog (a new store's first ~190 hours); with none waiting, stale hours may take every build. The reserved
    /// half goes to the never-built hours and no further (#5582 review round 1).
    ///
    /// <para>The hours that have failed before (<see cref="Build.Failures"/> above 0, #5867) run after the others, in the same order among
    /// themselves: such a build may run up to its timeout again (<see cref="ExtendedBuildStatementTimeoutSeconds"/> after a timeout), and
    /// the tick's wall-clock budget (<see cref="MaxTickDuration"/>) goes first to the hours that build.</para>
    /// </summary>
    public static IReadOnlyList<Build> ChooseBuilds(IReadOnlyList<Build> candidates, int max)
    {
        ArgumentNullException.ThrowIfNull(candidates);

        /* #6865: a backlog hour (stale only for the hash-hourly table) is not a late write, so it does not take the never-built half. It fills
           whatever the late-write stale hours and the never-built hours leave. */
        var stale = candidates.Where(b => b.Stale && !b.Backlog).OrderByDescending(b => b.Hour).ToList();
        var missing = candidates.Where(b => !b.Stale).OrderByDescending(b => b.Hour).ToList();
        var backlog = candidates.Where(b => b.Stale && b.Backlog).OrderByDescending(b => b.Hour).ToList();
        var staleCap = missing.Count > 0 ? max / 2 : max;
        var chosen = stale.Take(staleCap).ToList();
        chosen.AddRange(missing.Take(Math.Max(0, max - chosen.Count)));
        chosen.AddRange(backlog.Take(Math.Max(0, max - chosen.Count)));
        /* OrderBy is stable: the order above holds within each group. */
        return chosen.OrderBy(b => b.Failures > 0).ToList();
    }

    /// <summary>
    /// The backlog hours a tick builds after its normal builds (#6865): the backlog hours of <paramref name="candidates"/> that
    /// <paramref name="chosen"/> does not hold, newest first, at most <paramref name="maxExtra"/>. An hour that has failed before is left
    /// to the normal selection and its back-off, so an extra build never retries a failure. Pure: the tick adds the wall-clock budget.
    /// </summary>
    public static IReadOnlyList<Build> ChooseExtraBacklog(IReadOnlyList<Build> candidates, IReadOnlyList<Build> chosen, int maxExtra)
    {
        ArgumentNullException.ThrowIfNull(candidates);
        ArgumentNullException.ThrowIfNull(chosen);

        var taken = chosen.Select(b => b.Hour).ToHashSet();
        return candidates
            .Where(b => b.Stale && b.Backlog && b.Failures == 0 && !taken.Contains(b.Hour))
            .OrderByDescending(b => b.Hour)
            .Take(Math.Max(0, maxExtra))
            .ToList();
    }

    /// <summary>One plan: the hours to build, and how many hours the plan held back because an open writer of the wide table would defer them.</summary>
    public readonly record struct Plan(IReadOnlyList<Build> Builds, int HeldBack, IReadOnlyList<Build>? ExtraBacklog = null);

    /// <summary>The hours to build at <paramref name="nowUtc"/>: <see cref="ChooseBuilds"/> over <see cref="PlanSql"/>, at most <see cref="MaxBuildsPerTick"/>.</summary>
    public static async Task<IReadOnlyList<Build>> PlanBuildsAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, CancellationToken cancellationToken) =>
        (await PlanAsync(connection, nowUtc, retentionDays, cancellationToken)).Builds;

    /// <summary><see cref="PlanBuildsAsync"/> with the count of held-back hours (the plan's <c>blocked</c> rows, capped per kind like the rest).</summary>
    public static async Task<Plan> PlanAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, CancellationToken cancellationToken, DateTime? storeNow = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var builds = new List<Build>();
        var heldBack = 0;
        await using var command = new NpgsqlCommand(PlanSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        /* nowUtc only sets the retention floor; the build-lag bound is the store's clock, in the SQL. */
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = FloorHour(nowUtc, retentionDays) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxBuildsPerTick });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = storeNow is { } at ? Unspecified(at) : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = StatementTimeoutSqlState });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxExtraBacklogBuilds });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetBoolean(2))
            {
                heldBack++;
                continue;
            }

            builds.Add(new Build(reader.GetDateTime(0), reader.GetBoolean(1), reader.GetInt32(3), reader.GetBoolean(4), reader.GetBoolean(5), reader.GetBoolean(6), reader.GetBoolean(7), reader.GetBoolean(8)));
        }

        var normal = ChooseBuilds(builds, MaxBuildsPerTick);
        return new Plan(normal, heldBack, ChooseExtraBacklog(builds, normal, MaxExtraBacklogBuilds));
    }

    /// <summary>What a caller can set on <see cref="RunTickAsync(NpgsqlDataSource, DateTime, int, ILogger, Func{TimeSpan}, CancellationToken, TickOptions?)"/>:
    /// the <see cref="DeferralWatch"/> (default <see cref="DeferralWatch.Shared"/>) and, for a test, the store clock the plan uses (default: the store's own).</summary>
    public sealed record TickOptions(DeferralWatch? Watch = null, DateTime? StoreNow = null);

    /// <summary>An open writer of the wide table (<see cref="OldestWriterSql"/>). The query text is never read.</summary>
    public readonly record struct OpenWriter(int Pid, DateTime? XactStart, string ApplicationName, string BackendType, TimeSpan? OpenFor);

    /// <summary>The oldest open writer of the wide table, or null when none is open (it may have finished since the plan).</summary>
    public static async Task<OpenWriter?> FindOldestWriterAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var command = new NpgsqlCommand(OldestWriterSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new OpenWriter(
            reader.GetInt32(0),
            reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTime>(1),
            reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
            reader.IsDBNull(3) ? string.Empty : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetFieldValue<TimeSpan>(4));
    }

    /// <summary>
    /// Decides when the rollup's wait on an open writer is worth a Warning (#5582 review round 2): from the second tick in a row that held
    /// hours back, or at once when the writer's transaction has been open longer than an hour; and at most once per
    /// <see cref="WarnInterval"/>. A tick that held nothing back resets the count. State lives in the instance, so the service uses
    /// <see cref="Shared"/> (each hourly tick is a fresh call) and a test can use its own.
    /// </summary>
    public sealed class DeferralWatch
    {
        /// <summary>The least often the Warning is logged.</summary>
        public static readonly TimeSpan WarnInterval = TimeSpan.FromMinutes(10);

        /// <summary>A writer open longer than this is worth a Warning on the first tick it holds hours back.</summary>
        public static readonly TimeSpan LongWriter = TimeSpan.FromHours(1);

        /// <summary>Ticks in a row that held hours back at which the Warning is due.</summary>
        public const int TicksInARow = 2;

        private readonly object _gate = new();
        private readonly Func<DateTime> _utcNow;
        private int _ticksInARow;
        private DateTime _lastWarnUtc = DateTime.MinValue;

        public DeferralWatch(Func<DateTime>? utcNow = null)
        {
            _utcNow = utcNow ?? (() => DateTime.UtcNow);
        }

        /// <summary>The watch the service's hourly tick uses.</summary>
        public static DeferralWatch Shared { get; } = new();

        /// <summary>Records one tick; true when the Warning is due now (and claims it).</summary>
        public bool ShouldWarn(bool heldBackThisTick, TimeSpan? writerOpenFor)
        {
            lock (_gate)
            {
                if (!heldBackThisTick)
                {
                    _ticksInARow = 0;
                    return false;
                }

                _ticksInARow++;
                if (_ticksInARow < TicksInARow && !(writerOpenFor > LongWriter))
                {
                    return false;
                }

                var now = _utcNow();
                if (_lastWarnUtc != DateTime.MinValue && now - _lastWarnUtc < WarnInterval)
                {
                    return false;
                }

                _lastWarnUtc = now;
                return true;
            }
        }
    }

    /// <summary>
    /// Removes the hours below <see cref="FloorHour"/> from all three tables, the failure records and (V221, #6800) the hash-hourly
    /// table, and the days wholly below it from the day tables (<see cref="QueryStoreHashDaily.GcAsync"/>), in ONE transaction and returns how many hours
    /// went. Step one deletes the hours and the validity rows (small tables) and returns the hours; step two removes each
    /// returned hour's rollup rows by the index. A rollup row is always written in the same transaction as its hour's row,
    /// so no rollup row is left without one.
    /// </summary>
    public static async Task<long> GcAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var floor = FloorHour(nowUtc, retentionDays);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var expired = new List<DateTime>();
        await using (var hours = new NpgsqlCommand(GcHoursSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            hours.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            await using var reader = await hours.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                expired.Add(reader.GetDateTime(0));
            }
        }

        await using (var built = new NpgsqlCommand(GcBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            await built.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var failures = new NpgsqlCommand(GcFailuresSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            failures.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            await failures.ExecuteNonQueryAsync(cancellationToken);
        }

        foreach (var hour in expired)
        {
            await using var rollup = new NpgsqlCommand(GcRollupSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            rollup.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hour });
            await rollup.ExecuteNonQueryAsync(cancellationToken);
        }

        /* V221 (#6800): the hash-hourly rows below the floor, by the (hour, server_id) index, in the same transaction. By the floor and not
           by `expired`: a pre-V221 build retires hours without deleting their rows here, and `expired` never names those hours again. */
        await using (var hashHourly = new NpgsqlCommand(GcHashHourlySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            hashHourly.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            await hashHourly.ExecuteNonQueryAsync(cancellationToken);
        }

        /* V239 (#7146): the fleet rows below the floor, by the (collection_time) index, in the same transaction. By the floor, as the hash-hourly rows. */
        await using (var fleet = new NpgsqlCommand(GcFleetSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            fleet.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            await fleet.ExecuteNonQueryAsync(cancellationToken);
        }

        /* V296 (#9280): the top-hourly rows below the floor, by the (hour, server_id) index, in the same transaction. By the floor, as the hash-hourly rows. */
        await using (var topHourly = new NpgsqlCommand(GcTopHourlySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            topHourly.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            await topHourly.ExecuteNonQueryAsync(cancellationToken);
        }

        /* V361 (#11493): the comparison rows below the floor, by the (hour, server_id) index, in the same transaction and at the same floor as the top-hourly rows. */
        await using (var comparisonHourly = new NpgsqlCommand(GcComparisonHourlySql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            comparisonHourly.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = floor });
            await comparisonHourly.ExecuteNonQueryAsync(cancellationToken);
        }

        /* V221 (#6800): the day table's rows, ledger rows and failure records of every day whose whole day is below the floor, in the same transaction. */
        await QueryStoreHashDaily.GcAsync(connection, transaction, floor, cancellationToken);

        /* V365 (#11493): the comparison day table's rows, ledger rows and failure records of every day whose whole day is below the floor, in the same transaction. */
        await QueryStoreComparisonDaily.GcAsync(connection, transaction, floor, cancellationToken);

        await transaction.CommitAsync(cancellationToken);
        return expired.Count;
    }

    /// <summary>
    /// Builds one hour in one transaction (the five steps in the type's summary). Returns the wide rows the hour's rollup rows cover,
    /// every server's (<see cref="SourceRowsSql"/>), or null when the hour
    /// was DEFERRED because a writing transaction that could hold an unmarked row of it is still open (<see cref="OpenWriterSql"/>);
    /// a deferred hour changes nothing and is planned again next tick. An hour with no wide rows still gets its row in the hours table.
    /// <paramref name="statementTimeoutSeconds"/> is the transaction's <c>statement_timeout</c>: <see cref="BuildStatementTimeoutSeconds"/>,
    /// or <see cref="ExtendedBuildStatementTimeoutSeconds"/> for the attempt after a timeout (#5867). A build that commits clears the
    /// hour's failure record in the same transaction.
    /// </summary>
    public static async Task<long?> BuildHourAsync(
        NpgsqlConnection connection, DateTime hour, DateTime nowUtc, CancellationToken cancellationToken, Func<Task>? beforeCommit = null,
        int statementTimeoutSeconds = BuildStatementTimeoutSeconds, Action<NpgsqlCommand>? commandCreated = null, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfLessThan(statementTimeoutSeconds, 1);

        var hourValue = Unspecified(hour);
        /* The client waits 30 s past the server's timeout, so the server's cancel (57014, which the failure record keys on) arrives first. */
        var commandTimeout = Math.Max(CommandTimeoutSeconds, statementTimeoutSeconds + 30);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        /* The attempt's client timeout is one value for every command in it (#5871): the server grants each statement the whole
           statement_timeout, so a command left at the short client timeout would be cancelled client-side first, as a timeout
           that carries no 57014. commandCreated is a test seam that sees each command as it is made. */
        NpgsqlCommand NewCommand(string sql)
        {
            var created = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeout };
            commandCreated?.Invoke(created);
            return created;
        }

        await using (var timeout = NewCommand(StatementTimeoutSql(statementTimeoutSeconds)))
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var advisory = NewCommand(HourLockSql))
        {
            advisory.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = HourNumber(hourValue) });
            await advisory.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var writers = NewCommand(OpenWriterSql))
        {
            writers.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            /* One row (the oldest such writer) when an hour would defer, none when no writer of the wide table could hold an unmarked row. */
            if (await writers.ExecuteScalarAsync(cancellationToken) is not null)
            {
                await transaction.RollbackAsync(cancellationToken);
                return null;
            }
        }

        bool recorded;
        await using (var recordedCheck = NewCommand(HourRecordedSql))
        {
            recordedCheck.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            recorded = Convert.ToBoolean(await recordedCheck.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        var servers = new List<int>();
        var lateSeqs = new List<long>();
        var staleFlags = new List<bool>();
        await using (var readPairs = NewCommand(ReadPairsSql))
        {
            readPairs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await using var reader = await readPairs.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                servers.Add(reader.GetInt32(0));
                lateSeqs.Add(reader.GetInt64(1));
                staleFlags.Add(reader.GetBoolean(2));
            }
        }

        /* The servers this build covers: every server (a NULL filter) for an hour not recorded yet and for an hour whose pairs are all stale, so a
           first build and a rung's backfill build as they always do; otherwise the servers whose pair is stale, and a valid pair's rows and
           ledger row are left as they are. Each covered server is built against the late_seq read with its stale flag. */
        var whole = !recorded || staleFlags.TrueForAll(flag => flag);
        var coveredServers = new List<int>();
        var coveredSeqs = new List<long>();
        for (var i = 0; i < servers.Count; i++)
        {
            if (whole || staleFlags[i])
            {
                coveredServers.Add(servers[i]);
                coveredSeqs.Add(lateSeqs[i]);
            }
        }

        var rebuild = whole || coveredServers.Count > 0;
        NpgsqlParameter ServerFilter() => new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = whole ? DBNull.Value : (object)coveredServers.ToArray() };

        var topBuilt = true;
        var cmpBuilt = true;
        var cmpServers = new List<int>();
        var cmpFeMin = new List<DateTime>();
        var cmpFeMax = new List<DateTime>();
        if (rebuild)
        {
            await using (var delete = NewCommand(DeleteHourSql))
            {
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                delete.Parameters.Add(ServerFilter());
                await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var insert = NewCommand(BuildHourInsertSql))
            {
                insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                insert.Parameters.Add(ServerFilter());
                await insert.ExecuteNonQueryAsync(cancellationToken);
            }

            /* V221 (#6800): the hash-hourly rows of the same hour and servers, in this transaction, so the table and the stamp rows come from the same
               pass. The ledger's hash_built_seq below is the same value as built_seq. */
            await using (var deleteHash = NewCommand(DeleteHashHourSql))
            {
                deleteHash.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                deleteHash.Parameters.Add(ServerFilter());
                await deleteHash.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var insertHash = NewCommand(BuildHashHourInsertSql))
            {
                insertHash.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                insertHash.Parameters.Add(ServerFilter());
                await insertHash.ExecuteNonQueryAsync(cancellationToken);
            }

            /* V239 (#7146): the fleet rows of the hour, from the hour's stamp rows in this transaction. The fleet table spans servers, so the hour is
               always rebuilt whole: a fresh aggregate of every server's stamp rows, the rebuilt servers' new rows and the others' untouched ones.
               fleet_built_seq below is built_seq. */
            await using (var deleteFleet = NewCommand(DeleteFleetHourSql))
            {
                deleteFleet.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                await deleteFleet.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var insertFleet = NewCommand(BuildFleetHourInsertSql))
            {
                insertFleet.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                await insertFleet.ExecuteNonQueryAsync(cancellationToken);
            }

            /* V296 (#9280): the top-hourly rows of the same hour and servers, from the wide rows, in this transaction, inside a savepoint. The stamp insert already runs
               close to its statement timeout on a large store, so a top insert that fails (a timeout above all) must not fail the hour the stamp, hash-hourly
               and fleet rows came from. On failure the savepoint is rolled back, the hour commits without top rows, and top_built_seq stays NULL, so the
               top-only path builds them later. A cancellation is not swallowed. top_built_seq below is the late_seq read in step 1. */
            await transaction.SaveAsync(TopSavepoint, cancellationToken);
            try
            {
                await using (var deleteTop = NewCommand(DeleteTopHourSql))
                {
                    deleteTop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                    deleteTop.Parameters.Add(ServerFilter());
                    await deleteTop.ExecuteNonQueryAsync(cancellationToken);
                }

                await using (var insertTop = NewCommand(BuildTopHourInsertSql))
                {
                    insertTop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                    insertTop.Parameters.Add(ServerFilter());
                    await insertTop.ExecuteNonQueryAsync(cancellationToken);
                }

                await transaction.ReleaseAsync(TopSavepoint, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await transaction.RollbackAsync(TopSavepoint, cancellationToken);
                topBuilt = false;
                logger?.LogWarning("Query Store compose rollup: the top rows of hour {Hour:yyyy-MM-dd HH}:00 failed ({Message}); the hour is built without them and the top-only pass retries them", hourValue, ex.Message);
            }

            /* V361 (#11493): the comparison rows of the same hour and servers, from the wide rows, in this transaction, inside a savepoint of their own, as the top rows are. A failure
               (a timeout above all) rolls back to the savepoint: the hour commits with its stamp, hash-hourly, fleet and top rows, cmp_built_seq stays NULL for these pairs, and the
               comparison-only pass builds them later. A cancellation is not swallowed. cmp_built_seq below is the late_seq read in step 1, as every sequence is. */
            await transaction.SaveAsync(CmpSavepoint, cancellationToken);
            try
            {
                await using (var deleteCmp = NewCommand(DeleteCmpHourSql))
                {
                    deleteCmp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                    deleteCmp.Parameters.Add(ServerFilter());
                    await deleteCmp.ExecuteNonQueryAsync(cancellationToken);
                }

                await using (var insertCmp = NewCommand(BuildCmpHourSql))
                {
                    insertCmp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                    insertCmp.Parameters.Add(ServerFilter());
                    await ReadCmpRangesAsync(insertCmp, cmpServers, cmpFeMin, cmpFeMax, cancellationToken);
                }

                await transaction.ReleaseAsync(CmpSavepoint, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await transaction.RollbackAsync(CmpSavepoint, cancellationToken);
                cmpBuilt = false;
                cmpServers.Clear();
                cmpFeMin.Clear();
                cmpFeMax.Clear();
                logger?.LogWarning("Query Store compose rollup: the comparison rows of hour {Hour:yyyy-MM-dd HH}:00 failed ({Message}); the hour is built without them and the comparison-only pass retries them", hourValue, ex.Message);
            }
        }

        long sourceRows;
        await using (var count = NewCommand(SourceRowsSql))
        {
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            sourceRows = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken));
        }

        if (rebuild)
        {
            await using (var built = NewCommand(UpsertBuiltSql))
            {
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = coveredServers.ToArray() });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = coveredSeqs.ToArray() });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = topBuilt });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = whole });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = cmpBuilt });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = cmpServers.ToArray() });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = cmpFeMin.ToArray() });
                built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = cmpFeMax.ToArray() });
                await built.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var hours = NewCommand(UpsertHourSql))
            {
                hours.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                hours.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
                await hours.ExecuteNonQueryAsync(cancellationToken);
            }
        }

        await using (var clear = NewCommand(ClearFailureSql))
        {
            clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await clear.ExecuteNonQueryAsync(cancellationToken);
        }

        /* Test seam: runs with the build's row locks still held and nothing committed (a late write that bumps a pair the build has
           already upserted waits here for the commit). */
        if (beforeCommit is not null)
        {
            await beforeCommit();
        }

        await transaction.CommitAsync(cancellationToken);
        return sourceRows;
    }

    /// <summary>
    /// Rebuilds one hour's FLEET rows only, from the hour's stamp rows, in one transaction (#7146). For an hour whose stamp and hash-hourly rows are
    /// valid and only <c>fleet_built_seq</c> differs (<see cref="Build.FleetOnly"/>): every hour built before V239. It reads no wide-table row,
    /// so the upgrade does not rebuild every retained hour from the wide table. Takes the hour's advisory lock (<see cref="HourLockSql"/>), so it never
    /// runs beside a full build of the same hour, deletes and inserts the fleet rows as the full build does, then marks the hour's pairs
    /// (<see cref="MarkFleetBuiltSql"/>). The mark copies <c>built_seq</c>, so a late writer that bumped <c>late_seq</c> leaves the hour stale for the full
    /// build. No open-writer check: this reads no wide-table row and the stamp rows do not change here. Returns the hour's stamp rows
    /// (<see cref="SourceRowsSql"/>), never null, as <see cref="BuildHourAsync"/> does when the hour built.
    /// </summary>
    public static async Task<long?> BuildFleetHourAsync(
        NpgsqlConnection connection, DateTime hour, CancellationToken cancellationToken,
        int statementTimeoutSeconds = BuildStatementTimeoutSeconds, Action<NpgsqlCommand>? commandCreated = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfLessThan(statementTimeoutSeconds, 1);

        var hourValue = Unspecified(hour);
        var commandTimeout = Math.Max(CommandTimeoutSeconds, statementTimeoutSeconds + 30);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        NpgsqlCommand NewCommand(string sql)
        {
            var created = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeout };
            commandCreated?.Invoke(created);
            return created;
        }

        await using (var timeout = NewCommand(StatementTimeoutSql(statementTimeoutSeconds)))
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var advisory = NewCommand(HourLockSql))
        {
            advisory.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = HourNumber(hourValue) });
            await advisory.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var deleteFleet = NewCommand(DeleteFleetHourSql))
        {
            deleteFleet.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await deleteFleet.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var insertFleet = NewCommand(BuildFleetHourInsertSql))
        {
            insertFleet.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await insertFleet.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var mark = NewCommand(MarkFleetBuiltSql))
        {
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await mark.ExecuteNonQueryAsync(cancellationToken);
        }

        long sourceRows;
        await using (var count = NewCommand(SourceRowsSql))
        {
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            sourceRows = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken));
        }

        await using (var clear = NewCommand(ClearFailureSql))
        {
            clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await clear.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return sourceRows;
    }

    /// <summary>
    /// Rebuilds one hour's TOP rows only, in one transaction (#9280). For an hour whose stamp, hash-hourly and fleet rows are valid and only
    /// <c>top_built_seq</c> differs (<see cref="Build.TopOnly"/>): every hour built before V296. It reads the hour's wide rows once, as the full build
    /// does, and rewrites none of the stamp, hash-hourly or fleet rows, so the upgrade does not rebuild every retained hour in full. Takes the hour's
    /// advisory lock (<see cref="HourLockSql"/>) and runs the open-writer check (<see cref="OpenWriterSql"/>), as <see cref="BuildHourAsync"/> does,
    /// because it reads the wide table: a deferred hour changes nothing and returns null. It reads the hour's pairs (<see cref="ReadPairsSql"/>)
    /// BEFORE it aggregates, deletes and inserts the hour's top rows, then sets <c>top_built_seq</c> to the values read (<see cref="MarkTopBuiltSql"/>),
    /// so a late write after the read leaves the pair stale and the next tick builds it again. Returns the hour's stamp rows (<see cref="SourceRowsSql"/>)
    /// when the hour built.
    /// </summary>
    public static async Task<long?> BuildTopHourAsync(
        NpgsqlConnection connection, DateTime hour, CancellationToken cancellationToken,
        int statementTimeoutSeconds = BuildStatementTimeoutSeconds, Action<NpgsqlCommand>? commandCreated = null, Func<Task>? beforeCommit = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfLessThan(statementTimeoutSeconds, 1);

        var hourValue = Unspecified(hour);
        var commandTimeout = Math.Max(CommandTimeoutSeconds, statementTimeoutSeconds + 30);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        NpgsqlCommand NewCommand(string sql)
        {
            var created = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeout };
            commandCreated?.Invoke(created);
            return created;
        }

        await using (var timeout = NewCommand(StatementTimeoutSql(statementTimeoutSeconds)))
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var advisory = NewCommand(HourLockSql))
        {
            advisory.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = HourNumber(hourValue) });
            await advisory.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var writers = NewCommand(OpenWriterSql))
        {
            writers.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            if (await writers.ExecuteScalarAsync(cancellationToken) is not null)
            {
                await transaction.RollbackAsync(cancellationToken);
                return null;
            }
        }

        bool recorded;
        await using (var recordedCheck = NewCommand(HourRecordedSql))
        {
            recordedCheck.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            recorded = Convert.ToBoolean(await recordedCheck.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        var servers = new List<int>();
        var lateSeqs = new List<long>();
        var topStaleFlags = new List<bool>();
        await using (var readPairs = NewCommand(ReadPairsSql))
        {
            readPairs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await using var reader = await readPairs.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                servers.Add(reader.GetInt32(0));
                lateSeqs.Add(reader.GetInt64(1));
                topStaleFlags.Add(reader.GetBoolean(3));
            }
        }

        /* As the full build: every server for an hour not recorded and for an hour whose pairs are all stale for the table, otherwise the
           servers whose top_built_seq trails, built and marked against the late_seq read with the flag. */
        var whole = !recorded || topStaleFlags.TrueForAll(flag => flag);
        var coveredServers = new List<int>();
        var coveredSeqs = new List<long>();
        for (var i = 0; i < servers.Count; i++)
        {
            if (whole || topStaleFlags[i])
            {
                coveredServers.Add(servers[i]);
                coveredSeqs.Add(lateSeqs[i]);
            }
        }

        NpgsqlParameter ServerFilter() => new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = whole ? DBNull.Value : (object)coveredServers.ToArray() };

        if (whole || coveredServers.Count > 0)
        {
            await using (var deleteTop = NewCommand(DeleteTopHourSql))
            {
                deleteTop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                deleteTop.Parameters.Add(ServerFilter());
                await deleteTop.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var insertTop = NewCommand(BuildTopHourInsertSql))
            {
                insertTop.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                insertTop.Parameters.Add(ServerFilter());
                await insertTop.ExecuteNonQueryAsync(cancellationToken);
            }

            await using (var mark = NewCommand(MarkTopBuiltSql))
            {
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = coveredServers.ToArray() });
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = coveredSeqs.ToArray() });
                await mark.ExecuteNonQueryAsync(cancellationToken);
            }
        }

        long sourceRows;
        await using (var count = NewCommand(SourceRowsSql))
        {
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            sourceRows = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken));
        }

        await using (var clear = NewCommand(ClearFailureSql))
        {
            clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await clear.ExecuteNonQueryAsync(cancellationToken);
        }

        /* Test seam, as BuildHourAsync's: runs with nothing committed. */
        if (beforeCommit is not null)
        {
            await beforeCommit();
        }

        await transaction.CommitAsync(cancellationToken);
        return sourceRows;
    }

    /// <summary>Runs <see cref="BuildCmpHourSql"/> (<paramref name="command"/>) and collects its (server, oldest, newest <c>first_execution_time</c>) rows, so the reader is closed before the caller releases or rolls back the savepoint.</summary>
    private static async Task ReadCmpRangesAsync(NpgsqlCommand command, List<int> servers, List<DateTime> feMin, List<DateTime> feMax, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A server with rolled rows has a first_execution_time on every one of them (the column is part of the wide key), so the range is never NULL here. */
            servers.Add(reader.GetInt32(0));
            feMin.Add(reader.GetDateTime(1));
            feMax.Add(reader.GetDateTime(2));
        }
    }

    /// <summary>
    /// Rebuilds one hour's COMPARISON rows only, in one transaction (V361, #11493). For an hour whose stamp, hash-hourly, fleet and top rows are valid and only
    /// <c>cmp_built_seq</c> differs (<see cref="Build.CmpOnly"/>): every hour built before V361. It reads the hour's wide rows once, as the full build does, and rewrites none of
    /// the stamp, hash-hourly, fleet or top rows, so the upgrade does not rebuild every retained hour in full. Takes the hour's advisory lock (<see cref="HourLockSql"/>) and runs
    /// the open-writer check (<see cref="OpenWriterSql"/>), as <see cref="BuildHourAsync"/> does, because it reads the wide table: a deferred hour changes nothing and returns null.
    /// It reads the hour's pairs (<see cref="ReadPairsSql"/>) BEFORE it aggregates, deletes and inserts the hour's comparison rows, then sets <c>cmp_built_seq</c> and the
    /// first-execution range to the values read and aggregated (<see cref="MarkCmpBuiltSql"/>), so a late write after the read leaves the pair stale and the next tick builds
    /// it again. A failed insert fails the build here (the transaction rolls back and the hour is recorded as failed), since this path has nothing else to commit.
    /// Returns the hour's stamp rows (<see cref="SourceRowsSql"/>) when the hour built.
    /// </summary>
    public static async Task<long?> BuildCmpHourAsync(
        NpgsqlConnection connection, DateTime hour, CancellationToken cancellationToken,
        int statementTimeoutSeconds = BuildStatementTimeoutSeconds, Action<NpgsqlCommand>? commandCreated = null, Func<Task>? beforeCommit = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfLessThan(statementTimeoutSeconds, 1);

        var hourValue = Unspecified(hour);
        var commandTimeout = Math.Max(CommandTimeoutSeconds, statementTimeoutSeconds + 30);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        NpgsqlCommand NewCommand(string sql)
        {
            var created = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeout };
            commandCreated?.Invoke(created);
            return created;
        }

        await using (var timeout = NewCommand(StatementTimeoutSql(statementTimeoutSeconds)))
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var advisory = NewCommand(HourLockSql))
        {
            advisory.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = HourNumber(hourValue) });
            await advisory.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var writers = NewCommand(OpenWriterSql))
        {
            writers.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            if (await writers.ExecuteScalarAsync(cancellationToken) is not null)
            {
                await transaction.RollbackAsync(cancellationToken);
                return null;
            }
        }

        bool recorded;
        await using (var recordedCheck = NewCommand(HourRecordedSql))
        {
            recordedCheck.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            recorded = Convert.ToBoolean(await recordedCheck.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        /* The late_seq read comes BEFORE the aggregate below. A change committed before this read has its rows committed with it, so the aggregate sees them. A change
           committed after it leaves late_seq above the cmp_built_seq the mark writes, so the pair ends stale and the next tick rebuilds it. */
        var servers = new List<int>();
        var lateSeqs = new List<long>();
        var cmpStaleFlags = new List<bool>();
        await using (var readPairs = NewCommand(ReadPairsSql))
        {
            readPairs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await using var reader = await readPairs.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                servers.Add(reader.GetInt32(0));
                lateSeqs.Add(reader.GetInt64(1));
                cmpStaleFlags.Add(reader.GetBoolean(4));
            }
        }

        /* As the top-only build: every server for an hour not recorded and for an hour whose pairs are all stale for the table, otherwise the servers whose
           cmp_built_seq trails, built and marked against the late_seq read with the flag. */
        var whole = !recorded || cmpStaleFlags.TrueForAll(flag => flag);
        var coveredServers = new List<int>();
        var coveredSeqs = new List<long>();
        for (var i = 0; i < servers.Count; i++)
        {
            if (whole || cmpStaleFlags[i])
            {
                coveredServers.Add(servers[i]);
                coveredSeqs.Add(lateSeqs[i]);
            }
        }

        NpgsqlParameter ServerFilter() => new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = whole ? DBNull.Value : (object)coveredServers.ToArray() };

        if (whole || coveredServers.Count > 0)
        {
            await using (var deleteCmp = NewCommand(DeleteCmpHourSql))
            {
                deleteCmp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                deleteCmp.Parameters.Add(ServerFilter());
                await deleteCmp.ExecuteNonQueryAsync(cancellationToken);
            }

            var feServers = new List<int>();
            var feMin = new List<DateTime>();
            var feMax = new List<DateTime>();
            await using (var insertCmp = NewCommand(BuildCmpHourSql))
            {
                insertCmp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                insertCmp.Parameters.Add(ServerFilter());
                await ReadCmpRangesAsync(insertCmp, feServers, feMin, feMax, cancellationToken);
            }

            await using (var mark = NewCommand(MarkCmpBuiltSql))
            {
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = coveredServers.ToArray() });
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = coveredSeqs.ToArray() });
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = feServers.ToArray() });
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = feMin.ToArray() });
                mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = feMax.ToArray() });
                await mark.ExecuteNonQueryAsync(cancellationToken);
            }
        }

        long sourceRows;
        await using (var count = NewCommand(SourceRowsSql))
        {
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            sourceRows = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken));
        }

        await using (var clear = NewCommand(ClearFailureSql))
        {
            clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = hourValue });
            await clear.ExecuteNonQueryAsync(cancellationToken);
        }

        /* Test seam, as BuildTopHourAsync's: runs with nothing committed. */
        if (beforeCommit is not null)
        {
            await beforeCommit();
        }

        await transaction.CommitAsync(cancellationToken);
        return sourceRows;
    }

    /// <summary>Records a failed build (<see cref="RecordFailureSql"/>, #5867) on <paramref name="connection"/>, outside any transaction.</summary>
    public static async Task<FailureOutcome> RecordFailureAsync(
        NpgsqlConnection connection, DateTime hour, string? sqlState, string reason, int timeoutSeconds, DateTime? storeNow, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var command = new NpgsqlCommand(RecordFailureSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hour) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)sqlState ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = reason ?? string.Empty });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = timeoutSeconds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = storeNow is { } at ? Unspecified(at) : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ComposeFailuresBeforeBackoff });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ExtendedBuildStatementTimeoutSeconds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = BackoffInterval });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = StatementTimeoutSqlState });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new FailureOutcome(reader.GetInt32(0), reader.GetDateTime(1), reader.GetBoolean(2));
    }

    /// <summary>Every hour with a failure record (<see cref="ReadFailuresSql"/>, #5867), newest first. Empty on a store below
    /// <see cref="FailuresRungVersion"/> (the table is absent there).</summary>
    public static async Task<IReadOnlyList<HourFailure>> ReadFailuresAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var rows = new List<HourFailure>();
        await using (var probe = new NpgsqlCommand("SELECT to_regclass('" + FailuresTable + "') IS NOT NULL;", connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return rows;
            }
        }

        await using var command = new NpgsqlCommand(ReadFailuresSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new HourFailure(
                reader.GetDateTime(0), reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetString(3), reader.GetInt32(4),
                reader.GetDateTime(5), reader.GetDateTime(6), reader.GetDateTime(7), reader.GetBoolean(8)));
        }

        return rows;
    }

    /// <summary>
    /// The WARN for a failed build (#5867). Before the backoff: one line per attempt, saying the hour is retried next tick (and under the
    /// extended timeout after a statement timeout). In backoff, the build runs once a day, so this is one line a day, naming the
    /// consecutive failures, the last reason and the next attempt.
    /// </summary>
    private static void LogFailure(ILogger logger, Exception ex, Build item, string? sqlState, FailureOutcome? outcome)
    {
        if (outcome is { BackedOff: true } backoff)
        {
            logger.LogWarning(ex,
                "Query Store compose rollup: building hour {Hour:yyyy-MM-dd HH}:00 (stale {Stale}) has failed {Failures} time(s) in a row; it is retried once a day, next at {Next:yyyy-MM-dd HH:mm} UTC, and get_store_metrics lists it: {Message}",
                item.Hour, item.Stale, backoff.Failures, backoff.NextAttemptAt, ex.Message);
            return;
        }

        var extendedNext = string.Equals(sqlState, StatementTimeoutSqlState, StringComparison.Ordinal);
        logger.LogWarning(ex,
            "Query Store compose rollup: building hour {Hour:yyyy-MM-dd HH}:00 (stale {Stale}) failed ({Failures} time(s) in a row) and is retried next tick{Timeout}: {Message}",
            item.Hour, item.Stale, outcome?.Failures ?? item.Failures + 1,
            extendedNext ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" under a {ExtendedBuildStatementTimeoutSeconds} s statement timeout") : string.Empty,
            ex.Message);
    }

    /// <summary>
    /// One maintenance tick: remove the expired hours, plan, then build each hour in its own transaction. A build that fails is
    /// logged (naming the hour), recorded (<see cref="RecordFailureSql"/>, #5867) and the loop goes on: the next tick retries it, under
    /// <see cref="ExtendedBuildStatementTimeoutSeconds"/> after a statement timeout, until it has failed <see cref="ComposeFailuresBeforeBackoff"/>
    /// times in a row (or timed out under the extended timeout), and once a day after that. Once <see cref="MaxTickDuration"/> has passed
    /// no further build starts, and the planned hours left are reported as deferred.
    /// </summary>
    public static Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, nowUtc, retentionDays, logger, () => clock.Elapsed, cancellationToken);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, DateTime, int, ILogger, CancellationToken)"/> with the elapsed time
    /// since the tick began supplied by <paramref name="elapsed"/>, read before each build starts, and <see cref="TickOptions"/>.</summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, Func<TimeSpan> elapsed, CancellationToken cancellationToken,
        TickOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);

        int builtStale = 0, builtMissing = 0, builtBacklog = 0, failed = 0, started = 0, deferredForWriters = 0, backedOff = 0;
        var watch = options?.Watch ?? DeferralWatch.Shared;

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.ComposeRollup, cancellationToken);
        var removed = await GcAsync(connection, nowUtc, retentionDays, cancellationToken);
        var planned = await PlanAsync(connection, nowUtc, retentionDays, cancellationToken, options?.StoreNow);
        var plan = planned.Builds;

        /* #6865: after the normal builds the tick keeps building backlog hours, newest first, while the extra builds stay inside
           ExtraBacklogBudget and the tick inside MaxTickDuration. Each one is built, failed and backed off like any other hour. */
        var extra = planned.ExtraBacklog ?? Array.Empty<Build>();
        TimeSpan? extraStart = null;
        var startedExtra = 0;
        foreach (var (item, isExtra) in plan.Select(build => (build, false)).Concat(extra.Select(build => (build, true))))
        {
            if (elapsed() >= MaxTickDuration)
            {
                break;
            }

            if (isExtra)
            {
                extraStart ??= elapsed();
                if (elapsed() - extraStart.Value >= ExtraBacklogBudget)
                {
                    break;
                }

                startedExtra++;
            }

            started++;
            var timeoutSeconds = item.Extended ? ExtendedBuildStatementTimeoutSeconds : BuildStatementTimeoutSeconds;
            try
            {
                /* #7146: an hour stale only for the fleet table needs just its fleet rows, rebuilt from its stamp rows (no wide-table read). */
                var built = item.FleetOnly
                    ? await BuildFleetHourAsync(connection, item.Hour, cancellationToken, statementTimeoutSeconds: timeoutSeconds)
                    : item.CmpOnly
                        /* #11493: an hour stale only for the comparison table needs just its comparison rows, from the wide rows. Before TopOnly, which also holds for such an hour. */
                        ? await BuildCmpHourAsync(connection, item.Hour, cancellationToken, statementTimeoutSeconds: timeoutSeconds)
                        : item.TopOnly
                            /* #9280: an hour stale only for the top-hourly table needs just its top rows, from the wide rows. */
                            ? await BuildTopHourAsync(connection, item.Hour, cancellationToken, statementTimeoutSeconds: timeoutSeconds)
                            : await BuildHourAsync(connection, item.Hour, nowUtc, cancellationToken, statementTimeoutSeconds: timeoutSeconds, logger: logger);
                if (built is null)
                {
                    /* Only a plan hour is "deferred" by a writer: an extra the writer held is opportunistic and is the next tick's backlog, so it is in
                       neither Deferred nor the writer warning's count (it would report hours the plan never held, #6865). */
                    if (!isExtra)
                    {
                        deferredForWriters++;
                    }

                    continue;
                }

                if (item.Backlog)
                {
                    builtBacklog++;
                }
                else if (item.Stale)
                {
                    builtStale++;
                }
                else
                {
                    builtMissing++;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                var sqlState = (ex as PostgresException)?.SqlState;
                FailureOutcome? outcome = null;
                try
                {
                    outcome = await RecordFailureAsync(connection, item.Hour, sqlState, ex.Message, timeoutSeconds, options?.StoreNow, cancellationToken);
                }
                catch (Exception recordEx) when (recordEx is not OperationCanceledException)
                {
                    /* A broken connection fails the record too; the hour has no new record and is planned again next tick, as before #5867. */
                    logger.LogDebug("Query Store compose rollup: recording the failure of hour {Hour:yyyy-MM-dd HH}:00 failed: {Message}", item.Hour, recordEx.Message);
                }

                LogFailure(logger, ex, item, sqlState, outcome);
                if (outcome is { BackedOff: true })
                {
                    backedOff++;
                }
            }
        }

        /* V221 (#6800): the days whose 24 hours are built and valid, after the hours of this tick, newest first, at most QueryStoreHashDaily.MaxBuildsPerTick. */
        var days = await QueryStoreHashDaily.RunTickAsync(connection, nowUtc, logger, elapsed, options?.StoreNow, cancellationToken);

        /* V365 (#11493): the comparison rollup's days, in the same tick after the hash days, at most QueryStoreComparisonDaily.MaxBuildsPerTick. Its count is not part of the tick's
           result: a failure is logged and recorded by the step itself, and the hash days' counts stay what they were. */
        await QueryStoreComparisonDaily.RunTickAsync(connection, nowUtc, logger, elapsed, options?.StoreNow, cancellationToken);

        /* An open writer of the wide table held hours back: at plan time (the hours it would defer never took a build slot) or at build
           time (it started between the plan and the build). Name it, once per tick, however many hours; the next tick retries. */
        var heldBack = planned.HeldBack + deferredForWriters;
        OpenWriter? writer = null;
        if (heldBack > 0)
        {
            try
            {
                writer = await FindOldestWriterAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogDebug("Query Store compose rollup: the open-writer lookup failed: {Message}", ex.Message);
            }
        }

        var due = heldBack > 0 && watch.ShouldWarn(true, writer?.OpenFor);
        if (heldBack > 0)
        {
            var who = writer is { } open
                ? string.Format(System.Globalization.CultureInfo.InvariantCulture, "pid {0}, started {1}, application {2}, backend type {3}",
                    open.Pid, open.XactStart is { } at ? at.ToString("u", System.Globalization.CultureInfo.InvariantCulture) : "unknown (not readable)", open.ApplicationName, open.BackendType)
                : "it has finished since";
            logger.Log(due ? LogLevel.Warning : LogLevel.Information,
                "Query Store compose rollup: {Count} hour(s) wait for a transaction that writes the Query Store wide table and is still open ({Writer}); the rollup builds the other hours and retries these next tick",
                heldBack, who);
        }
        else
        {
            watch.ShouldWarn(false, null);
        }

        /* The extra builds are opportunistic: the ones the budget did not reach are not "deferred", they are the next tick's backlog. */
        var deferred = plan.Count - (started - startedExtra) + deferredForWriters;
        var result = new TickResult(builtStale, builtMissing, failed, removed, deferred, deferredForWriters, planned.HeldBack, backedOff, days.Built, days.Failed, builtBacklog);
        /* #7762: the timer runs every 15 minutes, so a tick that built, removed, failed and deferred nothing is a Debug line (96 an hour at the
           Information level would bury the ticks that did work). */
        var quiet = result.Built == 0 && failed == 0 && deferred == 0 && removed == 0 && days.Built == 0 && days.Failed == 0;
        logger.Log(quiet ? LogLevel.Debug : LogLevel.Information, "Query Store compose rollup: built {Built} hour(s) (stale {Stale}, missing {Missing}, backlog {Backlog}), failed {Failed}, deferred {Deferred}, removed {Removed} hour(s), built {DaysBuilt} day(s), failed {DaysFailed} day(s), {ElapsedMs} ms",
            result.Built, builtStale, builtMissing, builtBacklog, failed, deferred, removed, days.Built, days.Failed, (long)elapsed().TotalMilliseconds);
        return result;
    }
}
