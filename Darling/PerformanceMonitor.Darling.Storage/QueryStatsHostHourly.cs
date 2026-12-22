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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The hourly host-object rollup of <c>collect.query_stats</c> (#9164): one row per (server, UTC hour, database, query hash,
/// host object) with the aggregates <c>DarlingDataReader.TopQueriesSql</c> builds. Past day reads take whole hours from here and
/// raw only for the edges.
/// <para>Sums, minimums, maximums, handles and <c>raw_rows</c> cover only rows where <c>sample_interval_seconds IS DISTINCT
/// FROM 0</c>. Observations, <c>last_execution_time</c>, the CPU peak and <c>latest_text_key</c> cover every row, so a key with
/// only zero-interval rows keeps a NULL-sum row for its text. <c>digests</c> is unioned to count distinct texts.</para>
/// <para>An hour closes after it ends plus <see cref="Grace"/> and is built in one repeatable-read transaction, recording
/// <c>raw_rows</c> and <c>ledger_rows</c>. It is rebuilt only when the ledger moves (late rows count into it in the same
/// transaction), or once after <see cref="SettleAfter"/> when the two counts differ (#9457). A tick builds newest hours first,
/// bounded by <see cref="MaxHoursPerTick"/> and <see cref="MaxTickDuration"/>.</para>
/// <para><see cref="IncompleteHoursAsync"/> names hours not held whole. Those come from raw.</para>
/// <para>The horizon is raw <c>query_stats</c>'s retention (<see cref="HorizonDays"/>; on a TimescaleDB hypertable
/// <see cref="TimescaleSupport.RawRetentionSpan"/>). Older hours are pruned oldest first, <see cref="PruneSliceHours"/> per
/// transaction (<see cref="PruneAsync"/>). A failed slice ends that tick's prune but not planning or building (#9711). A window
/// reaching an unheld hour reads it from raw (#9684).</para>
/// </summary>
public static class QueryStatsHostHourly
{
    /// <summary>The migration that creates the two tables.</summary>
    public const int Version = 287;

    /// <summary>The rollup table.</summary>
    public const string Table = "collect.query_stats_host_hourly";

    /// <summary>The table that says which (server, hour) the rollup holds and what each build counted.</summary>
    public const string BuiltTable = "collect.query_stats_host_hourly_built";

    /// <summary>An hour is closed once it has ended and this has passed: a batch that was collected inside the hour has committed by then.</summary>
    public static readonly TimeSpan Grace = TimeSpan.FromMinutes(10);

    /// <summary>
    /// An hour built before its end plus <see cref="Grace"/> plus one tick (an hour) is built once more when its <c>raw_rows</c> differs
    /// from its <c>ledger_rows</c>. A build whose counts match is final until the ledger moves (#9457), because the ledger already
    /// makes a late row due.
    /// </summary>
    public static readonly TimeSpan SettleAfter = Grace + TimeSpan.FromHours(1);

    /// <summary>The most hours one tick plans: a server-hour is cheap, so <see cref="MaxTickDuration"/> is the bound that usually holds.</summary>
    public const int MaxHoursPerTick = 36;

    /// <summary>The wall-clock budget of one tick: no new hour starts once this much time has passed since the tick began.</summary>
    public static readonly TimeSpan MaxTickDuration = TimeSpan.FromMinutes(5);

    /// <summary>The part of <see cref="MaxTickDuration"/> the prune may spend: no new slice starts once this much time has passed since the tick
    /// began, so a long first prune under the WAL pacer still leaves the builds half the tick, and the hours it has not reached wait for the next
    /// tick.</summary>
    public static readonly TimeSpan MaxPruneDuration = MaxTickDuration / 2;

    /// <summary>The server-side <c>statement_timeout</c> each hour's transaction runs under.</summary>
    public const int BuildStatementTimeoutSeconds = 60;

    private const int CommandTimeoutSeconds = BuildStatementTimeoutSeconds + 30;

    private static readonly string StatementTimeoutSql = $"SET LOCAL statement_timeout = '{BuildStatementTimeoutSeconds}s'";

    /// <summary>
    /// The <c>work_mem</c> an hour's build transaction runs under (#9799). The planner makes the build's group by key and text digest a
    /// hash aggregate only when it expects the hash table to fit in <c>work_mem</c> times <c>hash_mem_multiplier</c>, and otherwise
    /// sorts the hour's rows to disk. The setting is transaction-local, and an aggregate that outgrows it spills in batches.
    /// </summary>
    private const string BuildWorkMem = "256MB";

    private static readonly string BuildWorkMemSql = $"SET LOCAL work_mem = '{BuildWorkMem}'";

    /// <summary>The rows the statement's two passes read for their measures.</summary>
    private const string Honest = "sample_interval_seconds IS DISTINCT FROM 0";

    private static string Sum(string column) => $"CAST(SUM({column}) FILTER (WHERE {Honest}) AS bigint)";

    private static string Min(string column) => $"MIN({column}) FILTER (WHERE {Honest})";

    private static string Max(string column) => $"MAX({column}) FILTER (WHERE {Honest})";

    /// <summary>
    /// The value columns in one order for the table, the build and the readers: name, type, and the aggregate the build computes over the
    /// hour's raw rows of one key. Each is the aggregate the top-queries statement's wide-row pass computes under the same filter.
    /// </summary>
    public static readonly (string Name, string Type, string Aggregate)[] ValueColumns =
    [
        ("raw_rows", "bigint", $"COUNT(*) FILTER (WHERE {Honest})"),
        ("total_executions", "bigint", Sum("delta_execution_count")),
        ("total_cpu_us", "bigint", Sum("delta_worker_time")),
        ("total_elapsed_us", "bigint", Sum("delta_elapsed_time")),
        ("total_reads", "bigint", Sum("delta_logical_reads")),
        ("total_writes", "bigint", Sum("delta_logical_writes")),
        ("total_physical_reads", "bigint", Sum("delta_physical_reads")),
        ("total_rows", "bigint", Sum("delta_rows")),
        ("total_spills", "bigint", Sum("delta_spills")),
        ("min_dop", "bigint", Min("min_dop")),
        ("max_dop", "bigint", Max("max_dop")),
        ("min_worker_time", "bigint", Min("min_worker_time")),
        ("max_worker_time", "bigint", Max("max_worker_time")),
        ("min_elapsed_time", "bigint", Min("min_elapsed_time")),
        ("max_elapsed_time", "bigint", Max("max_elapsed_time")),
        ("query_plan_hash", "text", Max("query_plan_hash")),
        ("sql_handle", "text", Max("sql_handle")),
        ("plan_handle", "text", Max("plan_handle")),
        ("last_execution_time", "timestamp", "MAX(last_execution_time)"),
        ("creation_time", "timestamp", Max("creation_time")),
        ("min_physical_reads", "bigint", Min("min_physical_reads")),
        ("max_physical_reads", "bigint", Max("max_physical_reads")),
        ("min_rows", "bigint", Min("min_rows")),
        ("max_rows", "bigint", Max("max_rows")),
        ("min_grant_kb", "bigint", Min("min_grant_kb")),
        ("max_grant_kb", "bigint", Max("max_grant_kb")),
        ("min_used_grant_kb", "bigint", Min("min_used_grant_kb")),
        ("max_used_grant_kb", "bigint", Max("max_used_grant_kb")),
        ("min_ideal_grant_kb", "bigint", Min("min_ideal_grant_kb")),
        ("max_ideal_grant_kb", "bigint", Max("max_ideal_grant_kb")),
        ("min_spills", "bigint", Min("min_spills")),
        ("max_spills", "bigint", Max("max_spills")),
        ("min_reserved_threads", "bigint", Min("min_reserved_threads")),
        ("max_reserved_threads", "bigint", Max("max_reserved_threads")),
        ("min_used_threads", "bigint", Min("min_used_threads")),
        ("max_used_threads", "bigint", Max("max_used_threads")),
        ("total_clr_time", "bigint", Max("total_clr_time")),
        ("plan_generation_num", "bigint", Max("plan_generation_num")),
        ("worker_time_per_second", "double precision", "MAX(CAST(delta_worker_time AS double precision) / NULLIF(sample_interval_seconds, 0) / 1000.0)"),
        ("digests", "bytea[]", $"array_agg(DISTINCT query_text_digest) FILTER (WHERE {Honest} AND query_text_digest IS NOT NULL)"),
        ("latest_text_key", "bytea", ByteaMaxSql.LatestTextKey("")),
    ];

    private static string Lines(IEnumerable<string> parts) => string.Join(",\n    ", parts);

    /// <summary>V287: the two tables, created empty. The service's tick fills them; no data moves in the migration.</summary>
    public static readonly string CreateSql = $@"
/* #9164: the hourly rollup of collect.query_stats the top-queries read ranks whole hours from. One row per (server, UTC hour, database,
   query hash, host object); NULL key columns are stored as they are. */
CREATE TABLE IF NOT EXISTS collect.query_stats_host_hourly
(
    server_id integer NOT NULL,
    bucket timestamp NOT NULL,
    database_name text,
    query_hash text,
    host_object_name text,
    {Lines(ValueColumns.Select(c => $"{c.Name} {c.Type}"))}
);

/* NULLS NOT DISTINCT: ad-hoc rows carry no host object and some carry no hash or database, and two NULLs are one group. Leads with
   (server_id, bucket), so it also serves a range of hours and the delete of one hour. */
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_stats_host_hourly
ON collect.query_stats_host_hourly (server_id, bucket, database_name, query_hash, host_object_name)
NULLS NOT DISTINCT;

/* The wide row's pass reads the winners' hours by hash. */
CREATE INDEX IF NOT EXISTS idx_query_stats_host_hourly_hash
ON collect.query_stats_host_hourly (server_id, query_hash, bucket);

/* Which (server, hour) the rollup holds. raw_rows: the interval-honest raw rows the build counted. ledger_rows: what
   collect.query_stats_hour_ledger held for the hour in the same snapshot. The rollup is whole for the hour when raw_rows equals the
   ledger now; the tick builds the hour again when the ledger is no longer ledger_rows. */
CREATE TABLE IF NOT EXISTS collect.query_stats_host_hourly_built
(
    server_id integer NOT NULL,
    bucket timestamp NOT NULL,
    built_at timestamp NOT NULL,
    raw_rows bigint NOT NULL,
    ledger_rows bigint NOT NULL,
    CONSTRAINT pk_query_stats_host_hourly_built PRIMARY KEY (server_id, bucket)
);";

    /// <summary>Clears one hour of the rollup for a set of servers. $1 server ids, $2 hour.</summary>
    public const string DeleteHourSql = @"
DELETE FROM collect.query_stats_host_hourly
WHERE server_id = ANY($1::integer[])
  AND bucket = $2::timestamp;";

    /// <summary>
    /// Folds a value column of the per-text partial rows (<c>p</c>) into the key's row. <c>bytea</c> maximum uses
    /// <see cref="ByteaMaxSql"/>'s array form (#9802): PostgreSQL 16 and 17 have no <c>max(bytea)</c>. Any other aggregate shape
    /// stops the type from loading, so a new column cannot be built wrong in silence.
    /// </summary>
    private static string Fold((string Name, string Type, string Aggregate) column) => FoldOver(column, "p.");

    /// <summary>
    /// <see cref="Fold"/>'s rule over partial rows under the alias <paramref name="alias"/> (with its dot): how rows of the rollup's shape
    /// add up to one row per key. #10434: the Viewer's host hourly grid folds its pass 2 units (rollup rows and raw rows of the same shape) with it.
    /// </summary>
    public static string FoldOver((string Name, string Type, string Aggregate) column, string alias) => column switch
    {
        { Name: "digests" } => $"array_agg({alias}query_text_digest ORDER BY {alias}query_text_digest) FILTER (WHERE {alias}raw_rows > 0 AND {alias}query_text_digest IS NOT NULL)",
        _ when column.Aggregate.StartsWith("COUNT(", StringComparison.Ordinal) || column.Aggregate.StartsWith("CAST(SUM(", StringComparison.Ordinal) => $"CAST(SUM({alias}{column.Name}) AS bigint)",
        _ when column.Aggregate.StartsWith("MIN(", StringComparison.Ordinal) => $"MIN({alias}{column.Name})",
        _ when column.Aggregate.StartsWith("MAX(", StringComparison.Ordinal) => $"MAX({alias}{column.Name})",
        _ when column.Aggregate.StartsWith(ByteaMaxSql.Before, StringComparison.Ordinal) => ByteaMaxSql.Of($"{alias}{column.Name}"),
        _ => throw new InvalidOperationException($"The host hourly build has no fold for the aggregate of {column.Name}."),
    };

    /// <summary>
    /// A value column's aggregate over every raw row, the interval-honest filter taken off: what the Viewer's raw grid computes, which
    /// sums and bounds the zero-interval rows too (#10434). The observations carry no filter and come back unchanged. <c>raw_rows</c>
    /// and <c>digests</c> describe the build, not the grid, and have none.
    /// </summary>
    public static string EveryRowAggregate((string Name, string Type, string Aggregate) column)
    {
        if (column.Name is "raw_rows" or "digests")
        {
            throw new InvalidOperationException($"The host hourly column {column.Name} has no every-row aggregate.");
        }

        var aggregate = column.Aggregate.Replace($" FILTER (WHERE {Honest})", "", StringComparison.Ordinal);
        if (aggregate.Contains(Honest, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"The host hourly column {column.Name} still filters on the interval after its filter was taken off.");
        }

        return aggregate;
    }

    /// <summary>
    /// Fills one hour of the rollup for a set of servers from raw. $1 server ids, $2 hour (by <c>collection_time</c>).
    /// <para><c>OFFSET 0</c> keeps the raw scan planned for cost, not sort order, so it can be a bitmap heap scan. The middle level
    /// groups by key and <c>query_text_digest</c> so it can hash, and the outer level folds those (<see cref="Fold"/>). One level
    /// cannot: <c>array_agg(DISTINCT)</c> rules out a hash aggregate.</para>
    /// </summary>
    public static readonly string BuildHourSql = $@"
INSERT INTO collect.query_stats_host_hourly (server_id, bucket, database_name, query_hash, host_object_name, {string.Join(", ", ValueColumns.Select(c => c.Name))})
SELECT
    p.server_id, $2::timestamp, p.database_name, p.query_hash, p.host_object_name,
    {Lines(ValueColumns.Select(Fold))}
FROM
(
    SELECT
        server_id, database_name, query_hash, host_object_name, query_text_digest,
        {string.Join(",\n        ", ValueColumns.Where(c => c.Name != "digests").Select(c => $"{c.Aggregate} AS {c.Name}"))}
    FROM
    (
        SELECT *
        FROM collect.query_stats
        WHERE server_id = ANY($1::integer[])
          AND collection_time >= $2::timestamp
          AND collection_time < $2::timestamp + interval '1 hour'
        OFFSET 0
    ) AS r
    GROUP BY server_id, database_name, query_hash, host_object_name, query_text_digest
) AS p
GROUP BY p.server_id, p.database_name, p.query_hash, p.host_object_name;";

    /// <summary>
    /// Records the build of one hour for a set of servers, in the build's own snapshot: the raw rows it counted and what the ledger held. A
    /// server with no raw rows in the hour gets a row of zero, which is a built hour with nothing in it. $1 server ids, $2 hour, $3 built_at.
    /// </summary>
    public const string RecordBuiltSql = @"
INSERT INTO collect.query_stats_host_hourly_built AS b (server_id, bucket, built_at, raw_rows, ledger_rows)
SELECT
    s.server_id, $2::timestamp, $3::timestamp,
    COALESCE((SELECT SUM(h.raw_rows) FROM collect.query_stats_host_hourly AS h WHERE h.server_id = s.server_id AND h.bucket = $2::timestamp), 0),
    COALESCE((SELECT SUM(l.n) FROM collect.query_stats_hour_ledger AS l WHERE l.server_id = s.server_id AND l.bucket = $2::timestamp), 0)
FROM unnest($1::integer[]) AS s(server_id)
ON CONFLICT (server_id, bucket) DO UPDATE
SET built_at = EXCLUDED.built_at,
    raw_rows = EXCLUDED.raw_rows,
    ledger_rows = EXCLUDED.ledger_rows;";

    /// <summary>
    /// The hours due now, newest first, each with its servers. $1 now, $2 raw retention in days, $3 <see cref="Grace"/>,
    /// $4 <see cref="SettleAfter"/>, $5 the hour cap. A (server, hour) is due when it has no built row, the ledger differs from its
    /// last build, or it was built before <see cref="SettleAfter"/> with a raw count unlike the ledger's (#9457).
    /// </summary>
    public const string PlanSql = @"
WITH span AS
(
    SELECT
        GREATEST(date_trunc('hour', $1::timestamp - make_interval(days => $2)) + interval '1 hour',
                 (SELECT t.counted_since FROM collect.query_stats_hour_ledger_state AS t WHERE t.id = 1)) AS first_hour,
        date_trunc('hour', $1::timestamp - $3::interval - interval '1 hour') AS last_hour
)
SELECT d.bucket, array_agg(s.server_id ORDER BY s.server_id)
FROM collect.servers AS s
CROSS JOIN span
CROSS JOIN LATERAL generate_series(span.first_hour, span.last_hour, interval '1 hour') AS d(bucket)
LEFT JOIN collect.query_stats_host_hourly_built AS b
  ON b.server_id = s.server_id AND b.bucket = d.bucket
WHERE s.is_enabled
  AND (b.server_id IS NULL
       OR (b.built_at < d.bucket + interval '1 hour' + $4::interval AND b.raw_rows <> b.ledger_rows)
       OR b.ledger_rows <> COALESCE((SELECT SUM(l.n) FROM collect.query_stats_hour_ledger AS l WHERE l.server_id = s.server_id AND l.bucket = d.bucket), 0))
GROUP BY d.bucket
ORDER BY d.bucket DESC
LIMIT $5;";

    /// <summary>
    /// The next slice of hours to prune, or no row. $1 now, $2 horizon days, $3 hours per slice. <c>servers</c> is named in the
    /// delete because the rollup's index leads with <c>server_id</c>. The ledger's oldest hour is the rollup's (same transaction).
    /// </summary>
    public const string NextPruneSliceSql = @"
SELECT o.lo,
       LEAST(c.at, o.lo + make_interval(hours => $3)) AS hi,
       (SELECT array_agg(DISTINCT b.server_id) FROM collect.query_stats_host_hourly_built AS b) AS servers
FROM (SELECT date_trunc('hour', $1::timestamp - make_interval(days => $2)) + interval '1 hour' AS at) AS c
CROSS JOIN (SELECT min(b.bucket) AS lo FROM collect.query_stats_host_hourly_built AS b) AS o
WHERE o.lo < c.at;";

    /// <summary>Removes one slice of the rollup's hours. $1 server ids, $2 first hour, $3 the hour the slice stops before.</summary>
    public const string PruneSql = @"
DELETE FROM collect.query_stats_host_hourly
WHERE server_id = ANY($1::integer[])
  AND bucket >= $2::timestamp
  AND bucket < $3::timestamp;";

    /// <summary>Removes the built rows of the same slice. $1 first hour, $2 the hour the slice stops before.</summary>
    public const string PruneBuiltSql = @"
DELETE FROM collect.query_stats_host_hourly_built
WHERE bucket >= $1::timestamp
  AND bucket < $2::timestamp;";

    /// <summary>
    /// The whole hours of <c>[$2, $3)</c> that the rollup does not hold for server $1: before the ledger's <c>counted_since</c>, with no
    /// build, or built from a different number of raw rows than the ledger holds now (a late row). $2 and $3 are whole hours.
    /// </summary>
    public const string IncompleteHoursSql = @"
SELECT h.bucket, b.server_id IS NOT NULL AS built
FROM generate_series($2::timestamp, $3::timestamp - interval '1 hour', interval '1 hour') AS h(bucket)
LEFT JOIN collect.query_stats_host_hourly_built AS b
  ON b.server_id = $1 AND b.bucket = h.bucket
WHERE NOT (
    h.bucket >= COALESCE((SELECT t.counted_since FROM collect.query_stats_hour_ledger_state AS t WHERE t.id = 1), 'infinity'::timestamp)
    AND b.server_id IS NOT NULL
    AND b.raw_rows = COALESCE((SELECT SUM(l.n) FROM collect.query_stats_hour_ledger AS l WHERE l.server_id = $1 AND l.bucket = h.bucket), 0))
ORDER BY h.bucket;";

    /// <summary>The fewest whole hours worth reading from the rollup. A shorter mid saves little.</summary>
    public static readonly TimeSpan MinMid = TimeSpan.FromHours(2);

    /// <summary>
    /// The whole hours <c>[MidStart, MidEnd)</c> of a raw window <c>(startUtc, endUtc]</c> the rollup may serve, or null. An hour is
    /// whole only when <c>h &gt; start</c> and <c>h + 1h &lt;= end</c>. The mid ends before the hour the tick may not have built yet
    /// (<paramref name="nowUtc"/> less <see cref="Grace"/>, then <see cref="UsableMidEndAsync"/>). Under <see cref="MinMid"/> is null.
    /// </summary>
    public static (DateTime MidStart, DateTime MidEnd)? PlanMid(DateTime startUtc, DateTime endUtc, DateTime nowUtc)
    {
        var midStart = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(1);
        var closed = nowUtc - Grace;
        var limit = endUtc < closed ? endUtc : closed;
        var midEnd = new DateTime(limit.Year, limit.Month, limit.Day, limit.Hour, 0, 0, DateTimeKind.Unspecified);
        return midEnd - midStart < MinMid ? null : (midStart, midEnd);
    }

    /// <summary>True when the store has the rollup, its build ledger and the hour ledger the coverage check reads (a store below V287 has no rollup).</summary>
    public const string TablesExistSql =
        "SELECT to_regclass('collect.query_stats_host_hourly') IS NOT NULL AND to_regclass('collect.query_stats_host_hourly_built') IS NOT NULL " +
        "AND to_regclass('collect.query_stats_hour_ledger') IS NOT NULL AND to_regclass('collect.query_stats_hour_ledger_state') IS NOT NULL";

    /// <summary>
    /// Where the rollup's mid ends for a read: null when the store has no rollup, when an hour of <c>[midStart, midEnd)</c> is not whole
    /// anywhere but at the end, or when the end that is left is under <see cref="MinMid"/> (<see cref="BuiltThroughAsync"/>). Run it on
    /// the read's own repeatable-read transaction and run the read's statement on the same one, so a build or late row between the two
    /// cannot change the answer.
    /// </summary>
    public static async Task<DateTime?> UsableMidEndAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime midStart, DateTime midEnd, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        if (!await TablesExistAsync(connection, transaction, commandTimeoutSeconds, cancellationToken))
        {
            return null;
        }

        var through = await BuiltThroughAsync(connection, transaction, serverId, midStart, midEnd, commandTimeoutSeconds, cancellationToken);
        return through is DateTime end && end - midStart >= MinMid ? end : null;
    }

    private static async Task<bool> TablesExistAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var probe = new NpgsqlCommand(TablesExistSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        return (bool)(await probe.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// #11356: <see cref="UsableMidEndAsync"/> that also moves the start past unbuilt leading hours, since the rollup's horizon can
    /// be shorter than a long window. The raw edge reads <c>collection_time &lt; start</c>. Any later gap or stale hour, or a span
    /// under <see cref="MinMid"/>, returns null. Top Queries readers and the viewer trim the end only.
    /// </summary>
    public static async Task<(DateTime MidStart, DateTime MidEnd)?> UsableMidAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime midStart, DateTime midEnd, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        (await ChooseMidAsync(connection, transaction, serverId, midStart, midEnd, commandTimeoutSeconds, cancellationToken)).Mid;

    /// <summary>Why <see cref="ChooseMidAsync"/> answered no span: the rollup's tables are missing, an hour inside the span is not whole, or the whole hours left are under <see cref="MinMid"/>.</summary>
    public enum NoMidReason
    {
        /// <summary>A span was answered.</summary>
        None = 0,

        /// <summary>The store has no rollup, or no ledger the coverage check reads (a store below V287).</summary>
        RollupMissing,

        /// <summary>An hour that is not at either end of the span is not whole: a hole, a stale build or an hour before the ledger's start.</summary>
        HoleInSpan,

        /// <summary>Trimming the unbuilt hours at either end left fewer whole hours than <see cref="MinMid"/>.</summary>
        TrimmedBelowMinimum
    }

    /// <summary>The span <see cref="ChooseMidAsync"/> answered, or no span and the reason.</summary>
    public readonly record struct MidChoice((DateTime MidStart, DateTime MidEnd)? Mid, NoMidReason Reason);

    /// <summary>
    /// #11356: <see cref="UsableMidAsync"/> with the reason it answered no span, so a read that fell back to raw can say why. The span and
    /// the reason come out of the same statements and the same rules, in the same order. Same transaction rule as <see cref="UsableMidAsync"/>.
    /// </summary>
    public static async Task<MidChoice> ChooseMidAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime midStart, DateTime midEnd, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        if (!await TablesExistAsync(connection, transaction, commandTimeoutSeconds, cancellationToken))
        {
            return new MidChoice(null, NoMidReason.RollupMissing);
        }

        var incomplete = await ReadIncompleteHoursAsync(connection, transaction, serverId, midStart, midEnd, commandTimeoutSeconds, cancellationToken);
        var start = midStart;
        var first = 0;
        while (first < incomplete.Count && incomplete[first].Bucket == start)
        {
            start = start.AddHours(1);
            first++;
        }

        var end = midEnd;
        var last = incomplete.Count - 1;
        while (last >= first && incomplete[last].Bucket == end.AddHours(-1) && !incomplete[last].Built)
        {
            end = incomplete[last].Bucket;
            last--;
        }

        if (last >= first)
        {
            return new MidChoice(null, NoMidReason.HoleInSpan);
        }

        return end - start >= MinMid ? new MidChoice((start, end), NoMidReason.None) : new MidChoice(null, NoMidReason.TrimmedBelowMinimum);
    }

    /// <summary>One planned hour and the servers due in it.</summary>
    public readonly record struct Build(DateTime Bucket, int[] ServerIds);

    /// <summary>What one tick did. <paramref name="PruneFailure"/> is null when the prune ran clean, and otherwise one line naming the slice's hours and
    /// the error (#9711), so the step records as failed while the builds still ran.</summary>
    public readonly record struct TickResult(int HoursBuilt, int ServerHoursBuilt, int Failed, int Deferred, long RowsRemoved, string? PruneFailure = null);

    /// <summary>The one-line prune failure a tick carries: the slice's hours and the first line of the error, cut short.</summary>
    internal static string PruneFailureText(PruneSlice slice, Exception ex)
    {
        var message = ex.Message.Split('\n', 2)[0].Trim();
        if (message.Length > 120)
        {
            message = message[..120];
        }

        return $"prune of hours {slice.From:yyyy-MM-dd HH}:00 to {slice.To:yyyy-MM-dd HH}:00 failed: {message}";
    }

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>
    /// The whole hours of <c>[from, to)</c> (on the hour, naive UTC) that the rollup does not hold whole for <paramref name="serverId"/>,
    /// oldest first. Run it on the read's own connection and transaction, on a store at <see cref="Version"/> or above. Unlisted hours
    /// come from the rollup and listed hours from raw.
    /// </summary>
    public static async Task<IReadOnlyList<DateTime>> IncompleteHoursAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        (await ReadIncompleteHoursAsync(connection, transaction, serverId, from, to, commandTimeoutSeconds, cancellationToken)).Select(h => h.Bucket).ToList();

    /// <summary>
    /// #9164: for a window ending now, where the rollup's whole hours of <c>[from, to)</c> stop. Unbuilt hours at the END are
    /// expected (built on the first hourly run after <see cref="Grace"/>) and read from raw. Returns null when any other hour is
    /// not whole.
    /// </summary>
    public static async Task<DateTime?> BuiltThroughAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var incomplete = await ReadIncompleteHoursAsync(connection, transaction, serverId, from, to, commandTimeoutSeconds, cancellationToken);
        var through = to;
        for (var i = incomplete.Count - 1; i >= 0 && incomplete[i].Bucket == through.AddHours(-1) && !incomplete[i].Built; i--)
        {
            through = incomplete[i].Bucket;
            incomplete.RemoveAt(i);
        }

        return incomplete.Count == 0 ? through : null;
    }

    private static async Task<List<(DateTime Bucket, bool Built)>> ReadIncompleteHoursAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var hours = new List<(DateTime Bucket, bool Built)>();
        await using var command = new NpgsqlCommand(IncompleteHoursSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(from) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(to) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            hours.Add((reader.GetDateTime(0), reader.GetBoolean(1)));
        }

        return hours;
    }

    /// <summary>Whether the rollup holds every whole hour of <c>[from, to)</c> for <paramref name="serverId"/>; see <see cref="IncompleteHoursAsync"/>.</summary>
    public static async Task<bool> IsCompleteAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime from, DateTime to, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        (await IncompleteHoursAsync(connection, transaction, serverId, from, to, commandTimeoutSeconds, cancellationToken)).Count == 0;

    /// <summary>The hours due at <paramref name="nowUtc"/>, newest first, at most <see cref="MaxHoursPerTick"/>.</summary>
    public static async Task<IReadOnlyList<Build>> PlanBuildsAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var builds = new List<Build>();
        await using var command = new NpgsqlCommand(PlanSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = retentionDays });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = Grace });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = SettleAfter });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxHoursPerTick });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            builds.Add(new Build(reader.GetDateTime(0), reader.GetFieldValue<int[]>(1)));
        }

        return builds;
    }

    /// <summary>The hours one prune transaction removes from both tables: one, so each transaction deletes a small slice of the table well inside the
    /// <see cref="BuildStatementTimeoutSeconds"/> bound on a large store draining its first backlog (#9711). A first prune over the weeks between the
    /// collector's retention and raw's takes hundreds of them, spread over as many ticks as <see cref="MaxPruneDuration"/> needs.</summary>
    public const int PruneSliceHours = 1;

    /// <summary>One slice of hours to prune: <c>[From, To)</c> for the servers the ledger holds.</summary>
    public readonly record struct PruneSlice(DateTime From, DateTime To, int[] ServerIds);

    /// <summary>
    /// The days the rollup is kept for. Where raw is a hypertable (<paramref name="rawIsTiered"/>) only the gated purge drops it,
    /// at <see cref="TimescaleSupport.RawRetentionSpan"/> whatever the custom retention. Otherwise it is
    /// <paramref name="retentionDays"/>. <see cref="QueryStoreClutterHourly.RawHeldDaysAsync"/> mirrors this for
    /// <c>query_store_stats</c>.
    /// </summary>
    public static int HorizonDays(bool rawIsTiered, int retentionDays) =>
        rawIsTiered ? (int)TimescaleSupport.RawRetentionSpan.TotalDays : retentionDays;

    /// <summary>
    /// <see cref="HorizonDays(bool, int)"/> for this store: whether raw <c>query_stats</c> is a raw hypertable is read from the extension's
    /// catalog, as the retention sweep decides which raw relations it leaves to the gated raw purge
    /// (<see cref="TimescaleSupport.ReadRawHypertablesAsync"/>).
    /// </summary>
    public static async Task<int> HorizonDaysAsync(NpgsqlConnection connection, int retentionDays, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var hypertables = await TimescaleSupport.ReadRawHypertablesAsync(connection, CommandTimeoutSeconds, cancellationToken);
        return HorizonDays(hypertables.Contains("query_stats", StringComparer.Ordinal), retentionDays);
    }

    /// <summary>The next slice of hours before the first whole hour inside <paramref name="retentionDays"/>, or null when no hour is older than that.</summary>
    public static async Task<PruneSlice?> NextPruneSliceAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, int sliceHours, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var command = new NpgsqlCommand(NextPruneSliceSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = retentionDays });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = sliceHours });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? new PruneSlice(reader.GetDateTime(0), reader.GetDateTime(1), reader.GetFieldValue<int[]>(2))
            : null;
    }

    /// <summary>
    /// Removes hours before the first whole hour inside <paramref name="retentionDays"/> from both tables, oldest first, one
    /// transaction per <paramref name="sliceHours"/> hours, returning the rollup rows removed. No slice starts after
    /// <see cref="MaxPruneDuration"/>. <paramref name="pacerFactory"/> paces each slice's WAL (null runs unpaced). A failed slice
    /// rolls back, goes to <paramref name="onSliceFailed"/> and ends the prune (#9711); with no handler it throws.
    /// </summary>
    public static async Task<long> PruneAsync(
        NpgsqlConnection connection, DateTime nowUtc, int retentionDays, int sliceHours, Func<TimeSpan> elapsed,
        Func<CancellationToken, Task<IBatchWalPacer?>>? pacerFactory, CancellationToken cancellationToken,
        Action<PruneSlice, Exception>? onSliceFailed = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(elapsed);
        ArgumentOutOfRangeException.ThrowIfLessThan(sliceHours, 1);

        long removed = 0;
        IBatchWalPacer? pacer = null;
        var pacerBuilt = false;
        while (elapsed() < MaxPruneDuration && await NextPruneSliceAsync(connection, nowUtc, retentionDays, sliceHours, cancellationToken) is { } slice)
        {
            if (!pacerBuilt && pacerFactory is not null)
            {
                pacer = await pacerFactory(cancellationToken);
                pacerBuilt = true;
            }

            var walBefore = pacer is null ? null : await pacer.ReadWalPositionAsync(connection, cancellationToken);
            try
            {
                removed += await PruneSliceAsync(connection, slice, cancellationToken);
            }
            catch (Exception ex) when (onSliceFailed is not null && ex is not OperationCanceledException)
            {
                onSliceFailed(slice, ex);
                break;
            }

            if (pacer is not null)
            {
                await pacer.AfterBatchAsync(connection, walBefore, cancellationToken);
            }
        }

        return removed;
    }

    private static async Task<long> PruneSliceAsync(NpgsqlConnection connection, PruneSlice slice, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        long removed;
        await using (var rollup = new NpgsqlCommand(PruneSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            rollup.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = slice.ServerIds });
            rollup.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.From) });
            rollup.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.To) });
            removed = await rollup.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var built = new NpgsqlCommand(PruneBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.From) });
            built.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(slice.To) });
            await built.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return removed;
    }

    /// <summary>
    /// Builds one hour for the servers due in it, in one repeatable-read transaction so the raw rows the build reads and the ledger it
    /// records are one snapshot: the hour is cleared, filled again and recorded together, and a reader sees the old hour or the new one.
    /// </summary>
    public static async Task BuildHourAsync(
        NpgsqlConnection connection, int[] serverIds, DateTime bucket, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(serverIds);

        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var workMem = new NpgsqlCommand(BuildWorkMemSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await workMem.ExecuteNonQueryAsync(cancellationToken);
        }

        await RunHourStatementAsync(connection, transaction, DeleteHourSql, serverIds, bucket, null, cancellationToken);
        await RunHourStatementAsync(connection, transaction, BuildHourSql, serverIds, bucket, null, cancellationToken);
        await RunHourStatementAsync(connection, transaction, RecordBuiltSql, serverIds, bucket, nowUtc, cancellationToken);

        await transaction.CommitAsync(cancellationToken);
    }

    private static async Task RunHourStatementAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, int[] serverIds, DateTime bucket, DateTime? builtAt, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = serverIds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(bucket) });
        if (builtAt is { } stamp)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(stamp) });
        }

        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// One tick: resolve the horizon (<see cref="HorizonDaysAsync"/>), prune in slices (<see cref="PruneAsync"/>), plan against the
    /// same horizon, then build each planned hour in its own transaction, newest first. A failed hour is planned again next tick,
    /// and a failed prune does not stop the builds. Slices stop at <see cref="MaxPruneDuration"/>, hours at
    /// <see cref="MaxTickDuration"/> (the rest reported deferred). <paramref name="pacerFactory"/> paces pruning and
    /// <paramref name="buildPacerFactory"/> paces builds (null is unpaced).
    /// </summary>
    public static Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, CancellationToken cancellationToken,
        Func<CancellationToken, Task<IBatchWalPacer?>>? pacerFactory = null,
        Func<CancellationToken, Task<IBatchWalPacer?>>? buildPacerFactory = null)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, nowUtc, retentionDays, logger, () => clock.Elapsed, cancellationToken, pacerFactory, buildPacerFactory);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, DateTime, int, ILogger, CancellationToken, Func{CancellationToken, Task{IBatchWalPacer?}}?, Func{CancellationToken, Task{IBatchWalPacer?}}?)"/> with the
    /// elapsed time since the tick began supplied by <paramref name="elapsed"/>, read before each slice and each hour starts.</summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, int retentionDays, ILogger logger, Func<TimeSpan> elapsed, CancellationToken cancellationToken,
        Func<CancellationToken, Task<IBatchWalPacer?>>? pacerFactory = null,
        Func<CancellationToken, Task<IBatchWalPacer?>>? buildPacerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);

        int hoursBuilt = 0, serverHours = 0, failed = 0, started = 0;
        DateTime? oldestHour = null, newestHour = null;
        string? pruneFailure = null;

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.QueryStatsHostHourly, cancellationToken);
        var horizonDays = await HorizonDaysAsync(connection, retentionDays, cancellationToken);
        var removed = await PruneAsync(connection, nowUtc, horizonDays, PruneSliceHours, elapsed, pacerFactory, cancellationToken,
            (slice, ex) =>
            {
                pruneFailure = PruneFailureText(slice, ex);
                logger.LogWarning(ex, "Query stats host hourly rollup: pruning hours {From:yyyy-MM-dd HH}:00 to {To:yyyy-MM-dd HH}:00 failed, the prune stops for this tick and the builds go on: {Message}",
                    slice.From, slice.To, ex.Message);
            });
        var plan = await PlanBuildsAsync(connection, nowUtc, horizonDays, cancellationToken);
        var buildPacer = plan.Count > 0 && buildPacerFactory is not null ? await buildPacerFactory(cancellationToken) : null;

        foreach (var item in plan)
        {
            if (elapsed() >= MaxTickDuration)
            {
                break;
            }

            started++;
            var walBefore = buildPacer is null ? null : await buildPacer.ReadWalPositionAsync(connection, cancellationToken);
            try
            {
                await BuildHourAsync(connection, item.ServerIds, item.Bucket, nowUtc, cancellationToken);
                hoursBuilt++;
                if (oldestHour is null || item.Bucket < oldestHour)
                {
                    oldestHour = item.Bucket;
                }
                if (newestHour is null || item.Bucket > newestHour)
                {
                    newestHour = item.Bucket;
                }
                serverHours += item.ServerIds.Length;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger.LogWarning(ex, "Query stats host hourly rollup: building hour {Hour:yyyy-MM-dd HH}:00 for {Servers} server(s) failed and is retried next tick: {Message}",
                    item.Bucket, item.ServerIds.Length, ex.Message);
            }

            if (buildPacer is not null)
            {
                await buildPacer.AfterBatchAsync(connection, walBefore, cancellationToken);
            }
        }

        var deferred = plan.Count - started;
        if (hoursBuilt > 0)
        {
            logger.LogInformation("Query stats host hourly rollup: built {Hours} hour(s) ({OldestHour:yyyy-MM-dd HH}:00 to {NewestHour:yyyy-MM-dd HH}:00) for {ServerHours} server-hour(s), failed {Failed}, deferred {Deferred}, removed {Removed} row(s), {ElapsedMs} ms",
                hoursBuilt, oldestHour, newestHour, serverHours, failed, deferred, removed, (long)elapsed().TotalMilliseconds);
        }
        else
        {
            logger.LogInformation("Query stats host hourly rollup: built {Hours} hour(s) for {ServerHours} server-hour(s), failed {Failed}, deferred {Deferred}, removed {Removed} row(s), {ElapsedMs} ms",
                hoursBuilt, serverHours, failed, deferred, removed, (long)elapsed().TotalMilliseconds);
        }
        return new TickResult(hoursBuilt, serverHours, failed, deferred, removed, pruneFailure);
    }
}
