/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V365 (#11493): <c>collect.query_store_comparison_daily</c>, the whole-UTC-day sum of <c>collect.query_store_comparison_hourly</c> that the
/// Viewer's statement comparison reads for the whole days inside a window (a past-week window is about 7 times fewer rows than its hours), its
/// <c>(day, server_id)</c> index, the ledger <c>collect.query_store_comparison_daily_built</c> and the failure record
/// <c>collect.query_store_comparison_daily_failures</c>. The rung creates three empty tables and one index, so nothing is scanned. This class
/// builds the days, removes them, and the Viewer asks the ledger which days it may read.
///
/// <para><b>The validity rule</b> is <see cref="QueryStoreHashDaily"/>'s with <c>cmp_built_seq</c> in place of <c>hash_built_seq</c>. A (server, day)
/// row set may be read only when, in the reader's own snapshot: (1) all 24 hours of the day are in <c>query_store_compose_stamp_hours</c>;
/// (2) every pair of that server in the day has <c>cmp_built_seq = late_seq</c> (a NULL one never does); (3) the server's pairs of the day still
/// have the count and the sum of <c>cmp_built_seq</c> the day was built from (no ledger row reads as 0 and 0). A pair's <c>cmp_built_seq</c> only
/// grows and the comparison rows of (server, hour) change only when that pair is rebuilt, which follows a late write and writes a larger
/// <c>cmp_built_seq</c>, so equal count and sum over valid pairs mean no hourly row the day summed was rewritten. The ledger also keeps the day's
/// <c>fe_min</c> and <c>fe_max</c>, the oldest and newest <c>cmp_fe_min</c> and <c>cmp_fe_max</c> of the pairs, which the reader tests against the
/// window's first-execution bounds as it tests an hour's own. They are unchanged while the fingerprint is, as the pairs' are written with
/// <c>cmp_built_seq</c>.</para>
///
/// <para>The day build reads the ledger fingerprint and the hourly rows in ONE statement (one snapshot). It runs in the compose tick after the
/// hash days, under its own lock key, cap per tick and failure back-off, and the cleanup removes the days wholly below the wide table's floor.
/// <b>No Lite twin:</b> Lite has no such rollup.</para>
/// </summary>
public static class QueryStoreComparisonDaily
{
    /// <summary>The store schema version that has <see cref="Table"/>.</summary>
    public const int Version = 365;

    public const string Table = "collect.query_store_comparison_daily";
    public const string BuiltTable = "collect.query_store_comparison_daily_built";
    public const string FailuresTable = "collect.query_store_comparison_daily_failures";

    /// <summary>The <c>(day, server_id)</c> index. The probe's sentinel.</summary>
    public const string IndexName = "ix_query_store_comparison_daily_day_server";

    /// <summary>The rung's script: three empty tables and one index on an empty table.</summary>
    public const string MigrationSql = """
/* V365 (#11493): one row per (UTC day, server, database, query hash, query id): the sum of the day's 24 comparison_hourly rows. Naive UTC. Built by
   QueryStoreComparisonDaily in one transaction with its ledger rows. */
CREATE TABLE IF NOT EXISTS collect.query_store_comparison_daily
(
    day timestamp NOT NULL,
    server_id integer NOT NULL,
    database_name text,
    query_hash text,
    query_id bigint,
    exec_count bigint NOT NULL,
    duration_weight double precision,
    cpu_weight double precision,
    reads_weight double precision,
    inline_text text
);

CREATE INDEX IF NOT EXISTS ix_query_store_comparison_daily_day_server
ON collect.query_store_comparison_daily (day, server_id);

/* The ledger: per (day, server), the fingerprint of the server's pairs of the day at the build (how many pairs and the sum of their cmp_built_seq)
   and the range of first_execution_time the day's rows came from. A server with no pair in the day has no row, which reads as (0, 0). */
CREATE TABLE IF NOT EXISTS collect.query_store_comparison_daily_built
(
    day timestamp NOT NULL,
    server_id integer NOT NULL,
    pair_count integer NOT NULL,
    seq_sum bigint NOT NULL,
    fe_min timestamp,
    fe_max timestamp,
    built_at timestamp NOT NULL,
    CONSTRAINT pk_query_store_comparison_daily_built PRIMARY KEY (day, server_id)
);

/* The day build's failure record, the shape of collect.query_store_hash_daily_failures. */
CREATE TABLE IF NOT EXISTS collect.query_store_comparison_daily_failures
(
    day timestamp NOT NULL,
    failures integer NOT NULL,
    last_sqlstate text,
    last_reason text NOT NULL,
    last_timeout_seconds integer NOT NULL,
    first_failed_at timestamp NOT NULL,
    last_failed_at timestamp NOT NULL,
    retry_at timestamp NOT NULL,
    CONSTRAINT pk_query_store_comparison_daily_failures PRIMARY KEY (day)
);
""";

    /// <summary>The days one tick builds at most, newest first, after the tick's hash days. A day sums the server's 24 hours of comparison rows, so a store that has just upgraded fills a week in a few ticks.</summary>
    public const int MaxBuildsPerTick = 4;

    /// <summary>The hours a UTC day has, all of which must be in the hours table before the day is built or read.</summary>
    public const int HoursPerDay = 24;

    /// <summary>The advisory lock of a day build: key one is the issue and the rung, key two the number of days since 1970-01-01.</summary>
    public const string DayLockSql = "SELECT pg_advisory_xact_lock(11493365, $1::integer);";

    /// <summary>The hours of the day in the hours table: $1 the day start.</summary>
    public const string HoursInDaySql = @"
SELECT count(*)
FROM collect.query_store_compose_stamp_hours AS h
WHERE h.hour >= $1 AND h.hour < $1 + interval '1 day';";

    /// <summary>
    /// Builds one day for the servers whose ledger fingerprint changed: $1 the day start, $2 built_at. ONE statement, as
    /// <see cref="QueryStoreHashDaily.BuildDaySql"/>, with <c>cmp_built_seq</c>: <c>fp</c> keeps only a server whose pairs ALL have
    /// <c>cmp_built_seq = late_seq</c>, with the pair count, the sum of <c>cmp_built_seq</c> and the range of the pairs' first executions. A server
    /// that is <c>chg</c> or <c>gone</c> loses its day rows, <c>gone</c> also its ledger row, and a <c>chg</c> server's rows are inserted (the
    /// day's hourly rows grouped by server, database, hash and id, in server order so a server's day is contiguous) and its ledger row upserted.
    /// Returns the day rows written, the ledger rows written, the day rows removed, the ledger rows removed and the servers left alone.
    /// </summary>
    public const string BuildDaySql = @"
WITH fp AS
(
    SELECT b.server_id, count(*)::integer AS pair_count, sum(b.cmp_built_seq)::bigint AS seq_sum,
           min(b.cmp_fe_min) AS fe_min, max(b.cmp_fe_max) AS fe_max
    FROM collect.query_store_compose_stamp_built AS b
    WHERE b.hour >= $1 AND b.hour < $1 + interval '1 day'
    GROUP BY b.server_id
    HAVING count(*) FILTER (WHERE b.cmp_built_seq IS DISTINCT FROM b.late_seq) = 0
),
chg AS
(
    SELECT fp.server_id, fp.pair_count, fp.seq_sum, fp.fe_min, fp.fe_max
    FROM fp
    LEFT JOIN collect.query_store_comparison_daily_built AS l ON l.day = $1 AND l.server_id = fp.server_id
    WHERE l.server_id IS NULL OR l.pair_count <> fp.pair_count OR l.seq_sum <> fp.seq_sum
),
gone AS
(
    SELECT l.server_id
    FROM collect.query_store_comparison_daily_built AS l
    WHERE l.day = $1
      AND NOT EXISTS (SELECT 1 FROM fp WHERE fp.server_id = l.server_id)
),
rows_out AS
(
    DELETE FROM collect.query_store_comparison_daily AS d
    WHERE d.day = $1
      AND d.server_id IN (SELECT c.server_id FROM chg AS c UNION ALL SELECT g.server_id FROM gone AS g)
    RETURNING 1
),
led_out AS
(
    DELETE FROM collect.query_store_comparison_daily_built AS l
    WHERE l.day = $1
      AND l.server_id IN (SELECT g.server_id FROM gone AS g)
    RETURNING 1
),
rows_in AS
(
    INSERT INTO collect.query_store_comparison_daily (day, server_id, database_name, query_hash, query_id, exec_count, duration_weight, cpu_weight, reads_weight, inline_text)
    SELECT $1, h.server_id, h.database_name, h.query_hash, h.query_id,
           sum(h.exec_count)::bigint, sum(h.duration_weight), sum(h.cpu_weight), sum(h.reads_weight), max(h.inline_text)
    FROM collect.query_store_comparison_hourly AS h
    JOIN chg ON chg.server_id = h.server_id
    WHERE h.hour >= $1 AND h.hour < $1 + interval '1 day'
    GROUP BY h.server_id, h.database_name, h.query_hash, h.query_id
    ORDER BY h.server_id
    RETURNING 1
),
led AS
(
    INSERT INTO collect.query_store_comparison_daily_built AS l (day, server_id, pair_count, seq_sum, fe_min, fe_max, built_at)
    SELECT $1, chg.server_id, chg.pair_count, chg.seq_sum, chg.fe_min, chg.fe_max, $2 FROM chg
    ON CONFLICT (day, server_id) DO UPDATE
    SET pair_count = EXCLUDED.pair_count, seq_sum = EXCLUDED.seq_sum, fe_min = EXCLUDED.fe_min, fe_max = EXCLUDED.fe_max, built_at = EXCLUDED.built_at
    RETURNING 1
)
SELECT (SELECT count(*) FROM rows_in), (SELECT count(*) FROM led), (SELECT count(*) FROM rows_out), (SELECT count(*) FROM led_out),
       (SELECT count(*) FROM fp) - (SELECT count(*) FROM chg);";

    /// <summary>
    /// The days to build: $1 the cap, $2 the store clock a test passes (NULL in the service: the store's own), $3 the statement-timeout SQLSTATE.
    /// As <see cref="QueryStoreHashDaily.PlanSql"/> with <c>cmp_built_seq</c> and the comparison ledger. Columns: day, the consecutive failures, and
    /// whether the last failure was a statement timeout.
    /// </summary>
    public const string PlanSql = @"
WITH clock AS
(
    SELECT coalesce($2::timestamp, now() AT TIME ZONE 'UTC') AS at
),
full_days AS
(
    SELECT date_trunc('day', h.hour) AS day
    FROM collect.query_store_compose_stamp_hours AS h
    GROUP BY date_trunc('day', h.hour)
    HAVING count(*) = 24
),
cur AS
(
    SELECT d.day, b.server_id, count(*)::integer AS pair_count, sum(b.cmp_built_seq)::bigint AS seq_sum,
           count(*) FILTER (WHERE b.cmp_built_seq IS DISTINCT FROM b.late_seq) AS invalid
    FROM full_days AS d
    JOIN collect.query_store_compose_stamp_built AS b ON b.hour >= d.day AND b.hour < d.day + interval '1 day'
    GROUP BY d.day, b.server_id
),
due AS
(
    SELECT DISTINCT c.day
    FROM cur AS c
    LEFT JOIN collect.query_store_comparison_daily_built AS l ON l.day = c.day AND l.server_id = c.server_id
    WHERE c.invalid = 0
      AND (l.server_id IS NULL OR l.pair_count <> c.pair_count OR l.seq_sum <> c.seq_sum)
)
SELECT u.day, coalesce(f.failures, 0), coalesce(f.last_sqlstate = $3::text, false)
FROM due AS u
LEFT JOIN collect.query_store_comparison_daily_failures AS f ON f.day = u.day
CROSS JOIN clock
WHERE f.day IS NULL
   OR f.retry_at <= clock.at
ORDER BY u.day DESC
LIMIT $1;";

    /// <summary>Records a failed day build and returns its consecutive failures, next attempt and whether that is a backoff. The parameters and the rule are those of <see cref="QueryStoreComposeStamp.RecordFailureSql"/>, keyed by day.</summary>
    public const string RecordFailureSql = @"
INSERT INTO collect.query_store_comparison_daily_failures AS f
    (day, failures, last_sqlstate, last_reason, last_timeout_seconds, first_failed_at, last_failed_at, retry_at)
SELECT $1, 1, $2::text, $3::text, $4::integer, c.at, c.at,
       c.at + CASE WHEN 1 >= $6::integer OR ($2::text = $9::text AND $4::integer >= $7::integer) THEN $8::interval ELSE interval '0' END
FROM (SELECT coalesce($5::timestamp, now() AT TIME ZONE 'UTC') AS at) AS c
ON CONFLICT (day) DO UPDATE
SET failures = f.failures + 1,
    last_sqlstate = EXCLUDED.last_sqlstate,
    last_reason = EXCLUDED.last_reason,
    last_timeout_seconds = EXCLUDED.last_timeout_seconds,
    last_failed_at = EXCLUDED.last_failed_at,
    retry_at = EXCLUDED.last_failed_at
        + CASE WHEN f.failures + 1 >= $6::integer OR (EXCLUDED.last_sqlstate = $9::text AND EXCLUDED.last_timeout_seconds >= $7::integer)
               THEN $8::interval ELSE interval '0' END
RETURNING f.failures, f.retry_at, f.retry_at > f.last_failed_at AS backed_off;";

    /// <summary>A successful day build clears the day's failure record: $1 the day. In the build's own transaction.</summary>
    public const string ClearFailureSql = @"
DELETE FROM collect.query_store_comparison_daily_failures
WHERE day = $1;";

    /// <summary>The cleanup, on the wide table's horizon: $1 the floor. A day goes only when its whole day is below the floor (<c>day + 1 day &lt;= floor</c>, so the (day, server_id) index serves it).</summary>
    public const string GcDaySql = @"
DELETE FROM collect.query_store_comparison_daily
WHERE day <= $1 - interval '1 day';";

    public const string GcDayBuiltSql = @"
DELETE FROM collect.query_store_comparison_daily_built
WHERE day <= $1 - interval '1 day';";

    public const string GcDayFailuresSql = @"
DELETE FROM collect.query_store_comparison_daily_failures
WHERE day <= $1 - interval '1 day';";

    /// <summary>
    /// The whole UTC days of <c>[$2, $3)</c> a reader may take from the day table for server <c>$1</c>, for a window whose first-execution bounds are <c>$4 - margin</c> and
    /// <c>$5 + slack</c> (the bounds <c>QueryStoreComparisonHourlyEdges</c>'s hour test applies, #11493). Run it in the SAME snapshot as the read of the day rows,
    /// because validity is a fact about the ledger at a moment. A day is returned when its 24 hours are in the hours table, every pair of the server in it has
    /// <c>cmp_built_seq = late_seq</c>, the pairs still have the count and the sum the day was built from (no ledger row reads as 0 and 0: the day is complete and
    /// empty for the server), and the day's first-execution range is inside the bounds (a NULL bound, a day with no rolled row, passes). The day lies wholly inside <c>[$2, $3)</c>.
    /// </summary>
    public static string ValidDaysSql(TimeSpan edgeMargin) => $@"
WITH full_days AS
(
    SELECT g.day
    FROM generate_series(date_trunc('day', $2::timestamp), date_trunc('day', $3::timestamp), interval '1 day') AS g (day)
    WHERE g.day >= $2::timestamp
      AND g.day + interval '1 day' <= $3::timestamp
      AND (SELECT count(*) FROM collect.query_store_compose_stamp_hours AS h WHERE h.hour >= g.day AND h.hour < g.day + interval '1 day') = 24
)
SELECT d.day
FROM full_days AS d
CROSS JOIN LATERAL
(
    SELECT count(*)::integer AS pair_count, coalesce(sum(b.cmp_built_seq), 0)::bigint AS seq_sum,
           count(*) FILTER (WHERE b.cmp_built_seq IS DISTINCT FROM b.late_seq) AS invalid
    FROM collect.query_store_compose_stamp_built AS b
    WHERE b.server_id = $1 AND b.hour >= d.day AND b.hour < d.day + interval '1 day'
) AS cur
LEFT JOIN collect.query_store_comparison_daily_built AS l ON l.day = d.day AND l.server_id = $1
WHERE cur.invalid = 0
  AND cur.pair_count = coalesce(l.pair_count, 0)
  AND cur.seq_sum = coalesce(l.seq_sum, 0)
  AND (l.fe_min IS NULL OR l.fe_min >= $4::timestamp - {QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin)})
  AND (l.fe_max IS NULL OR l.fe_max <= $5::timestamp + {QueryStoreIntervalWide.FirstExecUpperSlackSql})
ORDER BY d.day;";

    /// <summary>The days a reader may take for <paramref name="serverId"/> (<see cref="ValidDaysSql"/>), on <paramref name="connection"/> and its current transaction.</summary>
    public static async Task<IReadOnlyList<DateTime>> ReadValidDaysAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, DateTime first, DateTime last, DateTime lo, DateTime hi, TimeSpan edgeMargin,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var days = new List<DateTime>();
        await using var command = new NpgsqlCommand(ValidDaysSql(edgeMargin), connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(first) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(last) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(lo) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hi) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            days.Add(reader.GetDateTime(0));
        }

        return days;
    }

    /// <summary>One planned day build: <paramref name="Failures"/> its consecutive failed builds, <paramref name="Extended"/> true when the last was a statement timeout.</summary>
    public readonly record struct Build(DateTime Day, int Failures, bool Extended);

    /// <summary>What a day build did: the day rows written, the ledger rows written (one per server whose fingerprint changed), the day rows
    /// removed, the ledger rows removed (a server with a stale pair now) and the servers left alone (rows and ledger row untouched).</summary>
    public readonly record struct DayBuilt(long Rows, long Servers, long RowsRemoved, long ServersRemoved, long ServersUnchanged);

    /// <summary>What a tick's days did.</summary>
    public readonly record struct TickResult(int Built, int Failed);

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>Whole days since 1970-01-01 of <paramref name="day"/>: the day lock's second key.</summary>
    public static int DayNumber(DateTime day) =>
        checked((int)((DateTime.SpecifyKind(day, DateTimeKind.Utc) - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerDay));

    /// <summary>The days to build, newest first, at most <see cref="MaxBuildsPerTick"/> (<see cref="PlanSql"/>).</summary>
    public static async Task<IReadOnlyList<Build>> PlanAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, DateTime? storeNow = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var builds = new List<Build>();
        await using var command = new NpgsqlCommand(PlanSql, connection) { CommandTimeout = QueryStoreComposeStamp.BuildStatementTimeoutSeconds + 30 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxBuildsPerTick });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = storeNow is { } at ? Unspecified(at) : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = QueryStoreComposeStamp.StatementTimeoutSqlState });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            builds.Add(new Build(reader.GetDateTime(0), reader.GetInt32(1), reader.GetBoolean(2)));
        }

        return builds;
    }

    /// <summary>
    /// Builds one day in one transaction: lock the day, check that its 24 hours are in the hours table, replace the day rows and ledger
    /// rows of the servers whose fingerprint changed with <see cref="BuildDaySql"/>, clear the day's failure record, commit. Returns null (nothing changed) when an
    /// hour of the day is not in the hours table. <paramref name="statementTimeoutSeconds"/> is the transaction's <c>statement_timeout</c>.
    /// </summary>
    public static async Task<DayBuilt?> BuildDayAsync(
        NpgsqlConnection connection, DateTime day, DateTime nowUtc, CancellationToken cancellationToken,
        int statementTimeoutSeconds = QueryStoreComposeStamp.BuildStatementTimeoutSeconds, Func<Task>? beforeCommit = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfLessThan(statementTimeoutSeconds, 1);

        var dayValue = Unspecified(day);
        var commandTimeout = Math.Max(QueryStoreComposeStamp.BuildStatementTimeoutSeconds + 30, statementTimeoutSeconds + 30);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        NpgsqlCommand NewCommand(string sql) => new(sql, connection, transaction) { CommandTimeout = commandTimeout };

        await using (var timeout = NewCommand(QueryStoreComposeStamp.StatementTimeoutSql(statementTimeoutSeconds)))
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var advisory = NewCommand(DayLockSql))
        {
            advisory.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DayNumber(dayValue) });
            await advisory.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var hours = NewCommand(HoursInDaySql))
        {
            hours.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = dayValue });
            if (Convert.ToInt64(await hours.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture) != HoursPerDay)
            {
                await transaction.RollbackAsync(cancellationToken);
                return null;
            }
        }

        DayBuilt built;
        await using (var build = NewCommand(BuildDaySql))
        {
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = dayValue });
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
            await using var reader = await build.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            built = new DayBuilt(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4));
        }

        await using (var clear = NewCommand(ClearFailureSql))
        {
            clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = dayValue });
            await clear.ExecuteNonQueryAsync(cancellationToken);
        }

        /* Test seam: runs with the build's rows written and nothing committed. */
        if (beforeCommit is not null)
        {
            await beforeCommit();
        }

        await transaction.CommitAsync(cancellationToken);
        return built;
    }

    /// <summary>Records a failed day build (<see cref="RecordFailureSql"/>) on <paramref name="connection"/>, outside any transaction.</summary>
    public static async Task<QueryStoreComposeStamp.FailureOutcome> RecordFailureAsync(
        NpgsqlConnection connection, DateTime day, string? sqlState, string reason, int timeoutSeconds, DateTime? storeNow, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var command = new NpgsqlCommand(RecordFailureSql, connection) { CommandTimeout = QueryStoreComposeStamp.BuildStatementTimeoutSeconds + 30 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(day) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)sqlState ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = reason ?? string.Empty });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = timeoutSeconds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = storeNow is { } at ? Unspecified(at) : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = QueryStoreComposeStamp.ComposeFailuresBeforeBackoff });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = QueryStoreComposeStamp.ExtendedBuildStatementTimeoutSeconds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = QueryStoreComposeStamp.BackoffInterval });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = QueryStoreComposeStamp.StatementTimeoutSqlState });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new QueryStoreComposeStamp.FailureOutcome(reader.GetInt32(0), reader.GetDateTime(1), reader.GetBoolean(2));
    }

    /// <summary>
    /// The cleanup's day step, inside the caller's transaction (<see cref="QueryStoreComposeStamp.GcAsync"/>): the day rows, ledger rows and
    /// failure records of every day whose whole day is below <paramref name="floor"/> (<see cref="GcDaySql"/>).
    /// </summary>
    public static async Task GcAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, DateTime floor, CancellationToken cancellationToken)
    {
        foreach (var sql in new[] { GcDaySql, GcDayBuiltSql, GcDayFailuresSql })
        {
            await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = QueryStoreComposeStamp.BuildStatementTimeoutSeconds + 30 };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(floor) });
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    /// <summary>
    /// The days step of the compose tick (every <see cref="QueryStoreComposeStamp.ComposeTickInterval"/>, #7762), after the hours: plan, then build each planned day in its own transaction, newest first. A build
    /// that fails is logged, recorded (<see cref="RecordFailureSql"/>, the hours' back-off and extended timeout) and the loop goes on. A day is retried every tick until it has
    /// failed <see cref="QueryStoreComposeStamp.ComposeFailuresBeforeBackoff"/> times in a row, which is three hours of ticks, then once a day. No
    /// build starts once <paramref name="elapsed"/> reaches <see cref="QueryStoreComposeStamp.MaxTickDuration"/>.
    /// </summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlConnection connection, DateTime nowUtc, ILogger logger, Func<TimeSpan> elapsed, DateTime? storeNow, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);

        int built = 0, failed = 0;
        foreach (var item in await PlanAsync(connection, cancellationToken, storeNow))
        {
            if (elapsed() >= QueryStoreComposeStamp.MaxTickDuration)
            {
                break;
            }

            var timeoutSeconds = item.Extended
                ? QueryStoreComposeStamp.ExtendedBuildStatementTimeoutSeconds
                : QueryStoreComposeStamp.BuildStatementTimeoutSeconds;
            try
            {
                if (await BuildDayAsync(connection, item.Day, nowUtc, cancellationToken, timeoutSeconds) is not null)
                {
                    built++;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                var sqlState = (ex as PostgresException)?.SqlState;
                QueryStoreComposeStamp.FailureOutcome? outcome = null;
                try
                {
                    outcome = await RecordFailureAsync(connection, item.Day, sqlState, ex.Message, timeoutSeconds, storeNow, cancellationToken);
                }
                catch (Exception recordEx) when (recordEx is not OperationCanceledException)
                {
                    /* A broken connection fails the record too; the day has no new record and is planned again next tick. */
                    logger.LogDebug("Query Store comparison-daily: recording the failure of day {Day:yyyy-MM-dd} failed: {Message}", item.Day, recordEx.Message);
                }

                logger.LogWarning(
                    "Query Store comparison-daily: building day {Day:yyyy-MM-dd} failed ({Failures} time(s) in a row), the day stays unbuilt{Backoff}: {Message}",
                    item.Day, outcome?.Failures ?? item.Failures + 1, outcome is { BackedOff: true } ? "; the next attempt is a day away" : "; the next tick retries", ex.Message);
            }
        }

        return new TickResult(built, failed);
    }
}
