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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>pg_session_states</c> rolled up per BACKEND, one row per session that held a transaction open in the
/// window. Grouping is on the synthetic backend id (<c>backend_start</c> + pid), so a reused pid stays separate.
/// </summary>
public static class DarlingPgSessionStatesReader
{
    /// <summary>
    /// The share of the samples that saw a session in which it must have held the horizon before it is a sustained holder.
    /// <para>Half. Every session with an open write transaction is momentarily the oldest holder at some point, so one sighting proves nothing. The MCP tool
    /// reports the raw sample counts beside the verdict so a caller can disagree with the threshold.</para>
    /// </summary>
    public const double SustainedHolderSampleShare = 0.5;

    /// <summary>
    /// The fewest holder samples before a session can be a sustained holder (#7381). The share rule alone is met by 1 of 1.
    /// </summary>
    public const int MinSustainedHolderSamples = 2;

    /// <summary>
    /// The smallest peak horizon age that makes a sustained holder (#8092): transactions assigned behind the session's
    /// snapshot or xid at a sample. Age, not duration, supports the causal claim: a repeated short write is always the
    /// oldest holder at age 1 or 2. This band is about dead rows, not wraparound.
    /// </summary>
    public const long MinSustainedHolderHorizonAge = 10_000;

    /// <summary>
    /// The sample half of the sustained-holder rule (#7381): at least <see cref="MinSustainedHolderSamples"/> holder samples and at least
    /// <see cref="SustainedHolderSampleShare"/> of the samples that saw the session. Also true for a short writer seen at every sample, so
    /// <see cref="IsSustainedHolder"/> adds the age that tells them apart.
    /// </summary>
    public static bool HoldsAcrossSamples(PgSessionStateRow r) =>
        r.SampleCount > 0
        && r.HorizonHolderSamples >= Math.Max(
            MinSustainedHolderSamples, (int)Math.Ceiling(r.SampleCount * SustainedHolderSampleShare));

    /// <summary>
    /// The one rule behind the MCP Critical band, the "PINS THE XMIN HORIZON" text and the viewer's red row (#7381, #8092): <see cref="HoldsAcrossSamples"/>
    /// and a peak horizon age of at least <see cref="MinSustainedHolderHorizonAge"/>. Age 0 means the session held the newest xid or snapshot, so nothing
    /// waited behind it. A small positive age is a short writer caught at each sample. This also covers rows stored before the collector stopped reporting
    /// the service's own connections.
    /// </summary>
    public static bool IsSustainedHolder(PgSessionStateRow r) =>
        HoldsAcrossSamples(r)
        && r.PeakHorizonAge >= MinSustainedHolderHorizonAge;

    /// <param name="LastQueryText">#7428: the normalised statement text captured for <see cref="LastQueryId"/> in
    /// <c>collect.pg_statement_text</c>, or null until the hourly capture reaches that id. Also null for id 0 and for a
    /// null id, which name no statement. Never the raw <c>pg_stat_activity.query</c>, which this collector deliberately
    /// does not store.</param>
    public sealed record PgSessionStateRow(
        long BackendId,
        int Pid,
        string? DatabaseName,
        string? Username,
        string? ApplicationName,
        string? ClientAddr,
        string? BackendType,
        string? LastState,
        string? LastWaitEventType,
        string? LastWaitEvent,
        string? LastCommandTag,
        long? LastQueryId,
        DateTime FirstSeenAt,
        DateTime LastSeenAt,
        int SampleCount,
        int IdleInTransactionSamples,
        int HorizonHolderSamples,
        long PeakStateDurationMs,
        long PeakIdleInTransactionDurationMs,
        long PeakXactDurationMs,
        long PeakQueryDurationMs,
        long PeakBackendDurationMs,
        long PeakHorizonAge,
        long PeakXminAge,
        long PeakXidAge,
        bool StateWasRedacted,
        int TotalSessions,
        int ActiveSessions,
        int IdleInTransactionSessions,
        int ReportableSessions,
        bool CaptureWasTruncated,
        string? LastQueryText = null);

    /// <summary>
    /// One row per backend seen in the window: peaks, plus identity from the latest sample.
    /// <para><c>horizon_holder_samples</c> is a count, since one capture at the front of the queue proves nothing.
    /// <c>peak_idle_in_transaction_duration_ms</c> covers only idle-in-transaction samples (-1 when none) and is what
    /// every "long idle in transaction" test reads (#12707).</para>
    /// <para><c>peak_horizon_age</c> -1 means the session pinned nothing: an idle READ COMMITTED transaction that only
    /// read holds no snapshot or xid and does not starve vacuum.</para>
    /// <para>Holders sort first, then longest transaction, so a row limit cannot omit the incident.</para>
    /// <para>#11776: window functions, no join. NULL <c>backend_id</c> rows form one partition. A join on
    /// <c>IS NOT DISTINCT FROM</c> plans as a quadratic nested loop.</para>
    /// <para>#7428: <c>last_query_text</c> is a select-list scalar lookup, so PostgreSQL evaluates it after the sort and
    /// only for the LIMIT page. The text key (server_id, queryid) is unique (#2219). Query id 0 and NULL read as null.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 row limit.</para>
    /// </summary>
    public const string PgSessionStatesSql = """
        WITH samples AS (
            SELECT
                collection_time,
                backend_id,
                pid,
                database_name,
                username,
                application_name,
                client_addr,
                backend_type,
                state,
                wait_event_type,
                wait_event,
                command_tag,
                query_id,
                state_duration_ms,
                xact_duration_ms,
                query_duration_ms,
                backend_duration_ms,
                xmin_age,
                xid_age,
                horizon_age,
                is_idle_in_transaction,
                is_horizon_holder,
                state_is_redacted,
                total_sessions,
                active_sessions,
                idle_in_transaction_sessions,
                reportable_sessions,
                count(*) OVER (PARTITION BY collection_time)::bigint  AS rows_stored,
                max(reportable_sessions) OVER (PARTITION BY collection_time) AS capture_reportable
            FROM pg_session_states
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        rolled AS (
            SELECT DISTINCT ON (backend_id)
                backend_id,
                collection_time                                     AS last_sample_at,
                pid,
                database_name,
                username,
                application_name,
                client_addr,
                backend_type,
                state,
                wait_event_type,
                wait_event,
                command_tag,
                query_id,
                total_sessions,
                active_sessions,
                idle_in_transaction_sessions,
                reportable_sessions,
                min(s.collection_time) OVER w                       AS first_seen_at,
                max(s.collection_time) OVER w                       AS last_seen_at,
                (count(*) OVER w)::int                              AS sample_count,
                (count(*) FILTER (WHERE s.is_idle_in_transaction) OVER w)::int AS idle_in_transaction_samples,
                (count(*) FILTER (WHERE s.is_horizon_holder) OVER w)::int      AS horizon_holder_samples,
                max(s.state_duration_ms) OVER w                     AS peak_state_duration_ms,
                max(s.state_duration_ms) FILTER (WHERE s.is_idle_in_transaction) OVER w AS peak_idle_in_transaction_duration_ms,
                max(s.xact_duration_ms) OVER w                      AS peak_xact_duration_ms,
                max(s.query_duration_ms) OVER w                     AS peak_query_duration_ms,
                max(s.backend_duration_ms) OVER w                   AS peak_backend_duration_ms,
                max(s.horizon_age) OVER w                           AS peak_horizon_age,
                max(s.xmin_age) OVER w                              AS peak_xmin_age,
                max(s.xid_age) OVER w                               AS peak_xid_age,
                bool_or(coalesce(s.state_is_redacted, false)) OVER w AS state_was_redacted,
                bool_or(s.capture_reportable > s.rows_stored) OVER w AS capture_was_truncated
            FROM samples AS s
            WINDOW w AS (PARTITION BY s.backend_id)
            ORDER BY backend_id, collection_time DESC
        )
        SELECT
            coalesce(r.backend_id, 0)                               AS backend_id,
            coalesce(r.pid, 0)                                      AS pid,
            r.database_name                                         AS database_name,
            r.username                                              AS username,
            r.application_name                                      AS application_name,
            r.client_addr                                           AS client_addr,
            r.backend_type                                          AS backend_type,
            r.state                                                 AS last_state,
            r.wait_event_type                                       AS last_wait_event_type,
            r.wait_event                                            AS last_wait_event,
            r.command_tag                                           AS last_command_tag,
            r.query_id                                              AS last_query_id,
            r.first_seen_at                                         AS first_seen_at,
            r.last_seen_at                                          AS last_seen_at,
            r.sample_count                                          AS sample_count,
            r.idle_in_transaction_samples                           AS idle_in_transaction_samples,
            r.horizon_holder_samples                                AS horizon_holder_samples,
            coalesce(r.peak_state_duration_ms, -1)                  AS peak_state_duration_ms,
            coalesce(r.peak_xact_duration_ms, -1)                   AS peak_xact_duration_ms,
            coalesce(r.peak_query_duration_ms, -1)                  AS peak_query_duration_ms,
            coalesce(r.peak_backend_duration_ms, -1)                AS peak_backend_duration_ms,
            coalesce(r.peak_horizon_age, -1)                        AS peak_horizon_age,
            coalesce(r.peak_xmin_age, -1)                           AS peak_xmin_age,
            coalesce(r.peak_xid_age, -1)                            AS peak_xid_age,
            coalesce(r.state_was_redacted, false)                   AS state_was_redacted,
            coalesce(r.total_sessions, 0)                           AS total_sessions,
            coalesce(r.active_sessions, 0)                          AS active_sessions,
            coalesce(r.idle_in_transaction_sessions, 0)             AS idle_in_transaction_sessions,
            coalesce(r.reportable_sessions, 0)                      AS reportable_sessions,
            coalesce(r.capture_was_truncated, false)                AS capture_was_truncated,
            (SELECT t.query_text
             FROM collect.pg_statement_text AS t
             WHERE t.server_id = $1
             AND   t.queryid   = r.query_id)                        AS last_query_text,
            coalesce(r.peak_idle_in_transaction_duration_ms, -1)    AS peak_idle_in_transaction_duration_ms
        FROM rolled AS r
        ORDER BY
            (r.horizon_holder_samples > 0) DESC,
            r.peak_xact_duration_ms DESC,
            r.peak_state_duration_ms DESC,
            r.backend_id
        LIMIT $4
        """;

    public static async Task<List<PgSessionStateRow>> GetPgSessionStatesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgSessionStateRow>();
        await using var command = postgres.CreateCommand(PgSessionStatesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND. Npgsql does not reject Kind=Utc - it infers timestamptz, and
           PostgreSQL then resolves the comparison against these NAIVE timestamp columns by converting them
           at the store session's TimeZone, so east of UTC the window slides off the data and the read
           returns nothing at all. Same convention as every other PostgreSQL read here. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(MapRow(reader));
        }

        return rows;
    }

    /// <summary>
    /// Maps one row by ORDINAL. The projection above and this method are a positional contract: a column inserted in one shifts every later field
    /// and produces wrong rows and not exceptions.
    /// </summary>
    internal static PgSessionStateRow MapRow(System.Data.Common.DbDataReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);

        return new PgSessionStateRow(
            reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
            reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? null : reader.GetString(9),
            reader.IsDBNull(10) ? null : reader.GetString(10),
            /* Stays NULL rather than collapsing to a sentinel. 0 is a legal query_id, and all three reasons
               this is absent - PostgreSQL 13, compute_query_id off, or a redacted row - mean "not measured",
               which is what NULL means. */
            reader.IsDBNull(11) ? null : reader.GetInt64(11),
            reader.GetDateTime(12),
            reader.GetDateTime(13),
            reader.IsDBNull(14) ? 0 : reader.GetInt32(14),
            reader.IsDBNull(15) ? 0 : reader.GetInt32(15),
            reader.IsDBNull(16) ? 0 : reader.GetInt32(16),
            /* -1 for every unmeasured duration and age, matching the collector's sentinel. 0 would read as
               "started this instant" for a duration and as "holds the newest possible xid" for an age; both
               are claims, where -1 is visibly not a measurement. */
            reader.IsDBNull(17) ? -1 : reader.GetInt64(17),
            reader.IsDBNull(31) ? -1 : reader.GetInt64(31),
            reader.IsDBNull(18) ? -1 : reader.GetInt64(18),
            reader.IsDBNull(19) ? -1 : reader.GetInt64(19),
            reader.IsDBNull(20) ? -1 : reader.GetInt64(20),
            reader.IsDBNull(21) ? -1 : reader.GetInt64(21),
            reader.IsDBNull(22) ? -1 : reader.GetInt64(22),
            reader.IsDBNull(23) ? -1 : reader.GetInt64(23),
            /* Defaults TRUE on an absent value, deliberately the cautious direction: state_was_redacted is
               the flag that tells a reader the state columns cannot be trusted, so an unknown must not
               manufacture confidence. Every other boolean here defaults false. */
            reader.IsDBNull(24) || reader.GetBoolean(24),
            reader.IsDBNull(25) ? 0 : reader.GetInt32(25),
            reader.IsDBNull(26) ? 0 : reader.GetInt32(26),
            reader.IsDBNull(27) ? 0 : reader.GetInt32(27),
            reader.IsDBNull(28) ? 0 : reader.GetInt32(28),
            !reader.IsDBNull(29) && reader.GetBoolean(29),
            !reader.IsDBNull(30) ? reader.GetString(30) : null);
    }

    /// <summary>
    /// How many captures in the window recorded a reportable session and how many recorded none. Read from
    /// <c>collection_log</c>: <c>pg_session_states</c> is an exception table, so a healthy capture writes no rows.
    /// <para>$1 server_id, $2/$3 window (naive UTC).</para>
    /// </summary>
    public const string PgSessionStatesCaptureCountsSql = """
        SELECT
            count(*) FILTER (WHERE l.rows_collected > 0)            AS captures_with_sessions,
            count(*)                                                AS captures_total,
            min(l.collection_time)                                  AS first_capture_at,
            max(l.collection_time)                                  AS last_capture_at
        FROM collection_log AS l
        WHERE l.server_id = $1
        AND   l.collector_name = 'pg_session_states'
        AND   l.status = 'SUCCESS'
        AND   l.collection_time > $2
        AND   l.collection_time <= $3
        """;

    public sealed record PgSessionStatesCaptureCounts(
        long CapturesWithSessions,
        long CapturesTotal,
        DateTime? FirstCaptureAt,
        DateTime? LastCaptureAt);

    public sealed record LongRunningSessionRow(
        long BackendId,
        int Pid,
        string? DatabaseName,
        string? Username,
        string? ApplicationName,
        string? CommandTag,
        long QueryDurationMs,
        DateTime? NewestSampleUtc = null,
        string? StatementText = null,
        long? QueryId = null);

    /// <summary>
    /// The latest <c>pg_session_states</c> capture, filtered to sessions whose current query has run at least
    /// <paramref name="thresholdMs"/>: the #2711 Long-Running Query alert. The latest capture, not a window rollup,
    /// because the question is what is running now.
    /// <para><paramref name="recencyMinutes"/> bounds "latest": a healthy instance stores no rows, so a stopped
    /// collector must not look like a running query. The caller passes the 30 minute offline convention (#2794), not a
    /// multiple of the cadence, which lags under load.</para>
    /// <para>No query text is stored (literal parameter values), so a session is named by pid, database and tag.</para>
    /// <para>Idle-in-transaction sessions are excluded: their <c>query_start</c> is when the LAST query started.</para>
    /// <para>Noise opt-outs mirror the SQL Server filters (#3539), since there is no text to mute on:</para>
    /// <list type="bullet">
    /// <item>Non-client backends (always), as <c>session_id &gt; 50</c>. A NULL <c>backend_type</c> (no
    /// <c>pg_monitor</c>) stays IN, or the alert never fires on redacted targets.</item>
    /// <item><c>VACUUM</c>, <c>ANALYZE</c>, <c>REINDEX</c>, <c>CLUSTER</c> (always). Not <c>CREATE</c>: the tag cannot
    /// tell <c>CREATE INDEX CONCURRENTLY</c> from <c>CREATE TABLE AS SELECT</c>.</item>
    /// <item>Dump and restore <c>application_name</c>s (<c>{0}</c>, the shared <c>longRunningQueryExcludeBackups</c>
    /// switch). <c>psql</c> stays in.</item>
    /// </list>
    /// <para>The other SQL Server switches have no PostgreSQL equivalent.</para>
    /// <para>Opt-out knob (#3653, #3743): <c>{1}</c> and <c>{2}</c> are the program and login arms of
    /// <c>LongRunningQueryExclusions.BuildSqlPredicates</c>, <c>{3}</c> the <c>excludedDatabases</c> arm (#3742). The
    /// host passes the rendered text because this assembly does not reference alerting.</para>
    /// <para>All three are flags in the <c>candidates</c> CTE, applied AHEAD of <c>LIMIT $4</c>, so excluded long
    /// sessions cannot fill the cap and blind the alert. Removed counts are attributed program, then login, then
    /// database, so they sum to the sessions removed. They are <c>count(*)</c> because <c>backend_id</c> and <c>pid</c>
    /// are NULL on a redacted target. The outer alias stays <c>s</c>: tests pin the text.</para>
    /// <para>The table has no row for a quiet run, so a newer zero-row SUCCESS in <c>collection_log</c> means no session is running (#13388).</para>
    /// <para>$1 server_id, $2 threshold (ms), $3 recency floor (naive UTC), $4 row limit, $5 on the knob operands then
    /// database operands. A PROPERTY, not a string field: <c>DarlingPgReadSqlParsesLiveTests</c> parse-checks every
    /// static string field, and a placeholder cannot parse.</para>
    /// </summary>
    public static string CurrentLongRunningSessionsSqlTemplate => """
        WITH last_run AS (
            SELECT l.collection_time, l.rows_collected
            FROM collection_log AS l
            WHERE l.server_id = $1
            AND   l.collector_name = 'pg_session_states'
            AND   l.status = 'SUCCESS'
            AND   l.collection_time >= $3
            ORDER BY l.collection_time DESC
            LIMIT 1
        ),
        newest AS (
            SELECT max(collection_time) AS latest_capture
            FROM pg_session_states
            WHERE server_id = $1
            AND   collection_time >= $3
        ),
        recent AS (
            SELECT n.latest_capture
            FROM newest AS n
            WHERE NOT EXISTS (
                SELECT 1
                FROM last_run AS q
                WHERE q.rows_collected = 0
                AND   q.collection_time > n.latest_capture)
        ),
        candidates AS (
            SELECT
                s.backend_id,
                s.pid,
                s.database_name,
                s.username,
                s.application_name,
                s.command_tag,
                s.query_duration_ms,
                s.query_id,
                r.latest_capture AS capture_time,
                {1} AS excluded_by_program_prefix,
                {2} AS excluded_by_login,
                {3} AS excluded_by_database
            FROM pg_session_states AS s
            JOIN recent AS r
              ON  s.collection_time = r.latest_capture
            WHERE s.server_id = $1
            AND   s.query_duration_ms >= $2
            AND   s.is_idle_in_transaction = false
            AND   coalesce(s.backend_type, 'client backend') = 'client backend'
            AND   coalesce(s.command_tag, '') NOT IN ('VACUUM', 'ANALYZE', 'REINDEX', 'CLUSTER')
            AND   (s.database_name IS NULL OR s.database_name NOT IN ({4}))
            {0}
        )
        SELECT
            s.backend_id,
            s.pid,
            s.database_name,
            s.username,
            s.application_name,
            s.command_tag,
            s.query_duration_ms,
            CAST((SELECT count(*) FROM candidates AS x WHERE x.excluded_by_program_prefix) AS integer) AS excluded_by_program_prefix_count,
            CAST((SELECT count(*) FROM candidates AS x WHERE x.excluded_by_login AND NOT x.excluded_by_program_prefix) AS integer) AS excluded_by_login_count,
            CAST((SELECT count(*) FROM candidates AS x WHERE x.excluded_by_database AND NOT (x.excluded_by_program_prefix OR x.excluded_by_login)) AS integer) AS excluded_by_database_count,
            s.query_id,
            s.capture_time AS newest_sample_utc
        FROM candidates AS s
        WHERE NOT (s.excluded_by_program_prefix OR s.excluded_by_login OR s.excluded_by_database)
        ORDER BY s.query_duration_ms DESC, s.pid
        LIMIT $4
        """;

    /// <summary>The <c>program_name</c> twin the knob's prefix arm is built over — libpq's
    /// <c>application_name</c>, the same column the backups opt-out filters on. Qualified with the
    /// <c>candidates</c> CTE's inner alias because that is where the flags are computed.</summary>
    public const string ExclusionProgramNameColumn = "s.application_name";

    /// <summary>The <c>login_name</c> twin the knob's exact arm is built over — <c>pg_stat_activity.usename</c>,
    /// stored as <c>username</c> by the collector.</summary>
    public const string ExclusionLoginNameColumn = "s.username";

    /// <summary>The <c>database_name</c> column the shared <c>excludedDatabases</c> arm is built over (#3742) —
    /// the collector's copy of <c>pg_stat_activity.datname</c>, qualified with the <c>candidates</c> CTE's inner
    /// alias like the knob's two columns because that is where the flags are computed.</summary>
    public const string ExclusionDatabaseNameColumn = "s.database_name";

    /// <summary>The <c>$n</c> the knob's first operand binds as: after the four fixed parameters
    /// (<c>$1</c> server, <c>$2</c> threshold, <c>$3</c> recency floor, <c>$4</c> limit), program prefixes
    /// first, then logins, then (#3742) the excluded databases — the builder's order is the binding order.</summary>
    public const int ExclusionFirstParameterOrdinal = 5;

    /// <summary>The arm text an EMPTY arm renders as — the builder's own spelling of "no entries", the same for
    /// the knob's two arms and the database arm, spliced here so the two field renderings below (which cannot
    /// call the builder) are the very text the host sends on an untouched knob and an empty database list. Not
    /// a statement: a fragment, verified where it is spliced.</summary>
    public const string NoExclusionPredicate = "FALSE";

    /// <summary>The switchable dump/restore opt-out — the PostgreSQL reading of
    /// <c>longRunningQueryExcludeBackups</c>. A constant rather than inline so a test can pin the list and
    /// the read can be asserted to include it exactly when the switch is on.</summary>
    public const string BackupUtilitiesFilter =
        "AND   coalesce(s.application_name, '') NOT IN ('pg_dump', 'pg_dumpall', 'pg_restore', 'pg_basebackup')";

    /// <summary>The read with the backups opt-out ON, the knob EMPTY and no excluded databases: the text that executes on an untouched store, under the
    /// name pins on the shape use. A <c>static readonly</c> field and not a property so the parse census sees it. <see cref="BackupUtilitiesFilter"/> is a
    /// <c>const</c>, so this initializer cannot read it before it exists.</summary>
    public static readonly string CurrentLongRunningSessionsSql = BuildCurrentLongRunningSessionsSql(excludeBackups: true);

    /// <summary>The read as it runs with the backups opt-out OFF, the knob EMPTY and no excluded databases —
    /// the other text that can reach the store without the builder, held as a field for the same parse-census
    /// reason. The host does not read this; it calls
    /// <see cref="BuildCurrentLongRunningSessionsSql(bool, string, string, string)"/> with the settings.</summary>
    public static readonly string CurrentLongRunningSessionsSqlBackupsIncluded = BuildCurrentLongRunningSessionsSql(excludeBackups: false);

    /// <summary>Renders <see cref="CurrentLongRunningSessionsSqlTemplate"/> for one setting of the shared
    /// backups switch with the opt-out knob EMPTY and no excluded databases (all three arms
    /// <see cref="NoExclusionPredicate"/>) — the pre-#3743 rows, byte-for-byte the text the host sends when
    /// both knob lists and the database list are empty.</summary>
    public static string BuildCurrentLongRunningSessionsSql(bool excludeBackups) =>
        BuildCurrentLongRunningSessionsSql(excludeBackups, NoExclusionPredicate, NoExclusionPredicate, NoExclusionPredicate);

    /// <summary>Renders <see cref="CurrentLongRunningSessionsSqlTemplate"/> for one setting of the shared backups switch and the three arm expressions (the
    /// shared builder's <c>ProgramPrefixPredicate</c>, <c>LoginPredicate</c> and <c>DatabasePredicate</c>, built over <see cref="ExclusionProgramNameColumn"/>,
    /// <see cref="ExclusionLoginNameColumn"/> and <see cref="ExclusionDatabaseNameColumn"/> from <see cref="ExclusionFirstParameterOrdinal"/>). Public so the host's
    /// call and a test's pin are the same text. No three-argument sibling, so a caller cannot forget the database arm.</summary>
    public static string BuildCurrentLongRunningSessionsSql(
        bool excludeBackups, string programPrefixPredicate, string loginPredicate, string databasePredicate)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(programPrefixPredicate);
        ArgumentException.ThrowIfNullOrWhiteSpace(loginPredicate);
        ArgumentException.ThrowIfNullOrWhiteSpace(databasePredicate);
        return CurrentLongRunningSessionsSqlTemplate
            .Replace("{0}", excludeBackups ? BackupUtilitiesFilter : "")
            .Replace("{1}", programPrefixPredicate)
            .Replace("{2}", loginPredicate)
            .Replace("{3}", databasePredicate)
            /* #8970: the operator cannot see, tune or stop a managed platform's own sessions, so they are out ahead of the cap and in none of the three counts. */
            .Replace("{4}", PerformanceMonitor.Common.VendorControlledPostgresDatabase.SqlLiterals);
    }

    /// <summary>
    /// What <see cref="GetCurrentLongRunningSessionsAsync"/> returns (#3743): the evaluated sessions (longest first,
    /// capped) and the over-threshold sessions removed ahead of the cap, split by arm. The counts sum to the removed.
    /// </summary>
    /// <param name="Sessions">The evaluated sessions.</param>
    /// <param name="ExcludedByProgramPrefix">Removed by an <c>application_name</c> prefix, including login matches.</param>
    /// <param name="ExcludedByLogin">Removed by a <c>username</c> login match only.</param>
    /// <param name="ExcludedByDatabase">Removed by <c>excludedDatabases</c> and neither knob arm (#3742).</param>
    public sealed record LongRunningSessionsReadResult(
        List<LongRunningSessionRow> Sessions, int ExcludedByProgramPrefix, int ExcludedByLogin, int ExcludedByDatabase);

    /// <param name="excludeBackups">The <c>longRunningQueryExcludeBackups</c> switch (dump/restore sessions).</param>
    /// <param name="programPrefixPredicate">Program arm SQL over <see cref="ExclusionProgramNameColumn"/>, or
    /// <see cref="NoExclusionPredicate"/>.</param>
    /// <param name="loginPredicate">Login arm SQL over <see cref="ExclusionLoginNameColumn"/>, or
    /// <see cref="NoExclusionPredicate"/>.</param>
    /// <param name="databasePredicate"><c>excludedDatabases</c> arm SQL over <see cref="ExclusionDatabaseNameColumn"/>
    /// (#3742, NULL database kept), or <see cref="NoExclusionPredicate"/>. Applied ahead of <c>LIMIT $4</c>.</param>
    /// <param name="exclusionOperands">Operands in binding order (programs, logins, databases), from
    /// <see cref="ExclusionFirstParameterOrdinal"/>.</param>
    public static async Task<LongRunningSessionsReadResult> GetCurrentLongRunningSessionsAsync(
        NpgsqlDataSource postgres, int serverId, long thresholdMs, DateTime nowUtc, int recencyMinutes, int limit,
        bool excludeBackups,
        string programPrefixPredicate, string loginPredicate, string databasePredicate, IReadOnlyList<string> exclusionOperands,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(exclusionOperands);

        var rows = new List<LongRunningSessionRow>();
        var excludedByProgramPrefix = 0;
        var excludedByLogin = 0;
        var excludedByDatabase = 0;
        await using var command = postgres.CreateCommand(
            BuildCurrentLongRunningSessionsSql(excludeBackups, programPrefixPredicate, loginPredicate, databasePredicate));
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(thresholdMs);
        /* SpecifyKind(Unspecified) at the BIND — see GetPgSessionStatesAsync's identical comment for why
           Kind=Utc would silently shift this comparison against the naive columns it is measured against. */
        command.Parameters.AddWithValue(
            DateTime.SpecifyKind(nowUtc.AddMinutes(-recencyMinutes), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        /* #3743: the knob's operands follow the four fixed parameters, in the builder's order — which is the
           order the predicates number them from ExclusionFirstParameterOrdinal. #3742's database operands are
           in the same list, after the login operands, so the loop binds all three arms without knowing where
           one ends — the builder's one operand list in one binding order is the whole point. */
        foreach (var operand in exclusionOperands)
        {
            command.Parameters.AddWithValue(operand);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new LongRunningSessionRow(
                reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? -1 : reader.GetInt64(6),
                /* ordinal 11: the capture the rows were read from (#5642), stamped UTC (the store keeps naive UTC). */
                reader.IsDBNull(11) ? null : DateTime.SpecifyKind(reader.GetDateTime(11), DateTimeKind.Utc),
                StatementText: null,
                /* ordinal 10 (#7086): the collector's query_id, the key the statement text is looked up by. */
                QueryId: reader.IsDBNull(10) ? null : reader.GetInt64(10)));
            /* The same three scalars on every row — read once is enough; a read with no rows has nothing to
               fire and therefore nothing to render the counts beside (the SQL Server read's rule). */
            excludedByProgramPrefix = reader.IsDBNull(7) ? 0 : reader.GetInt32(7);
            excludedByLogin = reader.IsDBNull(8) ? 0 : reader.GetInt32(8);
            excludedByDatabase = reader.IsDBNull(9) ? 0 : reader.GetInt32(9);
        }

        /* #3742: no post-read filter. The rows ARE the page — every exclusion, the database list included,
           was applied inside the statement ahead of LIMIT $4, so a row that reaches here is one the alert
           evaluates. The C# FilterExcludedDatabases helper that used to run here (and could leave the page
           short or empty while matches existed) is gone, not disabled. */
        return new LongRunningSessionsReadResult(rows, excludedByProgramPrefix, excludedByLogin, excludedByDatabase);
    }

    /// <summary>
    /// The stored statement text for one <c>query_id</c> (#7086), from the store's <c>pg_statement_text</c> lookup, or null when none is captured. A separate
    /// read because the session table and the long-running read store and project no statement text.
    /// </summary>
    public static async Task<string?> GetStatementTextAsync(
        NpgsqlDataSource postgres, int serverId, long queryId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(
            "SELECT query_text FROM pg_statement_text WHERE server_id = $1 AND queryid = $2");
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(queryId);
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    public static async Task<PgSessionStatesCaptureCounts> GetPgSessionStatesCaptureCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgSessionStatesCaptureCountsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            return new PgSessionStatesCaptureCounts(
                reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3));
        }

        return new PgSessionStatesCaptureCounts(0, 0, null, null);
    }
}
