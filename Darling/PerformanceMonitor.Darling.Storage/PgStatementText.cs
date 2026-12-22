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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The <c>(server_id, queryid)</c> to statement text store for PostgreSQL targets (#2219), so <c>get_pg_top_queries</c> is readable.
/// <para><c>pg_statement_stats</c> stores no text and <c>queryid</c> is not stable across major upgrades, so keeping old ids' text is
/// the only way to recover it, especially after a <c>pg_stat_statements_reset()</c>.</para>
/// <para>An UPSERT of one row per statement, not collector COPY (which would duplicate text), and outside the catalog so it stays out of
/// the schema ladder diff. <see cref="IsDueSql"/> asks the STORE when it last wrote, so a restart cannot re-fetch the fleet.</para>
/// </summary>
public static class PgStatementText
{
    /// <summary>
    /// The shared filter (#4348): a statement <see cref="PgSensitiveStatementFilter.SensitiveStatementPattern"/> names is withheld before it reaches the upsert,
    /// replaced with <see cref="PgSensitiveStatementFilter.PlaceholderText"/> in the fetch itself (<see cref="AuroraFetchSql"/>/<see cref="VanillaFetchSql"/>)
    /// via <see cref="PgSensitiveStatementFilter.SqlPredicate"/>. Only the text column changes.
    /// </summary>
    private static readonly string SensitiveTextCase =
        PgSensitiveStatementFilter.SqlPredicate("query_text") + " AS query_text";

    /// <summary>The collector name the hourly text fetch's failures are recorded under in the collection log
    /// (#5320). The fetch rides the statistics collector's run, so a failure under that collector's name would
    /// turn a run whose statistics were stored into an error; its own name keeps the two apart.</summary>
    public const string CollectorName = "pg_statement_text";

    /// <summary>The command timeout, in seconds, of the text fetch on the monitored target (#5320: the
    /// statement filter's pattern runs there for every entry, so a slow fetch is a failure worth naming).</summary>
    public const int FetchCommandTimeoutSeconds = 60;

    /// <summary>The collection-log message for a failed text fetch or store write (#5320). A timeout is named as
    /// one, with the deadline, because text then stops being collected for the target until the fetch gets
    /// faster; any other failure keeps the fault's own message.</summary>
    public static string DescribeFailure(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        Exception? current = exception;
        while (current is not null)
        {
            if (current is TimeoutException)
            {
                return string.Create(CultureInfo.InvariantCulture,
                    $"The statement text fetch timed out after {FetchCommandTimeoutSeconds} s; no statement text was stored this cycle. {exception.Message}");
            }

            current = current.InnerException;
        }

        return exception.Message;
    }

    /// <summary>The table. Not a hypertable: one row per statement per server, near-static once a workload is
    /// warm, so it is dimension-shaped and pruned on <see cref="LastSeenColumn"/> rather than by drop_chunks.</summary>
    public const string TableName = "collect.pg_statement_text";

    /// <summary>The liveness column the prune sweeps and every upsert refreshes.</summary>
    public const string LastSeenColumn = "last_seen";

    /// <summary>
    /// How often text is re-fetched for a server. <c>showtext</c> is paid for the WHOLE <c>aurora_stat_statements</c> call however few rows want text, so
    /// the only lever is cadence, and a statement's normalized text barely changes. Hourly leaves a new statement unreadable for at most an hour.
    /// </summary>
    public static readonly TimeSpan RefreshInterval = TimeSpan.FromHours(1);

    public const string CreateTableSql = @"CREATE TABLE IF NOT EXISTS collect.pg_statement_text (
    server_id integer NOT NULL,
    queryid bigint NOT NULL,
    query_text text NOT NULL,
    first_seen timestamp NOT NULL,
    last_seen timestamp NOT NULL,
    PRIMARY KEY (server_id, queryid)
);
CREATE INDEX IF NOT EXISTS idx_pg_statement_text_last_seen ON collect.pg_statement_text(last_seen);";

    /// <summary>
    /// V242 (#7567): the column holding which <c>{"u": user_id, "d": database_id}</c> entries of the queryid are the service's own
    /// (<see cref="PgOwnStatement"/>). Not in <see cref="CreateTableSql"/>, which is V73's rung; the migration adds it.
    /// </summary>
    public const string AddOwnEntriesColumnSql =
        "ALTER TABLE collect.pg_statement_text ADD COLUMN IF NOT EXISTS own_entries jsonb;";

    /// <summary>
    /// The window aggregate both fetches use to collect the service's own entries of a queryid (#7567): a JSON array of
    /// <c>{"u": userid, "d": dbid}</c> pairs over the entries whose text ends with <see cref="PgOwnStatement.Marker"/>, NULL when none does.
    /// A window, not a GROUP BY, so the DISTINCT ON below still picks the costliest entry's text.
    /// </summary>
    private static readonly string OwnEntriesWindow =
        "jsonb_agg(jsonb_build_object('u', s.userid::bigint, 'd', s.dbid::bigint)) FILTER (WHERE " + PgOwnStatement.IsOwnSql("s.query")
        + ") OVER (PARTITION BY s.queryid) AS own_entries";

    /// <summary>
    /// The window aggregate for entries the marker cannot name (#7681): JSON <c>{"u", "d", "t"}</c> entries of the session's OWN role
    /// whose text lacks the marker, NULL when none. An entry created by an old unmarked statement never gets the marker, so
    /// <see cref="WithMatchedEntries"/> matches these texts. The role test keeps other logins' entries out, and a sensitive statement
    /// is never a candidate, so its raw text does not cross the wire.
    /// </summary>
    private static readonly string CandidateEntriesWindow =
        "jsonb_agg(jsonb_build_object('u', s.userid::bigint, 'd', s.dbid::bigint, 't', s.query)) FILTER (WHERE s.userid = "
        + "(SELECT r.oid FROM pg_catalog.pg_roles AS r WHERE r.rolname = current_user) AND NOT " + PgOwnStatement.IsOwnSql("s.query")
        + " AND NOT (s.query ~* " + PgSensitiveStatementFilter.SqlLiteral(PgSensitiveStatementFilter.SensitiveStatementPattern) + ")"
        + ") OVER (PARTITION BY s.queryid) AS candidate_entries";

    /// <summary>
    /// The own entries of a queryid after the shape match (#7681): <paramref name="markedEntries"/> plus every entry of <paramref name="candidateEntries"/>
    /// (<see cref="CandidateEntriesWindow"/>) whose text has the shape of a statement this process has marked (<see cref="PgOwnStatement.IsServiceStatementText"/>).
    /// Returns <paramref name="markedEntries"/> as it came when nothing is added, NULL included. The result is the JSON text <see cref="UpsertSql"/> binds.
    /// </summary>
    public static string? WithMatchedEntries(string? markedEntries, string? candidateEntries)
    {
        if (string.IsNullOrEmpty(candidateEntries))
        {
            return markedEntries;
        }

        var pairs = new List<(long User, long Database)>();
        if (!string.IsNullOrEmpty(markedEntries))
        {
            using var marked = JsonDocument.Parse(markedEntries);
            foreach (var entry in marked.RootElement.EnumerateArray())
            {
                pairs.Add((entry.GetProperty("u").GetInt64(), entry.GetProperty("d").GetInt64()));
            }
        }

        var added = false;
        using var candidates = JsonDocument.Parse(candidateEntries);
        foreach (var entry in candidates.RootElement.EnumerateArray())
        {
            if (!entry.TryGetProperty("t", out var text) || !PgOwnStatement.IsServiceStatementText(text.GetString()))
            {
                continue;
            }

            var pair = (entry.GetProperty("u").GetInt64(), entry.GetProperty("d").GetInt64());
            if (!pairs.Contains(pair))
            {
                pairs.Add(pair);
                added = true;
            }
        }

        if (!added)
        {
            return markedEntries;
        }

        var json = new StringBuilder("[");
        for (var i = 0; i < pairs.Count; i++)
        {
            json.Append(i == 0 ? "" : ",")
                .Append("{\"u\":").Append(pairs[i].User.ToString(CultureInfo.InvariantCulture))
                .Append(",\"d\":").Append(pairs[i].Database.ToString(CultureInfo.InvariantCulture)).Append('}');
        }

        return json.Append(']').ToString();
    }

    /// <summary>
    /// The <c>{"u", "d"}</c> pairs of <paramref name="candidateEntries"/> without their text, bound by <see cref="UpsertSql"/> as <c>$6</c> (#7681): the login's
    /// entries still in <c>pg_stat_statements</c> unmarked, whether or not their text matched. NULL when none.
    /// </summary>
    public static string? CandidatePairs(string? candidateEntries)
    {
        if (string.IsNullOrEmpty(candidateEntries))
        {
            return null;
        }

        using var candidates = JsonDocument.Parse(candidateEntries);
        var json = new StringBuilder("[");
        var first = true;
        foreach (var entry in candidates.RootElement.EnumerateArray())
        {
            json.Append(first ? "" : ",")
                .Append("{\"u\":").Append(entry.GetProperty("u").GetInt64().ToString(CultureInfo.InvariantCulture))
                .Append(",\"d\":").Append(entry.GetProperty("d").GetInt64().ToString(CultureInfo.InvariantCulture)).Append('}');
            first = false;
        }

        return first ? null : json.Append(']').ToString();
    }

    /// <summary>
    /// The text fetch against the monitored server. <c>$1</c> caps rows. <c>showtext = true</c> is why this is separate from the
    /// every-minute <c>pg_statement_stats</c> query, which must keep passing <c>false</c>. Ordered by <c>total_exec_time</c> so a capped
    /// catalog keeps the queries that matter. <c>toplevel</c> is filtered, since nested statements share the parent's text.
    /// </summary>
    public static string FetchSql => AuroraFetchSql;

    /// <summary>
    /// Aurora's extended function (#2651). Deduplicated on <c>queryid</c> for the reason <see cref="VanillaFetchSql"/> gives:
    /// <c>aurora_stat_statements</c> keys on <c>(queryid, userid, dbid, toplevel)</c> like <c>pg_stat_statements</c>, so it duplicates and
    /// the upsert abandoned every batch on every Aurora server (#2284).
    /// </summary>
    public static readonly string AuroraFetchSql = @"
SELECT
    queryid,
    " + SensitiveTextCase + @",
    own_entries,
    candidate_entries
FROM
(
    " + /* DISTINCT ON, and it is not tidiness - see VanillaFetchSql for the full reasoning. One queryid comes
       back once per user and database that ran it, the upsert keys on (server_id, queryid), and it meets
       those duplicates as '21000: ON CONFLICT DO UPDATE command cannot affect row a second time'.

       That error aborts the STATEMENT, so the batch's non-duplicate rows are lost with it - a single
       repeated queryid stores nothing at all, not merely one row fewer. Measured on a test fleet of Aurora
       servers before this fix: every server failing, none succeeding, get_pg_top_queries returning
       query_text: null on every row.

       Any of the duplicates would do - the text is the normalized statement and is identical across them -
       so the costliest is taken, which is the same thing the outer ORDER BY is choosing for.

       #8665: this comment is a C# comment between two string pieces, not part of the SQL, because the SQL goes to
       every monitored server with each fetch and is kept in its statement statistics. */ @"
    SELECT DISTINCT ON (s.queryid)
        s.queryid AS queryid,
        s.query AS query_text,
        s.total_exec_time AS total_exec_time,
        " + OwnEntriesWindow + @",
        " + CandidateEntriesWindow + @"
    FROM {AURORA_SCHEMA}.aurora_stat_statements(true) AS s
    WHERE s.queryid IS NOT NULL
    AND   s.query IS NOT NULL
    AND   s.toplevel
    ORDER BY s.queryid, s.total_exec_time DESC
) AS d
ORDER BY d.total_exec_time DESC
LIMIT $1";

    /// <summary>
    /// The vanilla view, for every PostgreSQL that is not Aurora (#2651). Without it the table is never populated off Aurora, so
    /// <c>get_pg_top_queries</c> returns <c>query_text: null</c> on every row (while the field's documentation says null means "not captured yet") and
    /// <c>test_hypothetical_index</c> (#2612) cannot resolve a statement.
    /// Simpler than the Aurora arm: the two columns it needs are the two both sources have, so there is no NULL-filling and no ordinal to keep in step.
    /// </summary>
    public static readonly string VanillaFetchSql = @"
SELECT
    queryid,
    " + SensitiveTextCase + @",
    own_entries,
    candidate_entries
FROM
(
    " + /* DISTINCT ON, and it is not tidiness. pg_stat_statements keys on
       (queryid, userid, dbid, toplevel), so ONE queryid comes back once per user and database that ran
       it - and the upsert below keys on (server_id, queryid), which meets those duplicates as
       '21000: ON CONFLICT DO UPDATE command cannot affect row a second time' and abandons the whole
       batch. Measured: the first cut of this shipped without it and the refresh failed every cycle,
       logging and storing nothing, which is a quieter failure than it sounds because the caller
       deliberately treats a text-refresh error as non-fatal.

       Any of the duplicates would do - the text is the normalized statement and is identical across
       them - so the costliest is taken, which is the same thing the outer ORDER BY is choosing for.

       #8665: this comment is a C# comment between two string pieces, not part of the SQL, because the SQL goes to
       every monitored server with each fetch and is kept in its statement statistics. */ @"
    SELECT DISTINCT ON (s.queryid)
        s.queryid AS queryid,
        s.query AS query_text,
        s.{TOTAL_TIME} AS total_exec_time,
        " + OwnEntriesWindow + @",
        " + CandidateEntriesWindow + @"
    FROM {STATEMENTS_SCHEMA}.pg_stat_statements AS s
    WHERE s.queryid IS NOT NULL
    AND   s.query IS NOT NULL
    AND   {TOPLEVEL}
    ORDER BY s.queryid, s.{TOTAL_TIME} DESC
) AS d
ORDER BY d.total_exec_time DESC
LIMIT $1";

    /// <summary>
    /// The fetch for a target, by flavor. <c>toplevel</c> arrived in <c>pg_stat_statements</c> 1.9 (PostgreSQL 14). Before it every row is
    /// top level, so <c>true</c> is the predicate (else a 13 target fails).
    /// <para>#6143: the view and Aurora function are schema-qualified from <paramref name="schemas"/>, never by <c>public</c> or
    /// search_path, since a role with CREATE on <c>public</c> could shadow them. An unfound schema is <c>pg_catalog</c>.</para>
    /// </summary>
    public static string FetchSqlFor(bool isAurora, int postgresMajorVersion, CollectorContext schemas)
    {
        System.ArgumentNullException.ThrowIfNull(schemas);
        /* #6206: the view's columns follow the extension's catalog version (read with the schema lookup), so total_time
           stands in for total_exec_time below pg_stat_statements 1.8, and the server major only decides when the
           extension's version is unknown. */
        var layout = PgVersionSql.StatementsLayout.For(postgresMajorVersion, schemas.PgExtensionVersion("pg_stat_statements"));
        return isAurora
            ? AuroraFetchSql.Replace(
                "{AURORA_SCHEMA}", schemas.PgFunctionSchema("aurora_stat_statements"), System.StringComparison.Ordinal)
            : VanillaFetchSql
                .Replace("{STATEMENTS_SCHEMA}", schemas.PgExtensionSchema("pg_stat_statements"), System.StringComparison.Ordinal)
                .Replace(
                    "{TOPLEVEL}",
                    layout.HasToplevel ? "s.toplevel" : "true",
                    System.StringComparison.Ordinal)
                .Replace(
                    "{TOTAL_TIME}",
                    layout.HasExecTimeNames ? "total_exec_time" : "total_time",
                    System.StringComparison.Ordinal);
    }

    /// <summary>
    /// The <c>collect.collector_state</c> key (under <see cref="CollectorName"/>) that holds the naive-UTC time of a server's
    /// last successful text fetch (#8988), written by <see cref="WriteFetchAsync"/> in <see cref="MarkerFormat"/>.
    /// </summary>
    public const string FetchMarkerStateKey = "last_fetch";

    /// <summary>
    /// The <c>collect.collector_state</c> key (under <see cref="CollectorName"/>) that says every stored text row of a server was stamped with its
    /// statement fingerprint (#12181), written by <see cref="PgStatementTextStamp"/> in <see cref="MarkerFormat"/>. Key existence is the whole fact.
    /// </summary>
    public const string StoredTextStampedStateKey = "stored_text_stamped";

    /// <summary>
    /// The <c>collect.collector_state</c> key (under <see cref="CollectorName"/> and the fleet sentinel server id 0) that says the text table's indexes were rebuilt once
    /// after the stamp (#12193), written by <see cref="PgStatementTextIndexRebuild"/> in <see cref="MarkerFormat"/>. Key existence is the whole fact.
    /// </summary>
    public const string StoredTextIndexesRebuiltStateKey = "stored_text_indexes_rebuilt";

    /// <summary>
    /// The <c>collect.collector_state</c> key (under <see cref="CollectorName"/>) that says the fingerprint rollup rebuilt a server's hours that were built
    /// before its stored text was stamped (#12181), written by <see cref="PgStatementFingerprintHourlyBuilder"/>. Key existence is the whole fact.
    /// </summary>
    public const string RollupRepairedStateKey = "rollup_repaired";

    /// <summary>
    /// The <c>collect.collector_state</c> key (under <see cref="CollectorName"/>) that holds the oldest hour a server's repair pass has rebuilt so far
    /// (#12181), in <see cref="MarkerFormat"/>. The next tick continues below it, and the repair's end removes it.
    /// </summary>
    public const string RollupRepairCursorStateKey = "rollup_repair_cursor";

    /// <summary>
    /// The <c>collect.collector_state</c> key (under <see cref="CollectorName"/>) that holds the first hour of a server's built block as the tick read it where the
    /// repair started (#12215), in <see cref="MarkerFormat"/>. The repair floors at it. The first cursor's batch writes it, and the repair's end removes it.
    /// </summary>
    public const string RollupRepairFirstHourStateKey = "rollup_repair_first_hour";

    /// <summary>The round-trip format of the fetch marker: ISO 8601 with seven fractional digits and no zone, which the
    /// store's <c>::timestamp</c> cast reads back exactly.</summary>
    public const string MarkerFormat = "O";

    /// <summary>
    /// Whether this server is due a text fetch, asked of the STORE so a restart does not re-fetch the fleet and hosts agree.
    /// <para>Due with no marker and no rows, or when the last fetch is older than the interval. The last fetch is the marker
    /// (<see cref="FetchMarkerStateKey"/>), else the newest <c>last_seen</c> (#8988: unchanged rows are not restamped). <c>$2</c> is the
    /// caller's naive-UTC now less the interval, the same clock as the timestamps it writes.</para>
    /// </summary>
    public const string IsDueSql = @"SELECT COALESCE(
    COALESCE(
        (SELECT state_value::timestamp FROM collect.collector_state
         WHERE server_id = $1 AND collector_name = '" + CollectorName + "' AND state_key = '" + FetchMarkerStateKey + @"'),
        (SELECT max(last_seen) FROM collect.pg_statement_text WHERE server_id = $1)) < $2::timestamp,
    TRUE) AS is_due";

    /// <summary>Writes the fetch marker: <c>$1</c> server id, <c>$2</c> the marker text (<see cref="MarkerFormat"/>),
    /// <c>$3</c> the same time as <c>updated_at</c>.</summary>
    public const string MarkerUpsertSql = @"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, '" + CollectorName + "', '" + FetchMarkerStateKey + @"', $2, $3)
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    /// <summary>
    /// Stores one fetch (#8988): the batch upsert (<see cref="UpsertSql"/>), then the server's fetch marker, so a fetch whose upsert failed leaves the old marker
    /// and is retried. Returns the rows the upsert wrote, fewer than fetched when the guard skipped unchanged ones.
    /// </summary>
    public static async Task<int> WriteFetchAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<long> queryIds, IReadOnlyList<string> texts,
        IReadOnlyList<string?> ownEntries, IReadOnlyList<string?> candidates, DateTime naiveNow,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        System.ArgumentNullException.ThrowIfNull(postgres);

        var stamps = new DateTime[queryIds.Count];
        Array.Fill(stamps, naiveNow);

        int written;
        await using (var upsert = postgres.CreateCommand(UpsertSql))
        {
            upsert.CommandTimeout = commandTimeoutSeconds;
            upsert.Parameters.AddWithValue(Enumerable.Repeat(serverId, queryIds.Count).ToArray());
            upsert.Parameters.AddWithValue(queryIds.ToArray());
            upsert.Parameters.AddWithValue(texts.ToArray());
            upsert.Parameters.AddWithValue(stamps);
            upsert.Parameters.AddWithValue(ownEntries.ToArray());
            upsert.Parameters.AddWithValue(candidates.ToArray());
            written = await upsert.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var marker = postgres.CreateCommand(MarkerUpsertSql);
        marker.CommandTimeout = commandTimeoutSeconds;
        marker.Parameters.AddWithValue(serverId);
        marker.Parameters.AddWithValue(naiveNow.ToString(MarkerFormat, CultureInfo.InvariantCulture));
        marker.Parameters.AddWithValue(naiveNow);
        await marker.ExecuteNonQueryAsync(cancellationToken);
        return written;
    }

    /// <summary>
    /// Upserts a batch. <c>first_seen</c> is preserved: it is the one fact that survives a major-version re-key.
    /// <para><c>own_entries</c> (#7567) is the fetched list (<c>$5</c>) plus stored pairs still among this login's unmarked entries
    /// (<c>$6</c>,
    /// <see cref="CandidatePairs"/>, #7681), so a restart does not erase learned pairs. A reset pair drops out at the next fetch.
    /// <c>query_text</c> is advanced, since the text is not stable across versions.</para>
    /// <para>#8988: an unchanged row is not written (no HOT update is possible on <c>last_seen</c>), unless <c>last_seen</c> is older than
    /// <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> hours, well inside the prune horizon. The test sits in both the select
    /// filter and the conflict arm. Ordered by conflict key so concurrent upserts do not deadlock (#1801).</para>
    /// </summary>
    public static readonly string UpsertSql = @"INSERT INTO collect.pg_statement_text
    (server_id, queryid, query_text, first_seen, last_seen, own_entries, statement_fingerprint)
SELECT x.server_id, x.queryid, x.query_text, x.stamped, x.stamped, x.own_entries, x.statement_fingerprint
FROM (
    SELECT batch.server_id, batch.queryid, batch.query_text, batch.stamped,
           /* #12050 (V371): the sha256 of the text with comments removed, NULL for the withheld placeholder. A stored NULL on a real text is filled here by the next fetch. */
           " + PgStatementFingerprint.Expression("batch.query_text") + @" AS statement_fingerprint,
           (SELECT jsonb_agg(DISTINCT e.entry)
            FROM (SELECT jsonb_array_elements(batch.own_entries::jsonb) AS entry
                  UNION ALL
                  SELECT k.entry FROM jsonb_array_elements(stored.own_entries) AS k(entry)
                  WHERE batch.candidates::jsonb @> jsonb_build_array(k.entry)) AS e) AS own_entries,
           stored.queryid AS stored_queryid, stored.query_text AS stored_text,
           stored.own_entries AS stored_own_entries, stored.last_seen AS stored_last_seen,
           stored.statement_fingerprint AS stored_fingerprint
    FROM unnest($1::integer[], $2::bigint[], $3::text[], $4::timestamp[], $5::text[], $6::text[])
         AS batch(server_id, queryid, query_text, stamped, own_entries, candidates)
    LEFT JOIN collect.pg_statement_text AS stored
           ON stored.server_id = batch.server_id AND stored.queryid = batch.queryid
) AS x
WHERE x.stored_queryid IS NULL
   OR x.query_text IS DISTINCT FROM x.stored_text
   OR x.own_entries IS DISTINCT FROM x.stored_own_entries
   OR x.statement_fingerprint IS DISTINCT FROM x.stored_fingerprint
   OR x.stored_last_seen < x.stamped - " + PayloadDimensions.LastSeenRefreshGuardInterval + @"
ORDER BY server_id, queryid
ON CONFLICT (server_id, queryid) DO UPDATE SET
    query_text = EXCLUDED.query_text,
    own_entries = EXCLUDED.own_entries,
    statement_fingerprint = EXCLUDED.statement_fingerprint,
    last_seen = EXCLUDED.last_seen
WHERE EXCLUDED.last_seen >= pg_statement_text.last_seen
AND   (pg_statement_text.query_text IS DISTINCT FROM EXCLUDED.query_text
       OR pg_statement_text.own_entries IS DISTINCT FROM EXCLUDED.own_entries
       OR pg_statement_text.statement_fingerprint IS DISTINCT FROM EXCLUDED.statement_fingerprint
       OR pg_statement_text.last_seen < EXCLUDED.last_seen - " + PayloadDimensions.LastSeenRefreshGuardInterval + @")";

    /// <summary>
    /// Strips the <see cref="DateTimeKind"/> before binding to any <c>::timestamp</c> parameter here (#1969). Npgsql infers <c>timestamptz</c> from a Utc or Local Kind,
    /// PostgreSQL converts into the session zone on the way into a naive column, and the row lands at the wrong hour with no error, so text ages out ahead of its facts.
    /// </summary>
    public static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    /// <summary>
    /// Days of margin the prune adds past the fact-retention horizon, so text outlives the statistics rows that reference it. Strictly greater than zero for the
    /// reason <see cref="QueryStorePlanMap.MarginOrderingHolds"/> gives: text kept past its facts is dead bytes, but facts kept past their text resolve to nothing.
    /// </summary>
    public const int PruneMarginDays = 2;

    /// <summary>
    /// The collectors whose fact rows carry a <c>queryid</c> this table resolves to text. The prune horizon is the widest effective retention among them
    /// (<c>DarlingRetention.WidestEffectiveRetentionDays</c>), so a retention raised on any one keeps its text.
    /// </summary>
    public static readonly IReadOnlyList<string> ReferencingCollectors = new[]
    {
        "pg_statement_stats", "pg_kernel_stats", "pg_plan_capture", "pg_predicate_stats", "pg_session_states", "pg_wait_sampling",
    };

    /// <summary>
    /// Retires text whose statements have all aged out: an index range scan on <see cref="LastSeenColumn"/>, time-sliced like every sibling purge.
    /// Timestamp-driven and not an anti-join against <c>pg_statement_stats</c>, which is the cost this shape avoids: a fetch keeps <c>last_seen</c> within
    /// <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> hours of now for everything still in the target's view (#8988), so a statement that leaves it ages out on its own.
    /// </summary>
    public static string PruneSql(int chunkIntervalDays) =>
        "DELETE FROM collect.pg_statement_text WHERE " + LastSeenColumn + " < $1" +
        " AND " + LastSeenColumn + " >= (SELECT min(" + LastSeenColumn + ") FROM collect.pg_statement_text WHERE " +
        LastSeenColumn + " < $1)" +
        " AND " + LastSeenColumn + " < (SELECT min(" + LastSeenColumn + ") FROM collect.pg_statement_text WHERE " +
        LastSeenColumn + " < $1) + INTERVAL '" +
        chunkIntervalDays.ToString(CultureInfo.InvariantCulture) + " days'";
}
