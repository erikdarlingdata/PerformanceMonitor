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
/// The <c>(server_id, queryid) → statement text</c> store for PostgreSQL targets (#2219), so <c>get_pg_top_queries</c> returns something a human can read.
///
/// <para><c>pg_statement_stats</c> stores no text (<c>showtext</c> is a per-collection cost and the text is repetitive), and <c>queryid</c> is NOT stable across
/// a major version upgrade. Keying text on <c>(server_id, queryid)</c> preserves the OLD ids' text, which no on-demand fetch can recover: the live view lacks
/// the entry, and anything else may have reset <c>pg_stat_statements</c> (pganalyze calls <c>pg_stat_statements_reset()</c> on a size budget).</para>
///
/// <para>Written here and not by a collector: the collector framework writes append-only COPY into a hypertable per collection, which is the duplication being
/// avoided. This is an UPSERT of one row per statement, shaped like <see cref="QueryStorePlanMap"/>: a plain table, a bespoke write path, pruned on
/// <c>last_seen</c>. Being outside the catalog keeps it out of the generated-schema ladder diff.</para>
///
/// <para>Every fetch upserts the same rows, so the cadence only trades freshness against the <c>showtext</c> cost, and <see cref="IsDueSql"/> asks the STORE
/// when it last wrote, so a restart cannot re-fetch the fleet.</para>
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
    /// The window aggregate for entries the marker cannot name (#7681): a JSON array of <c>{"u", "d", "t": text}</c> over the entries of the fetching session's
    /// OWN role whose text lacks the marker, NULL when none. <c>pg_stat_statements</c> keeps the text of the call that created an entry, so an entry created by
    /// the service's old, unmarked statement never gets the marker, and <see cref="WithMatchedEntries"/> matches these texts against the statements the service sends.
    /// The role test keeps other logins' entries out of the transfer. A sensitive statement (<see cref="PgSensitiveStatementFilter"/>) is never a candidate,
    /// so its raw text does not cross the wire outside the filter that redacts <c>query_text</c> on the target.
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
    /// The text fetch, against the monitored PostgreSQL server. <c>$1</c> caps the rows.
    ///
    /// <para><c>showtext = true</c> is why this is separate from <c>pg_statement_stats</c>'s query, which passes <c>false</c> every minute and must keep doing so.
    /// Ordered by <c>total_exec_time</c> descending and capped, so a catalog over the cap keeps the text of the queries anyone would look at.</para>
    ///
    /// <para>Aliased explicitly: an unaliased expression is named after the function and the query is hard to debug in psql. <c>toplevel</c> is
    /// filtered rather than grouped, since a nested statement shares its parent's text and would only duplicate the row it upserts into.</para>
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
    /// The fetch for a target, by flavor.
    ///
    /// <para><c>toplevel</c> arrived in <c>pg_stat_statements</c> 1.9 (PostgreSQL 14). Before that every row IS top level, so <c>true</c> is the correct predicate
    /// (the guard <c>PgStatementStatsCollector</c> applies), and without it the query fails on a 13 target.</para>
    /// <para>#6143: the view and the Aurora function are named by the schema <paramref name="schemas"/> read on the connection that runs the fetch
    /// (<see cref="CollectorContext.PgExtensionSchema"/> and <see cref="CollectorContext.PgFunctionSchema"/>), never by <c>public</c> or search_path:
    /// a role with CREATE on <c>public</c> could put a same-named view or function there. A schema the host did not find is <c>pg_catalog</c>,
    /// where the read fails as a missing extension.</para>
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
    /// Whether this server is due a text fetch, asked of the STORE so a restart does not re-fetch the fleet and two hosts agree on when they last wrote.
    ///
    /// <para>True when the server has no marker and no rows (the first fetch), or its last fetch is older than the interval. The last fetch is the marker
    /// (<see cref="FetchMarkerStateKey"/>) when there is one (#8988: the upsert leaves an unchanged row's <c>last_seen</c> alone for up to
    /// <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> hours), else the newest <c>last_seen</c>, which an upgraded store holds until its first fetch.
    /// <c>$2</c> is the caller's naive-UTC now less the interval, passed in so the decision uses the same clock as the timestamps it writes.</para>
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
    /// Upserts a batch. <c>first_seen</c> is preserved on conflict: it is the one fact that survives a major-version re-key and cannot be recovered afterwards.
    ///
    /// <para><c>own_entries</c> (#7567) is the fetched list (<c>$5</c>, JSON text or NULL) plus every pair already stored that is still among this fetch's unmarked
    /// entries of the login (<c>$6</c>, <see cref="CandidatePairs"/>) (#7681). The shape registry is in process memory, so the first fetch after a restart cannot
    /// match the statement of a collector that has not run yet, and writing the fetched list alone would erase a pair an earlier fetch learned.
    /// A pair whose entry is gone (a reset) drops out at the next fetch.</para>
    ///
    /// <para><c>query_text</c> IS advanced on conflict: a <c>queryid</c> is derived from the parse tree, but its text is not guaranteed stable across versions,
    /// and the newer text matches the stats being collected now.</para>
    ///
    /// <para>An unchanged row is not written (#8988). <c>last_seen</c> is indexed twice, so no update of it can be HOT, and restamping every statement each hour
    /// rewrote the whole table and both indexes. A row is written only when its <c>query_text</c> or <c>own_entries</c> differs (<c>IS DISTINCT FROM</c>,
    /// <c>own_entries</c> as <c>jsonb</c>) or its <c>last_seen</c> is more than <see cref="PayloadDimensions.LastSeenRefreshGuardHours"/> hours behind the batch.
    /// The test sits twice: in the select list's filter, so an unchanged row takes no row lock, and in the conflict arm, for a concurrent writer that got there first.
    /// The prune horizon is at least 32 days (<see cref="PruneMarginDays"/> past the 30-day floor), far beyond this guard. The due check reads the fetch marker
    /// (<see cref="IsDueSql"/>), not <c>last_seen</c>.</para>
    ///
    /// <para>Ordered by the conflict key for the #1801 reason <see cref="QueryStorePlanMap.UpsertSql"/> gives: concurrent batch upserts that take row locks
    /// in different orders deadlock.</para>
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
