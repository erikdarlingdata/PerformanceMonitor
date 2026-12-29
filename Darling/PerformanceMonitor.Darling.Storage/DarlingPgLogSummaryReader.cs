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
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The exact-match filters the log events and their summary share (#12817). A null member does not filter.</summary>
public readonly record struct PgLogFilters(string? Database = null, string? User = null, string? Application = null, string? SqlState = null, string? Client = null)
{
    /// <summary>The <see cref="Client"/> value that keeps only events with no client address stored.</summary>
    public const string NoClient = "[none]";

    public bool Any => Database is not null || User is not null || Application is not null || SqlState is not null || Client is not null;

    /// <summary>Blank text is no filter. SQLSTATE codes are stored upper case.</summary>
    public static PgLogFilters From(string? database, string? user, string? application, string? sqlState, string? client = null) => new(
        Blank(database), Blank(user), Blank(application), Blank(sqlState)?.Trim().ToUpperInvariant(), Blank(client)?.Trim());

    private static string? Blank(string? text) => string.IsNullOrWhiteSpace(text) ? null : text;

    internal static void Add(NpgsqlParameterCollection parameters, string? value) =>
        parameters.Add(new NpgsqlParameter<string?> { TypedValue = value, NpgsqlDbType = NpgsqlDbType.Text });
}

/// <summary>
/// The summary of <c>collect.pg_log_events</c> for a window (#12817): events over time by family and the top lists, each over
/// DISTINCT events (the key <see cref="DarlingPgLogEventReader.EventsSql"/> dedupes on).
/// </summary>
public static class DarlingPgLogSummaryReader
{
    public sealed record Bucket(DateTime StartUtc, IReadOnlyDictionary<string, long> Families);
    public sealed record Family(string Name, long Count, DateTime First, DateTime Last);
    public sealed record ErrorGroup(string? SqlState, string ExampleMessage, long Count, DateTime First, DateTime Last, int Databases);
    public sealed record Named(string? Name, long Count, long Errors, DateTime? Last = null);
    public sealed record SignIn(string? User, string? Database, string? Client, long Count, DateTime First, DateTime Last);
    /// <summary>One group of lock wait events (#13193). The oids are set only when no table is named.</summary>
    /// <param name="Kind">The kind of object in PostgreSQL's words ("transaction", "tuple of relation"), never which one.</param>
    public sealed record LockWait(string? Relation, long Count, string? Mode = null, string? Kind = null, long? RelationOid = null, long? DatabaseOid = null, DateTime? Last = null)
    {
        /// <summary>The group in one line, for a surface with one cell for it.</summary>
        public string Describe()
        {
            if (Mode is null) return Relation ?? NotRecorded;
            var number = RelationOid is null ? string.Empty : FormattableString.Invariant($" {RelationOid} of database {DatabaseOid}");
            return $"{Mode} on {Kind}{number}{(Relation is null ? string.Empty : $", table {Relation}")}";
        }
    }

    public sealed record TempFile(string? Database, long Count, long Bytes, DateTime Last);
    public sealed record Autovacuum(long Runs, long DurationMs, long PagesRemoved);

    /// <summary>A top list and how many groups the window had; a count above the list's length means the list was cut.</summary>
    public sealed record TopList<T>(IReadOnlyList<T> Rows, int Total);

    public sealed record Summary(
        TimeSpan Step,
        IReadOnlyList<Bucket> Buckets,
        IReadOnlyList<Family> Families,
        TopList<ErrorGroup> Errors,
        TopList<Named> Applications,
        TopList<Named> Users,
        TopList<Named> Databases,
        TopList<SignIn> FailedSignIns,
        TopList<LockWait> LockWaits,
        TopList<TempFile> TempFiles,
        long Checkpoints,
        Autovacuum AutovacuumRuns)
    {
        /// <summary>No stored line of the window carries an error code and the server does not log in English, so an empty
        /// <see cref="FailedSignIns"/> says nothing.</summary>
        public bool SignInsNotCountable { get; init; }
    }

    /// <summary>What every surface shows for a missing value (#13181). The line can lack it, or the row can be older than its column.</summary>
    public const string NotRecorded = "not recorded";

    /// <summary>What every surface says when <see cref="Summary.SignInsNotCountable"/> is set.</summary>
    public const string SignInsNotCountableNote = "The log lines carry no error code, so failed sign-ins cannot be counted.";

    /* What PostgreSQL's authentication code writes with SQLSTATE 28P01 and 28000, for a line without a code. */
    private const string SignInMessagePattern =
        """^((("trust"|password|GSSAPI|SSPI|Ident|Peer|PAM|BSD|LDAP|certificate|RADIUS|OAuth bearer) )?authentication failed for user "|no pg_hba\.conf entry for |pg_hba\.conf rejects |role ".*" (does not exist|is not permitted to log in)|role with OID [0-9]+ does not exist|connection requires a valid client certificate|empty password returned by client|no PostgreSQL user name specified in startup packet)""";

    /* #13193: the parts of a lock wait line, "process N still waiting for MODE on OBJECT after N ms". What is left after the strip is the
       object's wording without its numbers. The table of a row lock is on the first context line, or on the
       second after PostgreSQL 19's own "waiting for" line. */
    private const string LockModePattern = "^process [0-9]+ [a-z ]+ ([A-Z][A-Za-z]*Lock) on ";
    private const string LockStripPattern =
        @"^process [0-9]+ [a-z ]+ [A-Z][A-Za-z]*Lock on |( by rearranging queue order)? after [0-9.]+ ms( at character [0-9]+)?$| [\[(]?-?[0-9]+([,/][0-9]+)*[\])]?";
    private const string LockRelationPattern = "relation ([0-9]{1,10} of database [0-9]{1,10}) ";
    private const string LockContextPattern = """(?n)\A(?:waiting for .+\n)?while (?:[a-z ]+ tuple \([0-9]+,[0-9]+\)|locking updated version \([0-9]+,[0-9]+\) of tuple) in relation "(.+)"$""";

    private static readonly int[] s_stepSeconds =
        { 1, 2, 3, 4, 5, 8, 10, 15, 20, 30, 40, 60, 90, 120, 180, 240, 300, 420, 600, 900, 1200, 1800, 2400, 3600, 5400, 7200, 10800 };

    /// <summary>The smallest step that draws the window in at most 120 steps (60 or more for windows of a minute up to two weeks).</summary>
    public static int StepSeconds(TimeSpan window)
    {
        foreach (var step in s_stepSeconds)
        {
            if (window.TotalSeconds / step <= 120) return step;
        }

        return s_stepSeconds[^1];
    }

    /* The distinct events are held once with short columns only; every group reads that. The message is read for the top error
       groups alone, by the key of one event each. The sort and group keys compare as COLLATE "C", which is much faster on a
       store with a language locale; the top lists still order ties by the store's own collation. */
    public static readonly string SummarySql = $$"""
        WITH distinct_events AS (
            SELECT DISTINCT ON (e.raw_line_hash COLLATE "C")
                e.raw_line_hash, e.collection_time, e.occurred_at, e.family COLLATE "C" AS family, e.sqlstate COLLATE "C" AS sqlstate, e.database_name COLLATE "C" AS database_name, e.user_name COLLATE "C" AS user_name, e.application_name COLLATE "C" AS application_name,
                COALESCE(e.relation_name, CASE WHEN e.family = 'lock_wait' THEN substring(e.context FROM '{{LockContextPattern}}') END) COLLATE "C" AS relation_name, e.statement_fingerprint COLLATE "C" AS statement_fingerprint, e.bytes, e.duration_ms, e.pages_removed,
                ({{DarlingPgLogEventReader.SeverityRankSql}}) >= 4 AS is_error,
                (COALESCE(e.sqlstate IN ('28P01', '28000'), false)
                 OR (e.sqlstate IS NULL AND e.severity = 'FATAL' AND e.message ~ '{{SignInMessagePattern}}')) AS is_signin,
                (e.family = 'checkpoint' AND e.message LIKE '%point complete%') AS checkpoint_done,
                CASE WHEN e.family = 'lock_wait' THEN substring(e.message FROM '{{LockModePattern}}') END COLLATE "C" AS lock_mode,
                CASE WHEN e.family = 'lock_wait' THEN regexp_replace(e.message, '{{LockStripPattern}}', '', 'g') END COLLATE "C" AS lock_object,
                CASE WHEN e.family = 'lock_wait' THEN substring(e.message FROM '{{LockRelationPattern}}') END COLLATE "C" AS lock_relation,
                e.client_address COLLATE "C" AS client_address
            FROM pg_log_events AS e
            WHERE e.server_id = $1
            AND   e.occurred_at > $2
            AND   e.occurred_at <= $3
            AND   e.collection_time >= $2
            AND   e.raw_line_hash IS NOT NULL
            AND   ($4::text IS NULL OR e.family = $4)
            AND   ($5::text IS NULL OR e.database_name = $5)
            AND   ($6::text IS NULL OR e.user_name = $6)
            AND   ($7::text IS NULL OR e.application_name = $7)
            AND   ($8::text IS NULL OR e.sqlstate = $8)
            AND   ($11::text IS NULL OR $11 = '{{PgLogFilters.NoClient}}' OR e.client_address = $11)
            ORDER BY e.raw_line_hash COLLATE "C", (e.client_address IS NULL), e.collection_time
        ),
        /* "No address" is decided after the dedupe: an event with one copy that has an address has one. */
        ev AS MATERIALIZED (
            SELECT d.*
            FROM distinct_events AS d
            WHERE $11 IS DISTINCT FROM '{{PgLogFilters.NoClient}}' OR d.client_address IS NULL
        ),
        cube AS MATERIALIZED (
            SELECT GREATEST(CEIL(EXTRACT(EPOCH FROM (occurred_at - $2::timestamp)) / $9)::int - 1, 0) AS bucket,
                   family, is_error, is_signin, sqlstate, database_name, user_name, application_name,
                   /* #12817: held for failed sign-ins only, so the other groups do not split by address. */
                   CASE WHEN is_signin THEN client_address END AS signin_client,
                   COUNT(*) AS n, MIN(occurred_at) AS first_at, MAX(occurred_at) AS last_at
            FROM ev
            GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
        ),
        errors AS (
            SELECT sqlstate, SUM(n)::bigint AS n, MIN(first_at) AS first_at, MAX(last_at) AS last_at,
                   COUNT(DISTINCT database_name)::int AS dbs, (COUNT(*) OVER ())::int AS total
            FROM cube
            WHERE is_error
            GROUP BY sqlstate
            ORDER BY SUM(n) DESC, sqlstate COLLATE "default"
            LIMIT $10
        ),
        error_events AS MATERIALIZED (
            SELECT sqlstate, occurred_at, raw_line_hash, collection_time FROM ev WHERE is_error
        )
        SELECT 'bucket' AS kind, family AS k1, NULL::text AS k2, bucket AS bucket, SUM(n)::bigint AS n, 0::bigint AS errors,
               NULL::timestamp AS first_at, NULL::timestamp AS last_at, 0 AS dbs, 0::bigint AS bytes, 0::bigint AS duration, 0::bigint AS pages, 0 AS total, NULL::text AS client
        FROM cube GROUP BY family, bucket
        UNION ALL
        SELECT 'family', family, NULL, 0, SUM(n)::bigint, 0, MIN(first_at), MAX(last_at), 0, 0, 0, 0, 0, NULL
        FROM cube GROUP BY family
        UNION ALL
        SELECT 'error', er.sqlstate, m.message, 0, er.n, 0, er.first_at, er.last_at, er.dbs, 0, 0, 0, er.total, NULL
        FROM errors AS er
        CROSS JOIN LATERAL (
            SELECT l.message
            FROM (SELECT x.raw_line_hash, x.collection_time FROM error_events AS x
                  WHERE x.sqlstate IS NOT DISTINCT FROM er.sqlstate
                  ORDER BY x.occurred_at DESC, x.raw_line_hash LIMIT 1) AS one
            JOIN pg_log_events AS l
              ON l.server_id = $1 AND l.collection_time = one.collection_time AND l.raw_line_hash = one.raw_line_hash
            LIMIT 1
        ) AS m
        UNION ALL
        (SELECT 'application', application_name, NULL, 0, SUM(n)::bigint, COALESCE(SUM(n) FILTER (WHERE is_error), 0)::bigint,
                NULL, MAX(last_at), 0, 0, 0, 0, (COUNT(*) OVER ())::int, NULL
         FROM cube GROUP BY application_name ORDER BY SUM(n) DESC, application_name COLLATE "default" LIMIT $10)
        UNION ALL
        (SELECT 'user', user_name, NULL, 0, SUM(n)::bigint, COALESCE(SUM(n) FILTER (WHERE is_error), 0)::bigint,
                NULL, MAX(last_at), 0, 0, 0, 0, (COUNT(*) OVER ())::int, NULL
         FROM cube GROUP BY user_name ORDER BY SUM(n) DESC, user_name COLLATE "default" LIMIT $10)
        UNION ALL
        (SELECT 'database', database_name, NULL, 0, SUM(n)::bigint, COALESCE(SUM(n) FILTER (WHERE is_error), 0)::bigint,
                NULL, MAX(last_at), 0, 0, 0, 0, (COUNT(*) OVER ())::int, NULL
         FROM cube GROUP BY database_name ORDER BY SUM(n) DESC, database_name COLLATE "default" LIMIT $10)
        UNION ALL
        (SELECT 'signin', user_name, database_name, 0, SUM(n)::bigint, 0, MIN(first_at), MAX(last_at), 0, 0, 0, 0, (COUNT(*) OVER ())::int, signin_client
         FROM cube WHERE is_signin GROUP BY user_name, database_name, signin_client
         ORDER BY SUM(n) DESC, user_name COLLATE "default", database_name COLLATE "default", signin_client LIMIT $10)
        UNION ALL
        /* k2 is the mode, client the kind of object, bytes and duration the relation's and its database's oid. */
        (SELECT 'lock', relation_name, lock_mode, 0, COUNT(*), 0, NULL, MAX(occurred_at), 0,
                split_part(lock_relation, ' ', 1)::bigint, split_part(lock_relation, ' ', 4)::bigint, 0, (COUNT(*) OVER ())::int, lock_kind
         FROM (SELECT relation_name, lock_mode, occurred_at,
                      CASE WHEN relation_name IS NULL AND lock_object ~ '^((extension|page|tuple) of )?relation of database$' THEN lock_relation END AS lock_relation,
                      CASE WHEN lock_mode IS NULL THEN NULL
                           ELSE CASE lock_object
                               WHEN 'relation of database' THEN 'relation'
                               WHEN 'extension of relation of database' THEN 'extension of relation'
                               WHEN 'page of relation of database' THEN 'page of relation'
                               WHEN 'tuple of relation of database' THEN 'tuple of relation'
                               WHEN 'transaction' THEN 'transaction'
                               WHEN 'virtual transaction' THEN 'virtual transaction'
                               WHEN 'speculative token of transaction' THEN 'speculative token'
                               WHEN 'object of class of database' THEN 'object'
                               WHEN 'user lock' THEN 'user lock'
                               WHEN 'advisory lock' THEN 'advisory lock'
                               WHEN 'remote transaction of subscription of database' THEN 'remote transaction'
                               WHEN 'pg_database.datfrozenxid of database' THEN 'pg_database.datfrozenxid'
                               ELSE 'another kind of object'
                           END
                      END AS lock_kind
               FROM ev WHERE family = 'lock_wait') AS w
         GROUP BY relation_name, lock_mode, lock_kind, lock_relation
         ORDER BY COUNT(*) DESC, relation_name COLLATE "default", lock_mode, lock_kind, lock_relation LIMIT $10)
        UNION ALL
        (SELECT 'temp', database_name, NULL, 0, COUNT(*), 0, NULL, MAX(occurred_at), 0, COALESCE(SUM(bytes), 0)::bigint, 0, 0,
                (COUNT(*) OVER ())::int, NULL
         FROM ev WHERE family = 'temp_file' GROUP BY statement_fingerprint, database_name
         ORDER BY COALESCE(SUM(bytes), 0) DESC, COUNT(*) DESC, statement_fingerprint COLLATE "default", database_name COLLATE "default" LIMIT $10)
        UNION ALL
        SELECT 'checkpoint', NULL, NULL, 0, COUNT(*) FILTER (WHERE checkpoint_done), 0, NULL, NULL, 0, 0, 0, 0, 0, NULL FROM ev
        UNION ALL
        SELECT 'autovacuum', NULL, NULL, 0, COUNT(*), 0, NULL, NULL, 0, 0,
               COALESCE(SUM(duration_ms), 0)::bigint, COALESCE(SUM(pages_removed), 0)::bigint, 0, NULL
        FROM ev WHERE family = 'autovacuum' AND relation_name IS NOT NULL
        UNION ALL
        /* One row when no line has a code and the server logs in another language than English. */
        SELECT 'uncoded', NULL, NULL, 0, 0, 0, NULL, NULL, 0, 0, 0, 0, 0, NULL
        WHERE EXISTS (SELECT 1 FROM ev)
        AND   NOT EXISTS (SELECT 1 FROM ev WHERE sqlstate IS NOT NULL)
        AND   (SELECT c.setting
               FROM pg_server_config AS c
               WHERE c.server_id = $1
               AND   c.collection_time = (SELECT max(x.collection_time) FROM pg_server_config AS x WHERE x.server_id = $1 AND x.collection_time <= $3)
               AND   c.name = 'lc_messages' AND c.database_name IS NULL AND c.role_name IS NULL
               LIMIT 1) !~* '^(en|c$|c\.|posix|$)'
        """;

    public static async Task<Summary> GetSummaryAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        string? family,
        PgLogFilters filters,
        int top,
        CancellationToken cancellationToken = default)
    {
        var step = StepSeconds(endUtc - startUtc);
        /* The window's events are sorted whole. At a small work_mem those sorts spill to disk, so this one read runs with 64 MB
           (raise-only, for the batch's own transaction). The rows are the batch's second result. */
        await using var batch = CollectionHealthRollupSupport.CreateWorkMemReadBatch(dataSource, SummarySql, StorageCommandDeadlines.McpReadSeconds);
        var command = batch.BatchCommands[^1];
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        PgLogFilters.Add(command.Parameters, family);
        PgLogFilters.Add(command.Parameters, filters.Database);
        PgLogFilters.Add(command.Parameters, filters.User);
        PgLogFilters.Add(command.Parameters, filters.Application);
        PgLogFilters.Add(command.Parameters, filters.SqlState);
        command.Parameters.AddWithValue((double)step);
        command.Parameters.AddWithValue(top);
        PgLogFilters.Add(command.Parameters, filters.Client);

        var bucketCount = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalSeconds / step));
        var buckets = new Dictionary<string, long>[bucketCount];
        for (var i = 0; i < bucketCount; i++) buckets[i] = new Dictionary<string, long>(StringComparer.Ordinal);

        var families = new List<Family>();
        var errors = new List<ErrorGroup>();
        var applications = new List<Named>();
        var users = new List<Named>();
        var databases = new List<Named>();
        var signIns = new List<SignIn>();
        var locks = new List<LockWait>();
        var temps = new List<TempFile>();
        var totals = new Dictionary<string, int>(StringComparer.Ordinal);
        var uncoded = false;
        long checkpoints = 0;
        var autovacuum = new Autovacuum(0, 0, 0);

        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        await reader.NextResultAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var kind = reader.GetString(0);
            var k1 = reader.IsDBNull(1) ? null : reader.GetString(1);
            var k2 = reader.IsDBNull(2) ? null : reader.GetString(2);
            var n = reader.GetInt64(4);
            var first = reader.IsDBNull(6) ? default : DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc);
            var last = reader.IsDBNull(7) ? default : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc);
            totals[kind] = reader.GetInt32(12);

            switch (kind)
            {
                case "bucket": buckets[Math.Min(reader.GetInt32(3), bucketCount - 1)][k1 ?? "other"] = n; break;
                case "family": families.Add(new Family(k1 ?? "other", n, first, last)); break;
                case "error":
                    /* The message is brought to this build's redaction rules on the way out, as the events read does. */
                    errors.Add(new ErrorGroup(k1, PerformanceMonitor.Collectors.PgLogTextRedactor.RedactMessage(k2 ?? string.Empty, sqlState: k1) ?? string.Empty,
                        n, first, last, reader.GetInt32(8)));
                    break;
                case "application": applications.Add(new Named(k1, n, reader.GetInt64(5), last)); break;
                case "user": users.Add(new Named(k1, n, reader.GetInt64(5), last)); break;
                case "database": databases.Add(new Named(k1, n, reader.GetInt64(5), last)); break;
                case "signin": signIns.Add(new SignIn(k1, k2, reader.IsDBNull(13) ? null : reader.GetString(13), n, first, last)); break;
                case "lock":
                    locks.Add(new LockWait(k1, n, k2, reader.IsDBNull(13) ? null : reader.GetString(13),
                        reader.IsDBNull(9) ? null : reader.GetInt64(9), reader.IsDBNull(10) ? null : reader.GetInt64(10), last));
                    break;
                case "temp": temps.Add(new TempFile(k1, n, reader.GetInt64(9), last)); break;
                case "checkpoint": checkpoints = n; break;
                case "uncoded": uncoded = true; break;
                default: autovacuum = new Autovacuum(n, reader.GetInt64(10), reader.GetInt64(11)); break;
            }
        }

        TopList<T> Cut<T>(string kind, IEnumerable<T> rows)
        {
            var list = rows.ToList();
            return new TopList<T>(list, totals.TryGetValue(kind, out var total) ? total : list.Count);
        }

        /* UNION ALL promises no order across its arms, so each list is ordered again here. */
        return new Summary(
            TimeSpan.FromSeconds(step),
            buckets.Select((b, i) => new Bucket(DateTime.SpecifyKind(startUtc.AddSeconds((double)i * step), DateTimeKind.Utc), b)).ToList(),
            families.OrderByDescending(f => f.Count).ThenBy(f => f.Name, StringComparer.Ordinal).ToList(),
            Cut("error", errors.OrderByDescending(x => x.Count).ThenBy(x => x.SqlState, StringComparer.Ordinal)),
            Cut("application", applications.OrderByDescending(x => x.Count).ThenBy(x => x.Name, StringComparer.Ordinal)),
            Cut("user", users.OrderByDescending(x => x.Count).ThenBy(x => x.Name, StringComparer.Ordinal)),
            Cut("database", databases.OrderByDescending(x => x.Count).ThenBy(x => x.Name, StringComparer.Ordinal)),
            Cut("signin", signIns.OrderByDescending(x => x.Count).ThenBy(x => x.User, StringComparer.Ordinal)),
            Cut("lock", locks.OrderByDescending(x => x.Count).ThenBy(x => x.Relation, StringComparer.Ordinal)
                .ThenBy(x => x.Mode, StringComparer.Ordinal).ThenBy(x => x.Kind, StringComparer.Ordinal).ThenBy(x => x.DatabaseOid).ThenBy(x => x.RelationOid)),
            Cut("temp", temps.OrderByDescending(x => x.Bytes).ThenByDescending(x => x.Count)),
            checkpoints,
            autovacuum)
        {
            SignInsNotCountable = uncoded && signIns.Count == 0,
        };
    }
}
