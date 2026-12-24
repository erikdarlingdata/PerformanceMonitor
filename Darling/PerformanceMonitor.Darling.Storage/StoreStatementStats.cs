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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The store's own per-statement timings (#3899): <c>pg_stat_statements</c> and the reader functions the least-privilege roles call,
/// split by role. Runtime setup, not a migration: <see cref="EnsureAsync"/> runs at every start and hourly, and an unavailable
/// module is left in a named state (#3817, #3913).
/// <para>A SECURITY DEFINER function, because granting <c>pg_read_all_stats</c> would also expose every session's query text. It shows
/// text only for normalized DML (<see cref="ReadableStatementPattern"/>, #3915) that <see cref="SensitiveStatementPattern"/> does not
/// name.</para>
/// <para>Secrets: utility statements keep their literals, including passwords, so the conf turns <c>track_utility</c> off and the reader
/// and
/// scrub guard stores that track them anyway. The pattern holds no backslash and every reader pins <c>standard_conforming_strings</c>,
/// because a caller's <c>SET</c> would otherwise disable a backslash pattern at call time (#3904).</para>
/// </summary>
public static class StoreStatementStats
{
    /// <summary>The extension, and the library the conf's v13 block preloads.</summary>
    public const string ExtensionName = "pg_stat_statements";

    /// <summary>The reader function's name, created in the <c>config</c> schema.</summary>
    public const string FunctionName = "store_statement_stats";

    /// <summary>The companion reader for <c>pg_stat_statements_info</c>: when the counters were last reset and
    /// how many eviction passes the module has run since, the two facts that say what window the ranking
    /// covers.</summary>
    public const string InfoFunctionName = "store_statement_stats_info";

    /// <summary>
    /// The reader the store's statement history snapshots from (#9410): the rows of <see cref="FunctionName"/> without text, plus the four
    /// write counters. It is a new function because <c>CREATE OR REPLACE</c> cannot change result columns, and an older build keeps calling the old one.
    /// </summary>
    public const string WriteCounterFunctionName = "store_statement_stats_v2";

    /// <summary>
    /// The text reader (#12866): the rows of the query ids it is given, with their text under <see cref="FunctionName"/>'s rules, so the
    /// rules run on the statements a tool shows. The calls and time tell a top-level run of a statement from a nested one.
    /// </summary>
    public const string TextFunctionName = "store_statement_texts";

    /// <summary>The oldest extension version the reader can serve. 1.8 (PostgreSQL 13) renamed <c>total_time</c>
    /// to <c>total_exec_time</c> and added the plan-time columns the reader selects. <c>pg_upgrade</c> never
    /// updates an extension, so a store upgraded from PostgreSQL 12 can still carry 1.7; it is reported as
    /// <see cref="SetupOutcome.Outdated"/> rather than failing the function batch on every pass.</summary>
    public static readonly Version MinimumReaderVersion = new(1, 8);

    /// <summary>The version that added <c>pg_stat_statements_info</c>. On 1.8 the info reader answers nulls,
    /// so the ranking still works and the reset stamp reads as unknown.</summary>
    public static readonly Version InfoViewVersion = new(1, 9);

    /// <summary>
    /// The only statements whose TEXT the reader returns (#3915): normalized DML, after leading whitespace and parentheses. A statement
    /// that opens with a comment is withheld, since a pattern cannot follow nested comments (#3920). An allowlist because a blocklist
    /// misses comment-split role DDL, DO-body connection strings and oddly named secrets. No backslash, so it is setting-independent.
    /// </summary>
    public const string ReadableStatementPattern =
        "^[[:space:](]*(select|insert|update|delete|merge|with|values|table)[[:>:]]";

    /// <summary>
    /// A SELECT ... INTO, which is <c>CREATE TABLE AS</c>: before PostgreSQL 16 pg_stat_statements records it as a utility statement
    /// with its constants as typed (measured on 18: <c>SELECT $1 AS pw INTO TEMP t</c>). The reader withholds a SELECT- or WITH-led
    /// statement naming <c>INTO</c> on a server older than 16, which also withholds <c>WITH ... INSERT INTO</c> there. Timings still rank.
    /// </summary>
    public const string SelectIntoPattern =
        "^[[:space:](]*(select|with)[[:>:]].*[[:<:]]into[[:>:]]";

    /// <summary>What the reader returns in place of a statement it does not show.</summary>
    public const string WithheldText = "<text withheld: not a normalized SELECT, INSERT, UPDATE, DELETE or MERGE>";

    /// <summary>What pg_stat_statements itself shows in place of a statement's text when the reader's definer
    /// may not read it. Passed through as it is, never as <see cref="WithheldText"/>, so the tool can count those
    /// rows and name the grant that shows them.</summary>
    public const string InsufficientPrivilegeText = "<insufficient privilege>";

    /// <summary>
    /// The statements whose text can carry a credential, as a case-insensitive PostgreSQL regular expression. The SCRUB removes these from the
    /// view, and the reader uses it as a second guard beside <see cref="ReadableStatementPattern"/> for DML whose comments carry one
    /// (pg_stat_statements keeps comments verbatim). It is <see cref="PgSensitiveStatementFilter.SensitiveStatementPattern"/>, shared with
    /// <c>PgStatementText</c> and <c>PgBlockingCollector</c> so the store and collectors agree (#4348).
    /// </summary>
    public const string SensitiveStatementPattern = PerformanceMonitor.Collectors.PgSensitiveStatementFilter.SensitiveStatementPattern;

    /// <summary>What <see cref="EnsureAsync"/> found and did. An unexpected failure is not an outcome: it
    /// throws, and the store-object convergence runner that calls this tallies and logs it (#3817).</summary>
    public enum SetupOutcome
    {
        /// <summary>Extension, reader functions and grants in place, and the library is loaded.</summary>
        Ready,

        /// <summary>Extension and functions in place, but the library is not loaded: the preload is
        /// restart-only, so the store needs a restart before the view answers.</summary>
        NotPreloaded,

        /// <summary>This PostgreSQL installation does not ship the module.</summary>
        NotAvailable,

        /// <summary>The extension is not installed and this role cannot install it: the module is untrusted, so
        /// <c>CREATE EXTENSION</c> needs a superuser. A store the product does not manage lands here until its
        /// operator creates the extension; the next pass then builds the rest.</summary>
        NotPermitted,

        /// <summary>The installed extension is older than <see cref="MinimumReaderVersion"/>, so the readers are
        /// not built. <c>ALTER EXTENSION pg_stat_statements UPDATE</c>, run by a superuser, is the fix; the next
        /// pass then builds them.</summary>
        Outdated,
    }

    /// <summary>
    /// Whether the module ships and is installed, whether this role can install, scrub or read all text, whether the library is loaded and
    /// utility tracking is on. "Loaded" comes from <c>pg_settings</c>, which any role can read. <c>shared_preload_libraries</c> needs
    /// <c>pg_read_all_settings</c>, and a <c>CASE</c> does not protect the read from the planner (#3904).
    /// </summary>
    public const string ProbeSql = @"
SELECT
    EXISTS
    (
        SELECT 1
        FROM pg_catalog.pg_available_extensions
        WHERE name = 'pg_stat_statements'
    ) AS available,
    EXISTS
    (
        SELECT 1
        FROM pg_catalog.pg_extension
        WHERE extname = 'pg_stat_statements'
    ) AS installed,
    COALESCE((SELECT r.rolsuper FROM pg_catalog.pg_roles AS r WHERE r.rolname = current_user), false) AS superuser,
    pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'USAGE') AS reads_all_stats,
    EXISTS
    (
        SELECT 1
        FROM pg_catalog.pg_settings
        WHERE name = 'pg_stat_statements.max'
    ) AS loaded,
    (
        SELECT s.setting
        FROM pg_catalog.pg_settings AS s
        WHERE s.name = 'pg_stat_statements.track_utility'
    ) AS track_utility";

    /// <summary>Created in <c>public</c>, the extension's documented home. Left alone when it already exists
    /// anywhere: <see cref="ExtensionSql"/> finds it wherever an operator put it.</summary>
    public const string CreateExtensionSql = "CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public";

    /// <summary>The schema the extension lives in and its installed version, or no row when it is not
    /// installed.</summary>
    public const string ExtensionSql = @"
SELECT
    n.nspname,
    e.extversion
FROM pg_catalog.pg_extension AS e
JOIN pg_catalog.pg_namespace AS n
  ON n.oid = e.extnamespace
WHERE e.extname = 'pg_stat_statements'";

    /// <summary>
    /// The reader function (#3899) and its <see cref="InfoFunctionName"/> companion, each with the mandatory <c>REVOKE ... FROM PUBLIC</c>,
    /// since new functions are executable by PUBLIC. Definer-safe: pinned <c>search_path</c> and <c>standard_conforming_strings</c>,
    /// no dynamic SQL, no parameters. Every row is returned, but TEXT only for normalized DML that
    /// <see cref="SensitiveStatementPattern"/> does not name, else <see cref="WithheldText"/>. Dollar-quote tags are chosen so no schema
    /// name can close a body early.
    /// <para><paramref name="withInfoView"/> is false on extension 1.8, which has no <c>pg_stat_statements_info</c>.</para>
    /// </summary>
    public static string BuildFunctionSql(string configSchema, string extensionSchema, bool withInfoView = true)
    {
        var config = QuoteIdentifier(configSchema);
        var extension = QuoteIdentifier(extensionSchema);
        var infoBody = withInfoView
            ? $@"    SELECT
        i.stats_reset,
        i.dealloc
    FROM {extension}.pg_stat_statements_info AS i;"
            : @"    SELECT
        NULL::timestamp with time zone,
        NULL::bigint;";
        var readerBody = $@"    SELECT
        COALESCE(r.rolname::text, s.userid::text),
        s.queryid,
        s.calls,
        s.total_exec_time,
        s.mean_exec_time,
        s.max_exec_time,
        s.total_plan_time,
        s.rows,
        s.shared_blks_hit,
        s.shared_blks_read,
        s.temp_blks_written,
        {TextRuleSql()}
    FROM {extension}.pg_stat_statements AS s
    LEFT JOIN pg_catalog.pg_roles AS r
      ON r.oid = s.userid
    WHERE s.dbid =
    (
        SELECT d.oid
        FROM pg_catalog.pg_database AS d
        WHERE d.datname = pg_catalog.current_database()
    );";
        var tag = DollarTag("fn", readerBody, infoBody);

        return $@"
CREATE OR REPLACE FUNCTION {config}.{FunctionName}()
RETURNS TABLE
(
    role_name text,
    queryid bigint,
    calls bigint,
    total_exec_ms double precision,
    mean_exec_ms double precision,
    max_exec_ms double precision,
    total_plan_ms double precision,
    rows_returned bigint,
    shared_blks_hit bigint,
    shared_blks_read bigint,
    temp_blks_written bigint,
    query text
)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET standard_conforming_strings = on
AS {tag}
{readerBody}
{tag};
REVOKE ALL ON FUNCTION {config}.{FunctionName}() FROM PUBLIC;

CREATE OR REPLACE FUNCTION {config}.{InfoFunctionName}()
RETURNS TABLE
(
    stats_reset timestamp with time zone,
    dealloc bigint
)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET standard_conforming_strings = on
AS {tag}
{infoBody}
{tag};
REVOKE ALL ON FUNCTION {config}.{InfoFunctionName}() FROM PUBLIC;";
    }

    /// <summary>The text of one <c>pg_stat_statements</c> row (<c>s</c>) as a reader returns it: both text readers use this one rule.</summary>
    private static string TextRuleSql() => $@"CASE
            WHEN s.query IS NULL THEN NULL
            WHEN s.query = {QuoteLiteral(InsufficientPrivilegeText)} THEN s.query
            WHEN s.query ~* {QuoteLiteral(ReadableStatementPattern)}
             AND s.query !~* {RegexOperand(SensitiveStatementPattern)}
             AND NOT (pg_catalog.current_setting('server_version_num')::integer < 160000
                      AND s.query ~* {QuoteLiteral(SelectIntoPattern)}) THEN s.query
            ELSE {QuoteLiteral(WithheldText)}
        END";

    /// <summary>
    /// The text reader (<see cref="TextFunctionName"/>, #12866), built with the same guards as <see cref="BuildFunctionSql"/>. The id
    /// filter is a WHERE clause, so the text rules run on the wanted rows only.
    /// </summary>
    public static string BuildTextFunctionSql(string configSchema, string extensionSchema)
    {
        var config = QuoteIdentifier(configSchema);
        var extension = QuoteIdentifier(extensionSchema);
        var readerBody = $@"    SELECT
        COALESCE(r.rolname::text, s.userid::text),
        s.queryid,
        s.calls,
        s.total_exec_time,
        {TextRuleSql()}
    FROM {extension}.pg_stat_statements AS s
    LEFT JOIN pg_catalog.pg_roles AS r
      ON r.oid = s.userid
    WHERE s.dbid =
    (
        SELECT d.oid
        FROM pg_catalog.pg_database AS d
        WHERE d.datname = pg_catalog.current_database()
    )
    AND   s.queryid = ANY($1);";
        var tag = DollarTag("fn", readerBody);

        return $@"
CREATE OR REPLACE FUNCTION {config}.{TextFunctionName}(bigint[])
RETURNS TABLE
(
    role_name text,
    queryid bigint,
    calls bigint,
    total_exec_ms double precision,
    query text
)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET standard_conforming_strings = on
AS {tag}
{readerBody}
{tag};
REVOKE ALL ON FUNCTION {config}.{TextFunctionName}(bigint[]) FROM PUBLIC;";
    }

    /// <summary>
    /// The write-counter reader (<see cref="WriteCounterFunctionName"/>, #9410), built with the same guards as <see cref="BuildFunctionSql"/>.
    /// It returns no statement text, so it needs no text filter.
    /// </summary>
    public static string BuildWriteCounterFunctionSql(string configSchema, string extensionSchema)
    {
        var config = QuoteIdentifier(configSchema);
        var extension = QuoteIdentifier(extensionSchema);
        var readerBody = $@"    SELECT
        COALESCE(r.rolname::text, s.userid::text),
        s.queryid,
        s.calls,
        s.total_exec_time,
        s.max_exec_time,
        s.rows,
        s.shared_blks_hit,
        s.shared_blks_read,
        s.temp_blks_written,
        s.shared_blks_dirtied,
        s.shared_blks_written,
        s.wal_fpi,
        s.wal_bytes
    FROM {extension}.pg_stat_statements AS s
    LEFT JOIN pg_catalog.pg_roles AS r
      ON r.oid = s.userid
    WHERE s.dbid =
    (
        SELECT d.oid
        FROM pg_catalog.pg_database AS d
        WHERE d.datname = pg_catalog.current_database()
    );";
        var tag = DollarTag("fn", readerBody);

        return $@"
CREATE OR REPLACE FUNCTION {config}.{WriteCounterFunctionName}()
RETURNS TABLE
(
    role_name text,
    queryid bigint,
    calls bigint,
    total_exec_ms double precision,
    max_exec_ms double precision,
    rows_returned bigint,
    shared_blks_hit bigint,
    shared_blks_read bigint,
    temp_blks_written bigint,
    shared_blks_dirtied bigint,
    shared_blks_written bigint,
    wal_fpi bigint,
    wal_bytes numeric
)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET standard_conforming_strings = on
AS {tag}
{readerBody}
{tag};
REVOKE ALL ON FUNCTION {config}.{WriteCounterFunctionName}() FROM PUBLIC;";
    }

    /// <summary>
    /// <c>GRANT EXECUTE</c> on the reader functions to each of <paramref name="roles"/> that EXISTS. A BYO store has no <c>mcp</c> role and may
    /// have renamed the others, so a missing role is skipped and does not fail the grant for the rest.
    /// </summary>
    public static string BuildGrantSql(string configSchema, IReadOnlyList<string> roles)
    {
        return BuildGrantSqlCore(configSchema, roles);
    }

    /// <summary>
    /// Takes from PUBLIC the SELECT the extension's install script gives on its views and EXECUTE on the functions behind them (#5654), so a
    /// login that holds nothing else (an external alert source login) cannot read every role's statement statistics, then gives the same
    /// to <c>pg_read_all_stats</c>, which <c>pg_monitor</c> includes. The readers are SECURITY DEFINER and unaffected. A role that may not revoke
    /// or grant (not the extension's owner) gets a server warning and changes nothing.
    /// </summary>
    public static string BuildRevokePublicSql(string extensionSchema, bool withInfoView)
    {
        var schema = "\"" + extensionSchema.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
        var sql = $@"
REVOKE SELECT ON {schema}.pg_stat_statements FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION {schema}.pg_stat_statements(boolean) FROM PUBLIC;
GRANT SELECT ON {schema}.pg_stat_statements TO pg_read_all_stats;
GRANT EXECUTE ON FUNCTION {schema}.pg_stat_statements(boolean) TO pg_read_all_stats;";
        return withInfoView
            ? sql + $@"
REVOKE SELECT ON {schema}.pg_stat_statements_info FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION {schema}.pg_stat_statements_info() FROM PUBLIC;
GRANT SELECT ON {schema}.pg_stat_statements_info TO pg_read_all_stats;
GRANT EXECUTE ON FUNCTION {schema}.pg_stat_statements_info() TO pg_read_all_stats;"
            : sql;
    }

    /// <summary>
    /// The warning the service logs, and <c>tools/provision-roles.sql</c> raises, when PUBLIC still reads <c>pg_stat_statements</c> after the
    /// revoke (#5654). A <c>pg_catalog.format</c> string: the extension's schema, its owner twice, then the statements that owner runs.
    /// </summary>
    public const string PublicReadsWarningFormat =
        "Statement statistics: PUBLIC can still read %s.pg_stat_statements, so every login that may connect to this database reads the statement statistics of every role, the external alert source logins included. Only the owner of the extension, %s, or a superuser can revoke that. Have %s run, in this database: %s";

    /// <summary>
    /// One row about the extension's grants (#5654), or none when it is not installed. <c>may_change</c>: this role may REVOKE and GRANT on
    /// the view (others get an ERROR). <c>warning</c> is filled when PUBLIC still holds rights on a view or function. $1 is the config
    /// schema. Objects are found in <c>pg_class</c>, not <c>to_regclass</c>, which needs USAGE on the schema.
    /// </summary>
    public const string PublicReadsSql = @"
WITH ext AS
(
    SELECT
        n.nspname,
        e.extowner,
        e.extnamespace,
        (
            SELECT c.oid
            FROM pg_catalog.pg_class AS c
            WHERE c.relnamespace = e.extnamespace
            AND   c.relname OPERATOR(pg_catalog.=) 'pg_stat_statements'
        ) AS view_oid,
        (
            SELECT c.oid
            FROM pg_catalog.pg_class AS c
            WHERE c.relnamespace = e.extnamespace
            AND   c.relname OPERATOR(pg_catalog.=) 'pg_stat_statements_info'
        ) AS info_oid
    FROM pg_catalog.pg_extension AS e
    JOIN pg_catalog.pg_namespace AS n
      ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_stat_statements'
),
facts AS
(
    SELECT
        ext.*,
        (SELECT c.relowner FROM pg_catalog.pg_class AS c WHERE c.oid = ext.view_oid) AS view_owner,
        (
            SELECT pg_catalog.string_agg(pg_catalog.quote_ident(r.rolname), ', ' ORDER BY r.rolname)
            FROM pg_catalog.pg_roles AS r
            WHERE NOT r.rolsuper
            AND   r.oid IS DISTINCT FROM (SELECT c.relowner FROM pg_catalog.pg_class AS c WHERE c.oid = ext.view_oid)
            AND   r.oid IN
                  (
                      SELECT c.relowner
                      FROM pg_catalog.pg_class AS c
                      JOIN pg_catalog.pg_namespace AS cn
                        ON cn.oid = c.relnamespace
                      WHERE cn.nspname OPERATOR(pg_catalog.=) $1::text
                      AND   c.relname OPERATOR(pg_catalog.=) 'config_monitored_servers'
                      UNION ALL
                      SELECT p.proowner
                      FROM pg_catalog.pg_proc AS p
                      JOIN pg_catalog.pg_namespace AS pn
                        ON pn.oid = p.pronamespace
                      WHERE pn.nspname OPERATOR(pg_catalog.=) $1::text
                      AND   p.proname IN ('store_statement_stats', 'store_statement_stats_info')
                  )
        ) AS owners,
        (
            EXISTS
            (
                SELECT 1
                FROM pg_catalog.pg_class AS c
                CROSS JOIN LATERAL pg_catalog.aclexplode(COALESCE(c.relacl, pg_catalog.acldefault('r', c.relowner))) AS a
                WHERE c.oid IN (ext.view_oid, ext.info_oid)
                AND   a.grantee = 0
                AND   a.privilege_type = 'SELECT'
            )
            OR EXISTS
            (
                SELECT 1
                FROM pg_catalog.pg_proc AS p
                CROSS JOIN LATERAL pg_catalog.aclexplode(COALESCE(p.proacl, pg_catalog.acldefault('f', p.proowner))) AS a
                WHERE p.pronamespace = ext.extnamespace
                AND   p.proname IN ('pg_stat_statements', 'pg_stat_statements_info')
                AND   a.grantee = 0
                AND   a.privilege_type = 'EXECUTE'
            )
        ) AS public_reads
    FROM ext
),
built AS
(
    SELECT
        f.*,
        'pg_read_all_stats' || COALESCE(', ' || f.owners, '') AS grantees
    FROM facts AS f
),
statements AS
(
    SELECT
        b.*,
        pg_catalog.format('REVOKE SELECT ON %1$I.pg_stat_statements FROM PUBLIC; REVOKE EXECUTE ON FUNCTION %1$I.pg_stat_statements(boolean) FROM PUBLIC; GRANT SELECT ON %1$I.pg_stat_statements TO %2$s; GRANT EXECUTE ON FUNCTION %1$I.pg_stat_statements(boolean) TO %2$s;', b.nspname, b.grantees)
        || CASE
               WHEN b.info_oid IS NULL THEN ''
               ELSE pg_catalog.format(' REVOKE SELECT ON %1$I.pg_stat_statements_info FROM PUBLIC; REVOKE EXECUTE ON FUNCTION %1$I.pg_stat_statements_info() FROM PUBLIC; GRANT SELECT ON %1$I.pg_stat_statements_info TO %2$s; GRANT EXECUTE ON FUNCTION %1$I.pg_stat_statements_info() TO %2$s;', b.nspname, b.grantees)
           END AS sql_text
    FROM built AS b
)
SELECT
    COALESCE((SELECT r.rolsuper FROM pg_catalog.pg_roles AS r WHERE r.rolname OPERATOR(pg_catalog.=) current_user), false)
        OR (s.view_owner IS NOT NULL AND pg_catalog.pg_has_role(current_user, s.view_owner, 'USAGE')) AS may_change,
    s.sql_text,
    CASE
        WHEN s.public_reads THEN pg_catalog.format(
            '" + PublicReadsWarningFormat + @"',
            pg_catalog.quote_ident(s.nspname),
            pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(s.extowner)),
            pg_catalog.quote_ident(pg_catalog.pg_get_userbyid(s.extowner)),
            s.sql_text)
    END AS warning
FROM statements AS s
WHERE s.view_oid IS NOT NULL";

    private static string BuildGrantSqlCore(string configSchema, IReadOnlyList<string> roles)
    {
        if (roles is null)
        {
            throw new ArgumentNullException(nameof(roles));
        }

        var array = string.Join(", ", roles.Select(QuoteLiteral));
        var body = $@"
DECLARE
    grantee text;
BEGIN
    FOREACH grantee IN ARRAY ARRAY[{array}]::text[]
    LOOP
        IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = grantee)
        AND pg_catalog.has_schema_privilege(grantee, {QuoteLiteral(configSchema)}, 'USAGE') THEN
            EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION %I.{FunctionName}() TO %I', {QuoteLiteral(configSchema)}, grantee);
            EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION %I.{InfoFunctionName}() TO %I', {QuoteLiteral(configSchema)}, grantee);
            EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION %I.{WriteCounterFunctionName}() TO %I', {QuoteLiteral(configSchema)}, grantee);
            EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION %I.{TextFunctionName}(bigint[]) TO %I', {QuoteLiteral(configSchema)}, grantee);
        END IF;
    END LOOP;
END
";
        var tag = DollarTag("do", body);
        return $@"
DO {tag}{body}{tag};";
    }

    /// <summary>
    /// Removes this database's statements that <see cref="SensitiveStatementPattern"/> names from the view and returns how many went: the
    /// scrub behind <c>track_utility = off</c>, for a store that tracks utility statements anyway. Scoped to the CURRENT database, so a
    /// superuser login on a shared cluster never resets another database's entries. An entry whose query id is 0 is left alone, because a
    /// reset with query id 0 means "every statement of that role". Needs the library loaded and the right to call <c>pg_stat_statements_reset</c>.
    /// </summary>
    public static string BuildScrubSql(string extensionSchema)
    {
        var extension = QuoteIdentifier(extensionSchema);
        return $@"
SELECT pg_catalog.count(*)
FROM
(
    SELECT {extension}.pg_stat_statements_reset(s.userid, s.dbid, s.queryid)
    FROM {extension}.pg_stat_statements AS s
    WHERE s.dbid =
    (
        SELECT d.oid
        FROM pg_catalog.pg_database AS d
        WHERE d.datname = pg_catalog.current_database()
    )
    AND   s.queryid <> 0
    AND   s.query ~* {QuoteLiteral(SensitiveStatementPattern)}
) AS scrubbed";
    }

    /// <summary>The scrub, as it runs against the default <c>public</c> install.</summary>
    public static readonly string ScrubSql = BuildScrubSql("public");

    /// <summary>
    /// Whether an <c>extversion</c> string is at least <paramref name="minimum"/>. A version that does not parse (a development build's suffix)
    /// counts as current, since refusing to build the readers over a spelling is the worse failure.
    /// </summary>
    public static bool ExtensionVersionAtLeast(string? extensionVersion, Version minimum)
    {
        ArgumentNullException.ThrowIfNull(minimum);
        return !Version.TryParse(extensionVersion, out var version) || version >= minimum;
    }

    /// <summary>
    /// Creates the extension, reader functions and grants, and scrubs sensitive statements once the library is loaded. Idempotent. Steady
    /// states log at Debug, and the utility-tracking Warning is written once per process. An unexpected failure THROWS for the
    /// convergence runner to log.
    /// </summary>
    public static async Task<SetupOutcome> EnsureAsync(
        NpgsqlConnection connection,
        string configSchema,
        IReadOnlyList<string> readerRoles,
        ILogger? logger,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        bool available;
        bool installed;
        bool superuser;
        bool readsAllStats;
        bool loaded;
        string? trackUtility;
        await using (var probe = new NpgsqlCommand(ProbeSql, connection) { CommandTimeout = SetupTimeoutSeconds })
        await using (var reader = await probe.ExecuteReaderAsync(cancellationToken))
        {
            await reader.ReadAsync(cancellationToken);
            available = reader.GetBoolean(0);
            installed = reader.GetBoolean(1);
            superuser = reader.GetBoolean(2);
            readsAllStats = reader.GetBoolean(3);
            loaded = reader.GetBoolean(4);
            trackUtility = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
        }

        if (!available)
        {
            logger?.LogDebug("Statement statistics: this PostgreSQL installation does not ship {Extension}.", ExtensionName);
            return SetupOutcome.NotAvailable;
        }

        if (!installed)
        {
            if (!superuser)
            {
                logger?.LogDebug("Statement statistics: {Extension} is not installed and this role is not a superuser, so it cannot install it.", ExtensionName);
                return SetupOutcome.NotPermitted;
            }

            await using var create = new NpgsqlCommand(CreateExtensionSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await create.ExecuteNonQueryAsync(cancellationToken);
            logger?.LogInformation("Statement statistics: created the {Extension} extension.", ExtensionName);
        }

        string extensionSchema;
        string? extensionVersion;
        await using (var extension = new NpgsqlCommand(ExtensionSql, connection) { CommandTimeout = SetupTimeoutSeconds })
        await using (var reader = await extension.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                throw new InvalidOperationException($"{ExtensionName} is not in pg_extension after CREATE EXTENSION.");
            }

            extensionSchema = reader.GetString(0);
            extensionVersion = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1);
        }

        if (!ExtensionVersionAtLeast(extensionVersion, MinimumReaderVersion))
        {
            logger?.LogDebug(
                "Statement statistics: {Extension} {Version} is older than {Minimum}, the oldest version the store's reader can serve; ALTER EXTENSION pg_stat_statements UPDATE, run by a superuser, lets the next pass build it.",
                ExtensionName, extensionVersion, MinimumReaderVersion);
            return SetupOutcome.Outdated;
        }

        var withInfoView = ExtensionVersionAtLeast(extensionVersion, InfoViewVersion);
        await using (var function = new NpgsqlCommand(BuildFunctionSql(configSchema, extensionSchema, withInfoView), connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            await function.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var writeCounters = new NpgsqlCommand(BuildWriteCounterFunctionSql(configSchema, extensionSchema), connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            await writeCounters.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var texts = new NpgsqlCommand(BuildTextFunctionSql(configSchema, extensionSchema), connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            await texts.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var grant = new NpgsqlCommand(BuildGrantSql(configSchema, readerRoles), connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            await grant.ExecuteNonQueryAsync(cancellationToken);
        }

        await RevokeFromPublicAsync(connection, configSchema, logger, cancellationToken);

        if (!loaded)
        {
            logger?.LogDebug(
                "Statement statistics: {Extension} is installed but not loaded; it loads on the store's next restart once it is in shared_preload_libraries.",
                ExtensionName);
            return SetupOutcome.NotPreloaded;
        }

        if (string.Equals(trackUtility, "on", StringComparison.OrdinalIgnoreCase))
        {
            WarnUtilityTracking(logger, superuser);
        }

        /* Only a superuser may call pg_stat_statements_reset by default. Skipping it for anyone else loses no
           protection on the read path, because the reader function withholds their text on its own. */
        if (superuser)
        {
            await using var scrub = new NpgsqlCommand(BuildScrubSql(extensionSchema), connection) { CommandTimeout = SetupTimeoutSeconds };
            var scrubbed = Convert.ToInt64(await scrub.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
            if (scrubbed > 0)
            {
                logger?.LogWarning(
                    "Statement statistics: removed {Count} statement(s) from {Extension} in this database whose text can carry a credential (role, user-mapping, subscription or server DDL, or a PASSWORD literal). The module records them only while pg_stat_statements.track_utility is on.",
                    scrubbed, ExtensionName);
            }
        }

        if (!superuser && !readsAllStats)
        {
            logger?.LogDebug(
                "Statement statistics: the reader functions run as this role, which is neither a superuser nor a member of pg_read_all_stats, so other roles' statement text reads <insufficient privilege>. Granting pg_read_all_stats to it shows that text, and also lets this login read every session's query text on the cluster.");
        }

        logger?.LogDebug("Statement statistics ready: {Extension} is loaded and {Schema}.{Function}() is granted to the reader roles.", ExtensionName, configSchema, FunctionName);
        return SetupOutcome.Ready;
    }

    /// <summary>
    /// Takes <c>pg_stat_statements</c> from PUBLIC (#5654) when this role may (<see cref="PublicReadsSql"/>) and grants it to
    /// <c>pg_read_all_stats</c> and each non-superuser store owner so the reader functions keep reading it. Then rereads the grants and, when
    /// PUBLIC still holds them (the extension belongs to a superuser and this role is not one), logs a warning once per process naming the
    /// extension's owner and the statements it runs.
    /// </summary>
    private static async Task RevokeFromPublicAsync(NpgsqlConnection connection, string configSchema, ILogger? logger, CancellationToken cancellationToken)
    {
        var (mayChange, statements, _) = await ReadPublicReadsAsync(connection, configSchema, cancellationToken);
        if (mayChange && statements is not null)
        {
            await using var revoke = new NpgsqlCommand(statements, connection) { CommandTimeout = SetupTimeoutSeconds };
            await revoke.ExecuteNonQueryAsync(cancellationToken);
        }

        var (_, _, warning) = await ReadPublicReadsAsync(connection, configSchema, cancellationToken);
        if (warning is null)
        {
            return;
        }

        if (Interlocked.Exchange(ref s_publicReadsWarned, 1) != 0)
        {
            logger?.LogDebug("Statement statistics: PUBLIC can still read pg_stat_statements on this store.");
            return;
        }

        logger?.LogWarning("{Warning}", warning);
    }

    private static async Task<(bool MayChange, string? Statements, string? Warning)> ReadPublicReadsAsync(
        NpgsqlConnection connection, string configSchema, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(PublicReadsSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        command.Parameters.AddWithValue(configSchema);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (false, null, null);
        }

        return (
            reader.GetBoolean(0),
            await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1),
            await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2));
    }

    /* Once per process, like the utility-tracking warning: the hourly pass would otherwise repeat it all day. */
    private static int s_publicReadsWarned;

    /// <summary>Re-arms the once-per-process PUBLIC-reads warning, for the test that asserts it.</summary>
    internal static void ResetPublicReadsWarning() => Interlocked.Exchange(ref s_publicReadsWarned, 0);

    /// <summary>Per-statement budget for the setup steps: catalog DDL and a scan of at most
    /// <c>pg_stat_statements.max</c> entries, so generous rather than tight.</summary>
    public const int SetupTimeoutSeconds = 60;

    /// <summary>
    /// A statement's text as one line: comments removed, whitespace collapsed, cut at <paramref name="maxLength"/> with "...". Quoted
    /// literals are copied untouched. PostgreSQL 18's IN-list marker comment is kept, else the list reads as one element. Callers run this
    /// BEFORE masking literals, because apostrophes in comments would make a mask swallow SQL.
    /// </summary>
    public static string CompactStatementText(string? text, int maxLength)
    {
        if (string.IsNullOrEmpty(text))
        {
            return "";
        }

        var builder = new StringBuilder(Math.Min(text.Length, maxLength));
        var inQuote = false;
        var pendingSpace = false;
        for (var i = 0; i < text.Length; i++)
        {
            var c = text[i];
            if (inQuote)
            {
                builder.Append(c);
                inQuote = c != '\'';
                continue;
            }

            if (c == '-' && i + 1 < text.Length && text[i + 1] == '-')
            {
                var newline = text.IndexOf('\n', i);
                i = newline < 0 ? text.Length : newline;
                pendingSpace = true;
                continue;
            }

            if (c == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                if (string.CompareOrdinal(text, i, InListMarker, 0, InListMarker.Length) == 0)
                {
                    if (pendingSpace && builder.Length > 0)
                    {
                        builder.Append(' ');
                    }

                    pendingSpace = false;
                    builder.Append(InListMarker);
                    i += InListMarker.Length - 1;
                    if (builder.Length > maxLength)
                    {
                        break;
                    }

                    continue;
                }

                var close = text.IndexOf("*/", i + 2, StringComparison.Ordinal);
                i = close < 0 ? text.Length : close + 1;
                pendingSpace = true;
                continue;
            }

            if (char.IsWhiteSpace(c))
            {
                pendingSpace = true;
                continue;
            }

            if (pendingSpace && builder.Length > 0)
            {
                builder.Append(' ');
            }

            pendingSpace = false;
            builder.Append(c);
            inQuote = c == '\'';
            if (builder.Length > maxLength)
            {
                break;
            }
        }

        return builder.Length > maxLength
            ? builder.ToString(0, maxLength).TrimEnd() + "..."
            : builder.ToString();
    }

    /// <summary>PostgreSQL 18's marker for a squashed constant list in normalized text.</summary>
    private const string InListMarker = PgLogTextRedactor.NormalizedInListMarker;

    /* Once per process: a store that tracks utility statements is told at its first pass, not every hour. */
    private static int s_utilityTrackingWarned;

    /// <summary>Re-arms the once-per-process utility-tracking warning, for the test that asserts it.</summary>
    internal static void ResetUtilityTrackingWarning() => Interlocked.Exchange(ref s_utilityTrackingWarned, 0);

    private static void WarnUtilityTracking(ILogger? logger, bool superuser)
    {
        if (Interlocked.Exchange(ref s_utilityTrackingWarned, 1) != 0)
        {
            logger?.LogDebug("Statement statistics: pg_stat_statements.track_utility is still on for this store.");
            return;
        }

        logger?.LogWarning(
            "Statement statistics: pg_stat_statements.track_utility is on for this store, so utility statements are recorded with their literals as typed, role DDL's PASSWORD literal among them. The store's reader refuses those statements{Scrub}, but any other role that can read pg_stat_statements on this cluster sees them. Set pg_stat_statements.track_utility = off in postgresql.conf (a managed store's v13 block does) and reload; this is logged once per service start.",
            superuser ? " and this service removes them on each pass" : "");
    }

    /// <summary>
    /// A dollar-quote tag (<c>$fn$</c>, then <c>$fn1$</c>, ...) that occurs in none of <paramref name="bodies"/>, so an interpolated schema or
    /// role name can never close a body early and run the rest as the definer (#3915). Quoting an identifier protects its double quotes, not a dollar sequence.
    /// </summary>
    private static string DollarTag(string stem, params string[] bodies)
    {
        for (var n = 0; ; n++)
        {
            var tag = n == 0 ? $"${stem}$" : $"${stem}{n.ToString(CultureInfo.InvariantCulture)}$";
            if (!bodies.Any(body => body.Contains(tag, StringComparison.Ordinal)))
            {
                return tag;
            }
        }
    }

    private static string QuoteIdentifier(string identifier)
    {
        if (string.IsNullOrEmpty(identifier))
        {
            throw new ArgumentException("An identifier is required.", nameof(identifier));
        }

        return "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    }

    /// <summary>
    /// A regular expression as the right-hand side of <c>~*</c> / <c>!~*</c> in DDL, hex-encoded and decoded by the server (an InitPlan, once per
    /// call). The reader function is a utility statement and pg_stat_statements records its body as typed while <c>track_utility</c> is on, so a
    /// body carrying the pattern as a literal was named by the pattern it carries, and every pass re-created, recorded and removed the function (#5320).
    /// Hex digits spell none of the filter's words, and the decoded expression is byte-identical to the shared one.
    /// </summary>
    private static string RegexOperand(string pattern) =>
        $"(SELECT pg_catalog.convert_from(pg_catalog.decode('{Convert.ToHexStringLower(Encoding.UTF8.GetBytes(pattern))}', 'hex'), 'UTF8'))";

    private static string QuoteLiteral(string value)
    {
        var builder = new StringBuilder(value.Length + 2);
        builder.Append('\'');
        builder.Append(value.Replace("'", "''", StringComparison.Ordinal));
        builder.Append('\'');
        return builder.ToString();
    }
}
