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
/// The store's own per-statement timings (#3899): <c>pg_stat_statements</c> in the store's database and the reader functions the
/// least-privilege roles call to rank them, split by the role that ran each statement. On a managed or compose store <c>viewer</c> is the
/// web viewer, remote read-only seats and custom-alert rule evaluation, <c>mcp</c> is MCP tools, <c>admin</c> is the local Viewer, and the
/// owner is collection, maintenance and alerting. A bring-your-own store without a web or MCP login of its own (#3914) counts all of it
/// under the owner.
///
/// <para>Runtime setup, not a migration, like <see cref="TimescaleSupport"/>: the store works with or without the module, so nothing
/// bumps the schema version. <see cref="EnsureAsync"/> is a convergence step (#3817) that runs at every start and on the hourly tick, on
/// every store shape (#3913). A store that cannot have the module is left in a named state that <c>get_store_query_stats</c> reports
/// with its remedy.</para>
///
/// <para>Why a SECURITY DEFINER function: the view shows the TEXT only to superusers, <c>pg_read_all_stats</c> members, or the role that
/// ran it, and granting <c>pg_read_all_stats</c> would also expose every session's query text in <c>pg_stat_activity</c>. The function
/// returns this database's statements and shows text only for normalized DML (<see cref="ReadableStatementPattern"/>, #3915) that
/// <see cref="SensitiveStatementPattern"/> does not name. The definer needs the text itself, since an owner that is neither a superuser nor a
/// <c>pg_read_all_stats</c> member reads other roles' rows as <c>&lt;insufficient privilege&gt;</c>. The #3334 resolve function is the
/// precedent for the shape.</para>
///
/// <para>Secrets: the module records a utility statement's literals as typed (measured on 18.4 / 1.12), so an
/// <c>ALTER ROLE ... PASSWORD '...'</c> is kept verbatim. The conf's v13 block sets <c>pg_stat_statements.track_utility = off</c>. Two
/// guards cover a store that tracks them anyway: the reader shows only normalized DML text (everything else reads as
/// <see cref="WithheldText"/>), and every pass that may reset entries removes those <see cref="SensitiveStatementPattern"/> names. The
/// pattern holds no backslash and both functions pin <c>standard_conforming_strings</c>, because a string-body SQL function is parsed
/// at CALL time under the caller's settings and a backslash pattern was switched off by one <c>SET</c> from any grantee (#3904).</para>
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

    /// <summary>The oldest extension version the reader can serve. 1.8 (PostgreSQL 13) renamed <c>total_time</c>
    /// to <c>total_exec_time</c> and added the plan-time columns the reader selects. <c>pg_upgrade</c> never
    /// updates an extension, so a store upgraded from PostgreSQL 12 can still carry 1.7; it is reported as
    /// <see cref="SetupOutcome.Outdated"/> rather than failing the function batch on every pass.</summary>
    public static readonly Version MinimumReaderVersion = new(1, 8);

    /// <summary>The version that added <c>pg_stat_statements_info</c>. On 1.8 the info reader answers nulls,
    /// so the ranking still works and the reset stamp reads as unknown.</summary>
    public static readonly Version InfoViewVersion = new(1, 9);

    /// <summary>
    /// The only statements whose TEXT the reader returns (#3915): normalized DML, after any leading whitespace and parentheses a SELECT,
    /// INSERT, UPDATE, DELETE, MERGE, WITH, VALUES or TABLE, where pg_stat_statements has replaced every constant with <c>$n</c>. A statement
    /// that OPENS with a comment is not shown: a comment-aware pattern read a DML keyword inside the comment and could not follow nested block
    /// comments (#3920). Every other statement keeps its timings and reads as <see cref="WithheldText"/>. An allowlist because a blocklist
    /// missed comment-split role DDL (<c>ALTER/**/ROLE</c>), connection strings in a DO body, and secret settings not called "password" (#3915).
    /// No backslash, so it means the same under either <c>standard_conforming_strings</c> setting.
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
    /// Whether the module ships with this installation, whether the extension is installed, whether this role is a superuser (needed to
    /// install it and to scrub) or can read every role's statement text, whether the library is loaded, and whether utility statements are tracked.
    ///
    /// <para>"Loaded" is read from <c>pg_settings</c>: the module's own settings appear there only once the library is loaded (measured on
    /// 18.4), and that works for any role. Reading <c>shared_preload_libraries</c> needs <c>pg_read_all_settings</c>, and a <c>CASE</c> does not
    /// protect it, because the planner evaluates it while estimating <c>unnest</c>'s rows (#3904).</para>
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
    /// The reader function (#3899) and its <see cref="InfoFunctionName"/> companion, each with the mandatory <c>REVOKE ... FROM PUBLIC</c>
    /// (a new function is executable by PUBLIC by default). Definer-safe: owned by whoever runs it, <c>search_path</c> pinned to
    /// <c>pg_catalog, pg_temp</c> with every other reference schema-qualified, <c>standard_conforming_strings</c> pinned on (the body is parsed
    /// at call time), no dynamic SQL, no parameters. Scoped to the current database. EVERY row is returned so every statement's timings rank, but
    /// TEXT only for normalized DML (<see cref="ReadableStatementPattern"/>) that <see cref="SensitiveStatementPattern"/> does not name, else
    /// <see cref="WithheldText"/>. A NULL text stays NULL, and a dropped role is kept under its oid. The dollar-quote tags are chosen so no
    /// schema name can close a body early.
    ///
    /// <para><paramref name="withInfoView"/> is false on extension 1.8, which has no <c>pg_stat_statements_info</c>: the info reader then answers
    /// nulls, and the next pass after <c>ALTER EXTENSION ... UPDATE</c> replaces it. <c>total_plan_ms</c> is zero unless
    /// <c>pg_stat_statements.track_planning</c> is on, which the store leaves at its default.</para>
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
        CASE
            WHEN s.query IS NULL THEN NULL
            WHEN s.query = {QuoteLiteral(InsufficientPrivilegeText)} THEN s.query
            WHEN s.query ~* {QuoteLiteral(ReadableStatementPattern)}
             AND s.query !~* {RegexOperand(SensitiveStatementPattern)}
             AND NOT (pg_catalog.current_setting('server_version_num')::integer < 160000
                      AND s.query ~* {QuoteLiteral(SelectIntoPattern)}) THEN s.query
            ELSE {QuoteLiteral(WithheldText)}
        END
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
    /// One row about the extension's grants (#5654), or no row when it is not installed. <c>may_change</c>: this role may revoke and grant on
    /// the view (a superuser, or a role with the view owner's privileges), since any other role gets an ERROR from REVOKE when it holds nothing
    /// on the view. <c>statements</c>: the revoke from PUBLIC and the grants to <c>pg_read_all_stats</c> and to every store owner that is not a
    /// superuser and does not own the view (the owner of <c>config.config_monitored_servers</c> and of the reader functions). <c>warning</c>:
    /// <see cref="PublicReadsWarningFormat"/> filled in when PUBLIC still holds SELECT on either view or EXECUTE on either function, else NULL.
    /// $1 is the config schema. Objects are found by name in <c>pg_class</c>, not <c>to_regclass</c>, which needs USAGE on the schema.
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
    /// Creates the extension (when the installation ships it and this role may), the reader functions and their grants, and scrubs sensitive
    /// statements once the library is loaded. Idempotent, a convergence step that runs at every start and, on a TimescaleDB store, on the hourly
    /// tick. Steady states log at Debug so the hourly pass does not repeat a line all day, and <c>get_store_query_stats</c> says which state a store
    /// is in. The one Warning a steady state earns, utility tracking left on, is written once per process. An unexpected failure THROWS for the
    /// convergence runner to tally and log.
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
    /// A statement's text as one line: comments removed, whitespace collapsed, cut at <paramref name="maxLength"/> with "..." when longer. A
    /// single-quoted literal is copied through untouched, so a <c>--</c> inside one survives. The one comment KEPT is PostgreSQL 18's normalized
    /// IN-list marker (<c>IN ($1 /*, ... */)</c>, measured on 18.4), since stripping it leaves <c>IN ($1 )</c>, which reads as a one-element list.
    ///
    /// <para>Shared by <c>get_store_query_stats</c>' preview and the store log's slow-statement entries (<see cref="StoreLogClassifier"/>), which
    /// run this BEFORE masking literals: the product's SQL comments carry apostrophes, and a literal mask run first would swallow the SQL
    /// between one apostrophe and the next quote.</para>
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
