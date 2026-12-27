/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #12816: nine security checks of a PostgreSQL target, one row each, always all nine, so a missing check is a fault and never reads as OK.
/// Server-wide checks repeat in each database's run and the reader keeps one. The hba <c>options</c> column can hold an LDAP bind password and
/// an <c>error</c> can echo a token of the line, so neither leaves the server. No password hash is read.
/// </summary>
public sealed class PgSecurityChecksCollector : PostgresCollectorDefinitionBase<PgSecurityChecksCollector.Row>
{
    public static PgSecurityChecksCollector Instance { get; } = new();

    private PgSecurityChecksCollector()
    {
    }

    /// <param name="ItemCount">All found, NULL when the check could not be read or does not apply.</param>
    /// <param name="Items">JSON array, at most 50, worst first.</param>
    public readonly record struct Row(
        string DatabaseName, string CheckName, string Scope, string State, long? ItemCount, string? Items, string? Reason);

    /// <summary>Where the hba rules come from. A test replaces it with its own rows.</summary>
    internal const string HbaRulesSource =
        "SELECT * FROM pg_catalog.pg_hba_file_rules()";

    /// <summary>Where the sessions come from. A test replaces it to give its own sessions a remote address.</summary>
    internal const string SessionsSource = "pg_catalog.pg_stat_activity";

    public override string Name => "pg_security_checks";

    public override string TargetTable => "pg_security_checks";

    public override bool IsDarlingOnly => true;

    public override bool StaysPlainTable => true;

    /// <summary>Every PostgreSQL target, a standby too.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>The unencrypted sessions and the public schema are per database, and function grants are too.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion, HbaRulesSource));

    internal static string BuildQueryText(int postgresMajorVersion, string hbaRulesSource, string sessionsSource = SessionsSource)
    {
        /* The rules run inside query_to_xml behind a lazy CASE: EXECUTE is checked when a statement is planned. Hex keeps xml escaping out. */
        var inner = ("SELECT pg_catalog.encode(pg_catalog.convert_to(coalesce(jsonb_agg((to_jsonb(r) - 'options' - 'error') "
            + "|| jsonb_build_object('has_error', r.error IS NOT NULL)), '[]'::jsonb)::text, 'UTF8'), 'hex') AS j FROM (" + hbaRulesSource + ") AS r")
            .Replace("'", "''", StringComparison.Ordinal);

        /* pg_stat_gssapi is new in PostgreSQL 12. */
        var gss = postgresMajorVersion >= 12
            ? "AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_gssapi AS g WHERE g.pid = a.pid AND g.encrypted)"
            : "";

        /* server_access_logins: revoking the role from the login changes nothing while a group holds it, so the item names that group. */
        return $@"
WITH env AS (
    SELECT
        current_setting('server_version_num')::int / 10000 AS major,
        coalesce(pg_catalog.has_function_privilege(current_user, pg_catalog.to_regprocedure('pg_catalog.pg_hba_file_rules()'), 'EXECUTE'), false) AS hba_can,
        EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname IN ('rdsadmin', 'azuresu', 'azure_pg_admin', 'cloudsqladmin', 'alloydbadmin')) AS managed
),
hba_doc AS (
    SELECT CASE WHEN e.hba_can AND e.major >= 10
                THEN pg_catalog.convert_from(pg_catalog.decode((pg_catalog.xpath('/table/row/j/text()',
                         pg_catalog.query_to_xml('{inner}', false, false, '')))[1]::text, 'hex'), 'UTF8')::jsonb
           END AS doc
    FROM env AS e
),
rules AS (
    SELECT x.*,
           (x.type = 'local'
            OR coalesce(x.address IN ('samehost', 'localhost'), false)
            OR coalesce(x.address ~ '^127\.[0-9.]+$' AND x.netmask ~ '^255\.', false)
            OR coalesce(x.address = '::1' AND x.netmask = 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff', false)) AS near
    FROM hba_doc AS d,
         LATERAL jsonb_to_recordset(coalesce(d.doc, '[]'::jsonb)) AS x(
             line_number int, file_name text, type text, database jsonb, user_name jsonb, address text, netmask text, auth_method text, has_error boolean)
),
rule_hits AS (
    SELECT 'hba_no_password' AS check_name, CASE WHEN near THEN 1 ELSE 2 END AS severity, r.* FROM rules AS r WHERE auth_method = 'trust'
    UNION ALL
    SELECT 'hba_clear_password', CASE WHEN NOT near AND type IN ('host', 'hostnossl', 'hostnogssenc') THEN 2 ELSE 1 END, r.* FROM rules AS r WHERE auth_method = 'password'
    UNION ALL
    SELECT 'hba_md5', 1, r.* FROM rules AS r WHERE auth_method = 'md5'
    UNION ALL
    SELECT 'hba_errors', 1, r.* FROM rules AS r WHERE has_error
),
hits (check_name, severity, item, sort_key) AS (
    SELECT check_name, severity,
           CASE WHEN check_name = 'hba_errors' THEN jsonb_build_object('line', line_number, 'file', file_name)
                ELSE jsonb_build_object('line', line_number, 'file', file_name, 'type', type, 'database', database, 'user', user_name,
                                        'address', address, 'method', auth_method)
           END,
           coalesce(file_name, '') || ' ' || lpad(line_number::text, 9, '0')
    FROM rule_hits
    UNION ALL
    SELECT 'password_encryption', 2, NULL::jsonb, ''
    WHERE current_setting('password_encryption') <> 'scram-sha-256'
    UNION ALL
    SELECT 'unencrypted_sessions', 2,
           jsonb_build_object('user', u.usename, 'application', u.application_name, 'client_address', u.client, 'sessions', u.sessions),
           lpad((1000000000 - u.sessions)::text, 10, '0') || ' ' || coalesce(u.usename, '') || ' ' || coalesce(u.application_name, '') || ' ' || u.client
    FROM (
        SELECT a.usename::text AS usename, a.application_name, host(a.client_addr) AS client, count(*) AS sessions
        FROM {sessionsSource} AS a
        JOIN pg_catalog.pg_stat_ssl AS s ON s.pid = a.pid AND NOT s.ssl
        WHERE a.datname = current_database()
        AND   a.backend_type = 'client backend'
        AND   a.client_addr IS NOT NULL
        AND   NOT (a.client_addr <<= '127.0.0.0/8'::inet OR a.client_addr = '::1'::inet)
        /* The monitor's own sessions: same user, application and address. */
        AND   NOT EXISTS (SELECT 1 FROM {sessionsSource} AS me
                          WHERE me.pid = pg_catalog.pg_backend_pid() AND me.usename = a.usename
                          AND   me.application_name = a.application_name AND me.client_addr = a.client_addr)
        {gss}
        GROUP BY a.usename, a.application_name, a.client_addr
    ) AS u
    UNION ALL
    SELECT 'superuser_logins', 1, jsonb_build_object('role', r.rolname), r.rolname::text
    FROM pg_catalog.pg_roles AS r
    WHERE r.rolsuper AND r.rolcanlogin AND r.oid <> 10
    AND   r.rolname NOT IN ('rdsadmin', 'azuresu', 'azure_pg_admin', 'cloudsqladmin', 'cloudsqlagent', 'cloudsqlimportexport', 'cloudsqlreplica', 'alloydbadmin')
    UNION ALL
    SELECT 'server_access_logins', 1,
           jsonb_build_object('role', r.rolname, 'granted', g.rolname::text || CASE
               WHEN held.groups IS NULL THEN ''
               WHEN held.direct THEN ' directly and through ' || held.groups
               ELSE ' through ' || held.groups END),
           r.rolname::text || ' ' || g.rolname::text
    FROM pg_catalog.pg_roles AS r
    JOIN pg_catalog.pg_roles AS g ON g.rolname IN ('pg_read_server_files', 'pg_write_server_files', 'pg_execute_server_program')
    CROSS JOIN LATERAL
    (
        SELECT bool_or(am.member = r.oid) AS direct,
               string_agg(DISTINCT hr.rolname::text, ', ') FILTER (WHERE am.member <> r.oid) AS groups
        FROM pg_catalog.pg_auth_members AS am
        JOIN pg_catalog.pg_roles AS hr ON hr.oid = am.member
        WHERE am.roleid = g.oid AND pg_catalog.pg_has_role(r.oid, am.member, 'MEMBER')
    ) AS held
    WHERE r.rolcanlogin AND NOT r.rolsuper AND pg_catalog.pg_has_role(r.oid, g.oid, 'MEMBER')
    UNION ALL
    SELECT 'public_schema_create', 2, NULL::jsonb, ''
    FROM pg_catalog.pg_namespace AS n
    WHERE n.nspname = 'public'
    AND   EXISTS (SELECT 1 FROM pg_catalog.aclexplode(coalesce(n.nspacl, pg_catalog.acldefault('n', n.nspowner))) AS x
                  WHERE x.grantee = 0 AND x.privilege_type = 'CREATE')
),
ranked AS (
    SELECT h.*, row_number() OVER (PARTITION BY check_name ORDER BY severity DESC, sort_key) AS rn FROM hits AS h
),
found AS (
    SELECT check_name, max(severity) AS severity, count(*) AS item_count,
           coalesce(jsonb_agg(item ORDER BY rn) FILTER (WHERE rn <= 50 AND item IS NOT NULL), '[]'::jsonb) AS items
    FROM ranked
    GROUP BY check_name
),
checks AS (
    SELECT c.check_name, c.scope,
           CASE
               WHEN c.check_name LIKE 'hba\_%' AND e.major < 10 THEN 'pg_hba_file_rules needs PostgreSQL 10 or later.'
               WHEN c.check_name = 'server_access_logins' AND e.major < 11 THEN 'These roles need PostgreSQL 11 or later.'
           END AS not_applicable,
           CASE
               WHEN c.check_name LIKE 'hba\_%' AND NOT e.hba_can THEN
                   CASE WHEN e.managed THEN 'The provider manages these rules.'
                        ELSE 'Grant EXECUTE ON FUNCTION pg_catalog.pg_hba_file_rules() to the monitoring login in any monitored database.' END
               WHEN c.check_name = 'unencrypted_sessions' AND NOT pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'USAGE') THEN
                   'Grant pg_read_all_stats to the monitoring login.'
               /* One bad line makes a reload keep the old rules. */
               WHEN c.check_name IN ('hba_no_password', 'hba_clear_password', 'hba_md5')
                    AND EXISTS (SELECT 1 FROM rules WHERE has_error)
                    AND NOT EXISTS (SELECT 1 FROM hits AS h WHERE h.check_name = c.check_name) THEN
                   'pg_hba.conf has errors, so the rules in force are unknown.'
           END AS not_visible
    FROM env AS e
    CROSS JOIN (VALUES
        ('hba_no_password', 'server'), ('hba_clear_password', 'server'), ('hba_md5', 'server'), ('hba_errors', 'server'),
        ('password_encryption', 'server'), ('unencrypted_sessions', 'database'), ('superuser_logins', 'server'),
        ('server_access_logins', 'server'), ('public_schema_create', 'database')) AS c(check_name, scope)
)
SELECT
    current_database()::text AS database_name,
    c.check_name::text,
    c.scope::text,
    CASE
        WHEN c.not_applicable IS NOT NULL THEN 'not_applicable'
        WHEN c.not_visible IS NOT NULL THEN 'not_visible'
        WHEN f.severity = 2 THEN 'warning'
        WHEN f.severity = 1 THEN 'review'
        ELSE 'ok'
    END::text AS state,
    CASE WHEN c.not_applicable IS NULL AND c.not_visible IS NULL THEN coalesce(f.item_count, 0) END::bigint AS item_count,
    CASE WHEN c.not_applicable IS NULL AND c.not_visible IS NULL THEN coalesce(f.items, '[]'::jsonb)::text END AS items,
    coalesce(c.not_applicable, c.not_visible)::text AS reason
FROM checks AS c
LEFT JOIN found AS f ON f.check_name = c.check_name";
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("check_name", CollectorColumnType.Varchar),
        new CollectorColumn("scope", CollectorColumnType.Varchar),
        new CollectorColumn("state", CollectorColumnType.Varchar),
        new CollectorColumn("item_count", CollectorColumnType.BigInt),
        new CollectorColumn("items", CollectorColumnType.Varchar),
        new CollectorColumn("reason", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                reader.GetString(0), reader.GetString(1), reader.GetString(2), reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(writer);

        writer
            .Value(row.DatabaseName)
            .Value(row.CheckName)
            .Value(row.Scope)
            .Value(row.State)
            .Value(row.ItemCount)
            .Value(row.Items)
            .Value(row.Reason);
    }
}
