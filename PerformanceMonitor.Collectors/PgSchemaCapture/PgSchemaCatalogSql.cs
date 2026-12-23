/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #12809: the catalog reads. Each statement returns the fields of <see cref="PgSchemaObject"/> in order, and its batch pins the
/// session settings that change catalog text (search_path, time zone, date style and the like), so no caller's session changes a hash.
/// </summary>
public static class PgSchemaCatalogSql
{
    /// <summary>Every object of the connected database with its hash and a NULL definition.</summary>
    public static string DatabaseHashes(int majorVersion) =>
        Batch(majorVersion, Relations(rows: ""), Hashes(
            RelationBody(majorVersion), IndexBody(""), ConstraintBody(""), TriggerBody(""), FunctionBody(majorVersion, "")));

    /// <summary>The objects of one kind whose oid is in <c>@oids</c> (<c>bigint[]</c>), with hash and definition.</summary>
    public static string DatabaseDefinitions(int majorVersion, string kind)
    {
        return kind switch
        {
            "table" => RelationDefinitions("r"),
            "partitioned_table" => RelationDefinitions("p"),
            "foreign_table" => RelationDefinitions("f"),
            "view" => RelationDefinitions("v"),
            "materialized_view" => RelationDefinitions("m"),
            "index" => Batch(majorVersion, Relations(""), Definitions(IndexBody(" AND i.indexrelid::bigint = ANY(@oids)"))),
            "constraint" => Batch(majorVersion, Relations(""), Definitions(ConstraintBody(" AND k.oid::bigint = ANY(@oids)"))),
            "trigger" => Batch(majorVersion, Relations(""), Definitions(TriggerBody(" AND t.oid::bigint = ANY(@oids)"))),
            "function" => Batch(majorVersion, Relations(""), Definitions(FunctionBody(majorVersion, " AND p.oid::bigint = ANY(@oids)"))),
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Not a kind of a database object."),
        };

        string RelationDefinitions(string relkind) => Batch(
            majorVersion,
            Relations($" AND c.relkind = '{relkind}' AND c.oid::bigint = ANY(@oids)"),
            Definitions(RelationBody(majorVersion)));
    }

    /// <summary>Every role and database of the server with its hash and a NULL definition.</summary>
    public static string ServerHashes(int majorVersion) => Batch(majorVersion, "", Hashes(RoleBody(""), DatabaseBody("")));

    /// <summary>The roles or databases whose oid is in <c>@oids</c> (<c>bigint[]</c>), with hash and definition.</summary>
    public static string ServerDefinitions(int majorVersion, string kind) => Batch(majorVersion, "", Definitions(kind switch
    {
        "role" => RoleBody(" AND r.oid::bigint = ANY(@oids)"),
        "database" => DatabaseBody(" AND d.oid::bigint = ANY(@oids)"),
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Not a kind of a server object."),
    }));

    /* SET LOCAL in an explicit transaction leaves nothing on a pooled connection. pg_get_indexdef and its siblings lock the table,
       so lock_timeout fails the read (and the pass diffs nothing) instead of waiting out a DDL lock. jit (11+) costs more than it saves. */
    private static string Batch(int majorVersion, string with, string select) => $"""
        BEGIN READ ONLY;
        SET LOCAL search_path TO pg_catalog;
        SET LOCAL lock_timeout TO '2s';
        SET LOCAL quote_all_identifiers TO off;
        SET LOCAL standard_conforming_strings TO on;
        SET LOCAL TimeZone TO 'UTC';
        SET LOCAL DateStyle TO 'ISO, YMD';
        SET LOCAL IntervalStyle TO 'postgres';
        SET LOCAL extra_float_digits TO 1;
        SET LOCAL bytea_output TO 'hex';
        SET LOCAL lc_monetary TO 'C';
        {(majorVersion >= 11 ? "SET LOCAL jit TO off;" : "")}
        {with}
        {select};
        COMMIT
        """;

    /* OFFSET 0 keeps the planner from copying a pg_get_* call into both md5() and the NULL filter. */
    private static string Hashes(params string[] bodies) => $"""
        SELECT x.kind, x.oid, x.schema, x.name, x.parent_oid, x.parent_name, pg_catalog.md5(x.definition), NULL::pg_catalog.text AS definition
        FROM (({string.Join(") UNION ALL (", bodies)}) OFFSET 0) AS x
        WHERE x.definition IS NOT NULL
        """;

    private static string Definitions(string body) => $"""
        SELECT x.kind, x.oid, x.schema, x.name, x.parent_oid, x.parent_name, pg_catalog.md5(x.definition), x.definition
        FROM ({body} OFFSET 0) AS x
        WHERE x.definition IS NOT NULL
        """;

    /* Extension members (deptype 'e') are left out; children join to rel, so they go with their table. */
    private static string Relations(string rows) => $"""
        WITH ext AS
        (
            SELECT dep.classid, dep.objid FROM pg_catalog.pg_depend AS dep WHERE dep.deptype = 'e'
        ),
        rel AS
        (
            SELECT c.oid, c.relkind, n.nspname::pg_catalog.text AS schema, c.relname::pg_catalog.text AS name,
                   n.nspname::pg_catalog.text || '.' || c.relname::pg_catalog.text AS full_name
            FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm')
            AND   {UserSchema("n")}
            AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND e.objid = c.oid){rows}
        )
        """;

    private static string UserSchema(string alias) =>
        $"{alias}.nspname NOT IN ('pg_catalog', 'information_schema') AND {alias}.nspname !~ '^(pg_toast|pg_temp|_timescaledb)'";

    /* pg_get_expr locks the relation it is given, so it gets relid 0. A generated expression refers to columns and cannot be
       deparsed that way, so it is an md5 of the stored tree, as a view's text is. Node locations are stripped from both. */
    private static string RelationBody(int majorVersion)
    {
        var generated = majorVersion >= 12 ? "a.attgenerated::pg_catalog.text" : "''::pg_catalog.text";

        return $"""
            SELECT CASE r.relkind WHEN 'r' THEN 'table' WHEN 'p' THEN 'partitioned_table' WHEN 'f' THEN 'foreign_table'
                                  WHEN 'v' THEN 'view' ELSE 'materialized_view' END AS kind,
                   r.oid::pg_catalog.int8 AS oid, r.schema, r.name,
                   pc.oid::pg_catalog.int8 AS parent_oid,
                   pn.nspname::pg_catalog.text || '.' || pc.relname::pg_catalog.text AS parent_name,
                   CASE
                       WHEN (r.relkind = 'p' AND pg_catalog.pg_get_partkeydef(r.oid) IS NULL)
                       OR   (r.relkind IN ('v', 'm') AND rw.ev_action IS NULL) THEN NULL
                       ELSE pg_catalog.jsonb_build_object(
                           'relkind', r.relkind,
                           'owner', pg_catalog.pg_get_userbyid(c.relowner),
                           'persistence', c.relpersistence,
                           'reloptions', (SELECT pg_catalog.jsonb_agg(o.opt ORDER BY o.opt COLLATE "C") FROM pg_catalog.unnest(c.reloptions) AS o(opt)),
                           'row_security', c.relrowsecurity,
                           'force_row_security', c.relforcerowsecurity,
                           'partition_key', CASE WHEN r.relkind = 'p' THEN pg_catalog.pg_get_partkeydef(r.oid) END,
                           'partition_bound', CASE WHEN c.relispartition THEN pg_catalog.pg_get_expr(c.relpartbound, 0) END,
                           'columns', COALESCE(cols.columns, '[]'::pg_catalog.jsonb),
                           'body', pg_catalog.md5(pg_catalog.regexp_replace(rw.ev_action::pg_catalog.text, ' :location -?[0-9]+', '', 'g'))
                       )::pg_catalog.text
                   END AS definition
            FROM rel AS r
            JOIN pg_catalog.pg_class AS c ON c.oid = r.oid
            LEFT JOIN
            (
                SELECT a.attrelid,
                       pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                           'num', a.attnum,
                           'name', a.attname,
                           'type', pg_catalog.format_type(a.atttypid, a.atttypmod),
                           'not_null', a.attnotnull,
                           'default', CASE
                               WHEN ad.adbin IS NULL THEN NULL
                               WHEN {generated} = '' THEN pg_catalog.pg_get_expr(ad.adbin, 0)
                               ELSE pg_catalog.md5(pg_catalog.regexp_replace(ad.adbin::pg_catalog.text, ' :location -?[0-9]+', '', 'g'))
                           END,
                           'identity', NULLIF(a.attidentity::pg_catalog.text, ''),
                           'generated', NULLIF({generated}, ''),
                           'collation', CASE WHEN a.attcollation <> ty.typcollation THEN cn.nspname::pg_catalog.text || '.' || co.collname::pg_catalog.text END
                       ) ORDER BY a.attnum) AS columns
                FROM rel AS r2
                JOIN pg_catalog.pg_attribute AS a ON a.attrelid = r2.oid AND a.attnum > 0 AND NOT a.attisdropped
                LEFT JOIN pg_catalog.pg_type AS ty ON ty.oid = a.atttypid
                LEFT JOIN pg_catalog.pg_attrdef AS ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
                LEFT JOIN pg_catalog.pg_collation AS co ON co.oid = a.attcollation
                LEFT JOIN pg_catalog.pg_namespace AS cn ON cn.oid = co.collnamespace
                GROUP BY a.attrelid
            ) AS cols ON cols.attrelid = r.oid
            LEFT JOIN pg_catalog.pg_rewrite AS rw ON rw.ev_class = r.oid AND rw.rulename = '_RETURN' AND r.relkind IN ('v', 'm')
            LEFT JOIN pg_catalog.pg_inherits AS h ON h.inhrelid = c.oid AND c.relispartition
            LEFT JOIN pg_catalog.pg_class AS pc ON pc.oid = h.inhparent
            LEFT JOIN pg_catalog.pg_namespace AS pn ON pn.oid = pc.relnamespace
            """;
    }

    /* jsonb_set is strict: an object dropped mid-statement makes pg_get_* NULL, so the definition is NULL and the row is left out.
       An index behind a primary key, unique or exclusion constraint is left out: the constraint says it. */
    private static string IndexBody(string rows) => $"""
        SELECT 'index' AS kind, i.indexrelid::pg_catalog.int8 AS oid, r.schema, ic.relname::pg_catalog.text AS name,
               r.oid::pg_catalog.int8 AS parent_oid, r.full_name AS parent_name,
               pg_catalog.jsonb_set(pg_catalog.jsonb_build_object('valid', i.indisvalid), ARRAY['definition'],
                   pg_catalog.to_jsonb(pg_catalog.pg_get_indexdef(i.indexrelid)))::pg_catalog.text AS definition
        FROM rel AS r
        JOIN pg_catalog.pg_index AS i ON i.indrelid = r.oid
        JOIN pg_catalog.pg_class AS ic ON ic.oid = i.indexrelid
        WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint AS uk WHERE uk.conrelid = i.indrelid AND uk.conindid = i.indexrelid AND uk.contype IN ('p', 'u', 'x'))
        AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND e.objid = i.indexrelid){rows}
        """;

    /* 'n' (not null, 18+) is on the column; 't' (constraint trigger) is listed as its trigger. */
    private static string ConstraintBody(string rows) => $"""
        SELECT 'constraint' AS kind, k.oid::pg_catalog.int8 AS oid, r.schema, k.conname::pg_catalog.text AS name,
               r.oid::pg_catalog.int8 AS parent_oid, r.full_name AS parent_name,
               pg_catalog.jsonb_set(pg_catalog.jsonb_build_object('type', k.contype, 'validated', k.convalidated), ARRAY['definition'],
                   pg_catalog.to_jsonb(pg_catalog.pg_get_constraintdef(k.oid)))::pg_catalog.text AS definition
        FROM rel AS r
        JOIN pg_catalog.pg_constraint AS k ON k.conrelid = r.oid
        WHERE k.contype NOT IN ('n', 't')
        AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_constraint'::pg_catalog.regclass AND e.objid = k.oid){rows}
        """;

    private static string TriggerBody(string rows) => $"""
        SELECT 'trigger' AS kind, t.oid::pg_catalog.int8 AS oid, r.schema, t.tgname::pg_catalog.text AS name,
               r.oid::pg_catalog.int8 AS parent_oid, r.full_name AS parent_name,
               pg_catalog.jsonb_set(pg_catalog.jsonb_build_object('enabled', t.tgenabled), ARRAY['definition'],
                   pg_catalog.to_jsonb(pg_catalog.pg_get_triggerdef(t.oid)))::pg_catalog.text AS definition
        FROM rel AS r
        JOIN pg_catalog.pg_trigger AS t ON t.tgrelid = r.oid
        WHERE NOT t.tgisinternal
        AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_trigger'::pg_catalog.regclass AND e.objid = t.oid){rows}
        """;

    private static string FunctionBody(int majorVersion, string rows)
    {
        var kind = majorVersion >= 11
            ? "p.prokind::pg_catalog.text"
            : "CASE WHEN p.proisagg THEN 'a' WHEN p.proiswindow THEN 'w' ELSE 'f' END";
        var sqlBody = majorVersion >= 14
            ? "pg_catalog.regexp_replace(p.prosqlbody::pg_catalog.text, ' :location -?[0-9]+', '', 'g')"
            : "NULL::pg_catalog.text";

        /* The identity arguments are NULL for a function dropped mid-statement, which makes the name NULL and leaves the row out. */
        return $"""
            SELECT 'function' AS kind, p.oid::pg_catalog.int8 AS oid, n.nspname::pg_catalog.text AS schema,
                   p.proname::pg_catalog.text || '(' || pg_catalog.pg_get_function_identity_arguments(p.oid) || ')' AS name,
                   NULL::pg_catalog.int8 AS parent_oid, NULL::pg_catalog.text AS parent_name,
                   CASE WHEN pg_catalog.pg_get_function_identity_arguments(p.oid) IS NULL THEN NULL ELSE pg_catalog.jsonb_build_object(
                       'kind', {kind},
                       'language', l.lanname,
                       'volatility', p.provolatile,
                       'security_definer', p.prosecdef,
                       'strict', p.proisstrict,
                       'parallel', p.proparallel,
                       'result', pg_catalog.pg_get_function_result(p.oid),
                       'owner', pg_catalog.pg_get_userbyid(p.proowner),
                       'settings', (SELECT pg_catalog.jsonb_agg(pg_catalog.split_part(s.item, '=', 1) ORDER BY pg_catalog.split_part(s.item, '=', 1) COLLATE "C")
                                    FROM pg_catalog.unnest(p.proconfig) AS s(item)),
                       'body', pg_catalog.md5(pg_catalog.jsonb_build_array(p.prosrc, p.probin, {sqlBody})::pg_catalog.text)
                   )::pg_catalog.text END AS definition
            FROM pg_catalog.pg_proc AS p
            JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
            JOIN pg_catalog.pg_language AS l ON l.oid = p.prolang
            WHERE {UserSchema("n")}
            AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass AND e.objid = p.oid){rows}
            """;
    }

    /* pg_roles, never pg_authid: a plain login reads it, and it holds no password hash. Setting values are left out. */
    private static string RoleBody(string rows) => $"""
        SELECT 'role' AS kind, r.oid::pg_catalog.int8 AS oid, ''::pg_catalog.text AS schema, r.rolname::pg_catalog.text AS name,
               NULL::pg_catalog.int8 AS parent_oid, NULL::pg_catalog.text AS parent_name,
               pg_catalog.jsonb_build_object(
                   'superuser', r.rolsuper,
                   'inherit', r.rolinherit,
                   'create_role', r.rolcreaterole,
                   'create_db', r.rolcreatedb,
                   'can_login', r.rolcanlogin,
                   'replication', r.rolreplication,
                   'bypass_rls', r.rolbypassrls,
                   'connection_limit', r.rolconnlimit,
                   'valid_until', r.rolvaliduntil::pg_catalog.text,
                   'member_of', m.member_of,
                   'settings', (SELECT pg_catalog.jsonb_agg(pg_catalog.split_part(s.item, '=', 1) ORDER BY pg_catalog.split_part(s.item, '=', 1) COLLATE "C")
                                FROM pg_catalog.unnest(r.rolconfig) AS s(item))
               )::pg_catalog.text AS definition
        FROM pg_catalog.pg_roles AS r
        LEFT JOIN
        (
            SELECT g.member, pg_catalog.jsonb_agg(g.name ORDER BY g.name COLLATE "C") AS member_of
            FROM
            (
                SELECT DISTINCT am.member, gr.rolname::pg_catalog.text AS name
                FROM pg_catalog.pg_auth_members AS am
                JOIN pg_catalog.pg_roles AS gr ON gr.oid = am.roleid
            ) AS g
            GROUP BY g.member
        ) AS m ON m.member = r.oid
        WHERE r.rolname !~ '^pg_'{rows}
        """;

    private static string DatabaseBody(string rows) => $"""
        SELECT 'database' AS kind, d.oid::pg_catalog.int8 AS oid, ''::pg_catalog.text AS schema, d.datname::pg_catalog.text AS name,
               NULL::pg_catalog.int8 AS parent_oid, NULL::pg_catalog.text AS parent_name,
               pg_catalog.jsonb_build_object(
                   'owner', pg_catalog.pg_get_userbyid(d.datdba),
                   'encoding', pg_catalog.pg_encoding_to_char(d.encoding),
                   'collate', d.datcollate,
                   'ctype', d.datctype,
                   'allow_connections', d.datallowconn,
                   'connection_limit', d.datconnlimit,
                   'tablespace', ts.spcname
               )::pg_catalog.text AS definition
        FROM pg_catalog.pg_database AS d
        LEFT JOIN pg_catalog.pg_tablespace AS ts ON ts.oid = d.dattablespace
        WHERE NOT d.datistemplate{rows}
        """;
}
