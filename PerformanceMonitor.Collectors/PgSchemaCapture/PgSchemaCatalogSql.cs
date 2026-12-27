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
/// #12809: the catalog reads, each returning the fields of <see cref="PgSchemaObject"/> in order. A batch pins the session settings
/// that change catalog text. A table's, index's, constraint's and trigger's hash is of raw columns, so the hashes read takes no lock.
/// </summary>
public static class PgSchemaCatalogSql
{
    /// <summary>Every object of the connected database with its hash and a NULL definition.</summary>
    public static string DatabaseHashes(int majorVersion) =>
        Batch(majorVersion, Relations(rows: ""), Hashes(
            RelationBody(majorVersion, false), IndexBody(majorVersion, false, ""), ConstraintBody(majorVersion, false, ""),
            TriggerBody(false, ""), FunctionBody(majorVersion, "")));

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
            "index" => Batch(majorVersion, Relations(""), Definitions(IndexBody(majorVersion, true, " AND i.indexrelid::bigint = ANY(@oids)"))),
            "constraint" => Batch(majorVersion, Relations(""), Definitions(ConstraintBody(majorVersion, true, " AND k.oid::bigint = ANY(@oids)"))),
            "trigger" => Batch(majorVersion, Relations(""), Definitions(TriggerBody(true, " AND t.oid::bigint = ANY(@oids)"))),
            "function" => Batch(majorVersion, Relations(""), Definitions(FunctionBody(majorVersion, " AND p.oid::bigint = ANY(@oids)"))),
            _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Not a kind of a database object."),
        };

        string RelationDefinitions(string relkind) => Batch(
            majorVersion,
            Relations($" AND c.relkind = '{relkind}' AND c.oid::bigint = ANY(@oids)"),
            Definitions(RelationBody(majorVersion, true)));
    }

    /// <summary>Every role and database of the server with its hash and a NULL definition.</summary>
    public static string ServerHashes(int majorVersion) => Batch(majorVersion, "", Hashes(RoleBody(majorVersion, ""), DatabaseBody("")));

    /// <summary>The roles or databases whose oid is in <c>@oids</c> (<c>bigint[]</c>), with hash and definition.</summary>
    public static string ServerDefinitions(int majorVersion, string kind) => Batch(majorVersion, "", Definitions(kind switch
    {
        "role" => RoleBody(majorVersion, " AND r.oid::bigint = ANY(@oids)"),
        "database" => DatabaseBody(" AND d.oid::bigint = ANY(@oids)"),
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "Not a kind of a server object."),
    }));

    /* SET LOCAL in an explicit transaction leaves nothing on a pooled connection. The definitions' pg_get_* calls lock the table,
       so lock_timeout fails that read instead of waiting out a DDL lock. jit (11+) costs more than it saves. */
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

    /* OFFSET 0 keeps the planner from copying a body's expressions into the filter. */
    private static string Hashes(params string[] bodies) => $"""
        SELECT x.kind, x.oid, x.schema, x.name, x.parent_oid, x.parent_name, x.hash, NULL::pg_catalog.text AS definition
        FROM (({string.Join(") UNION ALL (", bodies)}) OFFSET 0) AS x
        WHERE x.hash IS NOT NULL
        """;

    private static string Definitions(string body) => $"""
        SELECT x.kind, x.oid, x.schema, x.name, x.parent_oid, x.parent_name, x.hash, x.definition
        FROM ({body} OFFSET 0) AS x
        WHERE x.definition IS NOT NULL
        """;

    /* For the kinds whose definition takes no lock: the hash is the definition's md5. */
    private static string HashedByDefinition(string body) => $"""
        SELECT b.kind, b.oid, b.schema, b.name, b.parent_oid, b.parent_name, pg_catalog.md5(b.definition) AS hash, b.definition
        FROM ({body} OFFSET 0) AS b
        """;

    /* A stored node tree without its parse positions. Up to PostgreSQL 16 a statement's offset and length in the command text are
       stored too, so the same CREATE sent behind another statement would read as a change. */
    private static string Tree(string column) =>
        $"pg_catalog.regexp_replace({column}::pg_catalog.text, ' :(location|stmt_location|stmt_len|list_start|list_end) -?[0-9]+', '', 'g')";

    private static string Md5Of(params string[] columns) =>
        $"pg_catalog.md5(pg_catalog.json_build_array({string.Join(", ", columns)})::pg_catalog.text)";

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
       deparsed that way, so it is an md5 of the stored tree, as a view's text is. */
    private static string RelationBody(int majorVersion, bool withDefinition)
    {
        var generated = majorVersion >= 12 ? "a.attgenerated::pg_catalog.text" : "''::pg_catalog.text";

        var columns = withDefinition
            ? $"""
,
                       pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                           'num', a.attnum,
                           'name', a.attname,
                           'type', pg_catalog.format_type(a.atttypid, a.atttypmod),
                           'not_null', a.attnotnull,
                           'default', CASE
                               WHEN ad.adbin IS NULL THEN NULL
                               WHEN {generated} = '' THEN pg_catalog.pg_get_expr(ad.adbin, 0)
                               ELSE pg_catalog.md5({Tree("ad.adbin")})
                           END,
                           'identity', NULLIF(a.attidentity::pg_catalog.text, ''),
                           'generated', NULLIF({generated}, ''),
                           'collation', CASE WHEN a.attcollation <> ty.typcollation THEN cn.nspname::pg_catalog.text || '.' || co.collname::pg_catalog.text END
                       ) ORDER BY a.attnum) AS columns
"""
            : "";
        var definition = !withDefinition ? "NULL::pg_catalog.text" : $"""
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
                           'body', pg_catalog.md5({Tree("rw.ev_action")})
                       )::pg_catalog.text
                   END
""";
        var hash = Md5Of(
            "r.relkind", "c.relowner", "c.relpersistence", "c.reloptions", "c.relrowsecurity", "c.relforcerowsecurity",
            "pt.partstrat", "pt.partattrs::pg_catalog.text", "pt.partclass::pg_catalog.text", "pt.partcollation::pg_catalog.text",
            Tree("pt.partexprs"), Tree("c.relpartbound"), "cols.raw", $"pg_catalog.md5({Tree("rw.ev_action")})");

        return $"""
            SELECT CASE r.relkind WHEN 'r' THEN 'table' WHEN 'p' THEN 'partitioned_table' WHEN 'f' THEN 'foreign_table'
                                  WHEN 'v' THEN 'view' ELSE 'materialized_view' END AS kind,
                   r.oid::pg_catalog.int8 AS oid, r.schema, r.name,
                   pc.oid::pg_catalog.int8 AS parent_oid,
                   pn.nspname::pg_catalog.text || '.' || pc.relname::pg_catalog.text AS parent_name,
                   {hash} AS hash,
                   {definition} AS definition
            FROM rel AS r
            JOIN pg_catalog.pg_class AS c ON c.oid = r.oid
            LEFT JOIN
            (
                SELECT a.attrelid,
                       pg_catalog.json_agg(pg_catalog.json_build_array(
                           a.attnum, a.attname, a.atttypid, a.atttypmod, a.attnotnull, {Tree("ad.adbin")}, a.attidentity, {generated}, a.attcollation
                       ) ORDER BY a.attnum) AS raw{columns}
                FROM rel AS r2
                JOIN pg_catalog.pg_attribute AS a ON a.attrelid = r2.oid AND a.attnum > 0 AND NOT a.attisdropped
                LEFT JOIN pg_catalog.pg_type AS ty ON ty.oid = a.atttypid
                LEFT JOIN pg_catalog.pg_attrdef AS ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
                LEFT JOIN pg_catalog.pg_collation AS co ON co.oid = a.attcollation
                LEFT JOIN pg_catalog.pg_namespace AS cn ON cn.oid = co.collnamespace
                GROUP BY a.attrelid
            ) AS cols ON cols.attrelid = r.oid
            LEFT JOIN pg_catalog.pg_partitioned_table AS pt ON pt.partrelid = c.oid
            LEFT JOIN pg_catalog.pg_rewrite AS rw ON rw.ev_class = r.oid AND rw.rulename = '_RETURN' AND r.relkind IN ('v', 'm')
            LEFT JOIN pg_catalog.pg_inherits AS h ON h.inhrelid = c.oid AND c.relispartition
            LEFT JOIN pg_catalog.pg_class AS pc ON pc.oid = h.inhparent
            LEFT JOIN pg_catalog.pg_namespace AS pn ON pn.oid = pc.relnamespace
            """;
    }

    /* jsonb_set is strict: an object dropped mid-statement makes pg_get_* NULL, so the definition is NULL and the row is left out.
       An index behind a primary key, unique or exclusion constraint is left out: the constraint says it. */
    private static string IndexBody(int majorVersion, bool withDefinition, string rows)
    {
        var definition = !withDefinition ? "NULL::pg_catalog.text" : """
            pg_catalog.jsonb_set(pg_catalog.jsonb_build_object('valid', i.indisvalid), ARRAY['definition'],
                pg_catalog.to_jsonb(pg_catalog.pg_get_indexdef(i.indexrelid)))::pg_catalog.text
            """;

        return $"""
            SELECT 'index' AS kind, i.indexrelid::pg_catalog.int8 AS oid, r.schema, ic.relname::pg_catalog.text AS name,
                   r.oid::pg_catalog.int8 AS parent_oid, r.full_name AS parent_name,
                   {Md5Of([.. IndexColumns(majorVersion), "i.indisprimary", "i.indisvalid", "ic.relam", "ic.reloptions",
                       "(SELECT pg_catalog.json_agg(ia.attoptions ORDER BY ia.attnum) FROM pg_catalog.pg_attribute AS ia WHERE ia.attrelid = i.indexrelid)"])} AS hash,
                   {definition} AS definition
            FROM rel AS r
            JOIN pg_catalog.pg_index AS i ON i.indrelid = r.oid
            JOIN pg_catalog.pg_class AS ic ON ic.oid = i.indexrelid
            WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint AS uk WHERE uk.conrelid = i.indrelid AND uk.conindid = i.indexrelid AND uk.contype IN ('p', 'u', 'x'))
            AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND e.objid = i.indexrelid){rows}
            """;
    }

    /* What a pg_index row says about the index's shape, for an index and for the index behind a constraint. */
    private static string[] IndexColumns(int majorVersion) =>
    [
        "i.indisunique", "i.indkey::pg_catalog.text", "i.indclass::pg_catalog.text", "i.indoption::pg_catalog.text",
        "i.indcollation::pg_catalog.text", Tree("i.indexprs"), Tree("i.indpred"),
        majorVersion >= 11 ? "i.indnkeyatts" : "NULL",
        majorVersion >= 15 ? "i.indnullsnotdistinct" : "NULL",
    ];

    /* 'n' (not null, 18+) is on the column; 't' (constraint trigger) is listed as its trigger. */
    private static string ConstraintBody(int majorVersion, bool withDefinition, string rows)
    {
        var definition = !withDefinition ? "NULL::pg_catalog.text" : """
            pg_catalog.jsonb_set(pg_catalog.jsonb_build_object('type', k.contype, 'validated', k.convalidated), ARRAY['definition'],
                pg_catalog.to_jsonb(pg_catalog.pg_get_constraintdef(k.oid)))::pg_catalog.text
            """;

        return $"""
            SELECT 'constraint' AS kind, k.oid::pg_catalog.int8 AS oid, r.schema, k.conname::pg_catalog.text AS name,
                   r.oid::pg_catalog.int8 AS parent_oid, r.full_name AS parent_name,
                   {Md5Of(["k.contype", "k.conkey", "k.confrelid", "k.confkey", "k.confupdtype", "k.confdeltype", "k.confmatchtype",
                       "k.condeferrable", "k.condeferred", "k.convalidated", "k.connoinherit", Tree("k.conbin"), "k.conexclop::pg_catalog.text",
                       majorVersion >= 15 ? "k.confdelsetcols" : "NULL",
                       majorVersion >= 18 ? "k.conenforced" : "NULL",
                       majorVersion >= 18 ? "k.conperiod" : "NULL",
                       .. IndexColumns(majorVersion)])} AS hash,
                   {definition} AS definition
            FROM rel AS r
            JOIN pg_catalog.pg_constraint AS k ON k.conrelid = r.oid
            LEFT JOIN pg_catalog.pg_index AS i ON i.indexrelid = k.conindid AND k.contype IN ('p', 'u', 'x')
            WHERE k.contype NOT IN ('n', 't')
            AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_constraint'::pg_catalog.regclass AND e.objid = k.oid){rows}
            """;
    }

    private static string TriggerBody(bool withDefinition, string rows)
    {
        var definition = !withDefinition ? "NULL::pg_catalog.text" : """
            pg_catalog.jsonb_set(pg_catalog.jsonb_build_object('enabled', t.tgenabled), ARRAY['definition'],
                pg_catalog.to_jsonb(pg_catalog.pg_get_triggerdef(t.oid)))::pg_catalog.text
            """;

        return $"""
            SELECT 'trigger' AS kind, t.oid::pg_catalog.int8 AS oid, r.schema, t.tgname::pg_catalog.text AS name,
                   r.oid::pg_catalog.int8 AS parent_oid, r.full_name AS parent_name,
                   {Md5Of("t.tgfoid", "t.tgtype", "t.tgenabled", "t.tgattr::pg_catalog.text", "t.tgargs::pg_catalog.text", Tree("t.tgqual"),
                       "t.tgdeferrable", "t.tginitdeferred", "t.tgoldtable", "t.tgnewtable", "t.tgconstraint <> 0", "t.tgconstrrelid")} AS hash,
                   {definition} AS definition
            FROM rel AS r
            JOIN pg_catalog.pg_trigger AS t ON t.tgrelid = r.oid
            WHERE NOT t.tgisinternal
            AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_trigger'::pg_catalog.regclass AND e.objid = t.oid){rows}
            """;
    }

    private static string FunctionBody(int majorVersion, string rows)
    {
        var kind = majorVersion >= 11
            ? "p.prokind::pg_catalog.text"
            : "CASE WHEN p.proisagg THEN 'a' WHEN p.proiswindow THEN 'w' ELSE 'f' END";
        var sqlBody = majorVersion >= 14
            ? Tree("p.prosqlbody")
            : "NULL::pg_catalog.text";

        /* The identity arguments are NULL for a function dropped mid-statement, which makes the name NULL and leaves the row out. */
        return HashedByDefinition($"""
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
                   ) || {SettingHashes("p.proconfig")} END::pg_catalog.text AS definition
            FROM pg_catalog.pg_proc AS p
            JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
            JOIN pg_catalog.pg_language AS l ON l.oid = p.prolang
            WHERE {UserSchema("n")}
            AND   NOT EXISTS (SELECT 1 FROM ext AS e WHERE e.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass AND e.objid = p.oid){rows}
            """);
    }

    /* A setting's value can be private, so only its md5 is read. An object without settings gets no key, and keeps its hash. */
    private static string SettingHashes(string config) => $"""
        CASE WHEN {config} IS NULL THEN '{"{}"}'::pg_catalog.jsonb ELSE pg_catalog.jsonb_build_object('setting_hashes',
            (SELECT pg_catalog.jsonb_object_agg(pg_catalog.split_part(s.item, '=', 1), pg_catalog.md5(s.item)) FROM pg_catalog.unnest({config}) AS s(item))) END
        """;

    /* pg_roles, never pg_authid: a plain login reads it, and it holds no password hash.
       PostgreSQL 16+ holds one membership row per grantor, so an option counts when any of them has it. */
    private static string RoleBody(int majorVersion, string rows) => HashedByDefinition($"""
        SELECT 'role' AS kind, r.oid::pg_catalog.int8 AS oid, ''::pg_catalog.text AS schema, r.rolname::pg_catalog.text AS name,
               NULL::pg_catalog.int8 AS parent_oid, NULL::pg_catalog.text AS parent_name,
               (pg_catalog.jsonb_build_object(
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
               ) || {SettingHashes("r.rolconfig")}
                 || CASE WHEN m.member IS NULL THEN '{"{}"}'::pg_catalog.jsonb ELSE pg_catalog.jsonb_build_object('member_options', m.member_options) END
               )::pg_catalog.text AS definition
        FROM pg_catalog.pg_roles AS r
        LEFT JOIN
        (
            SELECT g.member, pg_catalog.jsonb_agg(g.name ORDER BY g.name COLLATE "C") AS member_of,
                   pg_catalog.jsonb_object_agg(g.name, g.options) AS member_options
            FROM
            (
                SELECT am.member, gr.rolname::pg_catalog.text AS name,
                       pg_catalog.concat_ws(', ', CASE WHEN pg_catalog.bool_or(am.admin_option) THEN 'admin' END{(majorVersion >= 16
                           ? ", CASE WHEN pg_catalog.bool_or(am.inherit_option) THEN 'inherit' END, CASE WHEN pg_catalog.bool_or(am.set_option) THEN 'set' END"
                           : "")}) AS options
                FROM pg_catalog.pg_auth_members AS am
                JOIN pg_catalog.pg_roles AS gr ON gr.oid = am.roleid
                GROUP BY am.member, gr.rolname
            ) AS g
            GROUP BY g.member
        ) AS m ON m.member = r.oid
        WHERE r.rolname !~ '^pg_'{rows}
        """);

    private static string DatabaseBody(string rows) => HashedByDefinition($"""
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
        """);
}
