/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingManagedRoles
{
    /// <summary>
    /// The <c>SECURITY DEFINER</c> function (#5654) a registered external alert source calls to queue a fire or clear, plus
    /// <c>REVOKE ALL ... FROM PUBLIC</c>. The caller adds the narrow <c>GRANT EXECUTE</c> (section 10c). Built after
    /// <see cref="BuildCustomAlertResolveFunctionSql"/>.
    /// <list type="bullet">
    /// <item>Runs as owner with <c>SET search_path = pg_catalog, pg_temp</c> and schema-named tables, so no temporary object
    /// can stand in for a table or <c>clock_timestamp()</c>.</item>
    /// <item>The source is <c>session_user</c> in the registry, never an argument. No enabled row gets <c>DL403</c>, bad
    /// input <c>DL400</c>, over its rate or waiting-row cap <c>DL429</c>.</item>
    /// <item>The registry row is locked <c>FOR NO KEY UPDATE</c>: count and insert are atomic per source without blocking
    /// the service's key-share writes.</item>
    /// <item>CR and LF in title and server name become spaces so text cannot forge lines in the mute pre-fill. The detail
    /// keeps its line breaks, stored as LF (#9576).</item>
    /// </list>
    /// </summary>
    internal static string BuildExternalAlertSubmitFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.submit_external_alert(
   p_kind text,
   p_alert_key text,
   p_severity text,
   p_title text,
   p_detail text,
   p_server_name text,
   p_value double precision)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_source_id integer;
   v_max_per_minute integer;
   v_max_pending integer;
   v_severity text;
   v_pending_id bigint;
BEGIN
   SELECT s.source_id, s.max_per_minute, s.max_pending
   INTO v_source_id, v_max_per_minute, v_max_pending
   FROM {config}.external_alert_source AS s
   WHERE s.role_name = session_user::text
     AND s.enabled
   FOR NO KEY UPDATE OF s;

   IF NOT FOUND THEN
      RAISE EXCEPTION 'This login is not a registered external alert source.' USING ERRCODE = 'DL403';
   END IF;

   IF current_setting('transaction_isolation') <> 'read committed' THEN
      RAISE EXCEPTION 'submit_external_alert needs the READ COMMITTED isolation level.' USING ERRCODE = 'DL400',
         HINT = 'Run the call outside a REPEATABLE READ or SERIALIZABLE transaction.';
   END IF;

   v_severity := CASE WHEN p_severity IS NULL AND p_kind = 'clear' THEN 'warning' ELSE p_severity END;

   IF p_kind IS NULL OR p_kind NOT IN ('fire', 'clear') THEN
      RAISE EXCEPTION 'kind must be fire or clear.' USING ERRCODE = 'DL400';
   END IF;
   IF v_severity IS NULL OR v_severity NOT IN ('warning', 'critical') THEN
      RAISE EXCEPTION 'severity must be warning or critical.' USING ERRCODE = 'DL400';
   END IF;
   IF p_alert_key IS NULL OR char_length(p_alert_key) NOT BETWEEN 1 AND 128 OR p_alert_key !~ '^[A-Za-z0-9._:-]+$' THEN
      RAISE EXCEPTION 'alert_key must be 1 to 128 characters from A-Z a-z 0-9 . _ : -.' USING ERRCODE = 'DL400';
   END IF;
   IF char_length(p_title) > 200 THEN
      RAISE EXCEPTION 'title is longer than 200 characters.' USING ERRCODE = 'DL400';
   END IF;
   IF char_length(p_detail) > 2000 THEN
      RAISE EXCEPTION 'detail is longer than 2000 characters.' USING ERRCODE = 'DL400';
   END IF;
   IF char_length(p_server_name) > 128 THEN
      RAISE EXCEPTION 'server_name is longer than 128 characters.' USING ERRCODE = 'DL400';
   END IF;
   IF p_value IN ('NaN'::double precision, 'Infinity'::double precision, '-Infinity'::double precision) THEN
      RAISE EXCEPTION 'value must be a finite number.' USING ERRCODE = 'DL400';
   END IF;

   IF (SELECT count(*) FROM {config}.external_alert_pending AS p
       WHERE p.source_id = v_source_id AND p.submitted_at > clock_timestamp() - interval '1 minute') >= v_max_per_minute THEN
      RAISE EXCEPTION 'This source has reached its limit of % alerts per minute.', v_max_per_minute
         USING ERRCODE = 'DL429', HINT = 'Send fewer alerts, or ask the Darling operator to raise max_per_minute for this source.';
   END IF;
   IF (SELECT count(*) FROM {config}.external_alert_pending AS p
       WHERE p.source_id = v_source_id AND p.status IN ('pending', 'claimed')) >= v_max_pending THEN
      RAISE EXCEPTION 'This source already has % alerts waiting for delivery.', v_max_pending
         USING ERRCODE = 'DL429', HINT = 'Darling has not delivered the earlier alerts yet. Retry later.';
   END IF;

   INSERT INTO {config}.external_alert_pending
      (source_id, kind, alert_key, severity, title, detail, server_name, value, submitted_at, expires_at)
   VALUES
      (v_source_id, p_kind, p_alert_key, v_severity,
       regexp_replace(p_title, '[\r\n]+', ' ', 'g'),
       regexp_replace(p_detail, '\r\n?', E'\n', 'g'),
       regexp_replace(p_server_name, '[\r\n]+', ' ', 'g'),
       p_value, clock_timestamp(), clock_timestamp() + interval '15 minutes')
   RETURNING pending_id INTO v_pending_id;

   RETURN v_pending_id;
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.submit_external_alert({ExternalAlertSubmitSignature}) FROM PUBLIC;";

    /// <summary>
    /// Re-asserts grants on every start (#5654, section 10c) only for a login the registry names whose role exists and
    /// carries <see cref="AlertSourceRoleMarker"/>: CONNECT, USAGE on the config schema and EXECUTE on the submit function,
    /// nothing else. Kept out of the replayed batch, which a test replays on a store lacking the function. It also owns
    /// <see cref="AlertSourceGroupRoleName"/>: revokes it from non-registered or unmarked members and grants it to each
    /// source login WITH INHERIT FALSE, SET FALSE from PostgreSQL 16. <see cref="ExternalAlertSourceAdmin"/> runs this in
    /// the transaction that creates a login.
    /// </summary>
    internal static string BuildExternalAlertSourceRolesSql(string config) => $@"
DO $do$
DECLARE
   name_grantor boolean := (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user)
                           OR pg_catalog.current_setting('server_version_num')::int >= 160000;
   source_login record;
   membership record;
   attribute text;
   own_role text;
   group_role record;
BEGIN
   FOR own_role IN
      SELECT rolname FROM pg_catalog.pg_roles
      WHERE rolname IN ('{DarlingManagedPostgres.AdminRoleName}', '{DarlingManagedPostgres.ViewerRoleName}', '{DarlingManagedPostgres.WebRoleName}', '{DarlingManagedPostgres.McpRoleName}')
   LOOP
      EXECUTE pg_catalog.format('REVOKE ALL ON FUNCTION {config}.submit_external_alert({ExternalAlertSubmitSignature}) FROM %I', own_role);
   END LOOP;

   IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = '{AlertSourceGroupRoleName}') THEN
      CREATE ROLE {AlertSourceGroupRoleName} NOLOGIN NOINHERIT;
      COMMENT ON ROLE {AlertSourceGroupRoleName} IS '{AlertSourceGroupRoleMarker}';
   ELSIF pg_catalog.shobj_description((SELECT oid FROM pg_catalog.pg_roles WHERE rolname = '{AlertSourceGroupRoleName}'), 'pg_authid') IS DISTINCT FROM '{AlertSourceGroupRoleMarker}' THEN
      RAISE EXCEPTION 'The group role ""{AlertSourceGroupRoleName}"" already exists and was not created by Darling (missing the ''{AlertSourceGroupRoleMarker}'' marker comment). Rename or drop it before provisioning so Darling does not repurpose an unrelated role.';
   END IF;

   /* Only the attributes that are on are named: a role without SUPERUSER may not name SUPERUSER, REPLICATION or BYPASSRLS
      in ALTER ROLE even to switch them off, so a CREATEROLE owner running the add verb sets only what it may. */
   SELECT oid, rolsuper, rolcreaterole, rolcreatedb, rolreplication, rolbypassrls INTO group_role
   FROM pg_catalog.pg_roles WHERE rolname = '{AlertSourceGroupRoleName}';
   ALTER ROLE {AlertSourceGroupRoleName} NOLOGIN NOINHERIT;
   FOREACH attribute IN ARRAY pg_catalog.array_remove(ARRAY[
         CASE WHEN group_role.rolsuper THEN 'SUPERUSER' END,
         CASE WHEN group_role.rolcreaterole THEN 'CREATEROLE' END,
         CASE WHEN group_role.rolcreatedb THEN 'CREATEDB' END,
         CASE WHEN group_role.rolreplication THEN 'REPLICATION' END,
         CASE WHEN group_role.rolbypassrls THEN 'BYPASSRLS' END], NULL)
   LOOP
      EXECUTE pg_catalog.format('ALTER ROLE %I NO%s', '{AlertSourceGroupRoleName}', attribute);
   END LOOP;

   FOR membership IN
      SELECT g.rolname AS granted, b.rolname AS grantor
      FROM pg_catalog.pg_auth_members AS a
      JOIN pg_catalog.pg_roles AS g ON g.oid = a.roleid
      LEFT JOIN pg_catalog.pg_roles AS b ON b.oid = a.grantor
      WHERE a.member = group_role.oid
   LOOP
      EXECUTE pg_catalog.format('REVOKE %I FROM %I', membership.granted, '{AlertSourceGroupRoleName}')
         || CASE WHEN name_grantor AND membership.grantor IS NOT NULL THEN pg_catalog.format(' GRANTED BY %I', membership.grantor) ELSE '' END
         || ' CASCADE';
   END LOOP;

   EXECUTE pg_catalog.format('REVOKE CONNECT, CREATE, TEMPORARY ON DATABASE %I FROM {AlertSourceGroupRoleName}', pg_catalog.current_database());
   REVOKE ALL ON SCHEMA {config}, {PgSchemaGenerator.CollectSchema} FROM {AlertSourceGroupRoleName};
   EXECUTE pg_catalog.format('REVOKE ALL ON ALL TABLES IN SCHEMA %I, %I FROM %I', '{config}', '{PgSchemaGenerator.CollectSchema}', '{AlertSourceGroupRoleName}');
   EXECUTE pg_catalog.format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I, %I FROM %I', '{config}', '{PgSchemaGenerator.CollectSchema}', '{AlertSourceGroupRoleName}');
   REVOKE ALL ON FUNCTION {config}.submit_external_alert({ExternalAlertSubmitSignature}) FROM {AlertSourceGroupRoleName};

   /* Every grant of the group to a role that is not a registered, marked source login, and every grant of a source login to
      any role, found by walking down from the group through the source logins (pg_hba's +group matches a member at any
      depth). A grant this role may not revoke (PostgreSQL 16 records a non-superuser creator of the group, or of a login, as
      its member, granted by the bootstrap superuser) is left and named in a WARNING; the pg_hba step and the verbs read the
      same closure (AlertSourceGroupExtrasSql) and name it too. */
   FOR membership IN
{AlertSourceGroupSweepSql(config, "group_role.oid")}
   LOOP
      BEGIN
         EXECUTE pg_catalog.format('REVOKE %I FROM %I', membership.granted, membership.member_name)
            || CASE WHEN name_grantor AND membership.grantor IS NOT NULL THEN pg_catalog.format(' GRANTED BY %I', membership.grantor) ELSE '' END
            || ' CASCADE';
      EXCEPTION WHEN insufficient_privilege THEN
         RAISE WARNING 'Role ""%"" is still a member of ""%"": revoking that needs a superuser, or ADMIN OPTION on it and the rights of the role that granted it.', membership.member_name, membership.granted;
      END;
   END LOOP;

   FOR source_login IN
      SELECT s.role_name, r.oid AS role_oid, r.rolsuper, r.rolcreaterole, r.rolcreatedb, r.rolreplication, r.rolbypassrls,
             (pg_catalog.shobj_description(r.oid, 'pg_authid') IS NOT DISTINCT FROM '{AlertSourceRoleMarker}') AS marked,
             (r.rolname IN ('{DarlingManagedPostgres.AdminRoleName}', '{DarlingManagedPostgres.ViewerRoleName}', '{DarlingManagedPostgres.WebRoleName}', '{DarlingManagedPostgres.McpRoleName}')
              OR r.rolname = current_user
              OR r.rolsuper
              OR r.oid = (SELECT d.datdba FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())) AS reserved
      FROM {config}.external_alert_source AS s
      LEFT JOIN pg_catalog.pg_roles AS r ON r.rolname = s.role_name
   LOOP
      IF source_login.reserved IS TRUE THEN
         RAISE WARNING 'External alert source login ""%"" was skipped: it is one of Darling''s own roles, the role running this step, a superuser or the database owner, and its limit, inheritance and memberships are left as they are.', source_login.role_name;
         CONTINUE;
      END IF;

      IF source_login.role_oid IS NULL OR NOT source_login.marked THEN
         RAISE WARNING 'External alert source login ""%"" was skipped: it does not exist or does not carry the ''{AlertSourceRoleMarker}'' marker comment.', source_login.role_name;
         IF source_login.role_oid IS NOT NULL THEN
            EXECUTE pg_catalog.format('REVOKE ALL ON FUNCTION {config}.submit_external_alert({ExternalAlertSubmitSignature}) FROM %I', source_login.role_name);
         END IF;
         CONTINUE;
      END IF;

      EXECUTE pg_catalog.format('ALTER ROLE %I LOGIN NOINHERIT CONNECTION LIMIT {AlertSourceConnectionLimit}', source_login.role_name);
      FOREACH attribute IN ARRAY pg_catalog.array_remove(ARRAY[
            CASE WHEN source_login.rolsuper THEN 'SUPERUSER' END,
            CASE WHEN source_login.rolcreaterole THEN 'CREATEROLE' END,
            CASE WHEN source_login.rolcreatedb THEN 'CREATEDB' END,
            CASE WHEN source_login.rolreplication THEN 'REPLICATION' END,
            CASE WHEN source_login.rolbypassrls THEN 'BYPASSRLS' END], NULL)
      LOOP
         EXECUTE pg_catalog.format('ALTER ROLE %I NO%s', source_login.role_name, attribute);
      END LOOP;

      FOR membership IN
         SELECT g.rolname AS granted, b.rolname AS grantor
         FROM pg_catalog.pg_auth_members AS a
         JOIN pg_catalog.pg_roles AS g ON g.oid = a.roleid
         LEFT JOIN pg_catalog.pg_roles AS b ON b.oid = a.grantor
         WHERE a.member = source_login.role_oid
      LOOP
         EXECUTE pg_catalog.format('REVOKE %I FROM %I', membership.granted, source_login.role_name)
            || CASE WHEN name_grantor AND membership.grantor IS NOT NULL THEN pg_catalog.format(' GRANTED BY %I', membership.grantor) ELSE '' END
            || ' CASCADE';
      END LOOP;

      EXECUTE pg_catalog.format('REVOKE ALL ON ALL TABLES IN SCHEMA %I, %I FROM %I', '{config}', '{PgSchemaGenerator.CollectSchema}', source_login.role_name);
      EXECUTE pg_catalog.format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I, %I FROM %I', '{config}', '{PgSchemaGenerator.CollectSchema}', source_login.role_name);
      EXECUTE pg_catalog.format('GRANT CONNECT ON DATABASE %I TO %I', pg_catalog.current_database(), source_login.role_name);
      EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA {config} TO %I', source_login.role_name);
      EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION {config}.submit_external_alert({ExternalAlertSubmitSignature}) TO %I', source_login.role_name);
      IF pg_catalog.current_setting('server_version_num')::int >= 160000 THEN
         EXECUTE pg_catalog.format('GRANT %I TO %I WITH INHERIT FALSE, SET FALSE', '{AlertSourceGroupRoleName}', source_login.role_name);
      ELSE
         EXECUTE pg_catalog.format('GRANT %I TO %I', '{AlertSourceGroupRoleName}', source_login.role_name);
      END IF;
   END LOOP;
END $do$;";

    /// <summary>
    /// The group sweep query (#5654): every grant to remove so the members of <see cref="AlertSourceGroupRoleName"/>, at any depth, are only
    /// registered, marked source logins. <paramref name="groupOid"/> is a PL/pgSQL expression. <c>tools/provision-roles.sql</c> carries the
    /// same query.
    /// </summary>
    internal static string AlertSourceGroupSweepSql(string config, string groupOid) => $@"      WITH RECURSIVE valid AS (
         SELECT r.oid
         FROM {config}.external_alert_source AS s
         JOIN pg_catalog.pg_roles AS r ON r.rolname = s.role_name
         WHERE pg_catalog.shobj_description(r.oid, 'pg_authid') IS NOT DISTINCT FROM '{AlertSourceRoleMarker}'
           AND r.rolname NOT IN ('{DarlingManagedPostgres.AdminRoleName}', '{DarlingManagedPostgres.ViewerRoleName}', '{DarlingManagedPostgres.WebRoleName}', '{DarlingManagedPostgres.McpRoleName}')
           AND r.rolname <> current_user
           AND NOT r.rolsuper
           AND r.oid <> (SELECT d.datdba FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())
      ), walk (roleid, member) AS (
         SELECT a.roleid, a.member FROM pg_catalog.pg_auth_members AS a WHERE a.roleid = {groupOid}
         UNION
         SELECT a.roleid, a.member
         FROM pg_catalog.pg_auth_members AS a
         JOIN walk AS w ON a.roleid = w.member
         WHERE w.member IN (SELECT v.oid FROM valid AS v)
      )
      SELECT DISTINCT g.rolname AS granted, m.rolname AS member_name, b.rolname AS grantor
      FROM walk AS w
      JOIN pg_catalog.pg_auth_members AS a ON a.roleid = w.roleid AND a.member = w.member
      JOIN pg_catalog.pg_roles AS g ON g.oid = a.roleid
      JOIN pg_catalog.pg_roles AS m ON m.oid = a.member
      LEFT JOIN pg_catalog.pg_roles AS b ON b.oid = a.grantor
      WHERE (w.roleid = {groupOid} AND w.member NOT IN (SELECT v.oid FROM valid AS v))
         OR w.roleid IN (SELECT v.oid FROM valid AS v)";

    /// <summary>
    /// Every role that a pg_hba line naming <c>+darling_alert_sources</c> admits and that is not a registered, marked source login (#5654):
    /// each group member at any depth, plus the group itself when it can log in. It finds what provisioning could not revoke, such as the
    /// PostgreSQL 16 grant to the non-superuser creator. <paramref name="registryExists"/> false (a store not yet upgraded) counts every member.
    /// </summary>
    internal static string AlertSourceGroupExtrasSql(string config, bool registryExists)
    {
        var isSource = registryExists
            ? $@"EXISTS (SELECT 1 FROM {config}.external_alert_source AS s WHERE s.role_name = r.rolname)
              AND pg_catalog.shobj_description(r.oid, 'pg_authid') IS NOT DISTINCT FROM '{AlertSourceRoleMarker}'
              AND r.rolname NOT IN ('{DarlingManagedPostgres.AdminRoleName}', '{DarlingManagedPostgres.ViewerRoleName}', '{DarlingManagedPostgres.WebRoleName}', '{DarlingManagedPostgres.McpRoleName}')
              AND NOT r.rolsuper
              AND r.oid <> (SELECT d.datdba FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())"
            : "false";
        return $@"
WITH RECURSIVE closure (oid) AS (
   SELECT a.member
   FROM pg_catalog.pg_auth_members AS a
   JOIN pg_catalog.pg_roles AS g ON g.oid = a.roleid
   WHERE g.rolname = '{AlertSourceGroupRoleName}'
   UNION
   SELECT a.member FROM pg_catalog.pg_auth_members AS a JOIN closure AS c ON a.roleid = c.oid
)
SELECT COALESCE(pg_catalog.array_agg(x.rolname ORDER BY x.rolname COLLATE ""C""), ARRAY[]::text[])
FROM (
   SELECT r.rolname::text AS rolname
   FROM closure AS c
   JOIN pg_catalog.pg_roles AS r ON r.oid = c.oid
   WHERE NOT ({isSource})
   UNION
   SELECT rolname::text FROM pg_catalog.pg_roles WHERE rolname = '{AlertSourceGroupRoleName}' AND rolcanlogin
) AS x";
    }

    /// <summary>
    /// Reads <see cref="AlertSourceGroupExtrasSql"/> on <paramref name="connection"/> (#5654). The managed pg_hba step writes the
    /// <c>+darling_alert_sources</c> line only when this is empty.
    /// </summary>
    internal static async Task<IReadOnlyList<string>> ReadAlertSourceGroupExtrasAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        /* Its own short transaction with search_path set to pg_catalog, pg_temp, as the verbs' own transactions are: the add and
           rotate verbs run this as the store owner right after they commit, and no function another role made in a schema on
           the session's path (public on a store whose PUBLIC still holds CREATE there) can stand in for a catalog one. */
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (var path = new NpgsqlCommand("SET LOCAL search_path = pg_catalog, pg_temp", connection, transaction))
        {
            await path.ExecuteNonQueryAsync(ct);
        }

        bool registryExists;
        await using (var probe = new NpgsqlCommand(AlertSourceRegistryProbeSql, connection, transaction))
        {
            registryExists = (bool)(await probe.ExecuteScalarAsync(ct))!;
        }

        string[] extras;
        await using (var command = new NpgsqlCommand(AlertSourceGroupExtrasSql(PgSchemaGenerator.ConfigSchema, registryExists), connection, transaction))
        {
            extras = (string[])(await command.ExecuteScalarAsync(ct))!;
        }

        await transaction.CommitAsync(ct);
        return extras;
    }

    /// <summary>The argument types of <c>config.insert_known_pattern</c> (#6334), in order. The one place the signature is spelled for the GRANT.</summary>
    internal const string InsertKnownPatternSignature = "integer, text, time, text, integer, text, text, timestamp";

    /// <summary>The argument types of <c>config.update_known_pattern</c> (#6334), in order.</summary>
    internal const string UpdateKnownPatternSignature = "bigint, integer, text, time, text, integer, text, timestamp, text";

    /// <summary>The argument types of <c>config.update_known_pattern_if_unchanged</c> (#14605), in order.</summary>
    internal const string UpdateKnownPatternIfUnchangedSignature = UpdateKnownPatternSignature + ", timestamp";

    /// <summary>
    /// The <c>SECURITY DEFINER</c> functions (#6334) that write <c>config.config_known_patterns</c>, which no reader role may write directly.
    /// The caller adds the <c>GRANT EXECUTE</c> (#6398). The body runs as the owner, so the <c>config_version</c> trigger needs no caller grant
    /// on <c>config_service</c>. A server_id naming no registered server is refused (DL404). The <c>_if_unchanged</c> update writes nothing
    /// once the entry's last edit (its add, when never edited) is another time. Two releases can share one store, and an added argument with a
    /// default makes the older call ambiguous (42725), so a new argument needs a function with a new name (#14605).
    /// </summary>
    internal static string BuildKnownPatternFunctionsSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.insert_known_pattern(
   p_server_id integer,
   p_metric_name text,
   p_time_of_day time,
   p_time_zone text,
   p_window_minutes integer,
   p_note text,
   p_created_by text,
   p_expires_at_utc timestamp)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_id bigint;
   v_count bigint;
BEGIN
   IF p_server_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_server_id) THEN
      RAISE EXCEPTION 'No monitored server with that id.' USING ERRCODE = 'DL404';
   END IF;
   SELECT count(*) INTO v_count FROM {config}.config_known_patterns;
   IF v_count >= {PerformanceMonitor.Common.KnownPatterns.KnownPatternMatcher.MaxEntries} THEN
      RAISE EXCEPTION 'Known patterns are capped at {PerformanceMonitor.Common.KnownPatterns.KnownPatternMatcher.MaxEntries} entries and % exist. Delete entries you no longer need to make room.', v_count USING ERRCODE = 'DL409';
   END IF;
   INSERT INTO {config}.config_known_patterns
      (server_id, metric_name, time_of_day, time_zone, window_minutes, note, created_by, expires_at_utc)
   VALUES
      (p_server_id, p_metric_name, p_time_of_day, p_time_zone, p_window_minutes, p_note, p_created_by, p_expires_at_utc)
   RETURNING id INTO v_id;
   RETURN v_id;
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.insert_known_pattern({InsertKnownPatternSignature}) FROM PUBLIC;
DROP FUNCTION IF EXISTS {config}.update_known_pattern(bigint, integer, text, time, text, integer, text, timestamp);
DROP FUNCTION IF EXISTS {config}.update_known_pattern(bigint, integer, text, time, text, integer, text, timestamp, text, timestamp);
CREATE OR REPLACE FUNCTION {config}.update_known_pattern(
   p_id bigint,
   p_server_id integer,
   p_metric_name text,
   p_time_of_day time,
   p_time_zone text,
   p_window_minutes integer,
   p_note text,
   p_expires_at_utc timestamp,
   p_updated_by text)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_rows bigint;
BEGIN
   IF p_server_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_server_id) THEN
      RAISE EXCEPTION 'No monitored server with that id.' USING ERRCODE = 'DL404';
   END IF;
   UPDATE {config}.config_known_patterns
      SET server_id = p_server_id, metric_name = p_metric_name, time_of_day = p_time_of_day, time_zone = p_time_zone,
          window_minutes = p_window_minutes, note = p_note, expires_at_utc = p_expires_at_utc,
          updated_by = p_updated_by, updated_at_utc = pg_catalog.now() AT TIME ZONE 'UTC'
    WHERE id = p_id;
   GET DIAGNOSTICS v_rows = ROW_COUNT;
   RETURN v_rows > 0;
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.update_known_pattern({UpdateKnownPatternSignature}) FROM PUBLIC;
CREATE OR REPLACE FUNCTION {config}.update_known_pattern_if_unchanged(
   p_id bigint,
   p_server_id integer,
   p_metric_name text,
   p_time_of_day time,
   p_time_zone text,
   p_window_minutes integer,
   p_note text,
   p_expires_at_utc timestamp,
   p_updated_by text,
   p_expected_updated_at timestamp)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
BEGIN
   PERFORM 1 FROM {config}.config_known_patterns
    WHERE id = p_id AND coalesce(updated_at_utc, created_at_utc) = p_expected_updated_at
      FOR UPDATE;
   IF NOT FOUND THEN
      RETURN false;
   END IF;
   RETURN {config}.update_known_pattern(
      p_id, p_server_id, p_metric_name, p_time_of_day, p_time_zone, p_window_minutes, p_note, p_expires_at_utc, p_updated_by);
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.update_known_pattern_if_unchanged({UpdateKnownPatternIfUnchangedSignature}) FROM PUBLIC;
CREATE OR REPLACE FUNCTION {config}.delete_known_pattern(p_id bigint)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_rows bigint;
BEGIN
   DELETE FROM {config}.config_known_patterns WHERE id = p_id;
   GET DIAGNOSTICS v_rows = ROW_COUNT;
   RETURN v_rows > 0;
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.delete_known_pattern(bigint) FROM PUBLIC;";

    /// <summary>
    /// The <c>SECURITY DEFINER</c> function (#3334) that lets viewer/mcp write the one resolution row a custom-alert rule delete records in
    /// <c>config_alert_log</c>, without a blanket INSERT grant that would let them fabricate history. The write matches
    /// <c>PgAlertHistoryStore.RecordAlertAsync</c> for a <c>BuildResolutionRecord</c>, except it is pinned to a no-channel row, because a grantee
    /// must never write a row claiming a delivery. The caller adds the <c>GRANT EXECUTE</c>.
    /// </summary>
    internal static string BuildCustomAlertResolveFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.record_custom_alert_resolution(
   p_server_id integer,
   p_server_name text,
   p_metric_name text,
   p_detail_text text)
RETURNS void
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
   INSERT INTO {config}.config_alert_log
      (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
       alert_sent, notification_type, send_error, muted, detail_text, context_json)
   VALUES
      ((now() AT TIME ZONE 'UTC'), p_server_id, p_server_name, p_metric_name, 0, 0,
       false, 'none', NULL, false, p_detail_text, NULL);
$fn$;
REVOKE ALL ON FUNCTION {config}.record_custom_alert_resolution(integer, text, text, text) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER function (#5941) the web route and the MCP tool queue a <c>snapshot_now</c> command through: a fixed command type,
    /// a server id and an optional list of collector names. REVOKEd from PUBLIC here, and the caller adds the GRANT EXECUTE.
    /// </summary>
    internal static string BuildRequestSnapshotNowFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.request_snapshot_now(
   p_server_id integer,
   p_args_json text,
   p_requested_by text)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_args jsonb;
   v_id bigint;
   v_last_status text;
   v_last_at timestamp;
BEGIN
   -- The one-request-at-a-time rule below reads the newest row of its kind with a fresh snapshot per statement. A transaction that
   -- keeps one snapshot (REPEATABLE READ and up) could miss a row another session just queued, so it is refused.
   IF current_setting('transaction_isolation') <> 'read committed' THEN
      RAISE EXCEPTION 'This request must run at the READ COMMITTED isolation level.' USING ERRCODE = 'DL400';
   END IF;
   IF p_server_id IS NULL OR NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_server_id) THEN
      RAISE EXCEPTION 'No monitored server with that id.' USING ERRCODE = 'DL404';
   END IF;
   IF p_args_json IS NOT NULL THEN
      v_args := p_args_json::jsonb;
      IF jsonb_typeof(v_args) IS DISTINCT FROM 'object'
         OR EXISTS (SELECT 1 FROM jsonb_object_keys(v_args) AS k(key) WHERE k.key <> 'collectors')
         OR jsonb_typeof(v_args -> 'collectors') IS DISTINCT FROM 'array'
         OR jsonb_array_length(v_args -> 'collectors') > 200
         OR EXISTS (SELECT 1 FROM jsonb_array_elements(v_args -> 'collectors') AS e(value)
                    WHERE jsonb_typeof(e.value) <> 'string' OR length(e.value #>> '{{}}') > 100) THEN
         RAISE EXCEPTION 'The only argument is a list of collector names.' USING ERRCODE = 'DL400';
      END IF;
   END IF;
   -- The same guard the service applies (#5941 review): one run at a time per server, and not within 60 seconds of the last
   -- request for it, so a holder of the viewer or mcp login cannot queue rows without limit. One lock per server makes the
   -- check and the insert one step.
   -- Never blocks (provisioning rule): a request that holds the lock for this server is a concurrent request, which is the
   -- same conflict as a pending row, so this refuses with the same DL409 instead of waiting.
   IF NOT pg_try_advisory_xact_lock(5941, p_server_id) THEN
      RAISE EXCEPTION 'A collector run for this server is already queued or running.' USING ERRCODE = 'DL409';
   END IF;
   SELECT c.status, c.created_at INTO v_last_status, v_last_at
   FROM {config}.config_command AS c
   WHERE c.command_type = 'snapshot_now' AND c.target_server_id = p_server_id
   ORDER BY c.command_id DESC
   LIMIT 1;
   IF v_last_status IN ('pending', 'in_progress') THEN
      RAISE EXCEPTION 'A collector run for this server is already queued or running.' USING ERRCODE = 'DL409';
   END IF;
   IF v_last_at IS NOT NULL AND v_last_at > (now() AT TIME ZONE 'UTC') - interval '60 seconds' THEN
      RAISE EXCEPTION 'A collector run was requested for this server less than 60 seconds ago.'
         USING ERRCODE = 'DL429',
               HINT = to_char(v_last_at + interval '60 seconds', 'YYYY-MM-DD') || 'T' || to_char(v_last_at + interval '60 seconds', 'HH24:MI:SS') || 'Z';
   END IF;
   INSERT INTO {config}.config_command (requested_by, command_type, target_server_id, args_json, status, created_at)
   VALUES (left(COALESCE(p_requested_by, 'web'), 200), 'snapshot_now', p_server_id, v_args, 'pending', (now() AT TIME ZONE 'UTC'))
   RETURNING command_id INTO v_id;
   RETURN v_id;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.request_snapshot_now(integer, text, text) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER function (#6386) the web route queues a <c>fetch_active_queries</c> command through. One request per server at a
    /// time and not within 10 seconds of the last, so a viewer login cannot fill the queue. The caller adds the GRANT EXECUTE.
    /// </summary>
    internal static string BuildRequestActiveQueriesLiveFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.request_active_queries_live(
   p_server_id integer,
   p_requested_by text)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_id bigint;
   v_last_status text;
   v_last_at timestamp;
BEGIN
   -- The one-request-at-a-time rule below reads the newest row of its kind with a fresh snapshot per statement. A transaction that
   -- keeps one snapshot (REPEATABLE READ and up) could miss a row another session just queued, so it is refused.
   IF current_setting('transaction_isolation') <> 'read committed' THEN
      RAISE EXCEPTION 'This request must run at the READ COMMITTED isolation level.' USING ERRCODE = 'DL400';
   END IF;
   IF p_server_id IS NULL OR NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_server_id) THEN
      RAISE EXCEPTION 'No monitored server with that id.' USING ERRCODE = 'DL404';
   END IF;
   -- Never blocks (provisioning rule): a request that holds the lock for this server is a concurrent request, which is the same
   -- conflict as a pending row, so this refuses with DL409 instead of waiting.
   IF NOT pg_try_advisory_xact_lock(6386, p_server_id) THEN
      RAISE EXCEPTION 'A live active-queries read for this server is already queued or running.' USING ERRCODE = 'DL409';
   END IF;
   SELECT c.status, c.created_at INTO v_last_status, v_last_at
   FROM {config}.config_command AS c
   WHERE c.command_type = 'fetch_active_queries' AND c.target_server_id = p_server_id
   ORDER BY c.command_id DESC
   LIMIT 1;
   IF v_last_status IN ('pending', 'in_progress') THEN
      RAISE EXCEPTION 'A live active-queries read for this server is already queued or running.' USING ERRCODE = 'DL409';
   END IF;
   IF v_last_at IS NOT NULL AND v_last_at > (now() AT TIME ZONE 'UTC') - interval '10 seconds' THEN
      RAISE EXCEPTION 'A live active-queries read was requested for this server less than 10 seconds ago.'
         USING ERRCODE = 'DL429',
               HINT = to_char(v_last_at + interval '10 seconds', 'YYYY-MM-DD') || 'T' || to_char(v_last_at + interval '10 seconds', 'HH24:MI:SS') || 'Z';
   END IF;
   -- Finished results do not pile up: a result carries the plan XML with no size cap and the web never deletes the row it reads, so each
   -- request first removes this server's finished live reads that finished more than an hour ago. Only terminal rows
   -- (succeeded or failed) with a completed_at are touched, so a pending or running row and every other command type stay. The Viewer
   -- reads and deletes its own row within seconds, far inside the hour.
   DELETE FROM {config}.config_command
   WHERE command_type = 'fetch_active_queries' AND target_server_id = p_server_id
     AND status IN ('succeeded', 'failed')
     AND completed_at < (now() AT TIME ZONE 'UTC') - interval '1 hour';
   INSERT INTO {config}.config_command (requested_by, command_type, target_server_id, args_json, status, created_at)
   VALUES (left(COALESCE(p_requested_by, 'web'), 200), 'fetch_active_queries', p_server_id, NULL, 'pending', (now() AT TIME ZONE 'UTC'))
   RETURNING command_id INTO v_id;
   RETURN v_id;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.request_active_queries_live(integer, text) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER function (#6389) the web route queues an <c>analyze_now</c> command through. The requested_by label is unchecked,
    /// since the web host and a locked-down Viewer share the viewer login. One request per server at a time and not within 15 seconds of the
    /// last, under the advisory lock key the MCP analyze_now takes. The caller adds the GRANT EXECUTE.
    /// </summary>
    internal static string BuildRequestAnalyzeNowFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.request_analyze_now(
   p_server_id integer,
   p_requested_by text)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_id bigint;
   v_last_status text;
   v_last_at timestamp;
BEGIN
   -- The one-request-at-a-time rule below reads the newest row of its kind with a fresh snapshot per statement. A transaction that
   -- keeps one snapshot (REPEATABLE READ and up) could miss a row another session just queued, so it is refused.
   IF current_setting('transaction_isolation') <> 'read committed' THEN
      RAISE EXCEPTION 'This request must run at the READ COMMITTED isolation level.' USING ERRCODE = 'DL400';
   END IF;
   IF p_server_id IS NULL OR NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_server_id) THEN
      RAISE EXCEPTION 'No monitored server with that id.' USING ERRCODE = 'DL404';
   END IF;
   -- Never blocks (provisioning rule): a request that holds the lock for this server is a concurrent request, which is the same
   -- conflict as a pending row, so this refuses with DL409 instead of waiting. The key is the one config.request_mcp_command takes
   -- for an analyze_now on this server, so a web click and an MCP call for the same server share one guard.
   IF NOT pg_try_advisory_xact_lock(6230, hashtext('analyze_now:' || p_server_id::text)) THEN
      RAISE EXCEPTION 'An analysis run for this server is already queued or running.' USING ERRCODE = 'DL409';
   END IF;
   SELECT c.status, c.created_at INTO v_last_status, v_last_at
   FROM {config}.config_command AS c
   WHERE c.command_type = 'analyze_now' AND c.target_server_id = p_server_id
   ORDER BY c.command_id DESC
   LIMIT 1;
   IF v_last_status IN ('pending', 'in_progress') THEN
      RAISE EXCEPTION 'An analysis run for this server is already queued or running.' USING ERRCODE = 'DL409';
   END IF;
   IF v_last_at IS NOT NULL AND v_last_at > (now() AT TIME ZONE 'UTC') - interval '15 seconds' THEN
      RAISE EXCEPTION 'An analysis run was requested for this server less than 15 seconds ago.'
         USING ERRCODE = 'DL429',
               HINT = to_char(v_last_at + interval '15 seconds', 'YYYY-MM-DD') || 'T' || to_char(v_last_at + interval '15 seconds', 'HH24:MI:SS') || 'Z';
   END IF;
   INSERT INTO {config}.config_command (requested_by, command_type, target_server_id, args_json, status, created_at)
   VALUES (left(COALESCE(p_requested_by, 'web'), 200), 'analyze_now', p_server_id, NULL, 'pending', (now() AT TIME ZONE 'UTC'))
   RETURNING command_id INTO v_id;
   RETURN v_id;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.request_analyze_now(integer, text) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER functions (#6231) the MCP notification route tools write through, since <c>mcp</c> holds no INSERT on the table and
    /// no SELECT or UPDATE on its destination columns. Update never writes a destination, changes the match or scope only on a route with no
    /// agent setting, and refuses an agent route unless the actor is an operator-class token (#6542). The caller grants EXECUTE to mcp only.
    /// </summary>
    internal static string BuildNotificationRouteFunctionsSql(string config) => $@"
-- #6928 (V229): p_severities joins the argument list, so the six-argument function is dropped and stays uncallable. NULL is both.
DROP FUNCTION IF EXISTS {config}.create_notification_route(text, boolean, integer, integer, boolean, integer);
-- #6979 (V233): p_report_notice joins the argument list, so the seven-argument function is dropped and stays uncallable. NULL is off.
DROP FUNCTION IF EXISTS {config}.create_notification_route(text, boolean, integer, integer, boolean, integer, text);
-- #7656 (V252): p_slack_bot_channel joins the argument list, so the eight-argument function is dropped and stays uncallable. NULL is none.
DROP FUNCTION IF EXISTS {config}.create_notification_route(text, boolean, integer, integer, boolean, integer, text, text);
CREATE OR REPLACE FUNCTION {config}.create_notification_route(
   p_metric_match text,
   p_enabled boolean,
   p_scope_server_id integer,
   p_scope_tag_id integer,
   p_send_resolutions boolean,
   p_fallback_route_id integer,
   p_severities text DEFAULT NULL,
   p_report_notice text DEFAULT NULL,
   p_slack_bot_channel text DEFAULT NULL)
RETURNS integer
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_match text := btrim(COALESCE(p_metric_match, ''));
   v_severities text := lower(btrim(COALESCE(p_severities, 'both')));
   v_report_notice text := lower(btrim(COALESCE(p_report_notice, 'off')));
   v_slack_bot_channel text := btrim(COALESCE(p_slack_bot_channel, ''));
   v_id integer;
BEGIN
   IF v_severities NOT IN ('both', 'critical', 'warning') THEN
      RAISE EXCEPTION 'severities is critical, warning or both.' USING ERRCODE = 'DL400';
   END IF;
   IF v_report_notice NOT IN ('off', 'needs_person_or_change', 'all') THEN
      RAISE EXCEPTION 'report_notice is off, needs_person_or_change or all.' USING ERRCODE = 'DL400';
   END IF;
   IF v_slack_bot_channel <> '' AND v_slack_bot_channel !~ '^[CG][A-Z0-9]{{1,31}}$' THEN
      RAISE EXCEPTION 'The Slack bot channel is a channel id: C or G, then capital letters and digits (for example C0123ABCDEF), or blank for none. Not the channel''s name.' USING ERRCODE = 'DL400';
   END IF;
   IF v_match = '' THEN
      RAISE EXCEPTION 'Choose a family or enter an exact metric name.' USING ERRCODE = 'DL400';
   END IF;
   IF p_scope_server_id IS NOT NULL AND p_scope_tag_id IS NOT NULL THEN
      RAISE EXCEPTION 'A route is scoped to one server or one tag, not both.' USING ERRCODE = 'DL400';
   END IF;
   IF v_match = '*' AND p_scope_server_id IS NULL AND p_scope_tag_id IS NULL THEN
      RAISE EXCEPTION 'Every metric (*) needs a server or a tag scope. Pick one, or choose a family or an exact metric.' USING ERRCODE = 'DL400';
   END IF;
   IF p_scope_server_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_scope_server_id) THEN
      RAISE EXCEPTION 'No monitored server has that server_id.' USING ERRCODE = 'DL404';
   END IF;
   IF p_scope_tag_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM {config}.server_tags WHERE id = p_scope_tag_id) THEN
      RAISE EXCEPTION 'No server tag has that id.' USING ERRCODE = 'DL404';
   END IF;
   IF p_fallback_route_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE route_id = p_fallback_route_id) THEN
      RAISE EXCEPTION 'The fallback route does not exist.' USING ERRCODE = 'DL404';
   END IF;
   -- Every destination column keeps its empty default, so the route has no destinations of its own: each channel
   -- goes where it went before (the next matching route, else the Settings channels), and no caller of this function can name a URL, a key or an address list.
   -- The agent columns keep their defaults too: this function never makes an agent route.
   INSERT INTO {config}.config_notification_routes
      (metric_match, enabled, scope_server_id, scope_tag_id, send_resolutions, fallback_route_id, severities, report_notice, slack_bot_channel, modified_at)
   VALUES
      (v_match, COALESCE(p_enabled, true), p_scope_server_id, p_scope_tag_id, p_send_resolutions, p_fallback_route_id, v_severities, v_report_notice, v_slack_bot_channel,
       (now() AT TIME ZONE 'UTC'))
   RETURNING route_id INTO v_id;
   RETURN v_id;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.create_notification_route(text, boolean, integer, integer, boolean, integer, text, text, text) FROM PUBLIC;
-- #6542 part 2: the actor is an argument now and the before row comes back, so the old signature is dropped and stays uncallable.
DROP FUNCTION IF EXISTS {config}.update_notification_route(integer, text[], text, boolean, integer, integer, boolean, integer);
-- #6928 (V229): p_severities joins the argument list, so the nine-argument function is dropped and stays uncallable. It is read only when
-- p_columns names severities.
DROP FUNCTION IF EXISTS {config}.update_notification_route(integer, text, text[], text, boolean, integer, integer, boolean, integer);
-- #6979 (V233): p_report_notice joins the argument list, so the ten-argument function is dropped and stays uncallable. It is read only when
-- p_columns names report_notice.
DROP FUNCTION IF EXISTS {config}.update_notification_route(integer, text, text[], text, boolean, integer, integer, boolean, integer, text);
-- #7656 (V252): p_slack_bot_channel joins the argument list, so the eleven-argument function is dropped and stays uncallable. It is read only when
-- p_columns names slack_bot_channel.
DROP FUNCTION IF EXISTS {config}.update_notification_route(integer, text, text[], text, boolean, integer, integer, boolean, integer, text, text);
CREATE OR REPLACE FUNCTION {config}.update_notification_route(
   p_route_id integer,
   p_actor text,
   p_columns text[],
   p_metric_match text,
   p_enabled boolean,
   p_scope_server_id integer,
   p_scope_tag_id integer,
   p_send_resolutions boolean,
   p_fallback_route_id integer,
   p_severities text DEFAULT NULL,
   p_report_notice text DEFAULT NULL,
   p_slack_bot_channel text DEFAULT NULL)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_row {config}.config_notification_routes%ROWTYPE;
   -- #6542 part 2: an operator-class MCP token (MCP is full admin) changes a route with an agent setting too. Every token connects as the
   -- same mcp role, so this is the label the service passes, and the service's own tool gate is what holds an agent token away.
   v_operator boolean := COALESCE(p_actor ~ '^operator:([A-Za-z0-9._: -]{{1,64}}|personal token [A-Za-z0-9._:-]{{1,64}} of [^[:cntrl:]]{{1,207}})$', false);
   v_match text;
   v_enabled boolean;
   v_server integer;
   v_tag integer;
   v_resolutions boolean;
   v_fallback integer;
   v_severities text;
   v_report_notice text;
   v_slack_bot_channel text;
BEGIN
   IF p_columns IS NULL OR cardinality(p_columns) = 0
      OR EXISTS (SELECT 1 FROM unnest(p_columns) AS c(name)
                 WHERE c.name IS NULL OR c.name NOT IN ('metric_match', 'enabled', 'scope', 'send_resolutions', 'fallback_route_id', 'severities', 'report_notice', 'slack_bot_channel')) THEN
      RAISE EXCEPTION 'The columns to change are metric_match, enabled, scope, send_resolutions, fallback_route_id, severities, report_notice and slack_bot_channel.' USING ERRCODE = 'DL400';
   END IF;
   -- The row is read again here, under its lock, so the agent-route refusal and every check below are on what is stored now
   -- and not on what the caller read a moment ago.
   SELECT * INTO v_row FROM {config}.config_notification_routes WHERE route_id = p_route_id FOR UPDATE;
   IF NOT FOUND THEN
      RAISE EXCEPTION 'No notification route has that route_id.' USING ERRCODE = 'DL404';
   END IF;
   IF v_row.agent_level IS NOT NULL AND v_row.agent_level >= 1 AND NOT v_operator THEN
      RAISE EXCEPTION 'That route is an agent route: it is changed in the Viewer, not over MCP.' USING ERRCODE = 'DL403';
   END IF;
   -- What a route matches and which servers it covers decide which servers an agent route covers, so a route with an
   -- explicit agent setting (Off included) keeps both in the Viewer. A route's own destinations do not stop a change
   -- to what it matches: the destinations are set over MCP too. (#6231)
   IF ('metric_match' = ANY (p_columns) OR 'scope' = ANY (p_columns) OR 'severities' = ANY (p_columns)) AND v_row.agent_level IS NOT NULL AND NOT v_operator THEN
      RAISE EXCEPTION 'That route has an agent setting (Off), so what it matches and which servers it covers are changed in the Viewer or on the web dashboard, not over MCP. Turning it on, send_resolutions and fallback_route_id can still be changed here.' USING ERRCODE = 'DL403';
   END IF;
   -- An Off route keeps servers away from a broader agent route, so turning it off widens agent coverage: that is done in the Viewer
   -- or on the web dashboard. Turning it on stays here. (#6281)
   IF 'enabled' = ANY (p_columns) AND v_row.agent_level IS NOT NULL AND COALESCE(p_enabled, v_row.enabled) = false AND NOT v_operator THEN
      RAISE EXCEPTION 'That route has an agent setting (Off), so turning it off is done in the Viewer or on the web dashboard, not over MCP. Turning it on can still be done here.' USING ERRCODE = 'DL403';
   END IF;
   v_match := CASE WHEN 'metric_match' = ANY (p_columns) THEN btrim(COALESCE(p_metric_match, '')) ELSE v_row.metric_match END;
   v_enabled := CASE WHEN 'enabled' = ANY (p_columns) THEN COALESCE(p_enabled, v_row.enabled) ELSE v_row.enabled END;
   v_server := CASE WHEN 'scope' = ANY (p_columns) THEN p_scope_server_id ELSE v_row.scope_server_id END;
   v_tag := CASE WHEN 'scope' = ANY (p_columns) THEN p_scope_tag_id ELSE v_row.scope_tag_id END;
   v_resolutions := CASE WHEN 'send_resolutions' = ANY (p_columns) THEN p_send_resolutions ELSE v_row.send_resolutions END;
   v_fallback := CASE WHEN 'fallback_route_id' = ANY (p_columns) THEN p_fallback_route_id ELSE v_row.fallback_route_id END;
   v_severities := CASE WHEN 'severities' = ANY (p_columns) THEN lower(btrim(COALESCE(p_severities, ''))) ELSE v_row.severities END;
   IF v_severities NOT IN ('both', 'critical', 'warning') THEN
      RAISE EXCEPTION 'severities is critical, warning or both.' USING ERRCODE = 'DL400';
   END IF;
   v_report_notice := CASE WHEN 'report_notice' = ANY (p_columns) THEN lower(btrim(COALESCE(p_report_notice, ''))) ELSE v_row.report_notice END;
   IF v_report_notice NOT IN ('off', 'needs_person_or_change', 'all') THEN
      RAISE EXCEPTION 'report_notice is off, needs_person_or_change or all.' USING ERRCODE = 'DL400';
   END IF;
   v_slack_bot_channel := CASE WHEN 'slack_bot_channel' = ANY (p_columns) THEN btrim(COALESCE(p_slack_bot_channel, '')) ELSE v_row.slack_bot_channel END;
   IF v_slack_bot_channel <> '' AND v_slack_bot_channel !~ '^[CG][A-Z0-9]{{1,31}}$' THEN
      RAISE EXCEPTION 'The Slack bot channel is a channel id: C or G, then capital letters and digits (for example C0123ABCDEF), or blank for none. Not the channel''s name.' USING ERRCODE = 'DL400';
   END IF;
   IF v_match = '' THEN
      RAISE EXCEPTION 'Choose a family or enter an exact metric name.' USING ERRCODE = 'DL400';
   END IF;
   IF v_server IS NOT NULL AND v_tag IS NOT NULL THEN
      RAISE EXCEPTION 'A route is scoped to one server or one tag, not both.' USING ERRCODE = 'DL400';
   END IF;
   IF v_match = '*' AND v_server IS NULL AND v_tag IS NULL THEN
      RAISE EXCEPTION 'Every metric (*) needs a server or a tag scope. Pick one, or choose a family or an exact metric.' USING ERRCODE = 'DL400';
   END IF;
   IF v_server IS NOT NULL AND v_server IS DISTINCT FROM v_row.scope_server_id
      AND NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = v_server) THEN
      RAISE EXCEPTION 'No monitored server has that server_id.' USING ERRCODE = 'DL404';
   END IF;
   IF v_tag IS NOT NULL AND v_tag IS DISTINCT FROM v_row.scope_tag_id
      AND NOT EXISTS (SELECT 1 FROM {config}.server_tags WHERE id = v_tag) THEN
      RAISE EXCEPTION 'No server tag has that id.' USING ERRCODE = 'DL404';
   END IF;
   IF v_fallback IS NOT NULL AND v_fallback = p_route_id THEN
      RAISE EXCEPTION 'A route cannot be its own fallback route.' USING ERRCODE = 'DL400';
   END IF;
   IF v_fallback IS NOT NULL AND v_fallback IS DISTINCT FROM v_row.fallback_route_id
      AND NOT EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE route_id = v_fallback) THEN
      RAISE EXCEPTION 'The fallback route does not exist.' USING ERRCODE = 'DL404';
   END IF;
   -- #7109: the Level 3 route with approval off is not made or kept live by an MCP change. The caller read the approval a moment ago, so the
   -- stored value is checked again here, under the lock: a person who saved approval off after that read leaves a route this call must not
   -- enable or reshape. A person in the Viewer or on the web writes the table on their own login and is not held to this.
   IF v_operator AND v_row.agent_level = 3 AND v_row.action_approval = 'off'
      AND (('enabled' = ANY (p_columns) AND v_enabled) OR 'metric_match' = ANY (p_columns) OR 'scope' = ANY (p_columns) OR 'severities' = ANY (p_columns)) THEN
      RAISE EXCEPTION 'Route % is a Level 3 route with action approval off, so it is not enabled, and its match, scope or severities are not changed, over MCP. A person can make this change in the Viewer or on the web dashboard, or set action_approval to required here first.', p_route_id USING ERRCODE = 'DL403';
   END IF;
   -- The one UPDATE names no destination column: the sealed webhook values, the key, the signing keys and the address list
   -- stay exactly as stored.
   UPDATE {config}.config_notification_routes
      SET metric_match = v_match,
          enabled = v_enabled,
          scope_server_id = v_server,
          scope_tag_id = v_tag,
          send_resolutions = v_resolutions,
          fallback_route_id = v_fallback,
          severities = v_severities,
          report_notice = v_report_notice,
          slack_bot_channel = v_slack_bot_channel,
          modified_at = (now() AT TIME ZONE 'UTC')
    WHERE route_id = p_route_id;
   -- The row as it was before this change, in the journal's words: set_notification_route_agent journals it as the before of a
   -- route_agent_changed row in the same transaction, so a match or scope change made with the agent fields is named in the row.
   RETURN jsonb_build_object(
      'metric_match', btrim(v_row.metric_match), 'scope_server_id', v_row.scope_server_id, 'scope_tag_id', v_row.scope_tag_id,
      'agent_level', v_row.agent_level, 'agent_max_per_hour', v_row.agent_max_per_hour, 'agent_max_per_day', v_row.agent_max_per_day,
      'agent_lease_minutes', v_row.agent_lease_minutes, 'agent_expiry_minutes', v_row.agent_expiry_minutes, 'enabled', v_row.enabled,
      'severities', v_row.severities, 'report_notice', v_row.report_notice, 'slack_bot_channel', v_row.slack_bot_channel,
      'action_approval', v_row.action_approval, 'approval_single_person', v_row.approval_single_person);
END
$fn$;
REVOKE ALL ON FUNCTION {config}.update_notification_route(integer, text, text[], text, boolean, integer, integer, boolean, integer, text, text, text) FROM PUBLIC;
-- #6542: a named operator token sets a route's agent level, its four limits and its fallback over MCP through this function, and
-- the change is journaled as route_agent_changed under the token's name (operator:<name>), in the same transaction. Levels 0 to 3 are
-- set here (MCP is full admin). A level 3 server action still needs that server's switch (config_server_actions) and its remediation login.
-- p_before is the row update_notification_route returned in the same transaction, so the journal row names a match, scope or enabled change
-- made in the same call. The old signature is dropped and stays uncallable.
DROP FUNCTION IF EXISTS {config}.set_notification_route_agent(integer, text, text[], integer, integer, integer, integer, integer, integer, boolean);
-- #7109 (V238): p_action_approval and p_approval_single_person join the argument list, so the eleven-argument function is dropped and
-- stays uncallable. MCP can turn approval on but never off: action_approval goes only to required, approval_single_person only to false.
DROP FUNCTION IF EXISTS {config}.set_notification_route_agent(integer, text, text[], integer, integer, integer, integer, integer, integer, boolean, jsonb);
CREATE OR REPLACE FUNCTION {config}.set_notification_route_agent(
   p_route_id integer,
   p_actor text,
   p_columns text[],
   p_agent_level integer,
   p_agent_max_per_hour integer,
   p_agent_max_per_day integer,
   p_agent_lease_minutes integer,
   p_agent_expiry_minutes integer,
   p_fallback_route_id integer,
   p_created boolean,
   p_before jsonb,
   p_action_approval text DEFAULT NULL,
   p_approval_single_person boolean DEFAULT NULL)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_row {config}.config_notification_routes%ROWTYPE;
   v_level integer;
   v_hour integer;
   v_day integer;
   v_lease integer;
   v_expiry integer;
   v_fallback integer;
   v_approval text;
   v_single boolean;
   v_changed text[] := ARRAY[]::text[];
   v_before jsonb;
   v_after jsonb;
BEGIN
   IF p_actor IS NULL OR p_actor !~ '^operator:([A-Za-z0-9._: -]{{1,64}}|personal token [A-Za-z0-9._:-]{{1,64}} of [^[:cntrl:]]{{1,207}})$' THEN
      RAISE EXCEPTION 'The actor is operator: and the operator token''s name, or the single token''s identity.' USING ERRCODE = 'DL400';
   END IF;
   -- No column is allowed only with p_before: a match, scope or enabled change to a route with an agent setting is journaled on its own.
   IF p_columns IS NULL OR (cardinality(p_columns) = 0 AND p_before IS NULL)
      OR EXISTS (SELECT 1 FROM unnest(p_columns) AS c(name)
                 WHERE c.name IS NULL OR c.name NOT IN ('agent_level', 'agent_max_per_hour', 'agent_max_per_day', 'agent_lease_minutes', 'agent_expiry_minutes', 'fallback_route_id',
                                                        'action_approval', 'approval_single_person')) THEN
      RAISE EXCEPTION 'The columns to change are agent_level, agent_max_per_hour, agent_max_per_day, agent_lease_minutes, agent_expiry_minutes, fallback_route_id, action_approval and approval_single_person.' USING ERRCODE = 'DL400';
   END IF;
   SELECT * INTO v_row FROM {config}.config_notification_routes WHERE route_id = p_route_id FOR UPDATE;
   IF NOT FOUND THEN
      RAISE EXCEPTION 'No notification route has that route_id.' USING ERRCODE = 'DL404';
   END IF;
   v_level := CASE WHEN 'agent_level' = ANY (p_columns) THEN p_agent_level ELSE v_row.agent_level END;
   v_hour := CASE WHEN 'agent_max_per_hour' = ANY (p_columns) THEN p_agent_max_per_hour ELSE v_row.agent_max_per_hour END;
   v_day := CASE WHEN 'agent_max_per_day' = ANY (p_columns) THEN p_agent_max_per_day ELSE v_row.agent_max_per_day END;
   v_lease := CASE WHEN 'agent_lease_minutes' = ANY (p_columns) THEN p_agent_lease_minutes ELSE v_row.agent_lease_minutes END;
   v_expiry := CASE WHEN 'agent_expiry_minutes' = ANY (p_columns) THEN p_agent_expiry_minutes ELSE v_row.agent_expiry_minutes END;
   v_fallback := CASE WHEN 'fallback_route_id' = ANY (p_columns) THEN p_fallback_route_id ELSE v_row.fallback_route_id END;
   v_approval := CASE WHEN 'action_approval' = ANY (p_columns) THEN lower(btrim(COALESCE(p_action_approval, ''))) ELSE v_row.action_approval END;
   v_single := CASE WHEN 'approval_single_person' = ANY (p_columns) THEN COALESCE(p_approval_single_person, v_row.approval_single_person) ELSE v_row.approval_single_person END;
   -- #7109: this function is the MCP path only (the Viewer and the web write the table on their own logins), and MCP turns approval
   -- on but never off, so an alert never reaches a Level 3 route that runs an action without a person's approval through it.
   IF v_approval IS DISTINCT FROM v_row.action_approval AND v_approval IS DISTINCT FROM 'required' THEN
      RAISE EXCEPTION 'MCP sets action_approval only to required, never to off. A person turns approval off in the Viewer or on the web dashboard.' USING ERRCODE = 'DL403';
   END IF;
   IF v_single AND NOT v_row.approval_single_person THEN
      RAISE EXCEPTION 'MCP sets approval_single_person only to false, never to true. A person turns it on in the Viewer or on the web dashboard.' USING ERRCODE = 'DL403';
   END IF;
   -- #7109: the approval value is read again under the lock. A person who saved approval off after the caller's read leaves a route that this
   -- call must not raise to Level 3, or the result is a Level 3 route with no approval that nobody chose.
   IF v_level = 3 AND v_approval = 'off' AND 'agent_level' = ANY (p_columns) AND v_row.agent_level IS DISTINCT FROM 3 THEN
      RAISE EXCEPTION 'Route % has action approval off, so it is not raised to Level 3 over MCP. A person can make this change in the Viewer or on the web dashboard, or set action_approval to required in the same call.', p_route_id USING ERRCODE = 'DL403';
   END IF;
   IF v_level IS NOT NULL AND v_level NOT IN (0, 1, 2, 3) THEN
      RAISE EXCEPTION 'The agent level is Off (0), Investigate (1), Act (2) or Act on servers (3).' USING ERRCODE = 'DL400';
   END IF;
   IF v_hour IS NULL OR v_hour NOT BETWEEN 1 AND 60 THEN
      RAISE EXCEPTION 'Requests per hour must be between 1 and 60.' USING ERRCODE = 'DL400';
   END IF;
   IF v_day IS NULL OR v_day NOT BETWEEN 1 AND 500 THEN
      RAISE EXCEPTION 'Requests per day must be between 1 and 500.' USING ERRCODE = 'DL400';
   END IF;
   IF v_lease IS NULL OR v_lease NOT BETWEEN 5 AND 120 THEN
      RAISE EXCEPTION 'Lease minutes must be between 5 and 120.' USING ERRCODE = 'DL400';
   END IF;
   IF v_expiry IS NULL OR v_expiry NOT BETWEEN 15 AND 1440 THEN
      RAISE EXCEPTION 'Expiry minutes must be between 15 and 1440.' USING ERRCODE = 'DL400';
   END IF;
   IF v_fallback IS NOT NULL AND v_fallback = p_route_id THEN
      RAISE EXCEPTION 'A route cannot be its own fallback route.' USING ERRCODE = 'DL400';
   END IF;
   IF v_fallback IS NOT NULL AND v_fallback IS DISTINCT FROM v_row.fallback_route_id
      AND NOT EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE route_id = v_fallback) THEN
      RAISE EXCEPTION 'The fallback route does not exist.' USING ERRCODE = 'DL404';
   END IF;
   -- The names and their order are the Viewer's (NotificationRouteWriter.AgentChange).
   IF p_before IS NOT NULL THEN
      IF (p_before ->> 'metric_match') IS DISTINCT FROM btrim(v_row.metric_match) THEN v_changed := array_append(v_changed, 'metric_match'); END IF;
      IF (p_before ->> 'scope_server_id')::integer IS DISTINCT FROM v_row.scope_server_id THEN v_changed := array_append(v_changed, 'scope_server_id'); END IF;
      IF (p_before ->> 'scope_tag_id')::integer IS DISTINCT FROM v_row.scope_tag_id THEN v_changed := array_append(v_changed, 'scope_tag_id'); END IF;
      -- #6928: the severity filter moves alerts between agent routes, so it is named like the match and the scope. Only a route with an agent setting.
      IF (p_before ->> 'severities') IS DISTINCT FROM v_row.severities AND ((p_before ->> 'agent_level') IS NOT NULL OR v_level IS NOT NULL) THEN
         v_changed := array_append(v_changed, 'severities');
      END IF;
      -- #6979: the report notice setting decides whether the route's requests post a notice. Only a route with an agent setting.
      IF (p_before ->> 'report_notice') IS DISTINCT FROM v_row.report_notice AND ((p_before ->> 'agent_level') IS NOT NULL OR v_level IS NOT NULL) THEN
         v_changed := array_append(v_changed, 'report_notice');
      END IF;
      -- #7656: the Slack bot channel is where the route's bot posts, named like the report notice. Only a route with an agent setting.
      IF (p_before ->> 'slack_bot_channel') IS DISTINCT FROM v_row.slack_bot_channel AND ((p_before ->> 'agent_level') IS NOT NULL OR v_level IS NOT NULL) THEN
         v_changed := array_append(v_changed, 'slack_bot_channel');
      END IF;
   END IF;
   -- #7109: the approval setting and single-person approval, named like the report notice. Only a route with an agent setting.
   IF v_approval IS DISTINCT FROM v_row.action_approval AND (v_row.agent_level IS NOT NULL OR v_level IS NOT NULL) THEN
      v_changed := array_append(v_changed, 'action_approval');
   END IF;
   IF v_single IS DISTINCT FROM v_row.approval_single_person AND (v_row.agent_level IS NOT NULL OR v_level IS NOT NULL) THEN
      v_changed := array_append(v_changed, 'approval_single_person');
   END IF;
   IF v_level IS DISTINCT FROM v_row.agent_level THEN v_changed := array_append(v_changed, 'agent_level'); END IF;
   IF v_hour IS DISTINCT FROM v_row.agent_max_per_hour THEN v_changed := array_append(v_changed, 'agent_max_per_hour'); END IF;
   IF v_day IS DISTINCT FROM v_row.agent_max_per_day THEN v_changed := array_append(v_changed, 'agent_max_per_day'); END IF;
   IF v_lease IS DISTINCT FROM v_row.agent_lease_minutes THEN v_changed := array_append(v_changed, 'agent_lease_minutes'); END IF;
   IF v_expiry IS DISTINCT FROM v_row.agent_expiry_minutes THEN v_changed := array_append(v_changed, 'agent_expiry_minutes'); END IF;
   IF p_before IS NOT NULL AND ((p_before ->> 'agent_level') IS NOT NULL OR v_level IS NOT NULL)
      AND (p_before ->> 'enabled')::boolean IS DISTINCT FROM v_row.enabled THEN
      v_changed := array_append(v_changed, 'enabled');
   END IF;
   UPDATE {config}.config_notification_routes
      SET agent_level = v_level::smallint,
          agent_max_per_hour = v_hour,
          agent_max_per_day = v_day,
          agent_lease_minutes = v_lease,
          agent_expiry_minutes = v_expiry,
          fallback_route_id = v_fallback,
          action_approval = v_approval,
          approval_single_person = v_single,
          modified_at = (now() AT TIME ZONE 'UTC')
    WHERE route_id = p_route_id;
   -- The journal row the Viewer's save writes (NotificationRouteWriter.AgentChange): a new route journals only when it sets a level,
   -- an edit when a level or a limit changed. A fallback alone changes no agent coverage, so it is not journaled, as in the Viewer.
   IF (COALESCE(p_created, false) AND v_level IS NOT NULL) OR (NOT COALESCE(p_created, false) AND cardinality(v_changed) > 0) THEN
      v_before := CASE WHEN COALESCE(p_created, false) THEN NULL WHEN p_before IS NOT NULL THEN p_before ELSE jsonb_build_object(
         'metric_match', btrim(v_row.metric_match), 'scope_server_id', v_row.scope_server_id, 'scope_tag_id', v_row.scope_tag_id,
         'agent_level', v_row.agent_level, 'agent_max_per_hour', v_row.agent_max_per_hour, 'agent_max_per_day', v_row.agent_max_per_day,
         'agent_lease_minutes', v_row.agent_lease_minutes, 'agent_expiry_minutes', v_row.agent_expiry_minutes, 'enabled', v_row.enabled,
         'severities', v_row.severities, 'report_notice', v_row.report_notice, 'slack_bot_channel', v_row.slack_bot_channel,
         'action_approval', v_row.action_approval, 'approval_single_person', v_row.approval_single_person) END;
      v_after := jsonb_build_object(
         'metric_match', btrim(v_row.metric_match), 'scope_server_id', v_row.scope_server_id, 'scope_tag_id', v_row.scope_tag_id,
         'agent_level', v_level, 'agent_max_per_hour', v_hour, 'agent_max_per_day', v_day,
         'agent_lease_minutes', v_lease, 'agent_expiry_minutes', v_expiry, 'enabled', v_row.enabled,
         'severities', v_row.severities, 'report_notice', v_row.report_notice, 'slack_bot_channel', v_row.slack_bot_channel,
         'action_approval', v_approval, 'approval_single_person', v_single);
      INSERT INTO {config}.investigation_journal (event_time, request_id, route_id, server_id, event, actor, reason, detail)
      VALUES (now(), NULL, p_route_id, v_row.scope_server_id, 'route_agent_changed', p_actor,
              CASE WHEN COALESCE(p_created, false) THEN 'created route' ELSE 'changed ' || array_to_string(v_changed, ', ') END,
              jsonb_build_object('before', v_before, 'after', v_after));
   END IF;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.set_notification_route_agent(integer, text, text[], integer, integer, integer, integer, integer, integer, boolean, jsonb, text, boolean) FROM PUBLIC;
-- The return type changed (a previous value is now only a flag for whether one was saved), which CREATE OR REPLACE cannot do on its own.
-- #6542 part 2: the actor is an argument too, so the old signature is dropped and stays uncallable.
DROP FUNCTION IF EXISTS {config}.set_notification_route_destinations(integer, text[], text, text, text, text, text);
CREATE OR REPLACE FUNCTION {config}.set_notification_route_destinations(
   p_route_id integer,
   p_actor text,
   p_columns text[],
   p_teams_url text,
   p_slack_url text,
   p_generic_url text,
   p_pagerduty_routing_key text,
   p_smtp_recipients text)
RETURNS TABLE (prev_teams_url_set boolean, prev_slack_url_set boolean, prev_generic_url_set boolean, prev_pagerduty_routing_key_set boolean, prev_smtp_recipients_set boolean)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_row {config}.config_notification_routes%ROWTYPE;
   v_teams text;
   v_slack text;
   v_generic text;
   v_key text;
   v_recipients text;
BEGIN
   IF p_columns IS NULL OR cardinality(p_columns) = 0
      OR EXISTS (SELECT 1 FROM unnest(p_columns) AS c(name)
                 WHERE c.name IS NULL OR c.name NOT IN ('teams_url', 'slack_url', 'generic_url', 'pagerduty_routing_key', 'smtp_recipients')) THEN
      RAISE EXCEPTION 'The destinations to change are teams_url, slack_url, generic_url, pagerduty_routing_key and smtp_recipients.' USING ERRCODE = 'DL400';
   END IF;
   -- The row is read under its lock, so every check below is on what is stored now. The agent-route rule of
   -- update_notification_route holds here too: an agent route is changed in the Viewer, or by an operator-class MCP token (#6542 part 2).
   SELECT * INTO v_row FROM {config}.config_notification_routes WHERE route_id = p_route_id FOR UPDATE;
   IF NOT FOUND THEN
      RAISE EXCEPTION 'No notification route has that route_id.' USING ERRCODE = 'DL404';
   END IF;
   IF v_row.agent_level IS NOT NULL AND v_row.agent_level >= 1 AND NOT COALESCE(p_actor ~ '^operator:([A-Za-z0-9._: -]{{1,64}}|personal token [A-Za-z0-9._:-]{{1,64}} of [^[:cntrl:]]{{1,207}})$', false) THEN
      RAISE EXCEPTION 'That route is an agent route: it is changed in the Viewer, not over MCP.' USING ERRCODE = 'DL403';
   END IF;
   v_teams := CASE WHEN 'teams_url' = ANY (p_columns) THEN COALESCE(p_teams_url, '') ELSE v_row.teams_url END;
   v_slack := CASE WHEN 'slack_url' = ANY (p_columns) THEN COALESCE(p_slack_url, '') ELSE v_row.slack_url END;
   v_generic := CASE WHEN 'generic_url' = ANY (p_columns) THEN COALESCE(p_generic_url, '') ELSE v_row.generic_url END;
   v_key := CASE WHEN 'pagerduty_routing_key' = ANY (p_columns) THEN COALESCE(p_pagerduty_routing_key, '') ELSE v_row.pagerduty_routing_key END;
   v_recipients := CASE WHEN 'smtp_recipients' = ANY (p_columns) THEN btrim(COALESCE(p_smtp_recipients, '')) ELSE v_row.smtp_recipients END;
   -- A webhook value is sealed by the Darling service before it gets here, for this route's own row. This function stores
   -- only an empty value or a sealed one, so no caller of it can store a destination as text. A changed value must be exactly
   -- the sealed shape (sealed:v1:, the 16 character key id, base64) and no longer than 16384 characters: a half-formed value
   -- turns the channel off for the route, and an oversized one is loaded on every configuration reload.
   IF EXISTS (SELECT 1
                FROM (VALUES (v_teams, v_row.teams_url), (v_slack, v_row.slack_url), (v_generic, v_row.generic_url), (v_key, v_row.pagerduty_routing_key))
                     AS w(new_value, old_value)
               WHERE w.new_value <> w.old_value AND w.new_value <> ''
                 AND (length(w.new_value) > 16384
                      OR w.new_value !~ '^sealed:v1:[0-9a-f]+:[A-Za-z0-9+/]+=?=?$'
                      OR length(split_part(w.new_value, ':', 3)) <> 16)) THEN
      RAISE EXCEPTION 'A webhook value is stored sealed by the Darling service, never as text.' USING ERRCODE = 'DL400';
   END IF;
   IF length(v_recipients) > 4000 THEN
      RAISE EXCEPTION 'The email recipients are longer than can be stored.' USING ERRCODE = 'DL400';
   END IF;
   -- A changed recipient list is a comma separated list of at most 50 plain addresses: no control character, angle bracket or
   -- double quote (so no display name or group), the rule the Viewer and the MCP tools apply before they get here.
   IF v_recipients <> v_row.smtp_recipients
      AND (v_recipients ~ '[[:cntrl:]<>]' OR position(chr(34) IN v_recipients) > 0
           OR (SELECT count(*) FROM unnest(string_to_array(v_recipients, ',')) AS e(item) WHERE btrim(e.item) <> '') > 50) THEN
      RAISE EXCEPTION 'The email recipients are a comma separated list of at most 50 plain addresses such as name@example.com.' USING ERRCODE = 'DL400';
   END IF;
   -- A signing key is sealed for the route's stored generic URL text (#5998): a change to that text needs the key removed first.
   IF v_row.signing_key <> '' AND v_generic IS DISTINCT FROM v_row.generic_url THEN
      RAISE EXCEPTION 'A signing key is saved for this route''s generic webhook, and it is tied to the generic webhook URL. Remove the key in the Viewer first, then change the URL.' USING ERRCODE = 'DL403';
   END IF;
   UPDATE {config}.config_notification_routes
      SET teams_url = v_teams,
          slack_url = v_slack,
          generic_url = v_generic,
          pagerduty_routing_key = v_key,
          smtp_recipients = v_recipients,
          modified_at = (now() AT TIME ZONE 'UTC')
    WHERE route_id = p_route_id;
   -- What was stored before comes back only as a flag for whether one was saved, and only for the columns this call names: the function runs
   -- with the owner's rights, so it never hands a stored value (sealed text, or a value saved before sealing) to its caller.
   RETURN QUERY SELECT
      CASE WHEN 'teams_url' = ANY (p_columns) THEN v_row.teams_url <> '' END,
      CASE WHEN 'slack_url' = ANY (p_columns) THEN v_row.slack_url <> '' END,
      CASE WHEN 'generic_url' = ANY (p_columns) THEN v_row.generic_url <> '' END,
      CASE WHEN 'pagerduty_routing_key' = ANY (p_columns) THEN v_row.pagerduty_routing_key <> '' END,
      CASE WHEN 'smtp_recipients' = ANY (p_columns) THEN v_row.smtp_recipients <> '' END;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.set_notification_route_destinations(integer, text, text[], text, text, text, text, text) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER functions (#6394) the MCP webhook signing key tools write through: <c>set_webhook_signing_key</c> and
    /// <c>clear_webhook_signing_key</c>. The service reads the saved URL and proxy on its own connection, not through a function <c>mcp</c>
    /// could call. A <c>NULL</c> route id is the settings row.
    /// </summary>
    internal static string BuildWebhookSigningKeyFunctionsSql(string config) => $@"
DROP FUNCTION IF EXISTS {config}.read_webhook_signing_target(integer);
CREATE OR REPLACE FUNCTION {config}.set_webhook_signing_key(p_route_id integer, p_sealed_key text, p_stored_url text, p_proxy text)
RETURNS timestamptz
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_url text;
   v_until timestamptz;
BEGIN
   IF p_sealed_key IS NULL OR length(p_sealed_key) > 16384
      OR p_sealed_key !~ '^sealed:v1:[0-9a-f]+:[A-Za-z0-9+/]+=?=?$'
      OR length(split_part(p_sealed_key, ':', 3)) <> 16 THEN
      RAISE EXCEPTION 'A signing key is stored sealed by the Darling service, never as text.' USING ERRCODE = 'DL400';
   END IF;
   IF p_route_id IS NULL THEN
      SELECT n.generic_url INTO v_url FROM {config}.config_notification AS n WHERE n.id = 1;
      IF NOT FOUND THEN
         RAISE EXCEPTION 'The notification settings row does not exist yet.' USING ERRCODE = 'DL404';
      END IF;
   ELSE
      SELECT r.generic_url INTO v_url FROM {config}.config_notification_routes AS r WHERE r.route_id = p_route_id;
      IF NOT FOUND THEN
         RAISE EXCEPTION 'No notification route with route_id %.', p_route_id USING ERRCODE = 'DL404';
      END IF;
   END IF;
   IF v_url !~ '^sealed:' THEN
      RAISE EXCEPTION 'There is no saved generic webhook URL to tie a key to. Save the generic webhook URL first, then generate the key.' USING ERRCODE = 'DL400';
   END IF;
   -- The Viewer's own writes (ViewerDataService.SigningKeys): the current key moves to the previous slot with a window of 7 days when there
   -- was one, and the write is guarded on the URL and proxy the key was sealed for still being what is stored. The route form reads the settings
   -- row's proxy FOR SHARE, so it waits for a Settings save that holds that row.
   IF p_route_id IS NULL THEN
      UPDATE {config}.config_notification
         SET previous_signing_key = signing_key,
             previous_signing_key_until = CASE WHEN signing_key <> '' THEN now() + make_interval(days => {PerformanceMonitor.Notifications.WebhookSigning.RotationOverlapDays}) END,
             signing_key = p_sealed_key
       WHERE id = 1 AND generic_url = p_stored_url AND generic_proxy = p_proxy
      RETURNING previous_signing_key_until INTO v_until;
   ELSE
      UPDATE {config}.config_notification_routes
         SET previous_signing_key = signing_key,
             previous_signing_key_until = CASE WHEN signing_key <> '' THEN now() + make_interval(days => {PerformanceMonitor.Notifications.WebhookSigning.RotationOverlapDays}) END,
             signing_key = p_sealed_key
       WHERE route_id = p_route_id AND generic_url = p_stored_url
         AND COALESCE((SELECT n.generic_proxy FROM {config}.config_notification AS n WHERE n.id = 1 FOR SHARE), '') = p_proxy
      RETURNING previous_signing_key_until INTO v_until;
   END IF;
   IF NOT FOUND THEN
      RAISE EXCEPTION 'The generic webhook URL or proxy changed while the key was made. Nothing was written; try again.' USING ERRCODE = 'DL403';
   END IF;
   RETURN v_until;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.set_webhook_signing_key(integer, text, text, text) FROM PUBLIC;
CREATE OR REPLACE FUNCTION {config}.clear_webhook_signing_key(p_route_id integer)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_url text;
   v_had boolean;
BEGIN
   IF p_route_id IS NULL THEN
      SELECT n.generic_url, n.signing_key <> '' INTO v_url, v_had FROM {config}.config_notification AS n WHERE n.id = 1 FOR UPDATE;
      IF NOT FOUND THEN
         RAISE EXCEPTION 'The notification settings row does not exist yet.' USING ERRCODE = 'DL404';
      END IF;
   ELSE
      SELECT r.generic_url, r.signing_key <> '' INTO v_url, v_had FROM {config}.config_notification_routes AS r WHERE r.route_id = p_route_id FOR UPDATE;
      IF NOT FOUND THEN
         RAISE EXCEPTION 'No notification route with route_id %.', p_route_id USING ERRCODE = 'DL404';
      END IF;
   END IF;
   -- A destination with no generic webhook has no key to remove (a key that is somehow still stored is cleared all the same).
   IF v_url = '' AND NOT v_had THEN
      RAISE EXCEPTION 'There is no generic webhook on this destination, so there is no signing key to remove.' USING ERRCODE = 'DL400';
   END IF;
   -- The Viewer's own clear: the key, the previous key and the window.
   IF p_route_id IS NULL THEN
      UPDATE {config}.config_notification SET signing_key = '', previous_signing_key = '', previous_signing_key_until = NULL WHERE id = 1;
   ELSE
      UPDATE {config}.config_notification_routes SET signing_key = '', previous_signing_key = '', previous_signing_key_until = NULL WHERE route_id = p_route_id;
   END IF;
   RETURN v_had;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.clear_webhook_signing_key(integer) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER function (#6392) the MCP <c>update_notification_channels</c> tool writes the default notification channels through: <c>set_notification_channels</c>. The <c>mcp</c> login holds no UPDATE on a secret column of <c>config_notification</c>; the service seals each secret and this function stores only sealed text or empty, makes the Viewer's refusals on the stored row, and returns only whether each secret was saved. Created and REVOKEd from PUBLIC here; the caller adds the GRANT EXECUTE to mcp only.
    /// </summary>
    internal static string BuildNotificationChannelsFunctionSql(string config) => $@"
-- #7656: the signature without the Slack bot token parameters; the caller's GRANT names the current one.
DROP FUNCTION IF EXISTS {config}.set_notification_channels(text[], text, integer, boolean, text, text, text, text, text, text, text, text, text, text, text, text, text, boolean, text, boolean);
CREATE OR REPLACE FUNCTION {config}.set_notification_channels(
   p_columns text[],
   p_smtp_host text,
   p_smtp_port integer,
   p_smtp_use_ssl boolean,
   p_smtp_username text,
   p_smtp_password text,
   p_smtp_from_address text,
   p_smtp_recipients text,
   p_teams_url text,
   p_teams_proxy text,
   p_slack_url text,
   p_slack_proxy text,
   p_generic_url text,
   p_generic_headers text,
   p_generic_body_template text,
   p_generic_proxy text,
   p_pagerduty_routing_key text,
   p_pagerduty_use_eu_region boolean,
   p_pagerduty_proxy text,
   p_pagerduty_auto_resolve boolean,
   p_slack_bot_token text,
   p_slack_app_token text)
RETURNS TABLE (prev_smtp_username_set boolean, prev_smtp_password_set boolean, prev_teams_url_set boolean, prev_slack_url_set boolean,
               prev_generic_url_set boolean, prev_generic_headers_set boolean, prev_pagerduty_routing_key_set boolean,
               prev_slack_bot_token_set boolean, prev_slack_app_token_set boolean)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_row {config}.config_notification%ROWTYPE;
   v_host text;
   v_port integer;
   v_ssl boolean;
   v_user text;
   v_password text;
   v_from text;
   v_recipients text;
   v_teams text;
   v_teams_proxy text;
   v_slack text;
   v_slack_proxy text;
   v_generic text;
   v_headers text;
   v_body text;
   v_generic_proxy text;
   v_key text;
   v_eu boolean;
   v_pd_proxy text;
   v_auto boolean;
   v_bot_token text;
   v_app_token text;
BEGIN
   IF p_columns IS NULL OR cardinality(p_columns) = 0
      OR EXISTS (SELECT 1 FROM unnest(p_columns) AS c(name)
                 WHERE c.name IS NULL OR c.name NOT IN (
                    'smtp_host', 'smtp_port', 'smtp_use_ssl', 'smtp_username', 'smtp_encrypted_password', 'smtp_from_address', 'smtp_recipients',
                    'teams_url', 'teams_proxy', 'slack_url', 'slack_proxy', 'generic_url', 'generic_headers', 'generic_body_template',
                    'generic_proxy', 'pagerduty_routing_key', 'pagerduty_use_eu_region', 'pagerduty_proxy', 'pagerduty_auto_resolve',
                    'slack_bot_token', 'slack_app_token')) THEN
      RAISE EXCEPTION 'The notification channel columns to change are the SMTP, Teams, Slack, generic webhook and PagerDuty settings.' USING ERRCODE = 'DL400';
   END IF;
   -- The row is read under its lock, so every check below is on what is stored now.
   SELECT * INTO v_row FROM {config}.config_notification WHERE id = 1 FOR UPDATE;
   IF NOT FOUND THEN
      RAISE EXCEPTION 'The notification settings row does not exist yet.' USING ERRCODE = 'DL404';
   END IF;
   v_host := CASE WHEN 'smtp_host' = ANY (p_columns) THEN COALESCE(p_smtp_host, '') ELSE v_row.smtp_host END;
   v_port := CASE WHEN 'smtp_port' = ANY (p_columns) THEN COALESCE(p_smtp_port, v_row.smtp_port) ELSE v_row.smtp_port END;
   v_ssl := CASE WHEN 'smtp_use_ssl' = ANY (p_columns) THEN COALESCE(p_smtp_use_ssl, v_row.smtp_use_ssl) ELSE v_row.smtp_use_ssl END;
   v_user := CASE WHEN 'smtp_username' = ANY (p_columns) THEN COALESCE(p_smtp_username, '') ELSE COALESCE(v_row.smtp_username, '') END;
   v_password := CASE WHEN 'smtp_encrypted_password' = ANY (p_columns) THEN COALESCE(p_smtp_password, '') ELSE COALESCE(v_row.smtp_encrypted_password, '') END;
   v_from := CASE WHEN 'smtp_from_address' = ANY (p_columns) THEN COALESCE(p_smtp_from_address, '') ELSE v_row.smtp_from_address END;
   v_recipients := CASE WHEN 'smtp_recipients' = ANY (p_columns) THEN btrim(COALESCE(p_smtp_recipients, '')) ELSE v_row.smtp_recipients END;
   v_teams := CASE WHEN 'teams_url' = ANY (p_columns) THEN COALESCE(p_teams_url, '') ELSE v_row.teams_url END;
   v_teams_proxy := CASE WHEN 'teams_proxy' = ANY (p_columns) THEN COALESCE(p_teams_proxy, '') ELSE v_row.teams_proxy END;
   v_slack := CASE WHEN 'slack_url' = ANY (p_columns) THEN COALESCE(p_slack_url, '') ELSE v_row.slack_url END;
   v_slack_proxy := CASE WHEN 'slack_proxy' = ANY (p_columns) THEN COALESCE(p_slack_proxy, '') ELSE v_row.slack_proxy END;
   v_generic := CASE WHEN 'generic_url' = ANY (p_columns) THEN COALESCE(p_generic_url, '') ELSE v_row.generic_url END;
   v_headers := CASE WHEN 'generic_headers' = ANY (p_columns) THEN COALESCE(p_generic_headers, '') ELSE v_row.generic_headers END;
   v_body := CASE WHEN 'generic_body_template' = ANY (p_columns) THEN COALESCE(p_generic_body_template, '') ELSE v_row.generic_body_template END;
   v_generic_proxy := CASE WHEN 'generic_proxy' = ANY (p_columns) THEN COALESCE(p_generic_proxy, '') ELSE v_row.generic_proxy END;
   v_key := CASE WHEN 'pagerduty_routing_key' = ANY (p_columns) THEN COALESCE(p_pagerduty_routing_key, '') ELSE v_row.pagerduty_routing_key END;
   v_eu := CASE WHEN 'pagerduty_use_eu_region' = ANY (p_columns) THEN COALESCE(p_pagerduty_use_eu_region, v_row.pagerduty_use_eu_region) ELSE v_row.pagerduty_use_eu_region END;
   v_pd_proxy := CASE WHEN 'pagerduty_proxy' = ANY (p_columns) THEN COALESCE(p_pagerduty_proxy, '') ELSE v_row.pagerduty_proxy END;
   v_auto := CASE WHEN 'pagerduty_auto_resolve' = ANY (p_columns) THEN COALESCE(p_pagerduty_auto_resolve, v_row.pagerduty_auto_resolve) ELSE v_row.pagerduty_auto_resolve END;
   v_bot_token := CASE WHEN 'slack_bot_token' = ANY (p_columns) THEN COALESCE(p_slack_bot_token, '') ELSE v_row.slack_bot_token END;
   v_app_token := CASE WHEN 'slack_app_token' = ANY (p_columns) THEN COALESCE(p_slack_app_token, '') ELSE v_row.slack_app_token END;
   IF v_port < 1 OR v_port > 65535 THEN
      RAISE EXCEPTION 'The SMTP port is between 1 and 65535.' USING ERRCODE = 'DL400';
   END IF;
   IF length(v_host) > 1000 OR length(v_user) > 1000 OR length(v_from) > 1000 OR length(v_teams_proxy) > 2000 OR length(v_slack_proxy) > 2000
      OR length(v_generic_proxy) > 2000 OR length(v_pd_proxy) > 2000 OR length(v_body) > 16384 THEN
      RAISE EXCEPTION 'A notification channel setting is longer than can be stored.' USING ERRCODE = 'DL400';
   END IF;
   -- A secret is sealed by the Darling service before it gets here. This function stores only an empty value or a sealed one (the shape
   -- of sealed:v1:, the 16 character key id, base64, at most 16384 characters), so no caller of it can store a secret as text.
   IF EXISTS (SELECT 1
                FROM (VALUES (v_password, COALESCE(v_row.smtp_encrypted_password, '')), (v_teams, v_row.teams_url), (v_slack, v_row.slack_url),
                             (v_generic, v_row.generic_url), (v_headers, v_row.generic_headers), (v_key, v_row.pagerduty_routing_key),
                             (v_bot_token, v_row.slack_bot_token), (v_app_token, v_row.slack_app_token))
                     AS w(new_value, old_value)
               WHERE w.new_value <> w.old_value AND w.new_value <> ''
                 AND (length(w.new_value) > 16384
                      OR w.new_value !~ '^sealed:v1:[0-9a-f]+:[A-Za-z0-9+/]+=?=?$'
                      OR length(split_part(w.new_value, ':', 3)) <> 16)) THEN
      RAISE EXCEPTION 'A secret is stored sealed by the Darling service, never as text.' USING ERRCODE = 'DL400';
   END IF;
   IF length(v_recipients) > 4000 THEN
      RAISE EXCEPTION 'The email recipients are longer than can be stored.' USING ERRCODE = 'DL400';
   END IF;
   IF v_recipients <> v_row.smtp_recipients
      AND (v_recipients ~ '[[:cntrl:]<>]' OR position(chr(34) IN v_recipients) > 0
           OR (SELECT count(*) FROM unnest(string_to_array(v_recipients, ',')) AS e(item) WHERE btrim(e.item) <> '') > 50) THEN
      RAISE EXCEPTION 'The email recipients are a comma separated list of at most 50 plain addresses such as name@example.com.' USING ERRCODE = 'DL400';
   END IF;
   -- A saved secret opens only for what it was sealed for (#5366), and this function cannot show a secret to the caller, so the same
   -- refusals the Viewer's Settings window makes are made here, on the stored row: a change to what a saved value is tied to needs the
   -- value given again in the same call.
   IF COALESCE(v_row.smtp_encrypted_password, '') <> '' AND NOT ('smtp_encrypted_password' = ANY (p_columns))
      AND (v_host IS DISTINCT FROM v_row.smtp_host OR v_port IS DISTINCT FROM v_row.smtp_port OR v_ssl IS DISTINCT FROM v_row.smtp_use_ssl
           OR v_user IS DISTINCT FROM COALESCE(v_row.smtp_username, '')) THEN
      RAISE EXCEPTION 'Changing how mail is sent needs the SMTP password again.' USING ERRCODE = 'DL403';
   END IF;
   IF v_teams_proxy IS DISTINCT FROM v_row.teams_proxy AND v_row.teams_url <> '' AND NOT ('teams_url' = ANY (p_columns)) THEN
      RAISE EXCEPTION 'Enter the Teams webhook URL again: its proxy changed.' USING ERRCODE = 'DL403';
   END IF;
   IF v_slack_proxy IS DISTINCT FROM v_row.slack_proxy AND v_row.slack_url <> '' AND NOT ('slack_url' = ANY (p_columns)) THEN
      RAISE EXCEPTION 'Enter the Slack webhook URL again: its proxy changed.' USING ERRCODE = 'DL403';
   END IF;
   IF v_pd_proxy IS DISTINCT FROM v_row.pagerduty_proxy AND v_row.pagerduty_routing_key <> '' AND NOT ('pagerduty_routing_key' = ANY (p_columns)) THEN
      RAISE EXCEPTION 'Enter the PagerDuty routing key again: its proxy changed.' USING ERRCODE = 'DL403';
   END IF;
   IF v_generic_proxy IS DISTINCT FROM v_row.generic_proxy
      AND ((v_row.generic_url <> '' AND NOT ('generic_url' = ANY (p_columns))) OR (v_row.generic_headers <> '' AND NOT ('generic_headers' = ANY (p_columns)))) THEN
      RAISE EXCEPTION 'Enter the generic webhook URL and headers again: the proxy changed.' USING ERRCODE = 'DL403';
   END IF;
   -- The headers are sealed for the generic URL text as stored, so the two change together.
   IF 'generic_url' = ANY (p_columns) AND v_generic <> v_row.generic_url AND v_row.generic_headers <> '' AND NOT ('generic_headers' = ANY (p_columns)) THEN
      RAISE EXCEPTION 'Enter the generic webhook headers again: the generic webhook URL changed.' USING ERRCODE = 'DL403';
   END IF;
   IF 'generic_headers' = ANY (p_columns) AND v_headers <> '' AND v_headers <> v_row.generic_headers AND NOT ('generic_url' = ANY (p_columns)) THEN
      RAISE EXCEPTION 'Type the generic webhook URL again to change its headers.' USING ERRCODE = 'DL403';
   END IF;
   -- A signing key is sealed for the generic URL text and proxy (#5998): a change to either needs the key removed first.
   IF (v_generic <> v_row.generic_url AND v_row.signing_key <> '')
      OR (v_generic_proxy IS DISTINCT FROM v_row.generic_proxy
          AND (v_row.signing_key <> '' OR EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE signing_key <> ''))) THEN
      RAISE EXCEPTION 'A signing key is saved for this destination, and it is tied to the generic webhook URL and proxy. Remove the key first, save the change, then generate a new key.' USING ERRCODE = 'DL403';
   END IF;
   -- A route's own destination value is sealed for its channel's proxy on this row, so a proxy change would turn that route's channel off on
   -- the next reload (and leave a value saved before sealing to go out through the new proxy): it is refused while any route holds one (#6392).
   IF (v_teams_proxy IS DISTINCT FROM v_row.teams_proxy AND EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE teams_url <> ''))
      OR (v_slack_proxy IS DISTINCT FROM v_row.slack_proxy AND EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE slack_url <> ''))
      OR (v_generic_proxy IS DISTINCT FROM v_row.generic_proxy AND EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE generic_url <> ''))
      OR (v_pd_proxy IS DISTINCT FROM v_row.pagerduty_proxy AND EXISTS (SELECT 1 FROM {config}.config_notification_routes WHERE pagerduty_routing_key <> '')) THEN
      RAISE EXCEPTION 'A notification route holds its own value for a channel whose proxy is changing, and that value is tied to the proxy. Clear the value on each route first, change the proxy, then enter the value on the route again.' USING ERRCODE = 'DL403';
   END IF;
   UPDATE {config}.config_notification
      SET smtp_host = v_host,
          smtp_port = v_port,
          smtp_use_ssl = v_ssl,
          smtp_username = NULLIF(v_user, ''),
          smtp_encrypted_password = NULLIF(v_password, ''),
          smtp_from_address = v_from,
          smtp_recipients = v_recipients,
          teams_url = v_teams,
          teams_proxy = v_teams_proxy,
          slack_url = v_slack,
          slack_proxy = v_slack_proxy,
          generic_url = v_generic,
          generic_headers = v_headers,
          generic_body_template = v_body,
          generic_proxy = v_generic_proxy,
          pagerduty_routing_key = v_key,
          pagerduty_use_eu_region = v_eu,
          pagerduty_proxy = v_pd_proxy,
          pagerduty_auto_resolve = v_auto,
          slack_bot_token = v_bot_token,
          slack_app_token = v_app_token,
          modified_at = (now() AT TIME ZONE 'UTC')
    WHERE id = 1;
   -- What was stored before comes back only as a flag for whether a secret was saved, and only for the columns this call names: the
   -- function runs with the owner's rights, so it never hands a stored secret (sealed text, or a value saved before sealing) to its caller.
   RETURN QUERY SELECT
      CASE WHEN 'smtp_username' = ANY (p_columns) THEN COALESCE(v_row.smtp_username, '') <> '' END,
      CASE WHEN 'smtp_encrypted_password' = ANY (p_columns) THEN COALESCE(v_row.smtp_encrypted_password, '') <> '' END,
      CASE WHEN 'teams_url' = ANY (p_columns) THEN v_row.teams_url <> '' END,
      CASE WHEN 'slack_url' = ANY (p_columns) THEN v_row.slack_url <> '' END,
      CASE WHEN 'generic_url' = ANY (p_columns) THEN v_row.generic_url <> '' END,
      CASE WHEN 'generic_headers' = ANY (p_columns) THEN v_row.generic_headers <> '' END,
      CASE WHEN 'pagerduty_routing_key' = ANY (p_columns) THEN v_row.pagerduty_routing_key <> '' END,
      CASE WHEN 'slack_bot_token' = ANY (p_columns) THEN v_row.slack_bot_token <> '' END,
      CASE WHEN 'slack_app_token' = ANY (p_columns) THEN v_row.slack_app_token <> '' END;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.set_notification_channels(text[], text, integer, boolean, text, text, text, text, text, text, text, text, text, text, text, text, text, boolean, text, boolean, text, text) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER read function (#6230) behind <c>get_command_result</c> and the collector-run state read: one command's status and
    /// result, for the command types the MCP tools queue only. <c>mcp</c> has no column SELECT on <c>result_json</c>
    /// (<see cref="McpWithheldColumns"/>), so this is its only way to it. Granted to <c>mcp</c> only.
    /// </summary>
    internal static string BuildReadMcpCommandResultFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.read_mcp_command_result(p_command_id bigint)
RETURNS TABLE (
   command_type text,
   target_server_id integer,
   status text,
   requested_by text,
   created_at timestamp,
   claimed_at timestamp,
   completed_at timestamp,
   result_status text,
   result_json jsonb)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
   SELECT c.command_type, c.target_server_id, c.status, c.requested_by, c.created_at, c.claimed_at, c.completed_at,
          c.result_status, c.result_json
   FROM {config}.config_command AS c
   WHERE c.command_id = p_command_id
     AND c.command_type IN ('analyze_now', 'purge_now', 'test_connect', 'pause', 'resume', 'snapshot_now');
$fn$;
REVOKE ALL ON FUNCTION {config}.read_mcp_command_result(bigint) FROM PUBLIC;";

    /// <summary>
    /// The SECURITY DEFINER function (#6230) the MCP incident tools queue a command through. <c>test_connect</c> is built from the stored row,
    /// so no credential is an argument. The row is stamped <c>mcp</c>, a transaction above READ COMMITTED is refused, and the lock is a try-lock
    /// that answers busy. Granted to <c>mcp</c> only.
    /// </summary>
    internal static string BuildRequestMcpCommandFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.request_mcp_command(
   p_command_type text,
   p_server_id integer,
   p_retention_days integer,
   p_requested_by text)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_type text := lower(btrim(COALESCE(p_command_type, '')));
   v_args jsonb;
   v_id bigint;
   v_last_status text;
   v_last_at timestamp;
BEGIN
   -- The only command types the mcp role may queue (#6230): the two the Viewer's pause and resume buttons queue, plus analyze_now,
   -- purge_now and test_connect. Everything else the command plane runs (disable_server, reload, the plan and execute commands) stays
   -- out of this function on purpose: it is the one way mcp writes a command row.
   IF v_type NOT IN ('pause', 'resume', 'analyze_now', 'purge_now', 'test_connect') THEN
      RAISE EXCEPTION 'That command type cannot be queued through this function.' USING ERRCODE = 'DL400';
   END IF;
   -- The one-request-at-a-time rule below reads the newest row of its kind with a fresh snapshot per statement. A transaction that
   -- keeps one snapshot (REPEATABLE READ and up) could miss a row another session just queued, so it is refused.
   IF current_setting('transaction_isolation') <> 'read committed' THEN
      RAISE EXCEPTION 'This request must run at the READ COMMITTED isolation level.' USING ERRCODE = 'DL400';
   END IF;
   IF p_retention_days IS NOT NULL AND (v_type <> 'purge_now' OR p_retention_days < 1 OR p_retention_days > 3650) THEN
      RAISE EXCEPTION 'retention_days is only for purge_now and must be 1 to 3650.' USING ERRCODE = 'DL400';
   END IF;
   IF v_type IN ('purge_now', 'pause', 'resume') THEN
      IF p_server_id IS NOT NULL THEN
         RAISE EXCEPTION 'This command takes no server.' USING ERRCODE = 'DL400';
      END IF;
   ELSIF p_server_id IS NULL OR NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_server_id) THEN
      RAISE EXCEPTION 'No monitored server with that id.' USING ERRCODE = 'DL404';
   END IF;
   -- A connection test dials the server with its stored credentials, so it runs only against a server the service is monitoring.
   IF v_type = 'test_connect' AND NOT EXISTS (SELECT 1 FROM {config}.config_monitored_servers WHERE server_id = p_server_id AND is_enabled) THEN
      RAISE EXCEPTION 'A connection test runs only against an enabled server.' USING ERRCODE = 'DL400';
   END IF;
   IF v_type = 'purge_now' AND p_retention_days IS NOT NULL THEN
      v_args := jsonb_build_object('retention_days', p_retention_days);
   END IF;
   -- A connection test is built HERE from the stored row. The caller supplies a server id and nothing else, so there is no
   -- argument that carries a credential, a host or a connection string, and the password is the stored one (the service
   -- tests it only against the server that holds it).
   IF v_type = 'test_connect' THEN
      SELECT jsonb_strip_nulls(jsonb_build_object(
                'name', s.name, 'engine', s.engine, 'host', s.host, 'port', s.port, 'database', s.database,
                'auth', s.auth, 'username', s.username, 'encryptedPassword', s.encrypted_password,
                'readOnlyIntent', s.read_only_intent, 'trustServerCertificate', s.trust_server_certificate,
                'encryptMode', s.encrypt_mode, 'multiSubnetFailover', s.multi_subnet_failover,
                'queryStoreReplica', NULLIF(btrim(to_jsonb(s) ->> 'query_store_replica'), '')))
        INTO v_args
      FROM {config}.config_monitored_servers AS s
      WHERE s.server_id = p_server_id;
   END IF;
   -- One request of a kind (per server where it has one) at a time, and not within 15 seconds of the last, so a holder of the
   -- mcp login cannot fill the queue. The lock is a try-lock: a request that cannot take it at once answers busy and never waits.
   IF NOT pg_try_advisory_xact_lock(6230, hashtext(v_type || ':' || COALESCE(p_server_id::text, ''))) THEN
      RAISE EXCEPTION 'Another request of this kind is being queued right now (busy); try again shortly.' USING ERRCODE = 'DL423';
   END IF;
   SELECT c.status, c.created_at INTO v_last_status, v_last_at
   FROM {config}.config_command AS c
   WHERE c.command_type = v_type AND c.target_server_id IS NOT DISTINCT FROM p_server_id
   ORDER BY c.command_id DESC
   LIMIT 1;
   IF v_last_status IN ('pending', 'in_progress') THEN
      RAISE EXCEPTION 'The same request is already queued or running.' USING ERRCODE = 'DL409';
   END IF;
   IF v_last_at IS NOT NULL AND v_last_at > (now() AT TIME ZONE 'UTC') - interval '15 seconds' THEN
      RAISE EXCEPTION 'The same request was made less than 15 seconds ago.' USING ERRCODE = 'DL429';
   END IF;
   -- The caller's p_requested_by is ignored (the parameter stays so an older caller still binds): every row this function queues is
   -- stamped 'mcp', so a row cannot carry another actor's name.
   INSERT INTO {config}.config_command (requested_by, command_type, target_server_id, args_json, status, created_at)
   VALUES ('mcp', v_type, p_server_id, v_args, 'pending', (now() AT TIME ZONE 'UTC'))
   RETURNING command_id INTO v_id;
   RETURN v_id;
END
$fn$;
REVOKE ALL ON FUNCTION {config}.request_mcp_command(text, integer, integer, text) FROM PUBLIC;";

    // A new column on config.config_monitored_servers goes on this list, EXCEPT one that holds a secret or decides where the service connects
    // with credentials it holds: those change only through config.edit_monitored_server and go into the exclusion list of
    // ServerEditLiveTests. query_store_replica (#6254) is one: a direct UPDATE would skip the edit core.
    internal const string McpMonitoredServerUpdateColumns = McpMonitoredServerBaseUpdateColumns + ", xe_session_databases";

    /// <summary>The columns of <see cref="McpMonitoredServerUpdateColumns"/> granted in the one main <c>GRANT UPDATE</c>. <c>xe_session_databases</c> (V247, #7639) is left out and granted in its own statement guarded on the column, in this batch and in <c>tools/provision-roles.sql</c>, so a store below V247 still commits the rest.</summary>
    internal const string McpMonitoredServerBaseUpdateColumns =
        "server_id, name, host, database, auth, username, encrypted_password, encrypt_mode, trust_server_certificate, read_only_intent, multi_subnet_failover, excluded_databases, monthly_cost_usd, capture_plans, is_enabled, created_at, modified_at, alert_delivery_mode_override, engine, port, plan_force_bot_enabled, remediation_username, remediation_encrypted_password";

    /// <summary>The argument types of <c>config.edit_monitored_server</c> (#5240, 18 since #6254), in order. The one place the signature is
    /// spelled for the <c>GRANT EXECUTE</c>, so a changed parameter list cannot leave the grant naming another function.</summary>
    internal const string EditMonitoredServerSignature = "integer, timestamp, text[], text, text, integer, text, boolean, text, text, text, text, boolean, boolean, numeric, text, text, text";

    /// <summary>The argument types of the 17-argument <c>config.edit_monitored_server</c> that callers built before the Query
    /// Store replica column (#6254) still call: a permanent wrapper over <see cref="EditMonitoredServerSignature"/>'s function
    /// (<see cref="BuildEditMonitoredServerSeventeenWrapperSql"/>).</summary>
    internal const string EditMonitoredServerSeventeenSignature = "integer, timestamp, text[], text, text, integer, text, boolean, text, text, text, text, boolean, boolean, numeric, text, text";

    /// <summary>The argument types of the 15-argument <c>config.edit_monitored_server</c> that callers built before the AWS
    /// role columns (#5452) still call: a permanent wrapper over <see cref="EditMonitoredServerSignature"/>'s function
    /// (<see cref="BuildEditMonitoredServerLegacyWrapperSql"/>).</summary>
    internal const string EditMonitoredServerLegacySignature = "integer, timestamp, text[], text, text, integer, text, boolean, text, text, text, text, boolean, boolean, numeric";

    /// <summary>
    /// The <c>SECURITY DEFINER</c> function (#5240) that is the one write of a monitored-server edit, for the web edit route (viewer) and the
    /// MCP <c>edit_server</c> tool (mcp). The caller adds the <c>GRANT EXECUTE</c>. It locks the row, compares <c>modified_at</c> to the
    /// token the edit read, and answers <c>remediation_kept</c>, <c>password_needed</c> or <c>invalid_value</c>. Same builder for the managed
    /// batch, the script's text and the live tests.
    /// </summary>
    internal static string BuildEditMonitoredServerFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.edit_monitored_server(
   p_server_id integer,
   p_expected_modified_at timestamp,
   p_columns text[],
   p_name text,
   p_host text,
   p_port integer,
   p_database text,
   p_read_only_intent boolean,
   p_auth text,
   p_username text,
   p_secret text,
   p_encrypt_mode text,
   p_trust_server_certificate boolean,
   p_multi_subnet_failover boolean,
   p_monthly_cost_usd numeric,
   p_aws_role_arn text,
   p_aws_external_id text,
   p_query_store_replica text)
RETURNS TABLE (outcome text, new_modified_at timestamp)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
DECLARE
   v_old_modified_at timestamp;
   v_old_host text;
   v_old_port integer;
   v_old_auth text;
   v_old_database text;
   v_old_read_only_intent boolean;
   v_old_username text;
   v_old_encrypt_mode text;
   v_old_trust_server_certificate boolean;
   v_old_multi_subnet_failover boolean;
   v_old_query_store_replica text;
   v_query_store_replica text;
   v_has_replica boolean;
   v_host text;
   v_port integer;
   v_auth text;
   v_database text;
   v_read_only_intent boolean;
   v_username text;
   v_encrypt_mode text;
   v_trust_server_certificate boolean;
   v_multi_subnet_failover boolean;
   v_secret_auth boolean;
   v_new_secret boolean;
   v_secret_set boolean;
   v_secret text;
   v_remediation_held boolean;
   v_pgbouncer_held boolean;
   v_pgbouncer_mode_blank boolean;
   v_connection_changed boolean;
   v_old_role text;
   v_old_ext text;
   v_role text;
   v_ext text;
BEGIN
   p_columns := COALESCE(p_columns, ARRAY[]::text[]);

   SELECT s.modified_at, s.host, s.port, s.auth, s.database, s.read_only_intent, s.username, s.encrypt_mode,
          s.trust_server_certificate, s.multi_subnet_failover,
          (COALESCE(s.remediation_encrypted_password, '') <> '' OR COALESCE((to_jsonb(s) ->> 'hypothetical_index_encrypted_password'), '') <> ''),
          s.aws_role_arn, s.aws_external_id, NULLIF(btrim(to_jsonb(s) ->> 'query_store_replica'), ''),
          COALESCE(to_jsonb(s) ->> 'pgbouncer_encrypted_password', '') <> '',
          COALESCE(btrim(to_jsonb(s) ->> 'pgbouncer_encrypt_mode'), '') = ''
   INTO v_old_modified_at, v_old_host, v_old_port, v_old_auth, v_old_database, v_old_read_only_intent,
        v_old_username, v_old_encrypt_mode, v_old_trust_server_certificate, v_old_multi_subnet_failover,
        v_remediation_held, v_old_role, v_old_ext, v_old_query_store_replica,
        v_pgbouncer_held, v_pgbouncer_mode_blank
   FROM {config}.config_monitored_servers AS s
   WHERE s.server_id = p_server_id
   FOR UPDATE OF s;

   IF NOT FOUND THEN
      RETURN QUERY SELECT 'not_found'::text, NULL::timestamp;
      RETURN;
   END IF;

   -- The token is compared as it was read, to the microsecond.
   IF v_old_modified_at IS DISTINCT FROM p_expected_modified_at THEN
      RETURN QUERY SELECT 'conflict'::text, v_old_modified_at;
      RETURN;
   END IF;

   v_host := CASE WHEN 'host' = ANY (p_columns) THEN btrim(p_host) ELSE v_old_host END;
   v_port := CASE WHEN 'port' = ANY (p_columns) THEN p_port ELSE v_old_port END;
   v_auth := CASE WHEN 'auth' = ANY (p_columns) THEN p_auth ELSE v_old_auth END;
   v_database := CASE WHEN 'database' = ANY (p_columns) THEN p_database ELSE v_old_database END;
   v_read_only_intent := CASE WHEN 'read_only_intent' = ANY (p_columns) THEN p_read_only_intent ELSE v_old_read_only_intent END;
   v_username := CASE WHEN 'username' = ANY (p_columns) THEN p_username ELSE v_old_username END;
   v_encrypt_mode := CASE WHEN 'encrypt_mode' = ANY (p_columns) THEN p_encrypt_mode ELSE v_old_encrypt_mode END;
   v_trust_server_certificate := CASE WHEN 'trust_server_certificate' = ANY (p_columns) THEN p_trust_server_certificate ELSE v_old_trust_server_certificate END;
   v_multi_subnet_failover := CASE WHEN 'multi_subnet_failover' = ANY (p_columns) THEN p_multi_subnet_failover ELSE v_old_multi_subnet_failover END;
   -- The Query Store replica (#6254): trimmed, blank is none. Left out of p_columns, the stored one is kept. It is a host the stored
   -- password would be sent to, so a change of it is a change of how the row connects, below.
   v_query_store_replica := CASE WHEN 'query_store_replica' = ANY (p_columns) THEN NULLIF(btrim(p_query_store_replica), '') ELSE v_old_query_store_replica END;
   -- The AWS role (#5452). Left out of p_columns, the stored role and external ID are kept. A role named in p_columns
   -- with a NULL value clears it, and a cleared role takes its external ID with it.
   v_role := CASE WHEN 'aws_role_arn' = ANY (p_columns) THEN p_aws_role_arn ELSE v_old_role END;
   v_ext := CASE WHEN v_role IS NULL THEN NULL
                 WHEN 'aws_external_id' = ANY (p_columns) THEN p_aws_external_id
                 ELSE v_old_ext END;
   v_secret_auth := lower(v_auth) IN ('sql', 'serviceprincipal');
   v_new_secret := 'encrypted_password' = ANY (p_columns) AND COALESCE(p_secret, '') <> '';

   -- A NULL for a column the table requires is refused with a plain outcome: the edit sends nothing the table would
   -- have to turn away.
   IF ('name' = ANY (p_columns) AND p_name IS NULL)
      OR v_host IS NULL OR v_port IS NULL OR v_auth IS NULL OR v_encrypt_mode IS NULL
      OR v_read_only_intent IS NULL OR v_trust_server_certificate IS NULL OR v_multi_subnet_failover IS NULL
      OR ('monthly_cost_usd' = ANY (p_columns) AND p_monthly_cost_usd IS NULL) THEN
      RETURN QUERY SELECT 'invalid_value'::text, NULL::timestamp;
      RETURN;
   END IF;

   -- The store takes the password itself from these roles: a secret that starts with env: or file: (a reference,
   -- compared as the service reads one, case-sensitive and at the start of the text) is refused. References are set
   -- in the configuration file.
   IF v_new_secret AND (left(p_secret, 4) = 'env:' OR left(p_secret, 5) = 'file:') THEN
      RETURN QUERY SELECT 'reference_refused'::text, NULL::timestamp;
      RETURN;
   END IF;

   -- A new role would take the stored external ID with it unseen; the caller sends the ID again or clears it.
   IF v_role IS NOT NULL AND v_role IS DISTINCT FROM v_old_role AND v_old_ext IS NOT NULL
      AND NOT ('aws_external_id' = ANY (p_columns)) THEN
      RETURN QUERY SELECT 'external_id_needed'::text, NULL::timestamp;
      RETURN;
   END IF;

   -- An external ID with no role is refused (the table's check would refuse it too).
   IF v_role IS NULL AND 'aws_external_id' = ANY (p_columns) AND p_aws_external_id IS NOT NULL THEN
      RETURN QUERY SELECT 'external_id_needs_role'::text, NULL::timestamp;
      RETURN;
   END IF;

   -- Any change to how the row connects (host, port, database, read-only intent, authentication mode, username,
   -- encryption, certificate trust, multi-subnet failover, Query Store replica) never keeps the stored secret on a row that has one:
   -- the same set the route refuses (#5240). The caller's word is not taken: the change is worked out from the row.
   v_connection_changed := v_host IS DISTINCT FROM v_old_host
      OR v_port IS DISTINCT FROM v_old_port
      OR v_database IS DISTINCT FROM v_old_database
      OR v_read_only_intent IS DISTINCT FROM v_old_read_only_intent
      OR lower(v_auth) IS DISTINCT FROM lower(v_old_auth)
      OR v_username IS DISTINCT FROM v_old_username
      OR lower(v_encrypt_mode) IS DISTINCT FROM lower(v_old_encrypt_mode)
      OR v_trust_server_certificate IS DISTINCT FROM v_old_trust_server_certificate
      OR v_multi_subnet_failover IS DISTINCT FROM v_old_multi_subnet_failover
      OR v_query_store_replica IS DISTINCT FROM v_old_query_store_replica;

   -- A row that holds a remediation secret, or a hypothetical-index login secret (#6170), is not moved from here,
   -- whatever else the call sends: that secret is set and changed on the service host, and a new main password
   -- does not replace it.
   IF v_connection_changed AND v_remediation_held THEN
      RETURN QUERY SELECT 'remediation_kept'::text, NULL::timestamp;
      RETURN;
   END IF;

   -- A kept PgBouncer password (#12844) is not sent over weaker TLS from here: certificate trust, and the entry's mode when
   -- PgBouncer's own is blank. The trigger does not hold the owner, which this function runs as.
   IF v_pgbouncer_held
      AND (v_trust_server_certificate IS DISTINCT FROM v_old_trust_server_certificate
        OR (v_pgbouncer_mode_blank AND lower(v_encrypt_mode) IS DISTINCT FROM lower(v_old_encrypt_mode))) THEN
      RETURN QUERY SELECT 'remediation_kept'::text, NULL::timestamp;
      RETURN;
   END IF;

   IF v_secret_auth AND NOT v_new_secret AND v_connection_changed THEN
      RETURN QUERY SELECT 'password_needed'::text, NULL::timestamp;
      RETURN;
   END IF;

   -- A row whose authentication stores no secret never keeps one.
   IF NOT v_secret_auth THEN
      v_secret_set := true;
      v_secret := NULL;
   ELSIF 'encrypted_password' = ANY (p_columns) THEN
      v_secret_set := true;
      v_secret := p_secret;
   ELSE
      v_secret_set := false;
      v_secret := NULL;
   END IF;

   v_has_replica := EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = '{config}.config_monitored_servers'::regclass
                           AND attname = 'query_store_replica' AND NOT attisdropped);

   -- A value the table's own checks refuse (a required column, a format, a duplicate) answers invalid_value too:
   -- the table's error text is not passed on.
   BEGIN
      -- A store below V213 has no query_store_replica column (a script run before the service migrated it): the write leaves it out there.
      IF v_has_replica THEN
         UPDATE {config}.config_monitored_servers AS s
         SET name = CASE WHEN 'name' = ANY (p_columns) THEN p_name ELSE s.name END,
             host = v_host,
             port = v_port,
             database = v_database,
             read_only_intent = v_read_only_intent,
             auth = v_auth,
             username = v_username,
             encrypted_password = CASE WHEN v_secret_set THEN v_secret ELSE s.encrypted_password END,
             encrypt_mode = v_encrypt_mode,
             trust_server_certificate = v_trust_server_certificate,
             multi_subnet_failover = v_multi_subnet_failover,
             query_store_replica = v_query_store_replica,
             monthly_cost_usd = CASE WHEN 'monthly_cost_usd' = ANY (p_columns) THEN p_monthly_cost_usd ELSE s.monthly_cost_usd END,
             aws_role_arn = v_role,
             aws_external_id = v_ext,
             modified_at = (now() AT TIME ZONE 'UTC')
         WHERE s.server_id = p_server_id
         RETURNING s.modified_at INTO new_modified_at;
      ELSE
         UPDATE {config}.config_monitored_servers AS s
         SET name = CASE WHEN 'name' = ANY (p_columns) THEN p_name ELSE s.name END,
             host = v_host,
             port = v_port,
             database = v_database,
             read_only_intent = v_read_only_intent,
             auth = v_auth,
             username = v_username,
             encrypted_password = CASE WHEN v_secret_set THEN v_secret ELSE s.encrypted_password END,
             encrypt_mode = v_encrypt_mode,
             trust_server_certificate = v_trust_server_certificate,
             multi_subnet_failover = v_multi_subnet_failover,
             monthly_cost_usd = CASE WHEN 'monthly_cost_usd' = ANY (p_columns) THEN p_monthly_cost_usd ELSE s.monthly_cost_usd END,
             aws_role_arn = v_role,
             aws_external_id = v_ext,
             modified_at = (now() AT TIME ZONE 'UTC')
         WHERE s.server_id = p_server_id
         RETURNING s.modified_at INTO new_modified_at;
      END IF;
   EXCEPTION WHEN integrity_constraint_violation THEN
      RETURN QUERY SELECT 'invalid_value'::text, NULL::timestamp;
      RETURN;
   END;

   -- A registration moved to another address no longer vouches for the machine it reached before (#6340 round 2, N2): the machine
   -- identity the last connect stored (collect.servers.machine_identity, V212) belongs to the old address, so it is cleared here and the
   -- next connect writes the new one. A store that predates V212 has no such column; the edit is not held up by that.
   IF v_host IS DISTINCT FROM v_old_host OR v_port IS DISTINCT FROM v_old_port
      OR v_database IS DISTINCT FROM v_old_database OR v_read_only_intent IS DISTINCT FROM v_old_read_only_intent THEN
      BEGIN
         UPDATE {PgSchemaGenerator.CollectSchema}.servers SET machine_identity = NULL WHERE server_id = p_server_id;
      EXCEPTION WHEN undefined_column OR undefined_table THEN
         NULL;
      END;
   END IF;

   outcome := 'saved';
   RETURN NEXT;
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerSignature}) FROM PUBLIC;";

    /// <summary>
    /// The 17-argument <c>config.edit_monitored_server</c> (#5452), a wrapper over the 18-argument function (#6254) for a caller built before
    /// the Query Store replica column. It passes NULL for the replica and strips <c>query_store_replica</c> from <c>p_columns</c>. Must run
    /// after <see cref="BuildEditMonitoredServerFunctionSql"/>.
    /// </summary>
    internal static string BuildEditMonitoredServerSeventeenWrapperSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.edit_monitored_server(
   p_server_id integer,
   p_expected_modified_at timestamp,
   p_columns text[],
   p_name text,
   p_host text,
   p_port integer,
   p_database text,
   p_read_only_intent boolean,
   p_auth text,
   p_username text,
   p_secret text,
   p_encrypt_mode text,
   p_trust_server_certificate boolean,
   p_multi_subnet_failover boolean,
   p_monthly_cost_usd numeric,
   p_aws_role_arn text,
   p_aws_external_id text)
RETURNS TABLE (outcome text, new_modified_at timestamp)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
   SELECT e.outcome, e.new_modified_at
   FROM {config}.edit_monitored_server(
      p_server_id, p_expected_modified_at,
      array_remove(COALESCE(p_columns, ARRAY[]::text[]), 'query_store_replica'),
      p_name, p_host, p_port, p_database, p_read_only_intent, p_auth, p_username, p_secret, p_encrypt_mode,
      p_trust_server_certificate, p_multi_subnet_failover, p_monthly_cost_usd, p_aws_role_arn, p_aws_external_id, NULL::text) AS e;
$fn$;
REVOKE ALL ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerSeventeenSignature}) FROM PUBLIC;";

    /// <summary>
    /// The 15-argument <c>config.edit_monitored_server</c> (#5452), a wrapper over the 17-argument wrapper for a caller built before the AWS
    /// role columns. It passes NULL for the role and external ID and strips both column names from <c>p_columns</c>. Must run after
    /// <see cref="BuildEditMonitoredServerFunctionSql"/>.
    /// </summary>
    internal static string BuildEditMonitoredServerLegacyWrapperSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.edit_monitored_server(
   p_server_id integer,
   p_expected_modified_at timestamp,
   p_columns text[],
   p_name text,
   p_host text,
   p_port integer,
   p_database text,
   p_read_only_intent boolean,
   p_auth text,
   p_username text,
   p_secret text,
   p_encrypt_mode text,
   p_trust_server_certificate boolean,
   p_multi_subnet_failover boolean,
   p_monthly_cost_usd numeric)
RETURNS TABLE (outcome text, new_modified_at timestamp)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
   SELECT e.outcome, e.new_modified_at
   FROM {config}.edit_monitored_server(
      p_server_id, p_expected_modified_at,
      array_remove(array_remove(COALESCE(p_columns, ARRAY[]::text[]), 'aws_role_arn'), 'aws_external_id'),
      p_name, p_host, p_port, p_database, p_read_only_intent, p_auth, p_username, p_secret, p_encrypt_mode,
      p_trust_server_certificate, p_multi_subnet_failover, p_monthly_cost_usd, NULL::text, NULL::text) AS e;
$fn$;
REVOKE ALL ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerLegacySignature}) FROM PUBLIC;";

}
