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
    /// Idempotent, self-healing provisioning DDL. Each secret is a SCRAM-SHA-256 verifier (<see cref="ScramSha256Verifier"/>,
    /// #3910), never a password, so no logged statement holds one. Anything else is refused, and a verifier admits no quote, so
    /// the <c>PASSWORD '…'</c> literals are escaping-safe. <paramref name="reassert"/> names the roles whose <c>ALTER ROLE</c>
    /// carries it. The <c>mcp</c> INSERT grants need the tables to exist (<see cref="EnsureProvisionedAsync"/>).
    /// </summary>
    /// <param name="composeStatementTimeoutSeconds">
    /// The viewer and mcp <c>statement_timeout</c> (#2357). <c>null</c> (value unreadable) OMITS both <c>ALTER ROLE</c>
    /// statements, so the roles keep their last value (#2931).
    /// </param>
    /// <param name="target">
    /// The store (#3914): null or <see cref="ProvisioningTarget.Managed"/> is the managed batch.
    /// <see cref="ProvisioningTarget.ComposeStore"/> names its owner and database, stamps <see cref="ComposeStoreRoleMarker"/>
    /// and omits the database-level PUBLIC revoke.
    /// </param>
    public static string BuildProvisioningSql(
        string adminVerifier, string viewerVerifier, string mcpVerifier,
        int? composeStatementTimeoutSeconds = McpCommandDeadlines.ComposedQueryFallbackSeconds,
        PasswordReassert reassert = PasswordReassert.All,
        ProvisioningTarget? target = null,
        string? webVerifier = null)
    {
        /* The web login (a fourth role, the web host's own identity). A caller that does not pass one (an older call
           shape) still gets a role that exists, with a verifier nobody holds the password for, so its grants apply. */
        webVerifier ??= ScramSha256Verifier.Create(DarlingManagedPostgres.GeneratePassword());
        RequireVerifier(webVerifier, nameof(webVerifier));
        RequireVerifier(adminVerifier, nameof(adminVerifier));
        RequireVerifier(viewerVerifier, nameof(viewerVerifier));
        RequireVerifier(mcpVerifier, nameof(mcpVerifier));

        string PasswordClause(PasswordReassert role, string verifier) =>
            (reassert & role) != 0 ? $" PASSWORD '{verifier}'" : "";

        target ??= ProvisioningTarget.Managed;
        var owner = target.OwnerIdentifier;          // darling (owner/superuser) on a managed store
        var database = target.DatabaseIdentifier;    // darling on a managed store
        const string admin = DarlingManagedPostgres.AdminRoleName;
        const string viewer = DarlingManagedPostgres.ViewerRoleName;
        const string web = DarlingManagedPostgres.WebRoleName;
        const string mcp = DarlingManagedPostgres.McpRoleName;
        const string collect = PgSchemaGenerator.CollectSchema;
        const string config = PgSchemaGenerator.ConfigSchema;
        var marker = target.RoleMarker;

        /* #3914: the managed store is loopback-only and nothing but Darling's own logins connects to it, so it
           takes CONNECT away from PUBLIC, on postgres and template1 as well, because every login's grants stop at the database it connects to. The compose store is one people read directly with roles of their own,
           and the same statement would silently take their CONNECT away, so there it is a comment instead. */
        var publicDatabaseRevoke = target.RevokePublicDatabaseAccess
            ? $"REVOKE ALL ON DATABASE {database} FROM PUBLIC;{Environment.NewLine}"
              + "-- The maintenance databases too: the large object revoke below is per database, so a login that could connect to postgres or template1 would"
              + $"{Environment.NewLine}-- still reach large objects and TEMP there. Only the owner (a superuser, which needs no CONNECT grant) opens them."
              + $"{Environment.NewLine}REVOKE CONNECT ON DATABASE postgres, template1 FROM PUBLIC;"
            : "--     LEFT AS-IS on the compose store: its other roles are the operator's, and this would revoke their CONNECT.";
        /* #2357: was ComposeLimits.StatementTimeout, a bare "15s". Rendered by the SHARED builder rather
           than inline, because #2918 made the reload path re-assert the same two statements: two renderers
           for one pair of ALTER ROLEs is a drift waiting to happen, and the drift would be invisible (both
           sides run, the roles just disagree about the ceiling depending on which path touched them last). */
        /* An unreadable value renders as a COMMENT rather than as a statement, so the batch stays one
           round trip and the omission is visible to anyone reading the SQL that ran. */
        var composeTimeoutStatements = composeStatementTimeoutSeconds is int composeSeconds
            ? BuildComposeStatementTimeoutSql(composeSeconds)
            : "--     LEFT AS-IS this start: config_service.compose_statement_timeout_seconds could not be read.";
        /* #4610: temp_file_limit is a CONSTANT, not derived from composeStatementTimeoutSeconds, so it is
           rendered unconditionally — an unreadable compose timeout must not drop the spill guard too. */
        var composeTempFileLimitStatements = BuildComposeTempFileLimitSql();

        /* The fail-closed viewer column-ACL carve for the secret-bearing config tables (see
           ViewerRestrictedConfigTables). Runs AFTER the blanket config GRANT below, so it strips
           viewer's table-wide SELECT on those tables and re-grants only the non-secret columns. */
        var viewerColumnAcl = BuildViewerColumnAclSql(config, viewer);

        /* The SAME fail-closed carve for the mcp role — it gets viewer's read surface, so it must be
           denied the identical secret columns. Reusing BuildViewerColumnAclSql(config, mcp) means the
           mcp carve can never drift from viewer's (Round 4 #5 guards this with a live denial test). */
        var mcpColumnAcl = BuildMcpColumnAclSql(config, mcp);
        var webColumnAcl = BuildViewerColumnAclSql(config, web);

        return $@"
/* Least-privilege roles for the Darling security split (#1262). Idempotent + self-healing:
   re-run every start, converging role state to the service's credential files. */

-- 1. Roles (CREATE ROLE has no IF NOT EXISTS -> guard with a DO block). The names are bare
--    admin/viewer, so a fresh role is STAMPED with a marker comment and an existing SAME-NAMED role
--    is trusted only if it carries that marker; an unmarked collision fails loud (never repurposed).
DO $do$
BEGIN
   IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{admin}') THEN
      CREATE ROLE {admin} LOGIN NOSUPERUSER PASSWORD '{adminVerifier}';
      COMMENT ON ROLE {admin} IS '{marker}';
   ELSIF shobj_description((SELECT oid FROM pg_roles WHERE rolname = '{admin}'), 'pg_authid') IS DISTINCT FROM '{marker}' THEN
      RAISE EXCEPTION 'Role ""{admin}"" already exists and was not created by Darling (missing the ''{marker}'' marker comment). Rename or drop it before provisioning so Darling does not repurpose an unrelated login.';
   END IF;

   IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{viewer}') THEN
      CREATE ROLE {viewer} LOGIN NOSUPERUSER PASSWORD '{viewerVerifier}';
      COMMENT ON ROLE {viewer} IS '{marker}';
   ELSIF shobj_description((SELECT oid FROM pg_roles WHERE rolname = '{viewer}'), 'pg_authid') IS DISTINCT FROM '{marker}' THEN
      RAISE EXCEPTION 'Role ""{viewer}"" already exists and was not created by Darling (missing the ''{marker}'' marker comment). Rename or drop it before provisioning so Darling does not repurpose an unrelated login.';
   END IF;

   IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{web}') THEN
      CREATE ROLE {web} LOGIN NOSUPERUSER PASSWORD '{webVerifier}';
      COMMENT ON ROLE {web} IS '{marker}';
   ELSIF shobj_description((SELECT oid FROM pg_roles WHERE rolname = '{web}'), 'pg_authid') IS DISTINCT FROM '{marker}' THEN
      RAISE EXCEPTION 'Role ""{web}"" already exists and was not created by Darling (missing the ''{marker}'' marker comment). Rename or drop it before provisioning so Darling does not repurpose an unrelated login.';
   END IF;

   IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{mcp}') THEN
      CREATE ROLE {mcp} LOGIN NOSUPERUSER PASSWORD '{mcpVerifier}';
      COMMENT ON ROLE {mcp} IS '{marker}';
   ELSIF shobj_description((SELECT oid FROM pg_roles WHERE rolname = '{mcp}'), 'pg_authid') IS DISTINCT FROM '{marker}' THEN
      RAISE EXCEPTION 'Role ""{mcp}"" already exists and was not created by Darling (missing the ''{marker}'' marker comment). Rename or drop it before provisioning so Darling does not repurpose an unrelated login.';
   END IF;
END $do$;

-- 1b. Re-assert attributes every start, and the password (as a SCRAM-SHA-256 verifier, #3910) only for a
--     role whose stored verifier does not already accept its credential file: the file is the source of
--     truth. Only reached when the guard above passed (fresh + marked, or already Darling-marked). Every
--     attribute that widens a role is switched off by name (#3914), not only SUPERUSER: a role this batch
--     ADOPTS (it already carries the marker) keeps whatever was granted to it since, and CREATEROLE, CREATEDB,
--     REPLICATION or BYPASSRLS on viewer or mcp would outrank every grant below. Section 11 does the same for
--     role memberships.
ALTER ROLE {admin}  LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS{PasswordClause(PasswordReassert.Admin, adminVerifier)};
ALTER ROLE {viewer} LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS{PasswordClause(PasswordReassert.Viewer, viewerVerifier)};
ALTER ROLE {web}    LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS{PasswordClause(PasswordReassert.Web, webVerifier)};
ALTER ROLE {mcp}    LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS{PasswordClause(PasswordReassert.Mcp, mcpVerifier)};

-- 1c. statement_timeout backstop on the composed-query identities (Custom Views v2, #1563). viewer is the web
--     dashboard's DB identity and mcp the optional network MCP identity; both serve the network-reachable
--     compose surface over a raw, no-rollup store, so a runaway aggregation can NEVER pin the store beyond this
--     (a LIMIT bounds output, not work). A role SET applies to every future session and re-asserts each start.
--     admin (the Settings writer, small config writes) is deliberately NOT bounded. NOT a versioned migration:
--     a role statement_timeout has no probeable schema footprint, so tying it to StorageVersion would break the
--     viewer's connect-time version gate. The same renderer sets the slow-statement line (#3899) at a third of
--     the ceiling: a viewer or mcp statement past it is written to the store's own log, where the store-log
--     sweep keeps it, so a slow read is named instead of guessed at.
{composeTimeoutStatements}

-- 1c-ii. temp_file_limit backstop on the same two roles (#4605, #4610): a CONSTANT ceiling on the on-disk
--        spill a runaway read may write before the store cancels it with SQLSTATE 53400. Rendered
--        unconditionally, unlike 1c above: it does not derive from the compose timeout, so an unreadable
--        timeout must not drop this guard too.
{composeTempFileLimitStatements}

-- 1d. No bind parameters on those slow-statement lines (#3899): the mcp role also writes alert settings, whose
--     values include secrets. admin gets no line. Same non-migration reason as 1c.
{BuildSlowStatementParameterSql()}

-- 2. Schema usage + SELECT everywhere (ALL TABLES covers tables AND views). collect holds no secrets,
--    so admin+viewer read all of it. config: admin (the writer, and the Settings window's identity) reads
--    every column; viewer reads all config tables too — MINUS the secret columns carved below.
GRANT USAGE ON SCHEMA {collect}, {config} TO {admin}, {viewer}, {web};
GRANT SELECT ON ALL TABLES IN SCHEMA {collect} TO {admin}, {viewer}, {web};
GRANT SELECT ON ALL TABLES IN SCHEMA {config}  TO {admin}, {viewer}, {web};

-- 2b. Credential-column fail-closed ACLs (#1262 Medium follow-up). The read-only viewer must NOT read the
--     secret columns in config_monitored_servers / config_command / config_notification (a DPAPI password
--     blob, the test_connect credential args, the SMTP password + username, the Teams/Slack webhook URLs).
--     Instead of GRANT-ALL-then-REVOKE-each-secret (fail-OPEN — a future secret column leaks until someone
--     remembers to revoke it), DROP viewer's table-wide SELECT on each and re-grant ONLY the non-secret
--     columns (fail-CLOSED — any column added later is invisible to viewer until explicitly listed in
--     DarlingManagedRoles.ViewerRestrictedConfigTables). admin keeps its table-wide SELECT (granted above),
--     so the Settings window is unaffected. This also undoes the table-level grant the V17 ALTER DEFAULT
--     PRIVILEGES already landed on these tables when they were created.
{viewerColumnAcl}
{webColumnAcl}

-- 3. config writes -- admin gets the whole schema. (mcp gets ONLY a narrow config.analysis_muted INSERT and DELETE
--    in section 6, never the config_command/monitored_servers/notification pivot tables; viewer: none.)
GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {config} TO {admin};

-- 4. Default privileges so NEW tables/views auto-inherit (no per-table-grant foot-gun).
ALTER DEFAULT PRIVILEGES FOR ROLE {owner} IN SCHEMA {collect}
   GRANT SELECT ON TABLES TO {admin}, {viewer}, {web};
ALTER DEFAULT PRIVILEGES FOR ROLE {owner} IN SCHEMA {config}
   GRANT SELECT ON TABLES TO {admin}, {viewer}, {web};
ALTER DEFAULT PRIVILEGES FOR ROLE {owner} IN SCHEMA {config}
   GRANT INSERT, UPDATE, DELETE ON TABLES TO {admin};
-- Fail-closed: today no config table has a sequence (ids are app-generated / text), but a future
-- serial/identity column would give admin INSERT with no sequence USAGE -> the write breaks. Grant it now.
ALTER DEFAULT PRIVILEGES FOR ROLE {owner} IN SCHEMA {config}
   GRANT USAGE, SELECT ON SEQUENCES TO {admin};

-- 5. Public hardening: no world-writable public schema, no anonymous connect. The REVOKE ALL drops
--    PUBLIC's implicit CONNECT, so admin/viewer are re-granted CONNECT explicitly (darling is
--    superuser + owner and never needs it).
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
{publicDatabaseRevoke}
GRANT CONNECT ON DATABASE {database} TO {admin}, {viewer}, {web};

-- 5b. Built-in functions every role can run by default, taken from PUBLIC (this batch runs as a superuser, which owns them).
--     Large objects: lo_create, lo_creat and lo_from_bytea store data in the store database whatever a role's table grants are,
--     and the service uses none. Session advisory locks: a session lock on the migration key, held open, makes the next upgrade
--     wait out its budget and stop, so the session forms go to the logins that take one (admin and mcp through the agent-change
--     undo; the superuser needs no grant). The transaction forms (a transaction left open holds the same key just as long) go to
--     the logins whose own code takes one: admin, web and mcp. The store's own functions take them as the owner, and viewer takes none.
--     The unlock forms are not touched (a session can only release its own locks).
REVOKE EXECUTE ON FUNCTION pg_catalog.lo_create(oid), pg_catalog.lo_creat(integer), pg_catalog.lo_from_bytea(oid, bytea) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION pg_catalog.pg_advisory_lock(bigint), pg_catalog.pg_advisory_lock(integer, integer),
   pg_catalog.pg_try_advisory_lock(bigint), pg_catalog.pg_try_advisory_lock(integer, integer),
   pg_catalog.pg_advisory_lock_shared(bigint), pg_catalog.pg_advisory_lock_shared(integer, integer),
   pg_catalog.pg_try_advisory_lock_shared(bigint), pg_catalog.pg_try_advisory_lock_shared(integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_advisory_lock(bigint), pg_catalog.pg_advisory_lock(integer, integer),
   pg_catalog.pg_try_advisory_lock(bigint), pg_catalog.pg_try_advisory_lock(integer, integer) TO {admin}, {mcp};
REVOKE EXECUTE ON FUNCTION pg_catalog.pg_advisory_xact_lock(bigint), pg_catalog.pg_advisory_xact_lock(integer, integer),
   pg_catalog.pg_try_advisory_xact_lock(bigint), pg_catalog.pg_try_advisory_xact_lock(integer, integer),
   pg_catalog.pg_advisory_xact_lock_shared(bigint), pg_catalog.pg_advisory_xact_lock_shared(integer, integer),
   pg_catalog.pg_try_advisory_xact_lock_shared(bigint), pg_catalog.pg_try_advisory_xact_lock_shared(integer, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_advisory_xact_lock(bigint), pg_catalog.pg_advisory_xact_lock(integer, integer),
   pg_catalog.pg_try_advisory_xact_lock(bigint), pg_catalog.pg_try_advisory_xact_lock(integer, integer),
   pg_catalog.pg_advisory_xact_lock_shared(bigint), pg_catalog.pg_advisory_xact_lock_shared(integer, integer),
   pg_catalog.pg_try_advisory_xact_lock_shared(bigint), pg_catalog.pg_try_advisory_xact_lock_shared(integer, integer) TO {admin}, {web}, {mcp};

-- 6. The mcp role (darling-network-endpoints, D3-role): the ONLY credential reachable (via the bearer
--    token) from the optional network MCP surface, so it is deliberately NOT admin. It gets viewer's exact
--    READ surface (SELECT on collect + config-minus-secret-columns) as SEPARATE 'TO mcp' statements -- the
--    'TO admin, viewer' grant lines above are pinned verbatim by tests, so mcp is never appended to them --
--    PLUS the narrow analysis writes HERE: what analyze_server persists (collect.analysis_findings, INSERT only)
--    and what the mute and unmute tools write (config.analysis_muted: INSERT for mute_analysis_finding, DELETE for
--    unmute_analysis_finding, #6383) -- no UPDATE on either analysis target and no DELETE on analysis_findings.
--    The mcp role ALSO gets the narrow
--    config.custom_views write in section 7 (for the MCP custom-view tools) -- likewise a single non-secret
--    config table, never the config_command pivot or the carved secret columns. EXPLICIT single-table WRITE grants
--    with NO ALTER DEFAULT PRIVILEGES: ADP has no per-table
--    form, so an ADP INSERT would broaden mcp to ALL of collect -- provisioning re-runs every start, so a
--    recreated table re-grants (self-heal) without ADP. The two INSERT targets must already exist here, so
--    provisioning runs AFTER migration (EnsureProvisionedAsync).
GRANT USAGE ON SCHEMA {collect}, {config} TO {mcp};
GRANT SELECT ON ALL TABLES IN SCHEMA {collect} TO {mcp};
GRANT SELECT ON ALL TABLES IN SCHEMA {config}  TO {mcp};
-- 2a. (#12180) The Viewer's connect gate reads the applied rung ids through {collect}.darling_store_versions(), a SECURITY DEFINER function the owner
--     owns (V385) that returns ids and nothing else. The rung grants it to the roles that exist when it runs, and this covers roles created later.
--     Guarded: a store from before V385 has no function yet, and the Viewer then reads the older sentinel probe.
DO $$ BEGIN IF pg_catalog.to_regprocedure('{collect}.darling_store_versions()') IS NOT NULL THEN GRANT EXECUTE ON FUNCTION {collect}.darling_store_versions() TO {admin}, {viewer}, {web}, {mcp}; END IF; END $$;
-- #3914: and SELECT on the collect relations created AFTER this batch, which the two grants above cannot
-- reach until the next start. The continuous aggregates are the case: the TimescaleDB step creates them
-- later in the SAME start, so on a fresh store every one was unreadable to the MCP tools for the whole first
-- process lifetime (a container can run for months on one). Read-only, and collect holds no secrets, so this
-- is viewer's own collect default; mcp still gets no default WRITE anywhere and no default read on config,
-- whose secret columns are carved table by table.
ALTER DEFAULT PRIVILEGES FOR ROLE {owner} IN SCHEMA {collect}
   GRANT SELECT ON TABLES TO {mcp};
{mcpColumnAcl}
GRANT INSERT ON {collect}.analysis_findings TO {mcp};
GRANT INSERT, DELETE ON {config}.analysis_muted TO {mcp};
-- NOT granted (Round 4 #9): collect.analysis_state. MCP analyze_server calls AnalyzeAsync directly and never
-- writes the analysis_state marker -- only the worker's RunAnalysisPassAsync wrapper does, as the owner
-- (the Analysis project cannot reference the Service-project observability writer), so mcp needs no grant on it.
GRANT CONNECT ON DATABASE {database} TO {mcp};

-- 7. Custom views (#1563): the SINGLE exception to viewer-writes-nothing, and the mcp role's ONLY write outside
--    the two section-6 analysis INSERTs. Both the web dashboard (as the viewer role) and the optional network MCP
--    surface (as the mcp role) CRUD rows in exactly this one config table (non-secret dashboard/notebook JSON --
--    no ViewerRestrictedConfigTables carve). The web composer and the MCP custom-view tools share ONE store
--    (CustomViewStore) + ONE validator (DarlingWebEndpoints.ValidateDefinition), so the two write identities need
--    the identical narrow grant. Editing is any AUTHENTICATED seat -- the surfaces' normal networked mode, gated
--    server-side by the host's token+CIDR auth (web token/cookie; MCP bearer token) NOT loopback-only; this DB
--    grant is only the narrow floor beneath that gate. EXPLICIT single-table statements (one per identity) with
--    NO ALTER DEFAULT PRIVILEGES, mirroring the narrow analysis-write grants above (ADP has no per-table form ->
--    an ADP write would broaden the role to ALL of config); provisioning re-runs every start, so a recreated
--    table re-grants (self-heal). The target must already exist here, so provisioning runs AFTER migration (V31
--    created config.custom_views). id is GENERATED ALWAYS AS IDENTITY (like config_command), so the INSERT needs
--    no sequence USAGE grant.
GRANT INSERT, UPDATE, DELETE ON {config}.custom_views TO {web};
GRANT INSERT, UPDATE, DELETE ON {config}.custom_views TO {mcp};
-- Custom alerting (#3285): the web editor (viewer) and the MCP rule tools (mcp) CRUD config.custom_alert_rules,
-- the same narrow single-table floor as custom_views (non-secret rule JSON -- no ViewerRestrictedConfigTables
-- carve, no config_command pivot). Created by V116, so provisioning runs after migration. NOTE: the sibling
-- config.custom_alert_state is written by the CustomAlertEvaluator on the OWNER pool only, so it deliberately
-- gets NO viewer/mcp grant here (add a viewer SELECT only when the editor surfaces a rule's firing status).
GRANT INSERT, UPDATE, DELETE ON {config}.custom_alert_rules TO {web};
GRANT INSERT, UPDATE, DELETE ON {config}.custom_alert_rules TO {mcp};
-- The Viewer's per-database database-state override editor (#1986) writes config.database_state_expected:
-- the same narrow single-table floor as custom_views. Created by V49, so provisioning runs after migration.
-- The mcp role gets the same three (#6397): set_database_state_expected upserts (INSERT, UPDATE) and clears (DELETE) one row, and its
-- read, get_database_state_expectations, already runs on mcp's SELECT on all of config. Nothing wider, and no sibling table.
GRANT INSERT, UPDATE, DELETE ON {config}.database_state_expected TO {web};
GRANT INSERT, UPDATE, DELETE ON {config}.database_state_expected TO {mcp};
-- The MCP Identity Capacity exclusion tools (#10154): set_identity_capacity_exclusion upserts (INSERT, UPDATE) one row of
-- config.identity_capacity_exclusions and remove_identity_capacity_exclusion deletes one (DELETE). The reads that apply them run on
-- SELECT on all of config. Created by V336, so provisioning runs after migration. Nothing wider, and no grant to web (no web editor).
GRANT INSERT, UPDATE, DELETE ON {config}.identity_capacity_exclusions TO {mcp};
-- The MCP PerfCast mark tools (#10531): mark_perfcast_problem_resolved inserts one config.perfcast_problem_marks row and
-- dismiss_perfcast_problem sets one's second dismissal. UPDATE is by column: only the dismissal's three, since no MCP statement sets the
-- sighting and check columns. remove_perfcast_problem_mark deletes one mark: DELETE has no column form, so it is on
-- this one table only. get_saved_perfcast_projections runs on SELECT on all of config. Created by V338 and guarded
-- on the table like provision-roles.sql, so a store below V338 skips the grant and still commits the rest. Nothing wider, and no
-- grant to web (no web editor). The retention purge runs as the owner.
DO $$
BEGIN
   IF pg_catalog.to_regclass('{config}.perfcast_problem_marks') IS NOT NULL THEN
      EXECUTE $v338m$
GRANT INSERT, UPDATE (dismissed_again_at, dismissed_again_by, dismissed_again_reason) ON {config}.perfcast_problem_marks TO {mcp};
GRANT DELETE ON {config}.perfcast_problem_marks TO {mcp};
$v338m$;
   END IF;
END $$;
-- The MCP PerfCast save tool (#10531): save_perfcast_projection inserts one config.perfcast_saved_projections header and its
-- config.perfcast_projection_hours, config.perfcast_projection_consumers and config.perfcast_projection_headroom rows in one
-- transaction. INSERT only: a saved projection is never changed or removed over MCP, and the retention purge runs as the owner.
-- The ids are GENERATED ALWAYS AS IDENTITY, so no sequence grant, and the header's RETURNING projection_id reads on SELECT on all
-- of config. Created by V338 and guarded on the header table, so a store below V338 skips the grant and still commits the rest.
-- No grant to web (no web route saves one).
DO $$
BEGIN
   IF pg_catalog.to_regclass('{config}.perfcast_saved_projections') IS NOT NULL THEN
      EXECUTE $v338s$
GRANT INSERT ON {config}.perfcast_saved_projections TO {mcp};
GRANT INSERT ON {config}.perfcast_projection_hours TO {mcp};
GRANT INSERT ON {config}.perfcast_projection_consumers TO {mcp};
GRANT INSERT ON {config}.perfcast_projection_headroom TO {mcp};
$v338s$;
   END IF;
END $$;
-- The MCP PerfCast applied change tools (#10536): record_perfcast_applied_change inserts one config.perfcast_applied_changes row, and
-- remove_perfcast_applied_change deletes one and returns the rows its record may have changed to measuring (DELETE, and UPDATE on state
-- and measured_at only: COLUMN-level, so no other column of a record changes over MCP). The hourly applied-change pass that writes the
-- control set and the result runs as the owner. The id is GENERATED ALWAYS AS IDENTITY, so no sequence grant, and the RETURNING rows and
-- get_change_watches read on SELECT on all of config. Created by V346 and guarded on the table, so a store below V346 skips the grants
-- and still commits the rest. No grant to web.
DO $$
BEGIN
   IF pg_catalog.to_regclass('{config}.perfcast_applied_changes') IS NOT NULL THEN
      EXECUTE $v346a$
GRANT INSERT ON {config}.perfcast_applied_changes TO {mcp};
GRANT DELETE ON {config}.perfcast_applied_changes TO {mcp};
GRANT UPDATE (state, measured_at) ON {config}.perfcast_applied_changes TO {mcp};
$v346a$;
   END IF;
END $$;
-- The MCP PerfCast maintenance job tools (#10527): set_maintenance_job upserts (INSERT, UPDATE) one row of
-- config.perfcast_maintenance_jobs and remove_maintenance_job deletes one (DELETE). get_maintenance_jobs and the projection that reads
-- the tags run on SELECT on all of config. Created by V339, so provisioning runs after migration. Nothing wider, and no grant to web.
GRANT INSERT, UPDATE, DELETE ON {config}.perfcast_maintenance_jobs TO {mcp};

-- The PerfCast projection checks (#10531, V340): get_saved_perfcast_projections and get_headroom_projection's guardrail read
-- config.perfcast_projection_checks, so mcp and the read roles get SELECT on it. The SELECT on all of config above already reaches it once
-- the table exists, and this names it on its own. The writer is the service's hourly check pass, which runs as the owner, so no role gets a
-- write. Guarded on the table like provision-roles.sql, so a store below V340 skips it and still commits the rest.
DO $$
BEGIN
   IF pg_catalog.to_regclass('{config}.perfcast_projection_checks') IS NOT NULL THEN
      EXECUTE $v340c$
GRANT SELECT ON {config}.perfcast_projection_checks TO {mcp}, {admin}, {viewer}, {web};
$v340c$;
   END IF;
END $$;

-- 8. Alert tuning (the MCP alert-tuning write tools): the mcp role's alert-config writes, mirroring section 7's
--    custom_views grant model (EXPLICIT single-table statements, NO ALTER DEFAULT PRIVILEGES). update_alert_settings
--    / create_mute_rule / update_mute_rule / delete_mute_rule / set_mute_rule_enabled let a token-holder tune the SAME alert engine the Viewer's Settings
--    window drives: INSERT/UPDATE/DELETE on config_mute_rules (the mute rules the delivery paths honor) and UPDATE
--    on the SINGLETON config_alert_settings row (id=1 -- UPDATE only, never INSERT/DELETE: the row is a fixed
--    singleton the service seeds). Still NARROW -- never the config_command service-credential pivot, a
--    schema-wide config write, or any SECRET column (the default channels' secrets are written only through the SECURITY
--    DEFINER set_notification_channels function, #6392, served only under mcp.allowWrites with a token): the one
--    config_notification column write is a single column
--    (see #3314 below), and the monitored-servers credential column stays SELECT-carved.
--    The beacon caveat: a config_alert_settings write fires the existing statement-level bump trigger
--    (trg_bump_alert_settings -> config_bump_version), which UPDATEs config_service.config_version AS THE CURRENT
--    ROLE (the trigger function is SECURITY INVOKER). So mcp ALSO needs UPDATE on JUST the two beacon columns of
--    config_service, or every update_alert_settings write would fail 42501 in production -- and the superuser-run
--    gated-live tests would never catch it (they connect as the owner). A COLUMN-level grant lets mcp bump the
--    reload beacon but NOT flip paused / mcp_enabled / mcp_port (the flags update_service_flags writes, capture_plans among them, are a separate column grant below). The targets exist here because
--    provisioning runs AFTER migration; a recreated table re-grants on the next start (self-heal).
--    EVERY mcp-writable beacon-triggered table rests on that one grant, not the alert-settings path alone:
--    config_mute_rules carries trg_bump_mute_rules (V117 / #3315) and config_monitored_servers carries
--    trg_bump_monitored_servers (section 9), so create_mute_rule / update_mute_rule / delete_mute_rule / set_mute_rule_enabled and add_servers /
--    remove_server bump the beacon as mcp too. Narrowing the grant to update_alert_settings 42501s all of
--    them -- one column UPDATE serves every trigger. Re-derive the set from which mcp-writable tables carry a
--    bump trigger rather than from a count recorded here, which a later rung ages out without changing it.
GRANT INSERT, UPDATE, DELETE ON {config}.config_mute_rules TO {mcp};
GRANT UPDATE ON {config}.config_alert_settings TO {mcp};
GRANT UPDATE (config_version, updated_at) ON {config}.config_service TO {mcp};
-- #6230: pause_collection / resume_collection queue a pause or resume command through {config}.request_mcp_command, so mcp holds no
--     write on the paused column. An earlier build granted it; this revoke takes it back from an upgraded store.
REVOKE UPDATE (paused) ON {config}.config_service FROM {mcp};
-- #6393: update_service_flags runs as mcp and sets exactly these service flags (plan capture, Query Store backfill, text budget, max concurrent
--    sweeps, fetch top N, and #8978 the two trigram text index options): a column list, so mcp still cannot write mcp_enabled, mcp_port, web_enabled, web_port or paused (turning MCP off from MCP
--    would lock the admin out; those stay Viewer-only). The write fires the config_service self-bump trigger (BEFORE UPDATE, it assigns NEW.config_version and NEW.updated_at), so it needs no further grant.
GRANT UPDATE (capture_plans, query_store_backfill_enabled, query_store_text_budget_mb, max_concurrent_sweeps, query_store_fetch_top_n, query_text_trigram_index_enabled, query_store_text_trigram_index_enabled, plan_content_retention_days, compose_statement_timeout_seconds, plan_xml_compression) ON {config}.config_service TO {mcp};
-- #5085: the fleet server-tag write tools (create/update/delete/assign/unassign_server_tag) run as mcp. The admin
--    gate is these two single-table grants and nothing else: a role without them gets 42501 on a tag write.
--    Both tables are non-secret and server_tags.id is GENERATED ALWAYS AS IDENTITY (so no sequence grant). V181 (#5750)
--    put a statement-level reload-beacon trigger on each, so a tag write bumps config_service; the config_service column
--    grant above covers that. Provisioning re-runs every start, so
--    no migration rung carries this.
GRANT INSERT, UPDATE, DELETE ON {config}.server_tags TO {mcp};
GRANT INSERT, UPDATE, DELETE ON {config}.server_tag_map TO {mcp};
-- #5977: the query-tag tables (V192). mcp writes the three tables a person edits: the tags, the hand assignments and the
--    rules. The map and the sightings are the service's (the owner writes them), so mcp holds only DELETE on the map, which
--    remove_server runs to clear a removed server's map rows (a server_id is a hash, so orphaned rows would come back when the
--    server is re-added). mcp holds no write on any collect table, the sightings included: like every other collect table,
--    a removed server's sightings are left to the owner's retention pass (DarlingRetention). The identity
--    columns need no sequence grant. The rules_version bump on a write is a SECURITY
--    DEFINER trigger function (V192), so no grant on config.query_tag_state is needed or given. Provisioning re-runs every
--    start, so no migration rung carries this.
GRANT INSERT, UPDATE, DELETE ON {config}.query_tags TO {mcp};
GRANT INSERT, UPDATE, DELETE ON {config}.query_tag_assignments TO {mcp};
GRANT INSERT, UPDATE, DELETE ON {config}.query_tag_rules TO {mcp};
GRANT DELETE ON {config}.query_tag_map TO {mcp};
-- #6227: the collector schedule tools (disable_collector, enable_collector, set_collector_frequency, set_collector_run_at,
--    set_collector_retention, and #6396's set_collector_databases and reset_collector_schedules) run as mcp. They write the two non-secret schedule tables the Viewer and the --enable-collector /
--    --set-collector-run-at verbs write: the sparse override rows (enabled, frequency, retention, databases) and the run times (V160).
--    Both carry a statement-level reload-beacon trigger (INVOKER) that UPDATEs config_service.config_version as the writer, which the
--    two-column config_service grant above covers; the tables are SELECT-able by mcp already. The tools are served only with
--    mcp.allowWrites and a token, and are never offered to an investigation agent. Provisioning re-runs every start, so no migration
--    rung carries this.
--    The grants are by column, the narrowest the tools' statements need: the override rows take an INSERT of the six columns the tools
--    set and an UPDATE of the four values they change (#6396 added the database scope, for set_collector_databases; the DELETE is #6454's,
--    below, and also serves reset_collector_schedules, as the run-time DELETE does). The run times take their one value column and a DELETE (set_collector_run_at
--    deletes the row for default). The table-level grants an earlier provisioning gave are revoked first, so a re-run narrows them.
REVOKE INSERT, UPDATE, DELETE ON {config}.config_collector_schedules FROM {mcp};
GRANT INSERT (server_id, collector_name, enabled, frequency_minutes, retention_days, databases) ON {config}.config_collector_schedules TO {mcp};
GRANT UPDATE (enabled, frequency_minutes, retention_days, databases) ON {config}.config_collector_schedules TO {mcp};
-- #6454: remove_server clears a removed server's override rows (a set-and-cleared row stayed behind all-null, and a set one would come
--    back when the server is re-added), so mcp holds DELETE on the override table. remove_server runs it by server_id, and
--    reset_collector_schedules (#6396) by server_id, or at the fleet scope with server_id IS NULL.
GRANT DELETE ON {config}.config_collector_schedules TO {mcp};
REVOKE INSERT, UPDATE, DELETE ON {config}.config_collector_run_times FROM {mcp};
GRANT INSERT (server_id, collector_name, run_at_minute) ON {config}.config_collector_run_times TO {mcp};
GRANT UPDATE (run_at_minute) ON {config}.config_collector_run_times TO {mcp};
GRANT DELETE ON {config}.config_collector_run_times TO {mcp};
-- #3450: the web dashboard's dedicated mute-rule endpoints (POST/PATCH/PUT/DELETE under /api/mute-rules) run
--    as the least-privilege viewer role -- the web host's ONLY store identity -- so viewer gets the SAME
--    single-table config_mute_rules write mcp holds above, the shape of the custom_views/custom_alert_rules
--    pairs in section 7. The SEAT model, not this grant, decides who may call the endpoints (an OIDC viewer
--    seat is refused every unsafe method by the host's write gate); this is only the narrow floor beneath that
--    gate. The section-8 beacon caveat applies verbatim: config_mute_rules carries trg_bump_mute_rules ->
--    config_bump_version (SECURITY INVOKER), which UPDATEs config_service.config_version AS viewer, so viewer
--    needs the same two-column config_service grant mcp has -- and no more (paused / capture_plans / mcp_port
--    stay out of reach; the column grant serves the trigger, never a service flag). One consequence is owned
--    where it bites: the WPF Viewer's read-only probe used to ask has_table_privilege on exactly this table's
--    INSERT, which this grant would have flipped to ''writable'' for a connectAs = ''viewer'' seat whose
--    alert-dismiss writes still 42501 -- the probe now discriminates on config_alert_log UPDATE
--    (ViewerDataService.ReadOnlyProbeSql), a write only admin/owner hold, so the locked-down Viewer's
--    read-only UX is unchanged by this grant.
GRANT INSERT, UPDATE, DELETE ON {config}.config_mute_rules TO {web};
GRANT UPDATE (config_version, updated_at) ON {config}.config_service TO {web};
-- #4843: the web dashboard's Alert History dismiss route (POST /api/alert-history/dismiss) runs as viewer, the web
--    host's ONLY store identity, and its write is `UPDATE config_alert_log SET dismissed = TRUE` (AlertDismissStore,
--    the one copy the Viewer's Dismiss Selected / Dismiss All share). The grant is COLUMN-level on exactly that one
--    column: viewer can flip the dismissed flag and cannot rewrite what an alert said (alert_time, server_id,
--    metric_name, the values, send_error, muted, detail_text, context_json) or reach INSERT/DELETE. config_alert_log
--    carries no trigger, so nothing else is written as the invoking role. The seat model, not this grant, decides who
--    may call the route (a read-only OIDC seat is refused every unsafe method by the host's write gate). The WPF
--    read-only probe is unaffected: has_table_privilege(..., 'UPDATE') answers for the TABLE-level privilege only
--    (the column-level form is has_column_privilege), so it stays false for viewer and the locked-down Viewer's
--    dismiss buttons stay hidden. mcp gets the same one-column grant just below (#6231).
GRANT UPDATE (dismissed) ON {config}.config_alert_log TO {web};
-- #6231: the MCP dismiss_alert_history / restore_alert_history tools run as mcp and set the SAME one column through
--    AlertDismissStore, so mcp gets the same column-level grant (revoke first, so a table-level UPDATE from an older
--    provisioning run cannot linger). It names no other column and no INSERT/DELETE: mcp can flip the dismissed
--    flag and cannot rewrite what an alert said. The store records only that flag, not who set it.
REVOKE UPDATE ON {config}.config_alert_log FROM {mcp};
GRANT UPDATE (dismissed) ON {config}.config_alert_log TO {mcp};
-- #5085: the web dashboard's server-tag endpoints (POST/PATCH/DELETE under /api/server-tags) run as viewer, so it
--    gets the SAME two single-table writes mcp holds above. The seat model decides who may call them (a read-only
--    seat is refused every unsafe method); these grants are only the floor beneath that gate. Both tables are
--    non-secret. V181 (#5750) put a reload-beacon trigger on each, covered by the viewer's config_service column grant. The WPF Viewer's
--    read-only probe is unchanged: it discriminates on config_alert_log UPDATE (ViewerDataService.ReadOnlyProbeSql),
--    which these grants do not touch, so a read-only desktop seat still reads as read-only and its tag editors
--    stay disabled. A server removal also clears that server's server_tag_map rows, which needs the DELETE here.
GRANT INSERT, UPDATE, DELETE ON {config}.server_tags TO {web};
GRANT INSERT, UPDATE, DELETE ON {config}.server_tag_map TO {web};
-- #5977: server removal clears that server's query-tag rows (assignments, rules, map), so viewer holds DELETE on
--    those three. #5986: the web page that manages query tags (POST/PATCH/DELETE under /api/query-tags and
--    /api/query-tag-rules) runs the SAME cores the MCP tools run, as viewer, so viewer also gets the three writes mcp holds
--    above: INSERT, UPDATE and DELETE on the tags, the hand assignments and the rules. The seat model decides who may call
--    the routes (a read-only seat is refused every unsafe method); these grants are only the floor beneath that gate. The
--    map stays DELETE only (the service's map builder writes it), and nobody but the owner writes the sightings or the
--    state row: the rules_version bump is a SECURITY DEFINER trigger function, so no grant on config.query_tag_state. Admin
--    (the desktop Viewer's default identity) already holds the config writes through the blanket grant above.
GRANT INSERT, UPDATE, DELETE ON {config}.query_tags TO {web};
GRANT INSERT, UPDATE, DELETE ON {config}.query_tag_assignments TO {web};
GRANT INSERT, UPDATE, DELETE ON {config}.query_tag_rules TO {web};
GRANT DELETE ON {config}.query_tag_map TO {web};
-- #4843: the web dashboard's add-server route (POST /api/servers) runs the SAME add_servers core the MCP tool runs, as
--    viewer, so viewer gets the INSERT that core issues on config_monitored_servers; no DELETE, because no web route
--    removes a server yet. Viewer holds no UPDATE on the table: see the #5240 note right below.
--    The credential column stays out of reach in both directions that matter here. encrypted_password is still
--    SELECT-carved from viewer (section 6), so viewer can WRITE a password blob and never READ one back; and the
--    cores need no carved read to write: the INSERT names no RETURNING, its ON CONFLICT (server_id) DO NOTHING arbiter
--    reads only server_id, and the dedupe and by-id lookups SELECT the five non-secret identity columns viewer
--    already holds. The BEACON is covered by the two-column config_service grant above: the write fires
--    trg_bump_monitored_servers -> config_bump_version (SECURITY INVOKER), which UPDATEs config_service.config_version
--    AS viewer. The seat model, not this grant, decides who may call the route (a read-only seat is refused every
--    unsafe method); the grant is only the floor beneath that gate. The WPF Viewer's read-only probe is unchanged: it
--    discriminates on config_alert_log UPDATE (ViewerDataService.ReadOnlyProbeSql), which this grant does not touch.
GRANT INSERT ON {config}.config_monitored_servers TO {web};
-- #5240: the web dashboard's edit route (PATCH /api/servers/{{id}}) and the MCP edit_server tool change a monitored
--    server through {config}.edit_monitored_server, a SECURITY DEFINER function granted to viewer and mcp in section 10.
--    Viewer holds NO UPDATE on this table, column-level or otherwise: the function checks the optimistic token, works
--    out for itself whether host or port moves, and refuses a move that keeps the stored secret on a SQL or
--    service-principal row, so a session holding the viewer login cannot send a stored secret to a host it picks.
--    REVOKE, not merely an absent grant: a store that ran a build with a column-level UPDATE keeps it until this
--    statement takes it away, and revoking the table privilege also revokes every column privilege on it, so each run
--    leaves viewer with no UPDATE at all (the same shape as the section-6 read carve). A plain REVOKE removes only the
--    privileges recorded as granted by the role that issues it (a superuser or the owner counts as the owner); this
--    batch grants and revokes as that same owner. The write fires trg_bump_monitored_servers inside the function, as
--    the owner. Idempotent, applied on every managed startup: not a migration rung.
REVOKE UPDATE ON {config}.config_monitored_servers FROM {viewer}, {web};
-- #3314: the DELIVERY cooldown -- the sole throttle on a Slack/Teams/PagerDuty/webhook post -- is the one
-- alert-engine knob stored on config_notification rather than config_alert_settings, so update_alert_settings
-- spans two tables and needs a write here. This DOES widen mcp into a table holding bearer secrets (the SMTP
-- password blob, the Teams/Slack/generic webhook URLs, the PagerDuty routing key), so the grant is
-- COLUMN-level on exactly that one column -- the same shape as the config_service beacon grant above and for
-- the same reason. MEASURED, not assumed: as mcp, the baseline UPDATE raises 42501; with this grant it
-- succeeds; with the column SELECT revoked and this grant kept it STILL succeeds (so UPDATE is the privilege
-- doing the work, not an ambient SELECT); and a write to smtp_encrypted_password, slack_url or even the
-- non-secret sibling smtp_host stays 42501. A missing SELECT and a missing UPDATE both raise the identical
-- 42501 permission-denied-for-table-config_notification message, so only isolating the grants separates them.
-- The READ side needs nothing: email_cooldown_minutes is already in the section-6 non-secret column carve.
-- The BEACON is already covered: config_notification carries trg_bump_notification -> config_bump_version
-- (SECURITY INVOKER), which UPDATEs config_service.config_version AS mcp, and the column grant above serves it.
GRANT UPDATE (email_cooldown_minutes) ON {config}.config_notification TO {mcp};
-- #5825 (V187): update_alert_settings writes delivery.send_resolutions, the four per-channel resolution flags on the
-- same row. Behaviour toggles beside the cooldown, never a destination or a credential.
GRANT UPDATE (slack_send_resolutions, teams_send_resolutions, generic_send_resolutions, email_send_resolutions) ON {config}.config_notification TO {mcp};
-- #3598 (V131): notification routes. The parent row's posture is that a network token-holder never READS a
-- destination and never WRITES one either (the one config_notification write above is the cooldown column),
-- and a route IS a destination -- pointing a family's Slack at a URL of the caller's choosing would let mcp
-- redirect alert content (query text, server names) anywhere. So mcp gets exactly the two writes that move no
-- destination: DELETE (alerts fall back to the parent, which the operator configured) and UPDATE on the
-- enabled flag plus its modified_at stamp (set_notification_route_enabled / delete_notification_route), the
-- shape of set_mute_rule_enabled / delete_mute_rule. No INSERT, no destination column. (#6231: create and edit of a route's
-- non-destination fields go through the two functions in section 10, never through a grant here, and no MCP tool ever sets a
-- destination.) The READ side is the
-- section-6 carve: route_id, metric_match, enabled, smtp_recipients and the GENERATED configured_channels
-- presence column, never the URLs. The BEACON is covered: trg_bump_notification_routes -> config_bump_version
-- (SECURITY INVOKER) UPDATEs config_service.config_version AS mcp, which the two-column grant above serves.
GRANT UPDATE (enabled, modified_at), DELETE ON {config}.config_notification_routes TO {mcp};
-- #6036 (V193): set_notification_route_fallback writes the fallback route id, a pointer to another route (never a
-- destination). Guarded on the column, so a store below V193 still commits the rest; delete_notification_route clears
-- the references to the deleted route with the same grant.
DO $$
BEGIN
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
              WHERE attrelid = pg_catalog.to_regclass('{config}.config_notification_routes')
                AND attname = 'fallback_route_id' AND NOT attisdropped) THEN
      EXECUTE $v193f$
GRANT UPDATE (fallback_route_id) ON {config}.config_notification_routes TO {mcp};
$v193f$;
   END IF;
END $$;

-- 9. Server onboarding (the MCP server-admin write tools): the mcp role's monitored-server writes, mirroring
--    sections 7/8's model (an EXPLICIT single-table statement, NO ALTER DEFAULT PRIVILEGES). add_servers /
--    remove_server let a token-holder add or remove monitored servers in the SAME central store the Viewer's
--    Add / Manage-Servers dialogs write: INSERT/UPDATE/DELETE on config_monitored_servers. Still NARROW -- a
--    single non-secret-KEY table (the encrypted_password column is SELECT-carved from mcp by the section-6
--    secret-column ACL above, so mcp can WRITE a credential blob but never READ one back), never the
--    config_command service-credential pivot or a schema-wide config write. The BEACON is already covered: a
--    config_monitored_servers write fires trg_bump_monitored_servers -> config_bump_version (SECURITY INVOKER),
--    which UPDATEs config_service.config_version AS mcp, and section 8 already granted mcp
--    UPDATE (config_version, updated_at) ON config_service -- so no additional config_service grant is needed here.
GRANT INSERT, DELETE ON {config}.config_monitored_servers TO {mcp};
REVOKE UPDATE ON {config}.config_monitored_servers FROM {mcp};
-- The role and external ID of a server are set only through the edit function (and an INSERT): mcp's UPDATE
-- names every other column of the table and leaves out aws_role_arn, aws_external_id and the generated
-- aws_external_id_set. A column added to the table later is added to this list.
GRANT UPDATE ({McpMonitoredServerBaseUpdateColumns})
   ON {config}.config_monitored_servers TO {mcp};
-- V247 (#7639): the databases that get Extended Events sessions are a column that set_server_xe_session_databases writes with a plain UPDATE (edit_server
-- refuses it), so mcp updates it directly like the others. Its own statement, guarded on the column, so a store below V247 still commits the rest of the script.
DO $$
BEGIN
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
              WHERE attrelid = pg_catalog.to_regclass('{config}.config_monitored_servers')
                AND attname = 'xe_session_databases' AND NOT attisdropped) THEN
      EXECUTE $v247u$
GRANT UPDATE (xe_session_databases) ON {config}.config_monitored_servers TO {mcp};
$v247u$;
   END IF;
END $$;

-- 10. Custom-alert resolve-on-delete privileged write (#3334). The recovery/resolution row a caller-initiated
--     rule DELETE writes (CustomAlertEvaluator.WriteTeardownResolutionAsync) lands in config.config_alert_log,
--     which ONLY admin/owner may INSERT (section 3's schema-wide grant). But that delete runs as the
--     least-privilege caller -- mcp (the delete_custom_alert_rule tool) or viewer (DELETE /api/alerts) -- so a
--     direct INSERT is permission-denied, the write is failure-isolated, and the resolution row #3305 intends
--     was SILENTLY dropped, leaving a deleted firing rule showing ""open"" in history forever. Rather than a
--     blanket INSERT grant on the history table to viewer/mcp (which would let those roles fabricate ARBITRARY
--     history rows, including fake fires), a SECURITY DEFINER function confines the privileged write to EXACTLY
--     a no-channel resolution row: every delivery-shape column is HARDCODED (alert_sent false, notification_type
--     'none', current/threshold 0, muted false, no send_error/context) -- the same zeroed/unmuted resolution
--     shape BuildResolutionRecord + PgAlertHistoryStore.RecordAlertAsync write, but pinned to a NO-CHANNEL row
--     rather than a natural clear's 'tray' (a teardown surfaces no operator notification) -- so a caller can
--     page nothing and fabricate no fire; only server_id/name and the already-sanitized title/detail vary.
--     Definer-safe: owned by the store owner (the creating provisioning role, {owner}), an explicit pinned
--     search_path with pg_temp last and the table named by its schema, so no temporary object can redirect the config_alert_log write or now(), and a fully
--     parameterized INSERT with NO dynamic SQL. Created + REVOKEd-from-PUBLIC by the shared builder below;
--     EXECUTE is the only privilege the least-privilege roles get, and admin/owner keep their direct INSERT and
--     never call it. NOT a versioned migration: CREATE OR REPLACE is idempotent and owner-run every start and
--     has no probeable schema footprint (the section-1c role-SET rationale), so a V-number would drag in the
--     probe rung + ladder fixture + version-pin tests for no gain.
{BuildCustomAlertResolveFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.record_custom_alert_resolution(integer, text, text, text) TO {web}, {mcp};
-- #6334: the known-pattern entries' writes. The web editor (viewer) and the Viewer (admin) write config.config_known_patterns only
--     through these functions, and the MCP create_known_pattern / update_known_pattern / delete_known_pattern tools (#6398) call the same
--     functions as mcp; no role holds a direct INSERT/UPDATE/DELETE on the table. Owned by the store owner, pinned search_path, no dynamic SQL; created and
--     REVOKEd from PUBLIC by the shared builder. The reads need no grant: the schema-wide SELECT covers the table. The beacon trigger runs as
--     the function's owner, so no config_service grant is needed either. NOT a versioned migration, for the same reason as the edit function.
{BuildKnownPatternFunctionsSql(config)}
GRANT EXECUTE ON FUNCTION {config}.insert_known_pattern({InsertKnownPatternSignature}) TO {admin}, {web};
GRANT EXECUTE ON FUNCTION {config}.insert_known_pattern({InsertKnownPatternSignature}) TO {mcp};
GRANT EXECUTE ON FUNCTION {config}.update_known_pattern({UpdateKnownPatternSignature}) TO {admin}, {web};
GRANT EXECUTE ON FUNCTION {config}.update_known_pattern_if_unchanged({UpdateKnownPatternIfUnchangedSignature}) TO {admin}, {web};
GRANT EXECUTE ON FUNCTION {config}.update_known_pattern({UpdateKnownPatternSignature}) TO {mcp};
GRANT EXECUTE ON FUNCTION {config}.update_known_pattern_if_unchanged({UpdateKnownPatternIfUnchangedSignature}) TO {mcp};
GRANT EXECUTE ON FUNCTION {config}.delete_known_pattern(bigint) TO {admin}, {web};
GRANT EXECUTE ON FUNCTION {config}.delete_known_pattern(bigint) TO {mcp};
-- #5240: the edit write. The web edit route (viewer) and the MCP edit_server tool (mcp) call
--     {config}.edit_monitored_server for their one UPDATE of a config_monitored_servers row. It locks the row, checks
--     the expected modified_at, and refuses a change of host or port that keeps the stored secret on a SQL or
--     service-principal row (the caller must send a new secret with it). Owned by the store owner, pinned
--     search_path, one fixed UPDATE with no dynamic SQL; created and REVOKEd from PUBLIC by the shared builder
--     below, and EXECUTE is the only privilege viewer and mcp get for this write. NOT a versioned migration:
--     CREATE OR REPLACE is idempotent and owner-run every start. A self-managed store gets the same function from
--     tools/provision-roles.sql, and is told to re-run it when the function is missing.
{BuildEditMonitoredServerFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerSignature}) TO {web}, {mcp};
-- #6254: the 17-argument edit function stays as a permanent wrapper over the 18-argument one, for a caller built before the Query
--     Store replica column. It passes NULL for the replica and strips the column name from p_columns, so a caller of the older
--     signature can neither change nor clear a replica. Same grants, same owner.
{BuildEditMonitoredServerSeventeenWrapperSql(config)}
GRANT EXECUTE ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerSeventeenSignature}) TO {web}, {mcp};
-- #5452: the 15-argument edit function stays as a permanent wrapper over the 17-argument one, for a caller that
--     was built before the AWS role columns. It passes NULL for both and strips the two AWS column names from
--     p_columns, so a caller of the old signature can neither change nor clear a role. Same grants, same owner.
{BuildEditMonitoredServerLegacyWrapperSql(config)}
GRANT EXECUTE ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerLegacySignature}) TO {web}, {mcp};
-- #12299: the Azure resource id of a server is written through its own function, called in the edit's transaction after
--     edit_monitored_server has locked the row, checked modified_at and stamped it. Neither viewer nor mcp holds an UPDATE
--     on the column, for the reason the AWS role does not: it decides which cloud resource the service reads with its own credential.
{BuildSetAzureResourceIdFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.set_monitored_server_azure_resource_id({SetAzureResourceIdSignature}) TO {web}, {mcp};
-- #13213: a server's Google resource name is written the same way: the column decides which project the service reads.
{BuildSetGoogleResourceNameFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.set_monitored_server_google_resource_name({SetGoogleResourceNameSignature}) TO {web}, {mcp};
-- #12875: a server's Patroni addresses are written the same way: the column decides which hosts the service calls.
{BuildSetPatroniUrlsFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.set_monitored_server_patroni_urls({SetPatroniUrlsSignature}) TO {web}, {mcp};
-- #5941: the run-collectors-now request. The web route (viewer) and the MCP run_collectors_now tool (mcp) queue a
--     snapshot_now command through {config}.request_snapshot_now, the only way those two roles write a command row.
--     The command type is fixed in the body; the caller supplies a server id and an optional list of collector names
--     and nothing else, so it cannot reach the service-credential pivot that test_connect's args_json is. Owned by
--     the store owner, pinned search_path, no dynamic SQL; created and REVOKEd from PUBLIC by the shared builder.
--     NOT a versioned migration, for the same reason as the edit function above.
{BuildRequestSnapshotNowFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.request_snapshot_now(integer, text, text) TO {web}, {mcp};
-- #6386: the web's Run live now button on the Active Queries panel. The web route (viewer) queues a fetch_active_queries command
--     through {config}.request_active_queries_live, the only way viewer writes that command row. The command type is fixed in
--     the body and the caller supplies a server id and nothing else, so it cannot reach the service-credential pivot that
--     test_connect's args_json is. Owned by the store owner, pinned search_path, no dynamic SQL; created and REVOKEd from
--     PUBLIC by the builder. NOT a versioned migration, for the same reason as request_snapshot_now above.
{BuildRequestActiveQueriesLiveFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.request_active_queries_live(integer, text) TO {web};
-- #6389: the web's Generate now button on the Recommendations tab. The web route (viewer) queues an analyze_now command
--     through {config}.request_analyze_now, the only way viewer writes that command row. The command type is fixed in the body
--     and the caller supplies a server id and a requested_by label (the label is not checked: the web host and a locked-down
--     Viewer share the viewer login, and the web's log line is the record of who asked). Owned by the store owner, pinned search_path, no dynamic SQL; created
--     and REVOKEd from PUBLIC by the builder. NOT a versioned migration, for the same reason as request_snapshot_now above.
{BuildRequestAnalyzeNowFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.request_analyze_now(integer, text) TO {web};
-- #6231: the MCP route tools. mcp holds no INSERT on {config}.config_notification_routes and no SELECT or UPDATE on its
--     destination columns, and gets none here: create_notification_route and update_notification_route reach the table only
--     through these functions. create leaves every channel empty and update writes the match, scope, enabled flag, resolution
--     override and fallback (the match or scope only on a route with no explicit agent setting); neither takes a destination.
--     set_notification_route_destinations is the one function that sets a route's own destinations: the service seals each
--     webhook value for the route's own row first and passes it in, and the function stores only an empty value or a sealed one
--     (the address list is plain text). All three re-read the row FOR UPDATE and refuse an agent route inside the transaction,
--     unless the actor the service passes is an operator-class token (#6542 part 2). Granted to mcp only.
{BuildNotificationRouteFunctionsSql(config)}
GRANT EXECUTE ON FUNCTION {config}.create_notification_route(text, boolean, integer, integer, boolean, integer, text, text, text) TO {mcp};
GRANT EXECUTE ON FUNCTION {config}.update_notification_route(integer, text, text[], text, boolean, integer, integer, boolean, integer, text, text, text) TO {mcp};
GRANT EXECUTE ON FUNCTION {config}.set_notification_route_destinations(integer, text, text[], text, text, text, text, text) TO {mcp};
GRANT EXECUTE ON FUNCTION {config}.set_notification_route_agent(integer, text, text[], integer, integer, integer, integer, integer, integer, boolean, jsonb, text, boolean) TO {mcp};
-- #6394: the MCP generate_webhook_signing_key and remove_webhook_signing_key tools. mcp holds no UPDATE on a signing key column of {config}.config_notification
--     or {config}.config_notification_routes (they are secret columns) and no SELECT on them, and gets none here. The service reads the saved (sealed) URL
--     and proxy a new key is sealed for through its own store connection, so there is no function that returns them to mcp (an earlier build of this
--     change made read_webhook_signing_target; it is dropped here). set_webhook_signing_key stores a key the service sealed (only the shape of one:
--     sealed:v1:, the 16 character key id, base64) and moves the current key to the previous slot with the 7 day window the Viewer uses, and
--     clear_webhook_signing_key clears the key, the previous key and the window. Neither returns a key. Granted to mcp only.
{BuildWebhookSigningKeyFunctionsSql(config)}
GRANT EXECUTE ON FUNCTION {config}.set_webhook_signing_key(integer, text, text, text) TO {mcp};
GRANT EXECUTE ON FUNCTION {config}.clear_webhook_signing_key(integer) TO {mcp};
-- #6392: the MCP update_notification_channels tool. mcp holds no UPDATE on any secret column of {config}.config_notification (the SMTP
--     user name and password, the Teams, Slack and generic webhook URLs, the generic headers, the PagerDuty routing key) and no SELECT
--     on them, and gets none here: set_notification_channels is the one way it writes the default channels. The service seals each
--     secret first (the SMTP password for its host, port, SSL flag and user name; a webhook value for its slot, proxy and, for the
--     headers, the generic URL), and the function stores only an empty value or a sealed one, reads the row FOR UPDATE and makes the
--     Viewer's refusals (a change to what a saved secret is tied to needs the secret again, a signing key blocks a URL or proxy change).
--     It returns only whether each secret named in the call was saved before. The tool is served only under mcp.allowWrites with a token.
--     Granted to mcp only.
{BuildNotificationChannelsFunctionSql(config)}
GRANT EXECUTE ON FUNCTION {config}.set_notification_channels(text[], text, integer, boolean, text, text, text, text, text, text, text, text, text, text, text, text, text, boolean, text, boolean, text, text) TO {mcp};
-- #6230: the MCP incident tools (analyze now, purge now, test a connection, pause, resume) queue their command through
--     {config}.request_mcp_command, the only way the mcp role writes a command row. It names five command types and refuses any
--     other, builds a connection test from the stored server row (no credential or connection string is an argument), and
--     is granted to mcp only. Owned by the store owner, pinned search_path, no dynamic SQL. NOT a versioned migration.
{BuildRequestMcpCommandFunctionSql(config)}
REVOKE ALL ON FUNCTION {config}.request_mcp_command(text, integer, integer, text) FROM {mcp};
GRANT EXECUTE ON FUNCTION {config}.request_mcp_command(text, integer, integer, text) TO {mcp};
-- #6230: mcp holds no SELECT on config_command.result_json; it reads a command's status and result through
--     {config}.read_mcp_command_result, which answers only for the command types the MCP tools queue. Owned by the store
--     owner, pinned search_path, no dynamic SQL, granted to mcp only. NOT a versioned migration.
{BuildReadMcpCommandResultFunctionSql(config)}
REVOKE ALL ON FUNCTION {config}.read_mcp_command_result(bigint) FROM {mcp};
GRANT EXECUTE ON FUNCTION {config}.read_mcp_command_result(bigint) TO {mcp};
-- The store's own password rules for every role but the owner (see BuildServerPasswordRulesSql): a trigger on
--     config_monitored_servers that refuses a password reference (env: or file:) and a move that keeps the stored
--     password. Created here, not in a migration: CREATE OR REPLACE is idempotent and owner-run every start. A
--     self-managed store gets the same function and trigger from tools/provision-roles.sql.
{BuildServerPasswordRulesSql(config)}

-- 10b. External alert submit (#5654): another service raises an alert through Darling's channels, routes and mute rules
--     by calling {config}.submit_external_alert, as its OWN login (one login per source, created by the add-alert-source
--     verb). The function is the only way in: a source login holds no table privilege anywhere. It looks the caller
--     up by session_user in {config}.external_alert_source, so the source name comes from the login the connection
--     was opened as and there is no argument that names it; session_user is used rather than current_user because
--     inside a SECURITY DEFINER function current_user is the owner. A non-superuser cannot change session_user, and
--     SET ROLE moves only current_user, so a source cannot record an alert under another source's name. The
--     limits sit in the function: severity list, key/title/detail/server-name caps, a per-source rate per minute
--     (DL429) and a per-source cap on rows waiting for delivery (DL429), a fixed 15 minute expiry. Same pattern as
--     the section 10 function: owned by the store owner, pinned search_path with pg_temp last, every table named by
--     its schema, fully parameterized with NO dynamic SQL, created and REVOKEd from PUBLIC by the shared builder,
--     rebuilt on every start. NOT a versioned migration, for the section 10 reason. EXECUTE goes to the registered
--     source logins only (section 10c); the three Darling roles hold none.
{BuildExternalAlertSubmitFunctionSql(config)}

-- 10c. External alert tables and source logins (#5654). The three tables (V180) are written only by the store owner and
--     by the section 10b function. The blanket grants above gave admin INSERT/UPDATE/DELETE on every config table (section
--     3 and its default privileges), and with that admin could insert a pending row under any source, so the same
--     REVOKE ALL ... CASCADE as 10a takes every privilege from PUBLIC and the three roles, and SELECT is granted back
--     to the three roles (an operator reads the queue and the registry). It runs after every blanket grant above, and before 10a so that the password key tables' revoke stays the last
--     grant-side statement of the batch.
--     Then, for each registered source login that carries the '{AlertSourceRoleMarker}' marker: every attribute that widens
--     a role off, NOINHERIT, every role membership revoked, then membership in the '{AlertSourceGroupRoleName}' group granted
--     back (WITH INHERIT FALSE, SET FALSE from PostgreSQL 16), and exactly three grants -- CONNECT on this database, USAGE on
--     the {config} schema, EXECUTE on the 10b function. A registry row naming a role with no marker, or no role at all, is
--     skipped with a WARNING; a skipped role that exists loses EXECUTE on the 10b function.
--     The group is a NOLOGIN role marked '{AlertSourceGroupRoleMarker}' that holds nothing (an unmarked role of that name stops
--     the batch, the section 1 rule): it exists so the pg_hba line written for postgres.network.role ""sources"" names one
--     role. Every member that is not a registered, marked source login is revoked from it.
REVOKE ALL ON {config}.external_alert_source, {config}.external_alert_pending, {config}.external_alert_state
   FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.external_alert_source, {config}.external_alert_pending, {config}.external_alert_state
   TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.external_alert_source, {config}.external_alert_pending, {config}.external_alert_state
   TO {mcp};
REVOKE ALL ON FUNCTION {config}.submit_external_alert({ExternalAlertSubmitSignature}) FROM {admin}, {viewer}, {web}, {mcp};
REVOKE EXECUTE ON FUNCTION {config}.config_bump_version(), {config}.config_service_bump() FROM PUBLIC;
{BuildExternalAlertSourceRolesSql(config)}

-- 10d. Investigation tables (V184, #5632). The blanket config grants above gave admin INSERT/UPDATE/DELETE on all
--     six, so REVOKE ALL ... CASCADE takes every privilege from PUBLIC and the three roles, and SELECT goes back to
--     all three (the web dashboard and the MCP list read them). Then each writer gets only what it writes. The
--     service opens, joins, sweeps and journals as the owner. mcp (the claim and submit tools) updates only the
--     claim and report columns of a request, inserts a report and a journal row, and proposes a note. The agent
--     tools (claim, submit) leave the note's state column to its default, pending, but the database does not hold mcp to
--     that: since #6400 mcp also holds INSERT on state, because the person-only investigation tools (write, approve and reject a
--     note, close a request, save a profile) run as mcp. What keeps an agent from them is the tool policy (NeverAgentTools), not this role. admin (the WPF viewer) closes a
--     request, writes the environment profiles, writes, decides or deletes a note, and journals what it did.
--     Nothing but the owner writes the alert links (but for the Viewer's practice copy, section 10e). An identity column needs no sequence grant. One table per write
--     grant, so provision-roles.sql's mirror (its step 3i) is compared grant for grant. It runs after every blanket
--     grant above, and before 10a.
REVOKE ALL ON {config}.investigation_requests, {config}.investigation_request_alerts, {config}.investigation_reports,
   {config}.investigation_journal, {config}.investigation_notes, {config}.agent_environment_profiles
   FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_requests, {config}.investigation_request_alerts, {config}.investigation_reports,
   {config}.investigation_journal, {config}.investigation_notes, {config}.agent_environment_profiles
   TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.investigation_requests, {config}.investigation_request_alerts, {config}.investigation_reports,
   {config}.investigation_journal, {config}.investigation_notes, {config}.agent_environment_profiles
   TO {mcp};
GRANT UPDATE (state, claimed_by, claim_id, claimed_at, lease_until, claim_count, brief_format, brief, reported_at)
   ON {config}.investigation_requests TO {mcp};
-- #6008 (V193): submit_investigation_report writes follow_up_at onto the report's own request. Guarded on the column,
-- as the #6036 fallback grant is, so a store below V193 still commits the rest; provision-roles.sql step 3i mirrors it.
DO $$
BEGIN
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
              WHERE attrelid = pg_catalog.to_regclass('{config}.investigation_requests')
                AND attname = 'follow_up_at' AND NOT attisdropped) THEN
      EXECUTE $v193u$
GRANT UPDATE (follow_up_at) ON {config}.investigation_requests TO {mcp};
$v193u$;
   END IF;
END $$;
-- #6009 (V193): the deploy condition beside it, guarded the same way; provision-roles.sql step 3i mirrors it.
DO $$
BEGIN
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
              WHERE attrelid = pg_catalog.to_regclass('{config}.investigation_requests')
                AND attname = 'follow_up_condition' AND NOT attisdropped) THEN
      EXECUTE $v193c$
GRANT UPDATE (follow_up_condition) ON {config}.investigation_requests TO {mcp};
$v193c$;
   END IF;
END $$;
GRANT INSERT ON {config}.investigation_reports TO {mcp};
GRANT INSERT ({JournalWriterColumns}) ON {config}.investigation_journal TO {mcp};
GRANT INSERT (server_id, story_path_hash, dedup_key, metric_name, note_text, author, source_request_id)
   ON {config}.investigation_notes TO {mcp};
GRANT UPDATE (state, closed_at, closed_by, closed_reason) ON {config}.investigation_requests TO {admin};
GRANT INSERT ({JournalWriterColumns}) ON {config}.investigation_journal TO {admin};
GRANT INSERT, DELETE ON {config}.investigation_notes TO {admin};
GRANT UPDATE (state, decided_at, decided_by, expires_at) ON {config}.investigation_notes TO {admin};
-- #6400: the four investigation admin tools (write_investigation_note, approve_investigation_note, reject_investigation_note,
--     close_investigation_request) run the same store code the web routes and the Viewer run, as mcp. They need the columns admin's
--     statements set and nothing more: close stamps the three close columns beside the state mcp already updates; a written note is
--     inserted approved (state, the two clock columns, expires_at and the decider) beside the columns an agent's proposal sets; a
--     decision updates the three columns that set the state and the decider (admin also updates expires_at, which no
--     mcp statement does: a note's expiry is set when it is inserted). The journal INSERT is mcp's already. No DELETE on notes, no INSERT on a
--     request, no profile write: the tools do none of them. Provisioning re-runs every start, so no migration rung carries this.
GRANT UPDATE (closed_at, closed_by, closed_reason) ON {config}.investigation_requests TO {mcp};
GRANT INSERT (state, created_at, expires_at, decided_at, decided_by) ON {config}.investigation_notes TO {mcp};
GRANT UPDATE (state, decided_at, decided_by) ON {config}.investigation_notes TO {mcp};
GRANT INSERT, UPDATE, DELETE ON {config}.agent_environment_profiles TO {admin};
-- #6400: save_environment_profile (the web's PUT /api/environment-profiles) runs InvestigationRequestStore.SaveProfileAsync as mcp. The
--     statements set the five profile columns on an insert (the profile_id identity takes its default), update three of them on a
--     conflict and a blank save deletes the scope's profile; the scope lock (SELECT ... FOR UPDATE) rides on the UPDATE grant. The
--     journal INSERT is mcp's already. Provisioning re-runs every start, so no migration rung carries this.
GRANT INSERT (scope_server_id, scope_tag_id, profile_text, modified_at, modified_by) ON {config}.agent_environment_profiles TO {mcp};
GRANT UPDATE (profile_text, modified_at, modified_by) ON {config}.agent_environment_profiles TO {mcp};
GRANT DELETE ON {config}.agent_environment_profiles TO {mcp};
-- #6003 review: the journal is the event log the service signs and delivers, and mcp and admin hold INSERT on it, so a
--     trigger keeps the event rows, their delivery and fallback marks and the time order to the owner (see
--     BuildJournalEventRulesSql). Created here, not in a migration, as the password rules are; a self-managed store gets
--     the same function and trigger from tools/provision-roles.sql step 3i. The INSERT grants above name their columns and
--     leave out journal_id and event_id: a role that could set them (OVERRIDING SYSTEM VALUE) could fill the identity's
--     next million values and make every service insert fail with a duplicate key. The same trigger idea guards the alert
--     links (BuildRequestAlertLinkRulesSql): admin's INSERT there is for a practice request's copy only.
{BuildJournalEventRulesSql(config)}
{BuildRequestAlertLinkRulesSql(config)}

-- 10e. Level 2 tables (V191, #5909): the threshold overrides an agent sets and the feedback on a report. The default
--     privileges already give admin INSERT/UPDATE/DELETE and viewer SELECT on a table made after them, but the grants are
--     spelled out here, after a REVOKE ALL ... CASCADE (which also takes TRIGGER and REFERENCES), so the result does not
--     depend on when the table was made. admin (the desktop Viewer) writes both. viewer reads both and writes neither.
--     mcp (the agent's change tools) writes the overrides only, and reads the feedback. The overrides carry V191's reload
--     beacon trigger, which UPDATEs config_service.config_version as the caller, and mcp already holds the two-column
--     UPDATE grant on config_service that it needs (the mute rules use it too), so no grant moves there. An identity
--     column needs no sequence grant. The mcp write grant on the overrides is table-level on purpose, unlike 10d's column
--     list on the notes: a note's state column carries authority (a person decides it), while an override IS the agent's
--     action, taking effect when the engine reloads, so the agent sets, changes and withdraws overrides, including one a
--     person made. set_by names who set the row and is not a guard; the Level 2 loader's rules (#5910) decide which keys
--     and values the agent may write, and the table has no authority column to protect. It runs after every blanket grant
--     above, and before 10a.
REVOKE ALL ON {config}.config_threshold_overrides, {config}.investigation_feedback
   FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.config_threshold_overrides, {config}.investigation_feedback TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.config_threshold_overrides, {config}.investigation_feedback TO {mcp};
GRANT INSERT, UPDATE, DELETE ON {config}.config_threshold_overrides TO {admin};
GRANT INSERT, UPDATE, DELETE ON {config}.investigation_feedback TO {admin};
GRANT INSERT, UPDATE, DELETE ON {config}.config_threshold_overrides TO {mcp};
-- #6401: set_agent_actions_enabled (the MCP twin of the web's PUT /api/agent-changes/switch) updates the service row's switch and who set it.
-- UPDATE only, column-level on exactly those columns, so mcp still cannot write paused, capture_plans or any other flag, and cannot create the row:
-- the service creates it when it copies darling.json into the store, and a switch written before then must not make the store look set up.
-- agent_actions_enabled arrives with V191, the version that makes the block above run.
GRANT UPDATE (agent_actions_enabled, updated_by) ON {config}.config_service TO {mcp};
-- #5918: the Viewer opens a practice request (V191's practice_of) and copies its case's alert rows, so these two grants are here, after 10d's revoke.
GRANT INSERT (request_id, route_id, server_id, server_name, family, first_metric, story_path_hash, first_alert_at, last_alert_at,
   window_until, opened_at, expires_at, lease_minutes, autonomy_level, alert_count, practice_of) ON {config}.investigation_requests TO {admin};
GRANT INSERT ON {config}.investigation_request_alerts TO {admin};
-- #6400: start_practice_request and record_investigation_feedback run InvestigationPracticeStore.OpenAsync and
--     InvestigationFeedbackStore.RecordAsync as mcp, so mcp holds what those two statements set and nothing more: the practice's request row
--     and its copied alert rows (the journal INSERT is mcp's already, and trg_investigation_request_alerts_owner_rows still refuses a
--     link to any request but a practice one), and a feedback row (the insert's six columns, and on a conflict the author's earlier
--     row is replaced: the five text columns and created_at). No DELETE on feedback, no UPDATE of a request. Provisioning re-runs
--     every start, so no migration rung carries this.
GRANT INSERT (request_id, route_id, server_id, server_name, family, first_metric, story_path_hash, first_alert_at, last_alert_at,
   window_until, opened_at, expires_at, lease_minutes, autonomy_level, alert_count, practice_of) ON {config}.investigation_requests TO {mcp};
GRANT INSERT (request_id, alert_time, server_id, metric_name, dedup_key, current_value, threshold_value, muted, detail_text, context_json, severity)
   ON {config}.investigation_request_alerts TO {mcp};
GRANT INSERT (request_id, verdict, corrected_verdict, missed_step, comment, author) ON {config}.investigation_feedback TO {mcp};
GRANT UPDATE (verdict, corrected_verdict, missed_step, comment, author, created_at) ON {config}.investigation_feedback TO {mcp};

-- 10e2. The per-server action switches (V196, #5632 step 5). Every role reads them and NO role but the store owner (the service)
--     writes them: the default privileges would give admin INSERT/UPDATE/DELETE on a table made after them, so REVOKE ALL ... CASCADE
--     takes every privilege from PUBLIC and the three roles, and SELECT goes back to all three. No MCP tool, web route or darling.json
--     key can turn a switch on. How a person turns one on is a later grant, added here and in provision-roles.sql step 3j2. It runs
--     after every blanket grant above, and before 10a.
REVOKE ALL ON {config}.config_server_actions FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.config_server_actions TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.config_server_actions TO {mcp};

-- 10e3. The people directory (V237, #7107): the people, their identities and their grants. Every role reads them and NO role but the store
--     owner (the service, through PersonDirectory, which journals each change) writes them: the default privileges would give admin
--     INSERT/UPDATE/DELETE on a table made after them, so REVOKE ALL ... CASCADE takes every privilege from PUBLIC and the four roles,
--     and SELECT goes back to all four. A table's REVOKE does not reach its identity sequences, which the default privileges give admin
--     USAGE and SELECT on (so admin could call nextval and spend ids), so each sequence is revoked by name too. No MCP tool, web login or
--     chat message writes a person. provision-roles.sql step 3j3 mirrors it. It runs after every blanket grant above, and before 10a.
REVOKE ALL ON {config}.person, {config}.person_identity, {config}.person_grant FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.person, {config}.person_identity, {config}.person_grant TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.person, {config}.person_identity, {config}.person_grant TO {mcp};
DO $people_seq$
DECLARE
   sequence_name text;
BEGIN
   FOREACH sequence_name IN ARRAY ARRAY[
      pg_catalog.pg_get_serial_sequence('{config}.person', 'person_id'),
      pg_catalog.pg_get_serial_sequence('{config}.person_identity', 'identity_id'),
      pg_catalog.pg_get_serial_sequence('{config}.person_grant', 'grant_id')]
   LOOP
      EXECUTE pg_catalog.format('REVOKE ALL ON SEQUENCE %s FROM PUBLIC, %I, %I, %I, %I', sequence_name, '{admin}', '{viewer}', '{web}', '{mcp}');
   END LOOP;
END $people_seq$;

-- 10e4. The action proposals (V238, #7109). NO role but the store owner (the service's proposal store, which journals each state change)
--     writes them: REVOKE ALL ... CASCADE takes every privilege the default privileges gave, and SELECT goes back to admin, viewer and web,
--     which read proposals. mcp reads none: no tool reads a proposal, and its binding holds statement text. The table has no sequence.
--     provision-roles.sql step 3j4 mirrors it.
REVOKE ALL ON {config}.agent_action_proposals FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.agent_action_proposals TO {admin}, {viewer}, {web};

-- 10e5. The request Slack threads (V252, #7656): the channel and parent ts of each request's thread. NO role but the store owner (the
--     service's thread poster) writes them: REVOKE ALL ... CASCADE takes every privilege the default privileges gave, and SELECT goes
--     back to admin alone. No viewer, web or MCP read exists. The table has no sequence. provision-roles.sql step 3j5 mirrors it.
REVOKE ALL ON {config}.investigation_request_threads FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_request_threads TO {admin};
-- 10e6. The Slack cards (V253, #7658): the channel and ts of each card the bot posted with buttons, and its state. Owner-written as the
--       threads are, SELECT to admin alone. provision-roles.sql step 3j6 does the same.
REVOKE ALL ON {config}.investigation_slack_posts FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_slack_posts TO {admin};
-- 10e7. The chat requests (V254, #7659): who asked in a chat request, and each person's message. Owner-written as the threads are, SELECT to
--       admin alone. mcp reads neither: a person's text reaches an agent only through the claim answer the service composes.
--       provision-roles.sql step 3j7 does the same.
REVOKE ALL ON {config}.investigation_request_askers FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_request_askers TO {admin};
REVOKE ALL ON {config}.investigation_person_messages FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_person_messages TO {admin};

-- 10e8. The planned change windows (V318, #9485): when a planned change touches which servers. The service opens requests as the owner and reads the windows to
--       hold a request that opens inside one, so nothing else needs to write. Every role reads the windows (the web dashboard and the MCP read name them).
--       REVOKE ALL ... CASCADE takes every privilege the default privileges gave, then SELECT goes back to all four. The declare and clear writes are a later grant.
--       provision-roles.sql step 3j8 does the same.
REVOKE ALL ON {config}.investigation_change_windows FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_change_windows TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.investigation_change_windows TO {mcp};

-- 10e9. The dated corrections an agent adds to its own report (V332, #10245), append-only. Every role reads them, mcp alone inserts (the correct tool runs as that
--       login), and no role may change or remove a row: REVOKE ALL ... CASCADE takes every privilege the default privileges gave, then SELECT goes back to all four
--       and INSERT to mcp. provision-roles.sql step 3j9 does the same.
REVOKE ALL ON {config}.investigation_report_corrections FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_report_corrections TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.investigation_report_corrections TO {mcp};
GRANT INSERT ON {config}.investigation_report_corrections TO {mcp};

-- 10f. Phase C tables (V193, #5997): the evidence of a request, the daily deadlock signature counts and the signature
--     merges. Only the store owner (the service) writes them. The default privileges would give admin INSERT/UPDATE/DELETE
--     on a table made after them, so REVOKE ALL ... CASCADE (which also takes TRIGGER and REFERENCES) takes every privilege
--     from PUBLIC and the three roles, and SELECT goes back to all three: the web dashboard and the MCP tools read them.
--     A later slice that lets a role write one adds that single grant here and in provision-roles.sql step 3l. The new
--     columns on existing tables need no grant here: the investigation tables' grants are per table or name only the
--     columns a role writes, and the notification tables' read carve is ViewerRestrictedConfigTables, which keeps the
--     signing keys from viewer and mcp.
--     It runs after every blanket grant above, and before 10a.
REVOKE ALL ON {config}.investigation_evidence, {config}.investigation_signature_days, {config}.investigation_signature_merges
   FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.investigation_evidence, {config}.investigation_signature_days, {config}.investigation_signature_merges
   TO {admin}, {viewer}, {web};
GRANT SELECT ON {config}.investigation_evidence, {config}.investigation_signature_days, {config}.investigation_signature_merges
   TO {mcp};
-- #6006: the one write a role gets here. The gated merge tool runs as mcp and adds a merge row, naming only the columns an
-- agent supplies (merge_id and merged_at are the table's own); a person's undo runs as admin and stamps undone_at and undone_by.
GRANT INSERT (server_id, signature, merged_into, reason, merged_by) ON {config}.investigation_signature_merges TO {mcp};
GRANT UPDATE (undone_at, undone_by) ON {config}.investigation_signature_merges TO {admin};
-- #6401: undo_agent_change undoes a signature merge the way the web's undo does, by stamping the row; so mcp gets the same two columns.
GRANT UPDATE (undone_at, undone_by) ON {config}.investigation_signature_merges TO {mcp};

-- 10a. The password key tables (V165, #5366; V167 adds the legacy pin candidate table): written only by the store owner (the service, its command line and the
--     migration runner); a trigger on each table refuses every other writer. This is the grant side of the same rule,
--     and it runs after EVERY blanket grant above (the schema-wide SELECT and write grants and the mcp column ACL), so
--     none of them can put a privilege back. REVOKE ALL ... CASCADE takes every privilege on the five tables from
--     PUBLIC and the three roles, TRIGGER and REFERENCES included, so no role can add a new trigger or foreign key. A
--     trigger or foreign key already there (made while a role held the privilege) is dropped by the loops below, with
--     a WARNING, because it would outlast the REVOKE. Then SELECT on the key and service-state tables is granted back
--     to {admin} only (the desktop Viewer reads them as admin), and the DO block checks that nothing else is left; the
--     pin tables are read by the owner only. Provisioning runs after the migrations, so the tables exist here.
REVOKE ALL ON {config}.password_key, {config}.password_key_service,
   {config}.legacy_secret_pin, {config}.legacy_secret_pin_marker FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
REVOKE ALL ON {config}.legacy_secret_pin_candidate FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
-- V198 (#6066): the pseudonym key table; no role but the store owner reads it, so nothing is granted back.
REVOKE ALL ON {config}.pseudonym_key FROM PUBLIC, {admin}, {viewer}, {web}, {mcp} CASCADE;
GRANT SELECT ON {config}.password_key, {config}.password_key_service TO {admin};
DO $do$
DECLARE
   stray record;
BEGIN
   FOR stray IN
      SELECT t.tgname, t.tgrelid::pg_catalog.regclass::pg_catalog.text AS tablename
      FROM pg_catalog.pg_trigger AS t
      WHERE NOT t.tgisinternal
        AND t.tgrelid IN (pg_catalog.to_regclass('{config}.password_key'), pg_catalog.to_regclass('{config}.password_key_service'), pg_catalog.to_regclass('{config}.legacy_secret_pin'), pg_catalog.to_regclass('{config}.legacy_secret_pin_marker'), pg_catalog.to_regclass('{config}.legacy_secret_pin_candidate'), pg_catalog.to_regclass('{config}.pseudonym_key'))
        AND t.tgname NOT IN ('trg_password_key_owner_only_row', 'trg_password_key_owner_only_truncate', 'trg_password_key_service_owner_only_row', 'trg_password_key_service_owner_only_truncate', 'trg_legacy_secret_pin_owner_only_row', 'trg_legacy_secret_pin_owner_only_truncate', 'trg_legacy_secret_pin_marker_owner_only_row', 'trg_legacy_secret_pin_marker_owner_only_truncate', 'trg_legacy_secret_pin_candidate_owner_only_row', 'trg_legacy_secret_pin_candidate_owner_only_truncate', 'trg_pseudonym_key_owner_only_row', 'trg_pseudonym_key_owner_only_truncate')
   LOOP
      RAISE WARNING 'Dropped trigger % from % because only the store owner may write the password key tables.', stray.tgname, stray.tablename;
      EXECUTE pg_catalog.format('DROP TRIGGER %I ON %s', stray.tgname, stray.tablename);
   END LOOP;

   FOR stray IN
      SELECT k.conname, k.conrelid::pg_catalog.regclass::pg_catalog.text AS tablename
      FROM pg_catalog.pg_constraint AS k
      WHERE k.contype = 'f'
        AND k.confrelid IN (pg_catalog.to_regclass('{config}.password_key'), pg_catalog.to_regclass('{config}.password_key_service'), pg_catalog.to_regclass('{config}.legacy_secret_pin'), pg_catalog.to_regclass('{config}.legacy_secret_pin_marker'), pg_catalog.to_regclass('{config}.legacy_secret_pin_candidate'), pg_catalog.to_regclass('{config}.pseudonym_key'))
   LOOP
      RAISE WARNING 'Dropped foreign key % on % because it references a password key table.', stray.conname, stray.tablename;
      EXECUTE pg_catalog.format('ALTER TABLE %s DROP CONSTRAINT %I', stray.tablename, stray.conname);
   END LOOP;

   IF EXISTS (
      SELECT 1
      FROM pg_catalog.pg_class AS c
      CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) AS a
      LEFT JOIN pg_catalog.pg_roles AS r ON r.oid = a.grantee
      WHERE c.oid IN (pg_catalog.to_regclass('{config}.password_key'), pg_catalog.to_regclass('{config}.password_key_service'), pg_catalog.to_regclass('{config}.legacy_secret_pin'), pg_catalog.to_regclass('{config}.legacy_secret_pin_marker'), pg_catalog.to_regclass('{config}.legacy_secret_pin_candidate'), pg_catalog.to_regclass('{config}.pseudonym_key'))
        AND (a.grantee = 0 OR r.rolname IN ('{admin}', '{viewer}', '{web}', '{mcp}'))
        AND NOT (COALESCE(r.rolname = '{admin}', false) AND a.privilege_type = 'SELECT'
                 AND c.oid IN (pg_catalog.to_regclass('{config}.password_key'), pg_catalog.to_regclass('{config}.password_key_service')))
   ) THEN
      RAISE EXCEPTION 'A role other than the store owner still holds a privilege it should not on a password key table.';
   END IF;
END
$do$;

-- 10g. The web login's writes, taken from viewer. The web host used to connect as viewer and viewer held every write the
--     dashboard's pages make; those grants now go to the {web} role (above), and viewer is SELECT plus the secret-column
--     carve. A store that ran an earlier build keeps the old grants on viewer until this statement removes them, so every
--     start revokes them and the first start after an upgrade converges. REVOKE removes only privileges granted by the role
--     that issues it, and this batch granted them as that same owner. A table-level REVOKE of UPDATE also removes any
--     column-level UPDATE, so config_service and config_alert_log leave viewer with no write at all.
REVOKE INSERT, UPDATE, DELETE ON {config}.custom_views, {config}.custom_alert_rules, {config}.database_state_expected,
   {config}.config_mute_rules, {config}.server_tags, {config}.server_tag_map, {config}.query_tags,
   {config}.query_tag_assignments, {config}.query_tag_rules, {config}.query_tag_map, {config}.config_monitored_servers FROM {viewer};
REVOKE UPDATE ON {config}.config_service, {config}.config_alert_log FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.record_custom_alert_resolution(integer, text, text, text) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.insert_known_pattern({InsertKnownPatternSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.update_known_pattern({UpdateKnownPatternSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.update_known_pattern_if_unchanged({UpdateKnownPatternIfUnchangedSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.delete_known_pattern(bigint) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerSeventeenSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.edit_monitored_server({EditMonitoredServerLegacySignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.set_monitored_server_azure_resource_id({SetAzureResourceIdSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.set_monitored_server_google_resource_name({SetGoogleResourceNameSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.set_monitored_server_patroni_urls({SetPatroniUrlsSignature}) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.request_snapshot_now(integer, text, text) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.request_active_queries_live(integer, text) FROM {viewer};
REVOKE EXECUTE ON FUNCTION {config}.request_analyze_now(integer, text) FROM {viewer};

-- 11. Role memberships (#3914): the four roles hold none. Nothing above grants one, so every membership in which
--     admin, viewer or mcp is the MEMBER was given by someone else, and each outranks the grants above -- a
--     pg_read_all_data undoes the secret-column carve, and membership in the owner is every privilege the owner
--     has. A role this batch adopts would otherwise keep them, so every one is revoked, every start.
--     GRANTED BY the recorded grantor: since PostgreSQL 16 a superuser's plain REVOKE removes only the grants
--     recorded as the bootstrap superuser's, and leaves one made by any other role in place with a WARNING.
--     CASCADE: a grant the member itself made with an ADMIN OPTION depends on that membership, and RESTRICT would
--     fail the whole batch on it every start. A grantor that no longer exists (possible before 16, which ignores
--     the grantor on REVOKE) is left out of the statement. A row an earlier CASCADE already removed draws a
--     WARNING, never an error.
DO $do$
DECLARE
   membership record;
BEGIN
   FOR membership IN
      SELECT g.rolname AS granted, m.rolname AS member, b.rolname AS grantor
      FROM pg_catalog.pg_auth_members AS a
      JOIN pg_catalog.pg_roles AS g ON g.oid = a.roleid
      JOIN pg_catalog.pg_roles AS m ON m.oid = a.member
      LEFT JOIN pg_catalog.pg_roles AS b ON b.oid = a.grantor
      WHERE m.rolname IN ('{admin}', '{viewer}', '{web}', '{mcp}')
   LOOP
      EXECUTE format('REVOKE %I FROM %I', membership.granted, membership.member)
         || CASE WHEN membership.grantor IS NULL THEN '' ELSE format(' GRANTED BY %I', membership.grantor) END
         || ' CASCADE';
   END LOOP;
END $do$;

-- Managed web credentials have their own protected-table carve, after every blanket grant.
{WebAccessGroupSchema.ReassertPermissionsSql}

-- V275 (#8737): the personal MCP token table. No role but the store owner reads or writes it, so nothing is granted back.
{PersonalTokenSchema.ReassertPermissionsSql(config, admin, viewer, web, mcp)}
";
    }

}
