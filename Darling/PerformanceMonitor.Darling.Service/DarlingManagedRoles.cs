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

/// <summary>
/// Least-privilege role provisioning for the managed store (#1262), in the conf-append discipline of <see cref="DarlingManagedPostgres"/>.
/// The service connects as the bootstrap superuser <c>darling</c> and provisions LOGIN roles for everything else
/// (<c>BuildProvisioningSql</c> holds the grants).
/// <list type="bullet">
/// <item><c>admin</c>: writes on <c>config</c> only.</item>
/// <item><c>viewer</c>: <c>encrypted_password</c> stays SELECT-carved (<c>ViewerDataService.ReadOnlyProbeSql</c>).</item>
/// <item><c>mcp</c>: network-exposed, so enumerated single-table or single-column writes only, never <c>ALTER DEFAULT PRIVILEGES</c> and
/// never <c>admin</c>, which would hand a token holder the <c>config_command</c> credential pivot. Secrets go through
/// <c>set_notification_channels</c> (#6392).</item>
/// </list>
/// Managed provisioning is Windows-only (DPAPI), carried on the members rather than the type because the compose
/// <c>statement_timeout</c> surface (<see cref="ShouldReassertComposeStatementTimeout"/>) is platform-neutral (#2918). The Linux compose
/// store is <see cref="EnsureComposeStoreProvisionedAsync"/> (#3914). A bring-your-own store uses <c>Darling/tools/provision-roles.sql</c>
/// (<see cref="DarlingStoreLogins"/>).
/// </summary>
public static partial class DarlingManagedRoles
{
    /// <summary>
    /// The words every refusal and log line uses to name the role-provisioning script, which the release zip carries beside the service exe
    /// and a source build has at <c>Darling/tools</c>. The managed and compose stores never run it by hand.
    /// </summary>
    public const string ProvisionRolesScriptPath = "provision-roles.sql in the install folder (Darling/tools/provision-roles.sql in the source tree)";

    /// <summary>
    /// The comment stamped on every Darling-created login role. Role names are bare (<c>admin</c>/<c>viewer</c>), so an existing role WITHOUT
    /// this marker makes provisioning fail loud rather than reset its password or privileges.
    /// </summary>
    public const string RoleMarker = "darling-managed";

    /// <summary>
    /// The marker comment on a login role that belongs to an external alert source (#5654). The batch re-asserts a source role's grants only
    /// when the role carries it, so a registry row naming some other role (a typo, or the owner) changes nothing about that role.
    /// </summary>
    public const string AlertSourceRoleMarker = "darling-alert-source";

    /// <summary>
    /// The NOLOGIN group role every external alert source login belongs to (#5654). It holds no privilege: it exists so one pg_hba line
    /// (<c>hostssl darling +darling_alert_sources …</c>) admits every source login. Membership is WITH INHERIT FALSE, SET FALSE on PostgreSQL 16+.
    /// </summary>
    public const string AlertSourceGroupRoleName = "darling_alert_sources";

    /// <summary>
    /// The marker comment on <see cref="AlertSourceGroupRoleName"/> (#5654). The same rule as <see cref="RoleMarker"/>: a role of
    /// that name without this marker makes provisioning fail rather than be taken over.
    /// </summary>
    public const string AlertSourceGroupRoleMarker = "darling-alert-source-group";

    /// <summary>The number of connections one external alert source login may hold at once (#5654), set on every start. A login cannot raise its own limit.</summary>
    public const int AlertSourceConnectionLimit = 5;

    /// <summary>The argument types of <c>config.submit_external_alert</c> (#5654), in order. The one place the signature is written, so the grant and the revoke cannot drift from the function.</summary>
    internal const string ExternalAlertSubmitSignature = "text, text, text, text, text, text, double precision";

    /// <summary>
    /// The marker on roles provisioned on the compose store (#3914). Not <see cref="RoleMarker"/>, which <c>tools/provision-roles.sql</c> stamps:
    /// sharing it would let the service reset the passwords of roles an operator created with the script (<see cref="RefuseComposeStore"/>).
    /// </summary>
    public const string ComposeStoreRoleMarker = "darling-compose";

    /// <summary>
    /// The <c>config</c> tables with secret columns <c>viewer</c> must never read, each with the exact non-secret columns it may (#1262).
    /// Fail-closed: a new column stays hidden until added here (<c>DarlingSecuritySplitLiveTests</c> enforces it), and a new secret-bearing
    /// table must be listed too, since its default-privilege grant would expose every column.
    /// </summary>
    public static readonly IReadOnlyList<ViewerSecretTableAcl> ViewerRestrictedConfigTables = new[]
    {
        new ViewerSecretTableAcl(
            "config_monitored_servers",
            NonSecretColumns: new[]
            {
                "server_id", "name", "host", "database", "auth", "username", "encrypt_mode",
                "trust_server_certificate", "read_only_intent", "multi_subnet_failover",
                "excluded_databases", "monthly_cost_usd", "capture_plans", "is_enabled",
                /* V247 (#7639): database names, non-secret like excluded_databases. */
                "xe_session_databases",
                "created_at", "modified_at", "alert_delivery_mode_override",
                /* V68. Non-secret: which engine a target is, and its port, are exactly as sensitive as its
                   host — which is already readable. The fail-closed design is why they have to be named at
                   all: an unclassified column stays invisible to `viewer` rather than being exposed by
                   default, so the live security gate fails until someone decides which side it is on. */
                "engine", "port",
                /* V107 (#2138): whether the force-plan bot may write to this server. Non-secret — an
                   arm/disarm STATE, exactly as sensitive as is_enabled beside it, and the viewer has to
                   be able to SHOW which servers are armed for the opt-in to be auditable at all. The
                   fail-closed gate is why it must be named here: unclassified stays invisible to
                   `viewer` and the live security test fails until someone decides which side it is on. */
                "plan_force_bot_enabled",
                /* V113 (#2138 phase 1): the remediation credential's LOGIN NAME. Non-secret on the same
                   reasoning as `username` two lines up — a login name is not a credential, and it is the
                   only column that can answer "which identity would a remediation run as", which an
                   operator has to be able to audit without holding the secret. It is also how the viewer
                   learns a server is armed at all: the phase-1 surface exists when this is non-null, so a
                   `viewer` seat that could not read it would see no surface on an armed server. */
                "remediation_username",
                /* V203 (#6170): the hypothetical-index login's LOGIN NAME. Non-secret on the same reasoning as `remediation_username`. */
                "hypothetical_index_username",
                /* V213 (#6254): the Query Store replica HOST. Non-secret on the same reasoning as `host` above, which is already readable. */
                "query_store_replica",
                /* V169 (#5452): the AWS role Darling assumes for an RDS or Aurora target, and whether an external
                   ID is stored with it. Non-secret: an account id is an identifier, not a credential, and the
                   viewer has to be able to SHOW which role a target uses. The flag lets it show that an
                   external ID is set without ever being able to read the ID. */
                "aws_role_arn", "aws_external_id_set",
                /* V390 (#12299): the Azure resource id of a flexible server. Non-secret: an ARM id is an identifier, as sensitive as the host
                   it must match, and the viewer has to be able to SHOW which resource a target reads. */
                "azure_resource_id",
            },
            /* remediation_encrypted_password is the same kind of thing as encrypted_password beside it: a
               DPAPI blob whose whole purpose is to authenticate a WRITE to a monitored server, so if
               anything in this table is secret it is. Named explicitly rather than left unclassified
               because unclassified is only invisible until someone "fixes" the failing security gate by
               adding the column to whichever list is nearer. */
            /* aws_external_id (V169, #5452) is write-only for these roles. AWS does not treat an external ID as
               a secret, but a role that trusts a whole account plus an external ID is only as closed as that ID
               is private, so it is named here rather than left unclassified. */
            SecretColumns: new[] { "encrypted_password", "remediation_encrypted_password", "aws_external_id", "hypothetical_index_encrypted_password" }),

        new ViewerSecretTableAcl(
            "config_command",
            NonSecretColumns: new[]
            {
                "command_id", "created_at", "requested_by", "command_type", "target_server_id",
                "status", "claimed_at", "completed_at", "result_status", "result_json", "service_instance",
            },
            SecretColumns: new[] { "args_json" }),

        new ViewerSecretTableAcl(
            "config_notification",
            NonSecretColumns: new[]
            {
                "id", "smtp_host", "smtp_port", "smtp_use_ssl", "smtp_from_address", "smtp_recipients",
                "email_cooldown_minutes", "teams_proxy", "slack_proxy", "modified_at",
                "generic_body_template", "generic_proxy", "pagerduty_use_eu_region", "pagerduty_proxy",
                /* V166. Non-secret: which lifecycle a PagerDuty recovery rides — the shipped info-trigger or
                   the opt-in close — is behaviour, exactly as sensitive as pagerduty_use_eu_region beside
                   it. The fail-closed design is why it must be named at all: unclassified stays invisible
                   to the read roles and the live security gate fails until someone decides which side it
                   is on. */
                "pagerduty_auto_resolve",
                /* V187 (#5825): whether each channel sends an alert's resolution. Behaviour, not a credential, the
                   same as pagerduty_auto_resolve above. */
                "slack_send_resolutions", "teams_send_resolutions", "generic_send_resolutions", "email_send_resolutions",
                /* V193 (#5997): when the previous webhook signing key stops being sent. A time, not the key. */
                "previous_signing_key_until",
            },
            /* generic_headers carries the Authorization bearer token itself, and generic_url is a bearer
               secret like the sibling webhook URLs (#1506 / V26). pagerduty_routing_key is the Events API v2
               integration key — a bearer secret like the webhook URLs. */
            SecretColumns: new[]
            {
                "smtp_encrypted_password", "smtp_username", "teams_url", "slack_url",
                "generic_url", "generic_headers", "pagerduty_routing_key",
                /* V252 (#7656): the Slack bot token and app-level token, sealed like slack_url. Whoever holds the bot token posts as
                   the bot, so a read role never sees either. */
                "slack_bot_token", "slack_app_token",
                /* V193 (#5997): the sealed webhook signing key and the previous one kept for the 7-day overlap. Whoever holds
                   a key can forge a signed send, so a read role never sees either. */
                "signing_key", "previous_signing_key",
            }),

        /* V131 (#3598): the sparse notification-routes table mirrors the parent row's destination columns
           under the SAME names, so the same classification applies verbatim — a webhook URL or a PagerDuty
           routing key is a bearer secret wherever it sits. configured_channels is the GENERATED presence
           column that exists precisely so a role denied the URLs can still say which channels a route sets
           (column-level SELECT is per column; the expression runs at write time). smtp_recipients is
           non-secret here as it is on the parent. */
        new ViewerSecretTableAcl(
            "config_notification_routes",
            NonSecretColumns: new[]
            {
                "route_id", "metric_match", "smtp_recipients", "configured_channels", "enabled", "modified_at",
                "scope_server_id", "scope_tag_id", "agent_level", "agent_max_per_hour", "agent_max_per_day", "agent_lease_minutes",
                "agent_expiry_minutes",
                /* V187 (#5825): the route's override of the channels' "send resolutions" flags. Non-secret. */
                "send_resolutions",
                /* V193 (#5997): the fallback route (D8) and when the previous signing key stops being sent. Non-secret. */
                "fallback_route_id", "previous_signing_key_until",
                /* V229 (#6928): the route's severity filter (both, critical or warning). Non-secret. */
                "severities",
                /* V233 (#6979): the route's report notice setting (off, needs_person_or_change or all). Non-secret. */
                "report_notice",
                /* V238 (#7109): whether a Level 3 action waits for a person's approval, and whether the asker may approve. Non-secret. */
                "action_approval", "approval_single_person",
                /* V252 (#7656): the route's Slack bot channel id, blank for none, and the time the route got it (the trigger's stamp, null
                   when the channel is blank). Non-secret. */
                "slack_bot_channel", "slack_bot_channel_set_at",
            },
            SecretColumns: new[] { "teams_url", "slack_url", "generic_url", "pagerduty_routing_key", "signing_key", "previous_signing_key" }),
    };

    /// <summary>
    /// The fail-closed viewer column-ACL block: REVOKE table-wide SELECT, re-GRANT only the non-secret columns of each
    /// <see cref="ViewerRestrictedConfigTables"/> entry. Names are compile-time constants, so interpolation is safe.
    /// </summary>
    public static string BuildViewerColumnAclSql(string configSchema, string viewerRole) =>
        BuildColumnAclSql(configSchema, viewerRole, withheld: null);

    /// <summary>
    /// Columns the <c>mcp</c> role is denied although <c>viewer</c> reads them (#6230): <c>config_command.result_json</c> can hold Viewer-only
    /// results. <c>mcp</c> reads it through <c>read_mcp_command_result</c> (<see cref="BuildReadMcpCommandResultFunctionSql"/>).
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string[]> McpWithheldColumns =
        new Dictionary<string, string[]>(StringComparer.Ordinal) { ["config_command"] = ["result_json"] };

    /// <summary>
    /// The same fail-closed column-ACL block as <see cref="BuildViewerColumnAclSql"/> for the <c>mcp</c> role, minus
    /// <see cref="McpWithheldColumns"/>. REVOKE comes first, so a store that granted the withheld column earlier loses it on the next run.
    /// </summary>
    public static string BuildMcpColumnAclSql(string configSchema, string mcpRole) =>
        BuildColumnAclSql(configSchema, mcpRole, McpWithheldColumns);

    private static string BuildColumnAclSql(string configSchema, string role, IReadOnlyDictionary<string, string[]>? withheld) =>
        string.Join("\n", ViewerRestrictedConfigTables.Select(acl =>
        {
            var columns = withheld is not null && withheld.TryGetValue(acl.Table, out var drop)
                ? acl.NonSecretColumns.Where(c => !drop.Contains(c, StringComparer.Ordinal)).ToList()
                : acl.NonSecretColumns.ToList();
            return $"REVOKE SELECT ON {configSchema}.{acl.Table} FROM {role};\n" +
                   $"GRANT SELECT ({string.Join(", ", columns)}) ON {configSchema}.{acl.Table} TO {role};";
        }));

    /// <summary>
    /// Ensures the <c>admin</c>/<c>viewer</c>/<c>mcp</c> roles, their DPAPI credentials and the grants exist and match, idempotent and
    /// self-healing. MUST run AFTER migration, because the <c>mcp</c> INSERT grants name <c>collect.analysis_findings</c> and
    /// <c>config.analysis_muted</c>. Throws on a hard failure, and the caller degrades but keeps collecting. A credential file is written only
    /// after the batch that sets its password commits.
    /// </summary>
    /// <returns>
    /// The compose <c>statement_timeout</c> in seconds WRITTEN onto the roles. This runs BEFORE <c>StoreConfigProvider.SeedIfEmptyAsync</c>, so
    /// a new store gets the 15 s default while the seed inserts the <c>darling.json</c> value. Seed the #2918 reload gate from this value.
    /// </returns>
    [SupportedOSPlatform("windows")]
    public static Task<int> EnsureProvisionedAsync(
        NpgsqlDataSource dataSource, string dataDirectory, ILogger logger, CancellationToken cancellationToken = default) =>
        ProvisionManagedRolesAsync(dataSource, dataDirectory, logger, DarlingFileSecurity.IsTrustedOwner, cancellationToken);

    /// <summary>
    /// <see cref="EnsureProvisionedAsync"/> with the owner check on an existing credential file passed in, so a test can present a file an
    /// untrusted account owns (a real one needs elevation). The public entry point passes <see cref="DarlingFileSecurity.IsTrustedOwner"/>.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static async Task<int> ProvisionManagedRolesAsync(
        NpgsqlDataSource dataSource, string dataDirectory, ILogger logger, Func<string, bool> isTrustedOwner,
        CancellationToken cancellationToken)
    {
        if (dataSource is null)
        {
            throw new ArgumentNullException(nameof(dataSource));
        }

        if (string.IsNullOrWhiteSpace(dataDirectory))
        {
            throw new ArgumentException("Data directory is required.", nameof(dataDirectory));
        }

        /* admin/viewer credentials are read by the operator's Viewer -> readable by the operator group. */
        var admin = ReadOrGenerateRoleCredential(
            DarlingManagedPostgres.AdminCredentialPathFor(dataDirectory), DarlingManagedPostgres.AdminRoleName,
            allowInteractiveRead: true, logger, isTrustedOwner);
        var viewer = ReadOrGenerateRoleCredential(
            DarlingManagedPostgres.ViewerCredentialPathFor(dataDirectory), DarlingManagedPostgres.ViewerRoleName,
            allowInteractiveRead: true, logger, isTrustedOwner);
        /* The mcp credential is consumed only by the in-service MCP host, never an interactive Viewer, so it
           is hardened NON-interactive (mirrors the superuser posture, not admin/viewer's) — Round 4 #4. */
        var mcp = ReadOrGenerateRoleCredential(
            DarlingManagedPostgres.McpCredentialPathFor(dataDirectory), DarlingManagedPostgres.McpRoleName,
            allowInteractiveRead: false, logger, isTrustedOwner);

        /* The web host's own login: read by the in-service web host only, never an interactive Viewer, so it is hardened
           non-interactive like the mcp one. The same reader/generator as every other role's credential. */
        var web = ReadOrGenerateRoleCredential(
            DarlingManagedPostgres.WebCredentialPathFor(dataDirectory), DarlingManagedPostgres.WebRoleName,
            allowInteractiveRead: false, logger, isTrustedOwner);

        var applied = await ProvisionRolesAsync(
            dataSource, admin.Password, viewer.Password, mcp.Password, web.Password, ProvisioningTarget.Managed, logger, cancellationToken);

        /* Only now: each generated password is one its role has accepted, so a file on disk is always a login the
           store honours. A throw above leaves every generated password unwritten. */
        PersistGeneratedRoleCredentials(new[] { admin, viewer, mcp, web }, logger);
        return applied;
    }

    /// <summary>
    /// Provisions the roles on the Linux compose store (#3914), as <see cref="EnsureProvisionedAsync"/> does on the managed one, for a service
    /// in a container on a non-managed store. The store itself decides: the login must be the cluster's bootstrap superuser (oid 10) on a
    /// cluster with no database but the store's own, <c>postgres</c> and the templates. Anything else, or a same-named role without
    /// <see cref="ComposeStoreRoleMarker"/>, is refused with a reason and nothing is written (<see cref="DarlingStoreLogins"/>).
    ///
    /// <para>Credentials are one owner-only password file per role in <paramref name="credentialDirectory"/> (#1804), written after the batch
    /// commits. An untrusted directory (<see cref="PrepareComposeCredentialDirectory"/>) has none of its files read, so every role gets a new
    /// password.</para>
    ///
    /// <para>The batch matches managed mode, except <see cref="ProvisioningTarget"/> carries the login's own owner and database names, and it
    /// has no database-level <c>REVOKE ALL … FROM PUBLIC</c>, which would take <c>CONNECT</c> from people who read this store directly.</para>
    /// </summary>
    /// <returns>Provisioned with the applied compose statement_timeout and the viewer/mcp passwords, or refused
    /// with the reason. Throws on a hard failure, and the caller degrades to the bring-your-own rules.</returns>
    public static async Task<ComposeStoreProvisioning> EnsureComposeStoreProvisionedAsync(
        NpgsqlDataSource dataSource, string credentialDirectory, ILogger logger, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        if (string.IsNullOrWhiteSpace(credentialDirectory))
        {
            throw new ArgumentException("Credential directory is required.", nameof(credentialDirectory));
        }

        ComposeStoreFacts facts;
        await using (var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.RoleProvisioning, cancellationToken))
        {
            facts = await ReadComposeStoreFactsAsync(connection, cancellationToken);
        }

        if (RefuseComposeStore(facts) is { } refusal)
        {
            return ComposeStoreProvisioning.Refused(refusal);
        }

        /* One warning for the directory, not one per file it holds. */
        var directory = PrepareComposeCredentialDirectory(credentialDirectory, create: true, logger);
        if (directory.Distrust is { } distrust)
        {
            logger.LogWarning(
                "The compose store's credentials directory {Directory} is not trusted ({Reason}), so no credential file in it is read this start: every role gets a new password, re-asserted on the role{Written}.",
                credentialDirectory, distrust,
                directory.MayWrite ? ", and the new files replace the old" : ", and none is written there this start");
        }

        var readFiles = directory.Distrust is null;
        var admin = ReadOrGenerateComposeCredential(credentialDirectory, DarlingManagedPostgres.AdminRoleName, readFiles, logger);
        var viewer = ReadOrGenerateComposeCredential(credentialDirectory, DarlingManagedPostgres.ViewerRoleName, readFiles, logger);
        var mcp = ReadOrGenerateComposeCredential(credentialDirectory, DarlingManagedPostgres.McpRoleName, readFiles, logger);
        var web = ReadOrGenerateComposeCredential(credentialDirectory, DarlingManagedPostgres.WebRoleName, readFiles, logger);

        var applied = await ProvisionRolesAsync(
            dataSource, admin.Password, viewer.Password, mcp.Password, web.Password,
            ProvisioningTarget.ComposeStore(facts.Login, facts.Database), logger, cancellationToken);

        foreach (var credential in new[] { admin, viewer, mcp, web })
        {
            if (credential.Generated && directory.MayWrite)
            {
                PersistComposeCredential(credentialDirectory, credential, logger);
            }
        }

        return ComposeStoreProvisioning.Succeeded(applied, viewer.Password, mcp.Password, web.Password);
    }

    /// <summary>Whether the store holds the external alert source registry yet (#5654), read before <see cref="AlertSourceGroupExtrasSql"/>.</summary>
    internal static readonly string AlertSourceRegistryProbeSql =
        $"SELECT pg_catalog.to_regclass('{PgSchemaGenerator.ConfigSchema}.external_alert_source') IS NOT NULL";

    /// <summary>
    /// The once-key prefixes (the text before the first colon) a non-owner journal writer uses. Every other prefix is refused
    /// (<see cref="BuildJournalEventRulesSql"/>), and the trigger itself sets <c>practice_opened</c> for a practice request's one opened row.
    /// </summary>
    internal static readonly string[] JournalWriterOnceKeyPrefixes = ["claimed", "refused", "agent_refused", "journal_capped", "link"];

    /// <summary>
    /// Every file the service reads from a credentials directory, and the temporary file each is written through (#4004): the three role
    /// passwords and the log-hash key, under both platforms' names. The password key is not here, because an open directory keeps it renamed
    /// (<see cref="PasswordKeyNames"/>), and only its temporary files are listed.
    /// </summary>
    internal static IReadOnlyList<string> CredentialDirectoryFileNames { get; } = BuildCredentialDirectoryFileNames();

}

/// <summary>
/// The managed roles whose provisioning <c>ALTER ROLE</c> carries a password verifier this start (#3910).
/// </summary>
[Flags]
public enum PasswordReassert
{
    /// <summary>No role: every stored verifier already accepts its credential file.</summary>
    None = 0,

    /// <summary>The <c>admin</c> role.</summary>
    Admin = 1,

    /// <summary>The <c>viewer</c> role.</summary>
    Viewer = 2,

    /// <summary>The <c>mcp</c> role.</summary>
    Mcp = 4,

    /// <summary>The <c>web</c> role.</summary>
    Web = 8,

    /// <summary>Every role: the default, and what a store without stored verifiers gets.</summary>
    All = Admin | Viewer | Mcp | Web,
}

/// <summary>
/// One secret-bearing <c>config</c> table's viewer ACL split: the <paramref name="NonSecretColumns"/> <c>viewer</c> may SELECT and the
/// <paramref name="SecretColumns"/> it is denied. The two must partition the table's real columns, which the live security test asserts.
/// See <see cref="DarlingManagedRoles.ViewerRestrictedConfigTables"/>.
/// </summary>
public sealed record ViewerSecretTableAcl(
    string Table, IReadOnlyList<string> NonSecretColumns, IReadOnlyList<string> SecretColumns);

/// <summary>
/// Which store a provisioning batch is written for (#3914): the managed store, or the compose distribution's own. A class with two
/// factories, so no caller can put an arbitrary marker into the batch's string literals or an unquoted name into its identifiers.
/// </summary>
public sealed class ProvisioningTarget
{
    private ProvisioningTarget(string ownerIdentifier, string databaseIdentifier, string roleMarker, bool revokePublicDatabaseAccess)
    {
        OwnerIdentifier = ownerIdentifier;
        DatabaseIdentifier = databaseIdentifier;
        RoleMarker = roleMarker;
        RevokePublicDatabaseAccess = revokePublicDatabaseAccess;
    }

    /// <summary>The managed store: owner and database <c>darling</c>, bare, exactly as the batch always named
    /// them, and <see cref="DarlingManagedRoles.RoleMarker"/>.</summary>
    public static ProvisioningTarget Managed { get; } = new(
        DarlingManagedPostgres.UserName, DarlingManagedPostgres.DatabaseName, DarlingManagedRoles.RoleMarker, revokePublicDatabaseAccess: true);

    /// <summary>The compose store, named by the login and database the service is connected to, quoted, since
    /// the compose file can rename both.</summary>
    public static ProvisioningTarget ComposeStore(string login, string database) => new(
        QuoteIdentifier(login), QuoteIdentifier(database), DarlingManagedRoles.ComposeStoreRoleMarker, revokePublicDatabaseAccess: false);

    /// <summary>The role that creates the store's tables, as SQL: what <c>ALTER DEFAULT PRIVILEGES FOR ROLE</c> names.</summary>
    public string OwnerIdentifier { get; }

    /// <summary>The store's database, as SQL.</summary>
    public string DatabaseIdentifier { get; }

    /// <summary>The comment stamped on the roles this batch creates, and required on the ones it adopts.</summary>
    public string RoleMarker { get; }

    /// <summary>Whether the batch revokes PUBLIC's database-level access (<c>CONNECT</c>/<c>TEMPORARY</c>).</summary>
    public bool RevokePublicDatabaseAccess { get; }

    internal static string QuoteIdentifier(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}

/// <summary>The login and role facts <see cref="DarlingManagedRoles.RefuseComposeStore"/> decides on (#3914).</summary>
/// <param name="Login">The role the service connects as.</param>
/// <param name="Database">The database it is connected to.</param>
/// <param name="BootstrapSuperuser">Whether that role is the cluster's bootstrap superuser (oid 10).</param>
/// <param name="ExistingRoleMarkers">Each of admin/viewer/mcp that already exists, with its role comment.</param>
/// <param name="OtherDatabases">The cluster's databases other than the store's own, <c>postgres</c> and the templates.</param>
internal sealed record ComposeStoreFacts(
    string Login, string Database, bool BootstrapSuperuser, IReadOnlyDictionary<string, string?> ExistingRoleMarkers,
    IReadOnlyList<string> OtherDatabases);

/// <summary>
/// What <see cref="DarlingManagedRoles.EnsureComposeStoreProvisionedAsync"/> did (#3914). A class, not a record, so
/// no generated <c>ToString</c> can print the passwords into a log line.
/// </summary>
public sealed class ComposeStoreProvisioning
{
    private ComposeStoreProvisioning(bool provisioned, int appliedSeconds, string? viewerPassword, string? mcpPassword, string? webPassword, string? refusalReason)
    {
        Provisioned = provisioned;
        AppliedComposeStatementTimeoutSeconds = appliedSeconds;
        ViewerPassword = viewerPassword;
        McpPassword = mcpPassword;
        WebPassword = webPassword;
        RefusalReason = refusalReason;
    }

    /// <summary>The roles exist, carry the passwords below, and hold the managed grants.</summary>
    public bool Provisioned { get; }

    /// <summary>The compose statement_timeout written onto the roles, for the #2918 reload baseline.</summary>
    public int AppliedComposeStatementTimeoutSeconds { get; }

    /// <summary>The <c>viewer</c> role's password; null when refused.</summary>
    public string? ViewerPassword { get; }

    /// <summary>The <c>mcp</c> role's password; null when refused.</summary>
    public string? McpPassword { get; }

    /// <summary>The <c>web</c> role's password; null when refused.</summary>
    public string? WebPassword { get; }

    /// <summary>Why nothing was provisioned; null when provisioned.</summary>
    public string? RefusalReason { get; }

    internal static ComposeStoreProvisioning Succeeded(int appliedSeconds, string viewerPassword, string mcpPassword, string webPassword) =>
        new(true, appliedSeconds, viewerPassword, mcpPassword, webPassword, null);

    internal static ComposeStoreProvisioning Refused(string reason) =>
        new(false, DarlingManagedRoles.ComposeStatementTimeoutUnknown, null, null, null, reason);
}

/// <summary>
/// What the service holds from an earlier start for one of the compose store's roles (#3914,
/// <see cref="DarlingManagedRoles.ReadEarlierComposeCredential"/>): a trusted file's password, or why there is none. A class, not a
/// record, so no generated <c>ToString</c> prints the password.
/// </summary>
internal sealed class EarlierComposeCredential
{
    private EarlierComposeCredential(string? password, string? missingReason)
    {
        Password = password;
        MissingReason = missingReason;
    }

    /// <summary>The role's password; null when there is none to use.</summary>
    internal string? Password { get; }

    /// <summary>Why there is none, for the owner-fallback warning; null when there is.</summary>
    internal string? MissingReason { get; }

    internal static EarlierComposeCredential Trusted(string password) =>
        new(password ?? throw new ArgumentNullException(nameof(password)), null);

    internal static EarlierComposeCredential None(string reason) =>
        new(null, reason ?? throw new ArgumentNullException(nameof(reason)));
}

/// <summary>What the service may do with the compose store's credentials directory this start (#3914).</summary>
/// <param name="Distrust">Why none of its files is read this start; null when they are.</param>
/// <param name="MayWrite">Whether a credential generated this start is written there.</param>
internal sealed record ComposeCredentialDirectoryTrust(string? Distrust, bool MayWrite);

/// <summary>
/// How this process looks at its credentials directories (#4004): the Unix mode calls, and the one lock every caller of
/// <see cref="DarlingManagedRoles.PrepareComposeCredentialDirectory"/> takes (role provisioning, a host's
/// <see cref="DarlingManagedRoles.ReadEarlierComposeCredential"/>, <see cref="DarlingLogHashKeyFile.Load"/>), so the look, the chmod and the
/// discard are one step. Without it a second caller could find the directory owner-only between the first caller's chmod and its discard,
/// and read a planted file before it went.
///
/// <para>One process per volume: two services on one volume are documented as unsupported (<c>strategy: Recreate</c>) rather than locked
/// across processes (#4004), because the only shared lock site is a file in the directory the check distrusts, where whoever can write can
/// link the lock's name to a target the root service would open through, or hold it forever.</para>
///
/// A test stands in its own Unix mode calls (<see cref="BeginForTest"/>).
/// </summary>
internal sealed class ComposeCredentialDirectoryGuard
{
    private static readonly ComposeCredentialDirectoryGuard Process = new(PlatformModes());

    private static readonly AsyncLocal<ComposeCredentialDirectoryGuard?> TestGuard = new();

    private static PlatformUnixDirectoryModes? PlatformModes()
    {
        if (OperatingSystem.IsWindows())
        {
            return null;
        }

        return new PlatformUnixDirectoryModes();
    }

    private ComposeCredentialDirectoryGuard(IUnixDirectoryModes? unixModes) => UnixModes = unixModes;

    /// <summary>The process's, or the calling test's.</summary>
    internal static ComposeCredentialDirectoryGuard Current => TestGuard.Value ?? Process;

    /// <summary>The Unix mode calls; null on Windows, which judges by ACL instead.</summary>
    internal IUnixDirectoryModes? UnixModes { get; }

    /// <summary>Held across the look, the chmod and the discard.</summary>
    internal Lock Gate { get; } = new();

    /* Both keyed by the directory's full path with trailing separators trimmed, so every caller's spelling of it meets. */
    private readonly ConcurrentDictionary<string, string> _discardedKeys = new(StringComparer.Ordinal);

    private readonly ConcurrentDictionary<string, string> _leftBehind = new(StringComparer.Ordinal);

    /// <summary>
    /// Records why the discard left entries in <paramref name="directory"/> this start, or clears that with null
    /// (#4004 review, round 3), so every later caller in this process gets the same refusal.
    /// </summary>
    internal void RecordLeftBehind(string directory, string? reason)
    {
        if (reason is null)
        {
            _leftBehind.TryRemove(Key(directory), out _);
        }
        else
        {
            _leftBehind[Key(directory)] = reason;
        }
    }

    /// <summary>Why the discard left entries in <paramref name="directory"/> in this process; null when it did not.</summary>
    internal string? LeftBehind(string directory) => _leftBehind.TryGetValue(Key(directory), out var reason) ? reason : null;

    /// <summary>
    /// Records that the discard removed the log-hash key from <paramref name="directory"/> because <paramref name="reason"/> (#4004). Any
    /// caller's look can remove it, and only the key's own load knows whether it then generates the replacement.
    /// </summary>
    internal void RecordDiscardedKey(string directory, string reason) => _discardedKeys[Key(directory)] = reason;

    /// <summary>
    /// Why the discard removed the log-hash key from <paramref name="directory"/> in this process, once: null when it
    /// did not, or when this was already taken.
    /// </summary>
    internal string? TakeDiscardedKey(string directory) => _discardedKeys.TryRemove(Key(directory), out var reason) ? reason : null;

    private static string Key(string directory) => Path.TrimEndingDirectorySeparator(Path.GetFullPath(directory));

    /// <summary>
    /// Stands in <paramref name="unixModes"/> for the calling test's flow only, so the Unix verdict and the discard are pinned on the Windows
    /// box the suite runs on. Disposing it ends that, and beginning another with the same stand-in is the service's next start.
    /// </summary>
    internal static IDisposable BeginForTest(IUnixDirectoryModes unixModes)
    {
        ArgumentNullException.ThrowIfNull(unixModes);
        var previous = TestGuard.Value;
        TestGuard.Value = new ComposeCredentialDirectoryGuard(unixModes);
        return new EndTest(previous);
    }

    private sealed class EndTest(ComposeCredentialDirectoryGuard? previous) : IDisposable
    {
        public void Dispose() => TestGuard.Value = previous;
    }
}

/// <summary>
/// The Unix mode calls behind the credentials-directory verdict (#4004): create a directory owner-only, read its mode, set it. A seam, so a
/// test can stand in a directory reported as 0777 (<see cref="ComposeCredentialDirectoryGuard.BeginForTest"/>).
/// </summary>
internal interface IUnixDirectoryModes
{
    void CreateOwnerOnly(string directory);

    UnixFileMode Get(string directory);

    void Set(string directory, UnixFileMode mode);

    /// <summary>The owner's user id and the link count of the file at <paramref name="path"/> (#5366), or null when they
    /// cannot be read here (Windows, a platform whose stat layout is not known, a stand-in that does not model them).</summary>
    UnixFileOwner? OwnerOf(string path) => null;

    /// <summary>The user id this process runs as, for comparing with <see cref="UnixFileOwner.UserId"/>.</summary>
    uint EffectiveUserId => 0;

    /// <summary>The account name for <see cref="EffectiveUserId"/> as the process sees it (#9793), or null when there is none
    /// to give (no passwd entry for that id, a stand-in that does not model it).</summary>
    string? EffectiveUserName => null;

    /// <summary>Whether this process can list <paramref name="directory"/> (#8141). When it cannot, a file in it reads as
    /// absent (<see cref="FileInfo.Exists"/> is false), which is not the same as missing. True where a stand-in does not
    /// model it.</summary>
    bool CanList(string directory) => true;

    /// <summary>Whether the file at <paramref name="path"/>, every link followed, is a regular file (#8006): not a
    /// directory, a device, a FIFO or a socket. Null when that cannot be told here (Windows, a stand-in that does not
    /// model it).</summary>
    bool? IsRegularFile(string path) => null;
}

/// <summary>Who owns a file and how many names it has (#5366).</summary>
internal readonly record struct UnixFileOwner(uint UserId, ulong Links);

/// <summary>The platform's own <see cref="IUnixDirectoryModes"/>, on every platform but Windows.</summary>
[UnsupportedOSPlatform("windows")]
internal sealed class PlatformUnixDirectoryModes : IUnixDirectoryModes
{
    public void CreateOwnerOnly(string directory) => Directory.CreateDirectory(directory, DarlingManagedRoles.OwnerOnlyDirectory);

    public UnixFileMode Get(string directory) => File.GetUnixFileMode(directory);

    public void Set(string directory, UnixFileMode mode) => File.SetUnixFileMode(directory, mode);

    public UnixFileOwner? OwnerOf(string path) => FileIdentity.UnixOwnerOf(path);

    public uint EffectiveUserId => FileIdentity.EffectiveUserId();

    public string? EffectiveUserName => string.IsNullOrWhiteSpace(Environment.UserName) ? null : Environment.UserName;

    public bool CanList(string directory)
    {
        try
        {
            _ = Directory.EnumerateFileSystemEntries(directory).Any();
            return true;
        }
        catch (UnauthorizedAccessException)
        {
            return false;
        }
    }

    public bool? IsRegularFile(string path) => FileIdentity.UnixIsRegularFile(path);
}
