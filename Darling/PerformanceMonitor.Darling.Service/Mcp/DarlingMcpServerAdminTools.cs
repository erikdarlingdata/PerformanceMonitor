/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The server-onboarding MCP tools — <c>add_servers</c> (BULK) and <c>remove_server</c> — the Darling-only WRITE
/// surface that lets an MCP client (an LLM assistant) stand up or tear down FLEET monitoring conversationally:
/// "monitor these twenty servers with this login" writes twenty <c>config.config_monitored_servers</c> rows the
/// running service reconciles into its collection set on the next reload beacon. This is the service-side twin of
/// the Viewer's Add / Add-Multiple dialogs (<c>AddServerDialog</c> / <c>AddMultipleServersDialog</c>), and the
/// direct sibling of the #1600 Custom Views and #1608 alert-tuning MCP write tools.
///
/// <para><b>No divergent second implementation.</b> Every authority is REUSED, never re-invented: the connection
/// probe is <see cref="DarlingServerConnector.ProbeAsync"/> run IN-PROCESS (the MCP host lives inside the service,
/// which holds the network path + credentials — unlike the Viewer, whose dialogs enqueue a <c>test_connect</c>
/// command for the service to run); the case-folded dedupe gate is the shared <see cref="ServerIdHelper.BuildStorageName"/>
/// identity in a <c>HashSet&lt;string&gt;(OrdinalIgnoreCase)</c> exactly as the bulk dialog (#1549) uses; the SQL
/// password is sealed with the service's password key (<see cref="ProtectPasswordForStorage"/>, for the connection
/// settings the row is saved with; the service opens it during collection, so it round-trips) and NEVER stored, logged, or echoed in plaintext; and the
/// INSERT mirrors <c>StoreConfigProvider.SeedMonitoredServersAsync</c>'s exact column set + <c>server_id =
/// ServerIdHelper.GetDeterministicHashCode(StorageName)</c> identity, so a tool-written row JOINs the collected
/// data and the service's reconcile matches it.</para>
///
/// <para><b>add_servers</b> processes its JSON array SEQUENTIALLY (mirroring #1549's Darling bulk probe, which is
/// serial to avoid a probe storm): for each server it validates the fields, skips an exact/case-variant DUPLICATE
/// of an existing or earlier-in-batch server (<c>status:"duplicate"</c>), probes the connection (a failure is
/// <c>status:"connection_failed"</c> and does NOT abort the batch), seals the SQL password or the service-
/// principal client secret, and INSERTs the row (<c>status:"added"</c>). A save that throws is caught PER ENTRY: that
/// entry and every one after it are <c>status:"not_saved"</c> (the rest are not probed), and the entries before it
/// stay <c>added</c> in the results (#4734). An INSERT that changes no rows (its <c>server_id</c> is taken) is
/// answered from the row that holds the id — <c>collides</c> for a different identity, <c>duplicate</c> for the same
/// one — and never as <c>added</c>. A LITERAL password or client secret is <c>invalid</c> while the service's password key
/// cannot seal it, and an <c>env:</c>/<c>file:</c> reference always is (#4734, #5366). Windows/integrated and managed-identity
/// auth store no secret; a service principal stores its client secret exactly like a SQL password; the INTERACTIVE
/// Entra modes (MFA / device-code / default-credential) are rejected (<c>status:"invalid"</c>) — they need a broker
/// or a signed-in user and cannot run headless, whereas ServicePrincipal and ManagedIdentity are non-interactive
/// and supported (#3484). A server whose probed connection lands in a database another registration already
/// covers is refused as <c>status:"collides"</c> (#2280). The whole call returns
/// <c>{requested, added, skipped, collided, failed, results:[...]}</c>, and the four counters SUM to
/// <c>requested</c> — every per-row status is mapped to exactly one of them by <see cref="CounterOfStatus"/>
/// (#3541 A14: <c>collides</c> used to land in no counter, so a batch with a collided server summarised as
/// <c>failed: 0</c> and the server went silently unmonitored under a clean summary). <b>remove_server</b> resolves
/// the name against the <c>config.config_monitored_servers</c> DEFINITIONS — the rows it deletes from, projected
/// onto the read tools' (id, storage name, display name) identity — rather than the <c>servers</c> registry the
/// read tools resolve against (#3653 A15/A16: that registry is written on FIRST successful connect, so a server
/// added with a bad password or an unreachable host could not be removed by the tool that added it), by the
/// matching rule the read tools use, but a DELETE acts on an exact name only: a name several servers answer to
/// is refused with the candidates named, because a DELETE must never remove whichever sibling sorts first, and a
/// name that matches one server only in part is answered <c>partial_match</c> with that server named and nothing
/// removed, because a remove must not act on a guess (#9665). It then DELETEs the definition row and says whether a registry row (history) exists beside it.</para>
///
/// <para><b>Security.</b> These tools connect (like every MCP tool) as the least-privilege <c>mcp</c> role, granted
/// (see <see cref="DarlingManagedRoles"/>) INSERT/UPDATE/DELETE on <c>config.config_monitored_servers</c> — a single
/// non-secret-key table (the sealed password is written but the <c>encrypted_password</c> column is SELECT-
/// carved from <c>mcp</c>, so a token-holder can WRITE a credential but never READ one back) — and nothing else, so
/// it still cannot reach the <c>config_command</c> service-credential pivot or the carved secret columns. The
/// <c>config_monitored_servers</c> write fires the existing <c>trg_bump_monitored_servers → config_bump_version</c>
/// trigger (SECURITY INVOKER), which the #1608 <c>config_service</c> beacon column-grant already covers, so the
/// running service hot-reloads the monitored set within one sweep. <b>The SQL password transits the MCP endpoint in
/// the request JSON</b>; on a LAN deployment serve the endpoint over HTTPS with <c>mcp.network.tls</c> (#5288), or
/// front it with a TLS reverse proxy.</para>
///
/// <para><b>Left out of MCP on purpose (#9637).</b> Two admin functions have no tool, and no one should add one by accident.
/// The store maintenance commands <c>--backfill-rollups</c>, <c>--collapse-legacy-slices</c> and <c>--recompress-plan-dim</c>
/// need a disk check first and can run for a long time, which does not fit a tool call:
/// <c>get_store_maintenance_readiness</c> reads their state, and the commands run from the command line. <c>--drop-xe-sessions</c>
/// on its own has no tool because it drops sessions that other installs may share, so it stays a command-line step that runs
/// before <c>remove_server</c>.</para>
/// </summary>
[McpServerToolType]
public sealed partial class DarlingMcpServerAdminTools
{
    /// <summary>The connect-and-probe seam — <see cref="DefaultProbeAsync"/> in production
    /// (<see cref="DarlingServerConnector.ProbeAsync"/> in-process), a stub in the unit tests so the store-write /
    /// dedupe / encrypt / result-aggregation logic can be exercised WITHOUT a real SQL Server.</summary>
    internal delegate Task<ConnectionProbeResult> ServerProbe(MonitoredServer server, CancellationToken cancellationToken);

    /// <summary>
    /// The reply for a failed connection test. Every reply to an MCP or web client carries one fixed sentence naming
    /// the host and port the caller sent, and nothing the driver said: the driver's text goes to the service log
    /// only, with line breaks and other control characters replaced and the length capped. A driver text that repeats a
    /// typed secret is withheld whole, in the log and in the reply (<see cref="WithheldText"/>, #9693), and any other text
    /// is passed on as the driver wrote it. <paramref name="revealConnectError"/> is true for the <c>--add-server</c> verb, which is typed
    /// at the service host's own command line by the person who administers it; that caller gets the driver's text.
    /// </summary>
    internal static string ConnectFailureReply(
        MonitoredServer server, ConnectionProbeResult probe, ILogger? logger, bool revealConnectError, params string?[] secrets)
    {
        /* #6583: the target that was tried. A SQL Server connection uses the host alone (its port rides in the host as host,port), so a
           stored SQL Server port was never dialled and is not named; only a PostgreSQL target connects on its port. */
        var target = server.IsPostgres && server.Port > 0 ? $"{server.Host},{server.Port}" : server.Host;
        var driverText = string.IsNullOrWhiteSpace(probe.Error) ? "(no driver text)"
            : RepeatsTypedSecret(probe.Error, secrets) ? WithheldText("The driver's text", probe.ErrorKind) : probe.Error;
        /* The logged copy is one line of bounded length: the driver text and the target both come from the server the
           caller named, so each goes through the refusal log's sanitizer. The --add-server reply below keeps the
           full text for the person at the service host's own command line. */
        logger?.LogWarning("Connection test to {Target} failed: {DriverText}",
            Hosting.DarlingHttpRefusalLog.Sanitize(target, 512), Hosting.DarlingHttpRefusalLog.Sanitize(driverText, 512));
        /* #9674: a Strict test that failed on something other than a login says what Strict needs, because the driver's text does not. The
           line is fixed text, with nothing the driver said in it, so every caller gets it, including the ones that never see the driver text. */
        var strict = StrictHintFor(server, probe);
        var strictLine = strict is null ? string.Empty : Environment.NewLine + strict;
        if (revealConnectError && !string.IsNullOrWhiteSpace(probe.Error))
        {
            return $"Could not connect: {driverText}{strictLine}";
        }

        return $"Could not connect to {target}. The service log has the details.{strictLine}";
    }

    /// <summary>
    /// #9674: the Strict line for a failed connection test of <paramref name="server"/>, or null. Given only for a Strict entry
    /// whose failure was a transport failure (<see cref="ConnectionProbeResult.TransportFailure"/>). None for a PostgreSQL target (Strict
    /// is a SQL Server option) and none for a native-library load failure (no connection can work from this install, whatever the mode).
    /// Shared by the add and edit replies, the <c>--test-connection</c> verb and the <c>test_connect</c> command.
    /// </summary>
    internal static string? StrictHintFor(MonitoredServer server, ConnectionProbeResult probe) =>
        server.IsPostgres || probe.SqlClientNativeLoadFailed ? null : StrictEncryptionHint.For(server.EncryptMode, probe.TransportFailure);

    private static Task<ConnectionProbeResult> DefaultProbeAsync(MonitoredServer server, CancellationToken cancellationToken) =>
        DarlingServerConnector.ProbeAsync(server, null, cancellationToken);

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "add_servers"), Description(
        "Adds servers (a JSON ARRAY) to the monitored fleet: each entry is validated, probed live, and written to " +
        "the shared central store immediately if new and reachable, no confirm step; the running service picks it " +
        "up within one sweep, visible to every client. Entries process in order; one failed connection or a " +
        "duplicate does not stop the rest. Returns requested/added/skipped/collided/failed counts that sum to " +
        "requested; only added servers are monitored, so check skipped/collided/failed before calling a batch " +
        "done. A password or client secret is encrypted at rest and never returned. <<GUIDE>> " +
        "Adds one or more database servers to the fleet the Darling service monitors, BULK onboarding: pass a JSON " +
        "ARRAY of server objects and each is validated, connection-tested, and (if new and reachable) saved to the " +
        "central monitoring store, which the running service picks up within one collection sweep (no restart). " +
        "Each object: host (REQUIRED); display_name (optional, defaults to host); database (optional, set it only " +
        "to monitor a single database, e.g. one Azure SQL Database); engine (\"sqlserver\" default, or \"postgres\" " +
        "for PostgreSQL / Amazon Aurora PostgreSQL); auth (\"Windows\" for integrated security, \"SQL\" for a SQL " +
        "login, or the non-interactive Microsoft Entra modes \"ServicePrincipal\" (Entra app/client id + secret) " +
        "and \"ManagedIdentity\" for Entra-authenticated Azure SQL, default \"Windows\"; a PostgreSQL target " +
        "REQUIRES \"SQL\"); username + password (REQUIRED for \"SQL\" auth, and for \"ServicePrincipal\", where " +
        "username is the application/client id and password is the client secret; for \"ManagedIdentity\" both are " +
        "optional, set username to a user-assigned identity's client id, omit it for system-assigned; ignored for " +
        "\"Windows\"); port (optional, PostgreSQL only, omit for 5432); " +
        "encrypt_mode (\"Optional\"|\"Mandatory\"|\"Strict\", default \"Mandatory\"); " +
        "trust_server_certificate (bool, default false, set true to accept a self-signed server cert, and " +
        "typically REQUIRED for Aurora, which presents an RDS CA a stock trust store does not know); " +
        "read_only_intent (bool, default false); multi_subnet_failover (bool, default false); aws_role_arn (optional, " +
        "PostgreSQL on Amazon RDS or Aurora only: the IAM role ARN to assume, such as " +
        "arn:aws:iam::123456789012:role/darling-monitor; accepted only if darling.json's allowedAwsRoles lists it) and " +
        "aws_external_id (optional, write-only, needs aws_role_arn); query_store_replica (optional, SQL Server only: a " +
        "readable secondary as host or host,port, or an availability group listener, to read Query Store from instead of " +
        "the server; same login; empty = off; not used on Azure SQL Database); capture_plans (optional: true keeps this server's plan XML, " +
        "false collects its statistics without plan XML, null or absent follows the service-wide setting) and alert_delivery_mode_override " +
        "(optional: \"Summary\" or \"PerEvent\" for this server's deadlock and blocking alerts, null or absent inherits the global mode; the " +
        "same values edit_server sets). Servers are processed " +
        "IN ORDER, one at a time. A case-variant or exact duplicate of an already-monitored server (or an earlier " +
        "entry in the same array) is skipped as status \"duplicate\". A server that fails to connect is recorded as " +
        "status \"connection_failed\" and does NOT stop the rest of the batch. If saving an entry fails, that entry " +
        "and every entry after it are reported as \"not_saved\" without being tested, and the entries before it stay " +
        "added. The INTERACTIVE Microsoft Entra modes " +
        "(MFA / device-code / default-credential) are rejected (status \"invalid\"): they need a broker or a " +
        "signed-in user and cannot run headless; ServicePrincipal and ManagedIdentity are non-interactive and are " +
        "supported. A server whose probed connection lands in a database that ANOTHER monitored server already " +
        "covers (it names one database but connects to a different one, e.g. a wrong Initial Catalog) is refused as " +
        "status \"collides\": adding it would store one database's history under two identities and alert twice. " +
        "So is a server whose id is already held by a different server (two identities that hash to one id). " +
        "A new database or read_only_intent on a machine (engine, host and port) another registration already holds is added as usual, " +
        "unless a route with an agent setting is scoped to that registration (its id, one of its tags or a tag above one; a route with no scope does not count) " +
        "- a removed registration included. Then the entry is refused as status \"collides\" and names that registration, because the route is tied to it. Register the other database in the Viewer or on the web dashboard. " +
        "The machine is also recognised by the name its server reports for itself (a SQL Server's own name, a PostgreSQL cluster's identifier and port), so one machine reached under another host name is held the same way, and two machines that report the same name (cloned images, containers sharing a hostname, a PostgreSQL replica and its primary) are treated as one machine: register those in the Viewer or on the web dashboard. " +
        "A SQL password or service-principal client secret is sealed with the service's password key before it is " +
        "stored, and is never returned. password is the password itself: a value that starts with env: or file: is " +
        "rejected as \"invalid\", because references are set in the configuration file. " +
        "Returns {requested:N, added:N, skipped:N, collided:N, failed:N, results:[{server, " +
        "status:\"added\"|\"duplicate\"|\"collides\"|\"connection_failed\"|\"not_saved\"|\"invalid\", detail, undo}]}. An added entry's undo is the remove_server call for it; every other entry has undo null. An entry that carries a key this tool does not read (name for display_name, a misspelt key) is still processed with that key dropped, and its result adds ignored_keys:[{key, did_you_mean}], the key names only (did_you_mean is the key it reads that was likely meant, or null); an entry with no such key has no ignored_keys. requested is " +
        "the number of entries you sent and the four counters SUM to it, every entry lands in exactly one: " +
        "\"added\" → added, \"duplicate\" → skipped, \"collides\" → collided, \"connection_failed\", " +
        "\"not_saved\" and \"invalid\" → failed. Only added servers are monitored; read the other three counters before treating " +
        "the batch as done. An added server's detail reports what the probe found, for a PostgreSQL target that " +
        "includes writer-vs-reader, Aurora-vs-not, and how many of the PostgreSQL collectors apply to it. NOTE: the " +
        "password travels to this endpoint in the request. MCP serves HTTPS on its network listener when mcp.network.tls " +
        "is set, so on a LAN set it; a TLS reverse proxy in front of the endpoint also works. " +
        "servers_json is a JSON ARRAY of server objects to add (see above for the per-object fields), e.g. " +
        "[{\"host\":\"sql01\",\"auth\":\"SQL\",\"username\":\"monitor\",\"password\":\"...\",\"encrypt_mode\":\"Mandatory\"," +
        "\"trust_server_certificate\":true},{\"host\":\"aurora.cluster-abc.us-east-1.rds.amazonaws.com\",\"engine\":" +
        "\"postgres\",\"auth\":\"SQL\",\"username\":\"darling_monitor\",\"password\":\"...\",\"trust_server_certificate\":true}].")]
    public static Task<string> AddServers(
        NpgsqlDataSource postgres,
        [Description("A JSON ARRAY of server objects to add (see the tool description for the per-object fields and an example).")] string servers_json,
        DarlingMcpAddServersPolicy policy,
        ILogger? logger = null) =>
        AddServersAsync(new PostgresServerDefinitions(postgres), servers_json, DefaultProbeAsync, CancellationToken.None, logger: logger, policy: policy);

    /// <summary>The same onboarding core for a caller that is not an MCP client (the signed-in web dashboard's add
    /// route): no MCP caller policy, and a failed connection keeps the generic reply with the driver text in the log.</summary>
    internal static Task<string> AddServers(NpgsqlDataSource postgres, string servers_json, ILogger? logger, DarlingUnverifiedWindowsAuthScreen? webScreen = null) =>
        AddServersAsync(new PostgresServerDefinitions(postgres), servers_json, DefaultProbeAsync, CancellationToken.None, logger: logger, webScreen: webScreen);

    /// <summary>The testable core of <c>add_servers</c>: validates + dedupes + probes (through the injected
    /// <paramref name="probe"/> seam) + encrypts + INSERTs, aggregating a per-server result. Structural validation
    /// runs BEFORE any store access, and when NO structurally-valid candidate remains the store is never opened —
    /// so a call whose entries are all invalid (bad field, MFA auth) returns without a connection or a probe.
    /// <paramref name="policy"/> is the MCP caller's rules; null is the operator's own command.</summary>
    internal static Task<string> AddServersAsync(
        NpgsqlDataSource postgres, string servers_json, ServerProbe probe, CancellationToken cancellationToken,
        IPasswordKeyRing? ring = null, ILogger? logger = null, DarlingMcpAddServersPolicy? policy = null) =>
        AddServersAsync(new PostgresServerDefinitions(postgres), servers_json, probe, cancellationToken, ring: ring, logger: logger, policy: policy);

    /// <summary>
    /// The add the <c>--add-server</c> verb runs: the same core with the one difference that a password may be an
    /// <c>env:</c>/<c>file:</c> reference. The verb is typed at the service host's own command line by the person who
    /// can edit the configuration file, which is where references are set; it is not a request, and off Windows it is
    /// the only way to register a server whose password cannot be encrypted. A reference to Darling's own configuration
    /// or secrets is still refused (<see cref="ValidateSecret"/>).
    /// </summary>
    internal static Task<string> AddServersFromHostCommandLineAsync(
        NpgsqlDataSource postgres, string servers_json, IPasswordKeyRing? ring = null, ServerProbe? probe = null) =>
        AddServersAsync(new PostgresServerDefinitions(postgres), servers_json, probe ?? DefaultProbeAsync, CancellationToken.None, allowSecretReferences: true, ring: ring, revealConnectError: true);

    /// <summary>The in-process connection probe, for the command line to wrap (#6476): it runs as the person at the console.</summary>
    internal static Task<ConnectionProbeResult> ProbeAsConsoleUserAsync(MonitoredServer server, CancellationToken cancellationToken) =>
        DefaultProbeAsync(server, cancellationToken);

    /// <summary>The same flow over an injected <see cref="IServerDefinitions"/>, so a test can stand in a
    /// definitions table that faults on a chosen write or swallows one without a live database.</summary>
    internal static async Task<string> AddServersAsync(
        IServerDefinitions definitions, string servers_json, ServerProbe probe, CancellationToken cancellationToken,
        bool allowSecretReferences = false, IPasswordKeyRing? ring = null, AwsRoleAllowlist? awsRoleAllowlist = null,
        ILogger? logger = null, bool revealConnectError = false, DarlingMcpAddServersPolicy? policy = null,
        DarlingUnverifiedWindowsAuthScreen? webScreen = null)
    {
        ring ??= DarlingPasswordKey.Current;
        try
        {
            var (entries, invalidResults, wholeError) = ParseRequest(servers_json, ring.Status, allowSecretReferences, awsRoleAllowlist);
            if (wholeError != null)
            {
                return Outcome("invalid", wholeError);
            }

            var results = new List<ServerResult>(invalidResults);

            /* #9780: the keys of each entry the parse does not read, named in that entry's result. */
            var unread = DarlingMcpAddServerKeys.ByEntry(servers_json);

            /* The MCP caller's policy refuses entries here, before any store access or probe. */
            entries = DarlingMcpAddServersPolicy.Screen(policy, entries, results);

            /* The web route's one rule, with no other part of the MCP policy: the same Windows-sign-in check, naming the web setting. */
            entries = DarlingUnverifiedWindowsAuthScreen.Screen(webScreen, entries, results);

            /* No structurally-valid candidate → never open the store (validate-before-write); the aggregate below
               reports only the per-entry invalids. */
            if (entries.Count == 0)
            {
                return Aggregate(results, unread);
            }

            /* Seed the case-folded dedupe gate from the authoritative store rows FIRST, then partition the batch —
               a duplicate (of an existing server OR an earlier entry in this batch, first occurrence wins) is
               skipped WITHOUT a probe, exactly as the bulk dialog (#1549) does. */
            var existingKeys = await definitions.LoadStorageKeysAsync(cancellationToken);
            var (ready, duplicates) = PartitionDuplicates(entries, existingKeys);
            results.AddRange(duplicates);

            /* #6281: over MCP a machine another registration holds is not registered again while a route with an agent
               setting is scoped to that registration (its id, a tag of it or a tag above): the new id would sit outside
               that route. Entries of this batch have no routes yet, so they never hold each other back. The operator's
               own command and the web route pass no policy and are not held to this. */
            List<RegisteredTarget>? held = null;
            if (policy is not null && ready.Count > 0)
            {
                held = await definitions.LoadTargetsAsync(cancellationToken);
                var kept = new List<ParsedServerEntry>();
                foreach (var entry in ready)
                {
                    if (await TargetHeldRefusalAsync(held, entry, definitions.ScopedAgentRouteAsync, cancellationToken) is { } heldRefusal)
                    {
                        results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Collides, heldRefusal));
                        continue;
                    }

                    kept.Add(entry);
                }

                ready = kept;
            }

            /* #2280: the identities claimed so far — the store's, plus every entry this batch is about to add.
               The gate above compares DECLARED identities; the check inside the loop compares each entry's ACTUAL
               database (what the server just told the probe) against this set, which is what catches two
               registrations resolving to one database while claiming different ones. */
            var claimed = new HashSet<string>(existingKeys, StringComparer.OrdinalIgnoreCase);
            foreach (var entry in ready)
            {
                claimed.Add(entry.StorageKey);
            }

            /* #4734: set when a save throws. Every entry after that is answered WITHOUT a probe: the table is not
               taking writes, and a probe waits out a connect timeout for a server that could not be saved anyway.
               The entries already saved stay in the results as added — they are in the table and being collected. */
            var saveFailed = false;

            foreach (var entry in ready)
            {
                if (saveFailed)
                {
                    results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.NotSaved,
                        "Not saved and not tested: an earlier entry in this batch could not be saved, so the rest of " +
                        "the batch was not attempted. Send this entry again."));
                    continue;
                }

                /* Validate the connection IN-PROCESS (the service holds the network path + credentials). A failure
                   is recorded and the batch CONTINUES — one unreachable server never aborts the rest. */
                var probeResult = await probe(entry.ProbeConfig, cancellationToken);
                if (!probeResult.Success)
                {
                    results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.ConnectionFailed,
                        ConnectFailureReply(entry.ProbeConfig, probeResult, logger, revealConnectError,
                            entry.PlaintextPassword, entry.ProbeConfig.AwsExternalId)));
                    continue;
                }

                /* #6285: the same rule again, now the server has said what it calls itself: a short name and its full domain
                   name, or a name and its address, reach one machine that the host text above could not tell apart. A server
                   that reported no identity (or a registration with none collected) is held to the text match already made. */
                var probedIdentity = MachineIdentityOf(probeResult.MachineIdentity, probeResult.EngineEdition);
                var identityUnread = PostgresIdentityUnread(probeResult, probedIdentity);
                if (policy is not null && held is not null && (probedIdentity is not null || identityUnread)
                    && await TargetHeldRefusalAsync(held, entry, definitions.ScopedAgentRouteAsync, cancellationToken, probedIdentity: probedIdentity, postgresIdentityUnread: identityUnread) is { } identityRefusal)
                {
                    results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Collides, identityRefusal));
                    continue;
                }

                /* #2280: the probe just asked the server which database it actually reached. If that is a
                   DIFFERENT database from the one this entry names, and some other registration already claims
                   that one, then adding this would give one real database two identities and two full copies of
                   every collected row — the #2220 field report, prevented at the point of creation instead of
                   reported at every connect by #2277's tripwire.

                   Compared against the ACTUAL database and only when it differs from the declared one: an entry
                   that names what it reached is the normal case and is already covered by the declared gate
                   above, so re-checking it would just re-detect that gate's own decision. */
                var collision = ActualIdentityCollision(entry, probeResult.ConnectedDatabase, claimed);
                if (collision is not null)
                {
                    results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Collides, collision));
                    continue;
                }

                /* Seal the SQL password for storage with the service's password key, for the connection settings this
                   row is inserted with (the service opens it for that connection during collection, so it round-trips);
                   Windows-auth servers store no secret. The plaintext never leaves this method: it is not logged, not
                   echoed in a result. */
                try
                {
                    var encryptedPassword = ProtectPasswordForStorage(entry.PlaintextPassword, BindingOf(entry.ProbeConfig), ring);

                    /* #5240: the key the check above compared (the database the probe reached), handed to the write so
                       it is compared again under the identity lock: a definition at that key may have been committed
                       during the probe, after the claimed set was read. Null when the probe named nothing new. */
                    var actualStorageKey = ActualStorageKeyOf(entry, probeResult.ConnectedDatabase);
                    string? heldInWrite = null;
                    HeldCheck? heldCheck = policy is null ? null : async (connection, transaction, token) =>
                        heldInWrite = await TargetHeldRefusalInTransactionAsync(connection, transaction, entry, null, token, probedIdentity: probedIdentity, postgresIdentityUnread: identityUnread);
                    var rowsWritten = await definitions.InsertAsync(entry, encryptedPassword, actualStorageKey, heldCheck, cancellationToken);
                    if (rowsWritten > 0)
                    {
                        results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Added,
                            DescribeProbe(probeResult, QueryStoreReplicaReply(entry.ProbeConfig, probeResult, logger, revealConnectError,
                                entry.PlaintextPassword, entry.ProbeConfig.AwsExternalId)), entry.StorageKey));
                    }
                    else if (rowsWritten == InsertKeyClaimed)
                    {
                        /* #5240: under the identity lock the store showed another definition already holding this
                           entry's address: an edit or another add claimed it during the probe above, after the
                           duplicate gate read the table. Nothing was written; the entry is the duplicate it would
                           have been had the other write landed a moment sooner. */
                        results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Duplicate,
                            "Already monitored: another change to the server list claimed this address while this call ran; skipped."));
                    }
                    else if (rowsWritten == InsertTargetHeld)
                    {
                        results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Collides, heldInWrite!));
                    }
                    else if (rowsWritten == InsertActualKeyClaimed)
                    {
                        /* #5240: the same refusal the check above gives, reached under the lock: the database the probe
                           reached was claimed by another definition while the probe ran. Nothing was written. */
                        results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Collides,
                            ActualIdentityCollisionText(entry, probeResult.ConnectedDatabase!)));
                    }
                    else
                    {
                        /* #4734: ON CONFLICT (server_id) DO NOTHING wrote nothing, so this entry is NOT in the table.
                           Ask who holds its id rather than report "added" for a server nothing will collect. */
                        var holder = await definitions.ReadStorageKeyAsync(ServerIdOf(entry), cancellationToken);
                        results.Add(ClassifyUnwrittenInsert(entry, holder));
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    /* #4734: catch PER ENTRY. The outer catch below used to be the only one, so a fault on entry N
                       dropped the list that recorded entries 1 to N-1 as added and answered one error for a call
                       that had saved them — and the retry then reported them as duplicates. */
                    saveFailed = true;
                    results.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.NotSaved, $"Not saved: {ex.Message}"));
                }
            }

            return Aggregate(results, unread);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("add_servers", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "remove_server"), Description(
        "Deletes a monitored server's definition from the shared central store (config_monitored_servers) " +
        "immediately, no confirm step; the service drops it from collection within one sweep. Already-collected " +
        "historical data is NOT deleted. Matches by exact name first (display or storage name/address, " +
        "case-insensitive). A partial match deletes nothing: the one definition that contains the text is " +
        "named, and the call is repeated with its exact name. Matches against DEFINITIONS, not the " +
        "connected registry, so an unconnected server can still be removed. <<GUIDE>> " +
        "Removes a monitored server from the fleet by name (its display name or storage name / address, as " +
        "list_servers reports them). The name is resolved against the monitored-server DEFINITIONS in the central " +
        "store (config_monitored_servers, the table add_servers writes and this tool deletes from), NOT against the " +
        "registry of servers that have connected, so a server that was added but has never connected can be removed " +
        "by the tool that added it. Matching is exact first (case-insensitive, against the storage name and the " +
        "display name). A PARTIAL match never deletes: when exactly one defined server contains the text the " +
        "response is {status:\"partial_match\", matched_by:\"partial\", candidates:[{server, display_name, " +
        "ever_connected}], message}, nothing is deleted, and the call is repeated with that server's exact display " +
        "name or storage name. When the name is ambiguous: an exact name shared by two definitions, or a fragment such as \"-01\" that " +
        "several servers contain, NOTHING is deleted and the response is {status:\"ambiguous\", candidates:[{server, " +
        "display_name, ever_connected}], message}; re-issue with one candidate's full name. Deletes the server's " +
        "definition from the central monitoring store; the running service drops it from its collection set within " +
        "one sweep and drops this install's own Extended Events sessions on the server, leaving the shared ones and " +
        "any session another registration of this install keeps. Already-collected historical data is NOT deleted. Returns {status:\"removed\", server, " +
        "display_name, matched_by:\"exact\", matched_in:\"config_monitored_servers\", ever_connected, previous (the removed definition in the keys add_servers takes; the stored password cannot be read back, so a SQL or service-principal row carries the placeholder <password> in its place, and the AWS external ID is left out), undo (the add_servers call that re-adds it, with that same password placeholder), undo_note (what a re-add does not bring back)} on " +
        "success: ever_connected says whether the connected-servers registry (populated on a server's first " +
        "successful connection) also had a row for it, i.e. whether any history exists under its id; " +
        "{status:\"ambiguous\", ...} or {status:\"partial_match\", ...} as above; or {status:\"not_found\", ...} when no definition matches the name. A " +
        "not_found whose matched_in is \"servers\" means the name IS a connected server but has no definition in the " +
        "store to delete (it is defined in darling.json, or its definition was already removed); the message otherwise " +
        "lists the servers that are defined. " +
        "server_name is matched as list_servers / get_alert_history report it.")]
    public static async Task<string> RemoveServer(
        NpgsqlDataSource postgres,
        [Description("The name of the monitored server to remove: its display name or storage name / address. A partial name deletes nothing: the one server it matches is named and the call is repeated with the exact name.")] string server_name)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(server_name))
            {
                return Outcome("invalid", "server_name is required.");
            }

            /* The rows this DELETE targets — the definitions in config_monitored_servers — projected onto the same
               (server_id, storage name, display name) identity the read tools resolve against, so the matching rule
               below is the one #3541 A14 wrote and the caller's vocabulary (list_servers' names) is unchanged.

               Why the definitions and not the servers registry (#3653 A15/A16): the registry is written by the
               worker on a server's FIRST successful connection. A server that add_servers defined a minute ago with
               a wrong password, or one whose host is unreachable from the service, has a definition and no registry
               row — and the pre-#3653 tool, resolving against the registry, answered not_found for the very server
               its sibling had just added; the only way to undo a bad add_servers was psql. Resolving against the
               table the DELETE runs on closes that gap by construction: whatever the tool can name, it can remove.
               The registry is still consulted, but only to DISCLOSE (ever_connected on every candidate) and to give
               the darling.json-defined server — a registry row with no store definition — an answer that names
               the real reason nothing was deleted.

               The read resolver (DarlingServerResolver) matches with this same rule. It was first-wins on a
               partial match once, and on a DELETE the payload IS the damage: "-01" against "-01"/"-02" removed
               whichever sorted first, and said so only after the fact (#3541 A14). A unique partial was honored after
               that, and a remove must not act on a guess either (#9665): a partial match, unique or not, is refused,
               and the unique one is named so the caller repeats the call with the exact name. */
            var definitions = await LoadDefinitionsForRemovalAsync(postgres);
            var target = ResolveForRemoval(definitions.Select(d => d.Server).ToList(), server_name, nameClash: NameClash.Refuse);
            var everConnected = definitions.ToDictionary(d => d.Server.ServerId, d => d.EverConnected);

            if (target.Candidates.Count == 0)
            {
                /* No definition matches. Two honest answers, and the registry tells them apart: a name the
                   connected-servers registry DOES resolve (by the same rule, so a partial that is unique there is
                   honored as a match) is a server defined outside the store — darling.json — or one whose
                   definition was already deleted; naming that is the difference between "typo" and "wrong tool".
                   Otherwise the miss lists what IS defined, through the resolver's own listing (its miss message
                   over the definition rows; with zero candidates it cannot resolve to anything, so reusing it cannot
                   pick a server this method declined to). */
                var registry = await DarlingServerResolver.LoadEnabledAsync(postgres);
                var connectedOnly = ResolveForRemoval(registry, server_name, nameClash: NameClash.Refuse);
                if (connectedOnly.Candidates.Count > 0)
                {
                    return JsonSerializer.Serialize(new
                    {
                        status = "not_found",
                        matched_in = "servers",
                        matched_by = connectedOnly.MatchedBy,
                        candidates = connectedOnly.Candidates.Select(c => new { server = c.ServerName, display_name = c.DisplayName }),
                        message = $"'{server_name}' matches {CountText.Plural(connectedOnly.Candidates.Count, "server")} in the connected-servers registry but none of the " +
                                  "monitored-server definitions in the central store, so there is nothing for this tool to delete: the server is " +
                                  "defined in darling.json (remove it there and restart the service), or its store definition was already removed. " +
                                  "Nothing was changed.",
                    }, McpHelpers.JsonOptions);
                }

                if (definitions.Count == 0)
                {
                    return Outcome("not_found", $"Could not resolve server '{server_name}': no monitored-server definitions exist in the central store (servers defined in darling.json are not removable through this tool).");
                }

                /* The read resolver's miss is the `invalid` envelope since #3739; this verb's outcome is
                   `not_found` (a delete of something that is not there is a different word from a bad
                   parameter), so the SENTENCE is lifted out of the resolver's envelope and re-wrapped in this
                   one rather than nesting JSON inside JSON. */
                var (_, missMessage) = DarlingServerResolver.ResolveOrError(definitions.Select(d => d.Server).ToList(), server_name);
                return Outcome("not_found", missMessage is null ? $"Could not resolve server '{server_name}'." : McpHelpers.ErrorMessageOf(missMessage));
            }

            if (target.Candidates.Count > 1)
            {
                return JsonSerializer.Serialize(new
                {
                    status = "ambiguous",
                    message = $"'{server_name}' matches {target.Candidates.Count} defined servers " +
                              $"({(target.MatchedBy == "exact" ? "the same name on more than one definition" : "as a partial name")}); " +
                              "nothing was removed. Re-issue remove_server with ONE candidate's full name.",
                    matched_by = target.MatchedBy,
                    matched_in = "config_monitored_servers",
                    candidates = target.Candidates.Select(c => new { server = c.ServerName, display_name = c.DisplayName, ever_connected = everConnected[c.ServerId] }),
                }, McpHelpers.JsonOptions);
            }

            if (target.MatchedBy != "exact")
            {
                var guess = target.Candidates[0];
                return JsonSerializer.Serialize(new
                {
                    status = "partial_match",
                    message = $"'{server_name}' matches one defined server only in part ({guess.DisplayName ?? guess.ServerName}); nothing was removed. " +
                              "Re-issue remove_server with that server's exact display name or storage name.",
                    matched_by = target.MatchedBy,
                    matched_in = "config_monitored_servers",
                    candidates = new[] { new { server = guess.ServerName, display_name = guess.DisplayName, ever_connected = everConnected[guess.ServerId] } },
                }, McpHelpers.JsonOptions);
            }

            var resolved = target.Candidates[0];
            var resolvedDefinition = definitions.First(d => d.Server.ServerId == resolved.ServerId);

            /* #6403: the definition as it stood, read before the delete, for the answer's previous and undo. */
            var removedRow = await new PostgresServerEditStore(postgres).ReadRowAsync(resolved.ServerId, CancellationToken.None);

            /* The server's tag assignments go in the same transaction as its definition: server_id is a fixed hash
               of the connection, so a re-added server would otherwise get its old tags back and rejoin
               tag-scoped alert rules. */
            int affected;
            string? tagGuardRefusal = null;
            await using (var connection = await postgres.OpenConnectionAsync())
            await using (var transaction = await connection.BeginTransactionAsync())
            {
                /* #6281: the marker the store's tag guard reads, set first so it covers the tag-row clearing below in this transaction. */
                await DarlingStoreConnection.MarkMcpSurfaceAsync(connection, transaction, McpCommandDeadlines.ReadSeconds);

                /* Two-arg on the store connection with the transaction ASSIGNED, and the SQL hoisted to a local:
                   the shape McpReadCommandTimeoutTests recognises as a store command (see the same note in
                   DarlingMcpAlertTools); the three-arg form is the monitored-target shape. */
                const string deleteSql = "DELETE FROM config_monitored_servers WHERE server_id = $1";
                await using (var command = new NpgsqlCommand(deleteSql, connection) { Transaction = transaction })
                {
                    command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                    command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = resolved.ServerId });
                    affected = await command.ExecuteNonQueryAsync();
                }

                await using (var clear = new NpgsqlCommand(ServerTagStore.ClearForServerSql, connection) { Transaction = transaction })
                {
                    clear.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                    clear.Parameters.Add(new NpgsqlParameter<int> { TypedValue = resolved.ServerId });
                    try
                    {
                        await clear.ExecuteNonQueryAsync();
                    }
                    catch (PostgresException ex) when (ex.SqlState == "DL403")
                    {
                        /* #6281: the store's guard on the tag writes refused the clearing of this server's tag rows, because one of its
                           tags is the tag of a route with an agent setting, or is under or over it. The delete above shares this
                           transaction and is rolled back with it (nothing is committed on this path), so the server is still defined. */
                        tagGuardRefusal = ex.MessageText;
                    }
                }

                if (tagGuardRefusal is null)
                {
                    /* #5977: the server's query-tag assignments, rules and map rows go in the same transaction, for the
                       same reason (server_id is a hash, so orphaned rows would come back when the server is re-added). Only this
                       server's rows: an all-server assignment or rule (server_id NULL) and the tags themselves stay. */
                    foreach (var queryTagSql in QueryTagSchema.ClearForServerSqls)
                    {
                        await using var queryTagClear = new NpgsqlCommand(queryTagSql, connection) { Transaction = transaction };
                        queryTagClear.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                        queryTagClear.Parameters.Add(new NpgsqlParameter<int> { TypedValue = resolved.ServerId });
                        await queryTagClear.ExecuteNonQueryAsync();
                    }

                    /* #6454: the server's collector overrides and run times go too, same transaction and same reason: set-and-clear
                       left an all-null override row behind, and a set one would come back when the server is re-added. Only this
                       server's rows; the fleet-wide rows (server_id NULL) stay. */
                    foreach (var scheduleSql in CollectorScheduleSql.ClearForServerSqls)
                    {
                        await using var scheduleClear = new NpgsqlCommand(scheduleSql, connection) { Transaction = transaction };
                        scheduleClear.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                        scheduleClear.Parameters.Add(new NpgsqlParameter<int> { TypedValue = resolved.ServerId });
                        await scheduleClear.ExecuteNonQueryAsync();
                    }

                    await transaction.CommitAsync();
                }
            }

            if (tagGuardRefusal is not null)
            {
                return Outcome("refused", tagGuardRefusal + " The server was not removed: its tag assignments are changed in the Viewer or on the web dashboard first.");
            }

            return affected > 0
                ? RemovedAnswer(resolvedDefinition, target.MatchedBy, removedRow)
                : Outcome("not_found",
                    $"'{resolved.DisplayName}' was defined when this call resolved it but its definition was gone by the time the delete ran (a concurrent remove); nothing was changed.");
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("remove_server", ex);
        }
    }

    /* ─────────────────────────────── pure parse + validate (no I/O) ─────────────────────────────── */

    /// <summary>One structurally-valid server ready for dedupe → probe → insert. <see cref="StorageKey"/> is the
    /// shared case-folded identity (<see cref="ServerIdHelper.BuildStorageName"/>); <see cref="ProbeConfig"/> is the
    /// <see cref="MonitoredServer"/> the in-process probe connects with (carrying the plaintext password for the
    /// connect); <see cref="PlaintextPassword"/> is retained ONLY until the post-probe seal, never stored
    /// or echoed. <see cref="Order"/> is the entry's index in the input array, so the aggregated results echo input
    /// order.</summary>
    internal sealed record ParsedServerEntry(
        int Order, string DisplayName, string StorageKey, MonitoredServer ProbeConfig, string? PlaintextPassword);

    /// <summary>One per-server outcome (a <see cref="AddStatus"/> value) with a human-readable <see cref="Detail"/>;
    /// <see cref="Order"/> restores input order in the aggregate.</summary>
    internal sealed record ServerResult(int Order, string Server, string Status, string Detail, string? UndoServer = null);

    /// <summary>
    /// The per-row <c>status</c> vocabulary of <c>add_servers</c> — the five outcomes an entry can have, as
    /// constants so a new one cannot be introduced as a bare literal at a result site without also being placed in
    /// <see cref="CounterOfStatus"/> (the test census walks these fields and demands each has a counter).
    /// </summary>
    internal static class AddStatus
    {
        /// <summary>Probed, reachable, INSERTed — the server is now monitored.</summary>
        public const string Added = "added";

        /// <summary>A case-variant or exact duplicate of an existing server or an earlier entry in the batch; skipped
        /// without a probe (#1549).</summary>
        public const string Duplicate = "duplicate";

        /// <summary>Probed, but its connection reached a database another registration already covers (#2280), or its
        /// <c>server_id</c> is already held by a different registration (#4734); NOT added.</summary>
        public const string Collides = "collides";

        /// <summary>The save did not happen (#4734): the write threw, wrote nothing with no row to explain it, or an
        /// earlier entry's save threw and this one was never attempted. NOT added.</summary>
        public const string NotSaved = "not_saved";

        /// <summary>The in-process probe could not connect; NOT added, the batch continued.</summary>
        public const string ConnectionFailed = "connection_failed";

        /// <summary>Structurally invalid (a bad field, an unsupported auth mode); NOT added, never probed.</summary>
        public const string Invalid = "invalid";
    }

    /// <summary>
    /// Which summary counter each per-row status is counted under — the whole of the "writes report what happened"
    /// contract for this tool (#3541 A14). Every status maps to exactly one counter and every result is counted
    /// once, so <c>added + skipped + collided + failed == requested</c> by construction rather than by luck.
    ///
    /// <para>The defect this replaces: the counters were three ad-hoc <c>Count(...)</c> filters naming four of the
    /// five statuses, and the fifth — <see cref="AddStatus.Collides"/>, added by #2280 after the counters were
    /// written — fell into none of them. A batch of three with one collision summarised as
    /// <c>{added: 2, skipped: 0, failed: 0}</c>: an agent reading the summary saw a clean run, and the collided
    /// server was silently not monitored. A map the aggregator REFUSES to serialize without makes the next new
    /// status a hard error at the first call instead of a silent hole.</para>
    ///
    /// <para><c>collided</c> is its own counter rather than a kind of <c>failed</c> because the remedy differs:
    /// a failed entry is retried after fixing the connection or the fields; a collided one must NOT be retried as
    /// sent — it needs a different Initial Catalog or no registration at all, and folding it into <c>failed</c>
    /// would invite exactly the retry the refusal exists to prevent.</para>
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> CounterOfStatus = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [AddStatus.Added] = "added",
        [AddStatus.Duplicate] = "skipped",
        [AddStatus.Collides] = "collided",
        [AddStatus.ConnectionFailed] = "failed",
        [AddStatus.NotSaved] = "failed",
        [AddStatus.Invalid] = "failed",
    };

    /// <summary>
    /// One <c>config_monitored_servers</c> row as <c>remove_server</c> resolves it (#3653 A15/A16): projected onto
    /// the read tools' <see cref="RegisteredServer"/> identity — the storage name rebuilt
    /// from the definition's identity columns through the SAME <see cref="ServerIdHelper.BuildStorageName"/> the
    /// worker uses when it registers the server on first connect, so a definition and its registry row carry one
    /// name and one id — plus whether that registry row exists at all.
    /// </summary>
    internal sealed record ServerDefinition(RegisteredServer Server, bool EverConnected, string Kind);

    /// <summary>
    /// One definition row projected onto <see cref="ServerDefinition"/> (#4734): the storage name is rebuilt from the
    /// identity columns, and <c>Kind</c> (<see cref="ServerIdHelper.DescribeKind"/>) is read from the database name and
    /// read-only intent those same columns hold, never parsed back out of the storage name. Pure, so the projection
    /// unit-tests without a store.
    /// </summary>
    internal static ServerDefinition ToDefinition(
        int serverId, string? displayName, string host, string? database, bool readOnlyIntent, string? engine, int port, bool everConnected)
    {
        var storageName = ServerIdHelper.BuildStorageName(host, database, readOnlyIntent, engine, port);
        return new ServerDefinition(
            new RegisteredServer(serverId, storageName, displayName),
            everConnected,
            ServerIdHelper.DescribeKind(database, readOnlyIntent));
    }

    /// <summary>
    /// The answer of a <c>remove_server</c> that deleted its definition. <c>server</c> is the resolved registration's
    /// storage name and <c>kind</c> says which of a machine's registrations it was (plain, read-only, per-database), so
    /// a wrong pick shows at once (#4734). Pure, so the shape unit-tests without a store.
    /// </summary>
    internal static string RemovedAnswer(ServerDefinition resolved, string matchedBy, ServerEditRow? row = null) =>
        JsonSerializer.Serialize(new
        {
            status = "removed",
            server = resolved.Server.ServerName,
            display_name = resolved.Server.DisplayName,
            kind = resolved.Kind,
            matched_by = matchedBy,
            matched_in = "config_monitored_servers",
            ever_connected = resolved.EverConnected,
            note = resolved.EverConnected
                ? "The definition is deleted; the running service drops the server from collection within one sweep. Its connected-servers registry row and already-collected history are kept. "
                    + "The service also drops this install's own Extended Events sessions on the server, with one attempt within 15 seconds, except a session another registration of this install keeps. "
                    + "The shared sessions (" + DarlingXeSessionCleanup.SessionNamesPhrase() + ", whichever exist) stay on the server, and so does a session that drop could not reach. "
                    + "For a server nothing else monitors, an operator runs " + OperatorVerbForm.EntryPointHere() + " --drop-xe-sessions --print-sql, which prints the DROP statements, and runs them on that server. "
                    + "The named form (--drop-xe-sessions <server>) works only for a server this service still monitors, so it had to run before this removal."
                : "The definition is deleted. This server had never connected (no connected-servers registry row), so no history exists under its id and nothing else references it.",
            previous = row is null ? null : RemovedPreviousOf(row),
            undo = row is null ? null : DarlingMcpUndoShape.Call("add_servers", new JsonObject
            {
                ["servers_json"] = new JsonArray(RemovedPreviousOf(row)).ToJsonString(),
            }),
            undo_note = row is null ? null : RemoveUndoNote,
        }, McpHelpers.JsonOptions);

    /// <summary>The password placeholder the undo's add_servers entry carries: the stored password cannot be read back.</summary>
    internal const string PasswordPlaceholder = "<password>";

    internal const string RemoveUndoNote =
        "The undo re-adds the definition, but its password is a placeholder (the stored one cannot be read back) and the add probes the connection first, so replace the placeholder before running it. " +
        "A re-add does not bring back this server's tag assignments, query-tag assignments and rules, collector schedule overrides and run times, " +
        "monthly cost, excluded databases, or an AWS external ID; the server comes back enabled. " +
        "Collected history and the connected-servers registry row were never deleted and reattach by the server id.";

    /// <summary>The removed definition without its password and AWS external ID, in the keys add_servers takes, so it is also the undo's one entry.</summary>
    private static JsonObject RemovedPreviousOf(ServerEditRow row)
    {
        var entry = new JsonObject
        {
            ["host"] = row.Host,
            ["display_name"] = row.Name,
            ["engine"] = row.Engine,
            ["auth"] = AuthWord(row.Auth),
        };
        if (row.Database is not null)
        {
            entry["database"] = row.Database;
        }

        if (row.Username is not null)
        {
            entry["username"] = row.Username;
        }

        if (IsSecretAuth(row.Auth))
        {
            entry["password"] = PasswordPlaceholder;
        }

        if (PerformanceMonitor.Collectors.MonitoredEngineKind.ParseConfiguredEngine(row.Engine) == PerformanceMonitor.Collectors.CollectorTargetEngine.PostgreSql)
        {
            entry["port"] = row.Port;
        }

        entry["encrypt_mode"] = row.EncryptMode;
        entry["trust_server_certificate"] = row.TrustServerCertificate;
        entry["read_only_intent"] = row.ReadOnlyIntent;
        entry["multi_subnet_failover"] = row.MultiSubnetFailover;
        if (!string.IsNullOrEmpty(row.QueryStoreReplica))
        {
            entry["query_store_replica"] = row.QueryStoreReplica;
        }

        if (row.AwsRoleArn is not null)
        {
            entry["aws_role_arn"] = row.AwsRoleArn;
        }

        /* #12299: the Azure resource id comes back with the re-add. It is an identifier, not a secret. */
        if (row.AzureResourceId is not null)
        {
            entry["azure_resource_id"] = row.AzureResourceId;
        }

        /* #9635: the two per-server settings come back with the re-add. NULL (follow the service) is what an entry without them stores. */
        if (row.CapturePlans is not null)
        {
            entry["capture_plans"] = row.CapturePlans;
        }

        if (row.AlertDeliveryModeOverride is not null)
        {
            entry["alert_delivery_mode_override"] = row.AlertDeliveryModeOverride;
        }

        return entry;
    }

    /// <summary>
    /// The definitions read behind <c>remove_server</c>: every row of the table the DELETE targets, with its
    /// identity columns (the same five <see cref="ExistingServersSql"/> reads for the dedupe gate, #2218's engine
    /// and port included) and the display name, plus an EXISTS against the connected-servers registry so the tool
    /// can say whether the server it is about to remove ever connected. No <c>is_enabled</c> filter: a disabled
    /// definition is still a definition, and removing one is what an operator who disabled it first would expect.
    /// Exposed const so Darling.Tests can pin the dialect ungated ($-free, no bare now(), no N'' literals).
    /// </summary>
    public const string DefinitionsForRemovalSql = @"
SELECT d.server_id, d.name, d.host, d.database, d.read_only_intent, d.engine, d.port,
       EXISTS (SELECT 1 FROM servers s WHERE s.server_id = d.server_id) AS ever_connected
FROM config_monitored_servers d
ORDER BY d.host, d.database";

    internal static async Task<List<ServerDefinition>> LoadDefinitionsForRemovalAsync(NpgsqlDataSource postgres)
    {
        var definitions = new List<ServerDefinition>();
        await using var command = postgres.CreateCommand(DefinitionsForRemovalSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var serverId = reader.GetInt32(0);
            var displayName = reader.IsDBNull(1) ? null : reader.GetString(1);
            var host = reader.GetString(2);
            var database = reader.IsDBNull(3) ? null : reader.GetString(3);
            var readOnlyIntent = !reader.IsDBNull(4) && reader.GetBoolean(4);
            var engine = reader.IsDBNull(5) ? null : reader.GetString(5);
            var port = reader.IsDBNull(6) ? 0 : reader.GetInt32(6);
            definitions.Add(ToDefinition(serverId, displayName, host, database, readOnlyIntent, engine, port, reader.GetBoolean(7)));
        }

        return definitions;
    }

    /// <summary>
    /// The matching rule for a name over the registry rows, which moved to Storage so the Viewer applies the same one
    /// (#6390): see <see cref="ServerNameMatcher.Match"/>. Kept here as the call every state-changing tool and the read
    /// resolver's callers name; the default <see cref="NameClash.Refuse"/> is the write mode.
    /// </summary>
    internal static ServerNameMatch ResolveForRemoval(
        IReadOnlyList<RegisteredServer> servers, string serverName, bool storageNameIgnoresCase = false,
        NameClash nameClash = NameClash.Refuse) =>
        ServerNameMatcher.Match(servers, serverName, storageNameIgnoresCase, nameClash);

    /// <summary>
    /// PURE structural validation of the <c>servers_json</c> request — no store, no probe, no crypto — so the
    /// validate-before-write behavior is unit-testable without a live SQL Server. Returns the structurally-valid
    /// <c>Entries</c> (with their dedupe keys + probe configs built), the per-entry <c>Invalid</c> results (a bad
    /// field or an unsupported auth mode — recorded, the batch continues past them), and a non-null
    /// <c>WholeError</c> when the whole payload is unusable (not JSON, not an array, or empty), for which the caller
    /// returns a single <c>{status:"invalid"}</c> without opening the store.
    /// </summary>
    internal static (List<ParsedServerEntry> Entries, List<ServerResult> Invalid, string? WholeError) ParseRequest(string servers_json) =>
        ParseRequest(servers_json, DarlingPasswordKey.Current.Status);

    /// <summary><see cref="ParseRequest(string)"/> with the password key's status named, so a test can ask what a
    /// healthy key and a key that is not ready each answer for a literal password.</summary>
    internal static (List<ParsedServerEntry> Entries, List<ServerResult> Invalid, string? WholeError) ParseRequest(
        string servers_json, PasswordKeyStatus key, bool allowSecretReferences = false, AwsRoleAllowlist? awsRoleAllowlist = null,
        AzureSubscriptionAllowlist? azureSubscriptionAllowlist = null)
    {
        /* #5452: the roles this surface may set. The host command line (allowSecretReferences) is the operator's own and is
           not held to the list; the service runs a role only if it is listed. Null means the list in use. */
        var roleList = allowSecretReferences ? null : awsRoleAllowlist ?? AwsRoleAllowlist.Current;
        /* #12299: the same for the Azure subscriptions a resource id may name. */
        var subscriptionList = allowSecretReferences ? null : azureSubscriptionAllowlist ?? AzureSubscriptionAllowlist.Current;
        var entries = new List<ParsedServerEntry>();
        var invalid = new List<ServerResult>();

        JsonNode? root;
        try
        {
            root = JsonNode.Parse(servers_json);
        }
        catch (JsonException ex)
        {
            return (entries, invalid, JsonParseError.Describe("servers_json", ex));
        }

        if (root is not JsonArray array)
        {
            return (entries, invalid, "servers_json must be a JSON array of server objects (e.g. [{\"host\":\"sql01\"}]).");
        }

        if (array.Count == 0)
        {
            return (entries, invalid, "servers_json must be a non-empty JSON array: provide at least one server object.");
        }

        for (var i = 0; i < array.Count; i++)
        {
            var (entry, result) = ParseEntry(i, array[i], key, allowSecretReferences, roleList, subscriptionList);
            if (entry != null)
            {
                entries.Add(entry);
            }
            else
            {
                invalid.Add(result!);
            }
        }

        return (entries, invalid, null);
    }

    /// <summary>Parses + validates ONE array element into a ready entry, or an <c>invalid</c> result naming the
    /// problem. The service honors Windows, SQL, and the two non-interactive Entra modes (ServicePrincipal,
    /// ManagedIdentity); the interactive Entra modes (MFA/device-code/default-credential) are rejected — they
    /// cannot run headless (#3484).</summary>
    private static (ParsedServerEntry? Entry, ServerResult? Result) ParseEntry(int index, JsonNode? node, PasswordKeyStatus key, bool allowSecretReferences, AwsRoleAllowlist? roleList, AzureSubscriptionAllowlist? subscriptionList)
    {
        if (node is not JsonObject obj)
        {
            return (null, new ServerResult(index, $"(entry {index + 1})", AddStatus.Invalid, "Each entry must be a JSON object."));
        }

        var host = TryGetString(obj, "host");
        /* #9787: a host holding a control character is not repeated as the entry's name in the answer. */
        var label = string.IsNullOrWhiteSpace(host) || ServerFieldText.HasRefusedCharacter(host) ? $"(entry {index + 1})" : host!.Trim();

        ServerResult Invalid(string message) => new(index, label, AddStatus.Invalid, message);

        if (string.IsNullOrWhiteSpace(host))
        {
            return (null, Invalid("host is required."));
        }

        host = host!.Trim();
        var displayName = TryGetString(obj, "display_name") is { Length: > 0 } dn ? dn.Trim() : host;
        var databaseRaw = TryGetString(obj, "database");
        var database = string.IsNullOrWhiteSpace(databaseRaw) ? null : databaseRaw!.Trim();

        /* Auth: Windows (integrated), SQL, or the two NON-INTERACTIVE Microsoft Entra modes — ServicePrincipal
           and ManagedIdentity (#3484). Absent defaults to Windows. The interactive Entra modes (MFA,
           device-code, default-credential) are refused: they need a broker or a signed-in user and cannot run
           unattended. */
        var (storeAuth, authError) = ResolveAuth(TryGetString(obj, "auth"));
        if (authError != null)
        {
            return (null, Invalid(authError));
        }

        string? username = null;
        string? plaintextPassword = null;
        if (storeAuth == ServerStoreAuth.Sql || storeAuth == ServerStoreAuth.ServicePrincipal)
        {
            /* Service principal takes the same two fields as SQL auth — the application/client id as username,
               the client secret as the password (sealed after a successful probe, exactly like a SQL
               password) — so the requirement and the storage are identical; only the wording differs. */
            var isSp = storeAuth == ServerStoreAuth.ServicePrincipal;
            username = TryGetString(obj, "username");
            if (string.IsNullOrWhiteSpace(username))
            {
                return (null, Invalid(isSp
                    ? "username is required for ServicePrincipal authentication (the Entra application/client id)."
                    : "username is required for SQL authentication."));
            }

            username = username!.Trim();
            plaintextPassword = TryGetString(obj, "password");
            if (string.IsNullOrEmpty(plaintextPassword))
            {
                return (null, Invalid(isSp
                    ? "password is required for ServicePrincipal authentication (the client secret)."
                    : "password is required for SQL authentication."));
            }

            /* The password a request carries is the password itself: a reference is refused HERE, before the probe
               resolves anything and before the write (ValidateSecret). Then #4734: a literal while the password key
               cannot seal it, before the probe and the write; left to ProtectPasswordForStorage it threw after the probe, in
               the middle of the batch. Add and edit share the helper, so the two cannot disagree. */
            var secretRefusal = ValidateSecret(plaintextPassword, key, isSp, allowSecretReferences)
                ?? (DarlingSecretSource.IsReference(plaintextPassword)
                    ? null
                    : SealableTextRefusal(plaintextPassword, host, database, username));
            if (secretRefusal != null)
            {
                return (null, Invalid(secretRefusal));
            }
        }
        else if (storeAuth == ServerStoreAuth.ManagedIdentity)
        {
            /* Managed identity carries no secret. A user-assigned identity may name its client id in username;
               a system-assigned identity omits it. Nothing is required and nothing is stored as a secret. */
            username = TryGetString(obj, "username") is { Length: > 0 } miClientId ? miClientId.Trim() : null;
        }

        /* #9787: the four text fields every later log line, drift warning and printed command repeats hold no control character.
           The sentence names the field and the class, never the value. */
        if (ServerFieldText.FirstRefusal(displayName, host, database, username) is { } fieldRefusal)
        {
            return (null, Invalid(fieldRefusal));
        }

        /* encrypt_mode + trust_server_certificate are deliberately EXPOSED (per Erik) — a headless caller sets the
           TLS posture explicitly. Optional with the fail-closed MonitoredServer defaults (Mandatory / no trust). */
        var (encryptMode, encryptError) = ResolveEncryptMode(TryGetString(obj, "encrypt_mode"));
        if (encryptError != null)
        {
            return (null, Invalid(encryptError));
        }

        var (trustCert, trustError) = ResolveBool(obj, "trust_server_certificate", false);
        if (trustError != null)
        {
            return (null, Invalid(trustError));
        }

        var (readOnlyIntent, roError) = ResolveBool(obj, "read_only_intent", false);
        if (roError != null)
        {
            return (null, Invalid(roError));
        }

        var (multiSubnet, msError) = ResolveBool(obj, "multi_subnet_failover", false);
        if (msError != null)
        {
            return (null, Invalid(msError));
        }

        var (engine, engineError) = ResolveEngine(TryGetString(obj, "engine"));
        if (engineError != null)
        {
            return (null, Invalid(engineError));
        }

        /* #6352: a SQL Server host that SqlClient would read as a named pipe or an admin connection is refused before any
           probe. The web add route and the command-line add run this same entry check. A PostgreSQL host is not read
           that way (a leading slash there is a Unix socket directory), so it is not held to the rule. */
        if (engine == EngineSqlServer && ServerHostSetting.Refusal(host) is { } hostRefusal)
        {
            return (null, Invalid(hostRefusal));
        }

        /* The same rule DarlingConfig.Validate enforces for a file entry, enforced here so the two onboarding
           paths cannot disagree: PostgreSQL has no integrated-auth path, and defaulting auth to Windows means
           an entry that just says {"host": ..., "engine": "postgres"} would otherwise be accepted and then
           fail at every connect. */
        if (engine != EngineSqlServer && storeAuth != ServerStoreAuth.Sql)
        {
            return (null, Invalid(
                "a PostgreSQL target requires auth \"SQL\" with a username and password " +
                "(integrated/Kerberos auth is not supported for PostgreSQL targets)."));
        }

        var (port, portError) = ResolvePort(obj);
        if (portError != null)
        {
            return (null, Invalid(portError));
        }

        /* #6583: a SQL Server connection never uses the port (it rides in the host as host,port), so a non-zero one is refused
           rather than stored and silently ignored. Zero is the omitted value and stays accepted. */
        if (engine == EngineSqlServer && port != 0)
        {
            return (null, Invalid(SqlServerPortAdvice.Refusal));
        }

        /* #5452: the AWS role for an RDS or Aurora target, and its external ID. Blank is "not set"; the formats and the
           pairing are AwsRoleSettings' own; a role is PostgreSQL-only; and, from the web and MCP, it must be on the list. */
        if (obj["aws_role_arn"] is not null && TryGetString(obj, "aws_role_arn") is null)
        {
            return (null, Invalid("aws_role_arn must be text."));
        }

        if (obj["aws_external_id"] is not null && TryGetString(obj, "aws_external_id") is null)
        {
            return (null, Invalid("aws_external_id must be text."));
        }

        var awsRole = AwsRoleSettings.Normalize(TryGetString(obj, "aws_role_arn"));
        var awsExternalId = AwsRoleSettings.Normalize(TryGetString(obj, "aws_external_id"));
        if (AwsRoleSettings.ValidatePair(awsRole, awsExternalId) is { } awsPairError)
        {
            return (null, Invalid(awsPairError));
        }

        if (awsRole is not null && engine == EngineSqlServer)
        {
            return (null, Invalid(AwsRoleSettings.RoleNeedsPostgresMessage));
        }

        if (roleList is not null && AwsRoleListRefusal(awsRole, null, roleList) is { } awsListRefusal)
        {
            return (null, Invalid(awsListRefusal));
        }

        /* #12299: the Azure resource id of a flexible server. Blank is "not set"; the shape, PostgreSQL only, the host and the name match are
           AzureResourceSettings' own; and, from the web and MCP, its subscription must be on the list. */
        if (obj["azure_resource_id"] is not null && TryGetString(obj, "azure_resource_id") is null)
        {
            return (null, Invalid("azure_resource_id must be text."));
        }

        var azureResourceId = AzureResourceSettings.Normalize(TryGetString(obj, "azure_resource_id"));
        if (AzureResourceSettings.Validate(azureResourceId, engine != EngineSqlServer, host) is { } azureError)
        {
            return (null, Invalid(azureError));
        }

        if (subscriptionList is not null && AzureResourceListRefusal(azureResourceId, null, subscriptionList) is { } azureListRefusal)
        {
            return (null, Invalid(azureListRefusal));
        }

        if (obj["query_store_replica"] is not null && TryGetString(obj, "query_store_replica") is null)
        {
            return (null, Invalid("query_store_replica must be text."));
        }

        var queryStoreReplica = QueryStoreReplicaSetting.Normalize(TryGetString(obj, "query_store_replica"));
        if (QueryStoreReplicaRefusal(queryStoreReplica, engine) is { } replicaError)
        {
            return (null, Invalid(replicaError));
        }

        /* #9635: the two per-server settings, with the values and the refusals edit_server gives (one parse for both tools). An absent key or a
           null is "follow the service setting" and "inherit the global mode", the NULL a new row had before. */
        var (capturePlans, captureError) = ParseCapturePlansSetting(obj["capture_plans"]);
        if (captureError is not null)
        {
            return (null, Invalid(captureError));
        }

        var (deliveryOverride, deliveryError) = ParseAlertDeliveryOverrideSetting(obj["alert_delivery_mode_override"]);
        if (deliveryError is not null)
        {
            return (null, Invalid(deliveryError));
        }

        var probeConfig = new MonitoredServer
        {
            CapturePlans = capturePlans,
            AlertDeliveryModeOverride = deliveryOverride is null ? null : Enum.Parse<AlertNotificationMode>(deliveryOverride),
            QueryStoreReplica = queryStoreReplica,
            AwsRoleArn = awsRole,
            AwsExternalId = awsExternalId,
            AzureResourceId = azureResourceId,
            Name = displayName,
            Host = host,
            Database = database,
            Auth = storeAuth,
            Username = username,
            /* Plaintext for the probe's connect (ResolvePassword's dev-plaintext fallback); the stored blob is the
               sealed form of this, produced only AFTER a successful probe. */
            Password = plaintextPassword,
            EncryptMode = encryptMode,
            TrustServerCertificate = trustCert,
            ReadOnlyIntent = readOnlyIntent,
            MultiSubnetFailover = multiSubnet,
            Engine = engine,
            Port = port,
        };

        /* #2218: the FULL identity, matching what the store derives — engine and port included, so a PostgreSQL
           entry does not collide with a SQL Server one on the same host. */
        var storageKey = ServerIdHelper.BuildStorageName(host, database, readOnlyIntent, engine, port);
        return (new ParsedServerEntry(index, displayName, storageKey, probeConfig, plaintextPassword), null);
    }

    /// <summary>
    /// The #2280 check: why this entry must not be added, or null when it may be.
    ///
    /// <para>Compares the identity this entry would have if keyed on the database the server ACTUALLY reached
    /// against the identities already claimed. Only fires when the actual database DIFFERS from the declared one
    /// — an entry that reached what it named is the ordinary case and the declared gate has already ruled on it,
    /// so re-checking would only re-detect that gate's decision under a more confusing name.</para>
    ///
    /// <para><b>Silent when the probe did not report a database</b> (a stub probe, or a target that returned
    /// none): unknown is not the same as colliding, and refusing on an absent value would block registrations
    /// for a reason nobody could act on.</para>
    ///
    /// <para><b>Keyed on the FULL identity, not on (host, database).</b> A read-only-intent registration
    /// alongside a read-write one for the same database is legitimate and <c>read_only_intent</c> is part of the
    /// identity, so comparing without it would refuse a valid pair. Same for engine and port after #2218.</para>
    ///
    /// <para>Note the asymmetry this cannot see: existing rows record only the database they DECLARE, so this
    /// catches "the new one lands where an existing one lives" and not "both mis-resolve to a database neither
    /// names". Closing that needs the actual database persisted per row; #2277's tripwire reports it at connect
    /// for both in the meantime, which is why this is a guard and not the whole answer.</para>
    /// </summary>
    internal static string? ActualIdentityCollision(
        ParsedServerEntry entry, string? connectedDatabase, ISet<string> claimedKeys)
    {
        if (claimedKeys is null)
        {
            return null;
        }

        var actualKey = ActualStorageKeyOf(entry, connectedDatabase);
        return actualKey is null || !claimedKeys.Contains(actualKey)
            ? null
            : ActualIdentityCollisionText(entry, connectedDatabase!);
    }

    /// <summary>
    /// The storage key this entry would have if it were keyed on the database the probe ACTUALLY reached, or null when
    /// there is nothing to check: no entry, a probe that reported no database, a connected database equal to the
    /// declared one, or a key equal to the entry's own. <see cref="ActualIdentityCollision"/> compares it against the keys
    /// read before the probe, and the write (<see cref="InsertServerAsync"/>, the edit store's <c>WriteAsync</c>) is
    /// given the same key and compares it again under the identity lock (#5240), so one rule decides both reads.
    /// </summary>
    internal static string? ActualStorageKeyOf(ParsedServerEntry entry, string? connectedDatabase)
    {
        if (entry is null || string.IsNullOrWhiteSpace(connectedDatabase))
        {
            return null;
        }

        var declared = entry.ProbeConfig.Database;
        if (!string.IsNullOrWhiteSpace(declared)
            && string.Equals(declared.Trim(), connectedDatabase.Trim(), StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var actualKey = ServerIdHelper.BuildStorageName(
            entry.ProbeConfig.Host, connectedDatabase.Trim(), entry.ProbeConfig.ReadOnlyIntent,
            entry.ProbeConfig.Engine, entry.ProbeConfig.Port);

        return string.Equals(actualKey, entry.StorageKey, StringComparison.OrdinalIgnoreCase) ? null : actualKey;
    }

    /// <summary>The refusal for an entry whose connected database is already covered by another definition: the one
    /// text the check before the probe's write and the check under the lock both give.</summary>
    internal static string ActualIdentityCollisionText(ParsedServerEntry entry, string connectedDatabase)
    {
        var declared = entry.ProbeConfig.Database;
        var declaredText = string.IsNullOrWhiteSpace(declared) ? "no database" : $"database '{declared}'";
        return $"Not added: this registration names {declaredText} but its connection lands in " +
               $"'{connectedDatabase.Trim()}', which another monitored server already covers. Adding it would " +
               "store that one database's history under two identities and alert twice for every incident. " +
               "Point it at the database you meant (check Initial Catalog), or monitor the existing " +
               "registration instead.";
    }

    /// <summary>
    /// PURE answer for a write that changed no rows (#4734). <c>server_id</c> is a 32-bit hash of the storage key and
    /// the insert is <c>ON CONFLICT (server_id) DO NOTHING</c>, so a write can save nothing without throwing: two
    /// different keys can hash to one id, and a concurrent add of the same server can land between the duplicate
    /// gate's read and this write. <paramref name="holderStorageKey"/> is the storage key of the row that holds the id
    /// now, or null when none does. (#5240: the store's write reads the keys again under the identity lock first, so
    /// a same-key add or edit that committed during the probe is answered there as <see cref="InsertKeyClaimed"/>;
    /// the same-key arm below is for a write that still returns 0, and for a definitions seam that is not the store.)
    ///
    /// <list type="bullet">
    /// <item>A DIFFERENT key holds the id: <c>collides</c>. The entry is not a duplicate — its identity is not
    /// registered — but it cannot be saved under this identity.</item>
    /// <item>The SAME key holds it (compared case-folded, as the duplicate gate is): <c>duplicate</c>, the server is
    /// registered, by a concurrent add.</item>
    /// <item>No row holds it (removed between the write and the read): <c>not_saved</c>, because the write saved
    /// nothing and nothing explains why. Never "added".</item>
    /// </list>
    /// </summary>
    internal static ServerResult ClassifyUnwrittenInsert(ParsedServerEntry entry, string? holderStorageKey)
    {
        if (holderStorageKey is null)
        {
            return new ServerResult(entry.Order, entry.DisplayName, AddStatus.NotSaved,
                "Not saved: the write changed no rows, and no server holds this entry's id now (it was removed in " +
                "between). Send this entry again.");
        }

        if (string.Equals(holderStorageKey, entry.StorageKey, StringComparison.OrdinalIgnoreCase))
        {
            return new ServerResult(entry.Order, entry.DisplayName, AddStatus.Duplicate,
                "Already monitored: another add of this server saved it while this call ran; skipped.");
        }

        return new ServerResult(entry.Order, entry.DisplayName, AddStatus.Collides,
            $"Not added: this server's id (a 32-bit hash of its identity) is already held by a different monitored " +
            $"server, '{holderStorageKey}'. The two identities differ but hash to the same id, so both cannot be " +
            "saved. Register this one under a differently spelled address (for example its fully qualified name) so " +
            "its identity, and its id, differ.");
    }

    /// <summary>
    /// PURE dedupe partition — the case-folded <see cref="ServerIdHelper.BuildStorageName"/> gate seeded with the
    /// existing store keys, first-occurrence-wins within the batch (the #1549 idiom). Returns the <c>Ready</c>
    /// entries to probe + insert and the <c>Duplicates</c> as ready-to-report results. Unit-testable without a
    /// store or probe.
    /// </summary>
    internal static (List<ParsedServerEntry> Ready, List<ServerResult> Duplicates) PartitionDuplicates(
        IReadOnlyList<ParsedServerEntry> entries, IEnumerable<string> existingKeys)
    {
        var seen = new HashSet<string>(existingKeys, StringComparer.OrdinalIgnoreCase);
        var ready = new List<ParsedServerEntry>();
        var duplicates = new List<ServerResult>();

        foreach (var entry in entries)
        {
            if (seen.Add(entry.StorageKey))
            {
                ready.Add(entry);
            }
            else
            {
                duplicates.Add(new ServerResult(entry.Order, entry.DisplayName, AddStatus.Duplicate,
                    "Already monitored (or a duplicate of an earlier entry in this batch); skipped."));
            }
        }

        return (ready, duplicates);
    }

    /* ─────────────────────────────── store I/O ─────────────────────────────── */

    /// <summary>Reads the identity fields of every existing monitored server so the dedupe gate can be seeded from
    /// the authoritative set (mirrors the bulk dialog's <c>LoadExistingKeysAsync</c>). Non-secret columns only.
    ///
    /// <para>#2218 added <c>engine</c> and <c>port</c> to the identity, so they have to be read here too. Without
    /// them the gate keys on a NARROWER identity than the product does, and a PostgreSQL instance on a host that
    /// already has a SQL Server registration reads as a duplicate and is refused — a valid pair rejected because
    /// the gate could not see what distinguishes them.</para></summary>
    public const string ExistingServersSql =
        "SELECT host, database, read_only_intent, engine, port FROM config_monitored_servers";

    /// <summary>The INSERT — column set + shape mirrored from <c>StoreConfigProvider.SeedMonitoredServersAsync</c>
    /// (the seed authority), so a tool-added row is byte-identical to a seeded one. <c>capture_plans</c> and
    /// <c>alert_delivery_mode_override</c> are the entry's own values (#9635), NULL when it names none (inherit the globals), <c>monthly_cost_usd</c>/
    /// <c>excluded_databases</c> are the neutral defaults, and <c>is_enabled</c> is TRUE (collection starts at
    /// once). The dedupe gate is the first guard and <see cref="IdentityLockSql"/> the second: the INSERT runs in a
    /// transaction that holds the identity lock, after the storage keys were read again under it (#5240). ON CONFLICT
    /// DO NOTHING stays as the last: <c>server_id</c> is a hash of the key, so two different keys can share an id,
    /// and a lock does not change that. DO NOTHING is silent, so the caller checks the rows changed (#4734): 0 means
    /// nothing was saved.</summary>
    public const string InsertServerSql = @"
INSERT INTO config_monitored_servers (
    server_id, name, host, database, auth, username, encrypted_password, encrypt_mode,
    trust_server_certificate, read_only_intent, multi_subnet_failover, excluded_databases,
    monthly_cost_usd, capture_plans, alert_delivery_mode_override, engine, port, is_enabled, created_at, modified_at,
    aws_role_arn, aws_external_id, query_store_replica, azure_resource_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $20, $21, $15, $16, TRUE, $14, $14, $17, $18, $19, $22)
ON CONFLICT (server_id) DO NOTHING";

    /// <summary>
    /// The one lock every write that gives a definition an ADDRESS takes (#5240): <see cref="InsertServerAsync"/> and
    /// the edit store's <c>WriteAsync</c>. <c>server_id</c> is the hash of the storage key, an edit keeps its row's
    /// old id, and the table has no unique index on the key, so nothing in the database stops two writers from each
    /// finding an address free and each taking it: an add's INSERT lands under <c>hash(K)</c> while an edit moves
    /// another row onto K, or two edits move two rows onto K. Taken first inside the write's transaction, the lock
    /// makes the occupancy check that follows it a check against a table no other identity write is changing, and
    /// the transaction's end (commit or rollback) releases it, so no path can leave it held.
    ///
    /// <para>Transaction-scoped on purpose: a session lock would outlive a pooled connection's return. It covers the
    /// re-check and the write only; the connection probe (up to about 45 seconds) runs before the write opens its
    /// transaction. <c>hashtext</c> is executable by PUBLIC, and the managed and compose batches grant
    /// <c>pg_advisory_xact_lock</c> to <c>admin</c>, <c>web</c> and <c>mcp</c> only, so <c>viewer</c> is refused here. The wait for the lock is bounded by the command's own deadline.</para>
    /// </summary>
    internal const string IdentityLockSql = "SELECT pg_advisory_xact_lock(hashtext('config_monitored_servers.identity'))";

    /// <summary>What <see cref="IServerDefinitions.InsertAsync"/> returns when, under the identity lock, another
    /// definition already holds the entry's storage key: nothing was written, and the answer is <c>duplicate</c>.
    /// Not a row count, so it cannot be mistaken for one: 1 is saved, 0 is "the id was taken".</summary>
    internal const int InsertKeyClaimed = -1;

    /// <summary>What <see cref="IServerDefinitions.InsertAsync"/> returns when, under the identity lock, another
    /// definition already holds the storage key the probe's connected database gives
    /// (<see cref="ActualStorageKeyOf"/>): nothing was written, and the answer is the same <c>collides</c> refusal
    /// <see cref="ActualIdentityCollision"/> gives before the write.</summary>
    internal const int InsertActualKeyClaimed = -2;

    /// <summary>What <see cref="IServerDefinitions.InsertAsync"/> returns when the held check, run under the identity lock, found a
    /// route with an agent setting scoped to another registration of the entry's machine (#6281): nothing was written.</summary>
    internal const int InsertTargetHeld = -3;

    private static async Task<List<string>> LoadExistingStorageKeysAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var keys = new List<string>();
        await using var command = postgres.CreateCommand(ExistingServersSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            keys.Add(StorageKeyOf(reader));
        }

        return keys;
    }

    /// <summary>The storage key of the row a reader is positioned on, from the five identity columns
    /// <see cref="ExistingServersSql"/> and <see cref="ServerByIdSql"/> both read, in that order — one mapping for
    /// both so the dedupe gate and the lookup by id cannot disagree about what a row's identity is.</summary>
    private static string StorageKeyOf(NpgsqlDataReader reader)
    {
        var host = reader.GetString(0);
        var database = reader.IsDBNull(1) ? null : reader.GetString(1);
        var readOnlyIntent = !reader.IsDBNull(2) && reader.GetBoolean(2);
        var engine = reader.IsDBNull(3) ? null : reader.GetString(3);
        var port = reader.IsDBNull(4) ? 0 : reader.GetInt32(4);
        return ServerIdHelper.BuildStorageName(host, database, readOnlyIntent, engine, port);
    }

    /// <summary>The identity columns of the one row holding a given <c>server_id</c>.</summary>
    internal const string ServerByIdSql =
        "SELECT host, database, read_only_intent, engine, port FROM config_monitored_servers WHERE server_id = $1";

    /// <summary>The storage key of the row that holds <paramref name="serverId"/>, or null when no row does.</summary>
    private static async Task<string?> ReadStorageKeyByIdAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(ServerByIdSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId }); // $1
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? StorageKeyOf(reader) : null;
    }

    /// <summary>
    /// Writes one entry in its own short transaction (#5240): the identity lock first, then the storage keys read
    /// again under it, then the INSERT. When the entry's key is now claimed by a definition the duplicate gate did not
    /// see (an edit or another add committed during the probe), nothing is written and the answer is
    /// <see cref="InsertKeyClaimed"/>. The same read also looks for <paramref name="actualStorageKey"/>, the key the
    /// probe's connected database gives when it differs from the entry's own (null otherwise): a definition holding it
    /// answers <see cref="InsertActualKeyClaimed"/>, the refusal the pre-probe check gives, so a definition committed
    /// during the probe cannot leave two rows collecting one database. The entry's own key is judged first. Each entry
    /// of a batch takes and releases the lock in its own transaction, so a long batch never holds it across a probe.
    /// </summary>
    private static async Task<int> InsertServerAsync(
        NpgsqlDataSource postgres, ParsedServerEntry entry, string? encryptedPassword, string? actualStorageKey, HeldCheck? heldCheck, CancellationToken cancellationToken)
    {
        var config = entry.ProbeConfig;
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        /* Two-arg on the store connection with the transaction set on it: the shape McpReadCommandTimeoutTests
           recognises as a store command (see remove_server). */
        await using (var identityLock = new NpgsqlCommand(IdentityLockSql, connection) { Transaction = transaction })
        {
            identityLock.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await identityLock.ExecuteNonQueryAsync(cancellationToken);
        }

        var actualKeyHeld = false;
        await using (var keys = new NpgsqlCommand(ExistingServersSql, connection) { Transaction = transaction })
        {
            keys.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await using var reader = await keys.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                /* Case-folded, as the duplicate gate is. The rollback on this return releases the lock. */
                var held = StorageKeyOf(reader);
                if (string.Equals(held, entry.StorageKey, StringComparison.OrdinalIgnoreCase))
                {
                    return InsertKeyClaimed;
                }

                actualKeyHeld |= actualStorageKey is not null && string.Equals(held, actualStorageKey, StringComparison.OrdinalIgnoreCase);
            }
        }

        if (actualKeyHeld)
        {
            /* The entry's own key is free but the database its probe reached is held: the same refusal, and the
               rollback on this return releases the lock. */
            return InsertActualKeyClaimed;
        }

        /* #6281: the held-machine rule again, in this transaction and under the lock, so a route set up while the probe ran
           is seen before the row exists. */
        if (heldCheck is not null && await heldCheck(connection, transaction, cancellationToken) is not null)
        {
            return InsertTargetHeld;
        }

        await using var command = new NpgsqlCommand(InsertServerSql, connection) { Transaction = transaction };
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerIdOf(entry) });                                   // $1
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = config.Name });                                            // $2
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = config.Host });                                            // $3
        AddNullableText(command, config.Database);                                                                                    // $4
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = config.Auth });                                            // $5
        AddNullableText(command, config.Username);                                                                                    // $6
        AddNullableText(command, encryptedPassword);                                                                                  // $7
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = config.EncryptMode });                                     // $8
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = config.TrustServerCertificate });                            // $9
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = config.ReadOnlyIntent });                                     // $10
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = config.MultiSubnetFailover });                                // $11
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = Array.Empty<string>() }); // $12
        command.Parameters.Add(new NpgsqlParameter<decimal> { TypedValue = 0m });                                                     // $13
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });                           // $14
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = config.Engine });                                           // $15
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = config.Port });                                                // $16
        AddNullableText(command, config.AwsRoleArn);                                                                                  // $17
        AddNullableText(command, config.AwsRoleArn is null ? null : config.AwsExternalId);                                            // $18
        AddNullableText(command, QueryStoreReplicaSetting.Normalize(config.QueryStoreReplica));                                       // $19 (#6254)
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = (object?)config.CapturePlans ?? DBNull.Value }); // $20 (#9635)
        AddNullableText(command, config.AlertDeliveryModeOverride?.ToString());                                                       // $21 (#9635)
        AddNullableText(command, AzureResourceSettings.Normalize(config.AzureResourceId));                                            // $22 (#12299)
        var written = await command.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return written;
    }

    /// <summary>Why a Query Store replica is refused, or null when it may be set (#6254, shared by add_servers and edit_server): it
    /// is for a SQL Server target, a name of at most 255 characters with no control character (it becomes a host in a
    /// connection string).</summary>
    internal static string? QueryStoreReplicaRefusal(string? replica, string engine)
    {
        if (replica is null)
        {
            return null;
        }

        if (!string.Equals(engine, EngineSqlServer, StringComparison.Ordinal))
        {
            return "query_store_replica is for SQL Server servers only.";
        }

        if (replica.Length > 255 || replica.Any(c => char.IsControl(c) || char.IsSurrogate(c)))
        {
            return "query_store_replica must be a host name, host,port or listener name of at most 255 characters.";
        }

        /* A protocol prefix (np:, lpc:, admin:) or a UNC-looking value is a connection the service would open with its own
           credentials to a machine the caller names (a named pipe over SMB): refused for every auth mode. */
        return QueryStoreReplicaSetting.Refusal(replica);
    }

    /// <summary>The <c>server_id</c> an entry is stored under: the deterministic hash of its storage key, the same
    /// id the collectors derive, so a tool-added row joins the collected data.</summary>
    private static int ServerIdOf(ParsedServerEntry entry) => ServerIdHelper.GetDeterministicHashCode(entry.StorageKey);

    /// <summary>
    /// The storage operations <c>add_servers</c> performs, as a seam: the real one is
    /// <see cref="PostgresServerDefinitions"/>, and a test stands in one that faults on a chosen write or swallows a
    /// write, neither of which can be produced on demand against a live database.
    /// </summary>
    internal interface IServerDefinitions
    {
        /// <summary>The storage key of every existing server, to seed the dedupe gate.</summary>
        Task<List<string>> LoadStorageKeysAsync(CancellationToken cancellationToken);

        /// <summary>Writes one entry and returns how many rows the write changed: 1 when it was saved, 0 when
        /// <c>ON CONFLICT (server_id) DO NOTHING</c> found the id already taken and wrote nothing, and
        /// <see cref="InsertKeyClaimed"/> when another definition already holds the entry's storage key (read under the
        /// identity lock, #5240) and nothing was written. <paramref name="actualStorageKey"/> is the key the probe's
        /// connected database gives when it differs from the entry's own, else null; a definition holding it, read under
        /// the same lock, answers <see cref="InsertActualKeyClaimed"/> with nothing written. <paramref name="heldCheck"/>, when given,
        /// runs inside the write's transaction after those checks; a non-null answer means a route now scopes another registration of the
        /// machine, so nothing is written and the result is <see cref="InsertTargetHeld"/> (#6281).</summary>
        Task<int> InsertAsync(ParsedServerEntry entry, string? encryptedPassword, string? actualStorageKey, HeldCheck? heldCheck, CancellationToken cancellationToken);

        /// <summary>The storage key of the row that holds <paramref name="serverId"/>, or null when none does.</summary>
        Task<string?> ReadStorageKeyAsync(int serverId, CancellationToken cancellationToken);

        /// <summary>Every registration an MCP add is compared with (#6281): the live definitions and the removed ones.
        /// Required of every implementation: a store that answers nothing would silently drop the check.</summary>
        Task<List<RegisteredTarget>> LoadTargetsAsync(CancellationToken cancellationToken);

        /// <summary>The lowest route_id of a route with an agent setting scoped to the registration (#6281), or null.
        /// Required of every implementation, for the same reason.</summary>
        Task<int?> ScopedAgentRouteAsync(int serverId, CancellationToken cancellationToken);
    }

    /// <summary>The definitions table itself: <c>config_monitored_servers</c>.</summary>
    private sealed class PostgresServerDefinitions : IServerDefinitions
    {
        private readonly NpgsqlDataSource _postgres;

        public PostgresServerDefinitions(NpgsqlDataSource postgres) => _postgres = postgres;

        public Task<List<string>> LoadStorageKeysAsync(CancellationToken cancellationToken) =>
            LoadExistingStorageKeysAsync(_postgres, cancellationToken);

        public Task<int> InsertAsync(ParsedServerEntry entry, string? encryptedPassword, string? actualStorageKey, HeldCheck? heldCheck, CancellationToken cancellationToken) =>
            InsertServerAsync(_postgres, entry, encryptedPassword, actualStorageKey, heldCheck, cancellationToken);

        public Task<string?> ReadStorageKeyAsync(int serverId, CancellationToken cancellationToken) =>
            ReadStorageKeyByIdAsync(_postgres, serverId, cancellationToken);

        public Task<List<RegisteredTarget>> LoadTargetsAsync(CancellationToken cancellationToken) =>
            LoadRegisteredTargetsAsync(_postgres, cancellationToken);

        public Task<int?> ScopedAgentRouteAsync(int serverId, CancellationToken cancellationToken) =>
            DarlingMcpServerAdminTools.ScopedAgentRouteAsync(_postgres, serverId, cancellationToken);
    }

    /* ─────────────────────────────── helpers ─────────────────────────────── */

    /// <summary>
    /// Maps the <c>auth</c> text of an add entry or an edit to the store's auth value: Windows (integrated), SQL, or
    /// the two non-interactive Entra modes. Blank is Windows. Anything else, the interactive Entra modes included,
    /// is the refusal sentence. One mapping for add and edit, so the two accept the same words.
    /// </summary>
    internal static (string StoreAuth, string? Error) ResolveAuth(string? authRaw)
    {
        var authTrim = authRaw?.Trim();
        if (string.IsNullOrWhiteSpace(authTrim) || authTrim.Equals("Windows", StringComparison.OrdinalIgnoreCase))
        {
            return (ServerStoreAuth.Integrated, null);
        }

        if (authTrim.Equals("SQL", StringComparison.OrdinalIgnoreCase))
        {
            return (ServerStoreAuth.Sql, null);
        }

        if (authTrim.Equals("ServicePrincipal", StringComparison.OrdinalIgnoreCase))
        {
            return (ServerStoreAuth.ServicePrincipal, null);
        }

        if (authTrim.Equals("ManagedIdentity", StringComparison.OrdinalIgnoreCase))
        {
            return (ServerStoreAuth.ManagedIdentity, null);
        }

        return (ServerStoreAuth.Integrated,
            "auth must be \"Windows\", \"SQL\", \"ServicePrincipal\", or \"ManagedIdentity\". The interactive " +
            "Microsoft Entra modes (MFA, device-code, default-credential) are not supported for a headless " +
            "collector: they need a broker or a signed-in user. Use ServicePrincipal (client id + secret) or " +
            "ManagedIdentity, both non-interactive, for Entra-authenticated Azure SQL targets.");
    }

    /// <summary>
    /// The refusals every SQL password or service-principal client secret meets before it is probed or stored: a
    /// reference when it came in a request (<see cref="DarlingSecretSource.RequestReferenceRefusal"/>, the one place
    /// web add, web edit, <c>add_servers</c> and <c>edit_server</c> all ask it), then a literal while the password key
    /// cannot seal it (<see cref="LiteralSecretRefusal"/>), then a reference to Darling's own configuration or secrets
    /// (<see cref="DarlingOwnedSecrets.ReferenceRefusal(string?)"/>), which only the host command line can reach
    /// (<paramref name="allowSecretReferences"/>, set by <see cref="AddServersFromHostCommandLineAsync"/> alone).
    /// Null when the secret may be used. Add and edit both call it.
    /// </summary>
    internal static string? ValidateSecret(string? secret, PasswordKeyStatus key, bool isServicePrincipal, bool allowSecretReferences = false) =>
        (allowSecretReferences ? null : DarlingSecretSource.RequestReferenceRefusal(secret))
        ?? LiteralSecretRefusal(secret, key, isServicePrincipal)
        ?? DarlingOwnedSecrets.ReferenceRefusal(secret);

    /// <summary>
    /// PURE check of a SQL password or service-principal client secret against the service's password key (#4734,
    /// #5366): null when the value can be stored now, otherwise the key's own reason. A LITERAL is sealed with the key, so
    /// it is accepted wherever the key is ready, on any platform; an <c>env:</c>/<c>file:</c> reference (#1804) is stored as
    /// given and needs no key, so it is accepted always. <see cref="ParseEntry"/> asks this before any probe or write,
    /// which makes the entry <c>invalid</c> up front instead of throwing from <see cref="ProtectPasswordForStorage"/>
    /// after the probe, in the middle of a batch.
    /// </summary>
    internal static string? LiteralSecretRefusal(string? secret, PasswordKeyStatus key, bool isServicePrincipal)
    {
        if (key.CanSeal || string.IsNullOrEmpty(secret) || DarlingSecretSource.IsReference(secret))
        {
            return null;
        }

        var noun = isServicePrincipal ? "client secret" : "password";
        return $"A literal {noun} cannot be saved. {key.Reason ?? DarlingPasswordKey.NotReadyReason}";
    }

    /// <summary>The refusal for a password that is not valid text (a lone surrogate); never echoes the value.</summary>
    internal const string PasswordCharactersText = "The password contains characters that cannot be stored.";

    /// <summary>The refusal for a password longer than a sealed value can hold.</summary>
    internal const string PasswordTooLongText = "The password is longer than can be stored.";

    /// <summary>The refusal for a connection field that is not valid text, naming the field and never its value.</summary>
    internal static string FieldCharactersText(string field) => $"The {field} contains characters that cannot be stored.";

    private static readonly System.Text.UTF8Encoding s_strictUtf8 = new(false, true);

    private static bool IsValidText(string? text)
    {
        if (text is null)
        {
            return true;
        }

        try
        {
            _ = s_strictUtf8.GetByteCount(text);
            return true;
        }
        catch (System.Text.EncoderFallbackException)
        {
            return false;
        }
    }

    /// <summary>
    /// Null when a literal secret and the connection fields it is bound to are valid UTF-16 text and the secret fits a
    /// sealed value; otherwise the plain sentence to refuse with (#5366). A lone surrogate cannot be sealed, so it is
    /// refused before the probe, naming the field and never echoing the value.
    /// </summary>
    internal static string? SealableTextRefusal(string? secret, string? host, string? database, string? username)
    {
        if (!IsValidText(secret))
        {
            return PasswordCharactersText;
        }

        if (secret is not null && s_strictUtf8.GetByteCount(secret) > PasswordSeal.MaxPlaintextBytes)
        {
            return PasswordTooLongText;
        }

        foreach (var (name, text) in new (string, string?)[] { ("host", host), ("database name", database), ("username", username) })
        {
            if (!IsValidText(text))
            {
                return FieldCharactersText(name);
            }
        }

        return null;
    }

    /// <summary>The binding a server's password is sealed for: the connection settings the row holds (or is written
    /// with), read the one way every stored row is read.</summary>
    internal static PasswordBinding BindingOf(MonitoredServer server) =>
        PasswordBinding.ForServer(server.ConnectionIdentity);

    /// <summary>Prepares a SQL password for storage: an <c>env:</c>/<c>file:</c> secret REFERENCE (#1804) is
    /// stored VERBATIM (a reference is a pointer, not a secret; the secret stays in the mounted file or environment
    /// variable, #2087). A LITERAL password is sealed with the service's password key for
    /// <paramref name="binding"/>, the connection settings it is saved with, on any platform (#5366).
    /// <see cref="ParseEntry"/> refuses a literal while the key cannot seal (<see cref="LiteralSecretRefusal"/>, #4734), so a
    /// request never reaches the throw; it stays as the backstop for any other caller. Null for Windows auth (no
    /// secret). The plaintext is not logged and never leaves this method.</summary>
    internal static string? ProtectPasswordForStorage(string? plaintextPassword, PasswordBinding binding, IPasswordKeyRing ring)
    {
        if (string.IsNullOrEmpty(plaintextPassword))
        {
            return null;
        }

        if (DarlingSecretSource.IsReference(plaintextPassword))
        {
            return plaintextPassword;
        }

        return ring.Seal(plaintextPassword, binding);
    }

    /// <summary>
    /// Builds the <c>{requested, added, skipped, collided, failed, results}</c> envelope, results in input order,
    /// every result counted under the ONE counter <see cref="CounterOfStatus"/> names for its status.
    ///
    /// <para>A status the map does not know is thrown on, not dropped: the caller's catch turns it into the tool's
    /// error envelope, which is a loud wrong answer where the old shape gave a quiet one. It cannot fire in
    /// production while the census test holds (every <see cref="AddStatus"/> constant is mapped), and if a future
    /// status is added as a literal and the test is skipped, the first real call says so instead of summarising
    /// the batch short.</para>
    /// </summary>
    internal static string Aggregate(List<ServerResult> results, IReadOnlyDictionary<int, IReadOnlyList<UnreadServerKey>>? unread = null)
    {
        var ordered = results.OrderBy(r => r.Order).ToList();
        var counters = new Dictionary<string, int>(StringComparer.Ordinal)
        {
            ["added"] = 0,
            ["skipped"] = 0,
            ["collided"] = 0,
            ["failed"] = 0,
        };

        foreach (var result in ordered)
        {
            if (!CounterOfStatus.TryGetValue(result.Status, out var counter))
            {
                throw new InvalidOperationException(
                    $"add_servers produced status '{result.Status}' for '{result.Server}', which no summary counter accounts for.");
            }

            counters[counter]++;
        }

        return JsonSerializer.Serialize(new
        {
            requested = ordered.Count,
            added = counters["added"],
            skipped = counters["skipped"],
            collided = counters["collided"],
            failed = counters["failed"],
            /* #6403: an added server's undo is the remove_server call for its storage name; a skipped, refused or failed entry changed nothing and has none. */
            results = ordered.Select(r => ResultRow(r, unread)),
        }, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// One entry of the answer's <c>results</c>. An entry whose keys the parse did not all read carries <c>ignored_keys</c> (#9780):
    /// <c>[{key, did_you_mean}]</c>, each a key name and the key the core reads that it most likely meant (null when none is near).
    /// A clean entry has no such field, so the answer a script reads today is unchanged. Names only, never a value.
    /// </summary>
    private static object ResultRow(ServerResult r, IReadOnlyDictionary<int, IReadOnlyList<UnreadServerKey>>? unread)
    {
        var undo = r.UndoServer is null ? null : DarlingMcpUndoShape.Call("remove_server", new JsonObject { ["server_name"] = r.UndoServer });
        if (unread is null || !unread.TryGetValue(r.Order, out var keys))
        {
            return new { server = r.Server, status = r.Status, detail = r.Detail, undo };
        }

        return new
        {
            server = r.Server,
            status = r.Status,
            detail = r.Detail,
            undo,
            ignored_keys = keys.Select(k => new { key = k.Key, did_you_mean = k.DidYouMean }),
        };
    }

    /// <summary>The probed facts for an <c>added</c> server, from the same describer the
    /// <c>--test-connection</c> CLI line uses (<see cref="DarlingServerConnector.DescribeProbeFacts"/>), so the
    /// two cannot drift and a PostgreSQL target reads as one here too.</summary>
    private static string DescribeProbe(ConnectionProbeResult probe, string? replicaLine = null) =>
        $"Connected: {DarlingServerConnector.DescribeProbeFacts(probe)}." + (replicaLine is null ? "" : " " + replicaLine)
        /* #6472: the base grants the connecting login lacks, each with the statement that adds it. A note, never a refusal. */
        + (string.IsNullOrEmpty(probe.MissingGrantsNote) ? "" : " " + probe.MissingGrantsNote);

    /// <summary>
    /// #6254: what an add or an edit says about the Query Store replica its connection test also opened, or null when the server has
    /// none. A replica that would not open is a note and never a refusal: the primary answered, the server is saved, and collection reads
    /// Query Store from the primary. The reply carries a fixed sentence (the driver's text goes to the service log, bounded, and withheld
    /// whole when it repeats a typed secret, as <see cref="ConnectFailureReply"/> does); only the <c>--add-server</c> verb (<paramref name="revealError"/>) shows the driver's text.
    /// </summary>
    internal static string? QueryStoreReplicaReply(
        MonitoredServer server, ConnectionProbeResult probe, ILogger? logger, bool revealError, params string?[] secrets)
    {
        var line = DarlingServerConnector.DescribeQueryStoreReplica(probe, revealError: false);
        if (line is null || string.IsNullOrEmpty(probe.QueryStoreReplicaError))
        {
            return line;
        }

        var driverText = RepeatsTypedSecret(probe.QueryStoreReplicaError, secrets)
            ? WithheldText("The driver's text", probe.QueryStoreReplicaErrorKind)
            : probe.QueryStoreReplicaError;
        logger?.LogWarning("Query Store replica test for {Target} failed: {DriverText}",
            Hosting.DarlingHttpRefusalLog.Sanitize(probe.QueryStoreReplica, 512), Hosting.DarlingHttpRefusalLog.Sanitize(driverText, 512));
        return revealError
            ? DarlingServerConnector.DescribeQueryStoreReplica(probe with { QueryStoreReplicaError = driverText }, revealError: true)
            : line;
    }

    /// <summary>The canonical <c>engine</c> values, as written to the store.</summary>
    internal const string EngineSqlServer = "sqlserver";
    internal const string EnginePostgres = "postgres";

    /// <summary>
    /// Validates the optional <c>engine</c>; absent → <see cref="EngineSqlServer"/>, the
    /// <see cref="MonitoredServer.Engine"/> default.
    /// <para>Deliberately STRICTER than <see cref="MonitoredServer.TargetEngine"/>, which resolves anything
    /// unrecognized to SQL Server so that one typo in darling.json cannot take the whole fleet down. That is
    /// the right call for a file read at startup and the wrong one here: onboarding is a single deliberate act,
    /// and silently turning <c>"postgress"</c> into a SQL Server target would hand back <c>connection_failed</c>
    /// against a Postgres port with nothing pointing at the typo. Accepts the same aliases the parser does, so
    /// the two never disagree about a value they both accept.</para>
    /// </summary>
    internal static (string Engine, string? Error) ResolveEngine(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return (EngineSqlServer, null);
        }

        return raw.Trim().ToLowerInvariant() switch
        {
            "sqlserver" or "sql" or "mssql" => (EngineSqlServer, null),
            "postgres" or "postgresql" or "pg" or "aurora-postgresql" or "aurora" => (EnginePostgres, null),
            _ => (EngineSqlServer,
                "engine must be \"sqlserver\" (default) or \"postgres\", also accepted: \"postgresql\", " +
                "\"pg\", \"aurora\", \"aurora-postgresql\"."),
        };
    }

    /// <summary>
    /// Validates the optional <c>port</c>; absent or 0 → the driver's default. Consumed only by the PostgreSQL
    /// connection builder (a SQL Server target carries its port in the host string, and a non-zero one is refused, #6583), and range-checked here to
    /// match <c>DarlingConfig.Validate</c> rather than failing later inside Npgsql.
    /// </summary>
    internal static (int Port, string? Error) ResolvePort(JsonObject obj)
    {
        var node = obj["port"];
        if (node is null)
        {
            return (0, null);
        }

        if (!TryGetInt(node, out var port))
        {
            return (0, "port must be a number.");
        }

        if (port is not 0 && port is < 1 or > 65535)
        {
            return (0, $"port must be between 1 and 65535 (got {port}).");
        }

        return (port, null);
    }

    private static bool TryGetInt(JsonNode node, out int value)
    {
        try
        {
            value = node.GetValue<int>();
            return true;
        }
        catch (Exception ex) when (ex is FormatException or InvalidOperationException or OverflowException)
        {
            /* A JSON string ("5432") is a plausible thing for a caller to send; accept it rather than
               refusing on a type technicality. */
            if (node.GetValueKind() == JsonValueKind.String
                && int.TryParse(node.GetValue<string>(), System.Globalization.NumberStyles.Integer,
                    System.Globalization.CultureInfo.InvariantCulture, out value))
            {
                return true;
            }

            value = 0;
            return false;
        }
    }

    /// <summary>Validates the optional <c>encrypt_mode</c> ("Optional"/"Mandatory"/"Strict"); absent → the
    /// fail-closed "Mandatory" default (matching <see cref="MonitoredServer.EncryptMode"/> + the connection builder).</summary>
    internal static (string Mode, string? Error) ResolveEncryptMode(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return ("Mandatory", null);
        }

        return raw.Trim().ToUpperInvariant() switch
        {
            "OPTIONAL" => ("Optional", null),
            "MANDATORY" => ("Mandatory", null),
            "STRICT" => ("Strict", null),
            _ => ("Mandatory", "encrypt_mode must be \"Optional\", \"Mandatory\", or \"Strict\"."),
        };
    }

    /// <summary>Reads an optional boolean field; absent → <paramref name="fallback"/>, a non-boolean value → error.</summary>
    internal static (bool Value, string? Error) ResolveBool(JsonObject obj, string field, bool fallback)
    {
        if (obj[field] is not JsonNode node)
        {
            return (fallback, null);
        }

        if (node is JsonValue value && value.TryGetValue<bool>(out var b))
        {
            return (b, null);
        }

        return (fallback, $"{field} must be true or false.");
    }

    internal static string? TryGetString(JsonObject obj, string key) =>
        obj[key] is JsonValue value && value.TryGetValue<string>(out var s) ? s : null;

    private static void AddNullableText(NpgsqlCommand command, string? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)value ?? DBNull.Value });

    /// <summary>A small <c>{status, message}</c> envelope for a non-data outcome (invalid / not_found) — the same
    /// shape <see cref="DarlingMcpAlertTools"/> / <see cref="DarlingMcpCustomViewTools"/> use, so an MCP client can
    /// branch on the outcome kind. A successful add-batch / removal returns its own data-bearing shape, not this.</summary>
    private static string Outcome(string status, string message) =>
        JsonSerializer.Serialize(new { status, message }, McpHelpers.JsonOptions);

    /// <summary>The two <c>config.config_monitored_servers.auth</c> values the Darling service connect path honors
    /// — the service-side twin of the Viewer's <c>ServerStoreCredential</c> constants (the Viewer project is not
    /// referenced here, so the values are restated; they are pinned equal to the store's DDL default 'integrated').</summary>
    private static class ServerStoreAuth
    {
        public const string Integrated = "integrated";
        public const string Sql = "sql";

        /// <summary>Microsoft Entra service principal — client id in username, client secret in the DPAPI blob;
        /// non-interactive, so it is honored headless (#3484). Pinned equal to <see cref="MonitoredServer.UsesServicePrincipal"/>.</summary>
        public const string ServicePrincipal = "serviceprincipal";

        /// <summary>Azure managed identity — non-interactive and secret-less (#3484). Pinned equal to
        /// <see cref="MonitoredServer.UsesManagedIdentity"/>.</summary>
        public const string ManagedIdentity = "managedidentity";
    }
}
