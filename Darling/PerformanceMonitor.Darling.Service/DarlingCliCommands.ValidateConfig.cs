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
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingCliCommands
{
    /// <summary>Which account <c>--validate-config</c> judges a <c>file:</c> <c>passwordKey</c> as, on Windows: the account the service is registered under,
    /// else the account running this process. The owner and folder checks trust that account along with SYSTEM and Administrators,
    /// so judging as the caller would pass a folder the service then refuses. Reuses the process-wide setting <c>--harden-files</c> uses (#2371).
    /// Returns the line that names the account, or null when no <c>file:</c> key is configured.</summary>
    [SupportedOSPlatform("windows")]
    internal static string? ApplyValidateConfigAccount(DarlingConfig config, Func<string, SecurityIdentifier?> registeredServiceAccount)
    {
        if (config.PasswordKey is null || !config.PasswordKey.StartsWith("file:", StringComparison.Ordinal))
        {
            return null;
        }

        var registered = registeredServiceAccount(ServiceName);
        if (registered is null)
        {
            return $"The password key file is judged as the account you are running as ({DarlingFileSecurity.ServiceAccountDisplayName}), because the '{ServiceName}' service is not registered on this machine.";
        }

        DarlingFileSecurity.HardenForAccount(registered);
        return $"The password key file is judged as the service account {DarlingFileSecurity.ServiceAccountDisplayName}.";
    }

    /// <summary>Loads and validates darling.json, then probes servers. Returns 0 only when the config is valid and every probed server is reachable.
    /// <para>#4214: probes the store's registry when it can be reached, because the file's seed list is authoritative only at first bootstrap
    /// (<see cref="StoreConfigProvider.SeedIfEmptyAsync"/>). A file-only server is a WARNING, not a probe failure.</para></summary>
    public static Task<int> ValidateConfigAsync(
        string? configPath, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        ValidateConfigAsync(
            configPath, output, error,
            name => OperatingSystem.IsWindows() ? DarlingFileSecurity.RegisteredServiceAccount(name) : null,
            cancellationToken);

    /// <summary>The verb's body, with how the service's registered account is found passed in so a test names one without registering a service (#8006).</summary>
    /// <param name="probeAsConsole">A test seam for the in-process probe, given the ring the verb opened (#12008). Null probes with
    /// <see cref="DarlingServerConnector.ProbeAsync"/>.</param>
    internal static async Task<int> ValidateConfigAsync(
        string? configPath, TextWriter output, TextWriter error,
        Func<string, SecurityIdentifier?> registeredServiceAccount, CancellationToken cancellationToken,
        Func<MonitoredServer, IPasswordKeyRing?, CancellationToken, Task<ConnectionProbeResult>>? probeAsConsole = null)
    {
        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return 1;
        }

        var problems = config.Validate();
        if (problems.Count > 0)
        {
            error.WriteLine("Configuration is invalid:");
            foreach (var problem in problems)
            {
                error.WriteLine("  - " + problem);
            }

            return 1;
        }

        /* #6262: a warning, not a failure: operator remediation opens a DPAPI blob, so the file is valid, but agent server actions would refuse it. */
        foreach (var warning in DarlingSecrets.RemediationSecretWarnings(config.Servers))
        {
            output.WriteLine("WARNING: " + warning);
        }

        /* The service, not this process, reads the key at start, so on Windows the key file is judged as the account the service is registered under. */
        if (OperatingSystem.IsWindows() && ApplyValidateConfigAccount(config, registeredServiceAccount) is { } judgedAs)
        {
            output.WriteLine(judgedAs);
        }

        /* #8006: a WARNING line for each check a passwordKey file failed that only warns, then the key's fingerprint, or a warning, not a
           failure: the start refuses such a key without stopping collection.
           The path is resolved as Load resolved it (DARLING_CONFIG, then beside the binary): configPath is null in the usual run, and
           with no path the credentials-directory check the start makes would be skipped. */
        foreach (var line in DarlingPasswordKeySource.DescribeForValidation(config, DarlingConfig.ResolveConfigPath(configPath)))
        {
            output.WriteLine(line);
        }

        /* #11725: the probes below resolve the registry's references as this process, so the host's approved list is loaded first (read as the
           service reads it); an unapproved reference is refused, not resolved as the console administrator. */
        LoadSecretReferenceAllowListForCli(config, configPath, registeredServiceAccount);

        var targets = await ResolveValidationTargetsAsync(config, output, error, cancellationToken);
        if (targets is null)
        {
            return 1;
        }

        await ReportAgentDispatchAsync(config, output, cancellationToken);

        /* #8735: the tokenSignIn lines. An ERROR is a configuration the service refuses to start; only those return 1, and they are
           all new settings, so an upgrade does not start failing a validation. */
        var tokenSignInFailed = false;
        foreach (var finding in TokenSignInFindings(config))
        {
            output.WriteLine(finding);
            tokenSignInFailed |= finding.StartsWith("ERROR:", StringComparison.Ordinal);
        }

        /* #8737: a warning, not an error: personal tokens stay off or are served narrower, and the rest of the service starts as before. */
        foreach (var problem in DarlingPersonalTokenSettings.Problems(config))
        {
            output.WriteLine("WARNING: " + problem);
        }

        /* #6583: a warning, not an error, so a config that works today still starts: the port is ignored for a SQL Server target. */
        foreach (var warning in SqlServerPortAdvice.Warnings(targets))
        {
            output.WriteLine("WARNING: " + warning);
        }

        /* #6265: a warning, not an error, so a setup that started before still starts; the web refuses that token for sign-in. The service
           drops it under tokenSignIn off (no token signs in, so the clash is moot), and so does this. */
        DarlingTokenSignIn.TryParse(config.Web.Network?.Oidc?.TokenSignIn, out var webTokenSignIn);
        if (webTokenSignIn != TokenSignInMode.Off && DarlingAgentDispatchChecks.WebTokenFinding(config) is { } webTokenFinding)
        {
            output.WriteLine("WARNING: " + webTokenFinding);
        }

        /* #6468: no servers yet is a valid start. Say so plainly rather than print "All servers reachable." over an empty list. */
        if (targets.Count == 0)
        {
            output.WriteLine("No monitored servers are configured yet, so there is nothing to test. Add one in the Viewer (Add Server) or with --add-server.");
            return tokenSignInFailed ? 1 : 0;
        }

        output.WriteLine($"Validating connectivity to {CountText.Plural(targets.Count, "server")}...");

        /* #6476: a Windows-authentication server is tested BY THE RUNNING SERVICE when it can be asked, because this process runs as the
           person at the console and the service runs as another account. The store is opened only when such a server is first tested. */
        DarlingServiceConnectionTest.LazyStoreServiceConnectionTester? serviceTester = null;
        if (OperatingSystem.IsWindows()
            && TryBuildStoreConnectionString(config.Postgres, out var testerConnectionString, out _)
            && !string.IsNullOrWhiteSpace(testerConnectionString))
        {
            serviceTester = new DarlingServiceConnectionTest.LazyStoreServiceConnectionTester(testerConnectionString);
        }

        /* #12008: nothing sets the process-wide key in a command line process, so a saved password opens only with the ring read here, once,
           from the key file. A server with no saved password never reads the file. */
        var ring = DarlingCliSealKey.OpenRingForSavedPasswords(targets, config, DarlingConfig.ResolveConfigPath(configPath), null);

        bool allReachable;
        try
        {
            allReachable = await ProbeTargetsAsync(
                targets, output, serviceTester,
                (server, token) => probeAsConsole is null
                    ? DarlingServerConnector.ProbeAsync(server, null, token, runsAsConsoleUser: true, ring: ring)
                    : probeAsConsole(server, ring, token),
                OperatingSystem.IsWindows(), DarlingServiceConnectionTest.ConsoleIdentity(), cancellationToken);
        }
        finally
        {
            if (serviceTester is not null)
            {
                await serviceTester.DisposeAsync();
            }
        }

        output.WriteLine(allReachable
            ? "All servers reachable."
            : "One or more servers failed the connection pre-flight (see above).");
        return allReachable && !tokenSignInFailed ? 0 : 1;
    }

    /// <summary>The <c>web.network.oidc.tokenSignIn</c> lines <c>--validate-config</c> prints (#8735), each starting <c>ERROR:</c>, <c>NOTE:</c> or <c>INFO:</c>.
    /// An <c>ERROR:</c> is a configuration the service refuses to start, worded by <see cref="DarlingWebHostService.TokenSignInStartProblem"/>.
    /// "Exposed" is the service's own verdict, <see cref="DarlingWebHostService.ResolveWebBind"/>.
    /// <paramref name="inContainer"/> is the ambient container marker unless a test passes it. Never holds a token.</summary>
    internal static IReadOnlyList<string> TokenSignInFindings(DarlingConfig config, bool? inContainer = null)
    {
        var findings = new List<string>();
        var network = config.Web.Network;
        if (network?.Oidc is not { } oidc)
        {
            return findings;
        }

        /* The service evaluates tokenSignIn only for a dashboard it starts, so a leftover setting under a disabled dashboard is not a problem.
           web.enabled here is the file's seed: after the first run the store decides, so the line names that. */
        if (!config.Web.Enabled)
        {
            findings.Add(
                "INFO: web.enabled is false in darling.json, which only seeds the dashboard's first run, so web.network.oidc.tokenSignIn is not checked here. "
                + "If the store has the dashboard enabled (--enable-web), set web.enabled to true to check it.");
            return findings;
        }

        var exposed = DarlingWebHostService.ResolveWebBind(config.Web, config.Postgres, inContainer, frontDoor: config.IsFrontDoor).Mode
            == DarlingHostBinding.BindMode.NetworkAndLoopback;
        if (DarlingWebHostService.TokenSignInStartProblem(oidc.TokenSignIn, oidc.IsConfigured, exposed, oidcClientPresent: oidc.IsConfigured) is { } problem)
        {
            findings.Add("ERROR: " + problem);
            return findings;
        }

        DarlingTokenSignIn.TryParse(oidc.TokenSignIn, out var mode);
        if (mode == TokenSignInMode.On)
        {
            return findings;
        }

        findings.Add($"INFO: web.network.oidc.tokenSignIn is '{DarlingTokenSignIn.Word(mode)}'.");
        if (mode == TokenSignInMode.Loopback && exposed)
        {
            findings.Add(
                "NOTE: web.network.oidc.tokenSignIn is 'loopback' and the dashboard is exposed. 'loopback' separates local clients from remote ones "
                + "only when each remote client reaches this service with its own address. A service-mesh sidecar such as Envoy or Linkerd "
                + "connects from loopback and usually sends no X-Forwarded-For, and a request from inside the mesh never carries one, so behind a "
                + "sidecar every client would count as local; use 'off' there. Listing a reverse proxy in web.network.trustedProxies helps only "
                + "when that proxy sends X-Forwarded-For with the client's address on every request.");
        }

        return findings;
    }

    /// <summary>Probes each target and prints its PASS/FAIL line, true only when every one is reachable.
    /// A Windows-authentication target goes through <see cref="DarlingServiceConnectionTest.TestAsync"/>, so the line says whose identity was tested (#6476).</summary>
    internal static async Task<bool> ProbeTargetsAsync(
        IReadOnlyList<MonitoredServer> targets,
        TextWriter output,
        DarlingServiceConnectionTest.IServiceConnectionTester? serviceTester,
        Func<MonitoredServer, CancellationToken, Task<ConnectionProbeResult>> probeAsConsole,
        bool windowsHost,
        string consoleIdentity,
        CancellationToken cancellationToken)
    {
        var allReachable = true;
        var nativeLoadFailureSaid = false;
        foreach (var server in targets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (probe, notes) = await DarlingServiceConnectionTest.TestAsync(
                server, serviceTester, probeAsConsole, consoleIdentity, windowsHost, cancellationToken);
            /* #9674: a failed Strict test says what Strict needs. A probe the service answered already carries the line in its error text. */
            if (!probe.Success && Array.IndexOf(notes, DarlingServiceConnectionTest.TestedByServiceNote) < 0 && DarlingMcpServerAdminTools.StrictHintFor(server, probe) is { } strict)
            {
                probe = probe with { Error = probe.Error + Environment.NewLine + strict };
            }

            if (probe.SqlClientNativeLoadFailed)
            {
                /* #6183: SqlClient's native library did not load, so no SQL Server connection can work from this
                   install. It is one cause for every SQL Server target, so say it once, plainly, and not once per
                   server. A PostgreSQL target does not use that library and is still probed. */
                if (!nativeLoadFailureSaid)
                {
                    nativeLoadFailureSaid = true;
                    output.WriteLine("  [FAIL] " + probe.Error);
                }

                allReachable = false;
                continue;
            }

            output.WriteLine(FormatProbeLine(server.DisplayName, probe));
            foreach (var note in notes)
            {
                output.WriteLine(note);
            }

            if (!probe.Success)
            {
                allReachable = false;
            }
        }

        return allReachable;
    }

    /// <summary>The agent dispatch checks for <c>--validate-config</c> (#6263): investigations on with MCP off, with no usable token, with writes also on,
    /// or with no agent route. Nothing is read or printed when <c>mcp.allowInvestigations</c> is off and <c>mcp.tokens</c> is not set (#6542).
    /// Each finding is a <c>WARNING:</c> or <c>NOTE:</c> line on <paramref name="output"/> and none changes the exit code, so an upgrade does not start failing validation.
    /// The MCP switch and the route count come from the store when it answers, else from the file.</summary>
    internal static async Task ReportAgentDispatchAsync(
        DarlingConfig config, TextWriter output, CancellationToken cancellationToken)
    {
        /* #7735: the named web tokens' findings print whenever web.network.tokens is set, the way the mcp.tokens findings print below.
           Nothing is read from the store for them. Never a token value. */
        foreach (var finding in DarlingWebTokenSet.Check(
            config.Web.Network, DarlingAgentDispatchChecks.ResolveWebToken(config.Web), DarlingAgentDispatchChecks.ResolveAllTokens(config.Mcp),
            DarlingWebTokenSet.ResolveEntry, out _))
        {
            output.WriteLine("WARNING: " + finding);
        }

        if (!config.Mcp.AllowInvestigations && !config.Mcp.HasNamedTokens)
        {
            return;
        }

        var mcpEnabled = config.Mcp.Enabled;
        int? agentRoutes = null;
        if (TryBuildStoreConnectionString(config.Postgres, out var connectionString, out _)
            && !string.IsNullOrWhiteSpace(connectionString))
        {
            var facts = await DarlingAgentDispatchChecks.TryReadStoreFactsAsync(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName),
                cancellationToken);
            /* The store did not answer: the file's switch stands and the route note is skipped. */
            mcpEnabled = facts.McpEnabled ?? mcpEnabled;
            agentRoutes = facts.AgentRoutes;
        }

        var (token, unreadable) = DarlingAgentDispatchChecks.ResolveToken(config.Mcp);
        foreach (var finding in DarlingAgentDispatchChecks.Evaluate(config.Mcp, mcpEnabled, token, unreadable, agentRoutes))
        {
            output.WriteLine(
                (finding.Severity == DarlingAgentDispatchChecks.AgentDispatchSeverity.Warning ? "WARNING: " : "NOTE: ")
                + finding.Message);
        }

        /* #6542: the named tokens' own findings print whenever mcp.tokens is set, whether or not investigations are on. */
        foreach (var finding in DarlingAgentDispatchChecks.NamedTokenFindings(config.Mcp, token, agentRoutes))
        {
            output.WriteLine("WARNING: " + finding);
        }
    }

    /// <summary>The probe target list for <see cref="ValidateConfigAsync"/> (#4214): the store's registry (<c>config_monitored_servers</c>) when the store can be reached,
    /// with a warning per file-only server, else darling.json's own list with a stated reason. Never throws on a store connection failure.
    /// A store SETTING that cannot be used at all (#4744) is printed on <paramref name="error"/> and comes back as null, and the verb exits 1.
    /// <paramref name="wording"/> defaults to <c>--validate-config</c>'s, whose text tests pin.</summary>
    private static async Task<IReadOnlyList<MonitoredServer>?> ResolveValidationTargetsAsync(
        DarlingConfig config, TextWriter output, TextWriter error, CancellationToken cancellationToken,
        RegistryListWording? wording = null)
    {
        wording ??= ValidateConfigRegistryWording;
        var postgres = config.Postgres;
        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return null;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            output.WriteLine($"NOTE: the store's registry is not reachable (no store connection configured), so {wording.WhenFileListIsUsed}");
            return MarkFileReferencesDeclared(config.Servers);
        }

        await using var connection = PostgresTlsChainPolicy.CreateConnection(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            output.WriteLine($"NOTE: the store's registry is not reachable ({ex.Message}), so {wording.WhenFileListIsUsed}");
            return MarkFileReferencesDeclared(config.Servers);
        }

        IReadOnlyList<MonitoredServer> registryServers;
        try
        {
            registryServers = await StoreConfigProvider.ReadMonitoredServersAsync(connection, config, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            output.WriteLine(RegistryReadFailureNote(ex, wording.WhenFileListIsUsed));
            return MarkFileReferencesDeclared(config.Servers);
        }

        /* #5366: the pins that let an old-format saved password open are readable only as the store owner (row security
           hides them from any other role). On a connection that is not the owner those servers cannot be checked, which is
           not the same as their password needing to be entered again, so they are left out and the note says so. */
        if (!await CanReadLegacyPinsAsync(connection, cancellationToken))
        {
            var notChecked = registryServers
                .Where(s => s.RequiresResolvedSecret && DarlingSecrets.IsLegacyDpapi(s.EncryptedPassword) && !s.EncryptedPasswordDeclaredByFile)
                .ToList();
            if (notChecked.Count > 0)
            {
                output.WriteLine(OldFormatPasswordsNotCheckedText(notChecked.Count));
                registryServers = registryServers.Where(s => !notChecked.Contains(s)).ToList();
            }
        }

        var registryNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var server in registryServers)
        {
            if (!string.IsNullOrEmpty(server.Name))
            {
                registryNames.Add(server.Name);
            }
        }

        var fileOnly = config.Servers.Where(s => !registryNames.Contains(s.Name)).Select(s => s.DisplayName).ToList();
        if (fileOnly.Count > 0)
        {
            output.WriteLine(
                $"WARNING: darling.json lists {CountText.Plural(fileOnly.Count, "server")} not in the store's registry (never registered, or since removed): {string.Join(", ", fileOnly)}. "
                + wording.WhenServersAreFileOnly);
        }

        return registryServers;
    }

    /// <summary>The note <c>--validate-config</c> prints when its store connection is not the store owner, so the saved
    /// passwords in the old format of <paramref name="count"/> server(s) were not checked (#5366).</summary>
    internal static string OldFormatPasswordsNotCheckedText(int count) =>
        $"NOTE: this connection is not the store owner, so the saved passwords of {CountText.Plural(count, "server")} "
        + $"in the old format could not be checked and {(count == 1 ? "that server was" : "those servers were")} not tested. Run the verb with the service's own store connection to check {(count == 1 ? "it" : "them")}.";

    /// <summary>True when this session may read the pins that old-format saved passwords are matched to: it is the owner of the
    /// pin table, or the store has no such table yet. Never throws for a store answer.</summary>
    internal static async Task<bool> CanReadLegacyPinsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = new NpgsqlCommand(
                "SELECT pg_has_role(session_user, c.relowner, 'MEMBER') FROM pg_catalog.pg_class c " +
                "WHERE c.oid = pg_catalog.to_regclass('config.legacy_secret_pin')", connection)
            { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
            var answer = await command.ExecuteScalarAsync(cancellationToken);
            return answer is null or DBNull || (answer is bool owner && owner);
        }
        catch (PostgresException)
        {
            return false;
        }
    }

    /// <summary>#9695: the note printed when the store's registry cannot be read. A store never started has no registry table yet (42P01),
    /// which is a state and not a failure, so it gets one plain sentence. Any other fault keeps its own text.</summary>
    internal static string RegistryReadFailureNote(Exception ex, string whenFileListIsUsed)
        => ex is PostgresException { SqlState: PostgresErrorCodes.UndefinedTable }
            ? $"NOTE: the store has no server registry yet, so {whenFileListIsUsed}"
            : $"NOTE: could not read the store's registry ({ex.Message}), so {whenFileListIsUsed}";

    /// <summary>What <see cref="ResolveValidationTargetsAsync"/> tells the operator about the list it settled on, worded for the
    /// verb that asked: <see cref="WhenFileListIsUsed"/> finishes "so ..." when the store's registry cannot be read and
    /// darling.json's own list stands in, and <see cref="WhenServersAreFileOnly"/> finishes the warning about servers only the
    /// file lists (#4732).</summary>
    private sealed record RegistryListWording(string WhenFileListIsUsed, string WhenServersAreFileOnly);

    /// <summary><c>--validate-config</c>'s wording. Tests pin the "validating darling.json's own server list instead" text, so it
    /// stays as it was.</summary>
    private static readonly RegistryListWording ValidateConfigRegistryWording = new(
        "validating darling.json's own server list instead.",
        "They are not part of this validation — the store governs which servers actually run.");

    /// <summary><c>--drop-xe-sessions</c>'s wording: it matches the typed name against the list, and validates nothing.</summary>
    private static readonly RegistryListWording DropXeSessionsRegistryWording = new(
        "matching the server name against darling.json's own server list instead.",
        "They are not matched against the server name you typed; the store governs which servers actually run.");

    /// <summary>The one place a CLI verb turns darling.json's <c>postgres</c> section into the store connection string (#4744).
    /// An unreadable managed credential or an unparseable bring-your-own string is caught here: a verb prints <paramref name="unusable"/> and exits with its own code.
    /// A <c>true</c> return means nothing threw and the string may still be blank. A non-blank string is proved by building it the way the verb will,
    /// repeated here because the connection census tests want the pin and the name on that call.
    /// <paramref name="ensureStoreSearchPath"/> (#6630) gives a bring-your-own string the worker's search path BEFORE the proof.</summary>
    private static bool TryBuildStoreConnectionString(
        PostgresConfig? postgres, out string? connectionString, out string? unusable, bool ensureStoreSearchPath = true)
    {
        connectionString = null;
        unusable = null;
        var readingCredential = false;
        try
        {
            if (postgres is null)
            {
                return true;
            }

            var managedCredential = false;
            if (postgres.Managed && OperatingSystem.IsWindows())
            {
                managedCredential = true;
                readingCredential = true;
                connectionString = DarlingManagedPostgres.TryBuildConnectionStringFromStoredCredential(postgres);
                readingCredential = false;
            }
            else
            {
                connectionString = postgres.ConnectionString;
            }

            if (string.IsNullOrWhiteSpace(connectionString))
            {
                return true;
            }

            if (ensureStoreSearchPath && !managedCredential)
            {
                connectionString = DarlingStoreConnection.EnsureStoreSearchPath(connectionString);
            }

            using var proof = PostgresTlsChainPolicy.CreateConnection(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            connectionString = null;

            /* A managed store has no connection string setting to blame: what failed is its stored credential (#4744),
               and a DPAPI failure gets the store credential's own explanation instead of the raw
               CryptographicException text. The IsWindows call repeats what readingCredential already implies, for the
               platform analyzer, which cannot follow a bool.

               Anything else is the connection string failing to parse, and Npgsql's message for that can quote part of
               the string (a password with an unquoted ';' makes the text after it the "keyword"), so the text printed
               is DarlingStoreConnection.DescribeParseFailure's and never the exception's own message. */
            unusable = readingCredential && OperatingSystem.IsWindows()
                ? "The stored store credential could not be read: " + StoreCredentialFailureDetail(ex)
                : "postgres.connectionString could not be used: " + DarlingStoreConnection.DescribeParseFailure(ex);
            return false;
        }
    }

    /// <summary>The platform decision for the store verbs that open the store with the owner credential
    /// (<c>--backfill-rollups</c>, <c>--collapse-legacy-slices</c>, <c>--recompress-plan-dim</c>, #6071).
    /// Windows is needed only for a MANAGED store, whose credential is DPAPI-protected. A bring-your-own store connects with <c>postgres.connectionString</c> anywhere.
    /// Returns null when the verb may run, else the refusal text. Pure, because <see cref="OperatingSystem.IsWindows"/> cannot be faked in a test.</summary>
    internal static string? ManagedStoreCredentialRefusal(string verb, bool isWindows, bool managedStore) =>
        managedStore && !isWindows
            ? $"{verb} cannot run on this host: a managed Postgres store keeps its credential in DPAPI, which only Windows can read. "
                + "Run it on the Windows host the service runs on, or, for a store you run yourself, set postgres.connectionString "
                + "(and managed to false). A bring-your-own store works on any platform."
            : null;

    /// <summary>Why a managed store's credential could not be read (#4744). A Windows Data Protection failure gets
    /// <see cref="DarlingSecrets.DescribeStoreCredentialDecryptFailure"/>'s explanation, not <c>CryptographicException</c>'s "Key not valid for use in specified state"
    /// (which reads as a rejected login) and not <see cref="DarlingSecrets.DescribeDecryptFailure"/>'s remedies, which are for a monitored server's password.
    /// Anything else keeps its own message.</summary>
    [SupportedOSPlatform("windows")]
    private static string StoreCredentialFailureDetail(Exception ex) =>
        ex is CryptographicException
            ? DarlingSecrets.DescribeStoreCredentialDecryptFailure(DarlingManagedPostgres.CredentialFileName)
            : ex.Message;

    /// <summary>Exit codes <see cref="DiagnosticsBundleAsync"/> returns.</summary>
    public static class DiagnosticsBundleExitCode
    {
        /// <summary>The bundle was written and every section was read.</summary>
        public const int Ok = 0;

        /// <summary>Bad arguments, a config that does not parse or validate, an unusable connection string, or an unknown --server. No file.</summary>
        public const int ConfigError = 1;

        /// <summary>The store could not be opened. A reduced bundle IS written.</summary>
        public const int StoreUnreachable = 2;

        /// <summary>The bundle was written, but one or more sections failed; the manifest lists which.</summary>
        public const int PartialBundle = 3;

        /// <summary>The path is not writable, the file exists without --force, or the size cap could not be met. No file.</summary>
        public const int OutputError = 4;

        /// <summary>The verifier still found a known name or secret after aliasing. No file.</summary>
        public const int LeakGuard = 5;
    }

    /// <summary><c>--diagnostics-bundle</c> (#5097): writes one aliased JSON file a user can attach to a bug report. Reads only.
    /// An unreachable store still writes a reduced bundle and exits 2. A verifier hit exits 5 and writes nothing. See <see cref="DiagnosticsBundle"/>.</summary>
    public static async Task<int> DiagnosticsBundleAsync(
        string[] args, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var (options, parseError) = DiagnosticsBundle.ParseArgs(args);
        if (options is null)
        {
            error.WriteLine(parseError);
            error.WriteLine("Usage: --diagnostics-bundle <path> [--hours N] [--server <name>] [--log-dir <dir>] [--config <path>] [--alias-map <path>] [--include-log-text] [--force]");
            return DiagnosticsBundleExitCode.ConfigError;
        }

        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(options.ConfigPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return DiagnosticsBundleExitCode.ConfigError;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return DiagnosticsBundleExitCode.ConfigError;
        }

        var problems = config.Validate();
        if (problems.Count > 0)
        {
            error.WriteLine("Configuration is invalid:");
            foreach (var problem in problems)
            {
                error.WriteLine("  - " + problem);
            }

            return DiagnosticsBundleExitCode.ConfigError;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable, ensureStoreSearchPath: true))
        {
            error.WriteLine(unusable);
            return DiagnosticsBundleExitCode.ConfigError;
        }

        var mapProblem = DiagnosticsBundle.CheckAliasMap(options);
        if (mapProblem is not null)
        {
            error.WriteLine(mapProblem);
            return DiagnosticsBundleExitCode.ConfigError;
        }

        var outputProblem = DiagnosticsBundle.CheckOutput(options);
        if (outputProblem is not null)
        {
            error.WriteLine(outputProblem);
            return DiagnosticsBundleExitCode.OutputError;
        }

        NpgsqlDataSource? dataSource = null;
        Exception? storeError = null;
        string? storeReason = null;
        IReadOnlyList<string> connectNotes = Array.Empty<string>();
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            storeReason = DiagnosticsBundle.MissingConnectionReason(postgres);
        }
        else
        {
            /* One try at one port. A managed store on Windows is also located from its own data directory when this
               try is refused (#6217): see DiagnosticsBundleStoreLocator. */
            async Task<NpgsqlDataSource> OpenStoreAsync(int port, CancellationToken token)
            {
                var attemptString = port == postgres.Port ? connectionString : DiagnosticsBundleStoreLocator.WithPort(connectionString, port);
                NpgsqlDataSource? opened = null;
                try
                {
                    opened = PostgresTlsChainPolicy.CreateDataSource(
                        DarlingStoreConnection.PinSessionTimeZoneUtc(
                            DarlingStoreConnection.WithApplicationName(attemptString, DarlingManagedPostgres.CliApplicationName)));
                    using var probeBudget = CancellationTokenSource.CreateLinkedTokenSource(token);
                    probeBudget.CancelAfter(TimeSpan.FromSeconds(ServiceCommandDeadlines.CliStoreReadSeconds * 2));
                    await using var probe = await opened.OpenConnectionAsync(probeBudget.Token);
                    return opened;
                }
                catch
                {
                    if (opened is not null)
                    {
                        await opened.DisposeAsync();
                    }

                    throw;
                }
            }

            try
            {
                if (postgres.Managed && OperatingSystem.IsWindows())
                {
                    var connected = await DiagnosticsBundleStoreLocator.ConnectAsync(
                        DarlingManagedPostgres.ResolveDataDirectory(postgres), postgres.Port, OpenStoreAsync,
                        TimeSpan.FromSeconds(ServiceCommandDeadlines.CliStoreReadSeconds * 2), TimeSpan.FromSeconds(1), cancellationToken);
                    dataSource = connected.DataSource;
                    storeError = connected.Error;
                    storeReason = connected.Reason;
                    connectNotes = connected.Notes;
                }
                else
                {
                    dataSource = await OpenStoreAsync(postgres.Port, cancellationToken);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                storeError = ex;
            }
        }

        DiagnosticsBundleRunner.Outcome outcome;
        try
        {
            /* #5366: sealed webhook values are opened with the key file read only, so the hosts they hold are aliased. */
            var keyRing = DarlingCliSealKey.TryOpenFileRing(config, DarlingConfig.ResolveConfigPath(options.ConfigPath), null);
            outcome = await DiagnosticsBundleRunner.BuildAsync(
                options, config, connectionString, dataSource, storeError, storeReason, cancellationToken, keyRing: keyRing, connectNotes: connectNotes);
        }
        finally
        {
            if (dataSource is not null)
            {
                await dataSource.DisposeAsync();
            }
        }

        foreach (var warning in outcome.Warnings ?? Array.Empty<string>())
        {
            error.WriteLine("WARNING: " + warning);
        }

        if (outcome.Text is null)
        {
            error.WriteLine(outcome.Message);
            foreach (var leak in outcome.Leaks.Distinct())
            {
                error.WriteLine($"  blocked: {leak.Class} found in section '{leak.Section}', field '{leak.Field}'.");
            }

            error.WriteLine("Nothing was written.");
            return outcome.ExitCode;
        }

        var writeProblem = DiagnosticsBundle.WriteAtomically(options.OutputPath, outcome.Text, options.Force);
        if (writeProblem is not null)
        {
            error.WriteLine(writeProblem);
            return DiagnosticsBundleExitCode.OutputError;
        }

        if (options.AliasMapPath is not null)
        {
            try
            {
                var lines = new List<string> { DiagnosticsBundle.AliasMapWarning };
                lines.AddRange(outcome.Aliaser.AliasMapLines());
                /* The same writer as the bundle: a random temp name created with CreateNew, then moved, so a planted link is replaced and never written through. */
                var mapProblem2 = DiagnosticsBundle.WriteAtomically(options.AliasMapPath, string.Join(Environment.NewLine, lines) + Environment.NewLine, options.Force, restricted: true);
                if (mapProblem2 is null)
                {
                    output.WriteLine("Alias map written (DO NOT ATTACH it): " + options.AliasMapPath);
                }
                else
                {
                    error.WriteLine("Could not write the alias map; the bundle itself was written.");
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                error.WriteLine("Could not write the alias map (" + ex.GetType().Name + "); the bundle itself was written.");
            }
        }

        output.WriteLine($"Wrote {outcome.Text.Length:N0} characters to {options.OutputPath}. Open it and check it before you attach it.");
        return outcome.ExitCode;
    }

    /// <summary>Exit codes <see cref="CheckSettingsAsync"/> returns — separate codes for a config problem, an
    /// unreachable store, and a settings result that needs attention, so a caller can tell them apart (#4214's
    /// ruling 7) instead of collapsing every failure into a bare non-zero.</summary>
    public static class CheckSettingsExitCode
    {
        public const int Ok = 0;
        public const int ConfigError = 1;
        public const int StoreUnreachable = 2;
        public const int StaleSettings = 3;
    }

    /// <summary><c>--check-settings</c> (#4214): prints the store host profile and a verdict per sizing-relevant setting (text, or <c>--json</c>).
    /// Exits <see cref="CheckSettingsExitCode.StaleSettings"/> when any verdict is <c>stale-after-hardware-change</c>, so an install or upgrade script can gate on it.
    /// A config parse error and an unreachable store each get their own exit code.</summary>
    public static async Task<int> CheckSettingsAsync(
        string? configPath, bool json, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return CheckSettingsExitCode.ConfigError;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return CheckSettingsExitCode.ConfigError;
        }

        var problems = config.Validate();
        if (problems.Count > 0)
        {
            error.WriteLine("Configuration is invalid:");
            foreach (var problem in problems)
            {
                error.WriteLine("  - " + problem);
            }

            return CheckSettingsExitCode.ConfigError;
        }

        /* A managed credential file that cannot be read or unprotected, and a connection string Npgsql cannot parse
           (sslmode=NotARealSslMode, say), are problems with the setup: not a crash and not an unreachable store, so
           they exit with the config code. */
        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return CheckSettingsExitCode.ConfigError;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to check.");
            return CheckSettingsExitCode.StoreUnreachable;
        }

        await using var connection = PostgresTlsChainPolicy.CreateConnection(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not connect to the store: {ex.Message}");
            return CheckSettingsExitCode.StoreUnreachable;
        }

        HostProfile profile;
        try
        {
            profile = await DarlingStoreHostProfile.GatherAsync(postgres, connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not read the store host profile: {ex.Message}");
            return CheckSettingsExitCode.StoreUnreachable;
        }

        output.WriteLine(json ? DarlingStoreHostProfile.FormatProfileJson(profile) : DarlingStoreHostProfile.FormatProfileText(profile));

        /* #4215: every reader reads the stored rows, --check-settings included, which is why this
           prints computed_at rather than a fresh recomputation the mcp/viewer roles could never produce
           themselves (no file access, no pg_file_settings visibility). BYO stores never populate the table. */
        if (postgres.Managed)
        {
            var stored = await DarlingStoreHostProfile.ReadStoredManagedConfVerdictsAsync(connection, cancellationToken);
            output.WriteLine();
            output.WriteLine(json
                ? DarlingStoreHostProfile.FormatStoredVerdictsJson(stored)
                : DarlingStoreHostProfile.FormatStoredVerdictsText(stored));
        }

        return profile.Settings.Any(s => s.Verdict == HostSettingVerdict.StaleAfterHardwareChange)
            ? CheckSettingsExitCode.StaleSettings
            : CheckSettingsExitCode.Ok;
    }
}
