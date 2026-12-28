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
    /* ================================================================================================
       --configure-network: the interactive opt-in exposure wizard (#1561).

       Design invariants (the whole reason this is safe):
         - Validation is DELEGATED. Every candidate value is checked by building the SAME config object
           the service reads and running the SAME resolver it fail-closes on (the store's
           DarlingManagedPostgres.ResolveNetworkExposure, the MCP host's DarlingMcpHostService.ResolveMcpBind,
           the web host's DarlingWebHostService.ResolveWebBind).
           The wizard never re-implements CIDR / family / role / token rules — it re-prompts with the
           resolver's own degrade reason, so the wizard can never write what the service would reject.
         - The edit is comment-preserving TEXT SURGERY (DarlingNetworkConfigEditor) — the sample's
           heavily-commented documentation survives verbatim.
         - Nothing is written until the new text passes DarlingConfig.Parse AND the resolver re-check on
           the REPARSED result, and only then behind a timestamped backup. An edit never leaves an
           unparseable or fail-closed darling.json.
         - The MCP bearer / web access tokens are generated + DPAPI-protected; each plaintext is printed to
           STDOUT exactly once with the save-this warning on STDERR (the --print-viewer-connection
           secret-split posture).
         - mcp.enabled / mcp.port are control-plane after the first run (the Viewer's Settings toggle owns
           them live), so the wizard WARNS and points at Settings — it never edits them. The network block
           it writes is deliberately file-defined + restart-only.
       ================================================================================================ */

    internal const string ServiceName = "PerformanceMonitor Darling";

    /// <summary>Interactive wizard for the opt-in store, MCP and web-dashboard LAN exposure. Writes a comment-preserving, resolver-validated edit to darling.json behind a timestamped backup.
    /// Managed mode and Windows only (it generates a DPAPI-protected token and controls the Windows service).
    /// <paramref name="input"/> lets tests drive the flow with a <see cref="StringReader"/>.
    /// Returns 0 on a completed run (including a clean quit), 1 on a load, parse or write error or a BYO refusal.</summary>
    [SupportedOSPlatform("windows")]
    public static async Task<int> ConfigureNetworkAsync(
        string? configPath, TextReader input, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var resolvedPath = DarlingConfig.ResolveConfigPath(configPath);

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

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        string originalText;
        try
        {
            originalText = await File.ReadAllTextAsync(resolvedPath, cancellationToken);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not read {resolvedPath}: {ex.Message}");
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — opt-in network exposure wizard (--configure-network)");
        output.WriteLine($"Config: {resolvedPath}");
        output.WriteLine();

        /* Current verdicts, straight from the resolvers the running service uses — so the operator sees the
           service's own truth (including any fail-closed degrade), not the wizard's guess. */
        var (storeCertPath, storeKeyPath) = ResolveStoreCertPaths(postgres);
        var storeNow = DarlingManagedPostgres.ResolveNetworkExposure(postgres.Network, storeCertPath, storeKeyPath);
        var mcpNow = DarlingMcpHostService.ResolveMcpBind(config.Mcp, postgres, frontDoor: config.IsFrontDoor);
        var mcpNowExposed = mcpNow.Mode == DarlingMcpHostService.McpBindMode.NetworkAndLoopback;
        var mcpNowDegrade =
            mcpNow.Reason is DarlingMcpHostService.McpBindReason.NetworkExposed or DarlingMcpHostService.McpBindReason.LoopbackByDefault
                ? null
                : McpDegradeText(mcpNow.Reason, config.Mcp);
        var webNow = DarlingWebHostService.ResolveWebBind(config.Web, postgres, frontDoor: config.IsFrontDoor);
        var webNowExposed = webNow.Mode == DarlingHostBinding.BindMode.NetworkAndLoopback;
        var webNowDegrade =
            webNow.Reason is DarlingHostBinding.BindReason.NetworkExposed or DarlingHostBinding.BindReason.LoopbackByDefault
                ? null
                : WebDegradeText(webNow.Reason, config.Web);

        output.WriteLine("Current exposure:");
        output.WriteLine(DarlingNetworkConfigEditor.FormatExposureState(
            "Store", storeNow.Exposed, storeNow.ListenIp, storeNow.Cidr,
            storeNow.Roles is null ? null : string.Join(", ", storeNow.Roles), storeNow.DegradeReason));
        output.WriteLine(DarlingNetworkConfigEditor.FormatExposureState(
            "MCP  ", mcpNowExposed, config.Mcp.Network?.Listen, config.Mcp.Network?.AllowFrom, null, mcpNowDegrade));

        /* #5288: the MCP twin of the dashboard's TLS line below, printed directly under the MCP line it
           belongs to, with the same rule: only when exposed, because TLS means nothing on a loopback-only
           endpoint. Both lines come from DescribeExposureTls, so the two cannot drift. */
        if (mcpNowExposed)
        {
            output.WriteLine(DescribeExposureTls(
                config.Mcp.Network?.Tls, "mcp", "MCP server", "the bearer token and every tool result cross the segment in the clear"));
        }

        output.WriteLine(DarlingNetworkConfigEditor.FormatExposureState(
            "Web  ", webNowExposed, config.Web.Network?.Listen, config.Web.Network?.AllowFrom, null, webNowDegrade));

        /* #2562: whether the exposed dashboard is ENCRYPTED belongs in the exposure summary — this verb is
           what an operator runs to answer "what is open", and "open on the LAN" reads very differently with
           and without TLS. Only when exposed: TLS is meaningless on a loopback-only dashboard, and a line
           saying "OFF" there would be a warning about nothing. The wizard does not PROMPT for a certificate
           (web.network.tls is file-defined and restart-only, like the rest of the block); it reports it. */
        if (webNowExposed)
        {
            output.WriteLine(DescribeExposureTls(
                config.Web.Network?.Tls, "web", "dashboard", "the access token and its session cookie cross the segment in the clear"));
        }

        output.WriteLine($"  Service: {await DescribeServiceStateAsync(cancellationToken)}");
        output.WriteLine();

        /* BYO guard — the wizard writes the bundled store's exposure (same refusal shape as PrintViewerConnectionAsync). */
        if (!postgres.Managed)
        {
            output.WriteLine("The wizard configures network exposure for the bundled store only.");
            output.WriteLine("This darling.json uses bring-your-own PostgreSQL (postgres.connectionString). Your own PostgreSQL governs the");
            output.WriteLine("store's exposure, and the wizard cannot open the MCP or web endpoints here. To expose one by hand, set its");
            output.WriteLine("network block (listen, allowFrom and a token) in darling.json, and set postgres.mcpConnectionString or");
            output.WriteLine("postgres.webConnectionString to a login other than the owner's: the mcp or web role that");
            output.WriteLine("provision-roles.sql creates. Without that login the endpoint stays on loopback.");

            /* The store's own postgres.network block is ignored here, and the mcp and web exposure keys are the ones this verb removes. */
            var hasBlocks = (postgres.Network?.IsConfigured ?? false)
                || !string.IsNullOrWhiteSpace(config.Mcp.Network?.Listen) || !string.IsNullOrWhiteSpace(config.Mcp.Network?.AllowFrom)
                || !string.IsNullOrWhiteSpace(config.Web.Network?.Listen) || !string.IsNullOrWhiteSpace(config.Web.Network?.AllowFrom);
            if (hasBlocks && AskYesNo(input, output, "Network exposure is set in darling.json (the postgres.network block is ignored in this mode). Remove it, so the MCP and web endpoints go back to loopback?", defaultYes: false))
            {
                return await DisableExposureAsync(resolvedPath, originalText, input, output, error, cancellationToken);
            }

            return 1;
        }

        /* Surface selection — one surface, a comma combination (e.g. "1,3"), all three, or disable. */
        output.WriteLine("What would you like to configure?");
        output.WriteLine("  [1] Store   — a remote Viewer over TLS (verify-full)");
        output.WriteLine("  [2] MCP     — a LAN assistant/client behind a bearer token");
        output.WriteLine("  [3] Web     — the browser dashboard behind a token->cookie login");
        output.WriteLine("  [4] All     — every surface above (or pick a combination, e.g. 1,3)");
        output.WriteLine("  [5] Disable — remove all exposure (back to loopback-only)");
        output.WriteLine("  [q] Quit without changes");
        var choice = Prompt(input, output, "Choice", "q");

        /* #2097: null is EOF — a NON-INTERACTIVE host, not a human pressing q. Saying "No changes made."
           there reads as the wizard shrugging for no reason; name the actual cause on stdout and exit
           nonzero so scripts notice. An empty line or explicit q remains the deliberate quit. */
        if (choice is null)
        {
            WriteNonInteractiveGuidance(output);
            return 1;
        }

        if (choice.Length == 0 || string.Equals(choice, "q", StringComparison.OrdinalIgnoreCase))
        {
            output.WriteLine("No changes made.");
            return 0;
        }

        if (choice == "5")
        {
            return await DisableExposureAsync(resolvedPath, originalText, input, output, error, cancellationToken);
        }

        if (!TryParseSurfaceChoice(choice, out var doStore, out var doMcp, out var doWeb))
        {
            output.WriteLine("Unrecognized choice; no changes made.");
            return 0;
        }

        /* Gather all inputs (delegated validation) BEFORE writing anything, so a cancel leaves the file
           untouched and a multi-surface run is all-or-nothing. */
        (string Listen, string AllowFrom, string Role)? store = null;
        if (doStore)
        {
            output.WriteLine();
            output.WriteLine("== Store exposure ==");
            store = GatherStoreInputs(input, output, error, storeCertPath, storeKeyPath);
            if (store is null)
            {
                return 1;
            }
        }

        (string Listen, string AllowFrom, string? EncryptedToken, string? PlainToken, string? GeneratedPlain)? mcp = null;
        if (doMcp)
        {
            output.WriteLine();
            output.WriteLine("== MCP exposure ==");
            /* #2389: unconditional, and about the PRECEDENCE rather than the file value. This used to print
               only when mcp.enabled was FALSE in the file, which is exactly backwards — a file that says true
               while config_service.mcp_enabled says false is the combination that misleads, and it printed
               nothing there. The wizard holds no store connection, so it cannot report the effective value;
               what it can do honestly is say which plane decides and where the file value stops mattering. */
            output.WriteLine($"NOTE: darling.json has mcp.enabled = {(config.Mcp.Enabled ? "true" : "false")}, but after the first run that is only");
            output.WriteLine("      the SEED — config.config_service.mcp_enabled decides whether the endpoint actually runs, and");
            output.WriteLine("      this wizard neither reads nor writes it. It writes the network block only (which IS file-only");
            output.WriteLine("      and restart-only); use --enable-mcp / --disable-mcp or the Viewer's Settings to turn MCP on.");

            mcp = GatherMcpInputs(input, output, error, config.Mcp);
            if (mcp is null)
            {
                return 1;
            }
        }

        (string Listen, string AllowFrom, string? EncryptedToken, string? PlainToken, string? GeneratedPlain)? web = null;
        if (doWeb)
        {
            output.WriteLine();
            output.WriteLine("== Web dashboard exposure ==");
            /* #2389: the MCP note's twin — unconditional, and about which plane decides. */
            output.WriteLine($"NOTE: darling.json has web.enabled = {(config.Web.Enabled ? "true" : "false")}, but after the first run that is only");
            output.WriteLine("      the SEED — config.config_service.web_enabled decides whether the dashboard actually runs, and");
            output.WriteLine("      this wizard neither reads nor writes it. It writes the network block only (which IS file-only");
            output.WriteLine("      and restart-only); use --enable-web / --disable-web or the Viewer's Settings to turn it on.");

            web = GatherWebInputs(input, output, error, config.Web);
            if (web is null)
            {
                return 1;
            }
        }

        /* Build the edit through the comment-preserving surgeon. */
        var newText = originalText;

        /* #4743: replacing a live network block keeps every member the wizard does not ask about (the web
           block's tls and oidc among them); the paths of what was kept are collected here and named after
           the write, so a refusal below never claims anything was kept. */
        var kept = new List<string>();
        if (store is not null)
        {
            newText = DarlingNetworkConfigEditor.UpsertNetworkBlock(
                newText, "postgres",
                DarlingNetworkConfigEditor.BuildStoreNetworkBlock(store.Value.Listen, store.Value.AllowFrom, store.Value.Role),
                DarlingNetworkConfigEditor.StoreNetworkOwnedKeys, out var keptStore);
            kept.AddRange(keptStore.Select(key => $"postgres.network.{key}"));
        }

        if (mcp is not null)
        {
            newText = DarlingNetworkConfigEditor.UpsertNetworkBlock(
                newText, "mcp",
                DarlingNetworkConfigEditor.BuildMcpNetworkBlock(mcp.Value.Listen, mcp.Value.AllowFrom, mcp.Value.EncryptedToken, mcp.Value.PlainToken),
                DarlingNetworkConfigEditor.McpNetworkOwnedKeys, out var keptMcp);
            kept.AddRange(keptMcp.Select(key => $"mcp.network.{key}"));
        }

        if (web is not null)
        {
            newText = DarlingNetworkConfigEditor.UpsertNetworkBlock(
                newText, "web",
                DarlingNetworkConfigEditor.BuildWebNetworkBlock(web.Value.Listen, web.Value.AllowFrom, web.Value.EncryptedToken, web.Value.PlainToken),
                DarlingNetworkConfigEditor.WebNetworkOwnedKeys, out var keptWeb);
            kept.AddRange(keptWeb.Select(key => $"web.network.{key}"));
        }

        /* Guard 1: the edited text must PARSE (comments/trailing-commas tolerated). */
        DarlingConfig reparsed;
        try
        {
            reparsed = DarlingConfig.Parse(newText);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Internal error: the edited darling.json did not parse ({ex.Message}). No changes were written.");
            return 1;
        }

        /* Guard 2: the resolvers must ACCEPT the reparsed result — never write a file the service would
           fail-close on. This is the same delegation the input loop used, re-run on the FINAL text. */
        if (store is not null)
        {
            var check = DarlingManagedPostgres.ResolveNetworkExposure(reparsed.Postgres.Network, storeCertPath, storeKeyPath);
            if (!check.Exposed)
            {
                error.WriteLine($"Internal error: the store block would fail-close ({check.DegradeReason}). No changes were written.");
                return 1;
            }
        }

        if (mcp is not null)
        {
            var check = DarlingMcpHostService.ResolveMcpBind(reparsed.Mcp, reparsed.Postgres, frontDoor: reparsed.IsFrontDoor);
            if (check.Mode != DarlingMcpHostService.McpBindMode.NetworkAndLoopback)
            {
                error.WriteLine($"Internal error: the MCP block would fail-close ({McpDegradeText(check.Reason, reparsed.Mcp)}). No changes were written.");
                return 1;
            }
        }

        if (web is not null)
        {
            var check = DarlingWebHostService.ResolveWebBind(reparsed.Web, reparsed.Postgres, frontDoor: reparsed.IsFrontDoor);
            if (check.Mode != DarlingHostBinding.BindMode.NetworkAndLoopback)
            {
                error.WriteLine($"Internal error: the web block would fail-close ({WebDegradeText(check.Reason, reparsed.Web)}). No changes were written.");
                return 1;
            }
        }

        /* Only now: timestamped backup + write. */
        if (!await WriteWithBackupAsync(resolvedPath, newText, output, error, cancellationToken))
        {
            return 1;
        }

        /* #4743: one line naming what the rebuilt blocks kept; nothing at all when nothing was kept. */
        var keptLine = DarlingNetworkConfigEditor.FormatKeptLine(kept);
        if (keptLine is not null)
        {
            output.WriteLine(keptLine);
        }

        /* The generated token plaintexts — STDOUT exactly once each; the save-this warning on STDERR so a
           STDOUT redirect keeps the token without swallowing the warning (MCP first, then web, so a
           two-token capture is unambiguous by order). */
        if (mcp is not null && mcp.Value.GeneratedPlain is not null)
        {
            error.WriteLine();
            error.WriteLine("SAVE THIS NOW — your new MCP bearer token is shown ONCE (darling.json stores only its DPAPI blob).");
            error.WriteLine("Every MCP client sends it as the header:  Authorization: Bearer <token>");
            output.WriteLine(mcp.Value.GeneratedPlain);
        }

        if (web is not null && web.Value.GeneratedPlain is not null)
        {
            error.WriteLine();
            error.WriteLine("SAVE THIS NOW — your new web dashboard access token is shown ONCE (darling.json stores only its DPAPI blob).");
            error.WriteLine("A remote browser pastes it into the sign-in form once and gets a session cookie back.");
            output.WriteLine(web.Value.GeneratedPlain);
        }

        PrintNextSteps(
            output,
            store is not null, postgres.Port, store?.AllowFrom,
            mcp is not null, config.Mcp.Port, mcp?.AllowFrom, config.Mcp.Enabled,
            web is not null, config.Web.Port, web?.AllowFrom, config.Web.Enabled, web?.Listen,
            reparsed.Web.Network?.Tls);

        await OfferRestartAsync(input, output, error, cancellationToken);
        return 0;
    }

    /// <summary>Parses the surface choice: "1", "2", "3" (store, MCP, web), "4" for all, or a comma list like "1,3".
    /// STRICT: every token must be a known digit, so a typo ("1,shop") rejects the whole input instead of silently configuring a subset. Pure.</summary>
    internal static bool TryParseSurfaceChoice(string choice, out bool doStore, out bool doMcp, out bool doWeb)
    {
        doStore = false;
        doMcp = false;
        doWeb = false;

        foreach (var raw in choice.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
        {
            switch (raw)
            {
                case "1": doStore = true; break;
                case "2": doMcp = true; break;
                case "3": doWeb = true; break;
                case "4": doStore = true; doMcp = true; doWeb = true; break;
                default:
                    doStore = false;
                    doMcp = false;
                    doWeb = false;
                    return false;
            }
        }

        return doStore || doMcp || doWeb;
    }

    /// <summary>The store's generated TLS cert and key paths, passed to <c>ResolveNetworkExposure</c> so the whitespace-in-path degrade
    /// (the pg_ctl -o override cannot pass a spaced path to postgres) is caught before the write, as the service would. Mirrors <see cref="PrintViewerConnectionAsync"/>.</summary>
    [SupportedOSPlatform("windows")]
    private static (string CertPath, string KeyPath) ResolveStoreCertPaths(PostgresConfig postgres)
    {
        var dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(postgres);
        var credentialDirectory = Path.GetDirectoryName(DarlingManagedPostgres.ViewerCredentialPathFor(dataDirectory))!;
        return (
            Path.Combine(credentialDirectory, DarlingManagedPostgres.ServerCertFileName),
            Path.Combine(credentialDirectory, DarlingManagedPostgres.ServerKeyFileName));
    }

    /// <summary>Best-effort Windows-service status line via Get-Service; never throws (falls back to a plain note).</summary>
    [SupportedOSPlatform("windows")]
    internal static async Task<string> DescribeServiceStateAsync(CancellationToken cancellationToken)
    {
        try
        {
            var (exitCode, psOutput) = await DarlingManagedPostgres.RunPowerShellAsync(
                $"(Get-Service -Name '{ServiceName}' -ErrorAction SilentlyContinue).Status", cancellationToken);
            var status = psOutput.Trim();
            return exitCode == 0 && status.Length > 0 ? status : "not installed (or status unavailable)";
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception)
        {
            return "status unavailable";
        }
    }

    /// <summary>The machine's non-loopback IPv4 unicast addresses (interface name + address). Impure (queries the OS); the pure menu formatter takes its output.</summary>
    private static List<(string Name, string Address)> EnumerateLocalIPv4()
    {
        var addresses = new List<(string Name, string Address)>();
        foreach (var nic in NetworkInterface.GetAllNetworkInterfaces())
        {
            if (nic.OperationalStatus != OperationalStatus.Up || nic.NetworkInterfaceType == NetworkInterfaceType.Loopback)
            {
                continue;
            }

            foreach (var unicast in nic.GetIPProperties().UnicastAddresses)
            {
                if (unicast.Address.AddressFamily != AddressFamily.InterNetwork)
                {
                    continue;
                }

                var ip = unicast.Address.ToString();
                if (!ip.StartsWith("127.", StringComparison.Ordinal))
                {
                    addresses.Add((nic.Name, ip));
                }
            }
        }

        return addresses;
    }

    /// <summary>Prompts for the bind IP: pick a listed adapter, choose 0.0.0.0, or type any IP (the resolver validates it). Returns null on EOF/cancel.</summary>
    private static string? SelectListenAddress(TextReader input, TextWriter output, string surface)
    {
        var adapters = EnumerateLocalIPv4();
        output.WriteLine($"Select the {surface} bind IP (the address remote clients connect to):");
        output.WriteLine(DarlingNetworkConfigEditor.FormatAdapterMenu(adapters));
        var allInterfacesChoice = adapters.Count + 1;
        output.WriteLine($"  [{allInterfacesChoice}] 0.0.0.0  (all interfaces — connect by a cert SAN name)");
        output.WriteLine("  [c] type a custom IP");

        while (true)
        {
            var pick = Prompt(input, output, "Bind IP");
            if (pick is null)
            {
                return null;
            }

            if (pick.Length == 0)
            {
                output.WriteLine("  A bind IP is required.");
                continue;
            }

            if (int.TryParse(pick, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n))
            {
                if (n >= 1 && n <= adapters.Count)
                {
                    return adapters[n - 1].Address;
                }

                if (n == allInterfacesChoice)
                {
                    return "0.0.0.0";
                }

                output.WriteLine("  Not a listed number — enter a menu number or an IP.");
                continue;
            }

            if (string.Equals(pick, "c", StringComparison.OrdinalIgnoreCase))
            {
                var custom = Prompt(input, output, "Enter the bind IP");
                if (custom is null)
                {
                    return null;
                }

                if (custom.Length == 0)
                {
                    output.WriteLine("  A bind IP is required.");
                    continue;
                }

                return custom;
            }

            /* Anything else is treated as a directly-typed IP; the resolver is the arbiter of validity. */
            return pick;
        }
    }

    /// <summary>Gathers listen, allowFrom and role(s) for the store, RE-PROMPTING with the resolver's degrade reason until it accepts them or the operator cancels.
    /// The whitespace-in-path degrade cannot be fixed by the loop, so the surface is abandoned. Returns null on cancel.
    /// <para>The returned Role is the resolver's CANONICAL joined list (#2665): <c>"viewer + admin"</c> comes back as <c>"admin,viewer"</c>,
    /// so a re-run of the wizard is a no-op rather than a reorder.</para></summary>
    [SupportedOSPlatform("windows")]
    private static (string Listen, string AllowFrom, string Role)? GatherStoreInputs(
        TextReader input, TextWriter output, TextWriter error, string certPath, string keyPath)
    {
        while (true)
        {
            var listen = SelectListenAddress(input, output, "store");
            if (listen is null)
            {
                output.WriteLine("Cancelled — no changes made.");
                return null;
            }

            var allowFrom = Prompt(input, output, "Allowed remote CIDR (e.g. 192.168.1.0/24)");
            if (allowFrom is null)
            {
                output.WriteLine("Cancelled — no changes made.");
                return null;
            }

            output.WriteLine("Remote pg_hba role(s): 'viewer' (read-only, the secure default), 'admin' (remote WRITES),");
            output.WriteLine("'sources' (external alert source logins, made by --add-alert-source), or several, e.g.");
            output.WriteLine("'admin,viewer' or 'viewer,sources' — that writes one hostssl rule per role inside the managed");
            output.WriteLine("block, so the seats and sources can reach the same store and a later CIDR narrowing tightens");
            output.WriteLine("all of them together (#2665, #5654).");
            var role = Prompt(input, output, "Role(s)", "viewer");
            if (role is null)
            {
                output.WriteLine("Cancelled — no changes made.");
                return null;
            }

            /* Warn off the NORMALIZED value, not the typed text. A check for the string being exactly "admin"
               goes silent for every list form ("admin,viewer", "viewer+admin") — which is the case where the
               operator most needs to read it, because they may be thinking about the viewer half. */
            if (string.Equals(DarlingNetwork.NormalizeNetworkRole(role), "admin", StringComparison.Ordinal))
            {
                output.WriteLine("  WARNING: 'admin' is a remote WRITE credential holding the config-table service-credential pivot.");
                output.WriteLine("           Prefer 'viewer' unless you specifically need remote writes.");
            }

            var candidate = new PostgresNetworkConfig { Listen = listen, AllowFrom = allowFrom, Role = role };
            var decision = DarlingManagedPostgres.ResolveNetworkExposure(candidate, certPath, keyPath);
            if (decision.Exposed)
            {
                /* Write the resolver's canonical values (parsed IP, host-bits-zeroed CIDR, normalized role)
                   so the file matches what the service would compute. */
                return (decision.ListenIp!, decision.Cidr!, string.Join(",", decision.Roles!));
            }

            var reason = decision.DegradeReason ?? "the store resolver rejected these values";
            output.WriteLine($"  Not accepted: {reason}");
            if (reason.Contains("whitespace", StringComparison.OrdinalIgnoreCase))
            {
                error.WriteLine("  This is a path problem, not an input problem — move postgres.dataDirectory to a space-free path, then re-run.");
                return null;
            }

            output.WriteLine("  Let us try again.");
        }
    }

    /// <summary>Gathers the MCP token (default KEEP an existing one, else generate a fresh one and DPAPI-protect it) plus listen and allowFrom,
    /// RE-PROMPTING with the MCP resolver's degrade reason. The generated plaintext is non-null only when a token was generated, so the caller prints it once. Returns null on cancel.</summary>
    [SupportedOSPlatform("windows")]
    private static (string Listen, string AllowFrom, string? EncryptedToken, string? PlainToken, string? GeneratedPlain)? GatherMcpInputs(
        TextReader input, TextWriter output, TextWriter error, McpConfig currentMcp)
    {
        string? encryptedToken = null;
        string? plainToken = null;
        string? generatedPlain = null;

        var existing = currentMcp.Network;
        var hasExistingToken = existing is not null
            && (!string.IsNullOrWhiteSpace(existing.EncryptedToken) || !string.IsNullOrWhiteSpace(existing.Token));

        if (hasExistingToken && AskYesNo(input, output, "An MCP bearer token already exists. Keep it?", defaultYes: true))
        {
            if (!string.IsNullOrWhiteSpace(existing!.EncryptedToken))
            {
                encryptedToken = existing.EncryptedToken;
            }
            else
            {
                plainToken = existing!.Token;
                output.WriteLine("  Keeping the existing PLAINTEXT token (consider regenerating to store it DPAPI-encrypted instead).");
            }
        }
        else
        {
            generatedPlain = DarlingManagedPostgres.GeneratePassword();
            encryptedToken = DarlingSecrets.Protect(generatedPlain);
        }

        while (true)
        {
            var listen = SelectListenAddress(input, output, "MCP");
            if (listen is null)
            {
                output.WriteLine("Cancelled — no changes made.");
                return null;
            }

            var allowFrom = Prompt(input, output, "Allowed remote CIDR(s), one or several separated by commas (e.g. 192.168.1.0/24,10.8.0.0/16)");
            if (allowFrom is null)
            {
                output.WriteLine("Cancelled — no changes made.");
                return null;
            }

            var candidate = new McpConfig
            {
                Enabled = currentMcp.Enabled,
                Port = currentMcp.Port,
                Network = new McpNetworkConfig
                {
                    Listen = listen,
                    AllowFrom = allowFrom,
                    EncryptedToken = encryptedToken,
                    Token = plainToken,
                },
            };

            var decision = DarlingMcpHostService.ResolveMcpBind(candidate, managed: true);
            if (decision.Mode == DarlingMcpHostService.McpBindMode.NetworkAndLoopback)
            {
                /* #5288: ONE entry stays as typed; a LIST comes back canonical (masked, de-duplicated, comma-joined).
                   This is the value the block writer stores AND the firewall hint is built from, so the rule the
                   operator is told to run carries the scope the service enforces. */
                return (listen, DarlingNetworkConfigEditor.AllowFromText(allowFrom), encryptedToken, plainToken, generatedPlain);
            }

            output.WriteLine($"  Not accepted: {McpDegradeText(decision.Reason, candidate)}");
            output.WriteLine("  Let us try again.");
        }
    }

    /// <summary>The web twin of <see cref="GatherMcpInputs"/> (#1617): gathers the dashboard access token (default KEEP an existing one) plus listen and allowFrom,
    /// RE-PROMPTING with the web bind resolver's degrade reason. Returns null on cancel.</summary>
    [SupportedOSPlatform("windows")]
    private static (string Listen, string AllowFrom, string? EncryptedToken, string? PlainToken, string? GeneratedPlain)? GatherWebInputs(
        TextReader input, TextWriter output, TextWriter error, WebConfig currentWeb)
    {
        string? encryptedToken = null;
        string? plainToken = null;
        string? generatedPlain = null;

        var existing = currentWeb.Network;
        var hasExistingToken = existing is not null
            && (!string.IsNullOrWhiteSpace(existing.EncryptedToken) || !string.IsNullOrWhiteSpace(existing.Token));

        if (hasExistingToken && AskYesNo(input, output, "A web access token already exists. Keep it?", defaultYes: true))
        {
            if (!string.IsNullOrWhiteSpace(existing!.EncryptedToken))
            {
                encryptedToken = existing.EncryptedToken;
            }
            else
            {
                plainToken = existing!.Token;
                output.WriteLine("  Keeping the existing PLAINTEXT token (consider regenerating to store it DPAPI-encrypted instead).");
            }
        }
        else
        {
            generatedPlain = DarlingManagedPostgres.GeneratePassword();
            encryptedToken = DarlingSecrets.Protect(generatedPlain);
        }

        while (true)
        {
            var listen = SelectListenAddress(input, output, "web");
            if (listen is null)
            {
                output.WriteLine("Cancelled — no changes made.");
                return null;
            }

            var allowFrom = Prompt(input, output, "Allowed remote CIDR(s), one or several separated by commas (e.g. 192.168.1.0/24,10.8.0.0/16)");
            if (allowFrom is null)
            {
                output.WriteLine("Cancelled — no changes made.");
                return null;
            }

            var candidate = new WebConfig
            {
                Enabled = currentWeb.Enabled,
                Port = currentWeb.Port,
                Network = new WebNetworkConfig
                {
                    Listen = listen,
                    AllowFrom = allowFrom,
                    EncryptedToken = encryptedToken,
                    Token = plainToken,
                },
            };

            var decision = DarlingWebHostService.ResolveWebBind(candidate, managed: true);
            if (decision.Mode == DarlingHostBinding.BindMode.NetworkAndLoopback)
            {
                /* #5288: ONE entry stays as typed; a LIST comes back canonical (masked, de-duplicated, comma-joined).
                   This is the value the block writer stores AND the firewall hint is built from, so the rule the
                   operator is told to run carries the scope the service enforces. */
                return (listen, DarlingNetworkConfigEditor.AllowFromText(allowFrom), encryptedToken, plainToken, generatedPlain);
            }

            output.WriteLine($"  Not accepted: {WebDegradeText(decision.Reason, candidate)}");
            output.WriteLine("  Let us try again.");
        }
    }

    /// <summary>Human text for a web bind degrade reason (presentation only — the resolver decides; this narrates).</summary>
    private static string WebDegradeText(DarlingHostBinding.BindReason reason, WebConfig web) => reason switch
    {
        DarlingHostBinding.BindReason.ListenInvalid =>
            $"web.network.listen '{web.Network?.Listen}' is not a valid IP address (use a specific IP, or 0.0.0.0 for all interfaces).",
        DarlingHostBinding.BindReason.TokenMissing =>
            "no access token is set (the wizard should have supplied one — this is unexpected).",
        DarlingHostBinding.BindReason.AllowFromInvalid =>
            $"web.network.allowFrom '{web.Network?.AllowFrom}' is not a valid CIDR list or an entry's address family does not match listen. Use one CIDR (e.g. 192.168.1.0/24) or several separated by commas (e.g. 10.8.0.0/16,192.168.1.5/32): every entry in CIDR form (/32 for one address), with each IPv4 address written as four plain decimal numbers (no leading zeros) and no IPv6 zone index, and of the same family as listen (a :: listen takes IPv6 entries only). Host bits are masked, not refused (192.168.1.5/24 means 192.168.1.0/24).",
        DarlingHostBinding.BindReason.DedicatedLoginRequired =>
            DarlingStoreLogins.DedicatedLoginRequiredText(DarlingStoreLogins.Surface.Web, refusing: true),
        DarlingHostBinding.BindReason.OwnerUserUnknown =>
            DarlingStoreLogins.OwnerUserUnknownText(DarlingStoreLogins.Surface.Web),
        _ => "the web bind resolver rejected these values.",
    };

    /// <summary>Human text for an MCP bind degrade reason (presentation only — the resolver decides; this narrates).</summary>
    private static string McpDegradeText(DarlingMcpHostService.McpBindReason reason, McpConfig mcp) => reason switch
    {
        DarlingMcpHostService.McpBindReason.ListenInvalid =>
            $"mcp.network.listen '{mcp.Network?.Listen}' is not a valid IP address (use a specific IP, or 0.0.0.0 for all interfaces).",
        DarlingMcpHostService.McpBindReason.TokenMissing =>
            "no bearer token is set (the wizard should have supplied one — this is unexpected).",
        DarlingMcpHostService.McpBindReason.AllowFromInvalid =>
            $"mcp.network.allowFrom '{mcp.Network?.AllowFrom}' is not a valid CIDR list or an entry's address family does not match listen. Use one CIDR (e.g. 192.168.1.0/24) or several separated by commas (e.g. 10.8.0.0/16,192.168.1.5/32): every entry in CIDR form (/32 for one address), with each IPv4 address written as four plain decimal numbers (no leading zeros) and no IPv6 zone index, and of the same family as listen (a :: listen takes IPv6 entries only). Host bits are masked, not refused (192.168.1.5/24 means 192.168.1.0/24).",
        DarlingMcpHostService.McpBindReason.DedicatedLoginRequired =>
            DarlingStoreLogins.DedicatedLoginRequiredText(DarlingStoreLogins.Surface.Mcp, refusing: true),
        DarlingMcpHostService.McpBindReason.OwnerUserUnknown =>
            DarlingStoreLogins.OwnerUserUnknownText(DarlingStoreLogins.Surface.Mcp),
        _ => "the MCP resolver rejected these values.",
    };

    /// <summary>PURE: the darling.json text <see cref="DisableExposureAsync"/> writes, with the text after each step so the caller can tell which sections changed.
    /// <c>postgres.network</c> goes whole. <c>mcp.network</c> and <c>web.network</c> lose only their exposure keys
    /// (<see cref="DarlingNetworkConfigEditor.EndpointExposureKeys"/>) and keep the token, which still gates the loopback listener.</summary>
    internal static (string AfterPostgres, string AfterMcp, string NewText) DisabledExposureText(string originalText)
    {
        var afterPostgres = DarlingNetworkConfigEditor.RemoveNetworkBlock(originalText, "postgres");
        var afterMcp = DarlingNetworkConfigEditor.RemoveEndpointExposure(afterPostgres, "mcp");
        return (afterPostgres, afterMcp, DarlingNetworkConfigEditor.RemoveEndpointExposure(afterMcp, "web"));
    }

    /// <summary>Removes the postgres network block and the mcp/web exposure keys (symmetric with the reconcilers), validating parse + loopback-only before the timestamped write, then offers a restart. Shared by the managed Disable choice and the BYO cleanup.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task<int> DisableExposureAsync(
        string resolvedPath, string originalText, TextReader input, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var (afterPostgres, afterMcp, newText) = DisabledExposureText(originalText);

        if (string.Equals(newText, originalText, StringComparison.Ordinal))
        {
            output.WriteLine("No live network block found — already loopback-only. Nothing to change.");
            return 0;
        }

        DarlingConfig reparsed;
        try
        {
            reparsed = DarlingConfig.Parse(newText);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Internal error: the disabled darling.json did not parse ({ex.Message}). No changes were written.");
            return 1;
        }

        var (certPath, keyPath) = ResolveStoreCertPaths(reparsed.Postgres);
        var storeStillExposed = DarlingManagedPostgres.ResolveNetworkExposure(reparsed.Postgres.Network, certPath, keyPath).Exposed;
        var mcpStillExposed = DarlingMcpHostService.ResolveMcpBind(reparsed.Mcp, reparsed.Postgres, frontDoor: reparsed.IsFrontDoor).Mode
            == DarlingMcpHostService.McpBindMode.NetworkAndLoopback;
        var webStillExposed = DarlingWebHostService.ResolveWebBind(reparsed.Web, reparsed.Postgres, frontDoor: reparsed.IsFrontDoor).Mode
            == DarlingHostBinding.BindMode.NetworkAndLoopback;
        if (storeStillExposed || mcpStillExposed || webStillExposed)
        {
            error.WriteLine("Internal error: exposure is still present after removal. No changes were written.");
            return 1;
        }

        if (!await WriteWithBackupAsync(resolvedPath, newText, output, error, cancellationToken))
        {
            return 1;
        }

        output.WriteLine("Network exposure removed. The service reconciles the endpoints OFF (pg_hba rule, firewall, ssl) on its next start.");

        /* The mcp and web tokens stay (DisabledExposureText removes only the exposure keys), so each endpoint keeps
           asking for its token on loopback. An endpoint whose block held no token gets a note naming what to add,
           because an enabled endpoint needs one on loopback too unless its allowTokenlessLoopback is on. */
        foreach (var (section, changed, hasToken, optOut) in new[]
        {
            ("mcp", !string.Equals(afterMcp, afterPostgres, StringComparison.Ordinal),
                !string.IsNullOrWhiteSpace(reparsed.Mcp.Network?.EncryptedToken) || !string.IsNullOrWhiteSpace(reparsed.Mcp.Network?.Token),
                reparsed.Mcp.AllowTokenlessLoopback),
            ("web", !string.Equals(newText, afterMcp, StringComparison.Ordinal),
                !string.IsNullOrWhiteSpace(reparsed.Web.Network?.EncryptedToken) || !string.IsNullOrWhiteSpace(reparsed.Web.Network?.Token),
                reparsed.Web.AllowTokenlessLoopback),
        })
        {
            if (changed && hasToken)
            {
                output.WriteLine($"Kept the {section} token: the loopback-only {section} endpoint still asks every client for it.");
            }
            else if (changed && !optOut)
            {
                output.WriteLine(
                    $"NOTE: {section} has no token. If {section} is turned on, it needs one on loopback too: " +
                    $"add \"{section}\": {{ \"network\": {{ \"encryptedToken\": \"...\" }} }} or set {section}.allowTokenlessLoopback " +
                    "to true, or it will not start.");
            }
        }
        await OfferRestartAsync(input, output, error, cancellationToken);
        return 0;
    }

    /// <summary>Offers to restart the service so the edit applies. Elevated: does it via a 8-minute-budget Restart-Service + WaitForStatus; otherwise prints the exact manual commands (non-fatal, guidance-first).</summary>
    [SupportedOSPlatform("windows")]
    private static async Task OfferRestartAsync(TextReader input, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        output.WriteLine();
        if (!AskYesNo(input, output, $"Restart the '{ServiceName}' service now to apply?", defaultYes: false))
        {
            output.WriteLine("Apply later by restarting the service:");
            PrintManualRestartCommands(output);
            return;
        }

        if (!IsElevated())
        {
            output.WriteLine("This shell is not elevated, so it cannot control the service. Run these in an ELEVATED PowerShell:");
            PrintManualRestartCommands(output);
            return;
        }

        output.WriteLine($"Restarting '{ServiceName}' (this can take up to 8 minutes)...");
        var command =
            $"Restart-Service -Name '{ServiceName}' -Force; " +
            $"(Get-Service -Name '{ServiceName}').WaitForStatus('Running', [TimeSpan]::FromSeconds(75))";
        try
        {
            var (exitCode, psOutput) = await DarlingManagedPostgres.RunPowerShellAsync(command, cancellationToken, TimeSpan.FromMinutes(8));
            if (exitCode == 0)
            {
                output.WriteLine($"Service '{ServiceName}' restarted and is Running.");
            }
            else
            {
                error.WriteLine($"Restart did not confirm Running (exit {exitCode}): {psOutput}");
                output.WriteLine("Restart it manually:");
                PrintManualRestartCommands(output);
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            error.WriteLine($"Restart attempt failed ({ex.Message}).");
            output.WriteLine("Restart it manually:");
            PrintManualRestartCommands(output);
        }
    }

    private static void PrintManualRestartCommands(TextWriter output)
    {
        output.WriteLine($"  Restart-Service -Name '{ServiceName}' -Force");
        output.WriteLine($"  (or:  sc.exe stop \"{ServiceName}\"   then   sc.exe start \"{ServiceName}\")");
    }

    /// <summary>Prints the handoff reminders: the scoped firewall command(s), the store's --export-viewer-config step, and the web dashboard's browser login hint.</summary>
    [SupportedOSPlatform("windows")]
    private static void PrintNextSteps(
        TextWriter output,
        bool storeConfigured, int storePort, string? storeCidr,
        bool mcpConfigured, int mcpPort, string? mcpCidr, bool mcpEnabled,
        bool webConfigured, int webPort, string? webCidr, bool webEnabled, string? webListen, WebTlsConfig? webTls)
    {
        output.WriteLine();
        output.WriteLine("Next steps:");
        if (storeConfigured)
        {
            output.WriteLine("  Store firewall rule (run ELEVATED; scoped to the port + CIDR):");
            output.WriteLine("    " + DarlingManagedPostgres.BuildFirewallEnableCommand(
                $"PerformanceMonitor Darling store (port {storePort})", storePort, storeCidr!));
            output.WriteLine("  After the service restarts (which generates the TLS cert), write the remote viewer's");
            output.WriteLine("  whole config folder — darling.json + server.crt + README — with:");
            output.WriteLine("    " + OperatorVerbForm.EntryPointHere() + " --export-viewer-config");
            output.WriteLine("  (or --print-viewer-connection for just the paste-ready string + certificate).");
        }

        if (mcpConfigured)
        {
            output.WriteLine("  MCP firewall rule (run ELEVATED; scoped to the port + CIDR):");
            output.WriteLine("    " + DarlingManagedPostgres.BuildFirewallEnableCommand(
                DarlingMcpHostService.McpFirewallRuleName(mcpPort), mcpPort, mcpCidr!));
            /* #2414: this wizard holds no store connection, so the only port it can name is darling.json's, and
               the port is part of the rule's NAME. Say that, and point at the verb that resolves the effective
               one — pasting the line below on a box whose port has been moved opens the wrong port. */
            output.WriteLine($"  (that rule is named for darling.json's mcp.port = {mcpPort}. If the port was ever changed in the");
            output.WriteLine("   Viewer's Settings, config.config_service.mcp_port is what the endpoint binds — run");
            output.WriteLine("   --configure-firewall ELEVATED instead and it resolves the effective port and moves the rule.)");
            /* #2389: unconditional and about the PLANE, not the file value. This printed only when the FILE
               said false, which left the actually-misleading combination — file true, store false — with no
               note at all; and mcpEnabled here is the file's value, which on a seeded box decides nothing. */
            output.WriteLine("  NOTE: the network block you just wrote is FILE-authoritative and applies on restart, but whether");
            output.WriteLine("        MCP runs at all is config.config_service.mcp_enabled — darling.json's mcp.enabled is only the");
            output.WriteLine($"        first-run seed, and it currently reads {(mcpEnabled ? "true" : "false")}. Enable with --enable-mcp or the Viewer's Settings.");
        }

        if (webConfigured)
        {
            output.WriteLine("  Web dashboard firewall rule (run ELEVATED; scoped to the port + CIDR — --enable-web also");
            output.WriteLine("  reconciles this rule for you):");
            output.WriteLine("    " + DarlingManagedPostgres.BuildFirewallEnableCommand(
                DarlingWebHostService.WebFirewallRuleName(webPort), webPort, webCidr!));
            /* #2414: the MCP caveat's twin. */
            output.WriteLine($"  (that rule is named for darling.json's web.port = {webPort}. If the port was ever changed in the");
            output.WriteLine("   Viewer's Settings, config.config_service.web_port is what the endpoint binds — run");
            output.WriteLine("   --configure-firewall ELEVATED instead and it resolves the effective port and moves the rule.)");

            /* The one login step a human does differently for Web: a remote browser presents the access token
               into the sign-in form and is 302'd back with a session cookie. BuildWebLoginHint decides the scheme
               and the host, so a test can pin them. */
            foreach (var line in BuildWebLoginHint(webListen, webPort, webTls))
            {
                output.WriteLine(line);
            }
            /* #2389: the MCP note's twin — unconditional, and about which plane decides. */
            output.WriteLine("  NOTE: the network block you just wrote is FILE-authoritative and applies on restart, but whether");
            output.WriteLine("        the dashboard runs at all is config.config_service.web_enabled — darling.json's web.enabled is");
            output.WriteLine($"        only the first-run seed, and it currently reads {(webEnabled ? "true" : "false")}. Enable with --enable-web or Settings.");
        }
    }

    /// <summary>The TLS line the <c>--configure-network</c> exposure summary prints under an EXPOSED endpoint, shared by the dashboard (#2562) and MCP (#5288).
    /// <paramref name="section"/> is <c>"web"</c> or <c>"mcp"</c> and names <c>{section}.network.tls</c> in every branch, through <see cref="DarlingWebTls.Describe"/>, the decision the running service makes.
    /// <paramref name="surface"/> names what binds loopback-only when the block is MISCONFIGURED, and <paramref name="cleartextRisk"/> what crosses the segment when there is no block.
    /// The PKCS#12 / PEM warning rides along because a stale password beside a working PEM pair is the "I thought the bundle was being served" state the operator comes here to resolve. Pure.</summary>
    internal static string DescribeExposureTls(WebTlsConfig? tls, string section, string surface, string cleartextRisk)
    {
        var plan = DarlingWebTls.Describe(tls, section);
        return plan.Shape switch
        {
            DarlingWebTls.TlsShape.NotConfigured =>
                $"         TLS: off — {cleartextRisk}. Set {section}.network.tls to serve HTTPS.",
            DarlingWebTls.TlsShape.Invalid =>
                $"         TLS: MISCONFIGURED — {plan.Problem} The {surface} will bind loopback-only.",
            DarlingWebTls.TlsShape.Pem =>
                $"         TLS: on (PEM pair, {tls!.CertPath})."
                + (plan.Warning is null ? string.Empty : $" NOTE: {plan.Warning}"),
            DarlingWebTls.TlsShape.Store =>
                $"         TLS: on (certificate store, {DescribeStoreCertificate(tls!.Store!)})."
                + (plan.Warning is null ? string.Empty : $" NOTE: {plan.Warning}"),
            _ => $"         TLS: on (PKCS#12, {tls!.PfxPath})."
                 + (plan.Warning is null ? string.Empty : $" NOTE: {plan.Warning}"),
        };
    }

    /// <summary>Where the <c>store</c> form's certificate lives and how it is picked, for the status line (#7718): <c>LocalMachine\My, 0123...</c> for a thumbprint,
    /// <c>LocalMachine\My, newest valid for name</c> for a subject. A location that does not parse is shown as written, since <see cref="DarlingWebTls.Describe"/> refuses it first. Pure.</summary>
    internal static string DescribeStoreCertificate(WebTlsStoreConfig store)
    {
        var location = DarlingWebTls.TryParseStoreLocation(store.Location, out var parsed)
            ? parsed.ToString()
            : (string.IsNullOrWhiteSpace(store.Location) ? "LocalMachine" : store.Location.Trim());
        var name = string.IsNullOrWhiteSpace(store.Name) ? "My" : store.Name.Trim();
        var pick = !string.IsNullOrWhiteSpace(store.Thumbprint)
            ? DarlingTlsStore.NormalizeThumbprint(store.Thumbprint)
            : $"newest valid for {store.Subject?.Trim()}";

        return $"{location}\\{name}, {pick}";
    }

    /// <summary>The browser-login hint the wizard prints after it writes a web block: the URL a remote browser opens once with the token. Pure.
    /// The scheme is <c>https</c> when <c>web.network.tls</c> names a PKCS#12 bundle, a PEM pair or a store entry (#5288), else <c>http</c> (a refused block leaves the dashboard loopback-only).
    /// A wildcard listen prints the placeholder and other IPv6 literals are bracketed. Loopback presents the token too (#1649).</summary>
    internal static IReadOnlyList<string> BuildWebLoginHint(string? listen, int port, WebTlsConfig? tls)
    {
        var scheme = DarlingWebTls.Describe(tls).Shape is DarlingWebTls.TlsShape.Pfx or DarlingWebTls.TlsShape.Pem or DarlingWebTls.TlsShape.Store
            ? "https"
            : "http";

        return
        [
            "  Remote browser login (after the service restarts):",
            $"    {scheme}://{WebLoginHost(listen)}:{port}/",
            "  (open the address and paste the access token into the sign-in form; loopback presents the token too)",
        ];
    }

    /// <summary>The host part of the login URL: a placeholder for a wildcard listen, brackets around an IPv6 literal, the text as given otherwise.</summary>
    private static string WebLoginHost(string? listen)
    {
        if (string.IsNullOrWhiteSpace(listen) || !IPAddress.TryParse(listen.Trim(), out var address))
        {
            return listen ?? string.Empty;
        }

        if (address.Equals(IPAddress.Any) || address.Equals(IPAddress.IPv6Any))
        {
            return "<a-LAN-IP-of-this-machine>";
        }

        return DarlingListenUrl.FormatHost(listen);
    }

    /// <summary>Backs up darling.json to a timestamped sibling, then writes the new text. Returns false (with a message) on any I/O failure.
    /// <para>The backup is hardened because it is a second copy of every encrypted password and token. <c>File.Copy</c> does NOT carry the source's DACL:
    /// the new file takes the directory's inheritable ACEs, which on a folder created directly under <c>C:\</c> include <c>BUILTIN\Users: Read</c> (measured).
    /// That would defeat the ACL that is the whole protection boundary for LocalMachine-scope DPAPI blobs (#1721).</para></summary>
    internal static async Task<bool> WriteWithBackupAsync(
        string resolvedPath, string newText, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        try
        {
            var stamp = DateTime.Now.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture);
            var backupPath = DarlingConfigBackup.BackupPath(resolvedPath, stamp);
            for (var suffix = 2; File.Exists(backupPath); suffix++)
            {
                backupPath = DarlingConfigBackup.BackupPath(resolvedPath, stamp, suffix);
            }

            if (OperatingSystem.IsWindows())
            {
                CopyToHardenedBackup(resolvedPath, backupPath);
                VerifyConfigBackup(backupPath, error);
            }
            else
            {
                File.Copy(resolvedPath, backupPath, overwrite: false);
            }

            /* WriteAllText TRUNCATES an existing file rather than recreating it, so darling.json keeps
               whatever DACL it already had — only the new backup needs hardening. */
            await File.WriteAllTextAsync(resolvedPath, newText, cancellationToken);
            output.WriteLine($"Wrote {resolvedPath}");
            output.WriteLine($"Backup saved: {backupPath}");
            return true;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not write the configuration: {ex.Message}");
            return false;
        }
    }

    /// <summary>Creates a config backup restricted to SYSTEM, Administrators and the service account, not <c>NT AUTHORITY\INTERACTIVE</c> like <c>darling.json</c> (#1769).
    /// A backup copies DPAPI LocalMachine blobs whose entropy constant is in the open-source repo, so READ access IS the secret.
    /// It is created with that ACL, not hardened after, because the install folder grants Users read in between. A failure leaves darling.json untouched.</summary>
    [SupportedOSPlatform("windows")]
    private static void CopyToHardenedBackup(string sourcePath, string backupPath)
    {
        using var source = File.OpenRead(sourcePath);
        using var backup = DarlingFileSecurity.CreateHardenedFile(backupPath, allowInteractiveRead: false);
        source.CopyTo(backup);
    }

    /// <summary>The check the backup's creation is verified by: it must not be readable by ordinary users.</summary>
    [SupportedOSPlatform("windows")]
    private static void VerifyConfigBackup(string backupPath, TextWriter error)
    {
        if (DarlingFileSecurity.IsReadableByOrdinaryUsers(backupPath))
        {
            error.WriteLine($"WARNING: {backupPath} is still readable by ordinary local users after hardening.");
            error.WriteLine("         It is a full copy of your encrypted passwords and access tokens. Delete it, or");
            error.WriteLine("         move the install out of a world-readable folder.");
        }
    }

    /// <summary>True when the current process is running elevated (Administrators role) — required to control the service.</summary>
    [SupportedOSPlatform("windows")]
    internal static bool IsElevated()
    {
        using var identity = WindowsIdentity.GetCurrent();
        return new WindowsPrincipal(identity).IsInRole(WindowsBuiltInRole.Administrator);
    }

    /// <summary>The actionable message for a verb that read EOF where it expected a human (#2097). In the PowerShell ISE, PSRemoting sessions and some integrated terminals,
    /// stdin is not interactive (<c>ReadLine()</c> returns null) and STDERR, where the prompts went, is not surfaced, so the verb read as a silent no-op.
    /// This goes to STDOUT, which every host shows, and names the cause and the ways forward.</summary>
    internal static void WriteNonInteractiveGuidance(TextWriter output)
    {
        output.WriteLine();
        output.WriteLine("No interactive input received. This console appears to be non-interactive (PowerShell ISE,");
        output.WriteLine("a remote/PSRemoting session, or redirected stdin) - in these hosts, prompts written to");
        output.WriteLine("stderr may not be shown at all, so the verb looks like it did nothing.");
        output.WriteLine("Run this verb from a regular interactive console (Windows Terminal, powershell.exe, cmd),");
        output.WriteLine("or, for single-value verbs, pipe the value in, e.g.:");
        output.WriteLine("  Read-Host -Prompt 'password' | PerformanceMonitor.Darling.Service.exe --encrypt-password");
    }

    /// <summary>Writes a prompt and reads a trimmed line. Returns null on EOF (input exhausted); an empty line yields <paramref name="defaultValue"/> (or "").</summary>
    private static string? Prompt(TextReader input, TextWriter output, string label, string? defaultValue = null)
    {
        output.Write(defaultValue is null ? $"{label}: " : $"{label} [{defaultValue}]: ");
        var line = input.ReadLine();
        if (line is null)
        {
            return null;
        }

        line = line.Trim();
        return line.Length == 0 ? defaultValue ?? "" : line;
    }

    /// <summary>Yes/no prompt; EOF or an empty line yields <paramref name="defaultYes"/>. A leading 'y' (any case) is yes.</summary>
    private static bool AskYesNo(TextReader input, TextWriter output, string label, bool defaultYes)
    {
        output.Write($"{label} [{(defaultYes ? "Y/n" : "y/N")}]: ");
        var line = input.ReadLine();
        if (line is null)
        {
            return defaultYes;
        }

        line = line.Trim();
        return line.Length == 0 ? defaultYes : line.StartsWith("y", StringComparison.OrdinalIgnoreCase);
    }

    /* ================================================================================================
       --enable-mcp / --disable-mcp / --enable-web / --disable-web: headless endpoint bring-up.

       Two gaps these close on a headless box (no WPF Viewer, and the service runs as a virtual service
       account that CANNOT modify Windows Firewall, so the running service only VERIFIES its rules):
         (a) ENABLE/DISABLE an endpoint. After the first run mcp.enabled/web.enabled in darling.json are only
             a SEED; the store (config.config_service.mcp_enabled/web_enabled) is authoritative and is normally
             toggled only by the Viewer's Settings. These verbs write the store directly — a TARGETED UPDATE
             whose BEFORE-UPDATE self-bump trigger increments config_version, so the worker hot-reloads within
             one sweep (no restart). We NEVER set config_version ourselves (the trigger owns it), and never
             touch paused or the OTHER endpoint's flag.
         (b) OPEN/CLOSE the endpoint's firewall, but only when its darling.json network block opts into LAN
             exposure. Elevated -> run the SAME scoped, idempotent-by-DisplayName rule the host reconciles;
             not elevated -> print the exact elevated command as a handoff (the store toggle already
             succeeded, so a non-elevated shell is never a failure).

       Managed-mode only (the owner credential + firewall are managed concerns; BYO governs its own
       config_service + exposure). Windows-only: DPAPI credential decrypt + WindowsPrincipal + firewall — the
       Program dispatch is OperatingSystem.IsWindows()-guarded, mirroring --print-viewer-connection.
       ================================================================================================ */

    /// <summary>The CLI's targeted store write that ENABLES the MCP endpoint on the single config_service row (id=1). Sets only <c>mcp_enabled</c> and the audit columns:
    /// the BEFORE-UPDATE self-bump trigger fires <c>config_version</c> (deliberately NOT set here) so the worker hot-reloads.
    /// <para>#2414: it also RETURNS <c>mcp_port</c>, because the firewall half of this verb must name its rule for the port the endpoint BINDS,
    /// which is this column and not darling.json's seed. A separate SELECT would be a second resolution path.</para></summary>
    public const string EnableMcpStoreSql =
        "UPDATE config.config_service SET mcp_enabled = TRUE, updated_at = (now() AT TIME ZONE 'UTC'), updated_by = 'cli' WHERE id = 1 RETURNING mcp_port";

    /// <summary>The CLI's targeted store write that DISABLES the MCP endpoint (twin of <see cref="EnableMcpStoreSql"/>).</summary>
    public const string DisableMcpStoreSql =
        "UPDATE config.config_service SET mcp_enabled = FALSE, updated_at = (now() AT TIME ZONE 'UTC'), updated_by = 'cli' WHERE id = 1 RETURNING mcp_port";

    /// <summary>The CLI's targeted store write that ENABLES the read-only web dashboard endpoint (twin of <see cref="EnableMcpStoreSql"/>).</summary>
    public const string EnableWebStoreSql =
        "UPDATE config.config_service SET web_enabled = TRUE, updated_at = (now() AT TIME ZONE 'UTC'), updated_by = 'cli' WHERE id = 1 RETURNING web_port";

    /// <summary>The CLI's targeted store write that DISABLES the web dashboard endpoint (twin of <see cref="EnableMcpStoreSql"/>).</summary>
    public const string DisableWebStoreSql =
        "UPDATE config.config_service SET web_enabled = FALSE, updated_at = (now() AT TIME ZONE 'UTC'), updated_by = 'cli' WHERE id = 1 RETURNING web_port";

    /// <summary>The elevated firewall verb's best-effort read of the CONTROL PLANE's effective endpoint toggles
    /// (#2414). Read-only, and the only store contact <c>--configure-firewall</c> makes — see
    /// <see cref="TryReadEndpointTogglesAsync"/> for why it is best-effort rather than required.</summary>
    public const string ReadEndpointTogglesSql =
        "SELECT mcp_enabled, mcp_port, web_enabled, web_port FROM config.config_service WHERE id = 1";

    /// <summary>Which optional endpoint a toggle verb targets — selects the store column, firewall rule name,
    /// darling.json network block, and seed-key note.</summary>
    private enum EndpointKind
    {
        Mcp,
        Web,
    }

    /// <summary>The firewall step a toggle verb takes, from the pure (exposed, elevated) inputs (pin-tested via
    /// <see cref="ClassifyFirewallPlan"/>).</summary>
    public enum EndpointFirewallPlan
    {
        /// <summary>Loopback-only (no LAN-exposure block) — no firewall change is needed.</summary>
        LoopbackNoAction,

        /// <summary>Exposed + elevated — run the scoped enable/disable command directly.</summary>
        RunElevated,

        /// <summary>Exposed + NOT elevated — print the exact elevated command for the operator to run by hand.</summary>
        Handoff,
    }

    /// <summary>PURE: the line <c>--enable-mcp</c> / <c>--enable-web</c> prints when darling.json gives that endpoint no token and its <c>allowTokenlessLoopback</c> is off,
    /// because the service then does not start it. Null when a token is set, the opt-out is on, the dashboard's <c>tokenSignIn</c> is <c>off</c> with OIDC configured (#8735),
    /// or (MCP only) <c>mcp.tokens</c> names tokens (#6542). Reads only whether a token value is present.</summary>
    internal static string? EnableTokenNote(bool mcp, DarlingConfig config)
    {
        var section = mcp ? "mcp" : "web";
        var optOut = mcp ? config.Mcp.AllowTokenlessLoopback : config.Web.AllowTokenlessLoopback;
        /* #8735: tokenSignIn "off" with OIDC configured makes OIDC the only way in, so the dashboard needs no token (the start's own rule). */
        var oidcOnly = !mcp
            && config.Web.Network?.Oidc is { IsConfigured: true } oidc
            && DarlingTokenSignIn.TryParse(oidc.TokenSignIn, out var signInMode)
            && signInMode == TokenSignInMode.Off;
        return HasEndpointToken(mcp, config) || (mcp && config.Mcp.HasNamedTokens) || optOut || oidcOnly
            ? null
            : $"NOTE: darling.json gives {section} no token, so the service will not start it. Set {section}.network.encryptedToken " +
              $"(from --encrypt-password) or {section}.network.token and restart the service, or set {section}.allowTokenlessLoopback " +
              (mcp ? $"to true to serve loopback with no token (the write and investigation tools stay off; they need a token of at least {DarlingHostBinding.MinimumTokenLength} characters with at least {DarlingHostBinding.MinimumDistinctTokenCharacters} different ones)." : "to true to serve loopback with no token, for reads only.");
    }

    /// <summary>Whether darling.json gives the endpoint a token value (presence only; the value is never read here).</summary>
    private static bool HasEndpointToken(bool mcp, DarlingConfig config) => mcp
        ? !string.IsNullOrWhiteSpace(config.Mcp.Network?.EncryptedToken) || !string.IsNullOrWhiteSpace(config.Mcp.Network?.Token)
        : !string.IsNullOrWhiteSpace(config.Web.Network?.EncryptedToken) || !string.IsNullOrWhiteSpace(config.Web.Network?.Token);

    /// <summary>The scheme a loopback client uses to reach the endpoint: <c>http</c>, except when the network listener is TLS and its listen is a wildcard or loopback address.
    /// Then there is ONE listener, HTTPS for loopback too (#5288), so loopback must be opened over <c>https</c>.
    /// Mirrors <see cref="DarlingListenerTls.DescribeLoopbackListener"/>. A certificate that fails to load is not known here.</summary>
    private static string LoopbackScheme(bool mcp, DarlingConfig config)
    {
        var exposed = mcp
            ? DarlingMcpHostService.ResolveMcpBind(config.Mcp, config.Postgres, frontDoor: config.IsFrontDoor).Mode == DarlingMcpHostService.McpBindMode.NetworkAndLoopback
            : DarlingWebHostService.ResolveWebBind(config.Web, config.Postgres, frontDoor: config.IsFrontDoor).Mode == DarlingHostBinding.BindMode.NetworkAndLoopback;
        var listen = mcp ? config.Mcp.Network?.Listen : config.Web.Network?.Listen;
        var tls = mcp ? config.Mcp.Network?.Tls : config.Web.Network?.Tls;
        /* A block Describe refuses (a store name that is a path, say) is not served: the listener stays on loopback http. */
        var tlsServed = DarlingWebTls.Describe(tls, mcp ? "mcp" : "web").Shape
            is DarlingWebTls.TlsShape.Pfx or DarlingWebTls.TlsShape.Pem or DarlingWebTls.TlsShape.Store;
        return exposed && tlsServed
            && IPAddress.TryParse(listen?.Trim(), out var listenIp)
            && !DarlingHostBinding.ShouldAddLoopbackListeners(listenIp)
            ? "https"
            : "http";
    }

    /// <summary>What <c>--enable-mcp</c> / <c>--enable-web</c> print after "now on" (#6474): the web address, or the <c>claude mcp add</c> command the Viewer's Settings copies
    /// (same <see cref="DarlingEndpointClientText"/> call). On <c>https</c> loopback the Viewer's copy stays <c>http</c>, because the <c>tls</c> block lives only in darling.json on the service host.
    /// The token value is never printed (the <c>&lt;token&gt;</c> placeholder). <paramref name="port"/> is the port the store row just written reports.
    /// Prints nothing when the service will not start the endpoint, since <see cref="EnableTokenNote"/> has said so.</summary>
    internal static void WriteEnableNextSteps(bool mcp, DarlingConfig config, int port, TextWriter output)
    {
        var optOut = mcp ? config.Mcp.AllowTokenlessLoopback : config.Web.AllowTokenlessLoopback;
        var hasToken = HasEndpointToken(mcp, config);
        var namedTokens = mcp && config.Mcp.HasNamedTokens;
        if (!hasToken && !namedTokens && !optOut)
        {
            return;
        }

        var portText = port.ToString(CultureInfo.InvariantCulture);
        var scheme = LoopbackScheme(mcp, config);
        output.WriteLine();
        if (mcp)
        {
            output.WriteLine("To connect Claude Code, run:");
            output.WriteLine("    " + DarlingEndpointClientText.ClaudeMcpAddCommand(portText, scheme));
            output.WriteLine(hasToken
                ? $"Replace {DarlingEndpointClientText.TokenPlaceholder} with the MCP token. Show it with: {OperatorVerbForm.EntryPointHere()} --print-mcp-token (run elevated)."
                : namedTokens
                    ? $"Replace {DarlingEndpointClientText.TokenPlaceholder} with the token of one of the mcp.tokens entries in darling.json."
                    : "darling.json sets no MCP token and mcp.allowTokenlessLoopback is on, so leave the --header part off the command.");
        }
        else
        {
            output.WriteLine("Open the web dashboard at: " + DarlingEndpointClientText.WebDashboardAddress(portText, scheme));
            if (hasToken)
            {
                output.WriteLine("It asks for the web token. Show it with: " + OperatorVerbForm.EntryPointHere() + " --print-web-token (run elevated).");
            }
        }
    }

    /// <summary>PURE firewall-step decision for a toggle verb (unit-tested): a loopback-only endpoint needs no
    /// rule; an exposed endpoint runs the rule when elevated, otherwise hands the exact command off. Shared by
    /// enable and disable alike (disable just runs/hands-off the removal command instead of the open command).</summary>
    public static EndpointFirewallPlan ClassifyFirewallPlan(bool exposed, bool elevated) =>
        !exposed ? EndpointFirewallPlan.LoopbackNoAction
        : elevated ? EndpointFirewallPlan.RunElevated
        : EndpointFirewallPlan.Handoff;

    /// <summary>Whether an ENABLE toggle's <c>allowFrom</c> (one CIDR, or a comma-separated list of them since #5288) can be used as a firewall <c>-RemoteAddress</c> (#1646).</summary>
    public enum EndpointAllowFromVerdict
    {
        /// <summary>Absent/blank — the service would fail-close this endpoint to loopback, so there is nothing to open.</summary>
        Missing,

        /// <summary>Present but not a CIDR list (one bad or empty entry makes the whole list invalid) — REFUSE. Never build a firewall command from it.</summary>
        Invalid,

        /// <summary>A valid CIDR list; the canonical <see cref="CidrAllowList.ToString"/> form (one CIDR, or CIDRs joined by commas with no spaces) is what reaches the command.</summary>
        Valid,
    }

    /// <summary>PURE <c>allowFrom</c> gate for a toggle verb (#1646). <see cref="DarlingConfig.Load"/> never calls <see cref="DarlingConfig.Validate"/>,
    /// so this is the gate in front of the PowerShell <c>-Command</c> string <see cref="DarlingManagedPostgres.BuildFirewallEnableCommand"/> builds.
    /// The text goes through <see cref="CidrAllowList.TryParse"/> and <paramref name="canonicalCidr"/> is its <see cref="CidrAllowList.ToString"/>, never the caller's string,
    /// so no shell metacharacter survives (one bad entry refuses the list). The canonical form is load-bearing: the parser masks host bits (<c>192.168.1.5/24</c> parses as <c>192.168.1.0/24</c>).</summary>
    public static EndpointAllowFromVerdict ClassifyAllowFrom(string? allowFrom, out string canonicalCidr)
    {
        canonicalCidr = "";

        if (string.IsNullOrWhiteSpace(allowFrom))
        {
            return EndpointAllowFromVerdict.Missing;
        }

        if (!CidrAllowList.TryParse(allowFrom, out var list))
        {
            return EndpointAllowFromVerdict.Invalid;
        }

        canonicalCidr = list.ToString();
        return EndpointAllowFromVerdict.Valid;
    }

    /// <summary>Enables the embedded MCP endpoint on a headless managed deployment: flips <c>config.config_service.mcp_enabled</c> TRUE
    /// (the worker hot-reloads within one sweep via the self-bump trigger) and, when mcp.network opts into LAN exposure, opens the scoped firewall rule if elevated,
    /// else prints it as an elevated handoff (the toggle still succeeded). Managed mode and Windows only.
    /// Returns 0 on a successful toggle, 1 on a load, mode, credential or unseeded error.</summary>
    [SupportedOSPlatform("windows")]
    public static Task<int> EnableMcpAsync(
        string? configPath, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        ToggleEndpointAsync(EndpointKind.Mcp, enable: true, configPath, output, error, cancellationToken);

    /// <summary>Disables the embedded MCP endpoint (twin of <see cref="EnableMcpAsync"/>): flips
    /// <c>mcp_enabled</c> FALSE live and, when exposed, best-effort removes the scoped firewall rule (elevated) or
    /// prints the removal as a handoff. A firewall-removal failure is non-fatal.</summary>
    [SupportedOSPlatform("windows")]
    public static Task<int> DisableMcpAsync(
        string? configPath, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        ToggleEndpointAsync(EndpointKind.Mcp, enable: false, configPath, output, error, cancellationToken);

    /// <summary>Enables the embedded read-only web dashboard endpoint (twin of <see cref="EnableMcpAsync"/> for
    /// <c>web_enabled</c> + the web firewall rule).</summary>
    [SupportedOSPlatform("windows")]
    public static Task<int> EnableWebAsync(
        string? configPath, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        ToggleEndpointAsync(EndpointKind.Web, enable: true, configPath, output, error, cancellationToken);

    /// <summary>Disables the embedded web dashboard endpoint (twin of <see cref="DisableMcpAsync"/> for
    /// <c>web_enabled</c> + the web firewall rule).</summary>
    [SupportedOSPlatform("windows")]
    public static Task<int> DisableWebAsync(
        string? configPath, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        ToggleEndpointAsync(EndpointKind.Web, enable: false, configPath, output, error, cancellationToken);

    /// <summary>The shared body of the four endpoint-toggle verbs: load + managed-mode guard + owner-credential
    /// build (mirroring <see cref="PrintViewerConnectionAsync"/>), a targeted <c>config_service</c> UPDATE (0
    /// rows = an unseeded store), the live-apply note, the firewall step, and the "darling.json enabled is only
    /// the seed" UX note. Never touches config_version (the self-bump trigger owns it) or the OTHER endpoint's flag.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task<int> ToggleEndpointAsync(
        EndpointKind endpoint, bool enable, string? configPath, TextWriter output, TextWriter error, CancellationToken cancellationToken)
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

        var verb = VerbName(endpoint, enable);
        var endpointLabel = endpoint == EndpointKind.Mcp ? "MCP" : "web dashboard";
        var column = endpoint == EndpointKind.Mcp ? "mcp_enabled" : "web_enabled";
        var seedKey = endpoint == EndpointKind.Mcp ? "mcp.enabled" : "web.enabled";

        /* Managed-mode guard (mirrors PrintViewerConnectionAsync): the owner credential + firewall reconcile are
           managed concerns. In BYO the operator's own PostgreSQL holds config_service — toggle it there. */
        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        if (!postgres.Managed)
        {
            error.WriteLine(ByoEndpointToggleMessage(verb, column, enable));
            return 1;
        }

        /* The OWNER connection (the service's own superuser credential) — null until the worker's first run has
           written the DPAPI-protected credential (i.e. the service has never initialized the store). A credential
           file that is there but cannot be read or unprotected is a setup problem, not a crash (#4744). */
        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres));
            return 1;
        }

        /* The TARGETED store write. A DIRECT config_service UPDATE self-bumps config_version via the BEFORE-UPDATE
           trigger, so the worker hot-reloads within one sweep — we never touch config_version ourselves.

           #2414: the statement RETURNS the endpoint's port, so the firewall step below scopes its rule to the port
           the endpoint actually BINDS instead of to darling.json's first-run seed. It is a scalar read of the row
           this verb just wrote, in the same round trip, under the same lock — and it doubles as the seeded check,
           since a RETURNING that yields no row is the 0-rows-updated case. Note what this makes structurally
           impossible: the store is unreachable, and the verb has already returned 1 before any firewall command is
           built, so these two verbs can never open a port on a guessed number. */
        var sql = EndpointToggleSql(endpoint, enable);
        object? returnedPort;
        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            await connection.OpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
            returnedPort = await command.ExecuteScalarAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not update the control-plane store: {ex.Message}");
            return 1;
        }

        if (returnedPort is null or DBNull)
        {
            error.WriteLine(
                "The control-plane store is not seeded yet (config.config_service has no id=1 row) — start the " +
                "PerformanceMonitor Darling service once so it seeds the store, then re-run this command.");
            return 1;
        }

        var storePort = Convert.ToInt32(returnedPort, CultureInfo.InvariantCulture);

        output.WriteLine(
            $"{endpointLabel} endpoint {(enable ? "ENABLED" : "DISABLED")} in the control-plane store " +
            $"(config.config_service.{column} = {(enable ? "true" : "false")}).");
        output.WriteLine(
            "The running service applies this LIVE within one collection sweep (the write self-bumps the reload " +
            "beacon) — no restart needed.");

        /* An enabled endpoint with no token and no allowTokenlessLoopback does not start (the host logs why at every
           service start); say so here too, where the operator has just turned it on. */
        if (enable && EnableTokenNote(endpoint == EndpointKind.Mcp, config) is { } tokenNote)
        {
            output.WriteLine(tokenNote);
        }

        if (enable)
        {
            WriteEnableNextSteps(endpoint == EndpointKind.Mcp, config, storePort, output);
        }

        /* #2414: the SAME resolver the two host supervisors bind on, fed the row this verb just wrote. It carries
           the provenance as well as the value, so the firewall step can state on whose authority it picked a port
           and flag a file/store disagreement instead of silently acting on one. */
        var toggle = DarlingHostBinding.ResolveEndpointToggle(
            (enable, storePort),
            endpoint == EndpointKind.Mcp ? config.Mcp.Enabled : config.Web.Enabled,
            endpoint == EndpointKind.Mcp ? config.Mcp.Port : config.Web.Port);

        await ReconcileEndpointFirewallAsync(endpoint, enable, config, toggle, output, error, cancellationToken);

        output.WriteLine();
        output.WriteLine(
            $"NOTE: '{seedKey}' in darling.json is only the FIRST-RUN seed, not the live switch. After the first run " +
            $"the store (config.config_service.{column}) is authoritative — which is exactly what this command changed.");

        return 0;
    }

    /// <summary>The four endpoint-toggle SQL strings, selected by (endpoint, enable) — the routing the public verbs share.</summary>
    private static string EndpointToggleSql(EndpointKind endpoint, bool enable) => (endpoint, enable) switch
    {
        (EndpointKind.Mcp, true) => EnableMcpStoreSql,
        (EndpointKind.Mcp, false) => DisableMcpStoreSql,
        (EndpointKind.Web, true) => EnableWebStoreSql,
        (EndpointKind.Web, false) => DisableWebStoreSql,
        _ => throw new ArgumentOutOfRangeException(nameof(endpoint)),
    };

    /// <summary>What a bring-your-own deployment is told instead of a toggle: the flags live in the operator's own PostgreSQL and the UPDATE is the whole procedure.
    /// Shared with the platform guard (#2626), which a non-Windows operator actually reaches.</summary>
    private static string ByoEndpointToggleMessage(string verb, string column, bool enable) =>
        $"{verb} applies to the managed store only. In bring-your-own mode (postgres.connectionString), the "
        + $"endpoint enable flags live in YOUR PostgreSQL's config.config_service ({column}) — toggle them "
        + $"there:\n    UPDATE config.config_service SET {column} = {(enable ? "true" : "false")};\n"
        + "The service picks that up within one sweep; no restart is needed.";

    /// <summary>The message for an endpoint-toggle verb invoked on a non-Windows host (#2626).
    /// "Requires Windows" alone misleads: the DPAPI owner credential and the firewall reconcile are both MANAGED-mode concerns,
    /// and a non-Windows deployment is bring-your-own, where one UPDATE turns the dashboard on.
    /// The config is loaded here, best effort, only to pick the sentence. A config that cannot be loaded, or a managed one, gets the platform sentence.</summary>
    public static int WriteEndpointVerbPlatformRefusal(
        bool isMcp, bool enable, string? configPath, TextWriter error)
    {
        var endpoint = isMcp ? EndpointKind.Mcp : EndpointKind.Web;
        var verb = VerbName(endpoint, enable);
        var column = isMcp ? "mcp_enabled" : "web_enabled";

        var managed = true;
        try
        {
            managed = DarlingConfig.Load(configPath).Postgres?.Managed ?? true;
        }
        catch
        {
            /* Deliberately swallowed: this method exists to pick a sentence, and a config we cannot read is
               not a reason to fail differently than we already are. */
        }

        error.WriteLine(managed
            ? $"{verb} requires Windows (DPAPI + firewall)."
            : ByoEndpointToggleMessage(verb, column, enable));

        return 1;
    }

    /// <summary>The verb spelling for a toggle (for error + handoff text).</summary>
    private static string VerbName(EndpointKind endpoint, bool enable) => (endpoint, enable) switch
    {
        (EndpointKind.Mcp, true) => "--enable-mcp",
        (EndpointKind.Mcp, false) => "--disable-mcp",
        (EndpointKind.Web, true) => "--enable-web",
        (EndpointKind.Web, false) => "--disable-web",
        _ => throw new ArgumentOutOfRangeException(nameof(endpoint)),
    };

    /// <summary>#9894: whether the host keeps an endpoint on loopback only because the own store gives it no login of its own:
    /// the resolver's <c>DedicatedLoginRequired</c>, or <c>OwnerUserUnknown</c> (postgres.connectionString names no user, so the names cannot prove the two logins differ).
    /// Either holds whenever the listen is a network address. The name-level rule, since the CLI does not connect to the store: the host also refuses a login its probe finds privileged.</summary>
    internal static bool DedicatedLoginRefusesExposure(DarlingConfig config, bool mcp) =>
        (mcp
            ? (DarlingHostBinding.BindReason)(int)DarlingMcpHostService.ResolveMcpBind(config.Mcp, config.Postgres, frontDoor: config.IsFrontDoor).Reason
            : DarlingWebHostService.ResolveWebBind(config.Web, config.Postgres, frontDoor: config.IsFrontDoor).Reason)
        is DarlingHostBinding.BindReason.DedicatedLoginRequired or DarlingHostBinding.BindReason.OwnerUserUnknown;

    /// <summary>The line for the refusal <see cref="DedicatedLoginRefusesExposure(DarlingConfig, bool)"/> found: which of its two causes it is.</summary>
    private static string DedicatedLoginRefusalText(DarlingConfig config, bool mcp)
    {
        var surface = mcp ? DarlingStoreLogins.Surface.Mcp : DarlingStoreLogins.Surface.Web;
        return DarlingStoreLogins.CheckLoginNames(surface, config.Postgres) == DarlingStoreLogins.LoginNameCheck.OwnerUserUnknown
            ? DarlingStoreLogins.OwnerUserUnknownText(surface)
            : DarlingStoreLogins.DedicatedLoginRequiredText(surface, refusing: true);
    }

    private static bool DedicatedLoginRefusesExposure(EndpointKind endpoint, DarlingConfig config) =>
        DedicatedLoginRefusesExposure(config, endpoint == EndpointKind.Mcp);

    /// <summary>The firewall half of a toggle (defense in depth, never the boundary: pg_hba, the token and the in-app CIDR check are).
    /// Acts only when the endpoint's network block opts into LAN exposure (<see cref="DarlingNetwork.IsExposedListenAddress"/>), with the host start-up check's rule names and command builders.
    /// Elevated runs the rule, otherwise it prints the command: a non-elevated shell is a handoff, never a failure.
    /// #2414: the port comes from <paramref name="toggle"/> (the control plane), not the first-run seed in <c>config.Mcp.Port</c> or <c>config.Web.Port</c>.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task ReconcileEndpointFirewallAsync(
        EndpointKind endpoint, bool enable, DarlingConfig config, DarlingHostBinding.EndpointToggle toggle,
        TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var (section, surface, filePort, listen, allowFrom) = endpoint == EndpointKind.Mcp
            ? ("mcp", "MCP", config.Mcp.Port, config.Mcp.Network?.Listen, config.Mcp.Network?.AllowFrom)
            : ("web", "web dashboard", config.Web.Port, config.Web.Network?.Listen, config.Web.Network?.AllowFrom);

        var port = toggle.Port;
        var ruleName = endpoint == EndpointKind.Mcp
            ? DarlingMcpHostService.McpFirewallRuleName(port)
            : DarlingWebHostService.WebFirewallRuleName(port);

        /* #9894: a rule is planned for a surface the host will expose. On a store the service does not manage the host keeps a surface on
           loopback when it has no login of its own, so ENABLE plans nothing for it, by the resolver's name-level answer (the CLI does not
           connect). A disable still sweeps by the listen address: a rule opened before the refusal began is removed. */
        var dedicatedLoginRefuses = enable && DedicatedLoginRefusesExposure(endpoint, config);
        var exposed = DarlingNetwork.IsExposedListenAddress(listen) && !dedicatedLoginRefuses;
        var plan = ClassifyFirewallPlan(exposed, IsElevated());

        output.WriteLine();
        if (plan == EndpointFirewallPlan.LoopbackNoAction)
        {
            output.WriteLine(dedicatedLoginRefuses
                ? "Firewall: the service keeps this endpoint on LOOPBACK ONLY, so no firewall change is needed. "
                  + DedicatedLoginRefusalText(config, endpoint == EndpointKind.Mcp)
                : enable
                    ? "Firewall: this endpoint has no LAN-exposure block, so it binds LOOPBACK ONLY — no firewall change is " +
                      "needed. To expose it on the LAN, run --configure-network (which writes the listen/allowFrom/token block)."
                    : "Firewall: this endpoint is loopback-only — there is no scoped firewall rule to remove.");
            return;
        }

        /* #1646: parse allowFrom as a CIDR (a LIST since #5288) BEFORE it can reach a PowerShell -Command string,
           and pass the parser's canonical form — the posture every other BuildFirewallEnableCommand caller already had.
           An unparseable value is refused outright: the firewall is NOT touched and nothing is printed for an
           operator to paste into an elevated shell, because the injected text would run either way (this verb
           runs the command itself when elevated, and hands it to a human to run elevated when it is not). */
        var canonicalCidr = "";
        if (enable)
        {
            switch (ClassifyAllowFrom(allowFrom, out canonicalCidr))
            {
                case EndpointAllowFromVerdict.Missing:
                    /* Non-loopback listen but no allowFrom CIDR: the service itself would fail-close this to loopback, so
                       there is nothing to open. Point at the wizard rather than emit a malformed New-NetFirewallRule. */
                    output.WriteLine(
                        $"Firewall: the network block sets listen '{listen}' but no allowFrom (one CIDR, or several separated by commas), so the service will bind " +
                        "loopback-only until it is completed. Run --configure-network to finish the block; not opening the firewall.");
                    return;

                case EndpointAllowFromVerdict.Invalid:
                    error.WriteLine(
                        $"Firewall: allowFrom in darling.json is not a valid CIDR list, so NO firewall change was made and no " +
                        "command is being printed to run by hand. The endpoint toggle itself already succeeded; the service " +
                        "will bind loopback-only until allowFrom is fixed. Expected one address/prefix (e.g. 192.168.1.0/24 " +
                        "or 2001:db8::/32) or several separated by commas (e.g. 10.8.0.0/16,192.168.1.5/32); an empty entry " +
                        "(a doubled or trailing comma) is refused, and host bits are masked rather than refused " +
                        "(192.168.1.5/24 means 192.168.1.0/24). Run --configure-network to rewrite the block.");
                    return;
            }
        }

        /* #2414: state which plane named the port BEFORE doing anything with it. Here the control plane always
           answered — the caller could not have got this far otherwise — so this is either a confirmation or the
           report of a file/store disagreement the operator has never been shown. Only on ENABLE: a disable sweeps
           every port of the surface, so which one the store named decides nothing and claiming otherwise would be
           a line that describes work this verb is not doing. */
        if (enable)
        {
            output.WriteLine(DarlingHostBinding.DescribeFirewallPortAuthority(toggle, section, surface, filePort, null));
        }

        /* #2414, the security half: sweep EVERY port of this surface before ensuring the desired rule, rather than
           reconciling the one exact DisplayName. The port lives in the rule's name, so moving a port does not
           update a rule — it creates a second one and strands the first as an inbound allow rule on a port nothing
           serves. Exact-name reconciliation can by construction never reach that rule; it is not even aware of it.
           The wildcard comes from DarlingFirewallCheck.SurfaceRuleWildcard, which returns the name UNCHANGED when
           it does not parse, so the widening is provably confined to other ports of THIS surface and can never
           reach a rule this product did not create. --configure-firewall has swept this way since #1771; the
           toggle verbs, which are the ones an operator reaches for after changing a port, did not. */
        var wildcard = DarlingFirewallCheck.SurfaceRuleWildcard(ruleName);
        var sweepCommand = DarlingManagedPostgres.BuildFirewallSweepCommand(wildcard);
        var openCommand = enable
            ? DarlingManagedPostgres.BuildFirewallEnableCommand(ruleName, port, canonicalCidr)
            : null;

        if (plan == EndpointFirewallPlan.RunElevated)
        {
            /* Its own step, never concatenated ahead of the open: the sweep command ends in `exit 0` and would
               otherwise terminate the shell before the rule was created. A failure in either step is reported with
               the exact command and is non-fatal — the store toggle already succeeded. */
            await TryRunFirewallStepAsync(
                sweepCommand,
                enable
                    ? $"Firewall: cleared any previous {surface} rule matching '{wildcard}'."
                    : $"Firewall: removed every {surface} rule matching '{wildcard}'.",
                $"Firewall: could not remove the rule(s) matching '{wildcard}'",
                output, error, FirewallShell.Machine, cancellationToken);

            if (openCommand is not null)
            {
                await TryRunFirewallStepAsync(
                    openCommand,
                    $"Firewall rule '{ruleName}' opened (TCP {port}, inbound, from {canonicalCidr}).",
                    $"Firewall rule open did not confirm for '{ruleName}'",
                    output, error, FirewallShell.Machine, cancellationToken);
            }

            return;
        }

        /* Handoff (not elevated) — the store toggle already succeeded; print the exact commands to run elevated. */
        output.WriteLine(enable
            ? "Firewall: this shell is not elevated, so the endpoint was enabled but its firewall rule was NOT opened. " +
              "Run these in an ELEVATED PowerShell — the first clears any rule left on a previously configured port, " +
              "the second opens this one (scoped to the port + CIDR):"
            : "Firewall: this shell is not elevated, so the firewall rule was NOT removed. Run this in an ELEVATED " +
              "PowerShell to close the port (it covers every port this surface has ever been configured on):");
        output.WriteLine("  " + sweepCommand);
        if (openCommand is not null)
        {
            output.WriteLine("  " + openCommand);
        }
    }

    /* ================================================================================================
       --configure-firewall: the ELEVATED owner of every scoped Darling firewall rule (#1771).

       The service runs as an unprivileged virtual account and CANNOT create firewall rules. It used to try
       on every start anyway, failing "Access is denied" each time; on a fresh networked install — the normal
       deployment mode — that meant the rule was never created at all and remote clients were simply blocked.
       Rule management therefore belongs to the elevated context that already exists: install-darling.ps1
       calls this verb, uninstall-darling.ps1 removes the rules, and the running service only VERIFIES
       (DarlingFirewallCheck).

       It reconciles all THREE surfaces (store, MCP, web) in one pass. #2414 gave it ONE optional store read:
       the MCP and web PORTS are control-plane-authoritative (config_service.mcp_port/web_port), and naming a
       rule from darling.json's seed opened one port while the endpoint served another. The read is best-effort
       and never a precondition — this verb still has to work at install time, before the store exists, where
       the file's port is the value the store will be seeded WITH. When the read fails, the verb says which port
       it used and why, and it never falls back silently: see TryReadEndpointTogglesAsync.

       #2436 followed the same read one step further, into what the verb is entitled to DO with it. The store
       row carries an enable flag as well as a port, so a surface the control plane has switched off gets its
       rule removed rather than opened — the posture --disable-mcp already had, which this verb used to undo on
       every upgrade (see DescribeDisabledSurface). And when the read FAILS, the verb stops removing a
       LAN-exposed surface's existing rules at all — neither the port nor the enable flag is knowable then, and
       both are ways to end up deleting the rule the endpoint is actually being served on. It still creates the
       file's rule, which is what a fresh install needs (see FirewallRulePlan.SweepOtherPorts).
       ================================================================================================ */

    /// <summary>What <c>--configure-firewall</c> will do to one surface's rule.</summary>
    public enum FirewallRuleAction
    {
        /// <summary>The config exposes this surface on the LAN — create/refresh the scoped allow rule.</summary>
        Open,

        /// <summary>The surface is loopback-only (by config, or fail-closed by its own resolver) — the desired
        /// state is NO rule. Removal is idempotent, so this is also the no-op for a rule that never existed.</summary>
        Remove,
    }

    /// <summary>One surface's desired firewall state. <paramref name="Note"/> is non-null only where the reason is not self-evident.
    /// <paramref name="PortNote"/> (#2414) says which plane supplied <paramref name="Port"/>, and is non-null only on an Open plan.
    /// <para><paramref name="SweepOtherPorts"/> (#2436) permits removing this surface's rules on other ports, collecting a rule stranded by a port change.
    /// It is withheld for a surface darling.json exposes on the LAN when the control plane could not be read: the port and <c>enabled</c> are guesses there,
    /// and the wildcard could delete the rule the live endpoint is served on.</para>
    /// <para>The other half always sweeps: exposure is decided by the file-only <c>mcp.network</c> and <c>web.network</c> (#2389), and the store surface's <c>postgres.port</c> has no config_service column.</para></summary>
    public readonly record struct FirewallRulePlan(
        string Surface, string RuleName, int Port, FirewallRuleAction Action, string? Cidr, string? Note, string? PortNote,
        bool SweepOtherPorts = true);

    /// <summary>PURE desired-state for all three rules, so the decision pins without a live firewall.
    /// Each surface uses the resolver the running service fail-closes on (<see cref="DarlingManagedPostgres.ResolveNetworkExposure"/>,
    /// <see cref="DarlingMcpHostService.ResolveMcpBind"/>, <see cref="DarlingWebHostService.ResolveWebBind"/>), so a config the service degrades to loopback gets no open port.
    /// BYO mode resolves loopback for MCP and web and skips the store.
    /// #2414: MCP and web ports come from <paramref name="mcpStore"/> and <paramref name="webStore"/> when readable, else darling.json's seed with a <see cref="FirewallRulePlan.PortNote"/>.</summary>
    [SupportedOSPlatform("windows")]
    public static IReadOnlyList<FirewallRulePlan> PlanFirewallRules(
        DarlingConfig config,
        (bool Enabled, int Port)? mcpStore = null,
        (bool Enabled, int Port)? webStore = null,
        string? storeUnavailableReason = null)
    {
        var plans = new List<FirewallRulePlan>();
        var managed = config.Postgres?.Managed ?? false;
        var postgresConfig = config.Postgres ?? new PostgresConfig();

        if (managed && config.Postgres is not null)
        {
            var (certPath, keyPath) = ResolveStoreCertPaths(config.Postgres);
            var store = DarlingManagedPostgres.ResolveNetworkExposure(config.Postgres.Network, certPath, keyPath);
            plans.Add(new FirewallRulePlan(
                "store",
                DarlingManagedPostgres.StoreFirewallRuleName(config.Postgres.Port),
                config.Postgres.Port,
                store.Exposed ? FirewallRuleAction.Open : FirewallRuleAction.Remove,
                store.Exposed ? store.Cidr : null,
                store.DegradeReason,
                null,
                /* postgres.port is file-only — there is no config_service column able to disagree with it — so
                   this surface's port is never a guess and the sweep is always authoritative. */
                SweepOtherPorts: true));
        }

        /* #2414: the SAME resolver the MCP/web supervisors bind on, so the rule this verb writes is named for the
           port the endpoint serves. A null store answer resolves to the file value with Origin = File, which the
           describer turns into the loud fallback disclosure rather than a silent guess. */
        var mcpToggle = DarlingHostBinding.ResolveEndpointToggle(mcpStore, config.Mcp.Enabled, config.Mcp.Port);
        var mcpBind = DarlingMcpHostService.ResolveMcpBind(config.Mcp, postgresConfig, frontDoor: config.IsFrontDoor);
        var mcpExposed = mcpBind.Mode == DarlingMcpHostService.McpBindMode.NetworkAndLoopback;
        var mcpOpen = mcpExposed && mcpToggle.Enabled;
        plans.Add(new FirewallRulePlan(
            "MCP",
            DarlingMcpHostService.McpFirewallRuleName(mcpToggle.Port),
            mcpToggle.Port,
            mcpOpen ? FirewallRuleAction.Open : FirewallRuleAction.Remove,
            mcpOpen ? CanonicalCidrOrNull(config.Mcp.Network?.AllowFrom) : null,
            mcpOpen
                ? null
                : mcpExposed
                    ? DescribeDisabledSurface(mcpToggle, "mcp", storeUnavailableReason)
                    : DescribeLoopbackReason(mcpBind.Reason, "mcp"),
            mcpOpen
                ? DarlingHostBinding.DescribeFirewallPortAuthority(mcpToggle, "mcp", "MCP", config.Mcp.Port, storeUnavailableReason)
                : null,
            /* NOT !mcpOpen: a Remove reached because the FILE said disabled is exactly as much a guess as a
               stale port, because --enable-mcp and the Viewer write only the store. mcpExposed is the half
               that is certain — network.* is file-only, so the control plane can never expose what the file
               does not. */
            SweepOtherPorts: !mcpExposed || mcpToggle.Origin == DarlingHostBinding.EndpointToggleOrigin.ControlPlane));

        var webToggle = DarlingHostBinding.ResolveEndpointToggle(webStore, config.Web.Enabled, config.Web.Port);
        var webBind = DarlingWebHostService.ResolveWebBind(config.Web, postgresConfig, frontDoor: config.IsFrontDoor);
        var webExposed = webBind.Mode == DarlingHostBinding.BindMode.NetworkAndLoopback;
        var webOpen = webExposed && webToggle.Enabled;
        plans.Add(new FirewallRulePlan(
            "web dashboard",
            DarlingWebHostService.WebFirewallRuleName(webToggle.Port),
            webToggle.Port,
            webOpen ? FirewallRuleAction.Open : FirewallRuleAction.Remove,
            webOpen ? CanonicalCidrOrNull(config.Web.Network?.AllowFrom) : null,
            webOpen
                ? null
                : webExposed
                    ? DescribeDisabledSurface(webToggle, "web", storeUnavailableReason)
                    : DescribeLoopbackReason((DarlingMcpHostService.McpBindReason)webBind.Reason, "web"),
            webOpen
                ? DarlingHostBinding.DescribeFirewallPortAuthority(webToggle, "web", "web dashboard", config.Web.Port, storeUnavailableReason)
                : null,
            SweepOtherPorts: !webExposed || webToggle.Origin == DarlingHostBinding.EndpointToggleOrigin.ControlPlane));

        return plans;
    }

    /// <summary>The parser's canonical CIDR list (one CIDR, or CIDRs joined by commas, #5288), or null when it
    /// will not parse. The bind resolvers have already refused exposure in the null case, so an Open plan always
    /// carries a real list; this never forwards the
    /// caller's raw string into a PowerShell command (#1646).</summary>
    private static string? CanonicalCidrOrNull(string? allowFrom) =>
        ClassifyAllowFrom(allowFrom, out var canonical) == EndpointAllowFromVerdict.Valid ? canonical : null;

    /// <summary>Why a surface configured for LAN exposure still gets no rule: it is switched OFF (#2436), so nothing is behind the port.
    /// A rule left open would be re-opened by the next <c>--configure-firewall</c> (every upgrade runs it), so the disable verb would not stay done (#2414).
    /// <para>Two messages, as in <see cref="DarlingHostBinding.DescribeFirewallPortAuthority"/>: <c>Origin == File</c> is not "fresh install",
    /// because <see cref="TryReadEndpointTogglesAsync"/> collapses every connection failure into one answer, so a box with an unreachable store may hold <c>mcp_enabled = true</c>.</para></summary>
    private static string DescribeDisabledSurface(
        DarlingHostBinding.EndpointToggle toggle, string section, string? storeUnavailableReason)
        => toggle.Origin == DarlingHostBinding.EndpointToggleOrigin.ControlPlane
            ? $"{section}.network exposes this endpoint, but the CONTROL PLANE has it off "
                + $"(config.config_service.{section}_enabled = false), so the service does not start it and no rule "
                + $"belongs on that port — turn it on with --enable-{section} or in the Viewer's Settings, then "
                + "re-run --configure-firewall from an elevated prompt"
            : $"{section}.network exposes this endpoint, but the control plane could NOT be read "
                + $"({storeUnavailableReason ?? "reason unknown"}), so this run goes on darling.json's "
                + $"{section}.enabled = false and opens nothing. On a box whose store has never been written — the "
                + $"normal state at install time — that is right: config.config_service.{section}_enabled is SEEDED "
                + "from this value, so the endpoint will not start. On a box that has run before it may be stale, "
                + $"because --enable-{section} and the Viewer's Settings write only the control plane and never back "
                + "to the file; if the endpoint IS enabled there, re-run --configure-firewall once the store is up "
                + "and it will open the port";

    /// <summary>Why a surface is loopback-only, when the reason is a DEGRADE worth printing. A plain
    /// loopback-by-default config is the normal case and gets no note.</summary>
    private static string? DescribeLoopbackReason(DarlingMcpHostService.McpBindReason reason, string section) =>
        reason switch
        {
            DarlingMcpHostService.McpBindReason.TokenMissing =>
                $"{section}.network is set but its token is missing or unreadable, so the service fail-closes this endpoint to loopback",
            DarlingMcpHostService.McpBindReason.AllowFromInvalid =>
                $"{section}.network.allowFrom is missing, is not a valid CIDR list (every entry in CIDR form, with each IPv4 address written as four plain decimal numbers (no leading zeros) and no IPv6 zone index), or has an entry whose address family does not match listen, so the service fail-closes this endpoint to loopback",
            DarlingMcpHostService.McpBindReason.DedicatedLoginRequired =>
                DarlingStoreLogins.DedicatedLoginRequiredText(
                    section == "mcp" ? DarlingStoreLogins.Surface.Mcp : DarlingStoreLogins.Surface.Web, refusing: true),
            DarlingMcpHostService.McpBindReason.OwnerUserUnknown =>
                DarlingStoreLogins.OwnerUserUnknownText(section == "mcp" ? DarlingStoreLogins.Surface.Mcp : DarlingStoreLogins.Surface.Web),
            _ => null,
        };

    /// <summary>What the NOT-elevated <c>--configure-firewall</c> branch owes the operator for one surface
    /// (#2445), and therefore whether an elevated shell really has work to do.</summary>
    public enum FirewallHandoff
    {
        /// <summary>Nothing to hand over — the desired state already holds, or this run is not entitled to ask
        /// for the change. Prints no command and does not make the verb fail.</summary>
        Nothing,

        /// <summary>A rule has to be CREATED. Prints the enable command and fails the verb, exactly as this
        /// branch always has for an Open plan.</summary>
        OpenCommand,

        /// <summary>A rule the desired state forbids was FOUND by the read-only probe. Prints the same sweep
        /// command the elevated path would have run, and fails the verb — there is measured elevated work.</summary>
        SweepCommand,

        /// <summary>The probe could not answer, so whether such a rule exists is unknown. Prints the sweep
        /// command, because it is a no-op when there is nothing to remove and the operator can only act on what
        /// they are handed — but does NOT fail the verb. An exit code here is a claim about the FIREWALL, and
        /// "the probe did not answer" is not one.</summary>
        SweepCommandUnverified,
    }

    /// <summary>PURE: what the not-elevated branch owes ONE plan. <paramref name="rulesFound"/> is the read-only probe's answer for the surface's wildcard (null when it could not answer), consulted only for a Remove.
    /// An Open plan needs no probe, the enable command is idempotent. A Remove turns on whether a rule is actually there: gating on <c>Note is not null</c> would print a sweep for a surface
    /// that never had a rule and stay silent about a stale loopback rule (<see cref="FirewallRuleVerdict.LoopbackStaleRule"/>).
    /// A withheld sweep (#2436) hands over nothing, since the command could remove the rule the live endpoint is served on. <see cref="FirewallRulePlan.Note"/> says why.</summary>
    public static FirewallHandoff ClassifyNotElevatedHandoff(
        FirewallRuleAction action, bool sweepOtherPorts, bool? rulesFound) =>
        action == FirewallRuleAction.Open ? FirewallHandoff.OpenCommand
        : !sweepOtherPorts ? FirewallHandoff.Nothing
        : rulesFound switch
        {
            true => FirewallHandoff.SweepCommand,
            false => FirewallHandoff.Nothing,
            _ => FirewallHandoff.SweepCommandUnverified,
        };

    /// <summary>PURE: whether a not-elevated run has to report failure: true only where an elevated shell really has work to do.
    /// <para><see cref="FirewallHandoff.SweepCommandUnverified"/> does not count. A non-zero exit is a signal other things act on (<c>install-darling.ps1</c> prints a re-run banner),
    /// and reporting "the probe did not answer" would report drift the run never saw. The running service probes the same rule on every start and WARNs a stale one
    /// (<see cref="DarlingFirewallCheck"/>).</para></summary>
    public static bool NotElevatedRunHasWork(IEnumerable<FirewallHandoff> handoffs) =>
        handoffs.Any(h => h is FirewallHandoff.OpenCommand or FirewallHandoff.SweepCommand);

    /// <summary>Read-only "does ANY rule for this surface exist" for the not-elevated branch (#2445). True or false when the probe answered, null when it could not. Never throws except on cancellation.
    /// It probes <see cref="DarlingFirewallCheck.SurfaceRuleWildcard"/>, the wildcard the elevated sweep deletes by, with <see cref="DarlingFirewallCheck.BuildProbeCommand"/>.
    /// <c>Get-NetFirewallRule</c> needs no elevation, unlike writes.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task<bool?> ProbeSurfaceRulesAsync(string wildcard, FirewallShell shell, CancellationToken cancellationToken)
    {
        try
        {
            var (exitCode, psOutput) = await shell.RunPowerShell(
                DarlingFirewallCheck.BuildProbeCommand(wildcard), cancellationToken);

            /* The probe exits 0 for BOTH answers, so a non-zero exit means the probe itself broke; do not read
               a count out of a run that failed. Same reasoning as DarlingFirewallCheck.CheckAsync. */
            return exitCode == 0 ? DarlingFirewallCheck.TryParseProbeOutput(psOutput) : null;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception)
        {
            /* A missing or broken powershell.exe is "could not tell", never "no rule" — guessing absence would
               manufacture a clean bill of health for a firewall this run never read. */
            return null;
        }
    }

    /// <summary>Creates or removes every scoped Darling firewall rule so the live firewall matches darling.json.
    /// Requires elevation and is idempotent, so <c>install-darling.ps1</c> re-runs it on every upgrade. Returns 0 when the firewall ends up matching the config, 1 when it could not be made to.</summary>
    [SupportedOSPlatform("windows")]
    public static async Task<int> ConfigureFirewallAsync(
        string? configPath, TextWriter output, TextWriter error, CancellationToken cancellationToken)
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

        return await ConfigureFirewallAsync(config, output, error, FirewallShell.Machine, cancellationToken);
    }

    /// <summary>What <c>--configure-firewall</c> asks of the machine, as one seam (#9788): whether the shell is elevated, how a PowerShell command runs,
    /// and how the control plane's endpoint toggles are read. The verb runs through <see cref="Machine"/>.
    /// <c>Darling.Tests</c> passes a recording shell instead, so the verb is observable without an elevated Windows host, a live firewall or a store.</summary>
    internal sealed class FirewallShell
    {
        public required Func<bool> IsElevated { get; init; }

        public required Func<string, CancellationToken, Task<(int ExitCode, string Output)>> RunPowerShell { get; init; }

        public required Func<DarlingConfig, CancellationToken, Task<((bool Enabled, int Port)? Mcp, (bool Enabled, int Port)? Web, string? Unavailable)>> ReadEndpointToggles { get; init; }

        /// <summary>The real machine: this process's token, powershell.exe, and the managed store.</summary>
        [SupportedOSPlatform("windows")]
        public static FirewallShell Machine => new()
        {
            IsElevated = () => DarlingCliCommands.IsElevated(),
            RunPowerShell = (command, token) => DarlingManagedPostgres.RunPowerShellAsync(command, token),
            ReadEndpointToggles = (config, token) => DarlingCliCommands.TryReadEndpointTogglesAsync(config, token),
        };
    }

    [SupportedOSPlatform("windows")]
    internal static async Task<int> ConfigureFirewallAsync(
        DarlingConfig config, TextWriter output, TextWriter error, FirewallShell shell, CancellationToken cancellationToken)
    {
        /* #2414: ask the control plane which ports the MCP/web endpoints are actually bound to, because that —
           not darling.json's seed — is what the rule has to be named for. BEST EFFORT on purpose. This verb is
           called by install-darling.ps1 before the service has ever run, when there is no store to ask and
           darling.json's port is the only truth there is (the store row is SEEDED from it), so requiring a
           reachable store would fail every fresh install. What it must not do is fall back QUIETLY: the plan
           carries a PortNote that names the port it used, why it could not do better, and what makes that port
           wrong, printed below on the same footing as the rules themselves. */
        var (mcpStore, webStore, storeUnavailable) = await shell.ReadEndpointToggles(config, cancellationToken);
        var plans = PlanFirewallRules(config, mcpStore, webStore, storeUnavailable);
        var toOpen = plans.Count(p => p.Action == FirewallRuleAction.Open);

        output.WriteLine("Reconciling the scoped Windows Firewall rules to match darling.json.");
        output.WriteLine(
            "These rules are managed HERE, elevated. The service account cannot create them by design, so the " +
            "running service only verifies them and reports what it finds.");
        output.WriteLine();

        /* Print the port provenance BEFORE the not-elevated branch below, so the operator who is about to paste
           these commands by hand can see which plane chose the ports baked into them. */
        var portNotes = plans.Select(p => p.PortNote).Where(n => n is not null).ToList();
        foreach (var note in portNotes)
        {
            output.WriteLine(note);
        }

        if (portNotes.Count > 0)
        {
            output.WriteLine();
        }

        if (!shell.IsElevated())
        {
            /* Not elevated. When nothing is exposed there is genuinely nothing to do and a hard failure would
               be a lie (and would fail an otherwise fine loopback install); when something IS exposed this is a
               real, actionable failure, so exit non-zero AND print every command to run by hand. */
            /* #2436: the per-surface notes, for EVERY plan and before either branch below. The elevated path
               prints them as it works; this path used to print none at all, so the operator who most needs
               them — the one who cannot act on them yet — was the one who never saw them. They are also the
               only place a surface says it is fully LAN-configured and switched OFF, which is a state that did
               not exist here before this change: "no rule is needed" would otherwise read as "your exposure
               config did not take", and in the mixed case a disabled surface's stale rule would be dropped
               silently while its exposed sibling got a command. */
            foreach (var plan in plans.Where(p => p.Note is not null))
            {
                output.WriteLine($"{plan.Surface}: {plan.Note}.");
            }

            /* #2445: MEASURE the Remove half instead of guessing at it. This branch used to print a command
               only for Open plans, so a run whose whole work was a removal said "nothing needs an open port",
               exited 0, and left a stale inbound allow rule sitting there with nothing offered to close it.
               #2436 made that shape ordinary rather than exotic — a surface is now a Remove when the control
               plane has it switched OFF, so it covers an admin who just ran --disable-mcp and re-ran this verb
               from a normal prompt.

               The read-only probe is what makes all three behaviours honest at once, and it is affordable here
               for a reason worth stating: Get-NetFirewallRule needs no elevation, so this branch could always
               have looked and simply never did. Without it the only gate available is a proxy for "a rule might
               exist", which would print sweep commands on every default loopback install and STILL miss a stale
               rule on a surface that has no note. With it, a clean box prints nothing extra and exits 0 exactly
               as before, and a box with a stale rule gets that rule's own sweep command and a non-zero exit.
               Only the Remove plans that are permitted to sweep are probed, so the cost is at most one bounded
               PowerShell round trip per such surface, on a path install-darling.ps1 cannot reach — it fails
               outright when not elevated, so the re-run banner this could have fired is not on that path. */
            var handoffs = new List<(FirewallRulePlan Plan, FirewallHandoff Handoff)>();
            foreach (var plan in plans)
            {
                bool? rulesFound = null;
                if (plan.Action == FirewallRuleAction.Remove && plan.SweepOtherPorts)
                {
                    rulesFound = await ProbeSurfaceRulesAsync(
                        DarlingFirewallCheck.SurfaceRuleWildcard(plan.RuleName), shell, cancellationToken);
                }

                handoffs.Add((plan, ClassifyNotElevatedHandoff(plan.Action, plan.SweepOtherPorts, rulesFound)));
            }

            if (handoffs.All(h => h.Handoff == FirewallHandoff.Nothing))
            {
                output.WriteLine(
                    "No endpoint wants an open port, and no scoped Darling rule is open that should not be, so " +
                    "there is nothing for an elevated shell to do. (This shell is not elevated, but reading the " +
                    "firewall does not need elevation — so that is measured, not assumed.)");
                return 0;
            }

            var hasWork = NotElevatedRunHasWork(handoffs.Select(h => h.Handoff));

            /* #5413: a run that returns 0 succeeded, and a successful run writes nothing to the error stream
               (Windows PowerShell 5.1 turns each stderr line into an error record). The handoff stays on stderr
               when it is confirmed work, because that run exits 1. */
            var handoffText = hasWork ? error : output;

            handoffText.WriteLine("This shell is not elevated, so NO firewall rule was changed. Run these in an ELEVATED PowerShell:");
            foreach (var (plan, handoff) in handoffs)
            {
                switch (handoff)
                {
                    case FirewallHandoff.OpenCommand:
                        handoffText.WriteLine("  " + DarlingManagedPostgres.BuildFirewallEnableCommand(plan.RuleName, plan.Port, plan.Cidr!));
                        break;

                    /* The same builder and the same wildcard the elevated path would have used, so the command
                       an operator pastes and the command the verb runs cannot drift apart. */
                    case FirewallHandoff.SweepCommand:
                        handoffText.WriteLine(
                            $"  # {plan.Surface}: a scoped rule is open on this surface and none belongs on any port.");
                        handoffText.WriteLine("  " + DarlingManagedPostgres.BuildFirewallSweepCommand(
                            DarlingFirewallCheck.SurfaceRuleWildcard(plan.RuleName)));
                        break;

                    case FirewallHandoff.SweepCommandUnverified:
                        handoffText.WriteLine(
                            $"  # {plan.Surface}: the read-only rule probe gave no usable answer, so this may be a no-op.");
                        handoffText.WriteLine("  " + DarlingManagedPostgres.BuildFirewallSweepCommand(
                            DarlingFirewallCheck.SurfaceRuleWildcard(plan.RuleName)));
                        break;

                    case FirewallHandoff.Nothing:
                    default:
                        break;
                }
            }

            if (!hasWork)
            {
                handoffText.WriteLine(
                    "Returning 0: nothing above is CONFIRMED work. The read-only probe could not answer for at " +
                    "least one surface, so those commands are offered as a precaution — and a non-zero exit is a " +
                    "claim about the firewall, which this run has no measurement to support.");
            }

            return hasWork ? 1 : 0;
        }

        var failures = 0;
        foreach (var plan in plans)
        {
            if (plan.Note is not null)
            {
                output.WriteLine($"{plan.Surface}: {plan.Note}.");
            }

            /* Sweep this surface's rules for EVERY port FIRST, as its own step. The port is part of the rule
               name, so changing a port does not update a rule — it makes a different one and strands the old as
               an inbound allow rule on a port nothing serves. Reconciling by exact name could never reach that.
               Its own step, not concatenated ahead of the open below, because the sweep command ends in exit 0
               and would otherwise terminate the shell before the rule was created.

               #2436: and the sweep's authority to remove OTHER ports comes from knowing which port is live. On
               an Open plan whose port fell back to darling.json's seed because the store could not answer, that
               is precisely the knowledge missing — a rule on another port is as likely to be the one the
               endpoint is being served on as it is to be stale, and removing it turns the elevated verb an
               operator was told to run into an outage of the surface it was meant to repair. That is not
               hypothetical: install-darling.ps1 runs this verb with the service STOPPED, so on an upgrade of a
               box whose port was moved in the Viewer it is the working rule that matched the wildcard. The
               enable command below removes its own exact DisplayName first, so declining the sweep costs
               nothing in idempotence — it defers the cleanup to a run that can see the control plane, which is
               what the installer's post-start reconcile is for. */
            var wildcard = DarlingFirewallCheck.SurfaceRuleWildcard(plan.RuleName);
            if (plan.SweepOtherPorts)
            {
                if (!await TryRunFirewallStepAsync(
                    DarlingManagedPostgres.BuildFirewallSweepCommand(wildcard),
                    plan.Action == FirewallRuleAction.Remove
                        ? $"{plan.Surface}: no rule belongs on any port (removed any '{wildcard}')."
                        : $"{plan.Surface}: cleared any previous rule matching '{wildcard}'.",
                    $"{plan.Surface}: could not remove the rule(s) matching '{wildcard}'",
                    output, error, shell, cancellationToken))
                {
                    failures++;
                }
            }
            else
            {
                output.WriteLine(plan.Action == FirewallRuleAction.Open
                    ? $"{plan.Surface}: leaving any rule on ANOTHER port alone. This run could not read the control " +
                      "plane, so it cannot tell a rule stranded by a port change from the rule the endpoint is " +
                      "actually being served on — re-run --configure-firewall with the service up to collect it."
                    : $"{plan.Surface}: leaving this surface's existing rules alone rather than removing them. " +
                      "darling.json exposes this endpoint and says it is switched off, but the --enable-* verbs and " +
                      "the Viewer write only the control plane, which this run could not read — so that off may be " +
                      "stale and the rule may be the one the endpoint is being served on. Nothing is listening while " +
                      "the service is stopped; re-run --configure-firewall with it up to reconcile.");
            }

            if (plan.Action == FirewallRuleAction.Remove)
            {
                /* Loopback-only: the desired state is no rule at all, on any port — the sweep WAS the work. */
                continue;
            }

            if (!await TryRunFirewallStepAsync(
                DarlingManagedPostgres.BuildFirewallEnableCommand(plan.RuleName, plan.Port, plan.Cidr!),
                $"{plan.Surface}: opened '{plan.RuleName}' (TCP {plan.Port}, inbound, from {plan.Cidr}).",
                $"{plan.Surface}: could not open the rule '{plan.RuleName}'",
                output, error, shell, cancellationToken))
            {
                failures++;
            }
        }

        output.WriteLine();
        if (failures > 0)
        {
            error.WriteLine($"{CountText.Plural(failures, "firewall rule")} could not be reconciled — see the commands above.");
            return 1;
        }

        /* Not "every endpoint is loopback-only" any more: since #2436 a surface is also a Remove when it is
           fully LAN-configured and the control plane has it switched OFF. That is the same misleading summary
           #2442 fixed one branch up, and the per-surface lines above already carry the real reason. */
        output.WriteLine(toOpen == 0
            ? "Done. No endpoint wants an open port, so no port was opened."
            : $"Done. {CountText.Plural(toOpen, "endpoint")} exposed on the LAN; {(toOpen == 1 ? "its scoped rule is" : "their scoped rules are")} in place.");
        return 0;
    }

    /// <summary>Best-effort read of the control plane's effective endpoint toggles for <c>--configure-firewall</c> (#2414). Returns nulls plus a reason on every failure and never throws except on cancellation.
    /// Not required: <c>install-darling.ps1</c> runs this elevated before <c>config.config_service</c> exists, and the store row is seeded from darling.json's ports, so the file is the future answer.
    /// The reason is printed because a port moved in the Viewer would otherwise get a rule for a port nothing serves (#2414). The read is bounded by <see cref="ServiceCommandDeadlines.CliStoreReadSeconds"/>.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task<((bool Enabled, int Port)? Mcp, (bool Enabled, int Port)? Web, string? Unavailable)>
        TryReadEndpointTogglesAsync(DarlingConfig config, CancellationToken cancellationToken)
    {
        var postgres = config.Postgres;
        if (postgres is null || !postgres.Managed)
        {
            /* BYO: config_service lives in the operator's own PostgreSQL and this verb holds no credential for it.
               Harmless in practice — LAN exposure for MCP/web is managed-mode only, so both surfaces plan Remove,
               which sweeps every port and needs no port at all. */
            return (null, null,
                "postgres.managed is false, so config.config_service lives in YOUR PostgreSQL and this verb has no credential for it");
        }

        string? connectionString;
        try
        {
            connectionString = DarlingManagedPostgres.TryBuildConnectionStringFromStoredCredential(postgres);
        }
        catch (Exception ex)
        {
            return (null, null, $"the stored store credential could not be read ({StoreCredentialFailureDetail(ex)})");
        }

        if (connectionString is null)
        {
            return (null, null,
                "the service has not initialized the managed store yet, so there is no owner credential to read it with");
        }

        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(TimeSpan.FromSeconds(ServiceCommandDeadlines.CliStoreReadSeconds));

        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            await connection.OpenAsync(budget.Token);
            await using var command = new NpgsqlCommand(ReadEndpointTogglesSql, connection)
            {
                /* ABOVE the CTS on purpose: the budget must win the race so the failure reports as
                   "did not answer within N seconds" rather than as Npgsql's stream message. */
                CommandTimeout = ServiceCommandDeadlines.CliBudgetBackstopSeconds,
            };
            await using var reader = await command.ExecuteReaderAsync(budget.Token);
            if (!await reader.ReadAsync(budget.Token))
            {
                return (null, null, "config.config_service has no id = 1 row yet — the service has never seeded the store");
            }

            return ((reader.GetBoolean(0), reader.GetInt32(1)), (reader.GetBoolean(2), reader.GetInt32(3)), null);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return (null, null,
                $"the store did not answer within {ServiceCommandDeadlines.CliStoreReadSeconds} seconds");
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            return (null, null, $"the store did not answer ({ex.Message})");
        }
    }

    /// <summary>Runs one reconcile step and reports it. Returns false on failure, after printing the exact
    /// command so an operator can finish by hand. Never throws except on cancellation.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task<bool> TryRunFirewallStepAsync(
        string command, string successLine, string failurePrefix, TextWriter output, TextWriter error, FirewallShell shell, CancellationToken cancellationToken)
    {
        try
        {
            var (exitCode, psOutput) = await shell.RunPowerShell(command, cancellationToken);
            if (exitCode == 0)
            {
                output.WriteLine(successLine);
                return true;
            }

            error.WriteLine($"{failurePrefix} (exit {exitCode}: {psOutput}). Run this by hand:");
            error.WriteLine("  " + command);
            return false;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            error.WriteLine($"{failurePrefix} ({ex.Message}). Run this by hand:");
            error.WriteLine("  " + command);
            return false;
        }
    }
}
