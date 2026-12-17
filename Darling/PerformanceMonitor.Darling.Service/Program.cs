/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;

/* #1581: classify the FIRST argument before anything else. Only a no-arg invocation (StartHost — how the
   Windows Service Control Manager starts the exe) or a RECOGNIZED verb reaches the host; --version/--help
   print and exit 0; an UNKNOWN option prints usage to stderr and exits NON-ZERO without starting the host.
   The incident: `Service.exe --version` used to fall through into a real service startup and spawn a second
   instance that fought the first over the bundled PostgreSQL and ports — the outage. The recognized-verb
   dispatch below is unchanged; it only runs for the RunKnownVerb / StartHost fall-through. */
switch (DarlingCliCommands.ClassifyStartupArgs(args))
{
    case StartupAction.PrintVersion:
        Console.WriteLine(DarlingCliCommands.ProductVersion());
        return 0;

    case StartupAction.PrintHelp:
        Console.WriteLine(DarlingCliCommands.UsageText());
        return 0;

    case StartupAction.UnknownOption:
        Console.Error.WriteLine($"Unknown option: {args[0]}");
        Console.Error.WriteLine();
        Console.Error.WriteLine(DarlingCliCommands.UsageText());
        return 1;

    case StartupAction.RunKnownVerb:
    case StartupAction.StartHost:
    default:
        /* Fall through to the recognized-verb dispatch (RunKnownVerb) or the host build (StartHost). */
        break;
}

/* CLI verb: encrypt a SQL-auth password for darling.json. Reads from stdin (not an argument,
   so the plaintext never lands in shell history) and prints the DPAPI-LocalMachine blob. */
if (args.Length > 0 && DarlingCliCommands.IsEncryptPasswordVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--encrypt-password requires Windows (DPAPI). On another OS, put the secret in darling.json as an env:NAME or file:/path reference instead.");
        return 1;
    }

    /* #5413: Windows PowerShell 5.1 turns every line a native command writes to a captured or redirected error
       stream into an error record, so under $ErrorActionPreference = 'Stop' a successful scripted run stopped the
       script. The prompt goes to stderr so stdout stays exactly the blob (`... > blob.txt`), but only a person at a
       keyboard needs it; a pipe or a file feeding stdin does not. */
    if (!Console.IsInputRedirected)
    {
        Console.Error.Write("Password: ");
    }

    var plaintext = Console.ReadLine();
    if (string.IsNullOrEmpty(plaintext))
    {
        /* #2097: on a non-interactive host (ISE/remote/redirected stdin) ReadLine returns null instantly
           and stderr is invisible — the guidance must ride STDOUT, the stream every host shows. */
        Console.Error.WriteLine("No password read from stdin.");
        DarlingCliCommands.WriteNonInteractiveGuidance(Console.Out);
        return 1;
    }

    Console.WriteLine(DarlingSecrets.Protect(plaintext));

    /* The paste hint is for a person reading the console; a script that captured stdout is not reading it. */
    if (!Console.IsOutputRedirected)
    {
        Console.Error.WriteLine("Paste the line above into the server's \"encryptedPassword\" in darling.json.");
    }

    return 0;
}

/* CLI verb: validate darling.json and probe every configured server (reachability + permission pre-flight),
   reusing the same DarlingServerConnector probe the test_connect command runs. Optional second arg = an
   explicit config path (else the usual DARLING_CONFIG / next-to-binary resolution). Exit 0 iff all pass. */
if (args.Length > 0 && DarlingCliCommands.IsValidateConfigVerb(args[0]))
{
    /* #12001: a bare path or --config <path>. */
    if (!DarlingCliCommands.TryReadValidateConfigPath(args.Skip(1).ToArray(), out var configPath, out var configPathError))
    {
        Console.Error.WriteLine(configPathError);
        return 1;
    }

    return await DarlingCliCommands.ValidateConfigAsync(configPath, Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: print the store host profile and a per-setting verdict table (#4214). --json for automation;
   any other non-flag argument is an explicit config path. Exit code: see DarlingCliCommands.CheckSettingsExitCode. */
if (args.Length > 0 && DarlingCliCommands.IsCheckSettingsVerb(args[0]))
{
    var rest = args.Skip(1).ToArray();
    var wantsJson = rest.Any(a => string.Equals(a, "--json", StringComparison.OrdinalIgnoreCase));
    var configPath = rest.FirstOrDefault(a => !a.StartsWith("--", StringComparison.Ordinal));
    return await DarlingCliCommands.CheckSettingsAsync(configPath, wantsJson, Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: write one aliased diagnostics file for a bug report (#5097). Every argument after the verb is its own
   (path, --hours, --server, --log-dir, --config, --alias-map, --force). Exit code: see DarlingCliCommands.DiagnosticsBundleExitCode. */
if (args.Length > 0 && DarlingCliCommands.IsDiagnosticsBundleVerb(args[0]))
{
    return await DarlingCliCommands.DiagnosticsBundleAsync(args.Skip(1).ToArray(), Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: print a paste-ready remote-viewer connection string + the server TLS cert for the opt-in store
   network endpoint (darling-network-endpoints D8). It DPAPI-decrypts the network role's credential, so it is
   Windows-only (same guard shape as --encrypt-password). Optional second arg = an explicit config path. */
if (args.Length > 0 && DarlingCliCommands.IsPrintViewerConnectionVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--print-viewer-connection requires Windows (DPAPI).");
        return 1;
    }

    var configPath = args.Length > 1 ? args[1] : null;
    return await DarlingCliCommands.PrintViewerConnectionAsync(configPath, Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verbs: --print-mcp-token / --print-web-token (#2479 item 2) — reprint an endpoint's access token from
   darling.json. --configure-network shows each generated token once; losing it used to leave regeneration as
   the only path, which invalidates every client already configured against it. The verbs refuse when not
   elevated, and both are Windows-only for the same reason --print-viewer-connection is: the token is a DPAPI
   blob. The reasoning about what this does and does NOT disclose lives with the implementation. */
if (args.Length > 0 && DarlingCliCommands.IsPrintMcpTokenVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--print-mcp-token requires Windows (DPAPI).");
        return 1;
    }

    return DarlingCliCommands.PrintMcpToken(args.Length > 1 ? args[1] : null, Console.Out, Console.Error);
}

if (args.Length > 0 && DarlingCliCommands.IsPrintWebTokenVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--print-web-token requires Windows (DPAPI).");
        return 1;
    }

    return DarlingCliCommands.PrintWebToken(args.Length > 1 ? args[1] : null, Console.Out, Console.Error);
}

/* CLI verb: --export-viewer-config (#1953) — write the viewer machine's whole handoff folder (a complete
   darling.json with "managed": false and the resolved connection string, the store's server.crt beside it, and
   a README.txt documenting every field) instead of making the operator hand-merge --print-viewer-connection's
   output into JSON copied out of the docs. Same DPAPI/TLS material as that verb, so the same Windows-only
   guard. First non-flag arg = the output DIRECTORY (default: viewer-config beside darling.json); an explicit
   config path is passed as --config <path> (this verb's positional is the destination, unlike its siblings). */
if (args.Length > 0 && DarlingCliCommands.IsExportViewerConfigVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--export-viewer-config requires Windows (DPAPI).");
        return 1;
    }

    /* Parsed STRICTLY by the pure TryParseExportViewerConfigArgs (never guess at an argument — #1581's
       posture), so the rules are pinned by tests rather than living inline here. */
    if (!DarlingCliCommands.TryParseExportViewerConfigArgs(
            args[1..], out var exportConfigPath, out var exportDirectory, out var exportArgError))
    {
        Console.Error.WriteLine(exportArgError);
        return 1;
    }

    return await DarlingCliCommands.ExportViewerConfigAsync(
        exportConfigPath, exportDirectory, Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: the interactive --configure-network wizard (#1561; web surface #1617) — guides the operator
   through the opt-in store / MCP / web-dashboard LAN exposure, validating every input by delegation to the
   SAME resolvers the running service fail-closes on, then splicing a comment-preserving edit into
   darling.json behind a timestamped backup. It generates + DPAPI-protects the MCP bearer / web access
   tokens, so it is Windows-only (same guard shape as the two verbs above). Optional second arg = an
   explicit config path. Console.In is the scripted-input testability lever. */
if (args.Length > 0 && DarlingCliCommands.IsConfigureNetworkVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--configure-network requires Windows (DPAPI + service control).");
        return 1;
    }

    var configPath = args.Length > 1 ? args[1] : null;
    return await DarlingCliCommands.ConfigureNetworkAsync(
        configPath, Console.In, Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --configure-firewall (#1771) — create/remove every scoped Darling firewall rule so the live
   firewall matches darling.json. The service account cannot write firewall rules by design, so this ELEVATED
   verb owns them: install-darling.ps1 runs it after the service is up, uninstall-darling.ps1 removes them, and
   the running service only verifies. Reads darling.json only (no store, no credentials), so it works at
   install time before the store has ever booted. Optional second arg = an explicit config path. */
if (args.Length > 0 && DarlingCliCommands.IsConfigureFirewallVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--configure-firewall requires Windows (Windows Firewall).");
        return 1;
    }

    var configPath = args.Length > 1 ? args[1] : null;
    return await DarlingCliCommands.ConfigureFirewallAsync(configPath, Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: re-apply the secret-file ACLs, elevated (#2352). The running service computes the correct DACL and
   detects when the real one is wrong, but cannot apply it — re-ACLing a file it does not own needs WRITE_DAC and
   taking ownership needs a privilege a virtual service account is not granted — so it logs the remedy and carries
   on. This is the actor with the authority. Verifies every target after the attempt and exits non-zero if
   anything is still readable, so it is usable in a provisioning script. Windows-only: ACLs.
   Optional: --config <path> (or the path as the one bare argument) = an explicit config path. */
if (args.Length > 0 && DarlingCliCommands.IsHardenFilesVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--harden-files requires Windows (NTFS ACLs).");
        return 1;
    }

    /* #5700: --tls-key-files-only runs just the TLS key-file step, for the install and upgrade scripts (not in the
       help text). The other argument, if any, is the config path. */
    if (!DarlingCliCommands.TryParseHardenFilesArgs(args.Skip(1).ToArray(), out var configPath, out var tlsKeyFilesOnly, out var hardenFilesUsage))
    {
        Console.Error.WriteLine(hardenFilesUsage);
        return 1;
    }

    return tlsKeyFilesOnly
        ? DarlingCliCommands.HardenTlsKeyFilesOnly(configPath, Console.Out, Console.Error)
        : DarlingCliCommands.HardenFiles(configPath, Console.Out, Console.Error);
}

/* CLI verb: --grant-cert-key-access (#7718) - give the service account Read on the private key of a certificate in a
   Windows certificate store, so the store form of web.network.tls / mcp.network.tls can open it. Elevated for
   LocalMachine; adds one Read entry for one account and keeps the existing entries. Windows-only: keys and ACLs. */
if (args.Length > 0 && DarlingCliCommands.IsGrantCertKeyAccessVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        Console.Error.WriteLine("--grant-cert-key-access requires Windows (certificate private keys and their ACLs).");
        return 1;
    }

    return DarlingCliCommands.GrantCertKeyAccess(args.Skip(1).ToArray(), Console.Out, Console.Error);
}

/* CLI verbs: enable/disable the embedded MCP + web-dashboard endpoints on a HEADLESS managed deployment. Each
   flips the live switch in config.config_service (mcp_enabled/web_enabled — the store is authoritative after the
   first run; darling.json's enabled is only the seed) via a targeted UPDATE whose self-bump trigger makes the
   worker hot-reload within one sweep, and — when the endpoint opts into LAN exposure — opens/removes the matching
   scoped firewall rule if elevated (else prints it as an elevated handoff). They decrypt the managed owner
   credential + touch the firewall, so they are Windows-only (same guard shape as --print-viewer-connection).
   Optional second arg = an explicit config path. The IsKnownVerb allow-list mirrors this dispatch (they cannot drift). */
if (args.Length > 0 && DarlingCliCommands.IsEnableMcpVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        /* #2626: the refusal names the path that WORKS on this host, not just the platform it is not. */
        return DarlingCliCommands.WriteEndpointVerbPlatformRefusal(
            isMcp: true, enable: true, args.Length > 1 ? args[1] : null, Console.Error);
    }

    var configPath = args.Length > 1 ? args[1] : null;
    return await DarlingCliCommands.EnableMcpAsync(configPath, Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsDisableMcpVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        /* #2626: the refusal names the path that WORKS on this host, not just the platform it is not. */
        return DarlingCliCommands.WriteEndpointVerbPlatformRefusal(
            isMcp: true, enable: false, args.Length > 1 ? args[1] : null, Console.Error);
    }

    var configPath = args.Length > 1 ? args[1] : null;
    return await DarlingCliCommands.DisableMcpAsync(configPath, Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsEnableWebVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        /* #2626: the refusal names the path that WORKS on this host, not just the platform it is not. */
        return DarlingCliCommands.WriteEndpointVerbPlatformRefusal(
            isMcp: false, enable: true, args.Length > 1 ? args[1] : null, Console.Error);
    }

    var configPath = args.Length > 1 ? args[1] : null;
    return await DarlingCliCommands.EnableWebAsync(configPath, Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsDisableWebVerb(args[0]))
{
    if (!OperatingSystem.IsWindows())
    {
        /* #2626: the refusal names the path that WORKS on this host, not just the platform it is not. */
        return DarlingCliCommands.WriteEndpointVerbPlatformRefusal(
            isMcp: false, enable: false, args.Length > 1 ? args[1] : null, Console.Error);
    }

    var configPath = args.Length > 1 ? args[1] : null;
    return await DarlingCliCommands.DisableWebAsync(configPath, Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --add-server / --add-servers (#2256) — register monitored server(s) in the store from a JSON
   array on STDIN. The store is authoritative after the first seed, so darling.json edits are ignored, and the
   web surface deliberately excludes the write tools; a headless host (the field report ran Windows Server 2012,
   which cannot run the Viewer) had no supported path at all. Goes through the same AddServers path the MCP tool
   uses, so validation, dedupe, the connection probe, password encryption and the server_id computation are
   shared rather than reimplemented. NO Windows guard here on purpose: the verb needs Windows only for a MANAGED
   store credential (DPAPI), which it checks itself, so a Linux host with bring-your-own Postgres can use it.
   Reads stdin rather than argv so a password never lands in the process list or shell history. */
if (args.Length > 0 && DarlingCliCommands.IsAddServerVerb(args[0]))
{
    /* #6476: the rest of the line is the config path (as before) and/or the flags for one server; a password is never a flag. */
    if (!DarlingCliCommands.TryParseAddServerArgs(args[1..], out var addServerConfigPath, out var addServerFlags, out var addServerArgError))
    {
        Console.Out.WriteLine(addServerArgError);
        return 1;
    }

    return await DarlingCliCommands.AddServerAsync(
        addServerConfigPath, Console.In, Console.Out, Console.Error, CancellationToken.None, addServerFlags,
        passwordInput: addServerFlags.Any ? Console.OpenStandardInput() : null);
}

/* CLI verb: --allow-secret-ref <reference> [--config <path>] (#11725) - approve an env:/file: reference a stored server row holds, so the
   service may resolve it. Reads the store to find the server's row, and writes the host's own file. */
if (args.Length > 0 && DarlingCliCommands.IsAllowSecretRefVerb(args[0]))
{
    return await DarlingCliCommands.AllowSecretRefAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --edit-server <server name> --set <field>=<value> [--set ...] [--config <path>] (#9693) - change a registered
   server's settings in the store, through the MCP edit_server path, so a headless host with the web dashboard and MCP off can
   change one. A password is never an argument. Same platform posture as --add-server (Windows only for a MANAGED store
   credential, which the verb checks). */
if (args.Length > 0 && DarlingCliCommands.IsEditServerVerb(args[0]))
{
    return await DarlingCliCommands.EditServerAsync(args[1..], Console.OpenStandardInput(), Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verbs: --add-alert-source / --rotate-alert-source / --remove-alert-source <name> and --list-alert-sources, each with an
   optional --config <path> (#5654) - the logins external systems use to send alerts. Each runs as the store owner, like
   --add-server, and owns no grant SQL of its own: the grants are the ones the service re-asserts on every start. Same
   platform posture as --add-server: NO Windows guard here, because Windows is needed only for a MANAGED store credential
   (DPAPI), which the verb checks itself. The password is never an argument or a statement: it is generated, its SCRAM-SHA-256
   verifier is what the server receives, and the connection string that holds it is printed once. */
if (args.Length > 0 && DarlingCliCommands.IsAddAlertSourceVerb(args[0]))
{
    return await DarlingCliCommands.AddAlertSourceAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsRotateAlertSourceVerb(args[0]))
{
    return await DarlingCliCommands.RotateAlertSourceAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsRemoveAlertSourceVerb(args[0]))
{
    return await DarlingCliCommands.RemoveAlertSourceAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsListAlertSourcesVerb(args[0]))
{
    return await DarlingCliCommands.ListAlertSourcesAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --grant-script <server-name> | --host <host> [--finops] [--azure] (#6472) — print the T-SQL that creates the monitoring
   login and grants what Darling needs. Connects to no SQL Server; prints no password. */
if (args.Length > 0 && DarlingCliCommands.IsGrantScriptVerb(args[0]))
{
    return await DarlingCliCommands.GrantScriptAsync(args[1..], DarlingCliCommands.OpenGrantScriptOutput(), Console.Error, CancellationToken.None);
}

/* CLI verb: --prepare-provision-roles (#8779) - the init step of the chart's store-roles Job: wait for the store schema, check that the
   login owns the collect and config objects, and write the rendered provision-roles.sql with a pgpass and a libpq env file for psql.
   Needs no darling.json; prints no password. */
if (args.Length > 0 && DarlingCliCommands.IsPrepareProvisionRolesVerb(args[0]))
{
    return await DarlingCliCommands.PrepareProvisionRolesAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* #9349: read one database's object usage from the stored chain and from every snapshot, and print the difference. Reads only. */
if (args.Length > 0 && DarlingCliCommands.IsObjectUsageCompareVerb(args[0]))
{
    return await DarlingCliCommands.ObjectUsageCompareAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsExportInvestigationsVerb(args[0]))
{
    return await DarlingCliCommands.ExportInvestigationsAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verbs: --enable-collector / --disable-collector <name> [--server <name>] [--config <path>] (#3752) — flip one
   collector's enabled flag in config.config_collector_schedules, fleet-wide or for one server, and print the rows
   read back from the store. The one collector that ships OFF (long_query_completions, whose enabling is what
   creates its XE session on the monitored servers) had no headless opt-in: the flag was written only from the WPF
   Viewer's Collector Schedules window, which needs an interactive desktop and the admin role. The verb owns no SQL
   — it builds the same command row the store's command plane carries and executes the executor's own plan
   (DarlingCommandExecutor.ResolvePlan -> ExecuteStoreWriteAsync), so validation and the upsert stay one
   implementation. Same platform posture as --add-server directly above: NO Windows guard here, because Windows is
   needed only for a MANAGED store credential (DPAPI), which the verb checks itself. The trailing arguments are
   parsed STRICTLY inside the verb (never guess — #1581's posture), so the grammar pins as a unit. */
if (args.Length > 0 && (DarlingCliCommands.IsEnableCollectorVerb(args[0]) || DarlingCliCommands.IsDisableCollectorVerb(args[0])))
{
    return await DarlingCliCommands.ToggleCollectorAsync(
        enable: DarlingCliCommands.IsEnableCollectorVerb(args[0]), args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --reset-password-key [--config <path>] (#5366) - mark the service's current password key replaced, so the next
   start makes a new one (without passwordKey; with it, the start waits for a new key in that source, #8006), and print how
   many saved passwords must be entered again. Store only: it never touches a key
   file. Same platform posture as the verbs around it (Windows only for a MANAGED store credential, which the verb checks). */
if (args.Length > 0 && DarlingCliCommands.IsResetPasswordKeyVerb(args[0]))
{
    return await DarlingCliCommands.ResetPasswordKeyAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --set-login-password --username <login> [--dry-run] [--config <path>] (#9689) - save one password, read from stdin,
   for every server that uses the login, disabled ones included. A store moved to another machine, or a reset password key, leaves every saved
   password to be entered again, and a headless host has no Viewer to enter them in. The password is never an argument. Same
   platform posture as the verbs around it (Windows only for a MANAGED store credential, which the verb checks). */
if (args.Length > 0 && DarlingCliCommands.IsSetLoginPasswordVerb(args[0]))
{
    return await DarlingCliCommands.SetLoginPasswordAsync(args[1..], Console.OpenStandardInput(), Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --new-password-key <path> (#8006) - write a new password key to a path that holds nothing, for an operator to put in
   the secret store passwordKey reads, and print only its fingerprint, never the key. It reads no configuration and opens no
   store, so it runs anywhere the exe does. */
if (args.Length > 0 && DarlingCliCommands.IsNewPasswordKeyVerb(args[0]))
{
    return DarlingCliCommands.NewPasswordKey(args[1..], Console.Out, Console.Error);
}

/* CLI verb: --self-check-password-key <vector-path> (#5366) - hidden: not in the usage text. Runs the real password key file,
   file identity and sealed-value code in a fresh temporary directory and exits non-zero on any failure. The Linux build job
   runs it inside the built image, because the test project runs on Windows. It reads no configuration and opens no store. */
if (args.Length > 0 && DarlingCliCommands.IsSelfCheckPasswordKeyVerb(args[0]))
{
    return DarlingPasswordKeySelfCheck.Run(args[1..], Console.Out, Console.Error);
}

/* CLI verb: --self-check-launch-memory [<expected-limit-mib>] (#6995) - hidden: not in the usage text. Samples the Linux launch guard's
   memory reader once and exits non-zero unless it reads resident memory against the cgroup limit. The container smoke runs it inside the
   built image under `docker run --memory`. It reads no configuration and opens no store. */
if (args.Length > 0 && DarlingCliCommands.IsSelfCheckLaunchMemoryVerb(args[0]))
{
    return DarlingLaunchMemorySelfCheck.Run(args[1..], Console.Out, Console.Error);
}

/* CLI verb: --set-collector-run-at <collector> <HH:MM|none|default> [--server <name>] [--config <path>] (#4938) — set,
   stop or clear the time of day a collector that runs once a day starts, fleet-wide or for one server, and print the
   rows read back from the store. A heavy daily collector otherwise starts whenever the service happened to start, which
   is often a busy hour; the time is on the monitored server's own clock. Same shape and the same platform posture as
   --enable-collector directly above: the verb owns no SQL (it executes the command plane's own plan), NO Windows guard
   here because Windows is needed only for a MANAGED store credential (DPAPI), which the verb checks itself, and the
   trailing arguments are parsed STRICTLY inside the verb (never guess — #1581's posture). */
if (args.Length > 0 && DarlingCliCommands.IsSetCollectorRunAtVerb(args[0]))
{
    return await DarlingCliCommands.SetCollectorRunAtAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verbs: --set-collector-frequency <collector> <minutes|default> and --set-collector-retention <collector> <days|default>, each with
   [--server <name>] [--config <path>] (#6227) — set or clear one value of a collector's schedule row, fleet-wide or for one server, and
   print the rows read back. Same shape and posture as --set-collector-run-at directly above: no SQL of their own (they execute the
   command plane's plan), trailing arguments parsed STRICTLY inside the verb. */
if (args.Length > 0 && DarlingCliCommands.IsSetCollectorFrequencyVerb(args[0]))
{
    return await DarlingCliCommands.SetCollectorColumnAsync(PerformanceMonitor.Darling.Storage.CollectorScheduleColumn.FrequencyMinutes, args[1..], Console.Out, Console.Error, CancellationToken.None);
}

if (args.Length > 0 && DarlingCliCommands.IsSetCollectorRetentionVerb(args[0]))
{
    return await DarlingCliCommands.SetCollectorColumnAsync(PerformanceMonitor.Darling.Storage.CollectorScheduleColumn.RetentionDays, args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --drop-xe-sessions <server-name> [--dry-run] [--config <path>] | --print-sql (#4732) — drop the Extended
   Events sessions (the deadlock and blocked-process ring buffers, and the opt-in long-query completions one)
   Darling created on a server this service still monitors (run just before the server is removed; after removal,
   --print-sql). The service never drops them when a server is removed: the names are shared with Lite and any other
   Darling service that monitors the server, and a server the service cannot reach cannot be cleaned by it, so this is
   the operator's explicit act. The server is resolved from the configuration exactly as --validate-config resolves it
   and reached through the same connector; credentials come only from the configuration. --print-sql prints guarded DROP
   statements for a server that is no longer configured and connects to nothing. Same platform posture as
   --enable-collector above: NO Windows guard, because Windows is needed only for a MANAGED store credential or an
   encrypted SQL password (DPAPI), which the paths that read them check themselves. The trailing arguments are parsed
   STRICTLY inside the verb (never guess — #1581's posture), so the grammar pins as a unit. */
if (args.Length > 0 && DarlingCliCommands.IsDropXeSessionsVerb(args[0]))
{
    return await DarlingCliCommands.DropXeSessionsAsync(args[1..], Console.Out, Console.Error, CancellationToken.None);
}

/* CLI verb: --backfill-rollups (#1759 Phase 2) — materialize the query-acceleration rollups back over
   pre-existing history so the #1680 arming gate can release the held raw retention policies by itself. An
   OPERATOR verb, deliberately not a startup step: the gate is all-or-nothing, so a store with a year of raw
   must materialize the whole history before the first purge reclaims anything, which puts peak disk BEFORE
   any relief. It preflights free space and refuses with numbers rather than filling the volume. Runs while the
   service is up, is resumable, and arms nothing itself. --dry-run prints the plan + estimate and stops.
   NO Windows guard here (#6071): Windows is needed only for a MANAGED store's DPAPI owner credential, and the verb
   decides that itself (DarlingCliCommands.ManagedStoreCredentialRefusal), so a bring-your-own store runs it on
   Linux too, --dry-run included. Same posture as --drop-xe-sessions above. */
if (args.Length > 0 && DarlingCliCommands.IsBackfillRollupsVerb(args[0]))
{
    var (backfillConfigPath, dryRun, backfillFreeBytes, backfillParseError) = DarlingCliCommands.ParseBackfillArgs(args.AsSpan(1));
    if (backfillParseError is not null)
    {
        Console.Error.WriteLine(backfillParseError);
        return 1;
    }

    return await DarlingCliCommands.BackfillRollupsAsync(
        backfillConfigPath, dryRun, Console.Out, Console.Error, CancellationToken.None, backfillFreeBytes);
}

/* #1912 — repair the pre-#1907 Query Store split slices still in stored rows, then re-materialize what they
   fed. Same managed-credential-only platform check (inside the verb) and same --dry-run shape as --backfill-rollups above. */
if (args.Length > 0 && DarlingCliCommands.IsCollapseLegacySlicesVerb(args[0]))
{
    var rest = args.AsSpan(1);
    var dryRun = false;
    string? collapseConfigPath = null;
    foreach (var arg in rest)
    {
        if (string.Equals(arg, "--dry-run", StringComparison.OrdinalIgnoreCase))
        {
            dryRun = true;
        }
        else
        {
            collapseConfigPath = arg;
        }
    }

    return await DarlingCliCommands.CollapseLegacySlicesAsync(
        collapseConfigPath, dryRun, Console.Out, Console.Error, CancellationToken.None);
}

/* #2076 — convert the plan dimension's pre-V54 text rows to gzip (#2069's write form), in batches, while
   the service runs. Same managed-credential-only platform check (inside the verb) and same --dry-run shape as the verbs above. */
if (args.Length > 0 && DarlingCliCommands.IsRecompressPlanDimVerb(args[0]))
{
    var (recompressConfigPath, dryRun, vacuumMode, recompressFreeBytes, parseError) = DarlingCliCommands.ParseRecompressArgs(args.AsSpan(1));
    if (parseError is not null)
    {
        Console.Error.WriteLine(parseError);
        return 1;
    }

    return await DarlingCliCommands.RecompressPlanDimAsync(
        recompressConfigPath, dryRun, vacuumMode, Console.Out, Console.Error, CancellationToken.None, recompressFreeBytes);
}

/* #9837: built on the folder that holds the binaries, never on the working folder (see DarlingHostBinding.ContentRoot). */
var builder = DarlingProcessServices.CreateHostBuilder(args);

/* Windows-service lifetime is a no-op when run from a console, so the same exe
   serves interactive debugging and `sc create` installation (plan HP7/Phase 8). */
/* #11703: the lifetime that also stops on SERVICE_CONTROL_PRESHUTDOWN, so the managed store is stopped before Windows
   sends its console the shutdown event (DarlingWindowsServiceLifetime). Windows only: AddWindowsService does nothing
   elsewhere, and a console run keeps the host's console lifetime. */
if (OperatingSystem.IsWindows())
{
    DarlingWindowsServiceLifetime.AddDarlingWindowsService(
        builder.Services,
        options => options.ServiceName = "PerformanceMonitor Darling",
        Microsoft.Extensions.Hosting.WindowsServices.WindowsServiceHelpers.IsWindowsService());
}

/* #9702: under systemd (a Type=notify unit) this sends READY=1 and STOPPING=1, and replaces the console lifetime's
   "Application started. Press Ctrl+C" lines with systemd's own. It registers nothing when the process is not a systemd
   service (a Windows service, a console run, the container), so it sits beside AddWindowsService, which is likewise a
   no-op off Windows. READY=1 goes out when the host starts, before the store is ready: the journal's "Postgres store
   ready" and "collection loop started" lines are what say the service collects. */
builder.Services.AddSystemd();

/* The rolling file log under %ProgramData%\PerformanceMonitorDarling\logs — the service's PRIMARY
   diagnostic surface (see DarlingFileLoggerProvider remarks). Registered unconditionally: console
   runs get the same file, which is exactly what an operator collecting a bug report wants. The host disposes the provider on
   its way out, which writes the lines still buffered, the stop line among them (#9747). */
var fileLoggerProvider = new DarlingFileLoggerProvider();
DarlingProcessServices.AddFileLog(builder.Logging, fileLoggerProvider);

/* #9415: counts the service's own ERROR and WARN lines (and keeps the first of each) for the start history row. It writes nothing. */
builder.Logging.AddProvider(new ServiceLogTallyProvider(ServiceLogTally.Shared));

if (OperatingSystem.IsWindows())
{
    /* Pin the Event Log source to the SERVICE NAME so operators find events where the docs say to
       look ("PerformanceMonitor Darling"), not under the assembly name AddWindowsService defaults
       to. The source itself can only be REGISTERED by an elevated principal: the recommended
       NT SERVICE virtual account cannot, so the attempt below is best-effort (it succeeds on an
       elevated console run or an install script that pre-created it; see the README install step).
       When the source does not exist, the Event Log provider silently drops events — which is why
       the file log above, not this, is the primary surface. */
    builder.Logging.AddEventLog(ConfigureWindowsEventLogSource);
    try
    {
        if (!System.Diagnostics.EventLog.SourceExists("PerformanceMonitor Darling"))
        {
            System.Diagnostics.EventLog.CreateEventSource("PerformanceMonitor Darling", "Application");
        }
    }
    catch
    {
        /* SourceExists itself throws for a non-elevated caller when the source is missing (it
           probes the Security log). Degrade: the file log carries the diagnostics regardless. */
    }
}

var stoppedMarkerPath = Environment.GetEnvironmentVariable("DARLING_STOPPED_MARKER");
/* The process-wide singletons and the three hosted services live in DarlingProcessServices.Add (#5950), so a test builds
   the same container; their comments are there. */
DarlingProcessServices.Add(builder.Services, stoppedMarkerPath);

/* #5097: the per-statement timing listener for reads; samples only inside a ReadScope that asked for capture. */
ReadStatementCapture.Register();

/* #5506: the connection-wait listener for reads; records only inside a ReadScope. */
ReadConnectionWait.Register();

var host = builder.Build();

/* The file log is the primary surface, and it is off when its folder could not be created, trusted or locked. The
   warning that went to the Event Log reaches nobody on a hand install with no registered event source, and the
   file provider drops everything while it is off, so the console logger is where this one lands. */
if (fileLoggerProvider.StartupFailure is { } fileLogFailure)
{
    host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("DarlingFileLog").LogWarning("{Warning}", fileLogFailure);
}

/* #1581 single-instance guard: acquire a system-wide named mutex BEFORE running the host (Build() only
   constructs the DI graph; Run() is what starts the worker and touches Postgres). If another instance
   already holds it, log and exit non-zero WITHOUT starting — a second instance would fight the first over
   the bundled PostgreSQL shared-memory segment and the MCP/web ports (the ~7.5h outage). Windows-only: the
   Global\ namespace and the shared-memory fight are Windows concerns, and the managed-Postgres bootstrap
   already fail-closes on non-Windows — matching how the codebase gates Windows behavior. The guard is
   acquired and released on THIS (main) thread, around the blocking host.Run(), honoring the mutex's thread
   affinity. */
SingleInstanceGuard? instanceGuard = null;
if (OperatingSystem.IsWindows())
{
    var startupLogger = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("SingleInstance");
    instanceGuard = SingleInstanceGuard.TryAcquire(SingleInstanceGuard.ServiceMutexName);
    if (!instanceGuard.Owns)
    {
        startupLogger.LogCritical(
            "Another PerformanceMonitor Darling service instance already holds the single-instance lock ({Mutex}). Exiting without starting a second instance, because a second instance would fight the first over the bundled PostgreSQL and the MCP and web ports. Stop the other instance (Services, or Task Manager) and start this one again.",
            SingleInstanceGuard.ServiceMutexName);
        instanceGuard.Dispose();
        /* Run() disposes the host on the normal path; we are skipping Run(), so dispose it ourselves. */
        host.Dispose();
        return 4;
    }

    if (instanceGuard.WasAbandoned)
    {
        startupLogger.LogWarning(
            "Acquired the single-instance lock ({Mutex}) left abandoned by a previous instance that exited without a clean shutdown — continuing startup.",
            SingleInstanceGuard.ServiceMutexName);
    }
}

/* #5320 N1: the statement filter's judge takes 250-900 ms to build. Build it in the background now, so the
   first MCP tool call, plan analysis or alert after start does not wait for it. Placed after the single-instance
   guard so a refused second instance does not pay for it. */
_ = Task.Run(SensitiveStatements.WarmUp);

try
{
    host.Run();
    return 0;
}
finally
{
    instanceGuard?.Dispose();
}

/* The delegate is registered inside the OperatingSystem.IsWindows() block above, but the platform
   analyzer does not carry that guard into a delegate body — an explicit in-body guard keeps
   EventLogSettings.SourceName provably Windows-only. */
static void ConfigureWindowsEventLogSource(Microsoft.Extensions.Logging.EventLog.EventLogSettings settings)
{
    if (!OperatingSystem.IsWindows())
    {
        return;
    }

    settings.SourceName = "PerformanceMonitor Darling";
}
