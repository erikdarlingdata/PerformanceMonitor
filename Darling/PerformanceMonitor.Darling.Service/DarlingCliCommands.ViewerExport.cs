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
    /// <summary>Prints a paste-ready remote-viewer connection string per admitted role (#2665) and the store's TLS certificate.
    /// Runs on the managed store's host under an account that can decrypt the DPAPI credentials (Windows, managed mode only). Returns 0, or 1 on a mode, role or credential error.
    /// STDOUT carries a LIVE SECRET (the role password): the verb warns on STDERR to redirect it to an ACL'd file or the clipboard.
    /// Never calls <see cref="DarlingConfig.Validate"/>, which does not cover network config.</summary>
    [SupportedOSPlatform("windows")]
    public static async Task<int> PrintViewerConnectionAsync(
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

        var handoffs = await ResolveViewerHandoffsAsync(
            config, "--print-viewer-connection", "print", error, cancellationToken);
        if (handoffs is null)
        {
            return 1;
        }

        /* The client-side Root Certificate placeholder: the operator saves the PEM below at this path on the
           VIEWER machine (a bare filename resolves against the folder holding the viewer's darling.json —
           #1970; an absolute path also works). Kept as a literal so the printed string is paste-ready. */
        const string clientCertificatePath = ViewerClientCertificateFileName;

        /* Read the cert BEFORE anything reaches STDOUT: every STDERR line — including the missing-cert NOTE —
           must be emitted ahead of the payload (#1953 item 3). The field report watched the live password scroll
           past and only THEN saw the redirect advice, which is exactly backwards for a warning. */
        /* #2117: prefer the distributable ROOT (the CA that signed the served leaf) when the store
           carries the fixed chain shape — that is what verify-full's Root Certificate must anchor
           on. A legacy store has no root.crt, and its single self-signed server.crt remains the
           right (if Windows-hostile) thing to print. */
        var certificateSource = handoffs[0].CertificatePath;
        var distributableCertPath = DarlingManagedPostgres.RootCertificatePathFor(certificateSource);
        if (!File.Exists(distributableCertPath))
        {
            distributableCertPath = certificateSource;
        }

        var certificate = File.Exists(distributableCertPath)
            ? (await File.ReadAllTextAsync(distributableCertPath, cancellationToken)).Trim()
            : null;

        var admitsAdmin = handoffs.Any(h => string.Equals(h.Role, "admin", StringComparison.Ordinal));
        var roleList = string.Join("', '", handoffs.Select(h => h.Role));
        var many = handoffs.Count > 1;

        /* Guidance + the live-secret warning go to STDERR, so redirecting STDOUT to a file or the clipboard
           captures the connection string + cert WITHOUT swallowing the warning (D8). ALL of it is emitted
           before the first STDOUT byte, including for a multi-role exposure — interleaving a warning between
           two printed strings would put half the advice after a password had already scrolled past (#1953
           item 3). */
        error.WriteLine();
        error.WriteLine(
            $"WARNING: the connection {(many ? "strings" : "string")} below {(many ? "contain" : "contains")} a LIVE " +
            $"database password (the '{roleList}' {(many ? "roles" : "role")}), written " +
            "to STDOUT. Redirect it to an ACL'd file or pipe it to the clipboard; do not leave it in shell " +
            "scrollback, CI logs, or a screenshare.");
        error.WriteLine("  Example (file):      PerformanceMonitor.Darling.Service.exe --print-viewer-connection > viewer-connection.txt");
        error.WriteLine("  Example (clipboard): PerformanceMonitor.Darling.Service.exe --print-viewer-connection | clip");
        error.WriteLine("  Example (no paste):  PerformanceMonitor.Darling.Service.exe --export-viewer-config   (writes the whole viewer folder for you)");
        if (many)
        {
            error.WriteLine(
                $"  NOTE: postgres.network.role admits {handoffs.Count} roles (#2665), so one string is printed per role, " +
                "each a DIFFERENT credential. Give each seat only the one it needs — they are not interchangeable.");
        }

        if (admitsAdmin)
        {
            error.WriteLine(
                "  NOTE: 'admin' is a WRITE credential holding the config-table pivot surface. Prefer the default " +
                "'viewer' (read-only) for a remote seat; if you must use 'admin', NTFS-ACL the laptop file too.");
        }

        if (certificate is not null)
        {
            error.WriteLine(
                $"Save the certificate block below as '{clientCertificatePath}' on the viewer machine (beside its " +
                "darling.json) and point \"Root Certificate\" at it — the store uses SSL Mode=VerifyFull, so the cert must match.");
        }
        else
        {
            error.WriteLine(
                $"NOTE: the server TLS certificate ({certificateSource}) does not exist yet — the service generates it " +
                "on its first managed start with postgres.network exposed. Enable postgres.network, restart the " +
                "service, then re-run this command to emit the cert for verify-full.");
        }

        error.WriteLine();

        /* One paste-ready string per admitted role, each labelled with the role it authenticates as — the
           strings differ only in Username= and Password=, so an unlabelled pair is impossible to tell apart
           after the fact and the reader would have to guess which seat to hand where. */
        foreach (var handoff in handoffs)
        {
            output.WriteLine(
                $"# Paste into the viewer machine's darling.json -> postgres.connectionString (with postgres.managed = false) — the '{handoff.Role}' seat:");
            output.WriteLine(BuildViewerConnectionString(
                handoff.Host, handoff.Port, handoff.Role, handoff.Password, clientCertificatePath));
            output.WriteLine();
        }

        /* Emit the server cert PEM so the operator can copy it to the viewer machine. */
        if (certificate is not null)
        {
            /* #2117 review catch: name the file whose CONTENT is actually below — root.crt on a
               chain-shaped store, server.crt only on a legacy one. */
            output.WriteLine($"# Server TLS certificate ({Path.GetFileName(distributableCertPath)}) — save as '{clientCertificatePath}' on the viewer machine:");
            output.WriteLine(certificate);
        }

        return 0;
    }

    /* ---------------------------------------------------------------------------------------------------
       REPRINTING AN ENDPOINT TOKEN (#2479, item 2).

       --configure-network shows each generated token's plaintext exactly once. Lose it and the only path
       was regeneration, which invalidates every client already configured against it - so one mislaid
       token during UAT meant re-onboarding every consumer of that endpoint. That is an unrecoverable
       mistake made out of a recoverable one, and the recovery costs nothing to provide.

       WHAT THIS DISCLOSES, checked rather than assumed. Nothing new. darling.json stores the token as a
       DarlingSecrets blob: DPAPI, DataProtectionScope.LocalMachine, with the entropy constant
       "PerformanceMonitor.Darling.v1" compiled into an OPEN-SOURCE binary. LocalMachine scope means any
       process on this box can Unprotect it, and the entropy is not a secret because it is published in
       this repository. So the whole of this verb is four lines of PowerShell to anyone holding the file.

       WHICH IS WHY THE ELEVATION GATE IS NOT A CONFIDENTIALITY BOUNDARY, and this comment says so rather
       than letting the code imply otherwise. install-darling.ps1 and DarlingFileSecurity deliberately grant
       INTERACTIVE *read* on darling.json - the Viewer and these very CLI verbs are run by the interactive
       operator - so an ordinary logged-on user who is NOT an administrator can already read the blob and
       decrypt it. The gate is worth having for what it actually does: it keeps the verb consistent with the
       other endpoint verbs that carry "(run elevated)", it stops a script or a shared shell picking a live
       credential up in passing, and it makes reprinting a deliberate act. The token's real protection is
       the file's ACL, and it always was.

       Emission follows --print-viewer-connection's posture exactly (D8): every warning on STDERR, ahead of
       any STDOUT payload, so redirecting STDOUT to an ACL'd file or the clipboard captures the token
       WITHOUT swallowing the warning. The field report on that verb watched a live password scroll past
       and only then saw the redirect advice, which is precisely backwards.
       --------------------------------------------------------------------------------------------------- */

    /// <summary>Reprints the MCP bearer token from <c>mcp.network</c>. Returns 0 when a token was printed, 1 otherwise.
    /// No <c>Async</c> suffix: it reads one file and decrypts one blob with nothing to await (#2479).</summary>
    [SupportedOSPlatform("windows")]
    public static int PrintMcpToken(string? configPath, TextWriter output, TextWriter error)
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

        var network = config.Mcp.Network;
        return PrintEndpointToken(
            "mcp",
            "MCP bearer",
            "--print-mcp-token",
            "Every MCP client sends it as the header:  Authorization: Bearer <token>",
            IsElevated(),
            network is not null && network.IsConfigured,
            () => network!.ResolveToken(out _),
            output,
            error);
    }

    /// <summary>Reprints the web dashboard access token from <c>web.network</c>. Returns 0 when a token was
    /// printed, 1 otherwise.</summary>
    [SupportedOSPlatform("windows")]
    public static int PrintWebToken(string? configPath, TextWriter output, TextWriter error)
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

        var network = config.Web.Network;
        return PrintEndpointToken(
            "web",
            "web dashboard access",
            "--print-web-token",
            "A remote browser pastes it into the sign-in form once and gets a session cookie back.",
            IsElevated(),
            network is not null && network.IsConfigured,
            () => network!.ResolveToken(out _),
            output,
            error);
    }

    /// <summary>The shared body, so the elevation refusal, the disclosure warning and the redirect advice are written once for both endpoints.
    /// <paramref name="elevated"/> is passed in so a test can drive both the refusal and the disclosure on any runner.</summary>
    internal static int PrintEndpointToken(
        string section,
        string tokenName,
        string verb,
        string howClientsPresentIt,
        bool elevated,
        bool configured,
        Func<string?> resolveToken,
        TextWriter output,
        TextWriter error)
    {
        if (!elevated)
        {
            error.WriteLine($"{verb} needs an ELEVATED PowerShell.");
            error.WriteLine();
            error.WriteLine("It reprints a live credential, so it is a deliberate act rather than something a script or a");
            error.WriteLine("shared shell picks up in passing.");
            error.WriteLine();
            error.WriteLine("Be clear about what this gate is NOT, though: darling.json grants read to the local group");
            error.WriteLine($"'{DarlingOperatorGroup.Name}' on purpose (the Viewer and these CLI verbs run as");
            error.WriteLine("its members), and the token is DPAPI-protected at LocalMachine scope with an entropy constant");
            error.WriteLine("published in this project's source. Any member of that group can already decrypt it without");
            error.WriteLine("this verb. The token's protection is the FILE'S ACL and the group's membership - keep");
            error.WriteLine("darling.json restricted, keep the group to the people who run the Viewer or the CLI, and run");
            error.WriteLine("--harden-files if you are not sure it still is.");
            return 1;
        }

        if (!configured)
        {
            error.WriteLine($"darling.json has no {section}.network block, so there is no {tokenName} token to print.");
            error.WriteLine($"Run --configure-network to create one (it generates the token and shows it once).");
            return 1;
        }

        string? token;
        try
        {
            token = resolveToken();
        }
        catch (System.Security.Cryptography.CryptographicException ex)
        {
            /* The DPAPI cause, and ONLY the DPAPI cause. ResolveToken also resolves env: and file: secret
               references, and those fail with an InvalidOperationException whose message already names the
               missing variable or the unreadable path (review catch on #2479). Appending "a DPAPI blob only
               decrypts on the machine that produced it - regenerate it" to THOSE would be a false diagnosis
               pointing at a destructive fix: regenerating invalidates every configured client, when the
               actual repair is to set the environment variable or correct the path. So the advice is gated
               on the exception that earns it, and the arm below reports what it actually knows. */
            error.WriteLine($"Could not read the {tokenName} token: {ex.Message}");
            error.WriteLine(
                $"A DPAPI blob only decrypts on the machine that produced it, so a {section}.network.encryptedToken "
                + "copied from another host can never be read here - regenerate it with --configure-network.");
            return 1;
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not read the {tokenName} token: {ex.Message}");
            error.WriteLine(
                $"That is what {section}.network resolved to. Fix the source it names (an env: reference needs "
                + "the variable set in THIS shell; a file: reference needs a path this account can read), then "
                + "re-run - the token itself is fine and does not need regenerating.");
            return 1;
        }

        if (string.IsNullOrEmpty(token))
        {
            error.WriteLine($"{section}.network is configured but carries no token, so this endpoint is not LAN-exposed.");
            error.WriteLine("Run --configure-network to generate one.");
            return 1;
        }

        /* Every stderr line before the payload (D8), so a STDOUT redirect keeps the token and still shows
           the warning. */
        error.WriteLine();
        error.WriteLine(
            $"WARNING: the {tokenName} token below is written to STDOUT as PLAINTEXT. It gates ALL access to "
            + $"this endpoint, local clients included. Redirect it to an ACL'd file or pipe it to the clipboard; do not leave it in shell "
            + "scrollback, CI logs, or a screenshare.");
        error.WriteLine($"  Example (file):      PerformanceMonitor.Darling.Service.exe {verb} > token.txt");
        error.WriteLine($"  Example (clipboard): PerformanceMonitor.Darling.Service.exe {verb} | clip");
        error.WriteLine($"  {howClientsPresentIt}");
        error.WriteLine(
            "  If this token has actually LEAKED, reprinting it is not the fix: --configure-network generates a new "
            + "one, which invalidates every client already configured against the old one.");
        error.WriteLine();

        output.WriteLine(token);
        return 0;
    }

    /// <summary>The name of the certificate on the VIEWER machine, and the <c>Root Certificate=</c> value both viewer verbs emit.
    /// It matches the store's own file name, so a copied folder needs no re-pointing.</summary>
    public const string ViewerClientCertificateFileName = "server.crt";

    /// <summary>Everything a remote viewer seat needs, from darling.json and the managed store's on-disk material: where to dial, as whom, with which password,
    /// and the server cert to pin. Shared by <see cref="PrintViewerConnectionAsync"/> and <see cref="ExportViewerConfigAsync"/>.</summary>
    /// <param name="CertificatePath">The store-side <c>server.crt</c>. It may not exist yet: the print verb still has a useful string, the export does not.</param>
    private sealed record ViewerHandoff(
        string Host, int Port, string Role, string Password, string CertificatePath);

    /// <summary>Resolves the remote-viewer handoff material for every role the exposure admits (#2665), in <see cref="DarlingNetwork.NormalizeNetworkRoles"/>' order.
    /// Refusals and warnings go to <paramref name="error"/>, and null means exit 1. Managed mode and Windows only (DPAPI files and TLS cert).
    /// Fails closed on the first role whose credential is missing: the bootstrap did not complete and a partial handoff would hide that.</summary>
    /// <param name="verb">The CLI verb to name in refusals, e.g. <c>--export-viewer-config</c>.</param>
    /// <param name="action">What the verb would have produced, e.g. "print" / "export", for the no-remote-connection refusal.</param>
    [SupportedOSPlatform("windows")]
    private static async Task<IReadOnlyList<ViewerHandoff>?> ResolveViewerHandoffsAsync(
        DarlingConfig config, string verb, string action, TextWriter error, CancellationToken cancellationToken)
    {
        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return null;
        }

        if (!postgres.Managed)
        {
            error.WriteLine(
                $"{verb} is for the managed store only. In bring-your-own mode " +
                "(postgres.connectionString), your own PostgreSQL governs network exposure and credentials — " +
                "build the remote viewer's connection string from your own role + TLS setup.");
            return null;
        }

        /* Every pg_hba login role the network exposure names — default viewer (read-only, the secure default).
           An explicitly-invalid value is a hard error: the store degrades to loopback for it, so no remote
           connection exists at all. */
        var network = postgres.Network;
        var allRoles = DarlingNetwork.NormalizeNetworkRoles(network?.Role);
        if (allRoles is null || allRoles.Count == 0)
        {
            error.WriteLine(
                $"postgres.network.role '{network?.Role}' is invalid — it must be \"viewer\" (default, read-only), " +
                $"\"admin\", \"sources\" (external alert source logins), or several (e.g. \"admin,viewer\"). The store " +
                $"degrades to loopback for an unknown role, so there is no remote connection to {action}.");
            return null;
        }

        /* #5654: "sources" admits the external alert source logins, which are not a viewer seat: each source's connection
           string comes from --add-alert-source, and there is no credential file for it here. */
        var roles = allRoles
            .Where(r => !string.Equals(r, DarlingManagedPostgres.AlertSourcesNetworkToken, StringComparison.Ordinal))
            .ToList();
        if (roles.Count == 0)
        {
            error.WriteLine(
                $"postgres.network.role admits only external alert source logins (\"sources\"), so there is no viewer seat " +
                $"to {action}. Add \"viewer\" or \"admin\" to the field for a remote Viewer; a source's connection string " +
                "comes from --add-alert-source.");
            return null;
        }

        /* Warn (not fail) when the store is not actually network-exposed: the operator still gets a template,
           but the endpoint will not accept it until postgres.network.listen is set and the service restarted. */
        if (!DarlingNetwork.IsExposedListenAddress(network?.Listen))
        {
            error.WriteLine(
                "WARNING: postgres.network.listen is not a network address, so the managed store is loopback-only " +
                "right now. Set postgres.network (listen + allowFrom) and restart the service to expose it (which " +
                "also generates the TLS cert), then re-run this command.");
        }

        var host = ResolveViewerHost(network?.Listen);

        /* Decrypt each role's DPAPI-LocalMachine credential (Windows-only; the caller is IsWindows-guarded).
           Every credential and the cert live in the same directory (ParentOf(dataDirectory)), so the cert
           path is role-independent. */
        var dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(postgres);
        var certificatePath = ManagedStoreCertificatePath(dataDirectory);

        var handoffs = new List<ViewerHandoff>(roles.Count);
        foreach (var role in roles)
        {
            var credentialPath = string.Equals(role, "admin", StringComparison.Ordinal)
                ? DarlingManagedPostgres.AdminCredentialPathFor(dataDirectory)
                : DarlingManagedPostgres.ViewerCredentialPathFor(dataDirectory);

            if (!File.Exists(credentialPath))
            {
                /* #2197: which of the two things this means is decided from the store's own files, not assumed.
                   A bootstrap that has already failed produces this same absence, and telling THAT operator to
                   start the service again is the dead end the field report walked into. */
                error.WriteLine(DarlingStoreBootstrapEvidence.MissingCredentialMessage(
                    $"The '{role}' role credential ({credentialPath})",
                    "provisions the least-privilege roles and their credentials",
                    dataDirectory));
                return null;
            }

            string password;
            try
            {
                password = DarlingSecrets.Unprotect((await File.ReadAllTextAsync(credentialPath, cancellationToken)).Trim());
            }
            catch (Exception ex)
            {
                error.WriteLine(
                    $"Could not decrypt the '{role}' credential at {credentialPath}: {ex.Message} (DPAPI-LocalMachine — " +
                    "run this on the same machine as the service, under an account that can read the credential).");
                return null;
            }

            handoffs.Add(new ViewerHandoff(host, postgres.Port, role, password, certificatePath));
        }

        return handoffs;
    }

    /// <summary>The single seat <c>--export-viewer-config</c> writes when the exposure admits both roles (#2665): the LEAST-PRIVILEGE one,
    /// because the folder holds a live credential and is handed to someone else. The admin string stays one <c>--print-viewer-connection</c> away. Pure.</summary>
    private static ViewerHandoff SelectExportSeat(IReadOnlyList<ViewerHandoff> handoffs)
    {
        foreach (var handoff in handoffs)
        {
            if (string.Equals(handoff.Role, "viewer", StringComparison.Ordinal))
            {
                return handoff;
            }
        }

        return handoffs[0];
    }

    /// <summary>#1953: writes the viewer machine's handoff folder: a ready-to-use <c>darling.json</c>, the store's <c>server.crt</c> and a <c>README.txt</c>.
    /// Managed mode and Windows only. The cert is required (unlike <see cref="PrintViewerConnectionAsync"/>): a verify-full connection cannot complete without it.
    /// The written darling.json holds a LIVE credential: the verb warns on STDERR, ACLs the file and confirms that, returning 2 when it is still readable.
    /// Refused before any load or decrypt, because a failure cannot be undone: the service's own config directory, a darling.json this verb did not write, and a junction or symlink.
    /// Re-exporting over its own output is silent.</summary>
    /// <param name="outputDirectory">Where to write; null = a <c>viewer-config</c> folder beside darling.json.</param>
    /// <returns>0 exported and protected; 1 refused or failed; 2 exported but the secret is NOT protected.</returns>
    [SupportedOSPlatform("windows")]
    public static async Task<int> ExportViewerConfigAsync(
        string? configPath, string? outputDirectory, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var servicePath = DarlingConfig.ResolveConfigPath(configPath);
        var targetDirectory = ResolveViewerExportDirectory(servicePath, outputDirectory);

        /* Destination guards run FIRST — before any config load or credential decrypt — because they are pure
           path questions and because the failure they prevent is unrecoverable. Nothing below has touched
           DPAPI yet, so a bad argument costs nothing. */
        if (File.Exists(targetDirectory)
            || Path.TrimEndingDirectorySeparator(targetDirectory).EndsWith(".json", StringComparison.OrdinalIgnoreCase))
        {
            /* This verb's positional argument is the DESTINATION, while every sibling verb's is a config path,
               so an operator with sibling muscle memory types darling.json here. */
            error.WriteLine(
                $"'{targetDirectory}' is a file, not a directory. This verb's argument is the DESTINATION folder " +
                "for the exported viewer files; to point it at a different darling.json, use --config <path> " +
                "(e.g. --export-viewer-config D:\\handoff --config C:\\Darling\\darling.json).");
            return 1;
        }

        var exportedConfigPath = Path.Combine(targetDirectory, ViewerConfigFileName);

        /* The unrecoverable one: exporting INTO the service's own config directory would overwrite the
           service's darling.json with the viewer's, destroying every monitored server, every DPAPI
           encryptedPassword, and the MCP/web tokens — none of which exist anywhere else. One keystroke from
           a legitimate command (the install directory is the obvious place to put a handoff folder).
           #1973 — this compare is LEXICAL: Path.GetFullPath normalizes text and does not resolve links, so a
           junction on an ANCESTOR of the destination (say C:\Data\handoff, where C:\Data links into the
           service's own directory) reads as a different path here and slips past — as it does past the leaf
           junction check below, whose attributes describe only the last component. Deliberately NOT chased
           with a chain-resolving walk, because the destructive case is already refused one layer down: the
           per-FILE TryCheckExportTarget goes through the OS's REAL path resolution (File.GetAttributes and
           File.ReadAllText follow the whole junction chain to the actual file), and the service's own
           darling.json carries no export marker, so such a run stops with "not written by
           --export-viewer-config" before anything is deleted. What survives the gap is only "the files land
           in a directory the junction-planter chose" — and planting a junction in the ancestor chain of the
           operator's destination already means controlling that destination's fate. */
        if (string.Equals(
                Path.GetFullPath(exportedConfigPath), Path.GetFullPath(servicePath), StringComparison.OrdinalIgnoreCase))
        {
            error.WriteLine(
                $"Refusing to export into {targetDirectory}: that would overwrite the SERVICE's own {ViewerConfigFileName} " +
                $"({servicePath}) with the viewer's, destroying its monitored servers, encrypted passwords and tokens. " +
                "Name a different destination — the default (no argument) is a viewer-config subfolder beside it.");
            return 1;
        }

        /* A destination that is a junction/symlink is refused: creating one needs no privilege on Windows, so
           it is how an unprivileged local user redirects a cleartext credential into a directory they control.
           #1973 — leaf-only, and knowingly so: DirectoryInfo.Attributes describes THIS directory, never the
           ones above it, so this shares the ancestor-junction blind spot recorded on the guard above, and the
           same per-file marker check in TryCheckExportTarget is the backstop that actually holds. */
        if (Directory.Exists(targetDirectory)
            && new DirectoryInfo(targetDirectory).Attributes.HasFlag(FileAttributes.ReparsePoint))
        {
            error.WriteLine(
                $"Refusing to export into {targetDirectory}: it is a junction or symbolic link, so the real " +
                "destination is somewhere else. Export to a real directory.");
            return 1;
        }

        /* Overwrite only what THIS verb wrote — for ALL THREE files, not just the secret-bearing one. They
           land in the same operator-nameable directory, so each is equally a place a local user can plant a
           symlink to redirect the write, or pre-create a file to keep OWNERSHIP of (a Windows owner retains
           WRITE_DAC no matter what DACL is applied afterwards). Re-exporting after a credential or
           certificate rotation is a documented workflow, so an export of ours is replaced silently; anything
           else stops the run. Checked here, before the config load and the credential decrypt, because these
           are pure filesystem questions — and check-only: nothing is deleted until the write itself, so a run
           that fails later has not thrown away the previous export. */
        foreach (var (path, marker) in new[]
        {
            (exportedConfigPath, ViewerConfigMarker),
            (Path.Combine(targetDirectory, ViewerClientCertificateFileName), CertificatePemMarker),
            (Path.Combine(targetDirectory, ViewerReadmeFileName), ViewerReadmeMarker),
        })
        {
            if (!TryCheckExportTarget(path, marker, error))
            {
                return 1;
            }
        }

        if (targetDirectory.StartsWith(@"\\", StringComparison.Ordinal))
        {
            error.WriteLine(
                $"WARNING: {targetDirectory} is a network path. The exported {ViewerConfigFileName} holds a live " +
                "password, and the file ACL this verb applies locally does not necessarily hold on a remote share — " +
                "check the share's permissions yourself.");
        }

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

        var handoffs = await ResolveViewerHandoffsAsync(
            config, "--export-viewer-config", "export", error, cancellationToken);
        if (handoffs is null)
        {
            return 1;
        }

        /* One folder holds one live credential, so a multi-role exposure has to CHOOSE — and the folder is
           what gets handed to somebody else, so the choice is the read-only seat (see SelectExportSeat).
           Saying which, and where the other one is, because an operator who set "admin,viewer" and got a
           folder back would otherwise have no way to know a seat was picked for them. */
        var handoff = SelectExportSeat(handoffs);
        if (handoffs.Count > 1)
        {
            error.WriteLine(
                $"NOTE: postgres.network.role admits '{string.Join("', '", handoffs.Select(h => h.Role))}'. This folder is the " +
                $"'{handoff.Role}' seat (the least-privileged of them). For another role's connection string, run " +
                "--print-viewer-connection, which prints one per admitted role.");
        }

        string certificate;
        if (!File.Exists(handoff.CertificatePath))
        {
            error.WriteLine(
                $"Cannot export: the server TLS certificate ({handoff.CertificatePath}) does not exist yet, and the " +
                "exported connection uses SSL Mode=VerifyFull — without the cert the viewer could not connect. The " +
                "service generates it on its first managed start with postgres.network exposed: set postgres.network " +
                "(listen + allowFrom), restart the service, then re-run this command.");
            return 1;
        }

        /* #2117: prefer the distributable ROOT on chain-shaped stores — the print verb's rule. */
        var exportCertPath = DarlingManagedPostgres.RootCertificatePathFor(handoff.CertificatePath);
        if (!File.Exists(exportCertPath))
        {
            exportCertPath = handoff.CertificatePath;
        }

        try
        {
            certificate = (await File.ReadAllTextAsync(exportCertPath, cancellationToken)).Trim();
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not read the server TLS certificate ({exportCertPath}): {ex.Message}");
            return 1;
        }

        var configFile = exportedConfigPath;
        var certificateFile = Path.Combine(targetDirectory, ViewerClientCertificateFileName);
        var readmeFile = Path.Combine(targetDirectory, ViewerReadmeFileName);

        /* The live-secret warning goes out BEFORE the write, naming the file — so an operator who walks away
           mid-run has still been told a credential-bearing file is landing there (#1953 item 3's ordering rule,
           applied to the verb that writes the secret rather than printing it). */
        error.WriteLine();
        error.WriteLine(
            $"WARNING: {configFile} will contain a LIVE database password (the '{handoff.Role}' role) in cleartext, " +
            "because that is what the viewer connects with. Copy the folder over a channel you trust, and keep the " +
            "file ACL'd to the operator account on the viewer machine.");

        /* One timestamp for the whole export: the two files date the same act, and sampling the clock twice
           can straddle a second boundary and print two. */
        var generatedUtc = DateTimeOffset.UtcNow;

        bool secretProtected;
        try
        {
            Directory.CreateDirectory(targetDirectory);

            await WriteExportFileAsync(
                configFile,
                BuildViewerConfigJson(
                    BuildViewerConnectionString(
                        handoff.Host, handoff.Port, handoff.Role, handoff.Password, ViewerClientCertificateFileName),
                    generatedUtc),
                restrictToOperators: true,
                cancellationToken);

            /* Only this file gets an ACL: it is the only one carrying a secret, and it is created with that ACL
               already in place. The certificate is public by construction and the README has nothing in it — but
               all three go through the same replace-safely path above, because the ownership and symlink
               problems are about the PATH, not about what the file contains. */
            secretProtected = ConfirmExportedSecretIsProtected(configFile, error);

            await WriteExportFileAsync(certificateFile, certificate + Environment.NewLine, restrictToOperators: false, cancellationToken);
            await WriteExportFileAsync(
                readmeFile,
                BuildViewerConfigReadme(handoff.Host, handoff.Port, handoff.Role, generatedUtc),
                restrictToOperators: false,
                cancellationToken);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not write the viewer config to {targetDirectory}: {ex.Message}");

            /* A write that died part-way can leave a file holding the start of a live password. Remove it, and
               say so either way — "the export failed" must not leave an unmentioned secret on disk.
               #1973 — and sweep the OTHER TWO as well, not just the secret-bearing one: each write DELETES the
               previous export's copy before recreating it, so a failure part-way through leaves a mix of new
               and stale files with no config to go with them — the half-finished handoff this verb exists to
               refuse. The cert and the README are always safe to remove (neither carries a secret and neither
               is usable without the config), so the folder is emptied of this verb's files rather than left
               looking exportable. Every file still on disk is NAMED; each removal stands alone, so one that
               fails masks neither the original error nor the other removals. */
            TryRemovePartialExport(
                configFile,
                "it held a live password — the whole of one if the write that failed was a later file",
                "it holds a live password",
                error);
            TryRemovePartialExport(
                certificateFile,
                "cleanup — no secret in it, but it belonged to an export that did not finish",
                "it is a leftover of the failed export, not a secret",
                error);
            TryRemovePartialExport(
                readmeFile,
                "cleanup — no secret in it, but it belonged to an export that did not finish",
                "it is a leftover of the failed export, not a secret",
                error);

            return 1;
        }

        if (string.Equals(handoff.Role, "admin", StringComparison.Ordinal))
        {
            error.WriteLine(
                "NOTE: 'admin' is a WRITE credential holding the config-table pivot surface. Prefer the default " +
                "'viewer' (read-only) for a remote seat; if you must use 'admin', NTFS-ACL the exported file on the " +
                "viewer machine too.");
        }

        error.WriteLine();
        error.WriteLine("Copy the whole folder to the viewer machine and put the three files NEXT TO the Viewer");
        error.WriteLine("executable — that works unedited. To keep them elsewhere, point DARLING_CONFIG at the");
        error.WriteLine($"{ViewerConfigFileName} — also unedited, because a bare \"Root Certificate\" resolves against the");
        error.WriteLine($"folder holding {ViewerConfigFileName}, wherever that is. {ViewerReadmeFileName} explains every field.");
        error.WriteLine("Re-run this command after the store's certificate is regenerated (a changed bind IP rotates it).");
        error.WriteLine();

        output.WriteLine(targetDirectory);
        output.WriteLine(configFile);
        output.WriteLine(certificateFile);
        output.WriteLine(readmeFile);

        /* The files exist and work, but an unprotected cleartext credential is not a success an automation
           should read as one — exit non-zero so a script stops, with the manifest already printed so the
           operator can act on the exact file. */
        return secretProtected ? 0 : 2;
    }

    /// <summary>The exported viewer folder's file names — the JSON the Viewer resolves by name, the cert its
    /// <c>Root Certificate=</c> points at, and the operator-facing field reference (#1953 item 4).</summary>
    public const string ViewerConfigFileName = "darling.json";
    public const string ViewerReadmeFileName = "README.txt";

    /// <summary>The first comment line of an exported viewer config, and how a re-export tells its OWN previous output from a file it must not clobber
    /// (an operator's real darling.json, or one pre-created by an attacker who wants to keep ownership). Anything lacking this line stops the run.</summary>
    public const string ViewerConfigMarker = "PerformanceMonitor Darling - VIEWER configuration.";

    /// <summary>The README's own first line — its half of the same identity check.</summary>
    public const string ViewerReadmeMarker = "PerformanceMonitor Darling - remote Viewer setup";

    /// <summary>What a <c>server.crt</c> at the destination must look like to be replaceable: a PEM
    /// certificate block. The exported cert is a copy of the store's, so unlike the other two it carries no
    /// marker of ours — but a file at that path that is not a certificate at all is still someone else's,
    /// and replacing it silently is the behavior being prevented.</summary>
    public const string CertificatePemMarker = "-----BEGIN CERTIFICATE-----";

    /// <summary>Parses <c>--export-viewer-config</c>'s arguments STRICTLY, never guessing. A last-wins loop would take an unrecognized flag as the DESTINATION,
    /// and a bare <c>--config</c> would write a live cleartext password to a folder literally named <c>--config</c>.
    /// Returns false with a printable <paramref name="errorMessage"/> otherwise. Pure.</summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static bool TryParseExportViewerConfigArgs(
        string[] rest, out string? configPath, out string? outputDirectory, out string? errorMessage)
    {
        configPath = null;
        outputDirectory = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length)
                {
                    errorMessage = "--config needs a path: --export-viewer-config [directory] --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage =
                    $"Unknown option for --export-viewer-config: {arg}" + Environment.NewLine +
                    "Usage: --export-viewer-config [destination directory] [--config <path to darling.json>]";
                return false;
            }

            if (outputDirectory is not null)
            {
                errorMessage = $"--export-viewer-config takes ONE destination directory; got '{outputDirectory}' and '{arg}'.";
                return false;
            }

            outputDirectory = arg;
        }

        return true;
    }

    /// <summary>Where <see cref="ExportViewerConfigAsync"/> writes: the operator's directory when named, else a <c>viewer-config</c> folder beside the service's darling.json. Pure.</summary>
    public static string ResolveViewerExportDirectory(string configPath, string? outputDirectory)
    {
        if (!string.IsNullOrWhiteSpace(outputDirectory))
        {
            return Path.GetFullPath(outputDirectory.Trim());
        }

        var configDirectory = Path.GetDirectoryName(Path.GetFullPath(configPath));
        return Path.Combine(
            string.IsNullOrEmpty(configDirectory) ? AppContext.BaseDirectory : configDirectory,
            "viewer-config");
    }

    /// <summary>The exported viewer <c>darling.json</c> (#1953): <c>managed: false</c> and the verbatim connection string, with every field and the valid
    /// <c>Root Certificate=</c> values documented in <c>//</c> comments IN the file. The Viewer parses with <c>JsonCommentHandling.Skip</c> and <c>AllowTrailingCommas</c>,
    /// so it is consumed as-is (<see cref="!:ViewerSettings"/> is pinned against this text by <c>DarlingExportViewerConfigTests</c>).
    /// Hand-composed because <c>System.Text.Json</c> cannot write comments. Pure.</summary>
    public static string BuildViewerConfigJson(string connectionString, DateTimeOffset generatedUtc) =>
        "{" + Environment.NewLine +
        "  // " + ViewerConfigMarker + Environment.NewLine +
        $"  // Generated by --export-viewer-config at {generatedUtc.ToUniversalTime():yyyy-MM-dd HH:mm:ss}Z. Nothing here needs hand-editing." + Environment.NewLine +
        "  //" + Environment.NewLine +
        "  // THIS FILE CONTAINS A LIVE DATABASE PASSWORD. Keep it ACL'd to the operator account." + Environment.NewLine +
        "  //" + Environment.NewLine +
        "  // WHERE TO PUT THESE FILES on the viewer machine:" + Environment.NewLine +
        "  //   Keep the three together, anywhere. Nothing here needs editing either way, because a" + Environment.NewLine +
        "  //   bare Root Certificate name resolves against the folder holding darling.json - not" + Environment.NewLine +
        "  //   against the folder the Viewer happens to be launched from." + Environment.NewLine +
        "  //" + Environment.NewLine +
        "  //   Copy all three next to the Viewer executable and it finds darling.json by itself." + Environment.NewLine +
        "  //   To keep the folder somewhere else instead, point the DARLING_CONFIG environment" + Environment.NewLine +
        "  //   variable at this file - the server.crt beside it still resolves, nothing to edit." + Environment.NewLine +
        "  //   (The Viewer also looks one folder up from itself, for the release zip's viewer\\ layout.)" + Environment.NewLine +
        "  \"postgres\": {" + Environment.NewLine +
        "    // false = this machine does not RUN a store, it connects to one. The service host's own" + Environment.NewLine +
        "    // darling.json says true; that flag is about who OWNS the PostgreSQL, not who is connecting." + Environment.NewLine +
        "    // A viewer left on true would hunt for a bundled local PostgreSQL that is not there." + Environment.NewLine +
        "    \"managed\": false," + Environment.NewLine +
        Environment.NewLine +
        "    // Consumed VERBATIM by the Viewer (Npgsql keywords):" + Environment.NewLine +
        "    //   Host / Port      the service host's exposed store endpoint (its postgres.network.listen + postgres.port)" + Environment.NewLine +
        "    //   Username         the least-privilege store role: viewer = read-only, admin = read + config writes" + Environment.NewLine +
        "    //   Password         that role's live password (rotate by re-running the export after a rotation)" + Environment.NewLine +
        "    //   Database         always darling" + Environment.NewLine +
        "    //   Search Path      collect,config,public - resolves the bare table names the Viewer queries" + Environment.NewLine +
        "    //   SSL Mode         VerifyFull - encrypted AND the server certificate must match Host. Do not" + Environment.NewLine +
        "    //                    downgrade it to Require: that keeps the encryption but stops verifying the" + Environment.NewLine +
        "    //                    certificate, so Root Certificate below would be ignored entirely." + Environment.NewLine +
        "    //   Root Certificate the server.crt exported beside this file. A relative value resolves" + Environment.NewLine +
        "    //                    against the folder holding darling.json, so the name below is correct" + Environment.NewLine +
        "    //                    wherever you keep these files and however the Viewer is launched." + Environment.NewLine +
        "    //                    Valid values:" + Environment.NewLine +
        "    //                      server.crt              a bare name - the certificate exported" + Environment.NewLine +
        "    //                                              beside this file" + Environment.NewLine +
        "    //                      certs\\server.crt        a relative subpath - same anchor" + Environment.NewLine +
        "    //                      C:\\Darling\\server.crt   an absolute path - used exactly as written," + Environment.NewLine +
        "    //                                              for a certificate kept elsewhere" + Environment.NewLine +
        "    //                    It must be the PEM the SERVICE generated (exported beside this file);" + Environment.NewLine +
        "    //                    VerifyFull rejects any other certificate, including a re-issued one." + Environment.NewLine +
        $"    \"connectionString\": {JsonSerializer.Serialize(connectionString)}" + Environment.NewLine +
        "  }" + Environment.NewLine +
        "}" + Environment.NewLine;

    /// <summary>The exported <c>README.txt</c> (#1953): the field reference from the JSON's comments plus the "copy this folder" instruction.
    /// Takes no password: the credential lives in one exported file only. Pure.</summary>
    public static string BuildViewerConfigReadme(string host, int port, string role, DateTimeOffset generatedUtc) =>
        "PerformanceMonitor Darling - remote Viewer setup" + Environment.NewLine +
        "================================================" + Environment.NewLine +
        Environment.NewLine +
        $"Generated by --export-viewer-config at {generatedUtc.ToUniversalTime():yyyy-MM-dd HH:mm:ss}Z on the service host." + Environment.NewLine +
        Environment.NewLine +
        "TO USE IT" + Environment.NewLine +
        "  Copy these three files next to the Viewer executable on the viewer machine, then start the" + Environment.NewLine +
        "  Viewer. Nothing to edit." + Environment.NewLine +
        Environment.NewLine +
        "  To keep the folder somewhere else instead, set the DARLING_CONFIG environment variable to the" + Environment.NewLine +
        "  darling.json inside it. Still nothing to edit: the Viewer resolves a bare Root Certificate" + Environment.NewLine +
        "  name against the folder holding darling.json, so the server.crt beside it is found wherever" + Environment.NewLine +
        "  you keep the folder. See THE FIELDS below." + Environment.NewLine +
        Environment.NewLine +
        "WHAT IS IN HERE" + Environment.NewLine +
        $"  {ViewerConfigFileName}      the Viewer's configuration. CONTAINS A LIVE DATABASE PASSWORD - treat it as a secret," + Environment.NewLine +
        "                    ACL it to your account, and do not commit it or mail it around." + Environment.NewLine +
        $"  {ViewerClientCertificateFileName}        the store's TLS certificate. The connection pins THIS file; the Viewer will" + Environment.NewLine +
        "                    refuse any other certificate." + Environment.NewLine +
        $"  {ViewerReadmeFileName}        this file." + Environment.NewLine +
        Environment.NewLine +
        "THE FIELDS" + Environment.NewLine +
        "  managed = false   This machine does not RUN a store, it connects to one over the network. The" + Environment.NewLine +
        "                    SERVICE host's own darling.json says managed = true, which is about who OWNS" + Environment.NewLine +
        "                    the PostgreSQL, not who connects. A viewer left on true looks for a bundled" + Environment.NewLine +
        "                    local PostgreSQL that does not exist there and fails." + Environment.NewLine +
        "  connectionString  Handed to Npgsql verbatim. This export's values:" + Environment.NewLine +
        Environment.NewLine +
        $"      Host={host} / Port={port}" + Environment.NewLine +
        "          the exposed store endpoint on the service host." + Environment.NewLine +
        $"      Username={role}" + Environment.NewLine +
        "          the least-privilege store role: viewer = read-only, admin = read plus the" + Environment.NewLine +
        "          Viewer's config writes." + Environment.NewLine +
        "      Password=<that role's live password>" + Environment.NewLine +
        "          filled in for you. It is in darling.json and nowhere else, including this file." + Environment.NewLine +
        "      Database=darling" + Environment.NewLine +
        "          always." + Environment.NewLine +
        "      Search Path=collect,config,public" + Environment.NewLine +
        "          resolves the bare table names the Viewer queries." + Environment.NewLine +
        "      SSL Mode=VerifyFull" + Environment.NewLine +
        "          encrypted AND the server certificate must match Host. Do NOT downgrade this to" + Environment.NewLine +
        "          Require: the encryption stays, the verification stops, and Root Certificate is" + Environment.NewLine +
        "          then ignored entirely." + Environment.NewLine +
        $"      Root Certificate={ViewerClientCertificateFileName}" + Environment.NewLine +
        "          the certificate exported beside darling.json. A relative value resolves against" + Environment.NewLine +
        "          the folder holding darling.json, so this name is correct wherever you keep these" + Environment.NewLine +
        "          three files and however the Viewer is launched. Valid values:" + Environment.NewLine +
        "            server.crt              a bare name - the certificate exported beside this file." + Environment.NewLine +
        "            certs\\server.crt        a relative subpath - same anchor." + Environment.NewLine +
        "            C:\\Darling\\server.crt   an absolute path - used exactly as written, for a" + Environment.NewLine +
        "                                    certificate kept elsewhere." + Environment.NewLine +
        "          It must be the PEM the SERVICE generated; VerifyFull rejects any other" + Environment.NewLine +
        "          certificate, including a re-issued one." + Environment.NewLine +
        Environment.NewLine +
        "IF IT DOES NOT CONNECT" + Environment.NewLine +
        "  - Certificate errors: keep server.crt in the same folder as darling.json (that is what a bare" + Environment.NewLine +
        "    Root Certificate name resolves to), or point Root Certificate at wherever you moved it." + Environment.NewLine +
        "    The Viewer's startup log and its connection-failure window print the absolute path it opened." + Environment.NewLine +
        "  - The store's certificate is regenerated when its bind IP changes. Re-run --export-viewer-config" + Environment.NewLine +
        "    on the service host and replace this folder." + Environment.NewLine +
        $"  - The service host must be reachable on port {port} (its firewall rule is scoped to the allowed CIDR)," + Environment.NewLine +
        "    and its postgres.network block must still name this network." + Environment.NewLine;

    /// <summary>Decides whether one export target can be written, WITHOUT touching it: refuses a symlink or junction (it redirects the write, and creating one needs no privilege on Windows)
    /// and an existing file that is not recognizably a previous export's. Applied to all three exported files, because ownership and redirection belong to the PATH, not the contents.
    /// <para>The link check reads the path's ATTRIBUTES, which describe the LINK, while every other file API follows it.
    /// A link to a missing target still reports as existing on Windows, so the identity check would fail with a puzzling "could not read" instead of naming the link.</para></summary>
    private static bool TryCheckExportTarget(string path, string ourMarker, TextWriter error)
    {
        FileAttributes attributes;
        try
        {
            attributes = File.GetAttributes(path);
        }
        catch (FileNotFoundException)
        {
            return true;
        }
        catch (DirectoryNotFoundException)
        {
            /* The destination folder does not exist yet — the normal first-export case. */
            return true;
        }
        catch (Exception ex)
        {
            error.WriteLine($"Refusing to write {path}: could not inspect it ({ex.Message}).");
            return false;
        }

        if (attributes.HasFlag(FileAttributes.ReparsePoint))
        {
            var target = TryDescribeLinkTarget(path);
            error.WriteLine(
                $"Refusing to write {path}: it is a symbolic link{target}, so the real destination is somewhere " +
                "else. Export to a directory that does not contain one.");
            return false;
        }

        if (!File.Exists(path))
        {
            return true;
        }

        string existing;
        try
        {
            existing = File.ReadAllText(path);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not read the existing {path} to check whether it is ours: {ex.Message}");
            return false;
        }

        if (!existing.Contains(ourMarker, StringComparison.Ordinal))
        {
            error.WriteLine(
                $"Refusing to overwrite {path}: it was not written by --export-viewer-config. " +
                "Export to an empty directory, or move that file aside first.");
            return false;
        }

        return true;
    }

    /// <summary>Best-effort " (to X)" for the refusal message; naming the target is a convenience, so a
    /// failure to resolve it must not change the refusal itself.</summary>
    private static string TryDescribeLinkTarget(string path)
    {
        try
        {
            return File.ResolveLinkTarget(path, returnFinalTarget: false) is { } link
                ? $" (to {link.FullName})"
                : string.Empty;
        }
        catch (Exception)
        {
            return string.Empty;
        }
    }

    /// <summary>Best-effort removal of one file left by a failed export (#1973), naming the outcome either way.
    /// Every path out is a message, not a throw, so a failed removal neither masks the original error nor stops the other removals.</summary>
    /// <param name="path">The exported file to remove.</param>
    /// <param name="whyRemoved">Parenthetical for the "Removed" line: for darling.json, that it held the secret.</param>
    /// <param name="whatItIs">What a survivor is, for the "left behind" line.</param>
    private static void TryRemovePartialExport(string path, string whyRemoved, string whatItIs, TextWriter error)
    {
        try
        {
            /* File.GetAttributes rather than File.Exists, and for the same reason TryCheckExportTarget uses
               it: Exists answers FALSE for a dangling symlink, which would leave a planted link unmentioned
               by the one sweep whose whole job is to account for what is on disk. */
            _ = File.GetAttributes(path);
        }
        catch (FileNotFoundException)
        {
            /* The run never got this far — nothing on disk, so nothing to name. */
            return;
        }
        catch (DirectoryNotFoundException)
        {
            return;
        }
        catch (Exception inspectFailure)
        {
            error.WriteLine(
                $"WARNING: could not check whether {path} was left behind ({inspectFailure.Message}) — " +
                $"if it is there, {whatItIs}. Check it yourself.");
            return;
        }

        try
        {
            File.Delete(path);
            error.WriteLine($"Removed {path} ({whyRemoved}).");
        }
        catch (Exception cleanupFailure)
        {
            error.WriteLine(
                $"WARNING: {path} was left behind ({cleanupFailure.Message}) — {whatItIs}. Delete it yourself.");
        }
    }

    /// <summary>Writes one exported file so THIS process owns it. Delete then <see cref="FileMode.CreateNew"/> rather than overwrite, because an overwrite keeps the existing owner
    /// and a Windows owner keeps <c>WRITE_DAC</c>, so someone else's file could have its ACL undone.
    /// <c>CreateNew</c> also makes anything that reappears after <see cref="TryCheckExportTarget"/> fail the create.
    /// With <paramref name="restrictToOperators"/> the file is created with <see cref="DarlingFileSecurity.CreateHardenedFile"/>'s ACL already applied.</summary>
    [SupportedOSPlatform("windows")]
    private static async Task WriteExportFileAsync(
        string path, string content, bool restrictToOperators, CancellationToken cancellationToken)
    {
        File.Delete(path);

        var stream = restrictToOperators
            ? DarlingFileSecurity.CreateHardenedFile(path, allowInteractiveRead: true)
            : new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        await using (stream.ConfigureAwait(false))
        {
            var writer = new StreamWriter(stream);
            await using (writer.ConfigureAwait(false))
            {
                await writer.WriteAsync(content.AsMemory(), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Confirms the exported viewer config, created restricted to SYSTEM, Administrators, the service account and the operator group, is not readable by ordinary users.
    /// "We tried" is not "not readable", so the credential-writing harden sites pair the call with <see cref="DarlingFileSecurity.IsReadableByOrdinaryUsers"/> and the exit code depends on the answer.
    /// Never throws: a failure is reported with the icacls that fixes it rather than throwing the folder away.</summary>
    [SupportedOSPlatform("windows")]
    private static bool ConfirmExportedSecretIsProtected(string path, TextWriter error)
    {
        try
        {
            if (DarlingFileSecurity.IsReadableByOrdinaryUsers(path))
            {
                error.WriteLine(
                    $"WARNING: {path} is STILL readable by ordinary users after hardening" +
                    $"{DarlingFileSecurity.DescribeOwnerAndExposure(path)}. It holds a LIVE password in cleartext. " +
                    "Delete it, or restrict it by hand before leaving this machine: " +
                    $"icacls \"{path}\" /inheritance:r /grant \"{DarlingFileSecurity.ServiceAccountDisplayName}\":F");
                return false;
            }
        }
        catch (Exception ex)
        {
            error.WriteLine(
                $"WARNING: could not confirm the ACL on {path} ({ex.Message}). It holds a LIVE password in " +
                "cleartext — check its permissions before leaving this machine.");
            return false;
        }

        return true;
    }

    /// <summary>The <c>Host=</c> value for the remote viewer connection: the bind IP itself when <paramref name="listen"/> is a concrete IP (not IPv4 loopback or a wildcard),
    /// which verify-full validates against the cert's iPAddress SAN, else the machine's hostname, which the cert carries as a dnsName SAN. Pure.</summary>
    public static string ResolveViewerHost(string? listen)
    {
        var trimmed = listen?.Trim();
        if (!string.IsNullOrEmpty(trimmed)
            && IPAddress.TryParse(trimmed, out var ip)
            && !(ip.AddressFamily == AddressFamily.InterNetwork && ip.GetAddressBytes()[0] == 127)
            && !ip.Equals(IPAddress.Any)
            && !ip.Equals(IPAddress.IPv6Any))
        {
            return trimmed;
        }

        return Environment.MachineName;
    }

    /// <summary>The remote viewer's paste-ready Npgsql connection string: resolved host, network role, verify-full TLS against the pinned server cert,
    /// the <c>darling</c> database and the collect/config search path, for the viewer's <c>postgres.connectionString</c> (<c>managed = false</c>).
    /// The managed role password is service-generated alphanumeric, so building the string by hand is safe. Pure.</summary>
    public static string BuildViewerConnectionString(
        string host, int port, string role, string password, string rootCertificatePath) =>
        $"Host={host};Port={port};Username={role};Password={password};Database=darling;" +
        $"Search Path=collect,config,public;SSL Mode=VerifyFull;Root Certificate={rootCertificatePath}";

    /// <summary>
    /// The managed store's TLS certificate (the PEM a remote client names in <c>Root Certificate</c>), beside the role credentials
    /// in the parent of the data directory. The viewer handoff and the alert source verbs (#5654) both name this file.
    /// </summary>
    internal static string ManagedStoreCertificatePath(string dataDirectory) =>
        Path.Combine(
            Path.GetDirectoryName(DarlingManagedPostgres.ViewerCredentialPathFor(dataDirectory))!,
            DarlingManagedPostgres.ServerCertFileName);
}
