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

/// <summary>
/// What the exe should do for its command-line, decided from the FIRST argument by
/// <see cref="DarlingCliCommands.ClassifyStartupArgs"/> (#1581). Before this, an UNRECOGNIZED flag
/// (the incident's <c>Service.exe --version</c>) fell through into a real service startup, spawning a
/// second instance — the outage. Now only <see cref="StartHost"/> (no args) or a recognized verb reaches
/// the host; anything else prints and exits.
/// </summary>
public enum StartupAction
{
    /// <summary>No arguments — run the service host (also how the SCM starts it).</summary>
    StartHost,

    /// <summary><c>--version</c>/<c>-v</c> — print the product version and exit 0.</summary>
    PrintVersion,

    /// <summary><c>--help</c>/<c>-h</c> — print usage and exit 0.</summary>
    PrintHelp,

    /// <summary>A recognized one-shot verb (encrypt-password, test-connection, …) — dispatched by Program.</summary>
    RunKnownVerb,

    /// <summary>An unrecognized argument — print "unknown option" + usage to stderr and exit non-zero.</summary>
    UnknownOption,
}

/// <summary>
/// One-shot CLI verbs the service exe supports alongside the Windows-service host — currently the
/// <c>--test-connection</c> / <c>--validate-config</c> pre-flight (Stage 2). It loads darling.json,
/// validates its shape, and probes EVERY configured server for reachability + permissions, reusing the SAME
/// <see cref="DarlingServerConnector.ProbeAsync"/> path the <c>test_connect</c> command runs — so a config
/// that validates from the CLI connects identically under the running service. Pure output formatting
/// (<see cref="FormatProbeLine"/>) is split out so it is unit-testable without live SQL.
/// </summary>
public static partial class DarlingCliCommands
{
    /// <summary>The verb that encrypts a SQL-auth password for darling.json (reads stdin).</summary>
    public static bool IsEncryptPasswordVerb(string arg) =>
        string.Equals(arg, "--encrypt-password", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb aliases handled by <see cref="TryGetValidateConfigVerb"/>.</summary>
    public static bool IsValidateConfigVerb(string arg) =>
        string.Equals(arg, "--test-connection", StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "--validate-config", StringComparison.OrdinalIgnoreCase);

    /// <summary>The config path <c>--validate-config</c> and <c>--test-connection</c> take (#12001): the arguments after the verb are
    /// either a bare path, as before, or <c>--config &lt;path&gt;</c> like most other verbs. No argument is no path (the usual resolution).
    /// A <c>--config</c> with nothing after it is an error, never a path named "--config".</summary>
    public static bool TryReadValidateConfigPath(string[] argsAfterVerb, out string? configPath, out string? errorMessage)
    {
        configPath = null;
        errorMessage = null;
        if (argsAfterVerb.Length == 0)
        {
            return true;
        }

        if (!string.Equals(argsAfterVerb[0], "--config", StringComparison.OrdinalIgnoreCase))
        {
            configPath = argsAfterVerb[0];
            return true;
        }

        if (argsAfterVerb.Length < 2 || argsAfterVerb[1].StartsWith('-'))
        {
            errorMessage = "--config needs a path: --validate-config [--config <path to darling.json>]";
            return false;
        }

        configPath = argsAfterVerb[1];
        return true;
    }

    /// <summary>The verb <see cref="CheckSettingsAsync"/> handles — the store host profile + per-setting
    /// verdict table (#4214).</summary>
    public static bool IsCheckSettingsVerb(string arg) =>
        string.Equals(arg, "--check-settings", StringComparison.OrdinalIgnoreCase);

    /// <summary>The spelling the bug-report template shows for the diagnostics-bundle verb.</summary>
    public const string DiagnosticsBundleVerbName = "--diagnostics-bundle";

    /// <summary>The verb <see cref="DiagnosticsBundleAsync"/> handles (#5097): <c>--diagnostics-bundle</c> or its short form <c>--diag-bundle</c>.</summary>
    public static bool IsDiagnosticsBundleVerb(string arg) =>
        string.Equals(arg, DiagnosticsBundleVerbName, StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "--diag-bundle", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="PrintViewerConnectionAsync"/> handles (darling-network-endpoints D8).</summary>
    public static bool IsPrintViewerConnectionVerb(string arg) =>
        string.Equals(arg, "--print-viewer-connection", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="PrintMcpToken"/> handles — reprint the MCP bearer token (#2479, item 2).</summary>
    public static bool IsPrintMcpTokenVerb(string arg) =>
        string.Equals(arg, "--print-mcp-token", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="PrintWebToken"/> handles — reprint the web dashboard access token.
    /// The issue asked for the MCP half; both tokens have the identical unrecoverable-loss problem and the
    /// identical DPAPI shape, so shipping one and not the other would leave half a fix behind.</summary>
    public static bool IsPrintWebTokenVerb(string arg) =>
        string.Equals(arg, "--print-web-token", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="ExportViewerConfigAsync"/> handles — write a COMPLETE viewer darling.json +
    /// server.crt + README.txt an operator copies to the viewer machine as-is (#1953).</summary>
    public static bool IsExportViewerConfigVerb(string arg) =>
        string.Equals(arg, "--export-viewer-config", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="ConfigureNetworkAsync"/> handles — the interactive exposure wizard (#1561).</summary>
    public static bool IsConfigureNetworkVerb(string arg) =>
        string.Equals(arg, "--configure-network", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="ConfigureFirewallAsync"/> handles — reconcile every scoped Darling firewall
    /// rule from darling.json, elevated (#1771). This is the ONLY place rules are created; the service itself
    /// only verifies them.</summary>
    public static bool IsConfigureFirewallVerb(string arg) =>
        string.Equals(arg, "--configure-firewall", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="HardenFiles"/> handles — re-apply the secret-file ACLs from an elevated
    /// prompt (#2352). The running service knows the correct ACL and cannot apply it: re-ACLing a file it does
    /// not own needs WRITE_DAC, and taking ownership needs a privilege a virtual service account is not
    /// granted, so it can only log the remedy. This is the actor that carries it out.</summary>
    public static bool IsHardenFilesVerb(string arg) =>
        string.Equals(arg, "--harden-files", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="GrantCertKeyAccess"/> handles: give the service account Read on the private key
    /// of a certificate in a Windows certificate store, from an elevated prompt (#7718).</summary>
    public static bool IsGrantCertKeyAccessVerb(string arg) =>
        string.Equals(arg, DarlingTlsKeyAccess.VerbName, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// <c>--grant-cert-key-access &lt;thumbprint&gt; [--account &lt;name&gt;] [--store-location &lt;LocalMachine|CurrentUser&gt;]
    /// [--store-name &lt;name&gt;]</c> (#7718): adds one Read entry for one account (the service's registered account unless
    /// <c>--account</c> names another) to the private key of the certificate the thumbprint names, keeping every existing
    /// entry, and changes nothing without elevation (LocalMachine) or when the account already has Read. The rules and
    /// the seams are <see cref="DarlingTlsKeyAccess"/>. Returns the process exit code.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static int GrantCertKeyAccess(string[] rest, TextWriter output, TextWriter error)
    {
        if (!DarlingTlsKeyAccess.TryParseArgs(rest, out var parsed, out var problem))
        {
            error.WriteLine(problem);
            return 1;
        }

        return DarlingTlsKeyAccess.RunForReal(parsed!, output, error);
    }

    /// <summary>The flag that makes <see cref="IsHardenFilesVerb"/>'s verb run only <see cref="HardenTlsKeyFilesOnly(string?, TextWriter, TextWriter)"/>
    /// (#5700); the scripts pass it, and it is not in the help text.</summary>
    public static bool IsTlsKeyFilesOnlyFlag(string arg) =>
        string.Equals(arg, "--tls-key-files-only", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The arguments after <c>--harden-files</c>: <c>[--tls-key-files-only] [--config &lt;path to darling.json&gt;]</c>. The
    /// config path may also be given as the one bare argument (the verb's long-standing form), but not both. Returns false
    /// with a ready-to-print <paramref name="errorMessage"/> on anything else.
    /// </summary>
    public static bool TryParseHardenFilesArgs(string[] rest, out string? configPath, out bool tlsKeyFilesOnly, out string? errorMessage)
    {
        configPath = null;
        tlsKeyFilesOnly = false;
        errorMessage = null;
        const string Usage = "Usage: --harden-files [--config <path to darling.json>]";
        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (IsTlsKeyFilesOnlyFlag(arg))
            {
                tlsKeyFilesOnly = true;
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-') || configPath is not null)
                {
                    errorMessage = (configPath is not null ? "--config was given twice, or with a path argument too." : "--config needs a path.") + Environment.NewLine + Usage;
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-') || configPath is not null)
            {
                errorMessage = $"Unknown or unexpected argument for --harden-files: {arg}" + Environment.NewLine + Usage;
                return false;
            }

            configPath = arg;
        }

        return true;
    }

    /// <summary>
    /// The first lines <c>--harden-files</c> prints (#5700): the config file it checks, and, when no path was passed and
    /// <c>DARLING_CONFIG</c> is set, that the path came from that variable. The service does not read the variable, so an
    /// administrator whose session has it set can be checking a different file from the service's.
    /// </summary>
    internal static void WriteConfigSource(TextWriter output, string? passedPath, string resolvedConfig, Func<string, string?> environment)
    {
        output.WriteLine($"Config file: {resolvedConfig}");
        if (string.IsNullOrWhiteSpace(passedPath) && !string.IsNullOrWhiteSpace(environment("DARLING_CONFIG")))
        {
            output.WriteLine("  (taken from the DARLING_CONFIG environment variable, because no --config was passed. Pass --config <path> to check another file.)");
        }
    }

    /// <summary>The verb <see cref="EnableMcpAsync"/> handles — enable the MCP endpoint in the store (+ firewall).</summary>
    public static bool IsEnableMcpVerb(string arg) =>
        string.Equals(arg, "--enable-mcp", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="DisableMcpAsync"/> handles — disable the MCP endpoint in the store (+ firewall).</summary>
    public static bool IsDisableMcpVerb(string arg) =>
        string.Equals(arg, "--disable-mcp", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="EnableWebAsync"/> handles — enable the web-dashboard endpoint in the store (+ firewall).</summary>
    public static bool IsEnableWebVerb(string arg) =>
        string.Equals(arg, "--enable-web", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="DisableWebAsync"/> handles — disable the web-dashboard endpoint in the store (+ firewall).</summary>
    public static bool IsDisableWebVerb(string arg) =>
        string.Equals(arg, "--disable-web", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="BackfillRollupsAsync"/> handles — materialize the query-acceleration rollups
    /// back to raw's oldest row, behind a disk preflight (#1759 Phase 2).</summary>
    public static bool IsBackfillRollupsVerb(string arg) =>
        string.Equals(arg, "--backfill-rollups", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="CollapseLegacySlicesAsync"/> handles — repair the pre-#1907 Query Store
    /// split slices still sitting in stored rows, then re-materialize what they fed (#1912).</summary>
    public static bool IsCollapseLegacySlicesVerb(string arg) =>
        string.Equals(arg, "--collapse-legacy-slices", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="RecompressPlanDimAsync"/> handles — convert the plan dimension's
    /// pre-V54 text rows to the gzip form V54's write path produces (#2076).</summary>
    public static bool IsRecompressPlanDimVerb(string arg) =>
        string.Equals(arg, "--recompress-plan-dim", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="AddServerAsync"/> handles — register monitored server(s) in the store from a
    /// JSON array on STDIN (#2256). The store is authoritative after the first seed, so on a headless host with no
    /// GUI and no MCP client this was previously impossible: the web surface excludes the write tools by design
    /// and darling.json is a one-time bootstrap.</summary>
    public static bool IsAddServerVerb(string arg) =>
        string.Equals(arg, "--add-server", StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "--add-servers", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="AddAlertSourceAsync"/> handles: make a source for external alerts, a login of its own that can submit alerts and nothing else (#5654).</summary>
    public static bool IsAddAlertSourceVerb(string arg) =>
        string.Equals(arg, "--add-alert-source", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="RotateAlertSourceAsync"/> handles: give a source a new password (#5654).</summary>
    public static bool IsRotateAlertSourceVerb(string arg) =>
        string.Equals(arg, "--rotate-alert-source", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="RemoveAlertSourceAsync"/> handles: drop a source's login and its registry row (#5654).</summary>
    public static bool IsRemoveAlertSourceVerb(string arg) =>
        string.Equals(arg, "--remove-alert-source", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="ListAlertSourcesAsync"/> handles: list the sources and how they are doing (#5654).</summary>
    public static bool IsListAlertSourcesVerb(string arg) =>
        string.Equals(arg, "--list-alert-sources", StringComparison.OrdinalIgnoreCase);

    /// <summary>The <c>mcp.dataDetail</c> level of the config at <paramref name="configPath"/>, for the verbs that serve collected text (#6236).
    /// Here, not beside the verb, because the CLI's loads of darling.json live in this file (DarlingOwnedSecretsCensusTests).</summary>
    private static McpDataDetail ReadConfiguredDataDetail(string? configPath)
    {
        McpDataDetailModes.TryParse(DarlingConfig.Load(configPath).Mcp.DataDetail, out var mode);
        return mode;
    }

    /// <summary>The verb <see cref="ExportInvestigationsAsync"/> handles: write the investigation cases that have feedback as JSON lines (#6236).</summary>
    public static bool IsExportInvestigationsVerb(string arg) =>
        string.Equals(arg, "--export-investigations", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="ToggleCollectorAsync"/> handles with <c>enable: true</c> — turn one collector ON in the
    /// store's schedule overrides, fleet-wide or for one server (#3752). Until this verb the only writer of that
    /// flag was the WPF Viewer's Collector Schedules window, which needs an interactive desktop and the
    /// <c>admin</c> role — and the one collector that ships OFF (<c>long_query_completions</c>) cannot run at all
    /// without someone flipping it, so a headless install had no supported way to use it.</summary>
    public static bool IsEnableCollectorVerb(string arg) =>
        string.Equals(arg, "--enable-collector", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="ToggleCollectorAsync"/> handles with <c>enable: false</c> — the twin of
    /// <see cref="IsEnableCollectorVerb"/>: turn one collector OFF in the store's schedule overrides (#3752).</summary>
    public static bool IsDisableCollectorVerb(string arg) =>
        string.Equals(arg, "--disable-collector", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="ResetPasswordKeyAsync"/> handles: mark the service's current password key replaced. Without
    /// <c>passwordKey</c> the next start makes a new key (#5366); with it set, the next start waits for a new key in that
    /// source (#8006). It changes the store only (as the store owner) and never touches a key file.</summary>
    public static bool IsResetPasswordKeyVerb(string arg) =>
        string.Equals(arg, "--reset-password-key", StringComparison.OrdinalIgnoreCase);

    /// <summary>The hidden verb <see cref="DarlingPasswordKeySelfCheck"/> handles: <c>--self-check-password-key &lt;vector-path&gt;</c>
    /// runs the real password key file, file identity and sealed-value code on Linux and exits non-zero on any failure (#5366).
    /// It is not in <see cref="UsageText"/>: the Linux build job runs it, an operator has no use for it.</summary>
    public static bool IsSelfCheckPasswordKeyVerb(string arg) =>
        string.Equals(arg, "--self-check-password-key", StringComparison.OrdinalIgnoreCase);

    /// <summary>The hidden verb <see cref="DarlingLaunchMemorySelfCheck"/> handles: <c>--self-check-launch-memory [&lt;expected-limit-mib&gt;]</c>
    /// samples the Linux launch guard's reader once and fails unless it reads resident memory against the cgroup limit (#6995).
    /// It is not in <see cref="UsageText"/>: the container smoke runs it, an operator has no use for it.</summary>
    public static bool IsSelfCheckLaunchMemoryVerb(string arg) =>
        string.Equals(arg, "--self-check-launch-memory", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Which account <c>--validate-config</c> judges a <c>file:</c> <c>passwordKey</c> as, on Windows: the account the service is
    /// registered under, the one that reads the key at start, and only when the service is not registered the account running this
    /// process (a console run, or a check before install). The owner and folder checks trust that account along with SYSTEM and
    /// Administrators, so judging as the caller let an administrator's own folder pass a check the service then refused. Reuses the
    /// process-wide setting <c>--harden-files</c> uses (#2371), set only when the service is registered; the verb is a one-shot process.
    /// Returns the line that names the account, or null when no <c>file:</c> key is configured.
    /// </summary>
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

    /// <summary>The verb <see cref="NewPasswordKey"/> handles: <c>--new-password-key &lt;path&gt;</c> writes a new password key
    /// to a path for a <c>passwordKey</c> secret and prints only its fingerprint (#8006).</summary>
    public static bool IsNewPasswordKeyVerb(string arg) =>
        string.Equals(arg, "--new-password-key", StringComparison.OrdinalIgnoreCase);

    private const string NewPasswordKeyUsage = "Usage: --new-password-key <path>";

    /// <summary>
    /// <c>--new-password-key &lt;path&gt;</c> (#8006): generates a password key and writes it to <paramref name="rest"/>'s one
    /// path as one line of base64 PKCS#8, the form <c>passwordKey</c> reads, then prints the path and the key's fingerprint,
    /// never the key. It reads no configuration and opens no store. It never writes over anything: a path that holds
    /// anything at all is refused, and the file is created with create-new semantics, so one that appears in between makes
    /// the write fail. On Windows the file is created with the hardened ACL already applied; elsewhere it is mode 0600.
    /// Returns 0 when written; 1 for a usage error, a path that holds something, or a write that failed.
    /// </summary>
    public static int NewPasswordKey(string[] rest, TextWriter output, TextWriter error)
    {
        ArgumentNullException.ThrowIfNull(rest);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);

        if (rest.Length != 1 || string.IsNullOrWhiteSpace(rest[0]) || rest[0].StartsWith('-'))
        {
            error.WriteLine(NewPasswordKeyUsage);
            return 1;
        }

        return WriteNewPasswordKey(rest[0], pathForKeyId: null, output, error).ExitCode;
    }

    /// <summary>What <see cref="WriteNewPasswordKey"/> did: <see cref="ExitCode"/> 0 when written, and then the file's
    /// <see cref="Path"/> and the key's display <see cref="Fingerprint"/> (never the key).</summary>
    internal readonly record struct NewPasswordKeyWrite(int ExitCode, string? Path, string? Fingerprint);

    /// <summary>
    /// The write behind <c>--new-password-key</c> and the MCP <c>new_password_key</c> tool (#9644). With
    /// <paramref name="fixedPath"/> the file goes there. With <paramref name="pathForKeyId"/> the path is made from the new
    /// key's fingerprint, after the key exists (the pending folder's generated name). Never writes over anything.
    /// </summary>
    internal static NewPasswordKeyWrite WriteNewPasswordKey(
        string? fixedPath, Func<string, string>? pathForKeyId, TextWriter output, TextWriter error)
    {
        var path = fixedPath;
        if (path is not null)
        {
            try
            {
                if (DarlingServiceKeyFile.AnythingAt(path))
                {
                    error.WriteLine($"Something is already at {path}. --new-password-key never writes over anything: give it a path that does not exist.");
                    return new NewPasswordKeyWrite(1, null, null);
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
            {
                error.WriteLine($"Could not check {path}: {ex.Message}");
                return new NewPasswordKeyWrite(1, null, null);
            }
        }

        string keyId;
        byte[]? pkcs8 = null;
        char[]? chars = null;
        byte[]? bytes = null;
        var created = false;
        try
        {
            using (var key = PasswordPrivateKey.Generate())
            {
                keyId = key.PublicKey.KeyId;
                pkcs8 = key.ExportPkcs8();
            }

            if (path is null)
            {
                path = pathForKeyId!(keyId);
                if (DarlingServiceKeyFile.AnythingAt(path))
                {
                    error.WriteLine($"Something is already at {path}. A new password key is never written over anything.");
                    return new NewPasswordKeyWrite(1, null, null);
                }
            }

            /* No immutable string of the key ever exists: base64 goes into a char array and then ASCII bytes, all zeroed below. */
            chars = new char[((pkcs8.Length + 2) / 3) * 4];
            if (!Convert.TryToBase64Chars(pkcs8, chars, out var charCount))
            {
                throw new InvalidOperationException("The key could not be encoded as base64.");
            }

            bytes = new byte[charCount + 1];
            for (var i = 0; i < charCount; i++)
            {
                bytes[i] = (byte)chars[i];
            }

            bytes[charCount] = (byte)'\n';

            using (var stream = CreateNewKeyFile(path))
            {
                created = true;

                /* Straight to the handle: a write through the stream would copy the key into its internal buffer, which
                   nothing zeroes. */
                RandomAccess.Write(stream.SafeFileHandle, bytes, fileOffset: 0);
                stream.Flush(flushToDisk: true);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException
            or InvalidOperationException or CryptographicException)
        {
            /* A file this call created and could not finish is removed, so no partial key is left behind; one it never
               created (another process got there first) is not this call's to touch. */
            var leftover = "";
            if (created && path is not null)
            {
                try
                {
                    File.Delete(path);
                }
                catch (Exception deleteEx) when (deleteEx is IOException or UnauthorizedAccessException)
                {
                    leftover = $" The partly written file could not be removed ({deleteEx.Message}); delete it.";
                }
            }

            error.WriteLine($"Could not write a new password key to {path ?? "the pending folder"}: {ex.Message}{leftover}");
            return new NewPasswordKeyWrite(1, null, null);
        }
        finally
        {
            if (pkcs8 is not null)
            {
                CryptographicOperations.ZeroMemory(pkcs8);
            }

            if (chars is not null)
            {
                Array.Clear(chars);
            }

            if (bytes is not null)
            {
                CryptographicOperations.ZeroMemory(bytes);
            }
        }

        var fingerprint = PasswordSeal.DisplayKeyId(keyId);
        output.WriteLine(
            $"Wrote a new password key to {path} (fingerprint {fingerprint}). Put it in your secret store, point {DarlingPasswordKeySource.SettingName} at it, then delete this file.");
        return new NewPasswordKeyWrite(0, path, fingerprint);
    }

    /// <summary>Creates the key file, failing if anything is at the path: with the hardened ACL applied at creation on
    /// Windows (only SYSTEM, Administrators and the account running the verb), and readable and writable by its owner only
    /// elsewhere.</summary>
    private static FileStream CreateNewKeyFile(string path)
    {
        if (OperatingSystem.IsWindows())
        {
            return DarlingFileSecurity.CreateHardenedFile(path, allowInteractiveRead: false);
        }

        return new FileStream(path, new FileStreamOptions
        {
            Mode = FileMode.CreateNew,
            Access = FileAccess.Write,
            Share = FileShare.None,
            UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite,
        });
    }

    /// <summary>The text <c>--reset-password-key</c> prints when the key was marked replaced. <paramref name="sealedPasswords"/>
    /// is how many saved passwords are sealed to the old key and must be entered again. With <paramref name="fromSetting"/>
    /// (darling.json sets <c>passwordKey</c>, #8006) the service never makes a key, so the sentence says to put a new one in
    /// that source instead.</summary>
    public static string ResetPasswordKeyRestartSentence(int sealedPasswords, bool fromSetting = false)
    {
        var count = sealedPasswords.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (fromSetting)
        {
            return "Put a new password key in the passwordKey source (make one with --new-password-key), then restart the service. "
                + (sealedPasswords == 1
                    ? "This 1 saved password must be entered again."
                    : $"These {count} saved passwords must be entered again.");
        }

        return sealedPasswords == 1
            ? "Restart the service. It will make a new password key, and this 1 saved password must be entered again."
            : $"Restart the service. It will make a new password key, and these {count} saved passwords must be entered again.";
    }

    /// <summary>
    /// <c>--reset-password-key [--config &lt;path&gt;]</c>: on the owner connection, in one transaction, counts the saved
    /// passwords sealed to the current key and marks that key <c>replaced</c> with the reason <c>reset</c>. Without
    /// <c>passwordKey</c>, the next service start retires the key file and makes a new key; with it, the start reports
    /// <c>reset_pending</c> until a new key is put in that source (#8006). Key files are never touched here.
    /// </summary>
    public static async Task<int> ResetPasswordKeyAsync(
        string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        const string Verb = "--reset-password-key";
        string? configPath = null;
        for (var i = 0; i < rest.Length; i++)
        {
            if (string.Equals(rest[i], "--config", StringComparison.OrdinalIgnoreCase) && i + 1 < rest.Length && !rest[i + 1].StartsWith('-'))
            {
                configPath = rest[++i];
                continue;
            }

            error.WriteLine($"Unknown or incomplete option for {Verb}: {rest[i]}");
            output.WriteLine($"Usage: {Verb} [--config <path to darling.json>]");
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(Verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* #8006: with passwordKey set the service never makes a key, so the closing sentence says where the new one goes. */
        bool fromSetting;
        try
        {
            fromSetting = !string.IsNullOrWhiteSpace(DarlingConfig.Load(configPath).PasswordKey);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The data source above already loaded this config; a second load that fails only costs the setting-aware wording. */
            fromSetting = false;
        }

        await using var dataSource = created;
        try
        {
            var outcome = await ResetPasswordKeyInStoreAsync(dataSource, fromSetting, cancellationToken);
            output.WriteLine();
            output.WriteLine(outcome.Text);
            output.WriteLine();
            return CollectorToggleExitCode.Success;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not reset the password key in the store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }
    }

    /// <summary>What <see cref="ResetPasswordKeyInStoreAsync"/> did: <see cref="Replaced"/> is false when the store published no
    /// current key (or the call was refused by <see cref="FingerprintMismatch"/>), <see cref="SealedPasswords"/> is how many saved
    /// passwords were sealed to it, and <see cref="Text"/> is the sentence the CLI prints and the MCP <c>reset_password_key</c> tool
    /// returns. <see cref="FingerprintMismatch"/> is true when an expected fingerprint was given and the current key was another one:
    /// nothing was changed.</summary>
    internal sealed record PasswordKeyResetOutcome(bool Replaced, int SealedPasswords, string Text, bool FingerprintMismatch = false);

    /// <summary>What <see cref="PreviewPasswordKeyResetAsync"/> found: the current key's display fingerprint (null when the
    /// store publishes none) and how many saved passwords are sealed.</summary>
    internal sealed record PasswordKeyResetPreview(string? Fingerprint, int SealedPasswords);

    /// <summary>The words of a reset with no current key to replace.</summary>
    internal const string NothingToResetText = "The store publishes no password key, so there is nothing to reset.";

    /// <summary>Reads, and changes nothing: the fingerprint of the key a reset would replace and the count of saved passwords it
    /// would leave to be entered again (#9644).</summary>
    internal static async Task<PasswordKeyResetPreview> PreviewPasswordKeyResetAsync(NpgsqlDataSource dataSource, CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        var current = await DarlingPasswordKeyStore.ReadCurrentAsync(connection, ServiceCommandDeadlines.BootstrapSeconds, cancellationToken);
        var sealedPasswords = await DarlingPasswordKeyStore.CountSealedPasswordsAsync(connection, cancellationToken);
        return new PasswordKeyResetPreview(current is null ? null : PasswordSeal.DisplayKeyId(current.KeyId), sealedPasswords);
    }

    /// <summary>Whether two key fingerprints are the same key, however each is spelled (case, and the dashes of the display form).</summary>
    internal static bool SameFingerprint(string a, string b) =>
        string.Equals(a.Replace("-", "", StringComparison.Ordinal).Trim(), b.Replace("-", "", StringComparison.Ordinal).Trim(), StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The one place a password key reset is made (#9644): on a connection with the store owner's rights, in one transaction,
    /// marks the current key <c>replaced</c> with the reason <c>reset</c>, which takes that row's lock, and only then counts the saved
    /// passwords sealed to it, so a password saved before the lock is counted. <c>--reset-password-key</c> and the MCP
    /// <c>reset_password_key</c> tool both call it, so the count, the mark and the words are the same. With
    /// <paramref name="expectedFingerprint"/> the key marked must be that one, or the transaction is rolled back and nothing is
    /// changed. Once the mark is made the commit does not take <paramref name="cancellationToken"/>: a caller that goes away then
    /// must not leave the work half done. Key files are never touched. Throws what the store throws.
    /// </summary>
    internal static async Task<PasswordKeyResetOutcome> ResetPasswordKeyInStoreAsync(
        NpgsqlDataSource dataSource, bool fromSetting, CancellationToken cancellationToken, string? expectedFingerprint = null)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var replaced = await DarlingPasswordKeyStore.MarkCurrentResetAsync(connection, cancellationToken);
        if (replaced is not null && expectedFingerprint is not null
            && !SameFingerprint(expectedFingerprint, PasswordSeal.DisplayKeyId(replaced)))
        {
            await transaction.RollbackAsync(CancellationToken.None);
            return new PasswordKeyResetOutcome(
                Replaced: false, SealedPasswords: 0,
                "The fingerprint is not the current password key's. Nothing was changed.", FingerprintMismatch: true);
        }

        var sealedPasswords = await DarlingPasswordKeyStore.CountSealedPasswordsAsync(connection, CancellationToken.None);
        await transaction.CommitAsync(CancellationToken.None);
        return new PasswordKeyResetOutcome(
            replaced is not null,
            sealedPasswords,
            replaced is null
                ? NothingToResetText
                : ResetPasswordKeyRestartSentence(sealedPasswords, fromSetting));
    }

    /// <summary>The verb <see cref="SetCollectorRunAtAsync"/> handles: set, stop or clear the time of day a collector that runs once
    /// a day starts, fleet-wide or for one server (#4938). A heavy daily collector otherwise runs whenever the service happened to
    /// start, which is often a busy hour; this names a quiet one, on the monitored server's own clock.</summary>
    public static bool IsSetCollectorRunAtVerb(string arg) =>
        string.Equals(arg, "--set-collector-run-at", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="SetCollectorColumnAsync"/> handles for the frequency (#6227): set or clear how often one collector
    /// runs, in minutes, fleet-wide or for one server.</summary>
    public static bool IsSetCollectorFrequencyVerb(string arg) =>
        string.Equals(arg, "--set-collector-frequency", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="SetCollectorColumnAsync"/> handles for the retention (#6227): set or clear how many days one
    /// collector's data is kept, fleet-wide or for one server.</summary>
    public static bool IsSetCollectorRetentionVerb(string arg) =>
        string.Equals(arg, "--set-collector-retention", StringComparison.OrdinalIgnoreCase);

    /// <summary>The verb <see cref="DropXeSessionsAsync(string[], TextWriter, TextWriter, CancellationToken)"/> handles — drop the
    /// Extended Events sessions Darling created on a server this service still monitors (run it just before the server is
    /// removed), or with <c>--print-sql</c> print the guarded DROP statements for a server that is no longer configured (#4732).
    /// The service never drops them when a server is removed: the names are shared with Lite and any other Darling service, and
    /// an unreachable server cannot be cleaned.</summary>
    public static bool IsDropXeSessionsVerb(string arg) =>
        string.Equals(arg, "--drop-xe-sessions", StringComparison.OrdinalIgnoreCase);

    /// <summary><c>--version</c>/<c>-v</c> — print the product version and exit.</summary>
    public static bool IsVersionVerb(string arg) =>
        string.Equals(arg, "--version", StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "-v", StringComparison.OrdinalIgnoreCase);

    /// <summary><c>--help</c>/<c>-h</c>/<c>-?</c>/<c>/?</c> — print usage and exit.</summary>
    public static bool IsHelpVerb(string arg) =>
        string.Equals(arg, "--help", StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "-h", StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "-?", StringComparison.Ordinal)
        || string.Equals(arg, "/?", StringComparison.Ordinal);

    /// <summary>
    /// Every one-shot CLI verb the exe recognizes as its FIRST argument — the allow-list
    /// <see cref="ClassifyStartupArgs"/> uses and the single source of truth Program's dispatch mirrors, so the
    /// two can never drift. Excludes <c>--version</c>/<c>--help</c> (those are their own classifications).
    /// </summary>
    public static bool IsKnownVerb(string arg) =>
        IsEncryptPasswordVerb(arg)
        || IsValidateConfigVerb(arg)
        || IsCheckSettingsVerb(arg)
        || IsDiagnosticsBundleVerb(arg)
        || IsPrintViewerConnectionVerb(arg)
        || IsPrintMcpTokenVerb(arg)
        || IsPrintWebTokenVerb(arg)
        || IsExportViewerConfigVerb(arg)
        || IsConfigureNetworkVerb(arg)
        || IsConfigureFirewallVerb(arg)
        || IsHardenFilesVerb(arg)
        || IsGrantCertKeyAccessVerb(arg)
        || IsEnableMcpVerb(arg)
        || IsDisableMcpVerb(arg)
        || IsEnableWebVerb(arg)
        || IsDisableWebVerb(arg)
        || IsBackfillRollupsVerb(arg)
        || IsCollapseLegacySlicesVerb(arg)
        || IsRecompressPlanDimVerb(arg)
        || IsAddServerVerb(arg)
        || IsEditServerVerb(arg)
        || IsAllowSecretRefVerb(arg)
        || IsAddAlertSourceVerb(arg)
        || IsRotateAlertSourceVerb(arg)
        || IsRemoveAlertSourceVerb(arg)
        || IsListAlertSourcesVerb(arg)
        || IsExportInvestigationsVerb(arg)
        || IsObjectUsageCompareVerb(arg)
        || IsEnableCollectorVerb(arg)
        || IsDisableCollectorVerb(arg)
        || IsSetCollectorRunAtVerb(arg)
        || IsSetCollectorFrequencyVerb(arg)
        || IsSetCollectorRetentionVerb(arg)
        || IsDropXeSessionsVerb(arg)
        || IsGrantScriptVerb(arg)
        || IsPrepareProvisionRolesVerb(arg)
        || IsResetPasswordKeyVerb(arg)
        || IsSetLoginPasswordVerb(arg)
        || IsNewPasswordKeyVerb(arg)
        || IsSelfCheckPasswordKeyVerb(arg)
        || IsSelfCheckLaunchMemoryVerb(arg);

    /// <summary>
    /// Classifies the exe's command line from its FIRST argument (#1581): no args → run the host; a recognized
    /// verb → dispatch it; <c>--version</c>/<c>--help</c> → print + exit; ANYTHING else → an unknown option that
    /// must NOT start the host (the incident: <c>Service.exe --version</c> used to fall through into a real
    /// startup and spawn a second instance). Pure so it pins directly.
    /// </summary>
    public static StartupAction ClassifyStartupArgs(string[]? args)
    {
        if (args is null || args.Length == 0)
        {
            return StartupAction.StartHost;
        }

        var first = args[0];
        if (IsVersionVerb(first))
        {
            return StartupAction.PrintVersion;
        }

        if (IsHelpVerb(first))
        {
            return StartupAction.PrintHelp;
        }

        if (IsKnownVerb(first))
        {
            return StartupAction.RunKnownVerb;
        }

        return StartupAction.UnknownOption;
    }

    /// <summary>
    /// The product version string for <c>--version</c> — the assembly's informational version (the csproj
    /// <c>&lt;Version&gt;</c>), with any SemVer <c>+build</c> metadata suffix stripped, falling back to the
    /// assembly version. Pure (reads this assembly's own attributes), so it pins directly.
    /// </summary>
    public static string ProductVersion()
    {
        var assembly = typeof(DarlingCliCommands).Assembly;
        var informational = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        if (!string.IsNullOrWhiteSpace(informational))
        {
            var plus = informational.IndexOf('+', StringComparison.Ordinal);
            return plus >= 0 ? informational[..plus] : informational;
        }

        return assembly.GetName().Version?.ToString() ?? "unknown";
    }

    /// <summary>#9203: the line that names this build ("Version 3.13.0 (commit 0993a1441)"), the same words the Viewer's About shows for the
    /// same build. The web dashboard's footer shows it, and the front door shows each store's next to the store's name.</summary>
    public static string BuildText() => ProductBuildText.ForAssembly(typeof(DarlingCliCommands).Assembly);

    /// <summary>#9431, #9591: the commit this build was made from, in full: the build's <c>SourceCommit</c> assembly metadata, else its informational version's <c>+commit</c> suffix. Null for a build made with no source revision, such as one outside a git checkout.</summary>
    public static string? CommitText() => ProductBuildText.CommitForAssembly(typeof(DarlingCliCommands).Assembly);

    /// <summary>The usage text for <c>--help</c> and the unknown-option error. Pure ASCII, one verb per line.</summary>
    public static string UsageText() => UsageText(OperatorVerbForm.EntryPointHere());

    /// <summary>#9851: what starts the service on the host the help is printed for, named in the first usage line. The Windows form is the one
    /// whose entry point is <see cref="OperatorVerbForm.WindowsEntryPoint"/> (<see cref="OperatorVerbForm.EntryPoint"/> returns it for every
    /// Windows folder), so the Service Control Manager is named only there. Every other form is the <c>dotnet</c> one, which the systemd unit
    /// of the Linux tarball starts on a host and the image's entry point starts in a container, so both are named.</summary>
    private static string ServiceStarterText(string entryPoint) =>
        string.Equals(entryPoint, OperatorVerbForm.WindowsEntryPoint, StringComparison.Ordinal)
            ? "the Windows Service Control Manager"
            : "the darling.service systemd unit or the container's entry point";

    /// <summary>The same text for an entry point given by the caller, so a test can ask for the Windows and the Linux form without changing the platform (#9751). Every usage line starts with <paramref name="entryPoint"/>, and the descriptions keep their relative spacing because every line shares that prefix.</summary>
    public static string UsageText(string entryPoint) =>
        "PerformanceMonitor Darling service." + Environment.NewLine +
        Environment.NewLine +
        "Usage:" + Environment.NewLine +
        "  " + entryPoint + "                     Run the service (also how " + ServiceStarterText(entryPoint) + " starts it)." + Environment.NewLine +
        "  " + entryPoint + " --version, -v       Print the product version and exit." + Environment.NewLine +
        "  " + entryPoint + " --help, -h          Print this help and exit." + Environment.NewLine +
        "  " + entryPoint + " --test-connection   Validate darling.json and probe every configured server (the store's registry when it is reachable, otherwise the file's list). A Windows-authentication server is tested by the running service, as its own account; if the service is not running the test runs as you and says so." + Environment.NewLine +
        "  " + entryPoint + " --check-settings [--json]   Print the store host profile and a verdict per sizing-relevant setting; exits non-zero if any is stale-after-hardware-change." + Environment.NewLine +
        "  " + entryPoint + " --diagnostics-bundle <path> [--hours N] [--server <name>] [--log-dir <dir>] [--config <path>] [--alias-map <path>] [--include-log-text] [--force]   Write one aliased diagnostics file to attach to a bug report (run elevated on the store host; --diag-bundle is the short form)." + Environment.NewLine +
        "  " + entryPoint + " --encrypt-password  Encrypt a SQL-auth password for darling.json (reads stdin)." + Environment.NewLine +
        "  " + entryPoint + " --new-password-key <path>   Write a new password key to <path> for a passwordKey secret; prints its fingerprint, never the key." + Environment.NewLine +
        "  " + entryPoint + " --print-viewer-connection   Print a remote-viewer connection string (managed store)." + Environment.NewLine +
        "  " + entryPoint + " --print-mcp-token   Reprint the MCP bearer token from darling.json (run elevated; writes a LIVE token to stdout)." + Environment.NewLine +
        "  " + entryPoint + " --print-web-token   Reprint the web dashboard access token from darling.json (run elevated; writes a LIVE token to stdout)." + Environment.NewLine +
        "  " + entryPoint + " --export-viewer-config [dir] [--config <path>]  Write a ready-to-copy viewer folder (darling.json + server.crt + README.txt)." + Environment.NewLine +
        "  " + entryPoint + " --configure-network Interactive LAN-exposure wizard." + Environment.NewLine +
        "  " + entryPoint + " --configure-firewall  Create/remove the scoped firewall rules to match darling.json (run elevated)." + Environment.NewLine +
        "  " + entryPoint + " --harden-files      Re-apply the ACLs on darling.json, the store credentials, the log-hash key and the TLS key files darling.json names (run elevated)." + Environment.NewLine +
        "  " + entryPoint + " --grant-cert-key-access <thumbprint> [--account <name>] [--store-location LocalMachine|CurrentUser] [--store-name <name>]   Give the service account (or --account) Read on the private key of a certificate in a Windows certificate store, for web.network.tls.store and mcp.network.tls.store. Adds one Read entry and keeps the rest (run elevated for LocalMachine; restart the service after). CurrentUser grants on the key in the store of the account running this command, so it helps only when the service runs as that same account; a service under its own account never reads it, so leave the default LocalMachine." + Environment.NewLine +
        "  " + entryPoint + " --enable-mcp        Enable the MCP endpoint in the store and open its firewall (run elevated)." + Environment.NewLine +
        "  " + entryPoint + " --disable-mcp       Disable the MCP endpoint in the store and remove its firewall rule (run elevated)." + Environment.NewLine +
        "  " + entryPoint + " --enable-web        Enable the web dashboard in the store and open its firewall (run elevated)." + Environment.NewLine +
        "  " + entryPoint + " --disable-web       Disable the web dashboard in the store and remove its firewall rule (run elevated)." + Environment.NewLine +
        "  " + entryPoint + " --backfill-rollups [--free-space <size>]  Materialize the retention rollups back over existing history, after a disk preflight. Runs on Linux against a bring-your-own store; only a managed store needs Windows. When the store is on another host, check the free space of its data volume there and pass it as --free-space, for example 41G." + Environment.NewLine +
        "  " + entryPoint + " --collapse-legacy-slices  Repair Query Store rows collected before the split-slice fix, then re-materialize the rollups they fed. Same platform rule as --backfill-rollups." + Environment.NewLine +
        "  " + entryPoint + " --recompress-plan-dim [--free-space <size>]  Convert the plan dimension's pre-V54 text rows to gzip in batches while the service runs, then VACUUM FULL to return the space to the volume (--no-vacuum-full to skip; --vacuum-full to compact an already-converted store; --free-space gives the free space you checked on the store host when the store is on another host)." + Environment.NewLine +
        "  " + entryPoint + " --allow-secret-ref <reference> --server <name or id:<id>> [--config <path>]   Approve an env:/file: reference a stored server row holds, for that row and the host and port it names, so the service may resolve it (--add-server approves its own)" + Environment.NewLine +
        "  " + entryPoint + " --edit-server <server name> --set <field>=<value> [--set ...] [--config <path>]   Change a registered server's settings in the store (connection, TLS, authentication, name, cost, enabled). A password is never an argument: the verb asks for it when the change needs it. Run it with no arguments for the fields." + Environment.NewLine +
        "  " + entryPoint + " --add-server, --add-servers   Register monitored server(s) from a JSON array on stdin (the add_servers shape) or one server from flags (--host, --name, --auth, --username, --engine, --database; a SQL login is asked for its password, hidden); the running service picks them up without a restart." + Environment.NewLine +
        "  " + entryPoint + " --set-login-password --username <login> [--dry-run] [--config <path>]   Save one password, read from stdin, for every server that uses the login, disabled servers included (after a store move or a password key reset). --dry-run lists what would change." + Environment.NewLine +
        "  " + entryPoint + " --reset-password-key [--config <path>]   Mark the current password key replaced, so the next service start makes a new one (with a passwordKey setting, put the new key in its source instead). Saved passwords sealed to the old key must then be entered again. Key files are never touched here." + Environment.NewLine +
        "  " + entryPoint + " --add-alert-source <name> [--config <path>]      Make a source for external alerts: a login that can send alerts and do nothing else. Prints its connection string ONCE; Darling keeps no copy. <name> is 2-31 characters: a letter, then lower-case letters, digits or underscores." + Environment.NewLine +
        "  " + entryPoint + " --rotate-alert-source <name> [--config <path>]   Give a source a new password and print its connection string once. The old password stops working." + Environment.NewLine +
        "  " + entryPoint + " --remove-alert-source <name> [--config <path>]   Drop a source's login and remove it, along with any alerts of its that are still queued. Alerts it already sent stay in the history." + Environment.NewLine +
        "  " + entryPoint + " --list-alert-sources [--config <path>]           List the sources: name, created, last alert sent and alerts not yet delivered. Never shows a password." + Environment.NewLine +
        "  " + entryPoint + " --export-investigations <file> [--since <date>] [--until <date>] [--server <name>] [--verdict right|partly|wrong] [--force] [--config <path>]   Write the investigation cases that have feedback, one JSON object per line: the alert, the brief and evidence the agent was given, its report and the recorded verdict and note. Collected text is masked at mcp.dataDetail, as get_investigation_reports masks it. Test your own agent on them." + Environment.NewLine +
        "  " + entryPoint + " --object-usage-compare <server> <database> [days] [--config <path>]   Read one database's object usage both ways, from the stored chain and from every snapshot, and print 'identical' with both timings or each difference. Reads only; exits 3 when the answers differ and 4 when the chain cannot answer the window." + Environment.NewLine +
        "  " + entryPoint + " --enable-collector <name> [--server <server>] [--config <path>]   Turn a collector ON in the store's schedule overrides (fleet-wide by default; --server scopes it to one server) and print the resulting schedule rows. The running service applies it within one sweep." + Environment.NewLine +
        "  " + entryPoint + " --disable-collector <name> [--server <server>] [--config <path>]  Turn a collector OFF the same way. Frequency/retention overrides on the row are kept; only enabled changes." + Environment.NewLine +
        "  " + entryPoint + " --set-collector-run-at <collector> <HH:MM|none|default> [--server <server>] [--config <path>]   Set the time of day (the monitored server's own clock) a collector that runs once a day or less often starts; none stops a fixed time, default clears the row's time so the next level applies. Fleet-wide by default; --server scopes it to one server. Only the run time changes. The running service applies it within one sweep." + Environment.NewLine +
        "  " + entryPoint + " --set-collector-frequency <collector> <minutes|default> [--server <server>] [--config <path>]   Set how often a collector runs, in minutes (0 = once when the server loads, at most " + CollectorScheduleDefaults.MaxFrequencyMinutes + "); default clears the row's value so the next level applies. Fleet-wide by default; --server scopes it to one server. Only the frequency is written: the enabled flag, retention and database scope on the row are kept, and a new row stores no enabled flag of its own." + Environment.NewLine +
        "  " + entryPoint + " --set-collector-retention <collector> <days|default> [--server <server>] [--config <path>]   Set how many days a collector's data is kept (1 to " + CollectorScheduleDefaults.MaxRetentionDays + "); default clears the row's value so the next level applies. Retention is fleet-wide: --server is accepted only with default, to remove a value an older build stored. Only the retention is written." + Environment.NewLine +
        "  " + entryPoint + " --drop-xe-sessions <server-name> [--dry-run] [--config <path>]   Drop the Extended Events sessions Darling created on a server this service still monitors (" + DarlingXeSessionCleanup.SessionNamesPhrase() + ", and this install's own, the schema-changes session included, whichever exist). Removing a server drops only this install's own sessions, so run this just before you remove the server to drop the shared ones too. It also lists the sessions of other installs and never drops them. --dry-run lists them and drops nothing." + Environment.NewLine +
        "  " + entryPoint + " --drop-xe-sessions --print-sql   Print guarded DROP statements for the shared sessions, and a query that lists every install's sessions with their DROP statements, in both scopes. It connects to nothing, so use it for a server that is no longer configured or that a removal could not reach." + Environment.NewLine +
        "  " + entryPoint + " --grant-script <server-name> [--finops] [--azure] [--config <path>]   Print the T-SQL that creates the monitoring login and grants what Darling needs on a monitored server (the SQL login the entry uses, or the service account for Windows authentication). Safe to run twice. Connects to no monitored server." + Environment.NewLine +
        "  " + entryPoint + " --grant-script --host <host> [--auth sql|integrated|windows|serviceprincipal|managedidentity] [--username <login>] [--finops] [--azure]   The same for a host not yet added. Without --auth it is integrated on Windows or with --service-account, and sql otherwise on Linux and in a container." + Environment.NewLine +
        "  " + entryPoint + " --prepare-provision-roles --login <file> --login-kind password|connection-string --passwords <dir> --out <dir> --wait-seconds <n> [--host <h> --port <p> --database <d> --username <u> --ssl-mode <mode> [--root-certificate <path>]]   Used by the chart's store-roles Job: wait for the store schema, check ownership and write the rendered provision-roles.sql, a pgpass and a libpq env file into --out. Prints no password." + Environment.NewLine +
        "  " + entryPoint + " --backfill-rollups --dry-run   Show the plan, the disk estimate and the time budget, and change nothing.";

    /// <summary>
    /// Loads + validates darling.json, then probes servers. Prints one PASS/FAIL line per server and a
    /// summary. Returns 0 only when the config is valid AND every probed server is reachable; 1 otherwise (so
    /// it is usable as a deployment gate). Store data/collection are never touched — this is a pre-flight.
    ///
    /// <para><b>#4214's fix: probes the STORE'S REGISTRY when the store can be reached, not the file's seed
    /// list.</b> Before this it always probed <c>config.Servers</c> (darling.json), which is authoritative
    /// only once, at first bootstrap (<see cref="StoreConfigProvider.SeedIfEmptyAsync"/>) — every start after
    /// that, the store governs, and a field store still carrying two long-removed servers in the file made
    /// this verb exit 1 forever, on a store monitoring 42 healthy servers with a config that parses cleanly.
    /// A file-only server (never reached the registry, or removed from it since) is now a WARNING on stdout,
    /// not a probe failure — it cannot be reached because nothing runs it, which is not what this verb tests.
    /// When the store itself cannot be reached, this falls back to the file's list and says so plainly, which
    /// is the one case where the file genuinely is the best available answer.</para>
    /// </summary>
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

    /// <summary>
    /// The <c>web.network.oidc.tokenSignIn</c> lines <c>--validate-config</c> prints (#8735), each starting <c>ERROR:</c>, <c>NOTE:</c>
    /// or <c>INFO:</c>. An <c>ERROR:</c> is a configuration the service refuses to start: an unknown value, or <c>off</c> with no
    /// OIDC or no exposed dashboard, worded by the start's own <see cref="DarlingWebHostService.TokenSignInStartProblem"/> so the two
    /// say the same thing. "Exposed" is the service's own verdict, <see cref="DarlingWebHostService.ResolveWebBind"/> (listen, allowFrom, a
    /// token or the <c>off</c> + OIDC widening, and a managed store or a container), so a configuration the start would degrade to
    /// loopback-only is not called exposed here. <paramref name="inContainer"/> is the ambient container marker unless a test passes it. The OIDC client the start refuses (a bad authority, say) needs a live start, so it is not judged here. Empty under <c>on</c> or with no
    /// <c>web.network.oidc</c> block. With <c>web.enabled</c> false it is one <c>INFO:</c> line and nothing else, because the service never
    /// evaluates the setting for a dashboard that is not started. Never holds a token.
    /// </summary>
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

    /// <summary>
    /// Probes each target and prints its PASS/FAIL line; true only when every one is reachable. A Windows-authentication target goes through
    /// <see cref="DarlingServiceConnectionTest.TestAsync"/>, so the line says whose identity was tested (#6476). The seams are the service
    /// tester and the in-process probe, so the loop runs under test without a SQL Server or a store.
    /// </summary>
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

    /// <summary>
    /// The agent dispatch checks for <c>--validate-config</c> (#6263): investigations on with MCP off, with no usable token,
    /// with writes also on, or with no agent route. Nothing is read or printed when <c>mcp.allowInvestigations</c> is off and
    /// <c>mcp.tokens</c> is not set. With <c>mcp.tokens</c> set, its own findings print too (#6542).
    /// Each finding is a <c>WARNING:</c> or a <c>NOTE:</c> line on <paramref name="output"/>, the same shape as the other
    /// warnings in this verb. None of them changes the exit code: those configs ran before, so an upgrade must not start
    /// failing a validation. The MCP switch and the route count come from the store when it answers, else from the file.
    /// </summary>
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

    /// <summary>
    /// The probe target list for <see cref="ValidateConfigAsync"/> (#4214): the store's registry
    /// (<c>config_monitored_servers</c>) when the store can be reached, with a warning per file-only server;
    /// darling.json's own list, with a stated reason, when it cannot. Never throws — a store connection
    /// failure here is the "store unreachable" case, not a fatal error for this verb. The one thing that is not
    /// that case is a store SETTING that cannot be used at all (#4744): that is printed on <paramref name="error"/>
    /// and comes back as null, and the verb exits 1 on it like any other invalid configuration. The notes name what the
    /// calling verb does with the list, so <paramref name="wording"/> defaults to <c>--validate-config</c>'s, whose text
    /// tests pin.
    /// </summary>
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

    /// <summary>
    /// #9695: the note printed when the store's registry cannot be read. A store that has never been started has no registry
    /// table yet (42P01), which is a state and not a failure, so it gets one plain sentence. Any other fault keeps its
    /// own text.
    /// </summary>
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

    /// <summary>
    /// The ONE place a CLI verb turns darling.json's <c>postgres</c> section into the string it opens the store with
    /// (#4744). Building it can throw in two ways, and a verb that let either escape ended in an unhandled exception
    /// instead of an exit code: a managed store's credential file that cannot be read or unprotected, and a
    /// bring-your-own <c>postgres.connectionString</c> that Npgsql cannot parse (<c>sslmode=NotARealSslMode</c>, say).
    /// Both are caught HERE, and the message that says so is written HERE; a verb prints <paramref name="unusable"/>
    /// and exits with its own configuration code, so no verb keeps a copy of the catch.
    ///
    /// <para><b>What a <c>true</c> return means.</b> Nothing threw. The string may still be null or blank — a
    /// bring-your-own string that is not set, or a managed credential the service has not written yet — and every
    /// verb words that its own way (<c>--check-settings</c> and <c>--validate-config</c> give it their own exit, or
    /// none), so it is not judged here. A non-blank string is proved by building it the way the verb is about to: with
    /// the session time zone pinned and the application name set, Npgsql parses it, and the verb's own build a few
    /// lines later cannot throw on it. The build is repeated here rather than handed back because the connection
    /// census tests want the pin and the name on the very call that constructs each verb's connection.</para>
    ///
    /// <para><paramref name="ensureStoreSearchPath"/> (on by default since #6630, because most verbs name store tables bare)
    /// gives a bring-your-own string the worker's collect/config search path (a managed string already carries it) BEFORE the
    /// proof, so the string that is proved is the string that is used.</para>
    /// </summary>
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

    /// <summary>
    /// The platform decision for the store verbs that open the store with the owner credential
    /// (<c>--backfill-rollups</c>, <c>--collapse-legacy-slices</c>, <c>--recompress-plan-dim</c>, #6071). Windows is
    /// needed only for a MANAGED store, whose credential is DPAPI-protected and only Windows can read. A
    /// bring-your-own store connects with <c>postgres.connectionString</c> on any platform. Returns null when the verb
    /// may run, else the refusal text, which says why and what to do. Pure, because
    /// <see cref="OperatingSystem.IsWindows"/> cannot be faked in a test.
    /// </summary>
    internal static string? ManagedStoreCredentialRefusal(string verb, bool isWindows, bool managedStore) =>
        managedStore && !isWindows
            ? $"{verb} cannot run on this host: a managed Postgres store keeps its credential in DPAPI, which only Windows can read. "
                + "Run it on the Windows host the service runs on, or, for a store you run yourself, set postgres.connectionString "
                + "(and managed to false). A bring-your-own store works on any platform."
            : null;

    /// <summary>
    /// Why a managed store's stored credential could not be read, in the operator's terms (#4744): a Windows Data
    /// Protection failure is <see cref="DarlingSecrets.DescribeStoreCredentialDecryptFailure"/>'s explanation, not
    /// <c>CryptographicException</c>'s "Key not valid for use in specified state", which reads as the store rejecting
    /// a login, and not <see cref="DarlingSecrets.DescribeDecryptFailure"/>'s, whose remedies are for a monitored
    /// server's saved password and do nothing for the store's own credential. Anything else — a file that is not a
    /// credential, a permission error — keeps its own message, which already says what it is.
    /// </summary>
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

    /// <summary>
    /// <c>--diagnostics-bundle</c> (#5097): writes one aliased JSON file a user can attach to a bug report. Reads only.
    /// An unreachable store still writes a reduced bundle (the config shape and the service log) and exits 2; a
    /// verifier hit exits 5 and writes nothing. See <see cref="DiagnosticsBundle"/>.
    /// </summary>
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

    /// <summary>
    /// <c>--check-settings</c> (#4214, part 1): prints the store host profile and a verdict per
    /// sizing-relevant setting (text, or <c>--json</c> for automation). Exits
    /// <see cref="CheckSettingsExitCode.StaleSettings"/> when any verdict is <c>stale-after-hardware-change</c>,
    /// so an install/upgrade script can gate on it. A config parse error and an unreachable store each get
    /// their own exit code, separate from the settings result — a parse error is not a sizing problem, and an
    /// unreachable store never produced a settings result to judge.
    /// </summary>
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

    /// <summary>#6472: <c>--grant-script</c>'s configuration load. It sits here with the other verbs' loads: this is a CLI process, so the
    /// owned set <see cref="DarlingConfig.Load"/> publishes is that of the file the verb was pointed at.</summary>
    internal static DarlingConfig LoadConfigForGrantScript(string? configPath) => DarlingConfig.Load(configPath);

    /// <summary>Formats one server's probe outcome as a PASS/FAIL line (pure — unit-testable).</summary>
    public static string FormatProbeLine(string serverName, ConnectionProbeResult probe)
    {
        if (!probe.Success)
        {
            return $"  [FAIL] {serverName}: {probe.Error}";
        }

        var passLine = $"  [PASS] {serverName}: {DarlingServerConnector.DescribeProbeFacts(probe)}";
        /* #6254: a server with a Query Store replica is tested on both connections, and each is named. A replica that could not be
           opened is a [WARN], not a [FAIL]: the primary answered, and collection reads Query Store from it. */
        /* #6472: a missing base grant is a [WARN] line too: the connection worked. */
        if (!string.IsNullOrEmpty(probe.MissingGrantsNote))
        {
            passLine += Environment.NewLine + $"  [WARN] {serverName}: {probe.MissingGrantsNote}";
        }

        if (DarlingServerConnector.DescribeQueryStoreReplica(probe) is not { } replicaLine)
        {
            return passLine;
        }

        var replicaPrefix = string.IsNullOrEmpty(probe.QueryStoreReplicaError) && !probe.QueryStoreReplicaIgnoredOnAzureSqlDb ? "         " : "  [WARN] ";
        return passLine + Environment.NewLine + $"{replicaPrefix}{serverName}: Primary: connected. {replicaLine}";
    }

    /// <summary>
    /// Prints a paste-ready remote-viewer connection string PER ADMITTED ROLE (#2665) and the server TLS
    /// certificate for the opt-in store network endpoint (darling-network-endpoints D8). It DPAPI-decrypts the
    /// credential of every role <c>postgres.network.role</c> names (default <c>viewer</c>, read-only) and reads
    /// the generated <c>server.crt</c>, so it must run ON the managed store's host under an account that can decrypt them —
    /// hence Windows-only (the caller is <c>OperatingSystem.IsWindows()</c>-guarded, mirroring
    /// <c>--encrypt-password</c>). The operator pastes the string into the VIEWER machine's darling.json
    /// (<c>postgres.managed = false</c>, into <c>postgres.connectionString</c>, consumed verbatim — no viewer
    /// code change) and saves the emitted PEM where <c>Root Certificate</c> points. Returns 0 on success; 1 on a
    /// mode/role/credential error. Managed-mode only (BYO governs its own exposure, D-BYO); network config lives
    /// out of the all-fatal <see cref="DarlingConfig.Validate"/>, so this verb never calls it.
    /// <para><b>STDOUT carries a LIVE SECRET</b> (the role password) — the verb warns (on STDERR) to redirect it
    /// to an ACL'd file or the clipboard, never scrollback / CI / a screenshare.</para>
    /// </summary>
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

    /// <summary>Reprints the MCP bearer token from <c>mcp.network</c>. See the block above for the
    /// disclosure analysis. Returns 0 when a token was printed, 1 otherwise.
    ///
    /// <para>No <c>Async</c> suffix, deliberately: this reads one file and decrypts one blob, with nothing
    /// to await. It follows <c>HardenFiles</c> rather than the <c>PrintViewerConnectionAsync</c> directly
    /// above, which really is async - naming a synchronous method <c>…Async</c> invites a caller to await
    /// something that never yields (review catch on #2479).</para></summary>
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

    /// <summary>
    /// The shared body. Split out so the elevation refusal, the disclosure warning and the redirect advice
    /// are written once and cannot drift between the two endpoints - the same reason
    /// <c>DescribeToggleOverride</c> takes a section name rather than existing twice.
    ///
    /// <para><paramref name="elevated"/> is passed IN rather than measured here, the same way the pure alert
    /// gates take <c>nowUtc</c>: it makes both branches - the refusal and the disclosure - drivable in a test
    /// on any runner, elevated or not. A verb whose refusal path is only exercised when the CI agent happens
    /// to be unprivileged is a refusal nobody has checked.</para>
    /// </summary>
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

    /// <summary>
    /// The name the exported/pasted client-side certificate takes on the VIEWER machine, and therefore the
    /// <c>Root Certificate=</c> value both viewer verbs emit. Deliberately the same file name the store
    /// generates, so an operator who copies the folder never has to re-point anything.
    /// </summary>
    public const string ViewerClientCertificateFileName = "server.crt";

    /// <summary>Everything a remote viewer seat needs, resolved from darling.json + the managed store's
    /// on-disk material: where to dial, as whom, with which password, and the server cert to pin. Shared by
    /// <see cref="PrintViewerConnectionAsync"/> and <see cref="ExportViewerConfigAsync"/> so the two verbs
    /// cannot disagree about any of it.</summary>
    /// <param name="CertificatePath">The store-side <c>server.crt</c>; may not exist yet (each verb decides
    /// whether that is fatal — the print verb still has a useful string, the export does not).</param>
    private sealed record ViewerHandoff(
        string Host, int Port, string Role, string Password, string CertificatePath);

    /// <summary>
    /// Resolves the remote-viewer handoff material (D8) for EVERY role the exposure admits (#2665), in
    /// <see cref="DarlingNetwork.NormalizeNetworkRoles"/>' order, writing every refusal + warning to
    /// <paramref name="error"/> and returning null when the caller must exit 1. Managed-mode only: the DPAPI
    /// credential files and the generated TLS cert it reads exist only there — in BYO the operator's own
    /// PostgreSQL governs exposure + credentials (D-BYO). Windows-only (DPAPI-LocalMachine). The two string
    /// parameters shape message WORDING only — never the logic, so both verbs resolve identically.
    /// <para>Fail-closed on the FIRST role whose credential is missing or will not decrypt, rather than
    /// returning the roles that worked. Both credentials are provisioned in the same act by
    /// <c>DarlingManagedRoles</c>, so one missing means the store's bootstrap did not complete — which is
    /// what the shared missing-credential diagnostic below actually explains. A partial handoff would bury
    /// that under an export that looks like it succeeded.</para>
    /// </summary>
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

    /// <summary>
    /// The single seat <c>--export-viewer-config</c> writes when the exposure admits both roles (#2665): the
    /// LEAST-PRIVILEGE one. The verb produces one folder holding one live credential, and the folder is what
    /// gets handed to somebody else — so where there is a choice it must be the read-only seat, the same call
    /// D7 makes for the default. The admin string stays one <c>--print-viewer-connection</c> away, and the
    /// verb says so rather than leaving the choice invisible. Pure.
    /// </summary>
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

    /// <summary>
    /// #1953 — writes the viewer machine's COMPLETE handoff folder: a ready-to-use <c>darling.json</c> (the
    /// resolved connection string, <c>"managed": false</c> already set, every field commented in place), the
    /// store's <c>server.crt</c> beside it, and a <c>README.txt</c> that documents the fields — including the
    /// valid <c>Root Certificate=</c> values — for an operator who never opens the JSON. The field report that
    /// motivated this had to hand-merge <c>--print-viewer-connection</c>'s output into JSON copied out of the
    /// docs and discover the <c>managed</c> flip by trial; nobody writes that file by hand anymore.
    /// <para>Managed-mode + Windows only (same DPAPI/TLS material as <see cref="PrintViewerConnectionAsync"/>,
    /// resolved by the same helper). The cert is REQUIRED here, unlike the print verb: a folder whose
    /// verify-full connection cannot be completed is exactly the half-finished handoff this verb exists to
    /// kill, so a missing cert fails with the reason instead of exporting something broken.</para>
    /// <para><b>The written darling.json holds a LIVE credential</b> — the verb says so on STDERR, naming the
    /// file, before writing it, then ACLs it to SYSTEM + Administrators + this account + INTERACTIVE and
    /// CONFIRMS that (returning 2, not 0, when the secret is still readable — "exported" must not read as
    /// "protected" to a script). The password value itself is never echoed.</para>
    /// <para>It also refuses destinations rather than clobbering them, all decided BEFORE any config load or
    /// credential decrypt because they are pure path questions whose failure cannot be undone: the service's
    /// OWN config directory (exporting there replaced darling.json with the viewer's, destroying its servers,
    /// encrypted passwords and tokens — reproduced, and one keystroke from a legitimate command); a
    /// darling.json this verb did not write (an operator's file, or one pre-created by a local user who would
    /// keep OWNERSHIP through the harden — a Windows owner keeps WRITE_DAC); and a junction/symlink
    /// destination (creating one needs no privilege, and it redirects the cleartext credential). Re-exporting
    /// over its OWN output is silent — that is the documented step after a rotation.</para>
    /// </summary>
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

    /// <summary>
    /// The first comment line of an exported viewer config, and the way a re-export tells ITS OWN previous
    /// output apart from a file it must not clobber (an operator's real darling.json, or a pre-created one an
    /// attacker wants to keep ownership of). Re-exporting after a rotation is a documented workflow, so our
    /// own file is replaced silently; anything lacking this line stops the run.
    /// </summary>
    public const string ViewerConfigMarker = "PerformanceMonitor Darling - VIEWER configuration.";

    /// <summary>The README's own first line — its half of the same identity check.</summary>
    public const string ViewerReadmeMarker = "PerformanceMonitor Darling - remote Viewer setup";

    /// <summary>What a <c>server.crt</c> at the destination must look like to be replaceable: a PEM
    /// certificate block. The exported cert is a copy of the store's, so unlike the other two it carries no
    /// marker of ours — but a file at that path that is not a certificate at all is still someone else's,
    /// and replacing it silently is the behavior being prevented.</summary>
    public const string CertificatePemMarker = "-----BEGIN CERTIFICATE-----";

    /// <summary>
    /// Parses <c>--export-viewer-config</c>'s arguments STRICTLY, in the spirit of #1581's classifier: never
    /// guess. A last-wins loop like the sibling <c>--dry-run</c> verbs' would take an unrecognized flag as the
    /// DESTINATION — and a bare <c>--config</c> with no value would write a live cleartext password to a
    /// folder literally named <c>--config</c>, under whatever the working directory is (for the elevated
    /// prompt the docs prescribe, <c>C:\Windows\System32</c>). Returns false with a ready-to-print
    /// <paramref name="errorMessage"/> on anything unrecognized. Pure — unit-testable, which is why it lives
    /// here rather than inline in Program.
    /// </summary>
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

    /// <summary>
    /// Where <see cref="ExportViewerConfigAsync"/> writes: the operator's directory when they named one,
    /// else a <c>viewer-config</c> folder beside the service's darling.json — next to the file the operator
    /// already knows, not buried under ProgramData. Pure (no I/O), so it pins directly.
    /// </summary>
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

    /// <summary>
    /// The exported viewer <c>darling.json</c> (#1953 items 1 + 4): the two fields the Viewer actually reads —
    /// <c>managed: false</c> and the verbatim connection string — with every field, and the valid
    /// <c>Root Certificate=</c> values, documented in <c>//</c> comments IN the file. The Viewer parses with
    /// <c>JsonCommentHandling.Skip</c> + <c>AllowTrailingCommas</c> (the same tolerance darling.sample.json
    /// relies on), so the commented file is consumed as-is — <see cref="!:ViewerSettings"/> is pinned against
    /// this text by <c>DarlingExportViewerConfigTests</c>. Hand-composed rather than serialized precisely
    /// because <c>System.Text.Json</c> cannot WRITE comments, and the comments are the point.
    /// Pure — unit-testable.
    /// </summary>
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

    /// <summary>
    /// The exported <c>README.txt</c> (#1953 item 4): the same field reference as the JSON's comments, for an
    /// operator who never opens the JSON, plus the one-line "copy this folder" instruction. Takes no password
    /// — the credential lives in exactly one exported file and is never echoed anywhere else. Pure —
    /// unit-testable.
    /// </summary>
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

    /// <summary>
    /// Decides whether one export target can be written, WITHOUT touching it: refuses a symlink/junction at
    /// the path (it redirects the write to wherever the link points, and creating one needs no privilege on
    /// Windows), and refuses an existing file that is not recognizably a previous export's. Applied to all
    /// three exported files — the ownership and redirection problems belong to the PATH, not to what the file
    /// happens to contain, so the certificate and README get the same treatment as the secret.
    /// <para>The link check reads the path's ATTRIBUTES, which describe the LINK; every other file API here
    /// follows it to the target. Without this check a planted link is not merely written through — a link to
    /// a target that does not exist yet still reports as existing on Windows, so the identity check below
    /// would try to read it, fail, and refuse with a puzzling "could not read" instead of naming the link.</para>
    /// </summary>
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

    /// <summary>
    /// Best-effort removal of ONE file left by a failed export, naming the outcome either way (#1973). The
    /// verb's premise is that it refuses to hand over a partial setup, so a failure that leaves anything on
    /// disk has to say WHICH file — and a removal that itself fails must neither mask the original error nor
    /// stop the other removals, which is why every path out of here is a message rather than a throw.
    /// </summary>
    /// <param name="path">The exported file to remove.</param>
    /// <param name="whyRemoved">Parenthetical for the "Removed" line: for darling.json, that it held the secret.</param>
    /// <param name="whatItIs">What a survivor is, for the "left behind" line — the operator has to decide what to do about it.</param>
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

    /// <summary>
    /// Writes one exported file so that THIS process owns it. Delete-then-<see cref="FileMode.CreateNew"/>
    /// rather than a truncating overwrite: an overwrite keeps the existing file's OWNER, and a Windows owner
    /// keeps <c>WRITE_DAC</c> — so writing over a file someone else created would leave them able to undo the
    /// ACL applied afterwards. <c>CreateNew</c> also closes the gap between
    /// <see cref="TryCheckExportTarget"/> and this write: anything that reappears at the path in between
    /// makes the create FAIL rather than be written through. With <paramref name="restrictToOperators"/> (the file
    /// that carries the live password) the file is created with <see cref="DarlingFileSecurity.CreateHardenedFile"/>'s
    /// ACL already applied, so no inherited entry from the target folder ever covers it.
    /// </summary>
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

    /// <summary>
    /// Confirms the exported viewer config, which was created restricted to SYSTEM + Administrators + the service
    /// account + the operator group (the admin/viewer-credential posture — the Viewer reads it as an operator), is
    /// not readable by ordinary users. Returns whether the file is protected —
    /// "we tried" is not the same claim as "the secret is not readable", which is why the credential-writing
    /// harden sites pair the call with <see cref="DarlingFileSecurity.IsReadableByOrdinaryUsers"/> and why
    /// the caller's exit code depends on this answer. Never throws: the export's value is the file, so a
    /// failure is reported with the icacls that fixes it rather than throwing the folder away.
    /// </summary>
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

    /// <summary>
    /// The <c>Host=</c> value for the remote viewer connection (D8 / Round 4 #12): the bind IP itself when
    /// <paramref name="listen"/> is a concrete IP (not IPv4 loopback, not a <c>0.0.0.0</c>/<c>::</c> wildcard) —
    /// verify-full then validates it against the cert's iPAddress SAN — otherwise the machine's hostname, which
    /// the cert also carries as a dnsName SAN (the fallback for a wildcard bind, a hostname listen, or an unset
    /// listen). Pure — unit-testable.
    /// </summary>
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

    /// <summary>
    /// The remote viewer's paste-ready Npgsql connection string (D8): the resolved host, the network role,
    /// verify-full TLS against the pinned server cert, the <c>darling</c> database, and the collect/config
    /// search path — the exact string the operator drops into the viewer machine's darling.json
    /// <c>postgres.connectionString</c> (<c>managed = false</c>, consumed verbatim). The managed role password
    /// is service-generated alphanumeric (no connection-string metacharacters), so a hand-built string is safe
    /// and yields the exact documented shape. Pure — unit-testable.
    /// </summary>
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

    /// <summary>
    /// Interactive wizard that guides the operator through the opt-in store / MCP / web-dashboard LAN exposure and writes
    /// a comment-preserving, resolver-validated edit to darling.json behind a timestamped backup. Managed
    /// mode only (BYO exposure is governed by the operator's own PostgreSQL). Windows-only (it generates a
    /// DPAPI-protected token and controls the Windows service). <paramref name="input"/> is the scripted-
    /// input testability lever — the tests drive the whole flow with a <see cref="StringReader"/>. Returns
    /// 0 on a completed run (including a clean quit) and 1 on a load/parse/write error or a BYO refusal.
    /// </summary>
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

    /// <summary>
    /// Parses the surface-selection choice: "1"/"2"/"3" (store/MCP/web), "4" = all three, or a comma
    /// combination like "1,3". STRICT — every token must be a known surface digit, so a typo ("1,shop")
    /// rejects the whole input instead of silently configuring a subset. False = unrecognized (nothing
    /// selected). Pure.
    /// </summary>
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

    /// <summary>
    /// The store's generated TLS cert/key paths (beside the data directory), passed to
    /// <c>ResolveNetworkExposure</c> so the whitespace-in-path degrade (a spaced path the pg_ctl -o
    /// override cannot pass to postgres) is caught pre-write, exactly as the service would. Mirrors the
    /// path idiom in <see cref="PrintViewerConnectionAsync"/>.
    /// </summary>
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

    /// <summary>
    /// Gathers listen / allowFrom / role(s) for the store, RE-PROMPTING with the store resolver's own degrade
    /// reason until it accepts them (or the operator cancels). The whitespace-in-path degrade is a config
    /// problem the loop cannot fix, so it is reported and the surface is abandoned. Returns null on cancel.
    /// <para>The returned Role is the resolver's CANONICAL joined list (#2665): <c>"viewer + admin"</c> comes
    /// back as <c>"admin,viewer"</c>, so darling.json holds the text the service would itself compute and a
    /// re-run of the wizard is a no-op rather than a reorder.</para>
    /// </summary>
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

    /// <summary>
    /// Gathers the MCP token (default KEEP an existing one; else generate a fresh 32-char token and
    /// DPAPI-protect it) plus listen / allowFrom, RE-PROMPTING with the MCP resolver's degrade reason
    /// until it accepts them. Returns the fields to write plus the generated plaintext (non-null only when
    /// a token was generated, so the caller prints it once). Returns null on cancel.
    /// </summary>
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

    /// <summary>
    /// Gathers the web dashboard access token (default KEEP an existing one; else generate a fresh 32-char
    /// token and DPAPI-protect it) plus listen / allowFrom, RE-PROMPTING with the web bind resolver's degrade
    /// reason until it accepts them — the web twin of <see cref="GatherMcpInputs"/> (#1617). Returns the
    /// fields to write plus the generated plaintext (non-null only when a token was generated, so the caller
    /// prints it once). Returns null on cancel.
    /// </summary>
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

    /// <summary>
    /// PURE: the darling.json text <see cref="DisableExposureAsync"/> writes, with the text after each step so the caller
    /// can tell which sections changed. The <c>postgres.network</c> block goes whole. The <c>mcp.network</c> and
    /// <c>web.network</c> blocks lose only their exposure keys (<see cref="DarlingNetworkConfigEditor.EndpointExposureKeys"/>)
    /// and keep the token, which still gates the loopback listener.
    /// </summary>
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

    /// <summary>Offers to restart the service so the edit applies. Elevated: does it via a 90s-budget Restart-Service + WaitForStatus; otherwise prints the exact manual commands (non-fatal, guidance-first).</summary>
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

        output.WriteLine($"Restarting '{ServiceName}' (this can take up to ~90 seconds)...");
        var command =
            $"Restart-Service -Name '{ServiceName}' -Force; " +
            $"(Get-Service -Name '{ServiceName}').WaitForStatus('Running', [TimeSpan]::FromSeconds(75))";
        try
        {
            var (exitCode, psOutput) = await DarlingManagedPostgres.RunPowerShellAsync(command, cancellationToken, TimeSpan.FromSeconds(90));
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

    /// <summary>
    /// The TLS line the <c>--configure-network</c> exposure summary prints under an EXPOSED endpoint. #2562 wrote
    /// it for the dashboard and #5288 shares it with MCP, so the two cannot drift. <paramref name="section"/> is
    /// <c>"web"</c> or <c>"mcp"</c>: it names the setting (<c>{section}.network.tls</c>) in every branch, through
    /// <see cref="DarlingWebTls.Describe"/>, which is also the decision the running service makes.
    /// <paramref name="surface"/> names what binds loopback-only when the block is MISCONFIGURED, and
    /// <paramref name="cleartextRisk"/> says what crosses the segment when there is no block. With the dashboard's
    /// words the text is byte-for-byte what it was before MCP had a line. The PKCS#12 / PEM warning rides along
    /// because this verb is the one an operator runs to see what is open, and a stale password beside a working
    /// PEM pair is the "I thought the bundle was being served" state they came here to resolve. Pure.
    /// </summary>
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

    /// <summary>
    /// Where the <c>store</c> form's certificate lives and how it is picked, for the status line (#7718):
    /// <c>LocalMachine\My, 0123...</c> for a thumbprint, <c>LocalMachine\My, newest valid for name</c> for a subject.
    /// A location that does not parse is shown as written, since <see cref="DarlingWebTls.Describe"/> already refuses
    /// it before this line is chosen. Pure.
    /// </summary>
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

    /// <summary>
    /// The browser-login hint the wizard prints after it writes a web block: the URL a remote browser opens once
    /// with the token, then one line on what becomes of the token. Pure, so the three facts it states can be pinned.
    ///
    /// <list type="bullet">
    /// <item><b>The scheme follows the certificate (#5288).</b> It is <c>https</c> when <c>web.network.tls</c> names a
    /// PKCS#12 bundle, a PEM pair or a store entry, because the network listener then speaks TLS only and an <c>http://</c> URL
    /// fails the handshake. Anything else, a MISCONFIGURED block included, keeps <c>http</c>: a refused block
    /// leaves the dashboard loopback-only, so there is no remote URL to get right.</item>
    /// <item><b>A wildcard listen has no single address to print.</b> <c>0.0.0.0</c> and <c>::</c> both print the
    /// placeholder. Any other IPv6 literal is bracketed, because <c>http://2001:db8::5:5153/</c> is not a URL.</item>
    /// <item><b>Loopback presents the token too.</b> While the dashboard is exposed a request from the box itself
    /// still needs the token or the cookie (#1649), so the line no longer says loopback needs no token.</item>
    /// </list>
    /// </summary>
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

    /// <summary>
    /// Backs up darling.json to a timestamped sibling, then writes the new text. Returns false (with a
    /// message) on any I/O failure.
    ///
    /// <para><b>The backup is hardened, because it is a second copy of the secret.</b> Every edit here
    /// copies a file holding each monitored server's encrypted password and the MCP/web tokens, and
    /// <c>File.Copy</c> does NOT carry the source's DACL — the new file takes the DIRECTORY's inheritable
    /// ACEs instead. Measured, not assumed: copying a file whose DACL is protected with one ACE produces a
    /// backup that is unprotected with three inherited ones. On the documented install location, a folder
    /// created directly under <c>C:\</c>, those inherited ACEs include <c>BUILTIN\Users: Read</c> — so
    /// without this every <c>--rotate-token</c> or <c>--disable</c> would drop a world-readable copy of
    /// every credential beside a correctly hardened <c>darling.json</c>, defeating the ACL that is the
    /// whole protection boundary for LocalMachine-scope DPAPI blobs (#1721).</para>
    ///
    /// <para>Copy-then-harden leaves a sub-millisecond window where the backup exists with inherited
    /// access. That is stated rather than hidden: closing it would mean creating the file with an explicit
    /// security descriptor, which is a bigger change than the exposure warrants for an operator-initiated,
    /// elevated, interactive command — but it is the reason this is a mitigation of a leak rather than a
    /// proof of its absence.</para>
    /// </summary>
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

    /// <summary>
    /// Locks a freshly written config backup to SYSTEM, Administrators and the service account — and,
    /// unlike <c>darling.json</c> itself, NOT to <c>NT AUTHORITY\INTERACTIVE</c> (#1769).
    ///
    /// <para>A backup is a byte-for-byte copy of the config: every monitored server's
    /// <c>encryptedPassword</c>, the MCP bearer token, the web access token. Those are DPAPI
    /// <b>LocalMachine</b> blobs with an entropy constant that ships in an open-source repo, so READ access
    /// IS the secret. The live config grants INTERACTIVE read because things genuinely read it as the
    /// interactive operator — the Viewer (<c>ViewerSettings.TryLoad</c>) and the CLI verbs. <b>Nothing reads
    /// a backup.</b> The service builds the name in <c>DarlingConfigBackup.BackupPath</c> and lists
    /// it in <c>DarlingConfigBackup.ListBackups</c> (the start-up hardening and the CLI permission check); it only ever
    /// hardens a backup, never reads one. Restoring one is a hand operation that already requires elevation, because
    /// writing <c>darling.json</c> does — INTERACTIVE only ever had Read here, never Write. So the grant
    /// bought nothing and cost a second copy of every secret, readable by any interactively-logged-on user.</para>
    ///
    /// <para>The backup is CREATED with that ACL, not copied and hardened after: the install folder grants Users
    /// read, and a plain copy carried that for the moment between the copy and the harden. A failure here fails
    /// the write the way a failed copy always did (the caller reports it and leaves darling.json untouched): an
    /// unprotected copy of every secret is not an acceptable side effect of an edit.</para>
    /// </summary>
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

    /// <summary>
    /// The actionable message for a verb that read EOF where it expected a human (#2097, gotqn): in the
    /// PowerShell ISE, remote/PSRemoting sessions, and some integrated terminals, stdin is not an
    /// interactive console — <c>ReadLine()</c> returns null immediately — and STDERR (where the prompts
    /// and errors went) is not surfaced at all, so the verb read as a silent no-op. This goes to STDOUT,
    /// the one stream every host shows, and names both the cause and the ways forward.
    /// </summary>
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

    /// <summary>The CLI's targeted store write that ENABLES the MCP endpoint on the single config_service row
    /// (id=1). Sets only <c>mcp_enabled</c> + the audit columns; the BEFORE-UPDATE self-bump trigger fires
    /// <c>config_version</c> (deliberately NOT set here) so the worker hot-reloads. Pure — Darling.Tests pin the shape.
    /// <para>#2414: it also RETURNS <c>mcp_port</c>. The firewall half of this verb has to name its rule for the
    /// port the endpoint BINDS, which is this column and not darling.json's seed, and returning it from the write
    /// itself makes that read free, atomic with the toggle, and impossible to skip — a separate SELECT is a second
    /// resolution path, which is exactly how the two ports drifted apart in the first place.</para></summary>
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

    /// <summary>
    /// PURE: the line <c>--enable-mcp</c> / <c>--enable-web</c> prints when darling.json gives that endpoint no token and
    /// its <c>allowTokenlessLoopback</c> is off, because the service then does not start it; null when a token is set, the
    /// opt-out is on, the dashboard's <c>tokenSignIn</c> is <c>off</c> with OIDC configured (#8735), or (MCP only) <c>mcp.tokens</c> names tokens, which the host honors without a legacy token (#6542).
    /// Reads only whether a token value is present, never the token.
    /// </summary>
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

    /// <summary>
    /// The scheme a loopback client uses to reach the endpoint. Plain <c>http</c>, except when the network listener is
    /// TLS and its listen is a wildcard or loopback address: then there is ONE listener, HTTPS for loopback too (#5288
    /// review F11), so the loopback address must be opened over <c>https</c>. Mirrors the host's own decision
    /// (<see cref="DarlingListenerTls.DescribeLoopbackListener"/>); a certificate that fails to load is not known here.
    /// </summary>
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

    /// <summary>
    /// What <c>--enable-mcp</c> / <c>--enable-web</c> print after "now on" (#6474): the web address to open, or the
    /// <c>claude mcp add</c> command the Viewer's Settings copies (built by the same <see cref="DarlingEndpointClientText"/>
    /// call, so they match except when the scheme is <c>https</c> on loopback: the <c>tls</c> block lives only in darling.json
    /// on the service host, which the Viewer cannot see, so its copy stays <c>http</c> and its status line says to change it), and, when darling.json sets a token, the verb that shows it. The token value is never
    /// printed: the command carries the <c>&lt;token&gt;</c> placeholder. <paramref name="port"/> is the port the endpoint
    /// binds, as the store row the verb just wrote reports it. Prints nothing when the service will not start the
    /// endpoint (no token and no <c>allowTokenlessLoopback</c>): <see cref="EnableTokenNote"/> has said so, and an address
    /// that refuses the connection is no next step.
    /// </summary>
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

    /// <summary>
    /// PURE <c>allowFrom</c> gate for a toggle verb (#1646, a CIDR LIST since #5288). <c>darling.json</c> is
    /// operator-supplied text that <see cref="DarlingConfig.Load"/> only deserializes — it never calls
    /// <see cref="DarlingConfig.Validate"/> — so this is the gate in front of the PowerShell <c>-Command</c>
    /// string that <see cref="DarlingManagedPostgres.BuildFirewallEnableCommand"/> builds, where a blank-check
    /// was once the only gate. Every other call site already passes a canonical list; this makes that universal.
    ///
    /// <para>Parsing is the security property, not the formatting. The text goes through
    /// <see cref="CidrAllowList.TryParse"/>, the one parser the bind ladder and both hosts' gates use (no second
    /// split, trim or de-dupe lives here to drift from it), and <paramref name="canonicalCidr"/> is that
    /// parser's <see cref="CidrAllowList.ToString"/>, never the caller's string. So every ELEMENT that reaches
    /// the command is parser output: an <c>address/prefix</c> pair that <see cref="IPNetwork"/> formatted
    /// itself, and no shell metacharacter, statement separator or hostile token can survive the parse (one bad
    /// or empty entry refuses the whole list). The comma is the only separator a list adds, and
    /// <see cref="DarlingManagedPostgres.BuildFirewallEnableCommand"/> splits on it and single-quotes each element
    /// on its own, so the second layer holds per element too.</para>
    ///
    /// <para>The canonical form is load-bearing rather than belt-and-braces: the parser MASKS host bits instead
    /// of rejecting them (<c>192.168.1.5/24</c> parses, as <c>192.168.1.0/24</c>), so "validate, then use the
    /// original" would forward a string the parser had already decided meant something else.</para>
    /// </summary>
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

    /// <summary>
    /// Enables the embedded MCP endpoint on a headless managed deployment: flips
    /// <c>config.config_service.mcp_enabled</c> TRUE (the live switch — the worker hot-reloads within one sweep
    /// via the self-bump trigger, no restart) and, when mcp.network opts into LAN exposure, opens the scoped
    /// firewall rule if elevated (else prints it as an elevated handoff — the toggle still succeeded). Managed-
    /// mode only; Windows-only (the caller is <c>OperatingSystem.IsWindows()</c>-guarded, mirroring
    /// <see cref="PrintViewerConnectionAsync"/>). Returns 0 on a successful toggle; 1 on a load/mode/credential/unseeded error.
    /// </summary>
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

    /// <summary>
    /// What a bring-your-own deployment is told instead of a toggle: the flags live in the operator's own
    /// PostgreSQL, and the UPDATE is the whole procedure. Composed here rather than inline because #2626
    /// needs the SAME sentence from a second caller — the platform guard, which is the one a non-Windows
    /// operator actually reaches.
    /// </summary>
    private static string ByoEndpointToggleMessage(string verb, string column, bool enable) =>
        $"{verb} applies to the managed store only. In bring-your-own mode (postgres.connectionString), the "
        + $"endpoint enable flags live in YOUR PostgreSQL's config.config_service ({column}) — toggle them "
        + $"there:\n    UPDATE config.config_service SET {column} = {(enable ? "true" : "false")};\n"
        + "The service picks that up within one sweep; no restart is needed.";

    /// <summary>
    /// The message for an endpoint-toggle verb invoked on a non-Windows host (#2626).
    ///
    /// <para>
    /// "requires Windows" alone is true of the verb and MISLEADING about the situation. The two Windows
    /// dependencies — the DPAPI-protected owner credential and the firewall reconcile — are both MANAGED-mode
    /// concerns, and a non-Windows deployment is necessarily bring-your-own, where the verb would refuse
    /// anyway with the message that actually helps. Reading the platform message on macOS or Linux, an
    /// operator concludes the DASHBOARD is Windows-only; it is not, and one UPDATE turns it on.
    /// </para>
    ///
    /// <para>
    /// So the config is loaded here, best effort, purely to decide which sentence to print. A config that
    /// cannot be loaded, or a managed one (which on a non-Windows host should not exist), gets the platform
    /// sentence — the honest answer when we cannot tell.
    /// </para>
    /// </summary>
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

    /// <summary>
    /// #9894: whether the host keeps an endpoint on loopback only because the own store gives it no login of its own: the resolver's
    /// <c>DedicatedLoginRequired</c>, or <c>OwnerUserUnknown</c> (postgres.connectionString names no user, so the names cannot prove the two
    /// logins differ). Either holds whenever the listen is a network address, whatever else is missing from the block. The name-level rule,
    /// since the CLI does not connect to the store: the host refuses the same two, and also refuses a login its probe finds privileged.
    /// </summary>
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

    /// <summary>
    /// The firewall half of a toggle (defense-in-depth, never the boundary — pg_hba/token + the in-app CIDR
    /// check are). Only acts when the endpoint's darling.json network block opts into LAN exposure (a non-loopback
    /// listen, via the shared <see cref="DarlingNetwork.IsExposedListenAddress"/>). Uses the SAME scoped,
    /// idempotent-by-DisplayName rule name the host's start-up check looks for
    /// (<see cref="DarlingMcpHostService.McpFirewallRuleName"/> / <see cref="DarlingWebHostService.WebFirewallRuleName"/>)
    /// and the SAME pure command builders. Elevated -> runs the rule; otherwise prints the exact elevated command
    /// — the store toggle already succeeded, so a non-elevated shell is a handoff, never a failure. A firewall
    /// failure is likewise non-fatal.
    ///
    /// <para>#2414: the port comes from <paramref name="toggle"/>, i.e. from the control plane, NOT from
    /// <c>config.Mcp.Port</c>/<c>config.Web.Port</c>. Those are the first-run seed; the supervisor binds the store's
    /// value, so naming the rule from the file opened one port while the endpoint served another. The caller
    /// resolves the toggle from the row it just wrote, so this method cannot be reached with a guessed port.</para>
    /// </summary>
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

    /// <summary>One surface's desired firewall state. <paramref name="Note"/> is a human explanation printed
    /// alongside, non-null only where the reason is not self-evident (a fail-closed exposure, or a surface the
    /// control plane has switched off).
    /// <paramref name="PortNote"/> (#2414) says which PLANE supplied <paramref name="Port"/> and, when the store
    /// could not be read, what would make the chosen port wrong — non-null only on an Open plan, since a Remove
    /// sweeps every port of the surface and does not depend on picking the right one.
    /// <para><paramref name="SweepOtherPorts"/> (#2436) is permission to remove this surface's rules on ports
    /// OTHER than <paramref name="Port"/>. That sweep is how a rule stranded by a port change gets collected,
    /// and its whole justification is that the sweeper knows what this surface is actually doing — so it is
    /// withheld on exactly one combination: a surface darling.json exposes on the LAN, on a run that could not
    /// read the control plane. There, BOTH store-backed values are a guess. The port may have moved, so another
    /// port's rule may be the live one; and <c>mcp_enabled</c> may have been turned on with <c>--enable-mcp</c>
    /// or in the Viewer, which never writes back to darling.json — so the file's <c>enabled = false</c> may be
    /// years stale and the surface may be serving right now. Either way the wildcard would delete the rule the
    /// endpoint is being served on, which is the outage this whole change exists to prevent. Nothing is exposed
    /// by deferring: the store is unreadable because the service is stopped, so no Darling endpoint is
    /// listening on any port until a run that CAN read the control plane is possible again.</para>
    /// <para>The other half is certain and always sweeps. Whether a surface is network-exposed at all is
    /// decided by <c>mcp.network</c> / <c>web.network</c>, which are FILE-ONLY and have no config_service
    /// equivalent by design (#2389) — the control plane can switch an exposed surface off, never switch an
    /// unexposed one on. So a bind that resolves loopback-only is loopback-only whatever the store would have
    /// said, no rule belongs on any port, and collecting them needs no knowledge this run is missing. Same for
    /// the store surface, whose <c>postgres.port</c> has no config_service column to disagree with it.</para></summary>
    public readonly record struct FirewallRulePlan(
        string Surface, string RuleName, int Port, FirewallRuleAction Action, string? Cidr, string? Note, string? PortNote,
        bool SweepOtherPorts = true);

    /// <summary>
    /// PURE desired-state for all three rules, so the whole decision pins without a live firewall.
    /// <para>Every surface is resolved by the SAME resolver the RUNNING service fail-closes on
    /// (<see cref="DarlingManagedPostgres.ResolveNetworkExposure"/>,
    /// <see cref="DarlingMcpHostService.ResolveMcpBind"/>, <see cref="DarlingWebHostService.ResolveWebBind"/>)
    /// rather than by re-reading <c>listen</c>/<c>allowFrom</c> here. That is the load-bearing choice: a config
    /// the service degrades to loopback (an unparseable listen, a mismatched address family, a missing CIDR)
    /// must NOT get an open port, and the service's own start-up check must reach the same verdict this did —
    /// otherwise every start would report a rule this verb had just deliberately created.</para>
    /// <para>BYO mode resolves loopback for MCP/web (their resolvers take <c>managed</c> and refuse exposure
    /// without it) and skips the store entirely, whose exposure the operator's own PostgreSQL governs.</para>
    /// <para>#2414: the MCP and web PORTS come from <paramref name="mcpStore"/>/<paramref name="webStore"/> when
    /// the caller could read <c>config.config_service</c>, because that is the port the supervisor binds; they fall
    /// back to darling.json's seed when it could not, which is the normal state at install time and carries a
    /// <see cref="FirewallRulePlan.PortNote"/> saying so. The store surface has no such split — <c>postgres.port</c>
    /// is file-only, with no config_service column to disagree with it — so it is resolved from the file, full
    /// stop, and gets no note.</para>
    /// </summary>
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

    /// <summary>
    /// Why a surface that IS configured for LAN exposure still gets no rule: it is switched OFF (#2436), so
    /// the supervisor never starts it and there is nothing behind the port.
    ///
    /// <para><b>The decision, because the alternative is arguable.</b> Leaving the rule open would mean an
    /// operator who enables the endpoint from the Viewer's Settings — a store write the running service picks
    /// up within one poll interval, with no elevated step anywhere in it — finds the LAN path already open.
    /// That convenience is real, and it is what this verb used to do. It loses to three things. The product's
    /// own posture everywhere else is that no listener means no rule: <c>--disable-mcp</c> sweeps the surface,
    /// <see cref="DarlingMcpHostService"/>'s stop path documents an admin removing the rule with THIS verb,
    /// and #2414 was fixed precisely because an inbound allow on a port nothing serves is the inverse of what
    /// scoping a rule to a port is for. Worse, the two disagreed: <c>--disable-mcp</c> closed the port and the
    /// next <c>--configure-firewall</c> — which every upgrade runs — silently re-opened it, so the disable verb
    /// did not stay done. And the convenience is not lost, only deferred to one elevated action the service
    /// already asks for by name: its start-up check reports the missing rule and prints the command.</para>
    ///
    /// <para>Two messages, on the same three-state honesty <see cref="DarlingHostBinding.DescribeFirewallPortAuthority"/>
    /// applies to the port — and for a reason review had to point out. <c>Origin == File</c> is NOT "fresh
    /// install": <see cref="TryReadEndpointTogglesAsync"/> collapses BYO, a missing credential, a timeout and
    /// every other connection failure into the same answer, so this branch is also reached on a long-lived box
    /// whose store is merely unreachable this minute and may well hold <c>mcp_enabled = true</c>. Asserting the
    /// endpoint is off there would contradict the sweep-declined line printed a few lines later in the same
    /// run, which says the opposite — that the off may be stale and the rule may be the live one — and it is
    /// the sweep-declined line that is right.</para>
    /// </summary>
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

    /// <summary>
    /// One target of <see cref="HardenFiles"/>: a path, whether the interactive operator legitimately reads it
    /// (for a directory: walks through it, never reads it), and what it is called in the report. Kept as data so
    /// the list is readable as a policy rather than as control flow — which file gets INTERACTIVE read is the
    /// only judgement in this verb, and it should be visible at a glance.
    /// </summary>
    internal readonly record struct HardenTarget(string Path, bool AllowInteractive, bool IsDirectory, string What);

    /// <summary>One file <see cref="TlsKeyFilesNamed"/> lists: the path as written, the setting that names it, and what
    /// its content has to be.</summary>
    [SupportedOSPlatform("windows")]
    internal readonly record struct TlsKeyFileEntry(string Path, string Setting, DarlingFileSecurity.KeyFileKind Kind)
    {
        /// <summary>What the report calls the file.</summary>
        internal string What => Kind == DarlingFileSecurity.KeyFileKind.PasswordFile
            ? $"the TLS key password file, {Setting}"
            : $"the TLS key file, {Setting}";
    }

    /// <summary>
    /// The TLS secret files darling.json names (#5700): the PKCS#12 bundle (<c>pfxPath</c>) and the PEM key
    /// (<c>keyPath</c>) of <c>web.network.tls</c> and <c>mcp.network.tls</c>, and the file a <c>pfxPassword</c> points at
    /// when it is a <c>file:</c> reference, trimmed as the loader trims them and listed once each. A <c>certPath</c> is a
    /// public certificate and is not listed. Each entry is the path as written, the setting that names it, and the kind
    /// of content the file has to hold.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static IReadOnlyList<TlsKeyFileEntry> TlsKeyFilesNamed(DarlingConfig config)
    {
        var found = new List<TlsKeyFileEntry>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        void Add(string? path, string setting, DarlingFileSecurity.KeyFileKind kind)
        {
            var trimmed = path?.Trim();
            if (!string.IsNullOrEmpty(trimmed) && seen.Add(trimmed))
            {
                found.Add(new TlsKeyFileEntry(trimmed, setting, kind));
            }
        }

        foreach (var (section, tls) in new[] { ("web", config.Web?.Network?.Tls), ("mcp", config.Mcp?.Network?.Tls) })
        {
            Add(tls?.PfxPath, $"{section}.network.tls.pfxPath", DarlingFileSecurity.KeyFileKind.Pfx);
            Add(tls?.KeyPath, $"{section}.network.tls.keyPath", DarlingFileSecurity.KeyFileKind.PemKey);
            if (tls?.PfxPassword is { } password && password.StartsWith("file:", StringComparison.Ordinal))
            {
                Add(password["file:".Length..], $"{section}.network.tls.pfxPassword", DarlingFileSecurity.KeyFileKind.PasswordFile);
            }
        }

        return found;
    }

    /// <summary>
    /// The <c>icacls</c> line that leaves a TLS key file to SYSTEM and Administrators with full control and the
    /// service account with read only, nothing inherited: the ACL <see cref="HardenTlsKeyFiles"/> applies to a key
    /// inside the install folder, and the line an administrator runs for one outside it. The read grant is the same
    /// shape the service logs when it finds such a file readable by ordinary users.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static string TlsKeyFileIcaclsLine(string path) =>
        $"icacls \"{path}\" /inheritance:r /grant:r \"*S-1-5-18:F\" \"*S-1-5-32-544:F\" \"{DarlingFileSecurity.ServiceAccountDisplayName}:(R)\"";

    /// <summary>
    /// Why a TLS key path from darling.json is not changed, or null when it is a fully qualified path on a drive
    /// letter (#5700). A UNC path would rewrite a remote file's ACL (and the service reads it as the machine account,
    /// not as itself); a path from the root of the current drive, a path relative to a drive's current directory
    /// and a relative path all resolve against a directory this verb cannot know, so it never resolves them against
    /// its own.
    /// </summary>
    internal static string? TlsKeyPathProblem(string keyFile)
    {
        var driveLetter = keyFile.Length >= 2 && char.IsAsciiLetter(keyFile[0]) && keyFile[1] == ':';
        if (driveLetter && keyFile.Length >= 3 && keyFile[2] is '\\' or '/' && Path.IsPathFullyQualified(keyFile))
        {
            return null;
        }

        const string Advice = " Use a full path that starts with a drive letter in darling.json, then re-run.";
        if (keyFile.StartsWith('\\') || keyFile.StartsWith('/'))
        {
            return "a network path or a path from the root of the current drive, which this verb does not change." + Advice;
        }

        if (driveLetter)
        {
            return "a path relative to a drive's current directory, which the service resolves from its own working directory, so this verb did not guess." + Advice;
        }

        return "a relative path, which the service resolves from its own working directory, so this verb did not guess." + Advice;
    }

    /// <summary>The tally <see cref="HardenTlsKeyFiles"/> hands <see cref="HardenFiles"/>: files that exist and were
    /// examined; files readable by ordinary users, or whose ACL could not be applied or leaves the service locked out
    /// (<c>Exposed</c>); files that accounts other than SYSTEM, Administrators and the service account are allowed to
    /// (<c>OtherAccess</c>); files whose owner is not one of the three (<c>UntrustedOwner</c>); files refused; and files
    /// named but not found. A file that ordinary users can read is counted only as readable, not also as open to other accounts; it can still be in the owner count. Each needs an administrator's action.</summary>
    internal readonly record struct TlsKeyFileResult(int Examined, int Exposed, int Refused, int Missing, int OtherAccess = 0, int UntrustedOwner = 0);

    /// <summary>The closing lines for the other-access and untrusted-owner counts of <paramref name="tls"/>, each in its
    /// own words, shared by <see cref="HardenFiles"/> and <see cref="HardenTlsKeyFilesOnly(string?, TextWriter, TextWriter)"/>.</summary>
    internal static IEnumerable<string> TlsKeyFileAccessCountLines(TlsKeyFileResult tls)
    {
        if (tls.OtherAccess > 0)
        {
            yield return $"{tls.OtherAccess} of {CountText.Plural(tls.Examined, "TLS key file")} {(tls.OtherAccess == 1 ? "is" : "are")} open to accounts other than SYSTEM, Administrators and the service account (see the lines above for who).";
        }

        if (tls.UntrustedOwner > 0)
        {
            yield return $"{tls.UntrustedOwner} of {CountText.Plural(tls.Examined, "TLS key file")} {(tls.UntrustedOwner == 1 ? "has" : "have")} an owner who is not SYSTEM, Administrators or the service account, so the owner can change who may read them.";
        }
    }

    /// <summary>
    /// The TLS key-file step of <see cref="HardenFiles"/> (#5700): each private-key file darling.json names, one
    /// report line each. A key inside the install folder (<paramref name="installRoot"/>) is changed through a handle
    /// to exactly the checked file (<see cref="DarlingFileSecurity.HardenKeyFileWithoutFollowingLinks"/>): SYSTEM and
    /// Administrators full control, the service account read only, nothing inherited. A key outside it is never
    /// changed (an ACL set by path follows every junction a user-writable folder can hold): it is reported with
    /// whether ordinary users can read it and the <c>icacls</c> line for an administrator to run. A path that is
    /// not fully qualified on a drive letter is skipped with the reason, and a named file that is not there is
    /// reported, because the service fails to load a certificate it cannot find. A line that is not SECURED goes to
    /// <paramref name="problems"/>.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static TlsKeyFileResult HardenTlsKeyFiles(DarlingConfig config, string installRoot, TextWriter output, TextWriter problems, string? configFile = null)
    {
        var examined = 0;
        var exposed = 0;
        var otherAccess = 0;
        var untrustedOwner = 0;
        var refused = 0;
        var missing = 0;
        var notKeyFiles = configFile is null ? new List<NotKeyTarget>() : NotKeyTargets(config, configFile);
        foreach (var entry in TlsKeyFilesNamed(config))
        {
            var (keyFile, _, kind) = entry;
            var what = entry.What;
            if (TlsKeyPathProblem(keyFile) is { } problem)
            {
                problems.WriteLine($"  SKIPPED  {keyFile} ({what}): {problem}");
                continue;
            }

            /* A colon after the drive letter's names an alternate data stream: a handle to one answers for its host file,
               so the ACL would land on a file the setting does not name. */
            if (keyFile.IndexOf(':', 2) >= 0)
            {
                problems.WriteLine($"  REFUSED  {keyFile} ({what}): names an alternate data stream, not a file, so nothing was changed. Name the key file itself in darling.json and re-run.");
                examined++;
                refused++;
                continue;
            }

            string full;
            try
            {
                full = Path.GetFullPath(keyFile);
            }
            catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
            {
                problems.WriteLine($"  SKIPPED  {keyFile} ({what}): not a valid path ({OneLine(ex.Message)}).");
                continue;
            }

            if (notKeyFiles.FirstOrDefault(target => target.Names(full)) is { Path: not null } notKey)
            {
                problems.WriteLine($"  REFUSED  {full} ({what}): it is {notKey.What}, which has its own access rule and is not a key file, so nothing was changed. Name the key file in darling.json and re-run.");
                examined++;
                refused++;
                continue;
            }

            if (!File.Exists(full))
            {
                problems.WriteLine($"  MISSING  {full} ({what}): not found, so no ACL was applied. Once it is in place, run: {TlsKeyFileIcaclsLine(full)}");
                missing++;
                continue;
            }

            examined++;
            if (!IsBelow(installRoot, full))
            {
                var readable = DarlingFileSecurity.IsReadableByOrdinaryUsers(full);
                var others = DarlingFileSecurity.AccessBeyondTrusted(full);
                var ownerTrusted = DarlingFileSecurity.IsTrustedOwner(full);
                if (!readable && others is null && ownerTrusted && DarlingFileSecurity.GrantsHardenedAccount(full))
                {
                    /* #8923: nobody beyond SYSTEM, Administrators and the service account holds any entry, inherited ones included
                       (both reads go by SID and count inherited rules), the owner is one of the three, and the service account can read it. There is nothing to
                       fix, so this is a status line the installers print as plain output, not a warning. */
                    output.WriteLine($"  SECURED  {full} ({what}): only SYSTEM, Administrators and the service account have access to it (outside the install folder, so it was not changed)");
                    continue;
                }

                var note = readable ? "ordinary users can read it" : "ordinary users cannot read it";
                if (others is not null)
                {
                    note += $"; other accounts are allowed access to it: {others}";
                }

                if (!ownerTrusted)
                {
                    note += $"; its owner is not SYSTEM, Administrators or the service account{DarlingFileSecurity.DescribeOwnerAndExposure(full)}";
                }

                problems.WriteLine(
                    $"  NOT CHANGED (outside the install folder)  {full} ({what}): {note}" +
                    $". To restrict it to SYSTEM, Administrators and the service account, run from an elevated prompt: {TlsKeyFileIcaclsLine(full)}" +
                    (ownerTrusted ? string.Empty : $" and then make Administrators the owner: takeown /a /f \"{full}\""));
                if (readable)
                {
                    exposed++;
                }

                if (others is not null && !readable)
                {
                    otherAccess++;
                }

                if (!ownerTrusted)
                {
                    untrustedOwner++;
                }

                continue;
            }

            try
            {
                /* The leaf and every folder on the path up to the install folder are checked for a junction or symbolic
                   link, and the change itself checks the handle again (final path, reparse bit, one name). */
                var refusal = ReparsePointOnPath(installRoot, full)
                    ?? DarlingFileSecurity.HardenKeyFileWithoutFollowingLinks(full, installRoot, kind);
                if (refusal is not null)
                {
                    /* A file that is not what its setting says is refused by what it holds, not by a link on its path. */
                    var byContent = refusal.Contains(DarlingFileSecurity.NotAKeyFileReason, StringComparison.Ordinal)
                        || refusal.Contains(DarlingFileSecurity.NotAPasswordFileReason, StringComparison.Ordinal);
                    var hardLink = refusal.Contains(" is a hard link: ", StringComparison.Ordinal);
                    problems.WriteLine(byContent
                        ? $"  REFUSED  {full} ({what}): {OneLine(refusal)}, so nothing was changed. Name the right file in darling.json and re-run."
                        : hardLink
                            ? $"  REFUSED  {full} ({what}): {OneLine(refusal)}. Nothing was changed. Remove the other name(s) and re-run."
                            : $"  REFUSED  {full} ({what}): {OneLine(refusal)}, so nothing was changed through it. Remove it and re-run.");
                    refused++;
                    continue;
                }
            }
            catch (Exception ex)
            {
                problems.WriteLine($"  FAILED   {full} ({what}): {OneLine(ex.Message)}");
                exposed++;
                continue;
            }

            /* The claim is the re-read, not the call that returned without throwing. */
            if (TlsKeyFileUnsecured(full, what) is { } unsecured)
            {
                problems.WriteLine(unsecured);
                if (unsecured.StartsWith("  OTHER ACCESS", StringComparison.Ordinal))
                {
                    otherAccess++;
                }
                else if (unsecured.StartsWith("  UNTRUSTED OWNER", StringComparison.Ordinal))
                {
                    untrustedOwner++;
                }
                else
                {
                    exposed++;
                }
            }
            else
            {
                output.WriteLine($"  SECURED  {full} ({what})");
            }
        }

        return new TlsKeyFileResult(examined, exposed, refused, missing, otherAccess, untrustedOwner);
    }

    /// <summary>A file or folder <see cref="HardenFiles"/> hardens under a rule of its own, which a TLS key setting must not
    /// be pointed at: <see cref="Names"/> is true for the path itself and, for a folder, for anything below it.</summary>
    internal readonly record struct NotKeyTarget(string Path, bool IsFolder, string What)
    {
        internal bool Names(string full) =>
            string.Equals(System.IO.Path.TrimEndingDirectorySeparator(Path), System.IO.Path.TrimEndingDirectorySeparator(full), StringComparison.OrdinalIgnoreCase)
            || (IsFolder && IsBelow(Path, full));
    }

    /// <summary>
    /// What a TLS key setting may not name (#5700): the config file the verb loaded, its backups, the store's files
    /// (its credentials and TLS key), the log-hash key and the folder it lives in. The store's own folder is not listed:
    /// only files, and the log-hash key folder, are kept from the targets <see cref="HardenFiles"/> hardens under their
    /// own rules, so a setting that named one would give it the key ACL instead.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static List<NotKeyTarget> NotKeyTargets(DarlingConfig config, string configFile)
    {
        string dataDirectory;
        string? keyDirectory;
        try
        {
            dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(config.Postgres);
            keyDirectory = DarlingLogHashKeyFile.DirectoryFor(config, configFile);
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException or NotSupportedException or IOException)
        {
            dataDirectory = Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData), "PerformanceMonitorDarling", "pg");
            keyDirectory = null;
        }

        return HardenTargets(configFile, dataDirectory, keyDirectory)
            .Where(target => !target.IsDirectory || target.What == "the log-hash key directory")
            .Select(target => new NotKeyTarget(Path.GetFullPath(target.Path), target.IsDirectory, target.What))
            .ToList();
    }

    /// <summary>
    /// The report line for a TLS key file that is not in the state <see cref="HardenTlsKeyFiles"/> leaves, or null when it
    /// is (SECURED): not readable by ordinary users, the service account can read it, every Allow entry is SYSTEM,
    /// Administrators or the service account (an allowlist, so a named user or a domain group does not pass), and the
    /// owner is one of the three (an owner can always change who may read the file).
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static string? TlsKeyFileUnsecured(string full, string what)
    {
        if (DarlingFileSecurity.IsReadableByOrdinaryUsers(full))
        {
            return $"  STILL READABLE  {full} ({what})";
        }

        if (!DarlingFileSecurity.GrantsHardenedAccount(full))
        {
            return $"  LOCKED OUT  {full} ({what}): secured, but {DarlingFileSecurity.ServiceAccountDisplayName} cannot read it, so the service would fail on its next start. Grant that account read and re-run.";
        }

        if (DarlingFileSecurity.AccessBeyondTrusted(full) is { } others)
        {
            return $"  OTHER ACCESS  {full} ({what}): other accounts are allowed access to it: {others}. Run from an elevated prompt: {TlsKeyFileIcaclsLine(full)}";
        }

        if (!DarlingFileSecurity.IsTrustedOwner(full))
        {
            return $"  UNTRUSTED OWNER  {full} ({what}): its owner is not SYSTEM, Administrators or the service account{DarlingFileSecurity.DescribeOwnerAndExposure(full)}, so the owner can change who may read it. Run from an elevated prompt: takeown /a /f \"{full}\"";
        }

        return null;
    }

    private static string OneLine(string text) => text.ReplaceLineEndings(" ");

    /// <summary>
    /// Only the TLS key-file step of <see cref="HardenFiles"/>, for the install and upgrade scripts
    /// (<c>--harden-files --tls-key-files-only</c>; not in the help text). One line per file on standard output; the
    /// exit code is 0 whenever the step ran, whatever it reported for each file, and 2 only when it could not run:
    /// not elevated, no darling.json that loads, or no registered service account to grant the read to.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static int HardenTlsKeyFilesOnly(string? configPath, TextWriter output, TextWriter error) =>
        HardenTlsKeyFilesOnly(configPath, output, error, IsElevated(), DarlingFileSecurity.RegisteredServiceAccount(ServiceName));

    [SupportedOSPlatform("windows")]
    internal static int HardenTlsKeyFilesOnly(
        string? configPath, TextWriter output, TextWriter error, bool elevated, SecurityIdentifier? serviceAccount, Func<string, string?>? environment = null)
    {
        if (!elevated)
        {
            error.WriteLine("The TLS key file step needs an elevated prompt (Run as administrator).");
            return 2;
        }

        environment ??= Environment.GetEnvironmentVariable;
        var resolvedConfig = DarlingConfig.ResolveConfigPath(configPath, environment);
        WriteConfigSource(output, configPath, resolvedConfig, environment);
        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(resolvedConfig);
        }
        catch (Exception ex)
        {
            error.WriteLine($"The TLS key file step could not load {resolvedConfig}: {OneLine(ex.Message)}");
            return 2;
        }

        if (serviceAccount is null)
        {
            error.WriteLine($"The TLS key file step needs the '{ServiceName}' service to be registered, so it knows which account reads the key. Install the service first.");
            return 2;
        }

        DarlingFileSecurity.HardenForAccount(serviceAccount);
        if (TlsKeyFilesNamed(config).Count == 0)
        {
            output.WriteLine("No TLS key files are named in darling.json.");
            return 0;
        }

        var installRoot = Path.GetDirectoryName(Path.GetFullPath(resolvedConfig)) ?? AppContext.BaseDirectory;
        var tls = HardenTlsKeyFiles(config, installRoot, output, output, resolvedConfig);

        /* The exit code is 0 whenever the step ran (the scripts read a nonzero code as "could not run"); the counts that
           need an administrator are in the closing lines. */
        if (tls.Exposed > 0)
        {
            output.WriteLine($"{tls.Exposed} of {CountText.Plural(tls.Examined, "TLS key file")} {(tls.Exposed == 1 ? "is" : "are")} STILL readable by ordinary users or could not be secured.");
        }

        foreach (var line in TlsKeyFileAccessCountLines(tls))
        {
            output.WriteLine(line);
        }

        return 0;
    }

    /// <summary>
    /// The files and folders <see cref="HardenFiles"/> hardens that are not TLS key files (#5700 keeps them apart from the
    /// key files darling.json names): the live config, its backups, the store's folder and credentials, the store's own TLS
    /// key and the log-hash key. Built from the loaded config's data and key folders, or the documented default store
    /// location when the config did not load.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static List<HardenTarget> HardenTargets(string resolvedConfig, string dataDirectory, string? keyDirectory)
    {
        var storeRoot = Path.GetDirectoryName(Path.GetFullPath(dataDirectory));
        var targets = new List<HardenTarget>
        {
            /* Operator-group read (the local group DarlingFileSecurity.OperatorGroupName, when it exists): the Viewer
               (ViewerSettings.ResolveConfigPath) and the CLI verbs run as the operator and must still read the live
               config. Nothing reads a backup (#1769). */
            new(resolvedConfig, AllowInteractive: true, IsDirectory: false, "the live config"),
        };

        foreach (var backup in ConfigBackupFiles(Path.GetDirectoryName(resolvedConfig), Path.GetFileName(resolvedConfig)))
        {
            targets.Add(new(backup, AllowInteractive: false, IsDirectory: false, "a config backup"));
        }

        if (!string.IsNullOrEmpty(storeRoot))
        {
            /* Operator-group traverse, never list: the operator walks through it to the admin and viewer credentials,
               never to the rest. Mirrors DarlingManagedPostgres' own call, which leaves a drive root alone (#7363): its
               permissions are the whole drive's, and the files beside the data directory are hardened one by one below. */
            if (!DarlingManagedPostgres.IsDriveRoot(storeRoot))
            {
                targets.Add(new(storeRoot, AllowInteractive: true, IsDirectory: true, "the store directory"));
            }

            targets.Add(new(Path.Combine(storeRoot, "pg-credential.dpapi"), false, false, "the store credential"));
            /* The same posture the service applies on every start (DarlingManagedRoles.EnsureProvisionedAsync): the
               admin and viewer credentials are read by the operator's Viewer, the mcp credential only by the service. */
            targets.Add(new(Path.Combine(storeRoot, "pg-admin-credential.dpapi"), AllowInteractive: true, IsDirectory: false, "the admin credential"));
            targets.Add(new(Path.Combine(storeRoot, "pg-viewer-credential.dpapi"), AllowInteractive: true, IsDirectory: false, "the viewer credential"));
            targets.Add(new(Path.Combine(storeRoot, "pg-mcp-credential.dpapi"), AllowInteractive: false, IsDirectory: false, "the mcp credential"));
            targets.Add(new(Path.Combine(storeRoot, "pg-web-credential.dpapi"), AllowInteractive: false, IsDirectory: false, "the web credential"));
            targets.Add(new(Path.Combine(storeRoot, DarlingLogHashKeyFile.WindowsFileName), AllowInteractive: false, IsDirectory: false, "the log-hash key"));
            /* #5700: the store's own TLS key, read only by the service like the mcp credential. Absent until the store
               has TLS on, and then skipped like every other store file that is not there. */
            targets.Add(new(Path.Combine(storeRoot, DarlingManagedPostgres.ServerKeyFileName), AllowInteractive: false, IsDirectory: false, "the store's TLS key"));
            /* #4253/#4280 Low 2: the last major upgrade's pre-upgrade postgresql.auto.conf, which File.Copy does
               not ACL on its own. Kept until the NEXT major upgrade replaces it (DarlingStoreUpgrade.CarryAutoConfAsync). */
            targets.Add(new(Path.Combine(storeRoot, DarlingStoreUpgrade.PreUpgradeAutoConfFileName), false, false, "the pre-upgrade postgresql.auto.conf"));
            /* The same for the last major upgrade's pre-upgrade postgresql.conf, which carries the operator's own
               lines below the darling-managed.conf include (DarlingStoreUpgrade.CarryConfAfterSwapAsync). */
            targets.Add(new(Path.Combine(storeRoot, DarlingStoreUpgrade.PreUpgradeConfFileName), false, false, "the pre-upgrade postgresql.conf"));
        }

        /* #4004: a bring-your-own service keeps its log-hash key in darling-keys beside darling.json, a directory the
           service creates with no INTERACTIVE access at all, so it gets none here either. Only when darling-keys IS
           this install's key directory (#4004 review): on a managed install it never exists legitimately, and the
           config's folder can let any local user create one, as a junction to anything. */
        var configDirectory = Path.GetDirectoryName(Path.GetFullPath(resolvedConfig)) ?? AppContext.BaseDirectory;
        if (keyDirectory is not null
            && string.Equals(
                Path.GetFullPath(keyDirectory), Path.Combine(configDirectory, DarlingLogHashKeyFile.BringYourOwnDirectoryName),
                StringComparison.OrdinalIgnoreCase))
        {
            targets.Add(new(keyDirectory, AllowInteractive: false, IsDirectory: true, "the log-hash key directory"));
            targets.Add(new(Path.Combine(keyDirectory, DarlingLogHashKeyFile.WindowsFileName), AllowInteractive: false, IsDirectory: false, "the log-hash key"));
        }

        return targets;
    }

    /// <summary>
    /// Re-applies the secret-file ACLs, elevated (#2352).
    ///
    /// <para><b>Why this exists as a verb.</b> The service already computes the correct DACL
    /// (<see cref="DarlingFileSecurity.HardenFile"/>) and already detects when the real one is wrong
    /// (<see cref="DarlingFileSecurity.IsReadableByOrdinaryUsers"/>). What it lacks is authority: re-ACLing a
    /// file it does not own needs WRITE_DAC, and taking ownership needs a privilege a virtual service account is
    /// not granted, so it can only log the remedy and continue. Until now the only thing that ever APPLIED the
    /// rule to an existing install was <c>install-darling.ps1</c>, which leaves anyone who registered the exe by
    /// hand — the README's own <c>sc create</c> path — typing three <c>icacls</c> lines out of a log message.</para>
    ///
    /// <para><b>It verifies rather than claims.</b> Every target is re-read after the attempt and reported as
    /// SECURED or STILL READABLE, and the exit code is 1 if anything is still exposed. "We tried" is not the
    /// same statement as "the secret is not readable" — a distinction <see cref="ConfirmExportedSecretIsProtected"/>'s own
    /// contract already makes, and the reason a permissions call that silently did nothing was able to hide.</para>
    ///
    /// <para>Idempotent, so it is safe on a healthy box and can simply live in a runbook. Missing targets are
    /// skipped quietly: a BYO-Postgres install has no managed credential files, and their absence is not a
    /// fault.</para>
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static int HardenFiles(string? configPath, TextWriter output, TextWriter error, Func<string, string?>? environment = null)
    {
        environment ??= Environment.GetEnvironmentVariable;
        var resolvedConfig = DarlingConfig.ResolveConfigPath(configPath, environment);
        WriteConfigSource(output, configPath, resolvedConfig, environment);

        /* The managed store's directory is derived from config when it loads, but this verb has to work when
           darling.json is exactly what is unreadable — that is the failure it exists to repair. So a config that
           will not load is a warning, not a stop: the config file itself is still hardened, and the store
           targets fall back to the documented default location. */
        string? dataDirectory = null;
        string? keyDirectory = null;
        DarlingConfig? loadedConfig = null;
        try
        {
            var config = DarlingConfig.Load(resolvedConfig);
            loadedConfig = config;
            dataDirectory = DarlingManagedPostgres.ResolveDataDirectory(config.Postgres);
            keyDirectory = DarlingLogHashKeyFile.DirectoryFor(config, resolvedConfig);
        }
        catch (Exception ex)
        {
            output.WriteLine($"NOTE: could not load {resolvedConfig} ({ex.Message}).");
            output.WriteLine("      Continuing with the documented default store location — hardening darling.json");
            output.WriteLine("      is very often what makes it loadable again.");
            dataDirectory = Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
                "PerformanceMonitorDarling", "pg");
        }

        var targets = HardenTargets(resolvedConfig, dataDirectory, keyDirectory);
        var configDirectory = Path.GetDirectoryName(Path.GetFullPath(resolvedConfig)) ?? AppContext.BaseDirectory;
        if (Path.GetDirectoryName(Path.GetFullPath(dataDirectory)) is { Length: > 0 } driveRootCandidate
            && DarlingManagedPostgres.IsDriveRoot(driveRootCandidate))
        {
            output.WriteLine(
                $"NOTE: the store directory {driveRootCandidate} is a drive root, so its permissions were not changed: they are the whole drive's. " +
                "The credential files beside the data directory are hardened one by one below. " +
                DarlingManagedPostgres.DriveRootMoveText(driveRootCandidate, dataDirectory));
            output.WriteLine();
        }

        /* #2371: harden for the account the SERVICE runs as, not for whoever is running THIS. The verb is
           documented to be run elevated and exists because the service cannot re-ACL a file it does not own,
           so the caller is never the service — and resolving from the caller granted the operator and stripped
           the service, leaving an install that worked until its next restart. Falls back to the caller when
           the service is not registered (a console run, or hardening a tree before install), which is the only
           case where those two are legitimately the same account. */
        var registered = DarlingFileSecurity.RegisteredServiceAccount(ServiceName);
        if (registered is not null)
        {
            DarlingFileSecurity.HardenForAccount(registered);
        }

        output.WriteLine($"Hardening for service account: {DarlingFileSecurity.ServiceAccountDisplayName}");
        if (registered is null)
        {
            output.WriteLine(
                $"  (the '{ServiceName}' service is not registered on this machine, so this is the account " +
                "you are running as - install the service first if you expected its own account here)");
        }

        output.WriteLine();

        var exposed = 0;
        var touched = 0;
        var refused = 0;

        foreach (var target in targets)
        {
            var exists = target.IsDirectory ? Directory.Exists(target.Path) : File.Exists(target.Path);
            if (!exists)
            {
                continue;
            }

            touched++;

            /* #4004 review: an ACL set by path follows every junction and symbolic link on it, so one planted in the
               config's folder would have this elevated run rewrite whatever it points at. */
            if (ReparsePointOnPath(configDirectory, target.Path) is { } link)
            {
                error.WriteLine($"  REFUSED  {target.Path} ({target.What}): {link}, so nothing was changed through it. Remove it and re-run.");
                refused++;
                continue;
            }

            try
            {
                if (IsBelow(configDirectory, target.Path))
                {
                    /* Through a handle to exactly the checked object, so a link swapped in after the check above is
                       not followed either. A directory's AllowInteractive is traverse, never read. */
                    if (DarlingFileSecurity.HardenWithoutFollowingLinks(target.Path, target.IsDirectory, target.AllowInteractive, configDirectory) is { } swapped)
                    {
                        error.WriteLine($"  REFUSED  {target.Path} ({target.What}): {swapped}, so nothing was changed through it. Remove it and re-run.");
                        refused++;
                        continue;
                    }
                }
                else if (target.IsDirectory)
                {
                    /* A directory's AllowInteractive is traverse, never read (the store directory's, above); a
                       directory the service keeps from the operator entirely (darling-keys) keeps even that. */
                    DarlingFileSecurity.HardenDirectory(target.Path, allowInteractiveTraverse: target.AllowInteractive);
                }
                else
                {
                    DarlingFileSecurity.HardenFile(target.Path, target.AllowInteractive);
                }
            }
            catch (Exception ex)
            {
                error.WriteLine($"  FAILED   {target.Path} ({target.What}): {ex.Message}");
                error.WriteLine($"           {DarlingFileSecurity.DescribeOwnerAndExposure(target.Path)}");
                exposed++;
                continue;
            }

            /* The claim is the re-read, not the call that returned without throwing. */
            if (DarlingFileSecurity.IsReadableByOrdinaryUsers(target.Path))
            {
                error.WriteLine($"  STILL READABLE  {target.Path} ({target.What})");
                error.WriteLine($"           {DarlingFileSecurity.DescribeOwnerAndExposure(target.Path)}");
                exposed++;
            }
            else if (!DarlingFileSecurity.GrantsHardenedAccount(target.Path))
            {
                /* #2371: private is only half of correct. An ACL that excludes ordinary users but also excludes
                   the service is a locked-out install, and it reports as SECURED under the readability check
                   alone — then fails on the next start, far enough away that nobody connects the two. */
                error.WriteLine($"  LOCKED OUT  {target.Path} ({target.What})");
                error.WriteLine(
                    $"           secured, but {DarlingFileSecurity.ServiceAccountDisplayName} cannot read it - " +
                    "the service would fail on its next start. Grant that account and re-run.");
                exposed++;
            }
            else
            {
                output.WriteLine($"  SECURED  {target.Path} ({target.What})");
            }
        }

        /* #5700: the TLS private-key files darling.json names. */
        var tlsExamined = 0;
        var tlsResult = default(TlsKeyFileResult);
        if (loadedConfig is null)
        {
            error.WriteLine("The TLS key files named in darling.json were not checked, because darling.json did not load. Fix it and re-run --harden-files.");
        }
        else
        {
            var tls = HardenTlsKeyFiles(loadedConfig, configDirectory, output, error, resolvedConfig);
            tlsExamined = tls.Examined;
            touched += tls.Examined;
            exposed += tls.Exposed;
            tlsResult = tls;
            refused += tls.Refused;
            if (tls.Missing > 0)
            {
                error.WriteLine($"{CountText.Plural(tls.Missing, "TLS key file")} named in darling.json {(tls.Missing == 1 ? "was" : "were")} not found.");
            }
        }

        output.WriteLine();

        if (touched == 0)
        {
            error.WriteLine("Nothing to harden: no config and no store files were found at the expected paths.");
            error.WriteLine($"Looked for the config at {resolvedConfig}. Pass an explicit path as the second argument.");
            return 1;
        }

        if (refused > 0)
        {
            error.WriteLine($"{refused} of {CountText.Plural(touched, "item")} {(refused == 1 ? "was" : "were")} REFUSED: a junction or symbolic link is on the path, or the file has another name (a hard link), and nothing is changed through one.");
        }

        if (exposed > 0)
        {
            error.WriteLine($"{exposed} of {CountText.Plural(touched, "item")} {(exposed == 1 ? "is" : "are")} STILL readable by ordinary users.");
            error.WriteLine("Run this from an ELEVATED prompt. If it was already elevated, the owner is the");
            error.WriteLine("problem: ownership carries WRITE_DAC, so take ownership first, then re-run.");
        }

        /* Each count needs an administrator's action, so each ends the run with exit 1. */
        foreach (var line in TlsKeyFileAccessCountLines(tlsResult))
        {
            error.WriteLine(line);
        }

        if (exposed > 0 || tlsResult.OtherAccess > 0 || tlsResult.UntrustedOwner > 0 || refused > 0)
        {
            return 1;
        }

        /* The service re-asserts the store and config ACLs at every start; it only warns about a TLS key file, and a
           renewed certificate arrives with the folder's ACL. */
        output.WriteLine(tlsExamined == 0
            ? $"All {CountText.Plural(touched, "item")} secured. The service re-asserts these ACLs at every start."
            : touched == tlsExamined
                ? $"All {CountText.Plural(touched, "item")} secured. Re-run --harden-files after replacing a TLS key file."
                : $"All {CountText.Plural(touched, "item")} secured. The service re-asserts the ACLs of the {CountText.Plural(touched - tlsExamined, "item")} that {(touched - tlsExamined == 1 ? "is not a TLS key file" : "are not TLS key files")} at every start. Re-run --harden-files after replacing a TLS key file.");
        return 0;
    }

    /// <summary>
    /// Why <paramref name="target"/> must not be hardened by path: the first junction or symbolic link (any reparse
    /// point) on its path below <paramref name="configDirectory"/>, the target itself included, or a component that
    /// could not be checked for one; null when there is none (#4004 review). An ACL set by path
    /// follows every one of them, and the config's folder can let any local user create one, so
    /// <see cref="HardenFiles"/> refuses such a target rather than rewrite whatever it points at. A target outside that
    /// folder (the store's) is checked itself.
    /// </summary>
    internal static string? ReparsePointOnPath(string configDirectory, string target)
    {
        var root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(configDirectory));
        var path = Path.TrimEndingDirectorySeparator(Path.GetFullPath(target));
        var inside = IsBelow(root, path);

        for (var current = path; current is not null; current = Path.GetDirectoryName(current))
        {
            if (inside && current.Length <= root.Length)
            {
                break;
            }

            try
            {
                if ((File.GetAttributes(current) & FileAttributes.ReparsePoint) != 0)
                {
                    return $"{current} is a junction or symbolic link";
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                /* Fail closed: a path that cannot be checked is not known to be free of one. */
                return $"{current} could not be checked for a junction or symbolic link ({ex.Message})";
            }

            if (!inside)
            {
                break;
            }
        }

        return null;
    }

    /// <summary>Whether <paramref name="path"/> is strictly below <paramref name="directory"/>, a volume root included
    /// (<see cref="DarlingPathContainment.IsStrictlyBelow"/>, #4004 review, round 3).</summary>
    internal static bool IsBelow(string directory, string path) => DarlingPathContainment.IsStrictlyBelow(directory, path);

    /// <summary>The backups of the config file named <paramref name="configFileName"/> in <paramref name="directory"/>
    /// (#5649): the files that start with that file's own name plus <c>.bak-</c> (<c>prod.json.bak-x</c> for
    /// <c>prod.json</c>), which is what the config verbs write and what the service's start-up hardening takes, not the
    /// default config's backups. The directory listing's pattern only narrows the list; the ordinal name test decides.</summary>
    internal static IEnumerable<string> ConfigBackupFiles(string? directory, string configFileName) =>
        SafeEnumerate(directory, configFileName + DarlingConfigBackup.GlobSuffix)
            .Where(file => DarlingConfigBackup.IsBackupName(configFileName, Path.GetFileName(file)));

    /// <summary>Directory enumeration that treats an unreadable or missing folder as empty — this verb runs
    /// precisely when permissions are broken, so a throw here would defeat its purpose.</summary>
    private static IEnumerable<string> SafeEnumerate(string? directory, string pattern)
    {
        if (string.IsNullOrEmpty(directory) || !Directory.Exists(directory))
        {
            return Array.Empty<string>();
        }

        try
        {
            return Directory.EnumerateFiles(directory, pattern, DarlingConfigBackup.ListingOptions).ToList();
        }
        catch (Exception)
        {
            return Array.Empty<string>();
        }
    }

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

    /// <summary>
    /// PURE: what the not-elevated branch owes ONE plan. <paramref name="rulesFound"/> is the read-only probe's
    /// answer for this surface's wildcard — null when it could not answer — and is only ever consulted for a
    /// Remove, because only there does the answer change anything.
    ///
    /// <para><b>Why the Remove half is measured and the Open half is not.</b> An Open plan already knows the
    /// verb's whole job: the rule has to exist with these exact parameters, the enable command is idempotent
    /// (it removes its own DisplayName first), and a probe could at best say a rule with that name exists —
    /// not that its port, direction and RemoteAddress are the ones this config asks for. So the probe would buy
    /// nothing there and this keeps the pre-#2445 behaviour exactly. A Remove is the opposite: the desired
    /// state is the ABSENCE of a rule, absence is the overwhelmingly common case (every default loopback
    /// install), and the two things this branch has to decide — whether to print a command at all, and whether
    /// to report failure — are BOTH answered by "is one actually there". The alternative considered and
    /// rejected was gating on <c>Note is not null</c>, which is a proxy for "a rule might exist" and is wrong in
    /// both directions: it prints a sweep for a fail-closed surface that never had a rule, and stays silent
    /// about a plain-loopback surface holding a stale rule from an exposure someone turned off by hand — the
    /// exact state <see cref="FirewallRuleVerdict.LoopbackStaleRule"/> exists to name.</para>
    ///
    /// <para><b>Why a withheld sweep hands over nothing at all.</b> #2436 withholds
    /// <see cref="FirewallRulePlan.SweepOtherPorts"/> for a surface darling.json exposes on a run that could not
    /// read the control plane, because there the file's "switched off" may be years stale and the rule matching
    /// the wildcard may be the one the endpoint is being served on. Printing that sweep command would hand the
    /// operator, by copy and paste, the very outage the elevated path just declined to cause — and the operator
    /// pasting it has no way to see that it was declined. The plan's <see cref="FirewallRulePlan.Note"/> is
    /// printed above and says why; the remedy is a re-run with the store up, not a command.</para>
    /// </summary>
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

    /// <summary>
    /// PURE: whether a not-elevated run has to report failure — true only where an elevated shell really has
    /// work to do, which is what the exit code is supposed to mean.
    /// <para><see cref="FirewallHandoff.SweepCommandUnverified"/> deliberately does not count. A non-zero exit
    /// from this verb is a signal other things act on — <c>install-darling.ps1</c> prints a re-run banner on
    /// it — and turning "the probe did not answer" into that signal would report drift the run never saw.
    /// Under-reporting there is the safe direction: the running service probes the same rule on every start
    /// and WARNs a stale one by name (<see cref="DarlingFirewallCheck"/>), so an unmeasured rule is found
    /// within one service start, whereas a bogus failure teaches operators to ignore the banner.</para>
    /// </summary>
    public static bool NotElevatedRunHasWork(IEnumerable<FirewallHandoff> handoffs) =>
        handoffs.Any(h => h is FirewallHandoff.OpenCommand or FirewallHandoff.SweepCommand);

    /// <summary>
    /// Read-only "does ANY rule for this surface exist" for the not-elevated branch (#2445). True/false when the
    /// probe answered, null when it could not. Never writes anything and never throws except on cancellation.
    ///
    /// <para>It runs <see cref="DarlingFirewallCheck.BuildProbeCommand"/> — the probe the RUNNING service
    /// already uses, shaped to exit 0 whether or not a rule matches — against
    /// <see cref="DarlingFirewallCheck.SurfaceRuleWildcard"/>, which is the same wildcard the elevated sweep
    /// deletes by. That pairing is the point rather than convenience: a narrower question would report "nothing
    /// to do" about rules the sweep would still collect, and a wider one would offer a command covering rules
    /// this product does not own. Probe and remedy share the builders, so they cannot come to disagree.</para>
    ///
    /// <para>Affordable precisely HERE, in the one branch that by definition holds no privilege:
    /// <c>Get-NetFirewallRule</c> needs no elevation — reads succeed under a restricted token where writes
    /// return PermissionDenied — and this costs at most one bounded PowerShell round trip per surface, only on
    /// a path <c>install-darling.ps1</c> cannot take, since it refuses to run unelevated at all.</para>
    /// </summary>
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

    /// <summary>
    /// Creates or removes every scoped Darling firewall rule so the live firewall matches darling.json.
    /// Requires elevation (that is the entire point of the verb) and is idempotent — safe to re-run on every
    /// upgrade, which is exactly how install-darling.ps1 uses it. Returns 0 when the firewall ends up matching
    /// the config, 1 when it could not be made to.
    /// </summary>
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

    /// <summary>
    /// What <c>--configure-firewall</c> asks of the machine, as one seam (#9788): whether the shell is elevated,
    /// how a PowerShell command runs, and how the control plane's endpoint toggles are read. The verb runs
    /// through <see cref="Machine"/>. <c>Darling.Tests</c> passes a recording shell instead, so the verb's
    /// behaviour (which commands run, in which order, and what it prints and returns) is observable without an
    /// elevated Windows host, a live firewall or a store.
    /// </summary>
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

    /// <summary>
    /// BEST-EFFORT read of the control plane's effective endpoint toggles for <c>--configure-firewall</c> (#2414).
    /// Returns nulls plus a human reason on every failure and NEVER throws except on caller cancellation.
    ///
    /// <para><b>Why best-effort and not required.</b> Every other consumer of these values runs inside the
    /// service, where the store is a precondition. This verb is the opposite: install-darling.ps1 calls it while
    /// elevated, before the service has ever started, on a box where <c>config.config_service</c> does not exist
    /// yet — and it is correct there, because the store row is SEEDED from darling.json's ports, so at that moment
    /// the file IS the control plane's future answer. Refusing would fail every fresh networked install to close a
    /// window in which the file cannot be wrong.</para>
    ///
    /// <para><b>Why it must still say so.</b> The same fallback on a box whose port HAS been moved in the Viewer is
    /// the whole of #2414: a rule for a port nothing serves, recreated on every run of the verb that is supposed to
    /// fix it. So the reason travels back with the nulls and is printed, rather than being swallowed into a silent
    /// default. Bounded to <see cref="ServiceCommandDeadlines.CliStoreReadSeconds"/> because "the store is down"
    /// and "the store is slow" must not differ in how long an installer hangs — the same bound the command itself
    /// now carries, so the budget and the deadline cannot disagree about one wait.</para>
    /// </summary>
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

    /* ================================================================================================
       --backfill-rollups: the staged, disk-preflighted rollup backfill (#1759 Phase 2).

       Why an operator verb and not a startup step: the #1680 arming gate is ALL-OR-NOTHING, so a store
       with a year of raw has to materialize the WHOLE history before the first purge arms and reclaims
       anything. Peak disk comes BEFORE any relief. Running that automatically at service start, on the
       exact stores worst affected (one already down to ~150 GB free), is a plausible disk-exhaustion
       event -- so it is explicit, preflighted, and refuses with numbers rather than filling the volume.

       This verb's job ENDS AT COVERAGE. It never arms a retention policy: the arming gate already
       self-heals, checking coverage on every service start and releasing the held purges by itself once
       a rollup genuinely covers raw. Arming here would duplicate that decision in a second place, and
       the whole reason nothing has been lost on these stores is that exactly one thing decides it.
       ================================================================================================ */

    /// <summary>
    /// <c>--collapse-legacy-slices</c> (#1912): repair the Query Store rows collected before #1907, then
    /// re-materialize the rollups they fed.
    ///
    /// <para>Before #1907 the collector stored Query Store's FLUSHED and still-IN-MEMORY slice of one interval
    /// as two rows. They are ADDITIVE, so the read-side dedup — which keeps one row per key — reports a
    /// fraction of the interval's work, and the rollups materialized that fraction. #1907 made the choice
    /// deterministic; this makes it correct, for the rows it can still reach.</para>
    ///
    /// <para><b>Bounded on purpose, and the bound is raw retention.</b> Only rows still in the raw tier can be
    /// collapsed, so on a Darling store the repair reaches the last few days — which at upgrade time is the
    /// operator's most-looked-at recent history, and is why running it PROMPTLY after upgrading is what makes
    /// it worth anything. Everything older keeps its understated counts permanently: the daily tiers are kept
    /// indefinitely and cannot be rebuilt from raw that no longer exists. That residue is disclosed in the
    /// release notes rather than papered over, the same shape #1849 used for the inflated-rollup boundary.</para>
    ///
    /// <para><b>The refresh is CLAMPED to the rows actually collapsed, and that is a safety property rather
    /// than an optimization.</b> A refresh whose range lies entirely within DROPPED raw chunks DESTROYS the
    /// materialization there — with force and without, measured on PG 18.4 + TimescaleDB 2.28.1 and pinned by
    /// <c>QueryStoreSliceRepairLiveTests</c>. Aiming at a nominal "pre-fix period" instead of at the collapsed
    /// rows' own span would therefore blank the retained hourly tier and the indefinitely-kept daily below raw's
    /// floor, which is precisely the history #1759/#1793 forbid destroying. Collapsed rows are inside raw's
    /// extent by definition, so deriving the window from them cannot reach under it.</para>
    ///
    /// <para><b>Safe to re-run.</b> The pre-fix signature — two or more rows sharing the whole dedup key AND
    /// <c>collection_time</c> — cannot match a row collected since #1907, which emits at most one row per
    /// interval per cycle. A second run finds nothing and says so.</para>
    ///
    /// <para>Returns 0 when the repair completed or had nothing to do, 1 on a load/mode/credential error.</para>
    /// </summary>
    public static async Task<int> CollapseLegacySlicesAsync(
        string? configPath, bool dryRun, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);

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

        /* Windows is needed only for a MANAGED store's DPAPI credential (#6071). A bring-your-own store runs here. */
        if (ManagedStoreCredentialRefusal("--collapse-legacy-slices", OperatingSystem.IsWindows(), postgres.Managed) is { } platformRefusal)
        {
            error.WriteLine(platformRefusal);
            return 1;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to repair.");
            return 1;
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
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — Query Store slice repair (--collapse-legacy-slices)");
        output.WriteLine();

        QueryStoreSliceRepair.Survey survey;
        try
        {
            survey = await QueryStoreSliceRepair.SurveyAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not survey query_store_stats: {ex.Message}");
            return 1;
        }

        if (!survey.HasWork)
        {
            output.WriteLine("  Nothing to repair — no Query Store rows carry the pre-fix split-slice signature.");
            output.WriteLine();
            output.WriteLine("  That is the expected result on a store that has only ever run builds carrying the");
            output.WriteLine("  collection-side fix, and on any store where a previous run already repaired them.");
            return 0;
        }

        output.WriteLine($"  Split intervals found : {survey.SplitGroups:N0}");
        output.WriteLine($"  Rows involved         : {survey.SplitRows:N0}  (collapsing to {survey.SplitGroups:N0}, removing {survey.RowsRemoved:N0})");
        output.WriteLine($"  Collection-time span  : {survey.OldestUtc:yyyy-MM-dd HH:mm} .. {survey.NewestUtc:yyyy-MM-dd HH:mm} UTC");
        output.WriteLine();
        output.WriteLine("  Only rows still held in the raw tier can be repaired. Query Store history older than");
        output.WriteLine("  raw retention keeps its understated counts permanently — see the release notes.");
        output.WriteLine();

        if (dryRun)
        {
            output.WriteLine("  DRY RUN — nothing was changed.");
            return 0;
        }

        /* SLICED, not one call over the whole span. CollapseSliceAsync runs each slice in ONE
           transaction, and that transaction takes locks on the raw chunks it touches — which the compression
           policy also wants. Handing it the entire survey span would make one long transaction sitting across
           however much history the store keeps, which is exactly the lock-duration family that has bitten this
           repo before (#1564/#1567).

           Slice width is ADAPTIVE (#2105 round three): a day is the fast default, but on the field store
           that motivated this the FIRST day-wide stage aggregation blew through the 15-minute statement
           timeout — the operator watched it die at minute ~15 with the bare stream exception, three walls
           deep. A failed slice now halves the window and retries the SAME start (the shared
           QueryStoreBackfillState.AdaptiveSpan schedule the backfill worker uses, 24h base → 22.5m floor),
           a completed slice resets to full width, and only a slice that fails AT the floor gives up to the
           existing re-run message. Narrowing is announced so the operator sees progress, not a hang.

           The half-open upper bound includes the newest collapsed row — the survey reports that instant
           itself, not a bound past it — hence the final slice's one-second nudge. */
        long removed = 0;
        var sliceStart = survey.OldestUtc!.Value.Date;
        var spanStart = sliceStart;
        var collapseEnd = survey.NewestUtc!.Value.AddSeconds(1);
        var fullWidth = TimeSpan.FromDays(1);
        var consecutiveFailures = 0;
        var retriedAtWidth = false;

        while (sliceStart < collapseEnd)
        {
            var span = QueryStoreBackfillState.AdaptiveSpan(fullWidth, consecutiveFailures);
            var sliceEnd = sliceStart + span;
            if (sliceEnd > collapseEnd)
            {
                sliceEnd = collapseEnd;
            }

            /* The width the slice ACTUALLY covers — the final slice clamps to the range end, so the
               nominal AdaptiveSpan width can overstate it, and both the retry decision and the operator
               messages must speak in real terms (review catch). */
            var actualWidth = sliceEnd - sliceStart;

            try
            {
                var sliceRemoved = await QueryStoreSliceRepair.CollapseSliceAsync(
                    connection, sliceStart, sliceEnd, cancellationToken);
                removed += sliceRemoved;

                /* Per-slice progress (#2105 operator feedback): the run used to be SILENT between the
                   survey banner and DONE — on a big backlog that is an hour-plus of blank console that
                   reads as a hang, on the exact stores where trust in this verb is already bruised.
                   Percent is of the survey's own span, so it always ends at 100. */
                var pctDone = 100.0 * (sliceEnd - spanStart).Ticks / (collapseEnd - spanStart).Ticks;
                output.WriteLine($"  [OK] {sliceStart:yyyy-MM-dd HH:mm} +{actualWidth.TotalMinutes:F0}m — {sliceRemoved:N0} removed ({pctDone:F0}% of span, {removed:N0} total)");

                consecutiveFailures = 0;
                retriedAtWidth = false;
                sliceStart = sliceEnd;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var next = NextNarrowingFailureCount(fullWidth, consecutiveFailures, actualWidth);

                /* A slice already at/below the adaptive floor (usually the clamped final tail — nothing
                   says the leftover is ≥ the floor) can't be narrowed, but its likeliest failure is the
                   transient/connection kind the fresh-connection retry exists for — so it earns ONE
                   same-width retry before the give-up (review catch: giving up on the tail's first
                   failure silently exempted the run's usual last slice from the retry mechanism). */
                var sameWidthRetry = next is null && !retriedAtWidth;

                if (next is int || sameWidthRetry)
                {
                    /* The statement-timeout failure this loop exists to survive surfaces as a broken
                       STREAM, not a clean server-side cancel — the connection underneath is very likely
                       dead, and retrying on it would fail instantly through every halving step (review
                       catch). Cycle it: close is safe on a broken connection, and reopen draws a fresh
                       physical connection. Session state doesn't matter — the slice's SET LOCAL and
                       per-command timeouts are transaction/command scoped. A failed REOPEN degrades to
                       the same clean idempotent-rerun message as every other failure here, never an
                       unhandled crash (review catch — this verb has no caller safety net). */
                    try
                    {
                        await connection.CloseAsync();
                        await connection.OpenAsync(cancellationToken);
                    }
                    catch (Exception reopenEx) when (reopenEx is not OperationCanceledException)
                    {
                        error.WriteLine(Inv($"  The collapse failed after {CountText.Plural(removed, "row")}; the slice at {sliceStart:yyyy-MM-dd HH:mm} failed ({FirstLineOf(ex.Message)}) and the store connection could not be reopened: {FirstLineOf(reopenEx.Message)}"));
                        error.WriteLine("  Slices already committed are safe. Re-run to continue — the repair is idempotent.");
                        return 1;
                    }

                    if (next is int narrowerFailures)
                    {
                        consecutiveFailures = narrowerFailures;
                        retriedAtWidth = false;
                        var narrower = QueryStoreBackfillState.AdaptiveSpan(fullWidth, narrowerFailures);
                        output.WriteLine($"  [RETRY] slice {sliceStart:yyyy-MM-dd HH:mm} +{actualWidth.TotalMinutes:F0}m failed ({FirstLineOf(ex.Message)}); narrowing to {narrower.TotalMinutes:F0}m and retrying.");
                    }
                    else
                    {
                        retriedAtWidth = true;
                        output.WriteLine($"  [RETRY] slice {sliceStart:yyyy-MM-dd HH:mm} +{actualWidth.TotalMinutes:F0}m failed ({FirstLineOf(ex.Message)}); already at the narrowest width — retrying once on a fresh connection.");
                    }

                    continue;
                }

                /* Narrowing exhausted AND the same-width retry spent — this range cannot be repaired
                   unattended. Each slice is its own transaction, so earlier slices are already committed
                   and are not lost — and the collapse is idempotent, so re-running picks up where this
                   stopped. */
                error.WriteLine(Inv($"  The collapse failed after {CountText.Plural(removed, "row")}; the failing {actualWidth.TotalMinutes:F0}m slice at {sliceStart:yyyy-MM-dd HH:mm} was rolled back: {ex.Message}"));
                error.WriteLine("  Slices already committed are safe. Re-run to continue — the repair is idempotent.");
                return 1;
            }
        }

        output.WriteLine($"  Collapsed. Rows removed: {removed:N0}");
        output.WriteLine();

        /* Re-materialize every rollup fed by query_store_stats, in the dependency order RollupBackfill.Targets
           already carries — a rollup refreshed before its source materializes nothing, reports success, and
           consumes the invalidations that covered the range. The window is the collapsed rows' own span,
           widened to whole buckets so a partially-covered bucket is recomputed rather than left half-old. */
        var freeze = await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, DateTime.UtcNow, cancellationToken);
        var affected = QueryStoreSliceRepairRefreshTargets(freeze);
        if (RollupBackfill.FrozenLegacyQueryStoreHourlySkipLine(freeze) is string sliceSkip)
        {
            output.WriteLine($"  [SKIP] {sliceSkip}");
        }

        /* ONE disclosure for the whole run, so a pre-2.21 store's missing `options` parameter is reported once
           rather than per rollup — and reported at all, which is the point of it being required (#1797). */
        var disclosure = new RefreshDisclosure(message => output.WriteLine($"  [NOTE] {message}"));

        var refreshed = 0;
        var floorSkipped = 0;
        foreach (var target in affected)
        {
            var from = Floor(survey.OldestUtc!.Value, target.BucketWidth);
            var to = Floor(survey.NewestUtc!.Value, target.BucketWidth) + target.BucketWidth;

            try
            {
                var repair = await RollupBackfill.RepairResultAsync(connection, target.View, from, to, disclosure, cancellationToken);
                if (repair.SkippedBelowFloor is DateTime skippedFloor)
                {
                    /* #10692: the rollup's refresh floor left the whole range out, so nothing was re-materialized. It is not a failure to
                       retry: a re-run clamps the same way. */
                    floorSkipped++;
                    output.WriteLine(RepairSkipLine(target.View, from, to, skippedFloor, PartialDayReason(repair)));
                    continue;
                }

                refreshed++;
                output.WriteLine(RepairOkLine(target.View, from, to, repair.RefreshedFrom, repair.LeftAloneDays));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"  [FAIL] {target.View}: {ex.Message}");
            }
        }

        output.WriteLine();
        output.WriteLine(refreshed + floorSkipped == affected.Count
            ? $"  DONE — {CountText.Plural(removed, "row")} collapsed, {CountText.Plural(refreshed, "rollup")} re-materialized" + (floorSkipped > 0 ? $", {CountText.Plural(floorSkipped, "rollup")} skipped below the refresh floor." : ".")
            : $"  PARTIAL — {CountText.Plural(removed, "row")} collapsed, {refreshed} of {CountText.Plural(affected.Count, "rollup")} re-materialized" + (floorSkipped > 0 ? $", {CountText.Plural(floorSkipped, "rollup")} skipped below the refresh floor" : "") + ". The collapse itself is committed; re-run to retry the rollups.");

        return 0;
    }

    /// <summary>The slice repair's line for a rollup the refresh floor left out entirely (#10692). The reason names what the view holds
    /// below its floor: the corrected daily holds days copied from the legacy daily, and the interval daily and the day-grain daily hold days
    /// their source's retention has dropped or is about to drop. A floor of <see cref="DateTime.MaxValue"/> is a source that holds no
    /// row, which is said as that and not as a date. <paramref name="partialDayReason"/> is the skip's own reason when the range was only
    /// the partial day (<see cref="PartialDayReason"/>, #10809), and replaces the floor's reason, which is not what
    /// stopped the refresh. A floor on an hour (the corrected hourly's) prints with its hour.</summary>
    internal static string RepairSkipLine(string view, DateTime from, DateTime to, DateTime floor, string? partialDayReason = null)
    {
        var span = $"{from:yyyy-MM-dd HH:mm} .. {to:yyyy-MM-dd HH:mm} UTC";
        if (partialDayReason is not null)
        {
            return $"  [SKIP] {view}: not re-materialized. {span}: {partialDayReason}.";
        }

        if (floor == DateTime.MaxValue)
        {
            return $"  [SKIP] {view}: not re-materialized. {span}: its source holds no rows, so a refresh would delete the rows it holds.";
        }

        var holds = string.Equals(view, TimescaleSupport.QueryStoreStatsCorrectedDailyView, StringComparison.Ordinal)
            ? "it holds the days copied from the legacy daily and the days its source's retention drops, and a refresh would delete them"
            : "its source's retention has dropped or is about to drop the hours behind its days, and a refresh would delete them";
        return $"  [SKIP] {view}: not re-materialized. {span} lies below this rollup's refresh floor of {FloorText(floor)}, where {holds}.";
    }

    /// <summary>The slice repair's line for a rollup that was re-materialized (#10692): the bounds the refresh ran over. When the refresh
    /// floor moved the start up, <paramref name="refreshedFrom"/> is that start and the line says the part below it was left as it is.
    /// <paramref name="leftAloneDays"/> (#10809) are the days of the window a day-grain split left as they were, because the interval daily
    /// holds them in part. They are named after the bounds, so the line does not claim a day that was not rebuilt.</summary>
    internal static string RepairOkLine(string view, DateTime from, DateTime to, DateTime? refreshedFrom, IReadOnlyList<DateTime>? leftAloneDays = null)
    {
        var start = refreshedFrom is DateTime clamped && clamped > from ? clamped : from;
        var line = $"  [OK]   {view}: re-materialized {start:yyyy-MM-dd HH:mm} .. {to:yyyy-MM-dd HH:mm} UTC";
        if (start > from)
        {
            line += $" ({from:yyyy-MM-dd HH:mm} .. {start:yyyy-MM-dd HH:mm} UTC lies below its refresh floor and was left as it is)";
        }

        var inside = (leftAloneDays ?? Array.Empty<DateTime>()).Where(day => day >= start && day < to).OrderBy(day => day).ToList();
        return inside.Count > 0
            ? line + $" (left as it was: {string.Join(", ", inside.Select(day => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)))})"
            : line;
    }

    /// <summary>The skip's own cause when the range was only the partial day the interval daily holds in part (#10809), which
    /// <see cref="RefreshResult.SkipReason"/> says, and null when the cause is the refresh floor, which the caller words per view and per
    /// hour. The skip's floor is the day after the partial day, so naming it as a refresh floor blames the wrong thing.</summary>
    internal static string? PartialDayReason(RefreshResult skipped)
        => skipped.SkippedBelowFloor is DateTime floor && !string.Equals(skipped.SkipReason, RollupBackfill.FloorSkipReason(floor), StringComparison.Ordinal)
            ? skipped.SkipReason
            : null;

    /// <summary>The reason a skipped <c>--backfill-rollups</c> slice adds to the short-cause list (#10809 review): the partial day, or the
    /// refresh floor worded through <see cref="FloorReason"/>, so the SHORT line names an hourly floor's hour the way the slice line does.</summary>
    internal static string SliceSkipReason(RefreshResult slice)
        => PartialDayReason(slice) ?? FloorReason(slice.SkippedBelowFloor!.Value);

    /// <summary>A refresh floor as text: the day for a midnight, which every daily's floor is, and the day with its hour for the corrected
    /// hourly's floor, which is the interval hourly's oldest bucket and can fall on any hour (#10809).</summary>
    internal static string FloorText(DateTime floor)
        => floor.ToString(floor.TimeOfDay == TimeSpan.Zero ? "yyyy-MM-dd" : "yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);

    /// <summary>The reason text for a skip at the refresh floor: <see cref="RollupBackfill.FloorSkipReason"/>, with an hourly floor's hour.</summary>
    internal static string FloorReason(DateTime floor)
        => floor == DateTime.MaxValue ? RollupBackfill.FloorSkipReason(floor) : "it lies below its refresh floor of " + FloorText(floor);

    /// <summary>The <c>--backfill-rollups</c> slice line's skip text (#10692), with no date for a source that holds no rows. A skip that was
    /// only the partial day says so through <paramref name="partialDayReason"/> (#10809).</summary>
    internal static string SliceSkipText(DateTime floor, string? partialDayReason = null)
        => partialDayReason is not null
            ? $", skipped: {partialDayReason}"
            : floor == DateTime.MaxValue
                ? ", skipped: its source holds no rows"
                : $", skipped: below this rollup's refresh floor of {FloorText(floor)}";

    /// <summary>The <c>--backfill-rollups</c> line for the forced whole-range refresh the floor left out entirely (#10720): it says the
    /// refresh was skipped and why, so the shortfall that follows is not read as a refresh that ran and reached nothing.</summary>
    internal static string EscalationSkipLine(string view, DateTime floor, string? partialDayReason = null)
        => $"    {view}: the forced refresh did not run, {partialDayReason ?? FloorReason(floor)}.";

    /// <summary>Why a <c>--backfill-rollups</c> rollup is still short after its slices (#10809). A failed slice is named first. Slices the
    /// refresh floor skipped are counted apart from the batch cap, with the reason each gave, because a skipped slice added no coverage
    /// and a re-run skips it the same way. Only when no slice was skipped is the silent batch cap the suspect.</summary>
    internal static string SliceShortCause(bool sliceFailed, long slicesRun, int floorSkippedSlices, IReadOnlyList<string> skipReasons)
    {
        if (sliceFailed)
        {
            return " (a slice failed above).";
        }

        if (floorSkippedSlices > 0)
        {
            var text = $" ({floorSkippedSlices:N0} of {slicesRun:N0} slices were skipped, {string.Join(" and ", skipReasons)}, so they added no coverage, and a re-run skips them the same way)";
            return floorSkippedSlices < slicesRun
                ? text + ". The other slices reported success, and a refresh that stops on its internal batch cap is silent to the client."
                : text + ".";
        }

        return " even though every slice reported success: a refresh that stops on its internal batch cap is silent to the client. Re-run to continue.";
    }

    /// <summary>The rollups the Query Store slice repair re-materializes after its collapse: those fed by query_store_stats, in
    /// <see cref="RollupBackfill.Targets"/>' dependency order, without the frozen legacy hourly on a frozen store
    /// (<see cref="RollupBackfill.TargetsFor"/>).</summary>
    internal static List<RollupBackfillTarget> QueryStoreSliceRepairRefreshTargets(LegacyQueryStoreFreeze freeze)
        => RollupBackfill.TargetsFor(freeze)
            .Where(t => string.Equals(t.RawTable, QueryStoreSliceRepair.Table, StringComparison.Ordinal))
            .ToList();

    /// <summary>The rollups <c>--backfill-rollups</c> plans, without the frozen legacy Query Store hourly on a frozen store
    /// (<see cref="RollupBackfill.TargetsFor"/>).</summary>
    internal static IReadOnlyList<RollupBackfillTarget> BackfillRollupsTargets(LegacyQueryStoreFreeze freeze)
        => RollupBackfill.TargetsFor(freeze);

    /// <summary>Floors an instant to its bucket, so a refresh window covers whole buckets on both edges.</summary>
    private static DateTime Floor(DateTime value, TimeSpan bucket)
        => bucket <= TimeSpan.Zero ? value : new DateTime(value.Ticks - (value.Ticks % bucket.Ticks), value.Kind);

    /// <summary>
    /// The collapse loop's narrowing decision, pure so it pins without a live timeout: the smallest
    /// failure count whose <see cref="QueryStoreBackfillState.AdaptiveSpan"/> width actually narrows a
    /// slice that COVERED <paramref name="actualWidth"/> (a clamped final slice can be narrower than
    /// several nominal halving steps, and re-running an identical window just re-hits the same wall), or
    /// null when no step can — the slice already sits at/below the adaptive floor, where the caller's
    /// one same-width fresh-connection retry is the only move left.
    /// </summary>
    internal static int? NextNarrowingFailureCount(TimeSpan fullWidth, int consecutiveFailures, TimeSpan actualWidth)
    {
        var next = consecutiveFailures + 1;
        var narrower = QueryStoreBackfillState.AdaptiveSpan(fullWidth, next);
        while (narrower >= actualWidth)
        {
            var evenNarrower = QueryStoreBackfillState.AdaptiveSpan(fullWidth, next + 1);
            if (evenNarrower >= narrower)
            {
                return null;
            }

            next++;
            narrower = evenNarrower;
        }

        return next;
    }

    /// <summary>An exception message's first line, CR-trimmed — one-line operator output must stay one line.</summary>
    private static string FirstLineOf(string message)
        => message.Split('\n')[0].TrimEnd('\r');

    /// <summary>How <c>--recompress-plan-dim</c> handles the closing VACUUM FULL (#2076).</summary>
    public enum RecompressVacuumMode
    {
        /// <summary>Compact after a CONVERGED, zero-failure conversion — the default, because the moment of
        /// convergence is the moment of maximum bloat, and shipping the saving only as internal free space
        /// leaves operators wondering why df never moved.</summary>
        Auto,

        /// <summary>Compact even when there is nothing left to convert (<c>--vacuum-full</c>) — for a store
        /// converted by an earlier run/build whose file still sits at its high-water mark.</summary>
        Force,

        /// <summary>Never compact (<c>--no-vacuum-full</c>) — for operators who want the exclusive-lock
        /// window scheduled separately. The conversion's saving stays internal until they take it.</summary>
        Skip,
    }

    /// <summary>
    /// Parses the verb's trailing arguments. PURE so the flag grammar pins: <c>--dry-run</c>,
    /// <c>--vacuum-full</c>, <c>--no-vacuum-full</c> in any order, at most one bare argument (the config
    /// path). Unknown flags are NOT config paths — refusing beats silently treating a typo as a file.
    /// </summary>
    public static (string? ConfigPath, bool DryRun, RecompressVacuumMode Mode, long? FreeBytes, string? Error) ParseRecompressArgs(
        ReadOnlySpan<string> rest)
    {
        string? configPath = null;
        var dryRun = false;
        var mode = RecompressVacuumMode.Auto;
        long? freeBytes = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--dry-run", StringComparison.OrdinalIgnoreCase))
            {
                dryRun = true;
            }
            else if (string.Equals(arg, "--vacuum-full", StringComparison.OrdinalIgnoreCase))
            {
                mode = RecompressVacuumMode.Force;
            }
            else if (string.Equals(arg, "--no-vacuum-full", StringComparison.OrdinalIgnoreCase))
            {
                mode = RecompressVacuumMode.Skip;
            }
            else if (string.Equals(arg, FreeSpaceOption, StringComparison.OrdinalIgnoreCase))
            {
                if (TakeFreeSpaceOption(rest, ref i, ref freeBytes) is { } freeSpaceError)
                {
                    return (null, false, RecompressVacuumMode.Auto, null, freeSpaceError);
                }
            }
            else if (arg.StartsWith("--", StringComparison.Ordinal))
            {
                return (null, false, RecompressVacuumMode.Auto, null, $"unknown option '{arg}' for --recompress-plan-dim");
            }
            else
            {
                configPath = arg;
            }
        }

        // --free-space only feeds the closing VACUUM FULL's disk check, which --no-vacuum-full skips (#6791).
        if (freeBytes is not null && mode == RecompressVacuumMode.Skip)
        {
            return (null, false, RecompressVacuumMode.Auto, null,
                "--free-space has no effect with --no-vacuum-full: it only feeds the free-disk check before the closing VACUUM FULL, which --no-vacuum-full skips");
        }

        return (configPath, dryRun, mode, freeBytes, null);
    }

    /// <summary>
    /// Parses <c>--backfill-rollups</c>'s trailing arguments: <c>--dry-run</c>, <c>--free-space &lt;size&gt;</c> and at
    /// most one bare argument (the config path), in any order. Unknown <c>--</c> options are refused: before
    /// <c>--free-space</c> existed a typo here was read as the config path, and now it would swallow the size too.
    /// </summary>
    public static (string? ConfigPath, bool DryRun, long? FreeBytes, string? Error) ParseBackfillArgs(
        ReadOnlySpan<string> rest)
    {
        string? configPath = null;
        var dryRun = false;
        long? freeBytes = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--dry-run", StringComparison.OrdinalIgnoreCase))
            {
                dryRun = true;
            }
            else if (string.Equals(arg, FreeSpaceOption, StringComparison.OrdinalIgnoreCase))
            {
                if (TakeFreeSpaceOption(rest, ref i, ref freeBytes) is { } freeSpaceError)
                {
                    return (null, false, null, freeSpaceError);
                }
            }
            else if (arg.StartsWith("--", StringComparison.Ordinal))
            {
                return (null, false, null, $"unknown option '{arg}' for --backfill-rollups");
            }
            else
            {
                configPath = arg;
            }
        }

        return (configPath, dryRun, freeBytes, null);
    }

    /// <summary>The option that hands a store verb the free space the operator checked on the store host (#6791).</summary>
    private const string FreeSpaceOption = "--free-space";

    /// <summary>
    /// Reads the value after <c>--free-space</c> at <paramref name="index"/>, moving the index onto the value.
    /// Returns the refusal text, or null when the size was taken.
    /// </summary>
    private static string? TakeFreeSpaceOption(ReadOnlySpan<string> rest, ref int index, ref long? freeBytes)
    {
        if (freeBytes is not null)
        {
            return "--free-space was given more than once. Pass it one time, with the free space of the store's data volume.";
        }

        if (index + 1 >= rest.Length || rest[index + 1].StartsWith("--", StringComparison.Ordinal))
        {
            return "--free-space needs a size after it, for example --free-space 41G.";
        }

        index++;
        var (bytes, error) = ParseFreeSpaceSize(rest[index]);
        if (error is not null)
        {
            return error;
        }

        freeBytes = bytes;
        return null;
    }

    /// <summary>
    /// Parses a <c>--free-space</c> size: a whole number of bytes, or a number followed by K, M, G or T, optionally
    /// followed by B or iB, in any case. All units are 1024-based, the way <c>df -h</c> prints them, so the
    /// <c>41G</c> that <c>df -h</c> shows is accepted as written. Zero and negative sizes are refused: a store with
    /// no free space is a refusal the verb reaches by comparing, not a value to type in.
    /// </summary>
    public static (long? Bytes, string? Error) ParseFreeSpaceSize(string? text)
    {
        var unreadable = $"--free-space could not read '{text}' as a size. Use a number of bytes, or a number with K, M, G or T, for example 41G or 512M.";
        var match = FreeSpaceSizePattern.Match(text ?? string.Empty);
        if (!match.Success
            || !double.TryParse(match.Groups["number"].Value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
            || double.IsNaN(number) || double.IsInfinity(number))
        {
            return (null, unreadable);
        }

        var scale = match.Groups["unit"].Value.ToUpperInvariant() switch
        {
            "K" => 1024d,
            "M" => 1024d * 1024,
            "G" => 1024d * 1024 * 1024,
            "T" => 1024d * 1024 * 1024 * 1024,
            _ => 1d,
        };

        var bytes = number * scale;
        if (bytes < 1)
        {
            return (null, $"--free-space must be more than zero; '{text}' is not. Pass the free space you checked on the store's data volume, for example 41G.");
        }

        if (bytes >= long.MaxValue)
        {
            return (null, $"--free-space '{text}' is larger than any volume. Pass the free space you checked on the store's data volume, for example 41G.");
        }

        return ((long)bytes, null);
    }

    private static readonly System.Text.RegularExpressions.Regex FreeSpaceSizePattern = new(
        @"^\s*(?<number>-?\d+(?:\.\d+)?)\s*(?:(?<unit>[KMGTkmgt])(?:[iI]?[bB])?|[bB])?\s*$",
        System.Text.RegularExpressions.RegexOptions.CultureInvariant | System.Text.RegularExpressions.RegexOptions.NonBacktracking);

    /// <summary>
    /// #2171: whether the store's plan_xml_compression setting is 'none' — the mode where the live
    /// writer stores plans as plain text and recompression would fight it forever. Reads defensively:
    /// the column arrives at V62, and the verb must keep working against the older stores it exists
    /// to convert, so a missing column (42703) is "no mode to conflict with". Public-for-tests via
    /// the live suite; the verb is its only production caller.
    /// </summary>
    internal static async Task<bool> StoreIsSetToPlainTextPlansAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            await using var codec = new NpgsqlCommand(
                "SELECT plan_xml_compression FROM config_service WHERE id = 1", connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            };

            return await codec.ExecuteScalarAsync(cancellationToken) is string mode
                && string.Equals(mode.Trim(), "none", StringComparison.OrdinalIgnoreCase);
        }
        catch (PostgresException ex) when (ex.SqlState == "42703")
        {
            /* Pre-V62 store: no column, no mode to conflict with — proceed. */
            return false;
        }
    }

    /// <summary>
    /// <c>--recompress-plan-dim</c> (#2076): convert the plan dimension's pre-V54 text rows to the gzip form
    /// V54's write path produces (#2069), in bounded batches, while the service keeps running.
    ///
    /// <para><b>Why a verb.</b> V54 left old rows to convert by GC attrition, but the dimension GC retires a
    /// row only when its digest stops being re-seen — a STABLE plan's text row never ages out, so the tail
    /// never converts on its own. Rewriting the store's largest table runs when a person decides it should
    /// (the <c>--collapse-legacy-slices</c> rationale), with <c>--dry-run</c> measuring the real ratio on
    /// this store's own content first.</para>
    ///
    /// <para><b>No outage.</b> Each 1,000-row batch is one transaction against rows the collectors only ever
    /// touch via <c>ON CONFLICT ... SET last_seen</c>; the service stays up, collection keeps running, and an
    /// interrupted run resumes from wherever it stopped (the fetch predicate IS the resume point). Every
    /// row's gzip bytes are round-trip verified before its text is nulled — a row that fails keeps its text
    /// and is counted, never converted blind.</para>
    ///
    /// <para><b>Disclosed limit.</b> Converts live content; does not shrink the file — PostgreSQL returns old
    /// row versions as reusable space INSIDE the relation, so the observable outcome is the dimension's
    /// growth flatlining. Handing space back to the volume is a separate one-time VACUUM FULL/repack.</para>
    ///
    /// <para>Returns 0 when the conversion completed (or had nothing to do), 1 on a load/mode/credential
    /// error or when any row failed round-trip verification (those rows keep their text; re-run after
    /// investigating).</para>
    /// </summary>
    public static async Task<int> RecompressPlanDimAsync(
        string? configPath, bool dryRun, RecompressVacuumMode vacuumMode, TextWriter output, TextWriter error,
        CancellationToken cancellationToken, long? freeSpaceBytes = null)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);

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

        /* Windows is needed only for a MANAGED store's DPAPI credential (#6071). A bring-your-own store runs here. */
        if (ManagedStoreCredentialRefusal("--recompress-plan-dim", OperatingSystem.IsWindows(), postgres.Managed) is { } platformRefusal)
        {
            error.WriteLine(platformRefusal);
            return 1;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to convert.");
            return 1;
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
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — plan-dimension recompression (--recompress-plan-dim)");
        output.WriteLine();

        /* #2171: a store configured plan_xml_compression = 'none' WANTS text rows — the operator chose
           direct-SQL readability, and this verb would convert exactly the rows the live writer keeps
           producing, the two fighting forever. Refuse with the way out rather than silently churning. */
        bool plainTextPlans;
        try
        {
            plainTextPlans = await StoreIsSetToPlainTextPlansAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #2874: the only store call in this verb with no handler, and the one whose failure was
               therefore an unhandled CONSOLE STACK TRACE rather than a message — Program.cs's verb
               dispatch has no try/catch of its own, so anything escaping here escapes the process.
               StoreIsSetToPlainTextPlansAsync catches exactly one thing, SQLSTATE 42703 for the pre-V62
               store it exists to convert; a command deadline is an NpgsqlException wrapping a
               TimeoutException, which is neither that nor any PostgresException, so it walked straight
               out. A deadline on its own would have changed only how long the trace took to appear. */
            error.WriteLine($"Could not read the store's plan_xml_compression setting: {ex.Message}");
            return 1;
        }

        if (plainTextPlans)
        {
            error.WriteLine(
                "This store is configured plan_xml_compression = 'none' (plans deliberately stored as " +
                "plain text for direct-SQL consumers, #2171). Recompressing would convert rows the live " +
                "writer keeps producing as text - the two would fight forever. If you want gzip storage " +
                "back, set plan_xml_compression = 'gzip' in the store's service settings first, then " +
                "re-run this verb.");
            return 1;
        }

        PlanDimRecompression.Survey survey;
        try
        {
            survey = await PlanDimRecompression.SurveyAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not survey query_plan_dim: {ex.Message}");
            return 1;
        }

        output.WriteLine(Inv($"  {CountText.Plural(survey.Pending, "text row")} to convert; {survey.Converted:N0} already gzip; {survey.Total:N0} total."));
        output.WriteLine(Inv($"  Relation size (table + TOAST + indexes): {survey.RelationBytes / (1024.0 * 1024 * 1024):N1} GB."));
        output.WriteLine("  This verb covers collect.query_plan_dim only. Plan content stored since V362 lives in collect.plan_content,");
        output.WriteLine("  already gzip, and is not touched.");
        output.WriteLine();

        if (survey.Total == 0)
        {
            output.WriteLine("  collect.query_plan_dim is empty (its content has aged out or moved to collect.plan_content), so there is nothing to recompress.");
            output.WriteLine();
        }

        if (!survey.HasWork)
        {
            output.WriteLine("  Nothing to convert — every dimension row already carries gzip content.");
            output.WriteLine("  That is the expected end state: V54 writes gzip, and this verb (or GC attrition)");
            output.WriteLine("  has already converted whatever text rows existed.");

            if (vacuumMode == RecompressVacuumMode.Force)
            {
                /* The dry run shows the same free-disk check the real compaction ends with (#6791): there is no
                   conversion to project, so the estimate is the one the real run uses. */
                return dryRun
                    ? await PreviewCompactionAsync(connection, freeSpaceBytes, null, conversionWouldRun: false, output, error, cancellationToken)
                    : await CompactPlanDimAsync(connection, freeSpaceBytes, output, error, cancellationToken);
            }

            output.WriteLine("  (Pass --vacuum-full to compact a previously-converted store whose file still");
            output.WriteLine("  sits at its pre-conversion high-water mark.)");
            return 0;
        }

        if (dryRun)
        {
            PlanDimRecompression.Result sample;
            try
            {
                sample = await PlanDimRecompression.SampleAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"Could not sample query_plan_dim: {ex.Message}");
                return 1;
            }

            if (sample.Rows == 0)
            {
                output.WriteLine("  DRY RUN — the sample fetch returned no rows; nothing further to report.");
                return 0;
            }

            var ratio = sample.GzipBytes == 0 ? 0 : (double)sample.TextBytes / sample.GzipBytes;
            var avgGzip = sample.GzipBytes / (double)sample.Rows;
            var projected = survey.Pending * avgGzip;
            output.WriteLine(Inv($"  DRY RUN — sampled {CountText.Plural(sample.Rows, "pending row")}, compressed in memory, wrote nothing:"));
            output.WriteLine(Inv($"    measured ratio: {ratio:N1}x (raw text -> gzip), average {avgGzip / 1024.0:N1} KB per plan"));
            output.WriteLine(Inv($"    projected gzip content for all {survey.Pending:N0} pending rows: ~{projected / (1024.0 * 1024 * 1024):N1} GB"));
            output.WriteLine();
            output.WriteLine("  The real run converts in 1,000-row batches (one transaction each) while the service");
            output.WriteLine("  runs; it is safe to interrupt and re-run. When the conversion CONVERGES it ends with");
            output.WriteLine("  VACUUM FULL, which rewrites the dimension to its live content and returns the freed");
            output.WriteLine("  space to the volume — that step takes an EXCLUSIVE lock and is preflighted against");
            output.WriteLine("  free disk. Size the lock window by your dimension: measured ~46 minutes on a 174 GB");
            output.WriteLine("  dimension (7.1M plans), during which collection freshness DEGRADES and recovers within");
            output.WriteLine("  minutes after. --no-vacuum-full skips it to schedule that window separately.");

            if (vacuumMode == RecompressVacuumMode.Skip)
            {
                return 0;
            }

            /* The real run would end with the compaction, so the dry run shows its free-disk check (#6791). The
               estimate is what the compacted dimension will be AFTER conversion: heap + indexes + every row at the
               sampled gzip size. The stored estimate cannot be used here: before any row is converted its gzip
               term is 0 or far too small. */
            long heapAndIndexes;
            try
            {
                heapAndIndexes = await PlanDimRecompression.HeapAndIndexBytesAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"  Could not estimate the compacted size: {ex.Message}");
                return 1;
            }

            output.WriteLine();
            output.WriteLine(Inv($"  Closing VACUUM FULL, previewed (estimate = heap + indexes + {survey.Total:N0} rows x the sampled average gzip size):"));
            return await PreviewCompactionAsync(
                connection, freeSpaceBytes,
                PlanDimRecompression.ProjectCompactedBytes(heapAndIndexes, survey.Total, avgGzip),
                conversionWouldRun: true, output, error, cancellationToken);
        }

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        var pending = survey.Pending;
        long lastNarrated = 0;
        PlanDimRecompression.Result result;
        try
        {
            result = await PlanDimRecompression.ConvertAsync(
                connection,
                running =>
                {
                    /* Narrate every ~25k rows: enough to prove liveness on a multi-hour run without
                       scrolling the console into noise. */
                    if (running.Rows - lastNarrated < 25_000)
                    {
                        return;
                    }

                    lastNarrated = running.Rows;
                    var pct = pending == 0 ? 100 : running.Rows * 100.0 / pending;
                    var rate = running.Rows / Math.Max(stopwatch.Elapsed.TotalSeconds, 1);
                    var etaSeconds = rate <= 0 ? 0 : (pending - running.Rows) / rate;
                    output.WriteLine(
                        Inv($"  {running.Rows:N0} / {pending:N0} ({pct:N1}%) — ") +
                        Inv($"{running.TextBytes / (1024.0 * 1024 * 1024):N1} GB text -> {running.GzipBytes / (1024.0 * 1024 * 1024):N1} GB gzip — ") +
                        Inv($"~{TimeSpan.FromSeconds(etaSeconds):hh\\:mm\\:ss} remaining"));
                },
                cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Conversion failed mid-run: {ex.Message}");
            error.WriteLine("Committed batches are converted; re-running resumes from the remainder.");
            return 1;
        }

        PlanDimRecompression.Survey after;
        try
        {
            after = await PlanDimRecompression.SurveyAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Post-run survey failed: {ex.Message}");
            after = default;
        }

        var finalRatio = result.GzipBytes == 0 ? 0 : (double)result.TextBytes / result.GzipBytes;
        output.WriteLine();
        output.WriteLine(Inv($"  DONE in {stopwatch.Elapsed:hh\\:mm\\:ss} — {CountText.Plural(result.Rows, "row")} converted, ") +
            Inv($"{result.TextBytes / (1024.0 * 1024 * 1024):N1} GB text -> {result.GzipBytes / (1024.0 * 1024 * 1024):N1} GB gzip ({finalRatio:N1}x)."));
        if (after.Total > 0)
        {
            output.WriteLine(Inv($"  Remaining text rows: {after.Pending:N0} (new sightings during the run convert on the next pass)."));
        }

        if (result.VerifyFailures > 0)
        {
            error.WriteLine(Inv($"  [WARN] {CountText.Plural(result.VerifyFailures, "row")} FAILED round-trip verification and kept {(result.VerifyFailures == 1 ? "its" : "their")} text unchanged."));
            error.WriteLine("  Investigate before re-running; those rows are readable exactly as before.");
            error.WriteLine("  VACUUM FULL was skipped — compaction can wait until the conversion is clean.");
            return 1;
        }

        if (vacuumMode == RecompressVacuumMode.Skip)
        {
            output.WriteLine("  --no-vacuum-full: the freed space stays INTERNAL to the relation (growth is flat,");
            output.WriteLine("  but the file keeps its high-water mark). Re-run with --vacuum-full to compact later.");
            return 0;
        }

        if (after.Total > 0 && after.Pending > 0)
        {
            output.WriteLine(Inv($"  {CountText.Plural(after.Pending, "row")} arrived mid-run and {(after.Pending == 1 ? "is" : "are")} still text — re-run to convert {(after.Pending == 1 ? "it" : "them")};"));
            output.WriteLine("  compaction will run when the conversion converges.");
            return 0;
        }

        return await CompactPlanDimAsync(connection, freeSpaceBytes, output, error, cancellationToken);
    }

    /// <summary>Formats an interpolated line with the invariant culture, so a size or count reads the same on a
    /// comma-decimal machine as in the docs (#6791).</summary>
    private static string Inv(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// The dry run's version of the closing VACUUM FULL's free-disk check (#6791): resolves the free space exactly
    /// as the real compaction does (the operator's <c>--free-space</c>, else measured), then runs the shared
    /// <see cref="WritePlanDimVacuumPreflight"/>. <paramref name="projectedEstimate"/> is the post-conversion size
    /// when rows are still pending; null means nothing is pending and the real run's own estimate applies.
    /// Returns 0 when the compaction would fit, 1 when the real run would refuse it.
    /// </summary>
    private static async Task<int> PreviewCompactionAsync(
        NpgsqlConnection connection, long? freeSpaceBytes, long? projectedEstimate, bool conversionWouldRun,
        TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var estimated = projectedEstimate ?? 0;
        if (projectedEstimate is null)
        {
            try
            {
                estimated = await PlanDimRecompression.EstimateCompactedBytesAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"  Could not estimate the compacted size: {ex.Message}");
                return 1;
            }
        }

        var (freeBytes, freeError) = await ResolveStoreFreeSpaceAsync(connection, freeSpaceBytes, cancellationToken);
        return WritePlanDimVacuumPreflight(
            estimated, freeBytes, freeError, freeSpaceBytes is not null, dryRun: true, conversionWouldRun, output, error)
            ? 0
            : 1;
    }

    /// <summary>
    /// The free-disk check in front of the closing VACUUM FULL, shared by the real run and the dry run so they
    /// cannot disagree (#6791). PURE over its inputs: the estimate, the resolved free space (a number, or the
    /// refusal text from <c>ResolveStoreFreeSpaceAsync</c>) and whether that number came from <c>--free-space</c>.
    /// Writes the provenance line when it did, and the estimate / required / free table on a shortfall (a dry run
    /// also writes it when the compaction fits, since showing the comparison is its job). Returns true when the
    /// compaction fits. The real run's wording is unchanged; a dry run says what the real run WOULD do.
    /// </summary>
    internal static bool WritePlanDimVacuumPreflight(
        long estimated, long freeBytes, string? freeError, bool freeFromOption, bool dryRun, bool conversionWouldRun,
        TextWriter output, TextWriter error)
    {
        var refusal = dryRun
            ? "  DRY RUN — the real run would REFUSE to VACUUM FULL"
            : "  REFUSING to VACUUM FULL";
        var remedy = conversionWouldRun
            ? "  The conversion itself would still run and commit; to compact afterwards, fix the above"
            : "  Nothing would be converted; to compact, fix the above";

        if (freeError is not null)
        {
            error.WriteLine($"{refusal}: {freeError}");
            if (dryRun)
            {
                error.WriteLine($"{remedy} (or pass --free-space <size>), or pass --no-vacuum-full to skip the compaction.");
            }
            else
            {
                error.WriteLine("  The conversion is committed; re-run with --vacuum-full (after fixing the above, or");
                error.WriteLine("  with --free-space <size>) to compact.");
            }

            return false;
        }

        if (freeFromOption)
        {
            output.WriteLine(Inv($"  Free space {GbText(freeBytes)} GB comes from --free-space; it was not measured."));
        }

        /* 1.2x headroom on a sampled estimate: the rewrite holds old + new copies simultaneously, and the
           new copy is the estimate — the old one is already on disk and costs nothing extra. */
        var required = (long)(estimated * 1.2);
        var fits = freeBytes >= required;
        if (!fits)
        {
            error.WriteLine($"{refusal}: not enough free disk for the compacted copy.");
        }

        if (!fits || dryRun)
        {
            var table = fits ? output : error;
            table.WriteLine(Inv($"    estimated compacted size : {GbText(estimated)} GB"));
            table.WriteLine(Inv($"    required (x1.2 headroom) : {GbText(required)} GB"));
            table.WriteLine(Inv($"    free on the store volume : {GbText(freeBytes)} GB"));
        }

        if (fits)
        {
            if (dryRun)
            {
                output.WriteLine("  The compacted copy fits: the real run's VACUUM FULL would be allowed to start.");
            }

            return true;
        }

        if (dryRun)
        {
            error.WriteLine($"{remedy} (after freeing up disk, or pass --free-space <size>), or pass --no-vacuum-full to skip the compaction.");
        }
        else
        {
            error.WriteLine("  The conversion is committed and its space is reusable internally; free up disk and");
            error.WriteLine("  re-run with --vacuum-full to compact.");
        }

        return false;
    }

    private static string GbText(long bytes) =>
        (bytes / (1024.0 * 1024 * 1024)).ToString("N1", CultureInfo.InvariantCulture);

    /// <summary>
    /// The closing VACUUM FULL (#2076): rewrites the dimension to its live content so the conversion's
    /// saving reaches the VOLUME, not just the relation's internal free-space map. Preflighted against free
    /// disk on the store's own volume (the rewrite needs room for the compacted copy while the original
    /// still exists); an unmeasurable volume is a REFUSAL, not a shrug — "probably fits" is not a plan for
    /// a rewrite of the store's largest table. Returns 0 on success, 1 on a preflight refusal or a failed
    /// vacuum (the conversion itself is already committed either way).
    /// </summary>
    private static async Task<int> CompactPlanDimAsync(
        NpgsqlConnection connection, long? freeSpaceBytes, TextWriter output, TextWriter error,
        CancellationToken cancellationToken)
    {
        long estimated;
        try
        {
            estimated = await PlanDimRecompression.EstimateCompactedBytesAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"  Could not estimate the compacted size: {ex.Message}");
            return 1;
        }

        var (freeBytes, freeError) = await ResolveStoreFreeSpaceAsync(connection, freeSpaceBytes, cancellationToken);
        if (!WritePlanDimVacuumPreflight(
                estimated, freeBytes, freeError, freeSpaceBytes is not null, dryRun: false, conversionWouldRun: false, output, error))
        {
            return 1;
        }

        var before = (await PlanDimRecompression.SurveyAsync(connection, cancellationToken)).RelationBytes;
        output.WriteLine();
        output.WriteLine(Inv($"  Compacting (VACUUM FULL): rewriting ~{estimated / (1024.0 * 1024 * 1024):N1} GB of live content."));
        output.WriteLine("  This takes an EXCLUSIVE lock on the plan dimension — collections DEGRADE until it");
        output.WriteLine("  finishes and recover within minutes after (measured: ~46 minutes of lock on a 174 GB");
        output.WriteLine("  dimension; scale by yours). The service does not need to stop.");

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await PlanDimRecompression.VacuumFullAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"  VACUUM FULL failed: {ex.Message}");
            error.WriteLine("  The original relation is untouched (the rewrite is transactional); the conversion");
            error.WriteLine("  is committed. Re-run with --vacuum-full to retry the compaction.");
            return 1;
        }

        var after = (await PlanDimRecompression.SurveyAsync(connection, cancellationToken)).RelationBytes;
        output.WriteLine(Inv($"  COMPACTED in {stopwatch.Elapsed:hh\\:mm\\:ss} — ") +
            Inv($"{before / (1024.0 * 1024 * 1024):N1} GB -> {after / (1024.0 * 1024 * 1024):N1} GB on disk."));
        return 0;
    }

    /// <summary>
    /// The non-secret fields <c>--add-server</c> takes as flags (#6476) so one server needs no JSON file. There is deliberately NO password
    /// flag: an argument is visible in the process list and in shell history, which is why the JSON path reads stdin. A login that has a
    /// password is asked for it, hidden.
    /// </summary>
    public sealed record AddServerFlags(
        string? Host = null, string? DisplayName = null, string? Auth = null, string? Username = null,
        string? Engine = null, string? Database = null, int? Port = null, bool? TrustServerCertificate = null,
        string? EncryptMode = null, bool? ReadOnlyIntent = null, bool? MultiSubnetFailover = null)
    {
        /// <summary>True when any flag was given, so the verb builds the one entry itself instead of reading JSON from stdin.</summary>
        public bool Any => Host is not null || DisplayName is not null || Auth is not null || Username is not null
            || Engine is not null || Database is not null || Port is not null || TrustServerCertificate is not null
            || EncryptMode is not null || ReadOnlyIntent is not null || MultiSubnetFailover is not null;
    }

    /// <summary>The <c>--auth</c> word <c>--add-server</c> hands on: "integrated" (the word <c>--grant-script</c> takes) is Windows authentication,
    /// so it becomes "windows". Any other word goes on as typed, for the shared server rules to judge.</summary>
    internal static string AddServerAuthWord(string value) =>
        value.Trim().Equals("integrated", StringComparison.OrdinalIgnoreCase) ? "windows" : value;

    /// <summary>
    /// Parses the arguments after <c>--add-server</c> (#6476): at most one bare argument, the config path (as before), or
    /// <c>--config &lt;path&gt;</c>, and the flags <c>--host</c>, <c>--name</c>, <c>--auth</c>, <c>--username</c> (or <c>--login</c>),
    /// <c>--engine</c>, <c>--database</c>, <c>--port</c> (a whole number from 1 to 65535, #9750) and <c>--encrypt-mode</c> (optional, mandatory or
    /// strict, #9893), each as <c>--flag value</c> or <c>--flag=value</c>, and the switches <c>--trust-server-certificate</c>,
    /// <c>--read-only-intent</c> and <c>--multi-subnet-failover</c> (#9893), each alone for true or with true or false as Lite's add reads them.
    /// A password flag is refused with the reason.
    /// Anything else starting with '-' is refused rather than taken as a path. Pure so the grammar pins.
    /// </summary>
    public static bool TryParseAddServerArgs(string[] rest, out string? configPath, out AddServerFlags flags, out string? errorMessage)
    {
        configPath = null;
        errorMessage = null;
        string? host = null, displayName = null, auth = null, username = null, engine = null, database = null;
        int? port = null;
        string? encryptMode = null;
        bool? trustCertificate = null, readOnlyIntent = null, multiSubnetFailover = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (!arg.StartsWith('-'))
            {
                if (configPath is not null)
                {
                    errorMessage = $"Unexpected argument '{arg}': --add-server takes one config path.";
                    break;
                }

                configPath = arg;
                continue;
            }

            string name = arg;
            string? value = null;
            var equals = arg.IndexOf('=');
            if (equals > 0)
            {
                name = arg[..equals];
                value = arg[(equals + 1)..];
            }

            if (name.Equals("--password", StringComparison.OrdinalIgnoreCase) || name.Equals("--pwd", StringComparison.OrdinalIgnoreCase))
            {
                errorMessage = "There is no password flag: an argument shows in the process list and in shell history. "
                    + "Leave it out and you are asked for the password with nothing echoed, or pipe a JSON array on stdin.";
                break;
            }

            if (name.Equals("--trust-server-certificate", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--read-only-intent", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--multi-subnet-failover", StringComparison.OrdinalIgnoreCase))
            {
                /* #9893: a switch alone means true, as Lite's add reads it. The next argument is its value only when it is true or false,
                   so "--trust-server-certificate --auth sql" and "--trust-server-certificate sql01" are never swallowed. */
                if (value is null && i + 1 < rest.Length && TrueOrFalseWord(rest[i + 1]) is not null)
                {
                    value = rest[++i];
                }

                var switchValue = value is null ? true : TrueOrFalseWord(value);
                if (switchValue is null)
                {
                    errorMessage = $"{name} takes true or false, or no value for true.";
                    break;
                }

                switch (name.ToLowerInvariant())
                {
                    case "--trust-server-certificate": trustCertificate = switchValue; break;
                    case "--read-only-intent": readOnlyIntent = switchValue; break;
                    default: multiSubnetFailover = switchValue; break;
                }

                continue;
            }

            if (name.Equals("--config", StringComparison.OrdinalIgnoreCase) || name.Equals("--host", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--name", StringComparison.OrdinalIgnoreCase) || name.Equals("--auth", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--username", StringComparison.OrdinalIgnoreCase) || name.Equals("--login", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--engine", StringComparison.OrdinalIgnoreCase) || name.Equals("--database", StringComparison.OrdinalIgnoreCase)
                || name.Equals("--port", StringComparison.OrdinalIgnoreCase) || name.Equals("--encrypt-mode", StringComparison.OrdinalIgnoreCase))
            {
                if (value is null)
                {
                    if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                    {
                        errorMessage = $"{name} needs a value: {name} <value>";
                        break;
                    }

                    value = rest[++i];
                }

                switch (name.ToLowerInvariant())
                {
                    case "--config": configPath = value; break;
                    case "--host": host = value; break;
                    case "--name": displayName = value; break;
                    case "--auth": auth = AddServerAuthWord(value); break;
                    case "--username":
                    case "--login": username = value; break;
                    case "--engine": engine = value; break;
                    case "--port":
                        /* #9750: the JSON form's range (1 to 65535), refused here with a plain message instead of failing inside the add core.
                           Invariant culture and integer styles only, so "5432.0", "5,432" and " 5432x" are refused, not guessed at. */
                        if (!int.TryParse(value.Trim(), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var parsedPort)
                            || parsedPort is < 1 or > 65535)
                        {
                            errorMessage = "--port needs a whole number from 1 to 65535.";
                        }
                        else
                        {
                            port = parsedPort;
                        }

                        break;
                    case "--encrypt-mode":
                        /* #9893: the word the add core's encrypt_mode reads, in any letter case, refused here with the word that failed. */
                        encryptMode = EncryptModeWord(value);
                        if (encryptMode is null)
                        {
                            errorMessage = $"--encrypt-mode '{value.Trim()}' is not supported. Use optional, mandatory or strict.";
                        }

                        break;
                    default: database = value; break;
                }

                if (errorMessage is not null)
                {
                    break;
                }

                continue;
            }

            errorMessage = $"Unknown option '{name}'. --add-server takes --host, --name, --auth, --username (--login), --engine, --database, --port, --encrypt-mode, --trust-server-certificate, --read-only-intent, --multi-subnet-failover and --config.";
            break;
        }

        flags = new AddServerFlags(host, displayName, auth, username, engine, database, port, trustCertificate, encryptMode, readOnlyIntent, multiSubnetFailover);
        return errorMessage is null;
    }

    /// <summary>The <c>encrypt_mode</c> word the add core reads ("Optional", "Mandatory" or "Strict") for a word given in any letter case, or null for any other word.</summary>
    private static string? EncryptModeWord(string? text) => text?.Trim().ToUpperInvariant() switch
    {
        "OPTIONAL" => "Optional",
        "MANDATORY" => "Mandatory",
        "STRICT" => "Strict",
        _ => null
    };

    private static bool? TrueOrFalseWord(string? text) =>
        string.Equals(text?.Trim(), "true", StringComparison.OrdinalIgnoreCase) ? true
        : string.Equals(text?.Trim(), "false", StringComparison.OrdinalIgnoreCase) ? false
        : null;

    /// <summary>
    /// Builds the one-entry JSON array the add core reads from the flags (#6476), asking <paramref name="readPassword"/> for the password
    /// of a login that has one (SQL authentication and service principal). Returns the JSON, or a ready-to-print problem. The password goes
    /// into the returned text and nowhere else.
    /// </summary>
    internal static (string? Json, string? Problem) BuildAddServerJson(AddServerFlags flags, Func<string, string?> readPassword)
    {
        var entry = new System.Text.Json.Nodes.JsonObject { ["host"] = flags.Host!.Trim() };
        if (!string.IsNullOrWhiteSpace(flags.DisplayName))
        {
            entry["display_name"] = flags.DisplayName.Trim();
        }

        if (!string.IsNullOrWhiteSpace(flags.Engine))
        {
            entry["engine"] = flags.Engine.Trim();
        }

        if (!string.IsNullOrWhiteSpace(flags.Database))
        {
            entry["database"] = flags.Database.Trim();
        }

        /* #9750: the entry's port is the JSON form's "port", so the add core range-checks it, refuses it on a SQL Server target
           (#6583) and stores it on a PostgreSQL one exactly as it does for the JSON form. */
        if (flags.Port is { } port)
        {
            entry["port"] = port;
        }

        /* #9893: the JSON form's trust_server_certificate, so the add core reads it exactly as it does there. Left out when the flag was not
           given, which is the entry's own fail-closed default (false). */
        if (flags.TrustServerCertificate is { } trustCertificate)
        {
            entry["trust_server_certificate"] = trustCertificate;
        }

        /* #9893: the JSON form's encrypt_mode, read_only_intent and multi_subnet_failover, left out when not given so the entry keeps
           its own defaults (Mandatory, false, false). */
        if (flags.EncryptMode is not null)
        {
            entry["encrypt_mode"] = flags.EncryptMode;
        }

        if (flags.ReadOnlyIntent is { } readOnlyIntent)
        {
            entry["read_only_intent"] = readOnlyIntent;
        }

        if (flags.MultiSubnetFailover is { } multiSubnetFailover)
        {
            entry["multi_subnet_failover"] = multiSubnetFailover;
        }

        var auth = flags.Auth?.Trim();
        if (!string.IsNullOrEmpty(auth))
        {
            entry["auth"] = auth;
        }

        if (!string.IsNullOrWhiteSpace(flags.Username))
        {
            entry["username"] = flags.Username.Trim();
        }

        var hasPassword = string.Equals(auth, "sql", StringComparison.OrdinalIgnoreCase)
            || string.Equals(auth, "serviceprincipal", StringComparison.OrdinalIgnoreCase);
        if (hasPassword)
        {
            if (string.IsNullOrWhiteSpace(flags.Username))
            {
                return (null, $"--username is required with --auth {auth}.");
            }

            var password = readPassword($"Password for {flags.Username.Trim()}: ");
            if (string.IsNullOrEmpty(password))
            {
                return (null, "No password was entered, so no server was added.");
            }

            /* #9753: a password typed or piped into the flag form is a password, as it is for --set-login-password, so an env: or file:
               reference is refused with that verb's sentence. The JSON form takes a reference as a documented feature. */
            if (DarlingSecretSource.IsReference(password))
            {
                return (null, LoginPasswordIsReferenceText);
            }

            entry["password"] = password;
        }

        return (new System.Text.Json.Nodes.JsonArray(entry).ToJsonString(), null);
    }

    /// <summary>
    /// Reads a password at a keyboard without echoing it (#6476): it reads keys with the echo off and ends on Enter. The prompt goes to
    /// <paramref name="output"/>, never the typed text. A pipe or a file is never read here: <see cref="ReadLoginPassword"/> reads one
    /// with its strict byte reader and calls this only when stdin is a terminal (#9753).
    /// </summary>
    internal static string? ReadPasswordFromConsole(string prompt, TextWriter output)
    {
        output.Write(prompt);
        output.Flush();
        var typed = new System.Text.StringBuilder();
        while (true)
        {
            var key = Console.ReadKey(intercept: true);
            if (key.Key == ConsoleKey.Enter)
            {
                break;
            }

            if (key.Key == ConsoleKey.Backspace)
            {
                if (typed.Length > 0)
                {
                    typed.Length--;
                }

                continue;
            }

            if (!char.IsControl(key.KeyChar))
            {
                typed.Append(key.KeyChar);
            }
        }

        output.WriteLine();
        return typed.ToString();
    }

    /// <summary>
    /// What <c>--add-server</c> prints when stdin carries nothing — to STDOUT, per the [#2097] lesson that a
    /// prompt or error on STDERR is invisible in the ISE and some integrated terminals, so a verb that writes
    /// only there reads as hung.
    /// </summary>
    public static string AddServerUsageText() => AddServerUsageText(OperatingSystem.IsWindows(), OperatorVerbForm.EntryPointHere());

    /// <summary>The same text for a host and an entry point the caller names (#9751). Windows shows the PowerShell and cmd.exe pipes, and any other host shows one shell pipe that names its own entry point.</summary>
    public static string AddServerUsageText(bool isWindows, string entryPoint) =>
        "Nothing arrived on stdin, so no server was added." + Environment.NewLine +
        Environment.NewLine +
        "--add-server (or --add-servers) reads a JSON ARRAY of servers from stdin — the same shape the" + Environment.NewLine +
        "add_servers MCP tool takes." + Environment.NewLine +
        "The password is read from stdin rather than the command line on purpose: an argument is visible in the" + Environment.NewLine +
        "process list and in shell history." + Environment.NewLine +
        Environment.NewLine +
        (isWindows
            ? "  PowerShell:  Get-Content servers.json | .\\" + OperatorVerbForm.WindowsEntryPoint + " --add-server" + Environment.NewLine +
              "  cmd:         type servers.json | " + OperatorVerbForm.WindowsEntryPoint + " --add-server" + Environment.NewLine
            : "  cat servers.json | " + entryPoint + " --add-server" + Environment.NewLine) +
        Environment.NewLine +
        "For ONE server, no JSON is needed; give the non-secret fields as flags and a SQL login is asked for its password with nothing echoed:" + Environment.NewLine +
        "  " + entryPoint + " --add-server --host sql01 --auth windows      (integrated means the same)" + Environment.NewLine +
        "  " + entryPoint + " --add-server --host sql01 --auth sql --username darling_monitor [--name <display name>] [--database <db>] [--engine postgres] [--port <1-65535>] [--encrypt-mode optional|mandatory|strict] [--trust-server-certificate] [--read-only-intent] [--multi-subnet-failover]" + Environment.NewLine +
        "--port is for a PostgreSQL server on a port other than 5432. A SQL Server target takes its port in the host as host,port." + Environment.NewLine +
        "--trust-server-certificate accepts any certificate the SQL Server presents (a self-signed one included). The connection is still encrypted." + Environment.NewLine +
        "--encrypt-mode is optional, mandatory (the default) or strict. --read-only-intent connects to a readable availability group secondary. --multi-subnet-failover is for an availability group listener across subnets. Each switch alone means true, or takes true or false." + Environment.NewLine +
        "There is no password flag. A Windows-authentication server is tested by the running service, as the account it runs under." + Environment.NewLine +
        Environment.NewLine +
        "servers.json, SQL Server and PostgreSQL:" + Environment.NewLine +
        "  [" + Environment.NewLine +
        "    {\"host\":\"sql01\",\"auth\":\"Windows\"}," + Environment.NewLine +
        "    {\"host\":\"aurora.cluster-abc.us-east-1.rds.amazonaws.com\",\"engine\":\"postgres\"," + Environment.NewLine +
        "     \"auth\":\"SQL\",\"username\":\"darling_monitor\",\"password\":\"...\"}" + Environment.NewLine +
        "  ]";

    /// <summary>
    /// Renders the <c>add_servers</c> result JSON as operator lines plus an exit code. PURE, so the formatting and
    /// the exit-code policy pin without a store — the same split <see cref="FormatProbeLine"/> uses.
    ///
    /// <para>Exit 0 requires that something landed and that nothing failed and nothing collided. A batch of pure
    /// duplicates exits 0: re-running the same file is idempotent, not an error. A collided server (#4789) was not
    /// added and cannot be by retrying, so it exits 1 exactly as a failed one does, even beside servers that
    /// landed. Nothing at all landed (an empty array, or every entry rejected) exits 1, because a verb that changed
    /// nothing must not report success to a deployment script.</para>
    /// </summary>
    internal static (IReadOnlyList<string> Lines, int ExitCode) FormatAddServerOutcome(string resultJson)
    {
        var lines = new List<string>();
        try
        {
            using var document = JsonDocument.Parse(resultJson);
            var root = document.RootElement;

            /* The whole-payload rejection shape — {status, message} with no per-server results. */
            if (!root.TryGetProperty("results", out var results) || results.ValueKind != JsonValueKind.Array)
            {
                var status = root.TryGetProperty("status", out var s) ? s.GetString() : "error";
                var message = root.TryGetProperty("message", out var m) ? m.GetString() : resultJson;
                lines.Add($"  [{status?.ToUpperInvariant()}] {message}");
                return (lines, 1);
            }

            foreach (var result in results.EnumerateArray())
            {
                var server = result.TryGetProperty("server", out var sv) ? sv.GetString() : null;
                var status = (result.TryGetProperty("status", out var st) ? st.GetString() : null) ?? string.Empty;
                var detail = result.TryGetProperty("detail", out var dt) ? dt.GetString() : null;
                var tag = status switch
                {
                    "added" => "ADDED",
                    "duplicate" => "SKIP",
                    "collides" => "COLLIDES",
                    "not_saved" => "NOT SAVED",
                    "connection_failed" => "FAIL",
                    "invalid" => "INVALID",
                    _ => status.ToUpperInvariant(),
                };
                lines.Add(string.IsNullOrWhiteSpace(detail)
                    ? $"  [{tag}] {server ?? "(unnamed)"}"
                    : $"  [{tag}] {server ?? "(unnamed)"}: {detail}");

                /* #9780: a key the add does not read is dropped, so the entry's line is followed by one line naming each, with the key it
                   does read that the operator most likely meant. Names only; the answer carries no value. */
                if (result.TryGetProperty("ignored_keys", out var ignored) && ignored.ValueKind == JsonValueKind.Array && ignored.GetArrayLength() > 0)
                {
                    var names = ignored.EnumerateArray().Select(k => (
                        Key: k.TryGetProperty("key", out var key) ? key.GetString() ?? string.Empty : string.Empty,
                        DidYouMean: k.TryGetProperty("did_you_mean", out var hint) && hint.ValueKind == JsonValueKind.String ? hint.GetString() : null));
                    lines.Add($"    Not read, so not applied: {AddServerEntryKeys.Describe(names)}");
                }
            }

            /* #12001: a skipped server is not compared with what the entry carries, so a password typed for it was never checked or saved.
               The line says so and names the verbs that change a server or a login's password. The exit code is unchanged. */
            if (results.EnumerateArray().Any(r => r.TryGetProperty("status", out var duplicateStatus) && duplicateStatus.GetString() == "duplicate"))
            {
                lines.Add("    A skipped server was left as it is: nothing was changed and the password given for it was not checked. "
                    + "Use --edit-server to change a monitored server, or --set-login-password to change the password of a login it uses.");
            }

            var added = root.TryGetProperty("added", out var a) ? a.GetInt32() : 0;
            var skipped = root.TryGetProperty("skipped", out var k) ? k.GetInt32() : 0;
            var collided = root.TryGetProperty("collided", out var c) ? c.GetInt32() : 0;
            var failed = root.TryGetProperty("failed", out var f) ? f.GetInt32() : 0;

            /* Collided is its own number (#4789): the four counters sum to the servers requested, and a collided
               server was NOT added — it needs a different identity, not a retry — so folding it into another
               number, or leaving it out, would make the totals line read as a cleaner run than it was. */
            lines.Add(string.Empty);
            lines.Add(string.Format(
                CultureInfo.InvariantCulture,
                "{0} added, {1} already registered, {2} collided, {3} failed.",
                added,
                skipped,
                collided,
                failed));

            if (added > 0)
            {
                /* The registry write bumps config_version through trg_bump_monitored_servers, which the worker
                   polls every sweep — so say the restart is unnecessary rather than leaving them to wonder. */
                lines.Add("The running service picks these up on its next config poll; no restart is needed.");
            }

            return (lines, failed > 0 || collided > 0 || (added == 0 && skipped == 0) ? 1 : 0);
        }
        catch (JsonException)
        {
            /* Not every failure arrives as JSON. Until #3653 Q11, AddServersAsync's catch-all returned
               McpHelpers.FormatError as PLAIN TEXT ("Error during add_servers: ..."), so a genuine store failure
               that happened AFTER the request parsed — a dropped connection mid-batch, a constraint violation —
               landed here. FormatError is now the {status:"error", message} envelope, which the whole-payload
               branch above renders as "[ERROR] Error during add_servers: ..." with the same exit code; this arm
               keeps the plain-text case honest for any non-JSON text that still reaches it. That text IS the
               message the operator needs; wrapping it in "could not parse" buries the one line that explains the
               failure, precisely when the verb is being used as a deployment gate. Only something that looked
               like JSON and was not gets the parse wrapper. */
            var text = resultJson?.Trim() ?? string.Empty;
            lines.Add(text.StartsWith('{') || text.StartsWith('[')
                ? $"  Could not parse the result: {text}"
                : $"  {text}");
            return (lines, 1);
        }
    }

    /// <summary>
    /// <see cref="BuildAddServerJson"/> with the password read the way <c>--set-login-password</c> reads it (#9753): at a terminal
    /// (<paramref name="inputRedirected"/> false) the hidden prompt, from a pipe or a file the strict byte reader
    /// <see cref="ReadLoginPassword"/>, so a byte order mark, a NUL byte, a lone carriage return, a second non-empty line, a
    /// password over the cap and bytes that are not UTF-8 are each refused with that reader's sentence, and the characters
    /// saved are the UTF-8 characters sent. A refusal is the problem, with no JSON. <paramref name="readPassword"/>, when given,
    /// stands in for the reader.
    /// </summary>
    internal static (string? Json, string? Problem) BuildAddServerJsonFromStdin(
        AddServerFlags flags, Stream stdin, TextWriter output, bool inputRedirected, Func<string, string?>? readPassword = null)
    {
        string? refusal = null;
        var (json, problem) = BuildAddServerJson(
            flags, readPassword ?? (label => ReadLoginPassword(label, stdin, output, inputRedirected, out refusal)));
        return refusal is null ? (json, problem) : (null, refusal);
    }

    /// <summary>
    /// <c>--add-server</c> (#2256): registers monitored server(s) in the store from a JSON array on stdin, through
    /// the SAME core the MCP <c>add_servers</c> tool uses (<see cref="DarlingMcpServerAdminTools.AddServersFromHostCommandLineAsync"/>) — so validation, dedupe,
    /// the in-process connection probe, password encryption and the identity computation are shared rather than
    /// reimplemented. <c>server_id</c> in particular is a hash of the storage name, which is exactly the part an
    /// operator cannot safely produce by hand.
    ///
    /// <para>Why this exists: the store is authoritative after the first seed, so darling.json edits are ignored,
    /// and the web surface deliberately excludes the write tools. A headless host — the field report ran Windows
    /// Server 2012, which cannot run the Viewer at all — had no supported path.</para>
    /// </summary>
    public static async Task<int> AddServerAsync(
        string? configPath, TextReader input, TextWriter output, TextWriter error, CancellationToken cancellationToken,
        AddServerFlags? flags = null, Func<string, string?>? readPassword = null,
        DarlingServiceConnectionTest.IServiceConnectionTester? serviceTester = null, Stream? passwordInput = null)
    {
        /* #6476: flags name ONE server instead of a JSON array; stdin is then not read as JSON (a password it carries is read as a line). */
        var fromFlags = flags is { Any: true };
        var json = fromFlags || input is null ? null : await input.ReadToEndAsync(cancellationToken);
        if (!fromFlags && string.IsNullOrWhiteSpace(json))
        {
            output.WriteLine(AddServerUsageText());
            return 1;
        }

        if (fromFlags && string.IsNullOrWhiteSpace(flags!.Host))
        {
            error.WriteLine("--host is required when a server is given as flags: --add-server --host <host> [--name <name>] [--auth windows|integrated|sql|serviceprincipal|managedidentity] [--username <login>] [--engine postgres] [--port <1-65535>] [--encrypt-mode optional|mandatory|strict] [--trust-server-certificate] [--read-only-intent] [--multi-subnet-failover]");
            return 1;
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

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        /* The managed store credential is DPAPI, so it can only be read on Windows. Bring-your-own needs no
           such guard, which is why this is scoped to the managed store rather than the whole verb — a Linux
           host pointed at its own Postgres can register servers. */
        if (postgres.Managed && !OperatingSystem.IsWindows())
        {
            error.WriteLine("A managed Postgres store keeps its credential in DPAPI, so --add-server needs Windows. "
                + "A bring-your-own store (postgres.connectionString) works on any platform.");
            return 1;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            /* The missing-credential message is written where Windows is provable in the condition itself. The
               sibling verbs can write it unconditionally because they carry [SupportedOSPlatform("windows")] on the
               whole method; this one deliberately does not, and a bool is not something the platform analyzer can
               correlate with the OS guard above. */
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to register a server in.");
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — register monitored server(s) (--add-server)");
        output.WriteLine();

        if (fromFlags)
        {
            /* The password is asked for here, after the store is known usable, and only for a login that has one. It is read hidden and goes
               into the request text and nowhere else: never to the output, the error stream or a log. A pipe or a file is read as bytes
               from passwordInput (the process's stdin) with the strict reader --set-login-password uses (#9753). */
            var (built, problem) = BuildAddServerJsonFromStdin(flags!, passwordInput ?? Stream.Null, output, Console.IsInputRedirected, readPassword);
            if (problem is not null)
            {
                error.WriteLine(problem);
                return 1;
            }

            json = built;
        }

        /* #11725: a reference this command stores is the host administrator's own, so the rows it writes are approved on the list the
           service reads, after the write (below), for the server id, host and port each row holds. The list is written as the account the
           service is registered under, as every verb that writes the service's files is (#2371). */
        var storedReferences = SecretReferencesIn(json);
        if (storedReferences.Count > 0 && OperatingSystem.IsWindows())
        {
            HardenForRegisteredServiceAccount(DarlingFileSecurity.RegisteredServiceAccount);
        }

        /* #6476: this process runs as the person at the console. A Windows-authentication server is also tested by the running service,
           as the account it runs under, when the service can be asked; otherwise the test says whose identity it used. */
        var identityNotes = new List<(string Server, string[] Notes)>();
        await using var lazyTester = serviceTester is null && OperatingSystem.IsWindows()
            ? new DarlingServiceConnectionTest.LazyStoreServiceConnectionTester(connectionString)
            : null;
        var tester = serviceTester ?? lazyTester;
        var windowsHost = OperatingSystem.IsWindows();
        var consoleIdentity = DarlingServiceConnectionTest.ConsoleIdentity();

        async Task<ConnectionProbeResult> ProbeAsync(MonitoredServer server, CancellationToken token)
        {
            /* #11725: a password reference here is the one the person at this console typed, so the probe resolves it the way darling.json's
               own references resolve, before any row exists to approve. */
            server.EncryptedPasswordDeclaredByFile |= DarlingSecretSource.IsReference(server.EncryptedPassword);
            var (probe, notes) = await DarlingServiceConnectionTest.TestAsync(
                server, tester, DarlingMcpServerAdminTools.ProbeAsConsoleUserAsync, consoleIdentity, windowsHost, token);
            if (notes.Length > 0)
            {
                identityNotes.Add((server.DisplayName, notes));
            }

            return probe;
        }

        string resultJson;
        string? sealNotice = null;
        string? approvalFailure = null;
        try
        {
            await using var dataSource = PostgresTlsChainPolicy.CreateDataSource(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            /* #5366: a literal password is sealed with the key the service keeps (DarlingCliSealKey: the key file read
               only, else the key the store publishes). Typed at the host's own command line, not a request: a password
               here may be an env:/file: reference, the way the configuration file's is
               (DarlingMcpServerAdminTools.AddServersFromHostCommandLineAsync). */
            var sealKey = await DarlingCliSealKey.ResolveAsync(config, DarlingConfig.ResolveConfigPath(configPath), dataSource, null, cancellationToken);
            var idsBefore = new HashSet<int>();
            if (storedReferences.Count > 0)
            {
                await using var snapshot = await dataSource.OpenConnectionAsync(cancellationToken);
                idsBefore = (await DarlingSecretReferenceAllowList.ReadRegistryAsync(snapshot, cancellationToken)).Select(r => r.ServerId).ToHashSet();
            }

            resultJson = await DarlingMcpServerAdminTools.AddServersFromHostCommandLineAsync(dataSource, json!, sealKey.Ring, ProbeAsync);
            if (storedReferences.Count > 0)
            {
                await using var after = await dataSource.OpenConnectionAsync(cancellationToken);
                var written = (await DarlingSecretReferenceAllowList.ReadRegistryAsync(after, cancellationToken)).Where(r => !idsBefore.Contains(r.ServerId)).ToList();
                approvalFailure = ApproveStoredReferencesOfNewRows(written, storedReferences, config, configPath);
            }

            if (sealKey.Ring is DarlingCliSealKey.PublishedKeyRing { SealedCount: > 0 } && sealKey.Notice is not null)
            {
                sealNotice = sealKey.Notice;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not reach the store: {ex.Message}");
            return 1;
        }

        var (lines, exitCode) = FormatAddServerOutcome(resultJson);
        foreach (var line in lines)
        {
            output.WriteLine(line);
        }

        foreach (var (server, notes) in identityNotes)
        {
            output.WriteLine();
            output.WriteLine($"  Connection test for {server}, which uses Windows authentication:");
            foreach (var note in notes)
            {
                output.WriteLine(note);
            }
        }

        if (sealNotice is not null)
        {
            output.WriteLine();
            output.WriteLine(sealNotice);
        }

        /* #11725: a row was written, and its reference is not on the list the service reads, so the service refuses it until the verb below
           approves it. The reference is never printed. */
        if (approvalFailure is not null)
        {
            output.WriteLine();
            output.WriteLine($"The server was added, but its stored reference was not approved for the service: {approvalFailure}");
            output.WriteLine($"Approve it on this host with: {OperatorVerbForm.InstalledCommandHere(DarlingSecretReferenceAllowList.ApproveVerb)} <the reference> --server {DarlingMcpServerAdminTools.ServerIdNamePrefix}<the server's id>");
            return 1;
        }

        return exitCode;
    }

    /* ───────────────────── --add / --rotate / --remove / --list -alert-source (#5654) ───────────────────── */

    /// <summary>
    /// Parses the alert source verbs' arguments STRICTLY (the posture <see cref="TryParseCollectorToggleArgs"/> takes): one
    /// bare argument, the source name, for the three verbs that need one, none for <c>--list-alert-sources</c>; <c>--config
    /// &lt;path&gt;</c> takes a value; anything else starting with '-' is refused rather than taken as a name. Pure so the
    /// grammar pins. Returns false with a ready-to-print <paramref name="errorMessage"/>.
    /// </summary>
    /// <param name="verb">The verb as typed (for the messages).</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    /// <param name="takesName">Whether the verb takes a source name.</param>
    public static bool TryParseAlertSourceArgs(
        string verb, string[] rest, bool takesName, out string? sourceName, out string? configPath, out string? errorMessage)
    {
        sourceName = null;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb}{(takesName ? " <name>" : string.Empty)} --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (!takesName)
            {
                errorMessage = $"{verb} takes no name; got '{arg}'.";
                return false;
            }

            if (sourceName is not null)
            {
                errorMessage = $"{verb} takes ONE source name; got '{sourceName}' and '{arg}'.";
                return false;
            }

            sourceName = arg;
        }

        if (takesName && string.IsNullOrWhiteSpace(sourceName))
        {
            errorMessage = $"{verb} needs a source name.";
            return false;
        }

        if (takesName && !ExternalAlertSourceAdmin.IsValidName(sourceName))
        {
            errorMessage = $"'{sourceName}' is not a valid source name: use 2 to 31 characters, a lower-case letter first, then lower-case letters, digits or underscores.";
            return false;
        }

        return true;
    }

    /// <summary><c>--add-alert-source &lt;name&gt;</c>: see <see cref="ExternalAlertSourceAdmin.AddAsync"/>. Prints the connection string once.</summary>
    public static Task<int> AddAlertSourceAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--add-alert-source", rest, takesName: true, output, error, cancellationToken);

    /// <summary><c>--rotate-alert-source &lt;name&gt;</c>: see <see cref="ExternalAlertSourceAdmin.RotateAsync"/>. Prints the new connection string once.</summary>
    public static Task<int> RotateAlertSourceAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--rotate-alert-source", rest, takesName: true, output, error, cancellationToken);

    /// <summary><c>--remove-alert-source &lt;name&gt;</c>: see <see cref="ExternalAlertSourceAdmin.RemoveAsync"/>.</summary>
    public static Task<int> RemoveAlertSourceAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--remove-alert-source", rest, takesName: true, output, error, cancellationToken);

    /// <summary><c>--list-alert-sources</c>: see <see cref="ExternalAlertSourceAdmin.ListAsync"/>.</summary>
    public static Task<int> ListAlertSourcesAsync(string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        RunAlertSourceVerbAsync("--list-alert-sources", rest, takesName: false, output, error, cancellationToken);

    /// <summary>
    /// The one body behind the four alert source verbs: parse, open the store as its owner (the connection
    /// <see cref="ToggleCollectorAsync"/> opens, so a refusal reads the same), run the verb on one connection and print the outcome.
    /// Exit codes are <see cref="CollectorToggleExitCode"/>'s: 1 for a usage, configuration or name problem, 2 when the store
    /// cannot be reached or refuses the change.
    /// </summary>
    private static async Task<int> RunAlertSourceVerbAsync(
        string verb, string[] rest, bool takesName, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        if (!TryParseAlertSourceArgs(verb, rest, takesName, out var sourceName, out var configPath, out var parseError))
        {
            error.WriteLine(parseError);
            output.WriteLine($"Usage: {verb}{(takesName ? " <name>" : string.Empty)} [--config <path to darling.json>]");
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* The config already loaded once inside TryCreateCollectorStoreDataSource; read again here for the network block,
           which the add and rotate text describe (whether a source on another machine is admitted). */
        PostgresConfig? postgres = null;
        try
        {
            postgres = DarlingConfig.Load(configPath).Postgres;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            postgres = null;
        }

        await using var dataSource = created;
        try
        {
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            return await RunAlertSourceVerbAsync(verb, connection, sourceName, dataSource.ConnectionString, output, error, cancellationToken, postgres);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not change the alert sources in the store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }
    }

    /// <summary>The verb on an open owner connection, so a live test drives exactly what the command line does.</summary>
    internal static async Task<int> RunAlertSourceVerbAsync(
        string verb, NpgsqlConnection connection, string? sourceName, string storeConnectionString,
        TextWriter output, TextWriter error, CancellationToken cancellationToken, PostgresConfig? postgres = null,
        Func<NpgsqlConnection, CancellationToken, Task<IReadOnlyList<string>>>? readGroupExtras = null)
    {
        if (IsListAlertSourcesVerb(verb))
        {
            return PrintAlertSourceList(await ExternalAlertSourceAdmin.ListAsync(connection, cancellationToken), output, error);
        }

        var change = await ChangeAlertSourceAsync(verb, connection, sourceName!, cancellationToken, postgres, readGroupExtras);
        return PrintAlertSourceResult(verb, change.Result, sourceName!, storeConnectionString, output, error, postgres, change.GroupExtras, change.LineDropFailure);
    }

    /// <summary>What an add, rotate or remove did, with the two follow-up facts the text about it needs: the roles besides the source logins that
    /// the group admits, and why the live pg_hba line could not be dropped (null when it was or there was none).</summary>
    internal sealed record AlertSourceChange(ExternalAlertSourceAdmin.Result Result, IReadOnlyList<string>? GroupExtras, string? LineDropFailure);

    /// <summary>
    /// The change itself behind <c>--add-alert-source</c>, <c>--rotate-alert-source</c> and <c>--remove-alert-source</c> (#5654), apart from the
    /// printing, so the MCP tools of the same names (#9641) run exactly the steps the command line does and print through
    /// <see cref="PrintAlertSourceResult"/>. The verb is one of the three that change a source.
    /// </summary>
    internal static async Task<AlertSourceChange> ChangeAlertSourceAsync(
        string verb, NpgsqlConnection connection, string sourceName, CancellationToken cancellationToken, PostgresConfig? postgres = null,
        Func<NpgsqlConnection, CancellationToken, Task<IReadOnlyList<string>>>? readGroupExtras = null)
    {
        var result = IsAddAlertSourceVerb(verb) ? await ExternalAlertSourceAdmin.AddAsync(connection, sourceName, cancellationToken)
            : IsRotateAlertSourceVerb(verb) ? await ExternalAlertSourceAdmin.RotateAsync(connection, sourceName, cancellationToken)
            : await ExternalAlertSourceAdmin.RemoveAsync(connection, sourceName, cancellationToken);

        /* The roles besides the source logins that a +darling_alert_sources pg_hba line would admit (#5654): what the
           provisioning step could not revoke, read after it ran. The add and rotate text name each one. The verb has
           committed by now, so a failure here is reported after the result (and its one-time password), never in its place. */
        /* #9641: this step and the line drop below run on CancellationToken.None, because the change is already committed and a cancel here must not lose the new password. */
        IReadOnlyList<string>? groupExtras = null;
        if (!IsRemoveAlertSourceVerb(verb)
            && result.Outcome is ExternalAlertSourceAdmin.Outcome.Done or ExternalAlertSourceAdmin.Outcome.NeedsDbaSql)
        {
            try
            {
                groupExtras = await (readGroupExtras ?? DarlingManagedRoles.ReadAlertSourceGroupExtrasAsync)(connection, CancellationToken.None);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var group = DarlingManagedRoles.AlertSourceGroupRoleName;
                var failure = $"The change above is committed, but the read of which other roles are members of {group} failed ({ex.Message}), "
                    + $"so none is named above. Before a +{group} pg_hba line admits the group, list them as the store owner with:"
                    + Environment.NewLine + DarlingManagedRoles.AlertSourceGroupExtrasSql(PgSchemaGenerator.ConfigSchema, registryExists: true).Trim();
                result = result with { FollowUpFailure = result.FollowUpFailure is null ? failure : result.FollowUpFailure + Environment.NewLine + failure };
            }
        }

        /* On the managed store the alert sources line written at the last service start is taken out of pg_hba.conf now,
           and the server reloads it, rather than staying live until the next start. */
        string? lineDropFailure = null;
        if (postgres is { Managed: true } && groupExtras is { Count: > 0 })
        {
            lineDropFailure = await DarlingManagedPostgres.DropAlertSourcePgHbaLineAsync(
                DarlingManagedPostgres.ResolveDataDirectory(postgres), connection, CancellationToken.None);
        }

        return new AlertSourceChange(result, groupExtras, lineDropFailure);
    }

    /// <summary>Prints what an add, rotate or remove did, and returns the exit code. The only place a password is written, and only inside the connection string.</summary>
    internal static int PrintAlertSourceResult(
        string verb, ExternalAlertSourceAdmin.Result result, string sourceName, string storeConnectionString, TextWriter output, TextWriter error,
        PostgresConfig? postgres = null, IReadOnlyList<string>? groupExtras = null, string? lineDropFailure = null)
    {
        switch (result.Outcome)
        {
            case ExternalAlertSourceAdmin.Outcome.InvalidName:
                error.WriteLine($"'{sourceName}' is not a valid source name: use 2 to 31 characters, a lower-case letter first, then lower-case letters, digits or underscores.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.NoTables:
                error.WriteLine("This store has no external alert tables yet. Start the Darling service once so it upgrades the store, then run this again.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.AlreadyRegistered:
                error.WriteLine($"A source named '{sourceName}' already exists. Use --rotate-alert-source {sourceName} for a new password, or --remove-alert-source {sourceName} first.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.LoginExists:
                error.WriteLine($"A database login named '{result.RoleName}' already exists and is not a registered source, so it was left alone. Pick another name, or drop that login first.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.NotRegistered:
                error.WriteLine($"No source named '{sourceName}'. --list-alert-sources shows the sources there are.");
                return CollectorToggleExitCode.UsageOrConfig;
            case ExternalAlertSourceAdmin.Outcome.LoginNotManaged:
                error.WriteLine($"The login '{result.RoleName}' is missing or was not made by --add-alert-source, so its password was not changed.");
                return CollectorToggleExitCode.UsageOrConfig;
        }

        output.WriteLine();
        if (IsRemoveAlertSourceVerb(verb))
        {
            output.WriteLine($"Source '{sourceName}' removed. It can no longer send alerts.");
            output.WriteLine(result.LoginDropped
                ? $"  Login '{result.RoleName}' dropped."
                : $"  Login '{result.RoleName}' was not dropped: it is missing, or it was not made by --add-alert-source, or the statements below drop it.");
            output.WriteLine($"  Removed with it: {CountText.Plural(result.RemovedRows, "queued alert row")}, {result.RemovedUndelivered} of them not yet delivered. Alerts it already sent stay in the alert history.");
            WriteEndedSessions(result, output);
        }
        else
        {
            var pending = result.Outcome == ExternalAlertSourceAdmin.Outcome.NeedsDbaSql;
            output.WriteLine(IsRotateAlertSourceVerb(verb)
                ? pending
                    ? $"Source '{sourceName}': a new password was generated, and nothing is changed yet. It takes effect, and the old password stops working, only after a database administrator runs the statements below."
                    : $"Source '{sourceName}': new password set. The old password no longer works for a new connection."
                : pending
                    ? $"Source '{sourceName}' is registered, and its login '{result.RoleName}' does not exist yet. A database administrator creates it with the statements below; until then the connection string does not work."
                    : $"Source '{sourceName}' created (login '{result.RoleName}').");
            WriteEndedSessions(result, output);
            output.WriteLine();
            output.WriteLine("Connection string (shown ONCE; Darling keeps no copy, so save it now. If it is lost, --rotate-alert-source makes a new one):");
            output.WriteLine();
            output.WriteLine("  " + ExternalAlertSourceAdmin.BuildSourceConnectionString(storeConnectionString, result.RoleName, result.Password!));
            output.WriteLine();

            /* #5654: a source on another machine always gets a string that verifies the server (SSL Mode=VerifyFull with a root
               certificate), never the local string with only the host changed. */
            var remote = BuildRemoteAlertSourceConnectionString(postgres, result.RoleName, result.Password!);
            output.WriteLine("The string above is for a source on this machine. A source on another machine uses this one (also shown ONCE):");
            output.WriteLine();
            if (remote is null)
            {
                output.WriteLine("  " + ExternalAlertSourceAdmin.BuildRemoteSourceConnectionString(storeConnectionString, result.RoleName, result.Password!));
                output.WriteLine();
                output.WriteLine("It verifies the store's certificate (SSL Mode=VerifyFull). Replace the Root Certificate placeholder with the path, on the source");
                output.WriteLine("machine, of the CA certificate that signed the store server's certificate. Host must be a name or address the store is reached at");
                output.WriteLine("and that the server certificate carries.");
            }
            else
            {
                output.WriteLine("  " + remote.ConnectionString);
                output.WriteLine();
                output.WriteLine($"It verifies the store's certificate (SSL Mode=VerifyFull). Copy {remote.CertificatePath} to the source machine and point");
                output.WriteLine("\"Root Certificate\" at the copy. Host must be a name or address the certificate carries.");
                if (!remote.SourcesListed)
                {
                    output.WriteLine("It works once \"sources\" is listed in the store's network roles (postgres.network.role); until then the store admits no alert source from the network.");
                }
            }

            foreach (var line in BuildAlertSourceNetworkNote(postgres, groupExtras, lineDropFailure))
            {
                output.WriteLine(line);
            }

            output.WriteLine("The source sends an alert with:  SELECT config.submit_external_alert('fire', 'key', 'warning', 'title', 'detail', 'server name', 1);");
        }

        if (result.Outcome == ExternalAlertSourceAdmin.Outcome.NeedsDbaSql)
        {
            output.WriteLine();
            output.WriteLine(result.DbaReason is null
                ? "This store's owner cannot make, change or drop logins (it lacks CREATEROLE)."
                : $"The login step was not completed as this store's owner: {result.DbaReason}");
            output.WriteLine(IsRotateAlertSourceVerb(verb)
                ? "Nothing is applied yet. Have a database administrator run:"
                : "The registry is updated and nothing of the login is applied yet. Have a database administrator run:");
            output.WriteLine();
            output.WriteLine(result.DbaSql);
        }

        if (result.ServerLogSettingsOn is not null)
        {
            /* #5654: the same warning step 0 of tools/provision-roles.sql gives when it may not turn the server log off. */
            output.WriteLine();
            output.WriteLine($"The server log records this store owner's statements ({result.ServerLogSettingsOn}), and this owner may not turn that off for its");
            output.WriteLine("transaction, so the statement that set the login's password verifier was written to the server log.");
        }

        output.WriteLine();

        /* #5654: a step after the commit that did not complete. The change and the password above stand; this says which step
           and what to run, and the exit code stays success because the change itself is in effect. */
        if (result.FollowUpFailure is not null)
        {
            error.WriteLine(result.FollowUpFailure);
        }

        return CollectorToggleExitCode.Success;
    }

    /// <summary>The sessions line of rotate and remove (#5654): how many open sessions of the login were ended, or the statement a database administrator runs when the owner may not end them.</summary>
    private static void WriteEndedSessions(ExternalAlertSourceAdmin.Result result, TextWriter output)
    {
        if (result.SessionsEnded is { } ended)
        {
            output.WriteLine($"  Ended {CountText.Plural(ended, "open session")} of login '{result.RoleName}'.");
        }
        else if (result.EndSessionsSqlForDba is { } sql)
        {
            output.WriteLine($"  This store's owner may not end the open sessions of login '{result.RoleName}', so any it holds stay connected. Have a database administrator run:");
            output.WriteLine("  " + sql);
        }
    }

    /// <summary>A source's connection string for another machine, the certificate file it names, and whether the store's network roles list <c>sources</c> now.</summary>
    internal sealed record RemoteAlertSourceString(string ConnectionString, string CertificatePath, bool SourcesListed);

    /// <summary>
    /// The connection string for a source on another machine (#5654), built exactly as the remote viewer's is
    /// (<see cref="BuildViewerConnectionString"/>: the host <see cref="ResolveViewerHost"/> picks, SSL Mode=VerifyFull and the store's
    /// own certificate as the root), with the source's login and password. For a managed store, whether or not
    /// <c>postgres.network.role</c> lists <c>sources</c> yet (<see cref="RemoteAlertSourceString.SourcesListed"/>); null for a store
    /// Darling does not manage, which gets <see cref="ExternalAlertSourceAdmin.BuildRemoteSourceConnectionString"/>. Pure: nothing is written or kept.
    /// </summary>
    internal static RemoteAlertSourceString? BuildRemoteAlertSourceConnectionString(PostgresConfig? postgres, string roleName, string password)
    {
        if (postgres is null || !postgres.Managed)
        {
            return null;
        }

        var roles = DarlingNetwork.NormalizeNetworkRoles(postgres.Network?.Role);
        var sourcesListed = roles is not null && roles.Contains(DarlingManagedPostgres.AlertSourcesNetworkToken, StringComparer.Ordinal);
        var certificatePath = ManagedStoreCertificatePath(DarlingManagedPostgres.ResolveDataDirectory(postgres));
        return new RemoteAlertSourceString(
            BuildViewerConnectionString(ResolveViewerHost(postgres.Network?.Listen), postgres.Port, roleName, password, certificatePath),
            certificatePath,
            sourcesListed);
    }

    /// <summary>
    /// The add and rotate text's note on a source that runs on another machine (#5654): whether the store admits alert source
    /// logins from the network now, and if not, the one change that does. On the managed store that is the <c>sources</c> token
    /// in <c>postgres.network.role</c>, which writes <c>hostssl darling +darling_alert_sources &lt;allowFrom&gt; scram-sha-256</c>
    /// into the managed pg_hba block; the suggested value keeps every role the field admits today. A bring-your-own store's own
    /// pg_hba.conf decides, so the note names the line to add there. Pure.
    /// <para><paramref name="groupExtras"/> are the roles besides the source logins that are members of the group at any depth
    /// (<see cref="DarlingManagedRoles.ReadAlertSourceGroupExtrasAsync"/>), which a <c>+</c> line admits too. Each is named:
    /// on the managed store the verb has just taken the alert source line out of pg_hba.conf and reloaded the server
    /// (<see cref="DarlingManagedPostgres.DropAlertSourcePgHbaLineAsync"/>), or, when <paramref name="lineDropFailure"/> says
    /// it could not, the note says the line written at the last start stays live until the service restarts. A
    /// bring-your-own store gets a <c>reject</c> line for each, to go above the group line.</para>
    /// </summary>
    internal static IReadOnlyList<string> BuildAlertSourceNetworkNote(PostgresConfig? postgres, IReadOnlyList<string>? groupExtras = null, string? lineDropFailure = null)
    {
        var lines = BuildAlertSourceNetworkNoteCore(postgres);
        if (groupExtras is not { Count: > 0 })
        {
            return lines;
        }

        var group = DarlingManagedRoles.AlertSourceGroupRoleName;
        var named = string.Join(", ", groupExtras.Select(role => $"'{role}'"));
        var all = new List<string>(lines)
        {
            $"These roles are members of {group} too, directly or through a source login, and could not be removed (PostgreSQL 16 makes a role that is not a superuser a member of each role it creates): {named}.",
        };
        if (postgres is { Managed: true })
        {
            all.Add(lineDropFailure is null
                ? $"The managed pg_hba block now holds no +{group} line (the verb took it out and reloaded pg_hba.conf if it was there), so no source connects from another machine. A superuser revokes the membership; each service start checks again and writes the line back only when no such role remains."
                : $"The +{group} line could not be taken out of the live pg_hba rules here ({lineDropFailure}). The line written at the last service start stays live, and admits these roles from the allowed range, until the service restarts: restart it now, or have a superuser revoke the membership.");
        }
        else
        {
            all.Add($"A +{group} line admits them too. Put these lines ABOVE it, so they cannot connect from that range:");
            all.AddRange(groupExtras.Select(role => $"  hostssl <database> {QuotePgHbaRole(role)} <range> reject"));
        }

        return all;
    }

    private static string QuotePgHbaRole(string role) => DarlingManagedPostgres.QuotePgHbaName(role);

    private static IReadOnlyList<string> BuildAlertSourceNetworkNoteCore(PostgresConfig? postgres)
    {
        const string token = "sources";
        if (postgres is null)
        {
            return new[] { $"A source on another machine is admitted only when postgres.network.role lists \"{token}\" (see the README's \"Alert sources on another machine\")." };
        }

        if (!postgres.Managed)
        {
            return new[]
            {
                $"This store is your own PostgreSQL, so its pg_hba.conf decides who connects from another machine. This line admits, from one range over TLS, each role that is a member of {DarlingManagedRoles.AlertSourceGroupRoleName} directly or through another role; Darling keeps those members to the registered alert source logins and names any other it cannot remove:",
                $"  hostssl <database> +{DarlingManagedRoles.AlertSourceGroupRoleName} <range> scram-sha-256",
            };
        }

        var network = postgres.Network;
        var roles = DarlingNetwork.NormalizeNetworkRoles(network?.Role);
        var exposed = DarlingNetwork.IsExposedListenAddress(network?.Listen);

        if (roles is not null && roles.Contains(token, StringComparer.Ordinal) && exposed)
        {
            return new[]
            {
                $"postgres.network.role lists \"{token}\", so a source on another machine connects with TLS from {network!.AllowFrom} (postgres.network.allowFrom), to {network.Listen}.",
            };
        }

        var lines = new List<string>();
        if (roles is null)
        {
            lines.Add($"postgres.network.role '{network?.Role}' is not valid, so the store admits no connection from the network.");
            lines.Add($"To admit alert sources from another machine, set \"role\": \"viewer,{token}\" in postgres.network.");
        }
        else if (!roles.Contains(token, StringComparer.Ordinal))
        {
            var suggested = string.Join(",", roles.Append(token));
            lines.Add($"postgres.network.role does not list \"{token}\", so the store admits no alert source login from another machine.");
            lines.Add($"To admit them, set \"role\": \"{suggested}\" in postgres.network (it keeps the roles admitted now).");
        }
        else
        {
            lines.Add($"postgres.network.role lists \"{token}\", but postgres.network.listen is not a network address, so the store is reachable only from this machine.");
        }

        if (!exposed)
        {
            lines.Add("postgres.network.listen and allowFrom must also be set: the store listens on that address and admits only that range.");
        }

        lines.Add("A service restart applies the change. The source then connects with TLS from the postgres.network.allowFrom range.");
        return lines;
    }

    /// <summary>Prints the source table. No secret is in it.</summary>
    internal static int PrintAlertSourceList(IReadOnlyList<ExternalAlertSourceAdmin.SourceRow>? rows, TextWriter output, TextWriter error)
    {
        if (rows is null)
        {
            error.WriteLine("This store has no external alert tables yet. Start the Darling service once so it upgrades the store, then run this again.");
            return CollectorToggleExitCode.UsageOrConfig;
        }

        output.WriteLine();
        if (rows.Count == 0)
        {
            output.WriteLine("No alert sources. --add-alert-source <name> makes one.");
            output.WriteLine();
            return CollectorToggleExitCode.Success;
        }

        var nameWidth = Math.Max("SOURCE".Length, rows.Max(r => r.Name.Length));
        output.WriteLine($"{"SOURCE".PadRight(nameWidth)}  {"STATE",-8}  {"CREATED (UTC)",-16}  {"LAST ALERT SENT (UTC)",-21}  UNDELIVERED");
        foreach (var row in rows)
        {
            output.WriteLine(
                $"{row.Name.PadRight(nameWidth)}  {(row.Enabled ? "enabled" : "disabled"),-8}  "
                + $"{row.CreatedAt.UtcDateTime.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture),-16}  "
                + $"{(row.LastSubmit is { } last ? last.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) : "never"),-21}  {row.Undelivered}");
        }

        output.WriteLine();
        output.WriteLine("The last alert sent and the undelivered count come from the queue rows the store still keeps.");
        output.WriteLine();
        return CollectorToggleExitCode.Success;
    }

    /* ───────────────────── --enable-collector / --disable-collector (#3752) ───────────────────── */

    /// <summary>
    /// What the collector toggle verbs print when their arguments do not parse or name no known collector — to
    /// STDOUT, per the [#2097] lesson <see cref="AddServerUsageText"/> follows: a verb that explains itself only
    /// on STDERR reads as hung in the ISE and some integrated terminals. The one-line refusal itself still goes
    /// to STDERR, where a script's error stream expects it. Ends with the collector list, because the commonest
    /// way to arrive here is a misspelled name and the fix is to see the real ones.
    /// </summary>
    public static string CollectorToggleUsageText() =>
        "Usage:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --enable-collector <collector> [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --disable-collector <collector> [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
        Environment.NewLine +
        "<collector> is a collector name as collection health reports it (long_query_completions, wait_stats, ...)." + Environment.NewLine +
        "Without --server the change is FLEET-WIDE (the schedule row with no server); --server <server> writes that" + Environment.NewLine +
        "server's own row instead (its display name or storage name, as the Viewer and the MCP tools show it)." + Environment.NewLine +
        "Only the enabled flag is written; a frequency or retention override already on the row is kept." + Environment.NewLine +
        Environment.NewLine +
        "Known collectors (\"ships OFF\" = opt-in, like long_query_completions, whose enabling creates its Extended Events session on the monitored servers (on Azure SQL Database, in each monitored database) and whose disabling drops it):" + Environment.NewLine +
        KnownCollectorsText();

    /// <summary>
    /// The collector names the verbs accept — <see cref="CollectorScheduleDefaults.All"/>'s keys, sorted, two
    /// spaces in, wrapped so a 60-name list is a paragraph rather than a screen. The opt-in ones are tagged,
    /// because they are the reason the verb exists. Pure, so the listing pins.
    /// </summary>
    internal static string KnownCollectorsText() => KnownCollectorsText(null);

    /// <summary>
    /// <see cref="KnownCollectorsText()"/> over the collectors <paramref name="include"/> keeps (all of them when it is null), so
    /// <see cref="CollectorRunAtUsageText"/> lists only the ones a run time can be set on. Pure.
    /// </summary>
    internal static string KnownCollectorsText(Func<string, CollectorScheduleDefaults.Entry, bool>? include)
    {
        var names = CollectorScheduleDefaults.All
            .Where(kv => include is null || include(kv.Key, kv.Value))
            .OrderBy(kv => kv.Key, StringComparer.Ordinal)
            .Select(kv => kv.Value.DefaultEnabled ? kv.Key : kv.Key + " (ships OFF)")
            .ToList();

        var lines = new List<string>();
        var current = new System.Text.StringBuilder();
        foreach (var name in names)
        {
            if (current.Length > 0 && current.Length + name.Length + 2 > 100)
            {
                lines.Add("  " + current.ToString().TrimEnd(',', ' '));
                current.Clear();
            }

            current.Append(name).Append(", ");
        }

        if (current.Length > 0)
        {
            lines.Add("  " + current.ToString().TrimEnd(',', ' '));
        }

        return string.Join(Environment.NewLine, lines);
    }

    /// <summary>
    /// The dictionary's OWN spelling of a collector name the operator typed, or null when no collector matches.
    /// <see cref="CollectorScheduleDefaults.All"/> looks names up case-insensitively and so does the runner's
    /// <c>StoreConfigProvider.ResolveSchedule</c> — but the store's two partial unique indexes on
    /// <c>config_collector_schedules</c> compare <c>collector_name</c> exactly, so <c>Wait_Stats</c> and
    /// <c>wait_stats</c> would be TWO fleet rows and the resolver's first-match would pick one by row order.
    /// Writing the canonical key makes the CLI's row the same row the Viewer writes. Pure.
    /// </summary>
    internal static string? CanonicalCollectorName(string? typed)
    {
        if (string.IsNullOrWhiteSpace(typed))
        {
            return null;
        }

        var wanted = typed.Trim();
        foreach (var key in CollectorScheduleDefaults.All.Keys)
        {
            if (string.Equals(key, wanted, StringComparison.OrdinalIgnoreCase))
            {
                return key;
            }
        }

        return null;
    }

    /// <summary>
    /// Parses the toggle verbs' trailing arguments STRICTLY — the #1581 posture
    /// <see cref="TryParseExportViewerConfigArgs"/> takes: never guess. Exactly one bare argument (the collector
    /// name); <c>--server &lt;name&gt;</c> and <c>--config &lt;path&gt;</c> each take a value; anything else
    /// starting with '-' is refused rather than taken as a name, because a typo'd flag that became a collector
    /// name would be refused one step later with a LESS useful message, and a bare <c>--server</c> with no value
    /// would otherwise swallow the next flag as a server name. Pure so the grammar pins. Returns false with a
    /// ready-to-print <paramref name="errorMessage"/>.
    /// </summary>
    /// <param name="verb">The verb as typed (for the messages).</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static bool TryParseCollectorToggleArgs(
        string verb, string[] rest, out string? collectorName, out string? serverName, out string? configPath, out string? errorMessage)
    {
        collectorName = null;
        serverName = null;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--server", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--server needs a server name: {verb} <collector> --server <display name or storage name>";
                    return false;
                }

                serverName = rest[++i];
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <collector> --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (collectorName is not null)
            {
                errorMessage = $"{verb} takes ONE collector name; got '{collectorName}' and '{arg}'.";
                return false;
            }

            collectorName = arg;
        }

        if (string.IsNullOrWhiteSpace(collectorName))
        {
            errorMessage = $"{verb} needs a collector name.";
            return false;
        }

        return true;
    }

    /// <summary>
    /// The store command the verb stands in for: the <c>enable_collector</c> / <c>disable_collector</c> row the
    /// command plane (<c>config.config_command</c>, #1262 Stage 2) carries for the same request, minus the queue.
    /// <c>CommandId</c> 0 because no row exists; <c>RequestedBy</c> names the surface. Internal so a pin can hold
    /// the verb's command to the shape the executor's own tests feed <see cref="DarlingCommandExecutor.ResolvePlan"/>.
    /// </summary>
    internal static ClaimedCommand BuildCollectorToggleCommand(bool enable, string collectorName, int? serverId) =>
        new(
            CommandId: 0,
            CommandType: enable ? "enable_collector" : "disable_collector",
            TargetServerId: serverId,
            ArgsJson: JsonSerializer.Serialize(new { collector_name = collectorName }),
            RequestedBy: "cli");

    /// <summary>
    /// The plan the verb executes — <see cref="DarlingCommandExecutor.ResolvePlan"/> over
    /// <see cref="BuildCollectorToggleCommand"/>, nothing else. This is the whole of the ONE-WRITE-PATH claim:
    /// the SQL, its parameters, the success status and the "unknown collector" refusal are the executor's, and a
    /// test holds this equal to the executor's plan for the same inputs. Pure.
    /// </summary>
    internal static CommandPlan PlanCollectorToggle(bool enable, string collectorName, int? serverId) =>
        DarlingCommandExecutor.ResolvePlan(BuildCollectorToggleCommand(enable, collectorName, serverId));

    /// <summary>
    /// The read-back after the write: every override row for the collector, both scopes, each per-server row
    /// labelled from the registry (display name, else storage name; a server_id with no registry row — a server
    /// that has never connected — prints as its id). Matched on <c>lower()</c> because that is how the runner's
    /// <c>ResolveSchedule</c> matches, so what prints is what the service will resolve, including any mixed-case
    /// row an older writer left. Schema-qualified like the executor's write, so it does not depend on the
    /// connection's search_path. $1 collector_name. Internal const so Darling.Tests can pin the dialect.
    /// </summary>
    internal const string CollectorScheduleReadbackSql = @"
SELECT cs.server_id, cs.collector_name, cs.frequency_minutes, cs.retention_days, cs.enabled, cs.databases,
       COALESCE(s.display_name, s.server_name) AS server_label, s.server_name
FROM config.config_collector_schedules cs
LEFT JOIN collect.servers s ON s.server_id = cs.server_id
WHERE ($1::text IS NULL OR lower(cs.collector_name) = lower($1))
ORDER BY cs.server_id NULLS FIRST, server_label, cs.server_id";

    /// <summary>One <c>config_collector_schedules</c> row as the verb reads it back: the service's
    /// <see cref="ScheduleOverride"/> columns plus the registry label the operator knows the server by, and the storage name
    /// (<c>ServerName</c>) the server resolver accepts, which the label ("Display (Storage)") is not.</summary>
    internal sealed record CollectorScheduleReadbackRow(
        int? ServerId, string CollectorName, int? FrequencyMinutes, int? RetentionDays, bool? Enabled,
        IReadOnlyList<string>? Databases, string? ServerLabel, string? ServerName = null);

    internal static async Task<List<CollectorScheduleReadbackRow>> ReadCollectorScheduleRowsAsync(
        NpgsqlDataSource postgres, string? collectorName, CancellationToken cancellationToken)
    {
        var rows = new List<CollectorScheduleReadbackRow>();
        /* The deadline is written ON the construction, as every CLI store command in this file writes it: the
           #2874 straggler census counts this file's sites and reads the initializer from the construction span,
           so a deadline assigned a statement later would be a site it cannot certify. */
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(CollectorScheduleReadbackSql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)collectorName ?? DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CollectorScheduleReadbackRow(
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                /* V125 (#3477): NULL and an empty array are different readings — keep both, as the service's
                   ReadScheduleOverridesAsync does, so the printout says which one the row carries. */
                reader.IsDBNull(5) ? null : reader.GetFieldValue<string[]>(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return rows;
    }

    /// <summary>
    /// The read-back of the collector's run times (#4938): the rows of <c>config.config_collector_run_times</c> for the
    /// collector, both scopes, each per-server row labelled from the registry the way <see cref="CollectorScheduleReadbackSql"/>
    /// labels it. Its own read, because a run time is not a column of the schedule rows (the viewer's schedule Save deletes and
    /// re-inserts those rows). Matched on <c>lower()</c> like the schedule read-back, and schema-qualified, so a 42P01 from it can
    /// only mean this table is missing. $1 collector_name. Internal const so Darling.Tests can pin the dialect.
    /// </summary>
    internal const string CollectorRunTimeReadbackSql = @"
SELECT rt.server_id, rt.collector_name, rt.run_at_minute, COALESCE(s.display_name, s.server_name) AS server_label
FROM config.config_collector_run_times rt
LEFT JOIN collect.servers s ON s.server_id = rt.server_id
WHERE ($1::text IS NULL OR lower(rt.collector_name) = lower($1))
ORDER BY rt.server_id NULLS FIRST, server_label, rt.server_id";

    /// <summary>One <c>config_collector_run_times</c> row as the verb reads it back, with the registry label the operator knows
    /// the server by. <see cref="RunAtMinute"/> is minutes after midnight on the server's clock, or -1 on a server row for
    /// "no fixed time on this server".</summary>
    internal sealed record CollectorRunTimeReadbackRow(int? ServerId, string CollectorName, int RunAtMinute, string? ServerLabel);

    /// <summary>
    /// Reads the collector's run-time rows (#4938). A store the service has not migrated to V160 yet has no such table, which is
    /// "no run times" (what every collector had before it existed) and not a failure: the toggle verbs work against a store older
    /// than the binary, so their read-back must not fail on a store whose write succeeded. The state code, not the message text,
    /// is what is matched: lc_messages is not always English. Any other failure propagates.
    /// </summary>
    internal static async Task<List<CollectorRunTimeReadbackRow>> ReadCollectorRunTimeRowsAsync(
        NpgsqlDataSource postgres, string? collectorName, CancellationToken cancellationToken)
    {
        var rows = new List<CollectorRunTimeReadbackRow>();
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var command = new NpgsqlCommand(CollectorRunTimeReadbackSql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)collectorName ?? DBNull.Value });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new CollectorRunTimeReadbackRow(
                    reader.IsDBNull(0) ? null : reader.GetInt32(0),
                    reader.GetString(1),
                    reader.GetInt16(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3)));
            }
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return new List<CollectorRunTimeReadbackRow>();
        }

        return rows;
    }

    /// <summary>
    /// Renders the read-back as operator lines: the code default first (so "(default)" in a row has a number
    /// beside it), then one line per override row — scope, enabled, frequency, retention, and the database scope
    /// when the row carries one — then, when the collector has run times (#4938), one line per run-time row. PURE, so the
    /// layout pins without a store (the <see cref="FormatProbeLine"/> split).
    /// </summary>
    internal static IReadOnlyList<string> FormatCollectorScheduleRows(
        string collectorName, IReadOnlyList<CollectorScheduleReadbackRow> rows, IReadOnlyList<CollectorRunTimeReadbackRow>? runTimes = null,
        IReadOnlySet<string>? gatedRawRelations = null, bool gatedRawUnreadable = false)
    {
        var lines = new List<string>();
        var entry = CollectorScheduleDefaults.All.TryGetValue(collectorName, out var e) ? e : null;
        var defaultText = entry is null
            ? "no code default"
            : string.Format(
                CultureInfo.InvariantCulture,
                "code default: {0}, {1}-day retention, ships {2}",
                DescribeFrequency(entry.FrequencyMinutes),
                entry.RetentionDays,
                entry.DefaultEnabled ? "ON" : "OFF");
        lines.Add($"Schedule override rows in the store for {collectorName} ({defaultText}):");

        if (rows.Count == 0)
        {
            lines.Add("  (none — the code default applies everywhere)");
            AppendRunTimeLines(lines, collectorName, runTimes);
            return lines;
        }

        var rawFigureUnreadable = false;
        foreach (var row in rows)
        {
            var scope = DescribeReadbackScope(row.ServerId, row.ServerLabel);
            var frequency = row.FrequencyMinutes is int f ? DescribeFrequency(f) : "(default)";
            var retention = row.RetentionDays is int r ? string.Format(CultureInfo.InvariantCulture, "{0} days", r) : "(default)";
            /* #11043: a stored fleet retention under the baseline window is what the purge raises, so the line says the days the store keeps.
               A row above the ten-year cap (the store's cap constraint is NOT VALID, so one stored before it can still exist) is what the
               purge lowers, so the reason is the cap, not the baselines. */
            if (row.ServerId is null && row.RetentionDays is int stored
                && DarlingRetention.EffectivePurgeRetentionDays(row.CollectorName, stored) is var kept && kept != stored)
            {
                retention += CollectorScheduleBounds.RetentionFloorDays(row.CollectorName) > stored
                    ? string.Format(CultureInfo.InvariantCulture, " (the purge keeps {0} days: the anomaly baselines read that many)", kept)
                    : string.Format(CultureInfo.InvariantCulture, " (the purge keeps {0} days, the most it keeps)", kept);
            }

            /* #11043: on a TimescaleDB store the gated raw purge, not the schedule, ages out the raw rows of a collector that writes a raw
               relation, so a fleet row says the raw days apart from the retention. Their rollups follow the store's own rollup policy, not
               the retention, so the line says nothing about the rollups. */
            if (row.ServerId is null && gatedRawRelations is not null && DarlingRetention.RawKeptDays(row.CollectorName, gatedRawRelations) is int rawKept)
            {
                retention += string.Format(CultureInfo.InvariantCulture, " (raw rows: {0} days on this TimescaleDB store, whatever the retention says)", rawKept);
            }

            rawFigureUnreadable |= row.ServerId is null && gatedRawUnreadable && DarlingRetention.TargetsRawRelation(row.CollectorName);

            var line = string.Format(
                CultureInfo.InvariantCulture,
                "  {0}: enabled={1}  frequency={2}  retention={3}",
                scope, row.Enabled is bool en ? (en ? "true" : "false") : "(inherited)", frequency, retention);
            if (row.Databases is not null)
            {
                line += row.Databases.Count == 0
                    ? "  databases=[] (explicit: no scope at this level)"
                    : "  databases=[" + string.Join(", ", row.Databases) + "]";
            }

            lines.Add(line);
        }

        if (rows.Any(r => r.ServerId is not null) && rows.Any(r => r.ServerId is null))
        {
            lines.Add("  (a server's own row wins over the fleet-wide row for that server, column by column)");
        }

        /* #11043: a catalog read that failed shows no raw figure, and says so, rather than print a figure for a store it could not identify. */
        if (rawFigureUnreadable)
        {
            lines.Add("  (raw rows: " + DarlingRetention.GatedRawUnreadableNote + ")");
        }

        AppendRunTimeLines(lines, collectorName, runTimes);
        return lines;
    }

    /// <summary>The scope a read-back row is printed under: <c>fleet-wide</c>, or the server's registry label with its id, or the
    /// id alone for a server with no registry row (one that has never connected).</summary>
    private static string DescribeReadbackScope(int? serverId, string? serverLabel) =>
        serverId is null
            ? "fleet-wide"
            : string.IsNullOrEmpty(serverLabel)
                ? string.Format(CultureInfo.InvariantCulture, "server_id {0} (not in the servers registry)", serverId)
                : string.Format(CultureInfo.InvariantCulture, "{0} (server_id {1})", serverLabel, serverId);

    /// <summary>
    /// The run-time lines of the read-back (#4938): a heading and one line per run-time row (scope, then the time on the
    /// server's clock, or "none" for a server that is opted out of the fleet's time). Nothing is printed for a collector with no run
    /// time, so every other read-back reads exactly as it always has.
    /// </summary>
    private static void AppendRunTimeLines(List<string> lines, string collectorName, IReadOnlyList<CollectorRunTimeReadbackRow>? runTimes)
    {
        if (runTimes is null || runTimes.Count == 0)
        {
            return;
        }

        lines.Add($"Run times in the store for {collectorName}:");
        foreach (var runTime in runTimes)
        {
            lines.Add("  " + DescribeReadbackScope(runTime.ServerId, runTime.ServerLabel)
                + ": run_at=" + DescribeRunAt(runTime.RunAtMinute, runTime.ServerId is null));
        }
    }

    private static string DescribeFrequency(int minutes) =>
        minutes == 0 ? "on load only" : string.Format(CultureInfo.InvariantCulture, "every {0} min", minutes);

    /// <summary>
    /// A stored run time as the read-back prints it (#4938): <c>HH:MM server time</c> for a minute after midnight, and for -1 the
    /// "no fixed time" reading, which on a server's own row also says it stops the fleet's time for that server. A value outside
    /// the column's own range (a CHECK keeps it from ever being stored) prints as what it is rather than failing the read-back.
    /// </summary>
    private static string DescribeRunAt(int runAtMinute, bool fleetRow) =>
        runAtMinute == -1
            ? (fleetRow ? "none (no fixed time)" : "none (no fixed time on this server)")
            : runAtMinute is >= 0 and < 1440
                ? CollectorRunTime.Format(runAtMinute) + " server time"
                : string.Format(CultureInfo.InvariantCulture, "{0} (not a valid run time)", runAtMinute);

    /// <summary>Exit codes <see cref="ToggleCollectorAsync"/> returns for <c>--enable-collector</c> and
    /// <c>--disable-collector</c> (#4744): one code for a usage or configuration problem and another for a store that
    /// cannot be reached or refuses the change, so a script can tell them apart instead of reading every failure as a
    /// bare 1. The same idea as <see cref="CheckSettingsExitCode"/>, with the two failure kinds these verbs have.</summary>
    public static class CollectorToggleExitCode
    {
        /// <summary>The row was written and read back.</summary>
        public const int Success = 0;

        /// <summary>Bad arguments, a config that is missing or invalid, a connection string that cannot be used, a
        /// managed store's credential that is not stored or cannot be read, an unknown collector, a
        /// <c>--server</c> that names no server or more than one, or (<c>--set-collector-run-at</c> only) a store that has not
        /// been upgraded to the run-time table yet.</summary>
        public const int UsageOrConfig = 1;

        /// <summary>The store cannot be reached, or it refuses the write (or the read-back after it).</summary>
        public const int StoreUnavailable = 2;
    }

    /// <summary>
    /// <c>--enable-collector</c> / <c>--disable-collector</c> (#3752): flips one collector's <c>enabled</c> flag
    /// in <c>config.config_collector_schedules</c> — fleet-wide, or for one server with <c>--server</c> — and
    /// prints the rows read back from the store.
    ///
    /// <para><b>Why this exists.</b> <c>long_query_completions</c> is the one collector that ships OFF
    /// (<see cref="CollectorScheduleDefaults"/>, #1496 — a completion trace is not free), and enabling it is
    /// what creates its Extended Events session on the monitored servers. The only writer of that flag was the
    /// WPF Viewer's Collector Schedules window: an interactive desktop plus the <c>admin</c> role, on a product
    /// whose design point is a headless service. The MCP surface has config writers but none for schedules, and
    /// adding one there is a product decision this verb does not take.</para>
    ///
    /// <para><b>One write path.</b> The verb owns no SQL. It builds the same <see cref="ClaimedCommand"/> the
    /// store's command plane carries for <c>enable_collector</c>, asks <see cref="DarlingCommandExecutor.ResolvePlan"/>
    /// for the plan — which is where "unknown collector" is refused and where the two ON CONFLICT arbiters live —
    /// and runs that plan through the executor's own <see cref="DarlingCommandExecutor.ExecuteStoreWriteAsync(NpgsqlDataSource, CommandPlan, CancellationToken)"/>.
    /// The plan touches ONLY <c>enabled</c>, so a frequency/retention override already on the row survives, and
    /// the V17 <c>trg_bump_collector_schedules</c> trigger bumps <c>config_version</c> so the running service
    /// re-resolves schedules within one sweep. Executed in-process rather than enqueued, because a queued command
    /// needs the service RUNNING to be claimed, and an operator flipping a collector before the first start — or
    /// while the service is stopped for exactly this — would wait forever on a row nothing reads.</para>
    ///
    /// <para><b>Scope.</b> No <c>--server</c> = the fleet-wide row (<c>server_id</c> NULL), the executor's own
    /// default when a command carries no target. <c>--server</c> resolves a display name or storage name against
    /// the enabled <c>servers</c> registry the MCP read tools resolve against, by the write rule (exact case on the
    /// storage name, where the read tools also take it in another letter case),
    /// <see cref="DarlingMcpServerAdminTools.ResolveForRemoval"/> (#3541 A14): a storage name that matches one
    /// registration exactly (case-sensitive) picks it, otherwise every exact match counts, a
    /// partial match is honored only when unique, and anything ambiguous is refused with the candidates named —
    /// a first-wins partial is a coin an operator did not know was being flipped.</para>
    ///
    /// <para><b>Platform.</b> The <c>--add-server</c> posture: no Windows guard on the verb, because Windows is
    /// needed only for a MANAGED store's DPAPI credential, which is checked here; a Linux host on bring-your-own
    /// Postgres can toggle a collector. Exit codes are <see cref="CollectorToggleExitCode"/>'s (#4744): 0 when the row was written
    /// and read back; 1 on an argument, config, credential or server-resolution problem; 2 when the store cannot be
    /// reached or refuses the change (a failure reading the row back after the write included), so a script can tell
    /// its own mistake from a store that is down.</para>
    /// </summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static async Task<int> ToggleCollectorAsync(
        bool enable, string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var verb = enable ? "--enable-collector" : "--disable-collector";

        if (!TryParseCollectorToggleArgs(verb, rest, out var typedName, out var serverName, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(CollectorToggleUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* Validate the name BEFORE touching config or the store, through the executor itself: a fleet-scoped plan
           for the typed name either resolves (StoreWrite) or fails with the executor's own reason, and a typo
           never opens a connection. The canonical spelling is what gets written (see CanonicalCollectorName). */
        var collectorName = CanonicalCollectorName(typedName) ?? typedName!;
        var preflight = PlanCollectorToggle(enable, collectorName, serverId: null);
        if (preflight.Kind != CommandKind.StoreWrite)
        {
            error.WriteLine(preflight.FailReason ?? $"{verb}: the executor refused the request.");
            output.WriteLine(CollectorToggleUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        await using var dataSource = created;

        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling — {(enable ? "enable" : "disable")} a collector ({verb})");
        output.WriteLine();

        var scope = await ResolveCollectorScopeAsync(dataSource, serverName, error);
        if (scope.FailureExitCode is int scopeFailure)
        {
            return scopeFailure;
        }

        var serverId = scope.ServerId;
        var scopeLabel = scope.Label;

        /* The executor's plan for the FINAL scope — the same call the pre-flight made, now with the server
           resolved — executed through the executor's own store-write path. */
        var plan = PlanCollectorToggle(enable, collectorName, serverId);
        try
        {
            await DarlingCommandExecutor.ExecuteStoreWriteAsync(dataSource, plan, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not update the control-plane store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        output.WriteLine($"  [{(enable ? "ENABLED" : "DISABLED")}] {collectorName} — {scopeLabel} ({plan.SuccessStatus}).");
        output.WriteLine();

        return await PrintCollectorScheduleReadbackAsync(dataSource, collectorName, output, error, cancellationToken);
    }

    /// <summary>
    /// The store connection the collector schedule verbs open, <see cref="ToggleCollectorAsync"/> and
    /// <see cref="SetCollectorRunAtAsync"/>: load darling.json, check the platform for a managed store's credential, build the
    /// connection string and create the data source. One body for both, so a refusal reads the same from either verb and the
    /// store-opening call sites stay the ones <c>DarlingCliUnusableStoreConnectionTests</c> counts. Returns null after writing the
    /// reason to <paramref name="error"/>; every refusal here is <see cref="CollectorToggleExitCode.UsageOrConfig"/>. The caller
    /// disposes the data source.
    /// </summary>
    private static NpgsqlDataSource? TryCreateCollectorStoreDataSource(string verb, string? configPath, TextWriter error)
    {
        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return null;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return null;
        }

        /* The managed store credential is DPAPI, so it can only be read on Windows. Bring-your-own needs no such
           guard, which is why this is scoped to the managed store rather than the whole verb — the --add-server
           shape, for the --add-server reason. */
        if (postgres.Managed && !OperatingSystem.IsWindows())
        {
            error.WriteLine($"A managed Postgres store keeps its credential in DPAPI, so {verb} needs Windows. "
                + "A bring-your-own store (postgres.connectionString) works on any platform.");
            return null;
        }

        /* Building the store connection is where a string Npgsql cannot parse (sslmode=NotARealSslMode, say) and a
           managed credential file that cannot be read or unprotected both throw. That is a problem with the
           setting, not a crash: say so and exit with the usage-or-config code (#4744). The worker's own
           normalization goes with it: a bring-your-own string usually omits the collect/config search path, and the
           registry read below (--server) names the servers table bare, as every MCP read does. */
        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable, ensureStoreSearchPath: true))
        {
            error.WriteLine(unusable);
            return null;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            /* Written where Windows is provable in the condition itself, for the reason --add-server documents: a
               bool is not something the platform analyzer can correlate with an earlier OS guard. */
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to write a schedule to.");
            return null;
        }

        return PostgresTlsChainPolicy.CreateDataSource(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
    }

    /// <summary>What <see cref="ResolveCollectorScopeAsync"/> decided: the schedule row a verb writes, or the exit code it stops with.</summary>
    internal readonly record struct CollectorScope(int? ServerId, string Label, int? FailureExitCode, string? ServerName = null)
    {
        /// <summary>No <c>--server</c>: the fleet-wide row (<c>server_id</c> NULL).</summary>
        public static CollectorScope Fleet { get; } = new(null, "fleet-wide", null);

        /// <summary>The server could not be resolved, so nothing is written and the verb returns <paramref name="exitCode"/>.</summary>
        public static CollectorScope Failed(int exitCode) => new(null, string.Empty, exitCode);
    }

    /// <summary>
    /// The scope of a collector schedule write, shared by <see cref="ToggleCollectorAsync"/> and <see cref="SetCollectorRunAtAsync"/>:
    /// no <c>--server</c> is the fleet-wide row; a name is resolved against the enabled <c>servers</c> registry by the WRITE rule,
    /// <see cref="DarlingMcpServerAdminTools.ResolveForRemoval"/> (#3541 A14), and a miss or an ambiguous partial name is refused
    /// with the candidates named and "Nothing was changed." The one place either verb resolves a server, so the two cannot learn
    /// different rules.
    /// </summary>
    internal static async Task<CollectorScope> ResolveCollectorScopeAsync(NpgsqlDataSource dataSource, string? serverName, TextWriter error)
    {
        if (serverName is null)
        {
            return CollectorScope.Fleet;
        }

        List<RegisteredServer> servers;
        try
        {
            servers = await DarlingServerResolver.LoadEnabledAsync(dataSource, CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not read the servers registry from the store: {ex.Message}");
            return CollectorScope.Failed(CollectorToggleExitCode.StoreUnavailable);
        }

        var target = DarlingMcpServerAdminTools.ResolveForRemoval(servers, serverName, nameClash: NameClash.Refuse);
        if (target.Candidates.Count == 0)
        {
            /* The read resolver's miss message: the local listing (a typo is the commonest miss) plus the
               #2339 peer disclosure when another store declares coverage of the name. The resolver hands it
               back as the `invalid` envelope since #3739; stderr is TEXT, so the sentence is read out of it. */
            var (_, missMessage) = DarlingServerResolver.ResolveOrError(servers, serverName);
            error.WriteLine(missMessage is null ? $"Could not resolve server '{serverName}'." : McpHelpers.ErrorMessageOf(missMessage));
            error.WriteLine("Nothing was changed.");
            return CollectorScope.Failed(CollectorToggleExitCode.UsageOrConfig);
        }

        if (target.Candidates.Count > 1)
        {
            error.WriteLine(
                $"'{serverName}' matches {target.Candidates.Count} servers " +
                $"({(target.MatchedBy == "exact" ? "the same name on more than one registration" : "as a partial name")}); nothing was changed. " +
                "Re-run with ONE candidate's full storage name:");
            foreach (var candidate in target.Candidates)
            {
                error.WriteLine(string.IsNullOrEmpty(candidate.DisplayName) || candidate.DisplayName == candidate.ServerName
                    ? $"  {candidate.ServerName}"
                    : $"  {candidate.DisplayName} ({candidate.ServerName})");
            }

            return CollectorScope.Failed(CollectorToggleExitCode.UsageOrConfig);
        }

        var resolved = target.Candidates[0];
        var scopeLabel = string.IsNullOrEmpty(resolved.DisplayName) || resolved.DisplayName == resolved.ServerName
            ? resolved.ServerName
            : $"{resolved.DisplayName} ({resolved.ServerName})";
        return new CollectorScope(resolved.ServerId, scopeLabel, null, resolved.ServerName);
    }

    /// <summary>
    /// The read-back both collector schedule verbs end with: every override row for the collector, printed, then the line that says
    /// no restart is needed. Returns <see cref="CollectorToggleExitCode.Success"/>, or
    /// <see cref="CollectorToggleExitCode.StoreUnavailable"/> when the rows cannot be read back (the write is already committed).
    /// </summary>
    private static async Task<int> PrintCollectorScheduleReadbackAsync(
        NpgsqlDataSource dataSource, string collectorName, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        /* Read back rather than echo: the rows are what the service will resolve, and printing the input would
           say nothing about a frequency override the write preserved or a per-server row the fleet row does not
           govern. A failure HERE is reported as what it is — the write is already committed. */
        List<CollectorScheduleReadbackRow> rows;
        List<CollectorRunTimeReadbackRow> runTimes;
        try
        {
            rows = await ReadCollectorScheduleRowsAsync(dataSource, collectorName, cancellationToken);
            runTimes = await ReadCollectorRunTimeRowsAsync(dataSource, collectorName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"The schedule write succeeded, but reading the rows back failed: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        /* #11043: the store is asked which raw relations the gated raw purge owns only for a collector that writes one. */
        IReadOnlySet<string>? gatedRawRelations = null;
        var gatedRawUnreadable = false;
        if (DarlingRetention.TargetsRawRelation(collectorName))
        {
            (gatedRawRelations, gatedRawUnreadable) = await DarlingRetention.ReadGatedRawForDisplayAsync(dataSource, cancellationToken);
        }

        foreach (var line in FormatCollectorScheduleRows(collectorName, rows, runTimes, gatedRawRelations, gatedRawUnreadable))
        {
            output.WriteLine(line);
        }

        output.WriteLine();
        /* The schedule write bumps config_version through trg_bump_collector_schedules, which the worker polls
           every sweep — so say the restart is unnecessary rather than leaving them to wonder (the --add-server line). */
        output.WriteLine("The running service re-resolves its schedules on its next config poll; no restart is needed.");
        return CollectorToggleExitCode.Success;
    }

    /* ───────────────────── --set-collector-run-at (#4938) ───────────────────── */

    /// <summary>
    /// What <c>--set-collector-run-at</c> prints when its arguments do not parse, name no known collector or carry a time that is not
    /// <c>HH:MM</c>, <c>none</c> or <c>default</c>: to STDOUT, as <see cref="CollectorToggleUsageText"/> does, with the one-line refusal
    /// itself on STDERR. It lists the collectors that run once a day or less often by default, because those are the ones the verb
    /// accepts (a frequency override can make another one daily, and the verb judges that against the store).
    /// </summary>
    public static string CollectorRunAtUsageText() =>
        "Usage:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --set-collector-run-at <collector> <HH:MM|none|default> [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
        Environment.NewLine +
        "<collector> is a collector name as collection health reports it, one that runs once a day or less often." + Environment.NewLine +
        "HH:MM is a 24-hour time of day, 00:00 to 23:59, on the monitored server's own clock (server time): the collector starts in" + Environment.NewLine +
        "that hour instead of whenever the service happened to start. Each server starts at its own minute inside the hour, so a" + Environment.NewLine +
        "fleet-wide time does not start every server at once." + Environment.NewLine +
        "none stops a fixed time: on a server's own row it keeps the fleet's time from applying to that server, and on the fleet-wide" + Environment.NewLine +
        "row it clears the time." + Environment.NewLine +
        "default clears the row's time, so the next level applies again (a server's row falls back to the fleet-wide time)." + Environment.NewLine +
        "Without --server the change is FLEET-WIDE (the schedule row with no server); --server <server> writes that server's own row" + Environment.NewLine +
        "instead (its display name or storage name, as the Viewer and the MCP tools show it)." + Environment.NewLine +
        "Only the run time is written; the enabled flag, frequency and retention already on the row are kept. A time on a collector that" + Environment.NewLine +
        "runs more often than once a day is refused: change its frequency, or clear the time." + Environment.NewLine +
        Environment.NewLine +
        "Collectors that run once a day or less often by default (\"ships OFF\" = opt-in):" + Environment.NewLine +
        KnownCollectorsText((name, _) => CollectorRunTime.AllowsRunAt(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            CollectorScheduleDefaults.ResolveFrequencyMinutes(name, null, null, runAtSet: true))));

    /// <summary>
    /// Parses <c>--set-collector-run-at</c>'s trailing arguments STRICTLY, the posture <see cref="TryParseCollectorToggleArgs"/> takes:
    /// exactly two bare arguments, the collector name and then the time (<c>HH:MM</c>, <c>none</c> or <c>default</c>, which the plan
    /// checks, not this grammar), plus <c>--server &lt;name&gt;</c> and <c>--config &lt;path&gt;</c>, each taking a value, in any order.
    /// Anything else starting with '-' is refused rather than taken as a name or a time. Pure, so the grammar pins. Returns false with
    /// a ready-to-print <paramref name="errorMessage"/> that names <paramref name="verb"/>.
    /// </summary>
    /// <param name="verb">The verb as typed (for the messages).</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static bool TryParseCollectorRunAtArgs(
        string verb, string[] rest, out string? collectorName, out string? runAt, out string? serverName, out string? configPath, out string? errorMessage)
    {
        collectorName = null;
        runAt = null;
        serverName = null;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--server", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--server needs a server name: {verb} <collector> <HH:MM|none|default> --server <display name or storage name>";
                    return false;
                }

                serverName = rest[++i];
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <collector> <HH:MM|none|default> --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (collectorName is null)
            {
                collectorName = arg;
                continue;
            }

            if (runAt is null)
            {
                runAt = arg;
                continue;
            }

            errorMessage = $"{verb} takes ONE collector name and ONE time; got '{collectorName}', '{runAt}' and '{arg}'.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(collectorName))
        {
            errorMessage = $"{verb} needs a collector name and a time.";
            return false;
        }

        if (runAt is null)
        {
            errorMessage = $"{verb} needs a time: HH:MM, none or default.";
            return false;
        }

        return true;
    }

    /// <summary>
    /// The store command this verb stands in for: the <c>set_collector_run_at</c> row the command plane carries for the same request,
    /// minus the queue (<see cref="BuildCollectorToggleCommand"/>'s shape). <c>CommandId</c> 0 because no row exists, <c>RequestedBy</c>
    /// names the surface, and <paramref name="runAt"/> is the text as typed, which the plan reads.
    /// </summary>
    internal static ClaimedCommand BuildCollectorRunAtCommand(string collectorName, string runAt, int? serverId) =>
        new(
            CommandId: 0,
            CommandType: "set_collector_run_at",
            TargetServerId: serverId,
            ArgsJson: JsonSerializer.Serialize(new { collector_name = collectorName, run_at = runAt }),
            RequestedBy: "cli");

    /// <summary>
    /// The plan the verb executes: <see cref="DarlingCommandExecutor.ResolvePlan"/> over <see cref="BuildCollectorRunAtCommand"/>,
    /// nothing else, so the verb owns no SQL and the refusals ("unknown collector", a time that is not <c>HH:MM</c>) are the
    /// executor's. A test holds this equal to the executor's plan for the same inputs. Pure.
    /// </summary>
    internal static CommandPlan PlanCollectorRunAt(string collectorName, string runAt, int? serverId) =>
        DarlingCommandExecutor.ResolvePlan(BuildCollectorRunAtCommand(collectorName, runAt, serverId));

    /// <summary>
    /// The interval, in minutes, a run time would be judged against for the row the verb writes: the target row's frequency, else
    /// (for a server) the fleet row's, else the code default, by <see cref="CollectorScheduleDefaults.ResolveFrequencyMinutes"/>, the
    /// rule the service schedules by, then <see cref="CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes"/> so an on-load
    /// collector counts as a daily one. Pure over the rows <see cref="ReadCollectorScheduleRowsAsync"/> read.
    /// </summary>
    internal static int ResolveRunAtInterval(string collectorName, int? serverId, IReadOnlyList<CollectorScheduleReadbackRow> rows)
    {
        var fleet = rows.FirstOrDefault(r => r.ServerId is null);
        var server = serverId is int id ? rows.FirstOrDefault(r => r.ServerId == id) : null;
        /* #11009: the interval is judged for a run time being written, so a server_config row with no frequency counts as daily. */
        var frequency = CollectorScheduleDefaults.ResolveFrequencyMinutes(collectorName, server?.FrequencyMinutes, fleet?.FrequencyMinutes, runAtSet: true);
        return CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(frequency);
    }

    /// <summary>
    /// The refusal for a time of day on a collector whose interval, for the row being written, is not a whole number of days
    /// (<see cref="CollectorRunTime.AllowsRunAt"/> over <see cref="ResolveRunAtInterval"/>), or null when the time is fine. One rule for
    /// <c>--set-collector-run-at</c> and the MCP <c>set_collector_run_at</c> tool (#6227). Pure over the rows already read.
    /// </summary>
    internal static string? RunAtIntervalRefusal(string collectorName, int? serverId, IReadOnlyList<CollectorScheduleReadbackRow> rows)
    {
        var interval = ResolveRunAtInterval(collectorName, serverId, rows);
        return CollectorRunTime.AllowsRunAt(interval) ? null : CollectorRunTime.IntervalRefusalMessage(collectorName, interval);
    }

    /// <summary>
    /// <c>--set-collector-run-at</c> (#4938): sets, stops or clears the time of day a once-a-day collector runs, in
    /// <c>config.config_collector_run_times</c>, fleet-wide or for one server with <c>--server</c>, and prints the rows
    /// read back from the store.
    ///
    /// <para><b>Same shape as the toggle verbs.</b> It parses strictly, checks the collector name and the time through the executor's
    /// own plan before it touches config or the store, opens the store through the one shared body
    /// (<see cref="TryCreateCollectorStoreDataSource"/>), resolves <c>--server</c> through the one shared resolver
    /// (<see cref="ResolveCollectorScopeAsync"/>), writes the executor's plan through
    /// <see cref="DarlingCommandExecutor.ExecuteStoreWriteAsync(NpgsqlDataSource, CommandPlan, CancellationToken)"/>, and reads the rows back.
    /// The verb owns no SQL. The run time has a table of its own, so the plan never touches a schedule row (the enabled flag, frequency
    /// and retention are neither read nor written), and the table's <c>trg_bump_collector_run_times</c> trigger bumps <c>config_version</c>
    /// so the running service re-resolves within one sweep.</para>
    ///
    /// <para><b>The interval check.</b> A time is accepted only when the collector's interval, for the row being written, is a whole
    /// number of days (<see cref="CollectorRunTime.AllowsRunAt"/>): the target row's frequency, else the fleet row's, else the code
    /// default (<see cref="ResolveRunAtInterval"/>). Otherwise it is refused with <see cref="CollectorRunTime.IntervalRefusalMessage"/>,
    /// the text the Viewer shows, and exit code 1; nothing is written. <c>none</c> and <c>default</c> are never refused, because clearing
    /// is the remedy that refusal names.</para>
    ///
    /// <para>Exit codes are <see cref="CollectorToggleExitCode"/>'s: 0 when the row was written and read back; 1 on an argument, config,
    /// time, interval, credential or server-resolution problem, or when the store has not been upgraded to the run-time table yet
    /// (<see cref="RunTimeTableMissingMessage"/>: nothing is written, and the service migrates the store when it starts); 2 when the
    /// store cannot be reached or refuses the change for any other reason.</para>
    /// </summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static async Task<int> SetCollectorRunAtAsync(
        string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        const string Verb = "--set-collector-run-at";

        if (!TryParseCollectorRunAtArgs(Verb, rest, out var typedName, out var runAtText, out var serverName, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(CollectorRunAtUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* Validate the name and the time BEFORE touching config or the store, through the executor itself: a fleet-scoped plan either
           resolves (StoreWrite) or fails with the executor's own reason, so a typo or a bad time never opens a connection. The
           canonical spelling of the name is what gets written (see CanonicalCollectorName). */
        var collectorName = CanonicalCollectorName(typedName) ?? typedName!;
        var preflight = PlanCollectorRunAt(collectorName, runAtText!, serverId: null);
        if (preflight.Kind != CommandKind.StoreWrite)
        {
            error.WriteLine(preflight.FailReason ?? $"{Verb}: the executor refused the request.");
            output.WriteLine(CollectorRunAtUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(Verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        await using var dataSource = created;

        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling — set a collector's run time ({Verb})");
        output.WriteLine();

        var scope = await ResolveCollectorScopeAsync(dataSource, serverName, error);
        if (scope.FailureExitCode is int scopeFailure)
        {
            return scopeFailure;
        }

        /* The interval check, for a time only. It reads the rows through the toggle verbs' own read-back, before anything is written. */
        var isTime = CollectorRunTime.TryParse(runAtText, out var minuteOfDay);
        if (isTime)
        {
            List<CollectorScheduleReadbackRow> existing;
            try
            {
                existing = await ReadCollectorScheduleRowsAsync(dataSource, collectorName, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"Could not read the schedule rows from the store: {ex.Message}");
                return CollectorToggleExitCode.StoreUnavailable;
            }

            if (RunAtIntervalRefusal(collectorName, scope.ServerId, existing) is string intervalRefusal)
            {
                error.WriteLine(intervalRefusal);
                error.WriteLine("Nothing was changed.");
                return CollectorToggleExitCode.UsageOrConfig;
            }
        }

        /* The executor's plan for the FINAL scope, executed through the executor's own store-write path. */
        var plan = PlanCollectorRunAt(collectorName, runAtText!, scope.ServerId);
        try
        {
            await DarlingCommandExecutor.ExecuteStoreWriteAsync(dataSource, plan, cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            /* The plan names the run-time table and no other table a store can lack, so an undefined table here is a store
               the service has not migrated to it yet (V160), and the one statement wrote nothing. The toggle verbs read such a
               store back without it; this verb cannot write without it, so it says why in plain words and exits with the code
               of its other refusals of a store that is not ready. The state code, not the message text, is what is matched:
               lc_messages is not always English. */
            error.WriteLine(RunTimeTableMissingMessage(Verb));
            error.WriteLine("Nothing was changed.");
            return CollectorToggleExitCode.UsageOrConfig;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not update the control-plane store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        var cleared = plan.SuccessStatus.Contains("cleared", StringComparison.Ordinal);
        var detail = cleared
            ? "run time cleared"
            : isTime
                ? $"run at {CollectorRunTime.Format(minuteOfDay)} server time"
                : "no fixed run time on this server";
        output.WriteLine($"  [{(cleared ? "CLEARED" : "SET")}] {collectorName} — {scope.Label} ({detail}).");
        output.WriteLine();

        return await PrintCollectorScheduleReadbackAsync(dataSource, collectorName, output, error, cancellationToken);
    }

    /* ───────────────────── --set-collector-frequency / --set-collector-retention (#6227) ───────────────────── */

    private static string ColumnVerb(CollectorScheduleColumn column) =>
        column == CollectorScheduleColumn.FrequencyMinutes ? "--set-collector-frequency" : "--set-collector-retention";

    private static string ColumnValueLabel(CollectorScheduleColumn column) =>
        column == CollectorScheduleColumn.FrequencyMinutes ? "<minutes|default>" : "<days|default>";

    /// <summary>
    /// What <c>--set-collector-frequency</c> / <c>--set-collector-retention</c> print when their arguments do not parse or the executor
    /// refuses them: to STDOUT, as <see cref="CollectorRunAtUsageText"/> does, with the one-line refusal itself on STDERR.
    /// </summary>
    public static string CollectorColumnUsageText(CollectorScheduleColumn column)
    {
        var frequency = column == CollectorScheduleColumn.FrequencyMinutes;
        return "Usage:" + Environment.NewLine +
            $"  {OperatorVerbForm.EntryPointHere()} {ColumnVerb(column)} <collector> {ColumnValueLabel(column)} [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
            Environment.NewLine +
            "<collector> is a collector name as collection health reports it." + Environment.NewLine +
            (frequency
                ? $"<minutes> is how often the collector runs: a whole number from 0 to {CollectorScheduleDefaults.MaxFrequencyMinutes} (one year), where 0 means once when the server loads."
                : $"<days> is how many days the collector's data is kept: a whole number from 1 to {CollectorScheduleDefaults.MaxRetentionDays} (ten years).") + Environment.NewLine +
            "default clears the row's value, so the next level applies again (a server's row falls back to the fleet-wide value, the fleet-wide row to the code default)." + Environment.NewLine +
            (frequency
                ? "Without --server the change is FLEET-WIDE (the schedule row with no server); --server <server> writes that server's own row" + Environment.NewLine +
                  "instead (its display name or storage name, as the Viewer and the MCP tools show it)." + Environment.NewLine
                : "Retention is FLEET-WIDE: the purge reads one value per collector for every server. --server <server> is accepted only with default," + Environment.NewLine +
                  "to remove a retention an older build stored for that server (its display name or storage name); a number with --server is refused." + Environment.NewLine) +
            "Only this one value is written: the other columns on the row are kept, and a row the verb creates stores no enabled flag of its" + Environment.NewLine +
            "own, so it follows the fleet-wide row and the code default." + Environment.NewLine +
            Environment.NewLine +
            "Collectors:" + Environment.NewLine +
            KnownCollectorsText((_, _) => true);
    }

    /// <summary>The refusal for a retention value set for ONE server. The purge reads only the fleet-wide retention (a per-server value
    /// cannot apply to a table every server shares), so a per-server value would be stored and never used. Clearing one stays allowed,
    /// so a value an older build stored can still be removed.</summary>
    internal const string PerServerRetentionRefusalText =
        "Collector retention is fleet-wide: one value per collector applies to every server, so a retention set for one server would change nothing. "
        + "Set it without a server to change the fleet-wide retention (frequency and enabled can still be set per server). Nothing was changed.";

    /// <summary>The refusal when retention is set (not cleared) with a server named, else null. Shared by the CLI verb and the MCP tool. Pure.</summary>
    internal static string? PerServerRetentionRefusal(bool isRetention, bool clears, string? serverName) =>
        isRetention && !clears && !string.IsNullOrWhiteSpace(serverName) ? PerServerRetentionRefusalText : null;

    /// <summary>
    /// Parses <c>--set-collector-frequency</c> / <c>--set-collector-retention</c>'s trailing arguments STRICTLY, as
    /// <see cref="TryParseCollectorRunAtArgs"/> does: exactly two bare arguments, the collector name and then the value (a number or
    /// <c>default</c>, which the executor's plan checks, not this grammar), plus <c>--server &lt;name&gt;</c> and
    /// <c>--config &lt;path&gt;</c> in any order. Pure.
    /// </summary>
    public static bool TryParseCollectorColumnArgs(
        string verb, CollectorScheduleColumn column, string[] rest, out string? collectorName, out string? value, out string? serverName, out string? configPath, out string? errorMessage)
    {
        collectorName = null;
        value = null;
        serverName = null;
        configPath = null;
        errorMessage = null;
        var label = ColumnValueLabel(column);

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--server", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--server needs a server name: {verb} <collector> {label} --server <display name or storage name>";
                    return false;
                }

                serverName = rest[++i];
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <collector> {label} --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            /* A negative number starts with '-' but is a value, not an option: the executor's bounds refuse it in their own words. */
            if (arg.StartsWith('-') && !int.TryParse(arg, NumberStyles.Integer, CultureInfo.InvariantCulture, out _))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (collectorName is null)
            {
                collectorName = arg;
                continue;
            }

            if (value is null)
            {
                value = arg;
                continue;
            }

            errorMessage = $"{verb} takes ONE collector name and ONE value; got '{collectorName}', '{value}' and '{arg}'.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(collectorName))
        {
            errorMessage = $"{verb} needs a collector name and a value.";
            return false;
        }

        if (value is null)
        {
            errorMessage = $"{verb} needs a value: {(column == CollectorScheduleColumn.FrequencyMinutes ? "a number of minutes" : "a number of days")} or default.";
            return false;
        }

        return true;
    }

    /// <summary>
    /// The store command these verbs stand in for: the <c>set_collector_frequency</c> / <c>set_collector_retention</c> row the command
    /// plane carries for the same request, minus the queue. A value that reads as a whole number goes as a JSON number; anything else
    /// goes as the text typed (<c>default</c> clears), which the plan checks.
    /// </summary>
    internal static ClaimedCommand BuildCollectorColumnCommand(CollectorScheduleColumn column, string collectorName, string value, int? serverId)
    {
        var frequency = column == CollectorScheduleColumn.FrequencyMinutes;
        var args = new Dictionary<string, object?> { ["collector_name"] = collectorName };
        args[frequency ? "frequency_minutes" : "retention_days"] =
            int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var number) ? number : value;
        return new ClaimedCommand(
            CommandId: 0,
            CommandType: frequency ? "set_collector_frequency" : "set_collector_retention",
            TargetServerId: serverId,
            ArgsJson: JsonSerializer.Serialize(args),
            RequestedBy: "cli");
    }

    /// <summary>The plan the verbs execute: <see cref="DarlingCommandExecutor.ResolvePlan"/> over <see cref="BuildCollectorColumnCommand"/>,
    /// nothing else, so the verbs own no SQL and the refusals (unknown collector, a value out of bounds) are the executor's. Pure.</summary>
    internal static CommandPlan PlanCollectorColumn(CollectorScheduleColumn column, string collectorName, string value, int? serverId) =>
        DarlingCommandExecutor.ResolvePlan(BuildCollectorColumnCommand(column, collectorName, value, serverId));

    /// <summary>
    /// <c>--set-collector-frequency</c> and <c>--set-collector-retention</c> (#6227): set or clear one column of the collector's row in
    /// <c>config.config_collector_schedules</c>, fleet-wide or for one server with <c>--server</c>, and print the rows read back. The
    /// same shape as <see cref="SetCollectorRunAtAsync"/>: strict parse, the executor's own plan checked before config or the store is
    /// touched, the one shared store opener and server resolver, the plan executed through
    /// <see cref="DarlingCommandExecutor.ExecuteStoreWriteAsync(NpgsqlDataSource, CommandPlan, CancellationToken)"/>, the shared read-back.
    /// The verbs own no SQL and no bounds. Exit codes are <see cref="CollectorToggleExitCode"/>'s.
    /// </summary>
    /// <param name="column">Which value the verb sets.</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static async Task<int> SetCollectorColumnAsync(
        CollectorScheduleColumn column, string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var verb = ColumnVerb(column);
        var frequency = column == CollectorScheduleColumn.FrequencyMinutes;

        if (!TryParseCollectorColumnArgs(verb, column, rest, out var typedName, out var valueText, out var serverName, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(CollectorColumnUsageText(column));
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var valueWord = valueText!.Trim();
        var clearsValue = valueWord.Equals("default", StringComparison.OrdinalIgnoreCase) || valueWord.Equals("none", StringComparison.OrdinalIgnoreCase);
        if (PerServerRetentionRefusal(column == CollectorScheduleColumn.RetentionDays, clearsValue, serverName) is { } perServerRefusal)
        {
            error.WriteLine(perServerRefusal);
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* #12001: the executor words a value that is not a number for its args_json, which the command line does not have, so the verb
           words it for the command line first. */
        if (!clearsValue && !int.TryParse(valueWord, NumberStyles.Integer, CultureInfo.InvariantCulture, out _))
        {
            error.WriteLine($"{verb} needs a whole number of {(frequency ? "minutes" : "days")}, or default to clear it: '{valueWord}' is not one.");
            output.WriteLine(CollectorColumnUsageText(column));
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var collectorName = CanonicalCollectorName(typedName) ?? typedName!;
        var preflight = PlanCollectorColumn(column, collectorName, valueText!, serverId: null);
        if (preflight.Kind != CommandKind.StoreWrite)
        {
            error.WriteLine(preflight.FailReason ?? $"{verb}: the executor refused the request.");
            output.WriteLine(CollectorColumnUsageText(column));
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        await using var dataSource = created;

        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling — set a collector's {(frequency ? "frequency" : "retention")} ({verb})");
        output.WriteLine();

        var scope = await ResolveCollectorScopeAsync(dataSource, serverName, error);
        if (scope.FailureExitCode is int scopeFailure)
        {
            return scopeFailure;
        }

        var plan = PlanCollectorColumn(column, collectorName, valueText!, scope.ServerId);
        try
        {
            await DarlingCommandExecutor.ExecuteStoreWriteAsync(dataSource, plan, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not update the control-plane store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        var cleared = plan.SuccessStatus.Contains("cleared", StringComparison.Ordinal);
        output.WriteLine(cleared
            ? $"  [CLEARED] {collectorName} — {scope.Label} ({(frequency ? "frequency" : "retention")} cleared)."
            : $"  [SET] {collectorName} — {scope.Label} ({(frequency ? "frequency" : "retention")} {valueText}{(frequency ? " minutes" : " days")}).");
        output.WriteLine();

        return await PrintCollectorScheduleReadbackAsync(dataSource, collectorName, output, error, cancellationToken);
    }

    /// <summary>What <c>--set-collector-run-at</c> says on a store that has no run-time table yet (<paramref name="verb"/> is the
    /// verb as typed). Plain words, no store error text. Pure, so the sentence pins.</summary>
    internal static string RunTimeTableMissingMessage(string verb) =>
        $"The store has not been upgraded to the run-time table yet. Start the service once to migrate it, then run {verb} again.";

    /// <summary>Exit codes <see cref="DropXeSessionsAsync(string[], TextWriter, TextWriter, CancellationToken)"/> returns for
    /// <c>--drop-xe-sessions</c> (#4732), in the two-failure-kind shape <see cref="CollectorToggleExitCode"/> uses, so a script
    /// can tell its own mistake from a server that is down.</summary>
    public static class DropXeSessionsExitCode
    {
        /// <summary>Every session found was dropped (listed, with <c>--dry-run</c>), none was there, or <c>--print-sql</c> printed. An
        /// excluded database that could not be searched for the long-query session is a note on stderr and does not change it.</summary>
        public const int Success = 0;

        /// <summary>Bad arguments, a configuration that is missing or invalid, a store setting that cannot be used, or a server name
        /// that matches no server (the message names <c>--print-sql</c>) or more than one.</summary>
        public const int UsageOrConfig = 1;

        /// <summary>The server cannot be connected to, cannot be searched (all of it, or one monitored database of it), or refused a DROP.</summary>
        public const int TargetUnavailable = 2;
    }

    /// <summary>The grammar <c>--drop-xe-sessions</c> prints when its arguments are wrong. Pure ASCII.</summary>
    public static string DropXeSessionsUsageText() =>
        "Usage:" + Environment.NewLine +
        "  --drop-xe-sessions <server-name> [--dry-run] [--config <path>]" + Environment.NewLine +
        "      Connect to the named server (resolved from the configuration exactly as --validate-config resolves it) and drop the" + Environment.NewLine +
        $"      Darling Extended Events sessions on it: {DarlingXeSessionCleanup.SessionNamesPhrase()}, and this install's own, server scope, and on" + Environment.NewLine +
        "      Azure SQL Database the database-scoped copies in each monitored database, and for the long query completions session in the" + Environment.NewLine +
        "      databases the server excludes too (not in a database another registration of the server keeps it in, by that registration's long query setting). --dry-run lists them and drops nothing." + Environment.NewLine +
        "      Elsewhere it leaves this install's long query session in place, with a note, when another registration of this install on the same instance keeps it." + Environment.NewLine +
        "      It lists the sessions of other installs with a guarded DROP statement and never drops them." + Environment.NewLine +
        "      An excluded database that cannot be opened is reported as a note and does not change the exit code (a session left in it needs a manual drop); a monitored database that cannot be opened exits 2." + Environment.NewLine +
        "      Removing a server drops only this install's own sessions. Run it just before you remove the server to drop the shared ones too (it finds only a server this service still monitors, and stops that server's deadlock and blocked-process capture until this service reconnects); after the removal, use --print-sql." + Environment.NewLine +
        "  --drop-xe-sessions --print-sql" + Environment.NewLine +
        "      Print guarded DROP statements for the shared sessions, and a query that lists every install's sessions with their DROP statements, in both scopes, and connect to nothing, for a server that is no longer configured." + Environment.NewLine +
        "Credentials come only from the configuration, never from arguments.";

    /// <summary>
    /// Parses <c>--drop-xe-sessions</c>'s arguments STRICTLY, the #1581 posture <see cref="TryParseCollectorToggleArgs"/> takes:
    /// one bare server name, <c>--dry-run</c>, <c>--print-sql</c>, and <c>--config &lt;path&gt;</c> (which takes a value); anything
    /// else that starts with '-' is refused. <c>--print-sql</c> prints the same statements for every server and connects to
    /// nothing, so it takes no server name, no <c>--dry-run</c> and no <c>--config</c> rather than quietly ignoring them. Pure, so
    /// the grammar pins. Returns false with a ready-to-print <paramref name="errorMessage"/>.
    /// </summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static bool TryParseDropXeSessionsArgs(
        string[] rest, out string? serverName, out bool dryRun, out bool printSql, out string? configPath, out string? errorMessage)
    {
        const string verb = "--drop-xe-sessions";
        serverName = null;
        dryRun = false;
        printSql = false;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--dry-run", StringComparison.OrdinalIgnoreCase))
            {
                dryRun = true;
                continue;
            }

            if (string.Equals(arg, "--print-sql", StringComparison.OrdinalIgnoreCase))
            {
                printSql = true;
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <server-name> --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (serverName is not null)
            {
                errorMessage = $"{verb} takes ONE server name; got '{serverName}' and '{arg}'.";
                return false;
            }

            serverName = arg;
        }

        if (printSql)
        {
            if (serverName is not null)
            {
                errorMessage = $"{verb} --print-sql takes no server name: it prints the same statements for any server and connects to nothing.";
                return false;
            }

            if (dryRun)
            {
                errorMessage = $"{verb} --print-sql takes no --dry-run: it connects to nothing and runs nothing.";
                return false;
            }

            if (configPath is not null)
            {
                errorMessage = $"{verb} --print-sql reads no configuration, so it takes no --config.";
                return false;
            }

            return true;
        }

        if (string.IsNullOrWhiteSpace(serverName))
        {
            errorMessage = $"{verb} needs a server name, or --print-sql for a server that is no longer configured.";
            return false;
        }

        return true;
    }

    /// <summary>
    /// The servers a typed <c>--drop-xe-sessions</c> name picks, by the WRITE rule the toggle verbs use: a storage name that
    /// equals one server's exactly (case-sensitive) picks it; otherwise every server whose display name or storage name
    /// equals the text ignoring case. No partial match: a drop that lands on the wrong sibling is not something to guess at.
    /// Pure. Zero results is an unknown name; more than one is ambiguous.
    /// </summary>
    internal static IReadOnlyList<MonitoredServer> MatchDropXeSessionsTarget(IReadOnlyList<MonitoredServer> servers, string typed)
    {
        var byStorageName = servers.Where(s => string.Equals(s.StorageName, typed, StringComparison.Ordinal)).ToList();
        if (byStorageName.Count == 1)
        {
            return byStorageName;
        }

        return servers
            .Where(s => string.Equals(s.DisplayName, typed, StringComparison.OrdinalIgnoreCase)
                || string.Equals(s.StorageName, typed, StringComparison.OrdinalIgnoreCase))
            .ToList();
    }

    /// <summary>
    /// <c>--drop-xe-sessions</c> (#4732): drops the Extended Events sessions Darling created on a server this service still
    /// monitors (run it just before the server is removed), or with <c>--print-sql</c> prints the guarded statements to run
    /// by hand.
    ///
    /// <para><b>Why a verb.</b> The service does not drop these sessions when a server is removed: the names are shared with Lite
    /// and with any other Darling service that monitors the same server, and a server that is unreachable from the service
    /// cannot be cleaned by it. Leaving the deadlock and blocked-process sessions costs a 4 MB ring buffer each; the opt-in
    /// long-query completion session has one too and also tests every completed statement and batch, and the service drops it
    /// itself only for a server it still monitors. An operator who wants them gone says so here.</para>
    ///
    /// <para><b>Resolution and connection are the pre-flight's.</b> The server is resolved from the store's registry (darling.json's
    /// list when the store cannot be reached) by <see cref="ResolveValidationTargetsAsync"/>, the resolution
    /// <see cref="ValidateConfigAsync"/> uses, and reached through <see cref="DarlingServerConnector.ConnectAsync"/>, the connector
    /// the service and that pre-flight use. Credentials come only from the configuration; nothing on the command line carries one.
    /// A PostgreSQL target has no Extended Events, so naming one connects to nothing and succeeds.</para>
    ///
    /// <para><b>A server that is no longer configured cannot be connected to</b> (its definition, and with it the credentials, are
    /// gone), so an unknown name exits 1 and names <c>--print-sql</c>, which prints the same statements to run on the server
    /// yourself. Exit codes are <see cref="DropXeSessionsExitCode"/>'s: 0 when everything found was dropped (or listed, or none
    /// was there), 1 for an argument, configuration or name problem, 2 when the server cannot be reached or searched or a drop is
    /// refused. No Windows guard, the <c>--enable-collector</c> posture: Windows is needed only for a managed store's DPAPI
    /// credential and for encrypted SQL passwords, and the paths that read them say so themselves.</para>
    /// </summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static Task<int> DropXeSessionsAsync(
        string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        DropXeSessionsCoreAsync(rest, ConnectXeSessionCleanupTargetAsync, output, error, cancellationToken);

    /// <summary>The connector the public verb uses: the shared server connector, wrapped as the cleanup target, with the servers
    /// the verb resolved the target in so the target knows the other registrations of an Azure SQL Database server. Throws when
    /// the server cannot be reached.</summary>
    private static async Task<IXeSessionCleanupTarget> ConnectXeSessionCleanupTargetAsync(
        MonitoredServer server, IReadOnlyList<MonitoredServer> registry, XeCleanupStoreFacts facts, IPasswordKeyRing? ring, CancellationToken cancellationToken)
    {
        var runtime = await DarlingServerConnector.ConnectAsync(server, logger: null, cancellationToken, ring);
        return new SqlServerXeSessionCleanupTarget(runtime, sessionNames: null, registry, facts);
    }

    /// <summary>The verb with the connection injected, so a test drives the connect-and-drop path without a SQL Server.</summary>
    internal static Task<int> DropXeSessionsAsync(
        string[] rest,
        Func<MonitoredServer, IReadOnlyList<MonitoredServer>, XeCleanupStoreFacts, CancellationToken, Task<IXeSessionCleanupTarget>> connect,
        TextWriter output,
        TextWriter error,
        CancellationToken cancellationToken,
        Func<DarlingConfig, CancellationToken, Task<XeCleanupStoreFacts>>? readStoreFacts = null) =>
        DropXeSessionsCoreAsync(rest, (server, registry, facts, _, token) => connect(server, registry, facts, token), output, error, cancellationToken, readStoreFacts);

    /// <summary>The verb's body. <paramref name="connect"/> is given the ring the saved password opens with, read from the key file here
    /// because nothing sets the process-wide key in a command line process (#12008). Null when the server holds no sealed password.</summary>
    internal static async Task<int> DropXeSessionsCoreAsync(
        string[] rest,
        Func<MonitoredServer, IReadOnlyList<MonitoredServer>, XeCleanupStoreFacts, IPasswordKeyRing?, CancellationToken, Task<IXeSessionCleanupTarget>> connect,
        TextWriter output,
        TextWriter error,
        CancellationToken cancellationToken,
        Func<DarlingConfig, CancellationToken, Task<XeCleanupStoreFacts>>? readStoreFacts = null)
    {
        if (!TryParseDropXeSessionsArgs(rest, out var serverName, out var dryRun, out var printSql, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(DropXeSessionsUsageText());
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        if (printSql)
        {
            output.WriteLine(DarlingXeSessionCleanup.GuardedDropScript());
            return DropXeSessionsExitCode.Success;
        }

        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        /* #11725: the connection below resolves the server's stored reference as this process, so the approved list is loaded first. */
        LoadSecretReferenceAllowListForCli(config, configPath);

        var problems = config.Validate();
        if (problems.Count > 0)
        {
            error.WriteLine("Configuration is invalid:");
            foreach (var problem in problems)
            {
                error.WriteLine("  - " + problem);
            }

            return DropXeSessionsExitCode.UsageOrConfig;
        }

        var targets = await ResolveValidationTargetsAsync(config, output, error, cancellationToken, DropXeSessionsRegistryWording);
        if (targets is null)
        {
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        var matches = MatchDropXeSessionsTarget(targets, serverName!);
        if (matches.Count == 0)
        {
            error.WriteLine($"No monitored server named '{serverName}' is in the store's registry or the configuration. Nothing was changed.");
            if (targets.Count > 0)
            {
                const int listed = 20;
                error.WriteLine("Monitored servers: " + string.Join(", ", targets.Take(listed).Select(t => t.DisplayName))
                    + (targets.Count > listed ? $", and {targets.Count - listed} more." : "."));
            }

            error.WriteLine("For a server that is no longer configured, run --drop-xe-sessions --print-sql: it prints guarded DROP statements to run on the server yourself.");
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        if (matches.Count > 1)
        {
            error.WriteLine($"'{serverName}' matches {matches.Count} servers; nothing was changed. Re-run with ONE server's full storage name:");
            foreach (var candidate in matches)
            {
                error.WriteLine($"  {candidate.DisplayName} ({candidate.StorageName})");
            }

            return DropXeSessionsExitCode.UsageOrConfig;
        }

        var server = matches[0];
        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling - drop Extended Events sessions (--drop-xe-sessions{(dryRun ? " --dry-run" : string.Empty)})");
        output.WriteLine();

        if (server.IsPostgres)
        {
            output.WriteLine($"'{ServerFieldText.Escape(server.DisplayName)}' is a PostgreSQL target. It has no Extended Events sessions, so there is nothing to drop and nothing was connected to.");
            return DropXeSessionsExitCode.Success;
        }

        var facts = await (readStoreFacts ?? ReadXeCleanupStoreFactsAsync)(config, cancellationToken);

        IXeSessionCleanupTarget target;
        try
        {
            var ring = DarlingCliSealKey.OpenRingForSavedPasswords([server], config, DarlingConfig.ResolveConfigPath(configPath), null);
            target = await connect(server, targets, facts, ring, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not connect to '{ServerFieldText.Escape(server.DisplayName)}': {ex.Message}");
            error.WriteLine(DarlingXeSessionCleanup.PrintSqlHint);
            return DropXeSessionsExitCode.TargetUnavailable;
        }

        return await DarlingXeSessionCleanup.RunAsync(server.DisplayName, dryRun, target, output, error, cancellationToken, facts.InstallId);
    }

    /// <summary>
    /// What <c>--drop-xe-sessions</c> reads from the store before it connects to the server (#4961): this install's id
    /// (<see cref="StoreInstallId.TryReadAsync(NpgsqlConnection, CancellationToken)"/>, which only reads: the service makes the row),
    /// the long-query schedule rows, so another registration's setting is its effective one, and each registration's last-known
    /// instance name. A store that cannot be reached, or holds no id, gives no id and the verb handles no install's sessions. A
    /// store that gives the id but not the schedules or names gives them as unknown, which the guards read as "kept".
    /// </summary>
    private static async Task<XeCleanupStoreFacts> ReadXeCleanupStoreFactsAsync(DarlingConfig config, CancellationToken cancellationToken)
    {
        if (!TryBuildStoreConnectionString(config.Postgres, out var connectionString, out _) || string.IsNullOrWhiteSpace(connectionString))
        {
            return new XeCleanupStoreFacts(null, Note: "no store connection is configured");
        }

        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            await connection.OpenAsync(cancellationToken);
            var installId = await StoreInstallId.TryReadAsync(connection, cancellationToken);

            IReadOnlyList<ScheduleOverride>? overrides = null;
            IReadOnlyDictionary<int, string>? names = null;
            try
            {
                overrides = await ReadLongQueryScheduleRowsAsync(connection, cancellationToken);
                names = await ReadInstanceNamesAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                overrides = null;
                names = null;
            }

            return new XeCleanupStoreFacts(installId, overrides, names, installId is null ? "the store holds no install id" : null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new XeCleanupStoreFacts(null, Note: ex.Message);
        }
    }

    private static async Task<IReadOnlyList<ScheduleOverride>> ReadLongQueryScheduleRowsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var rows = new List<ScheduleOverride>();
        await using var command = new NpgsqlCommand(@"
SELECT cs.server_id, cs.collector_name, cs.frequency_minutes, cs.retention_days, cs.enabled, cs.databases
FROM config.config_collector_schedules AS cs
WHERE cs.collector_name = 'long_query_completions'", connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ScheduleOverride(
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                reader.IsDBNull(5) ? null : reader.GetFieldValue<string[]>(5)));
        }

        return rows;
    }

    private static async Task<IReadOnlyDictionary<int, string>> ReadInstanceNamesAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var carriers = new Dictionary<int, Dictionary<string, string>>();
        await using var command = new NpgsqlCommand(@"
SELECT cst.server_id, cst.collector_name, cst.state_value
FROM collect.collector_state AS cst
WHERE cst.state_key = $1
AND   cst.collector_name = ANY($2)", connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = ServerEpoch.IdentityStateKey });
        command.Parameters.Add(new NpgsqlParameter { Value = ServerEpoch.IdentityCarrierCollectors.ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            if (!carriers.TryGetValue(serverId, out var byCarrier))
            {
                carriers[serverId] = byCarrier = new Dictionary<string, string>(StringComparer.Ordinal);
            }

            byCarrier[reader.GetString(1)] = reader.GetString(2);
        }

        var names = new Dictionary<int, string>();
        foreach (var (serverId, byCarrier) in carriers)
        {
            /* The carriers in the order a reader tries them: the first whose state holds a name decides. */
            foreach (var carrier in ServerEpoch.IdentityCarrierCollectors)
            {
                if (byCarrier.TryGetValue(carrier, out var text)
                    && ServerEpoch.LastKnownName(new Dictionary<string, string> { [ServerEpoch.IdentityStateKey] = text }) is { } name)
                {
                    names[serverId] = name;
                    break;
                }
            }
        }

        return names;
    }

    /// <summary>
    /// Materializes the query-acceleration rollups back over pre-existing history so the held raw retention
    /// policies can arm themselves (#1759 Phase 2). Runs while the service is UP.
    ///
    /// <para><b>Concurrency.</b> <c>refresh_continuous_aggregate</c> takes no lock that blocks writers on the
    /// source hypertable, so collection keeps running throughout; readers are likewise unaffected (Phase 1 has
    /// them on raw for these windows anyway, and a window whose coverage a slice has just filled starts
    /// resolving to the rollup at the next probe). What the refresh DOES contend with is the compression policy
    /// on the same chunks, which is why slices are one chunk wide — a short window cannot sit across a
    /// compression job long enough to deadlock (the #1778 watch). It cannot run inside a transaction
    /// (<c>PreventInTransactionBlock</c>), so each slice is its own statement and partial progress survives an
    /// abort.
    ///
    /// <para><b>Resumable and idempotent.</b> Every pass re-plans from the MEASURED coverage floor, so an
    /// interrupted run continues where it stopped and a completed one converges to a no-op.</para>
    ///
    /// <para>Returns 0 when every rollup reached coverage (or already had it), 1 on a load/mode/credential
    /// error, on a preflight refusal, or when any rollup finished short of raw.</para>
    /// </summary>
    public static async Task<int> BackfillRollupsAsync(
        string? configPath, bool dryRun, TextWriter output, TextWriter error, CancellationToken cancellationToken,
        long? freeSpaceBytes = null)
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

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        /* Windows is needed only for a MANAGED store's DPAPI credential (#6071). A bring-your-own store runs here. */
        if (ManagedStoreCredentialRefusal("--backfill-rollups", OperatingSystem.IsWindows(), postgres.Managed) is { } platformRefusal)
        {
            error.WriteLine(platformRefusal);
            return 1;
        }

        /* Managed reads the service's own DPAPI-protected owner credential; bring-your-own uses the operator's
           configured string. Both are supported — this is a STORE operation, not a Windows one. */
        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to back fill.");
            return 1;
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
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — rollup backfill (--backfill-rollups)");
        output.WriteLine();

        /* Plan every rollup. The list is in DEPENDENCY ORDER (hourlies, then the dailies sourced from them),
           and the run loop below preserves it — a daily refreshed over a range its hourly has not materialized
           reads an empty source, materializes nothing, reports success, and CONSUMES the invalidations that
           covered the range, so a later correct-order pass no-ops over the hole. */
        var plans = new List<(RollupBackfillTarget Target, RollupBackfillPlan Plan)>();
        var refusedPlans = new List<string>();
        var rawBytesCache = new Dictionary<string, long>(StringComparer.Ordinal);
        var rawOldestCache = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
        var backfillFreeze = await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, DateTime.UtcNow, cancellationToken);
        if (RollupBackfill.FrozenLegacyQueryStoreHourlySkipLine(backfillFreeze) is string backfillSkip)
        {
            output.WriteLine($"  [SKIP] {backfillSkip}");
        }

        foreach (var target in BackfillRollupsTargets(backfillFreeze))
        {
            RollupBackfillProbe probe;
            try
            {
                probe = await RollupBackfill.ProbeAsync(connection, target.View, target.Source, target.SourceTimeColumn, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* A missing rollup (a partially-built store) or a store without TimescaleDB lands here. Report
                   and carry on: the rollups are independent, and an operator who cannot fix one should not be
                   blocked from backfilling the rest. */
                error.WriteLine($"  [SKIP] {target.View}: cannot be probed ({ex.Message}).");
                continue;
            }

            /* The UNCALIBRATED estimate stays bounded by RAW's size even for a hierarchical daily, whose
               convergence target is now its hourly. Raw is the larger relation, so it is the conservative
               bound, and this branch only runs when the rollup has materialized nothing to measure — where
               erring high is the whole point (#1759). Deliberately not switched to the source with the rest of
               #1798: sizing a CAGG source would need its materialization hypertable, which buys accuracy in
               precisely the case where accuracy is not what is wanted. */
            if (!rawBytesCache.TryGetValue(target.RawTable, out var rawBytes))
            {
                rawBytes = await RollupBackfill.RawBytesAsync(connection, target.RawTable, cancellationToken);
                rawBytesCache[target.RawTable] = rawBytes;
            }

            /* BOUND THE PREFLIGHT AGAINST WHERE THE SOURCE WILL END UP, not where it starts now. A daily's
               source is an hourly that this same run deepens FIRST, so estimating from the pre-backfill floor
               under-counts precisely the region the run then writes — and the printed number is the commitment
               the operator accepted. Same invariant as the rows-per-bucket under-estimate, and it bites on the
               store shape where disk is tightest. A no-op for the hourlies, whose source IS raw. */
            if (!rawOldestCache.TryGetValue(target.RawTable, out var rootRawOldest))
            {
                rootRawOldest = await RollupBackfill.OldestInstantAsync(connection, target.RawTable, "collection_time", cancellationToken);
                rawOldestCache[target.RawTable] = rootRawOldest;
            }

            plans.Add((target, RollupBackfill.Plan(
                /* A rollup with its own row filter reads its raw table directly, so its floor is its probe's, which applies the filter (#10530). */
                target.View,
                RollupBackfill.SourceOldestFilterFor(target.View).Length > 0
                    ? probe.SourceOldestUtc
                    : RollupBackfill.EventualSourceFloor(probe.SourceOldestUtc, rootRawOldest),
                probe.CoverageOldestUtc,
                probe.MaterializedBuckets, probe.MaterializedBytes, rawBytes,
                target.BucketWidth)));
        }

        var work = plans.Where(p => !p.Plan.IsComplete).ToList();
        foreach (var (_, done) in plans.Where(p => p.Plan.IsComplete))
        {
            /* A refusal is NOT a skip. "Nothing to do" is a success an operator can scroll past; a plan the
               store's own data makes nonsense of names a row someone has to go and look at, and printing it as
               an [OK] line would bury it. */
            if (done.Refusal is string refusal)
            {
                error.WriteLine($"  [REFUSED] {done.View}: {refusal}");
                refusedPlans.Add($"{done.View}: {refusal}");
            }
            else
            {
                output.WriteLine($"  [OK]   {done.View}: nothing to do — {done.SkipReason}.");
            }
        }

        if (work.Count == 0)
        {
            output.WriteLine();
            if (refusedPlans.Count > 0)
            {
                /* Never "all covered, you are done" when a rollup was refused: that rollup is NOT covered, its
                   retention policy will stay held, and saying otherwise sends the operator away from a corrupt
                   row they need to fix. */
                error.WriteLine("REFUSED. Nothing was materialized for these rollups, and their retention policies stay held:");
                foreach (var refusal in refusedPlans)
                {
                    error.WriteLine("  - " + refusal);
                }

                return 1;
            }

            output.WriteLine("Every rollup already covers its own source. Any retention policy still held will arm itself on the service's next hourly retention re-evaluation (or its next start, whichever comes first).");
            return 0;
        }

        var totalEstimate = work.Sum(w => w.Plan.EstimatedBytes);
        var anyUncalibrated = work.Exists(w => !w.Plan.Calibrated);

        output.WriteLine("Plan:");
        foreach (var (_, plan) in work)
        {
            output.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"  {plan.View}: materialize {plan.FromUtc:yyyy-MM-dd} -> {plan.ToUtc:yyyy-MM-dd} ({plan.BucketsToAdd:N0} buckets in {plan.Slices:N0} slices), estimated {plan.EstimatedSize}")
                + (plan.Calibrated ? "" : " (UNCALIBRATED upper bound — this rollup has materialized nothing to measure)"));
        }

        output.WriteLine();
        output.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"Total estimated materialization: {RollupBackfillPlan.FormatBytes(totalEstimate)}; expected duration about {DescribeDuration(RollupBackfill.EstimatedDuration(totalEstimate))} at the ~16 MB/s throughput measured on this host class."));

        if (anyUncalibrated)
        {
            output.WriteLine(
                "NOTE: at least one estimate is an UPPER BOUND, not a measurement — that rollup has materialized " +
                "nothing this could be calibrated against. It is deliberately generous: refusing a backfill that " +
                "would have fit is recoverable, filling the volume is not.");
        }

        var (freeBytes, freeError) = await ResolveStoreFreeSpaceAsync(connection, freeSpaceBytes, cancellationToken);
        if (freeError is not null)
        {
            error.WriteLine();
            error.WriteLine("REFUSING: " + freeError);
            error.WriteLine(
                "This backfill materializes history BEFORE any purge can reclaim anything, so running it without " +
                "knowing the free space is exactly the disk-exhaustion risk it exists to avoid.");
            return 1;
        }

        output.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"Free space on the store volume: {RollupBackfillPlan.FormatBytes(freeBytes)}; required: {RollupBackfillPlan.FormatBytes(RollupBackfill.RequiredBytes(totalEstimate))} " +
            $"(a fixed {RollupBackfillPlan.FormatBytes(RollupBackfill.ReserveBytes)} free-space floor that is never touched, plus this plan's own estimate of {RollupBackfillPlan.FormatBytes(totalEstimate)} with {RollupBackfill.SafetyFactor:0.##}x headroom)."));
        if (freeSpaceBytes is not null)
        {
            output.WriteLine("The free space above came from --free-space; it was not measured.");
        }

        if (!RollupBackfill.HasRoom(totalEstimate, freeBytes))
        {
            error.WriteLine();
            error.WriteLine(FormatDiskRefusal(totalEstimate, freeBytes));
            return 1;
        }

        if (dryRun)
        {
            output.WriteLine();
            output.WriteLine("--dry-run: nothing was materialized. Re-run without --dry-run to proceed.");
            return 0;
        }

        output.WriteLine();
        /* Slices run NEWEST-FIRST (see RollupBackfill.Slices), so coverage extends DOWNWARD toward raw's oldest
           row and the measured floor is a truthful progress cursor rather than a value the first slice pins.
           That is what makes this claim safe to make: an interrupted run reports SHORT, not DONE. */
        output.WriteLine("Backfilling, newest-first, so coverage extends downward toward the oldest raw row.");
        output.WriteLine("Safe to interrupt: every completed slice is committed, an interrupted run reports SHORT rather");
        output.WriteLine("than claiming success, and re-running resumes from the measured floor.");

        /* THE DEGRADE HAS TO REACH THE OPERATOR. RefreshDisclosure carries both the run's options capability
           (latched once, so a pre-2.21 store pays one failed call rather than one per slice) and the sink that
           says so. It is a REQUIRED argument precisely because the first cut made it a trailing optional and
           both call sites silently omitted it — degrade-and-be-silent, while the call-site doc claimed the
           contract was held. Routed to stderr alongside the REFUSED/SHORT lines. */
        var disclosure = new RefreshDisclosure(message => error.WriteLine("  NOTE: " + message));

        var shortfalls = new List<string>();
        foreach (var (target, plannedUpFront) in work)
        {
            output.WriteLine();
            output.WriteLine($"  {plannedUpFront.View}:");

            /* RE-PLAN FROM LIVE MEASUREMENTS, because a hierarchical daily's target MOVES during this run.
               The plans above were all taken before any slice ran — necessary, since the disk preflight has to
               total the whole job before committing to any of it — but a daily converges to its HOURLY, and
               that hourly is backfilled EARLIER IN THIS SAME LOOP. Planning a daily from the pre-backfill
               snapshot aims it at where its source used to start, so it does almost nothing and is then judged
               against where its source now starts: SHORT on every daily, every time. Caught by the verb's own
               end-to-end test going red on exactly that.

               Re-planning here is the same measured-floor idiom that makes resume work, applied one level up:
               the up-front pass sizes the job, this one aims it. */
            RollupBackfillPlan plan;
            try
            {
                var live = await RollupBackfill.ProbeAsync(connection, target.View, target.Source, target.SourceTimeColumn, cancellationToken);
                plan = RollupBackfill.Plan(
                    target.View, live.SourceOldestUtc, live.CoverageOldestUtc,
                    live.MaterializedBuckets, live.MaterializedBytes,
                    rawBytesCache.TryGetValue(target.RawTable, out var cachedRawBytes) ? cachedRawBytes : 0,
                    target.BucketWidth);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"    FAILED to re-probe before running: {ex.Message}");
                shortfalls.Add($"{plannedUpFront.View} could not be re-probed before its slices ran");
                continue;
            }

            if (plan.Refusal is string replanRefusal)
            {
                /* A REFUSAL IS NOT A COMPLETION, and this is a GUARD rather than an assertion that the case
                   cannot arise. RollupBackfillPlan.Absurd sets IsComplete as well as Refusal, so testing
                   IsComplete first — as an earlier cut did — printed "already covers" over a refusal and
                   counted it as success.

                   On today's code a refused re-plan is close to unreachable: a corrupt source timestamp makes
                   the HOURLY's up-front plan refuse on the same row, and since a daily is now planned against
                   its source's eventual floor, the daily refuses up front too — so neither reaches this loop.
                   But "close to unreachable" is an argument about the current call graph, not a property, and
                   the failure it protects against is slicing a window the planner already rejected as garbage.
                   The guard costs three lines; the argument would have to be re-derived by every future
                   reader. */
                error.WriteLine($"    [REFUSED] {target.View}: {replanRefusal}");
                shortfalls.Add($"{target.View}: {replanRefusal}");
                continue;
            }

            if (plan.IsComplete)
            {
                /* Its source moved under it and it is already covered — normal for a daily whose hourly
                   turned out to reach no further back than the daily already did. */
                output.WriteLine($"    already covers {target.Source} — nothing to do.");
                continue;
            }

            /* #7981: which slices the engine already counts as built. Every planned slice sits below the
               coverage floor, so the rollup holds nothing in it; when the invalidation log has no entry over it
               either, a plain refresh does nothing there. That is the shape after a rollup's own retention has
               dropped buckets it had built (dropping writes no invalidation), as on a store whose raw data has
               an outage gap: every plain slice ran for nothing, and the forced fallback below did all the work
               over the whole range. Such a slice runs forced from the start instead. Without the log, every
               slice runs plain and the fallback still repairs a shortfall. */
            IReadOnlyList<(long Lowest, long Greatest)>? invalidations = null;
            try
            {
                invalidations = await RollupBackfill.ReadInvalidationLogAsync(connection, plan.View, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"    NOTE: the invalidation log for {plan.View} could not be read ({FirstLineOf(ex.Message)}); every slice runs plain.");
            }

            var slices = RollupBackfill.Slices(plan.FromUtc, plan.ToUtc)
                .Select(s => (s.FromUtc, s.ToUtc, Forced: invalidations is { Count: > 0 } && RollupBackfill.CountedAsBuilt(invalidations, s.FromUtc, s.ToUtc)))
                .ToList();
            var forcedSlices = slices.Count(s => s.Forced);
            if (forcedSlices > 0)
            {
                output.WriteLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"    {forcedSlices:N0} of {plan.Slices:N0} slices run forced: the rollup counts them as built but holds nothing in them, so a plain refresh over them would do nothing. Its own retention dropping buckets it had built leaves this shape."));
            }

            /* #10634: the width an off-grid aggregate's chunks get is set by the service's start sweep. This verb can run after a rung
               created the aggregate (V337's CPU rollups) and before that sweep, or after the sweep's width step failed for the view, and
               its first slice would then make chunks at TimescaleDB's default width, which stay until retention ages them out. Nothing
               happens when the width is set or the view is not off the grid.

               A width that cannot be set skips THIS rollup's slices and goes on to the next, like the re-probe above: the rollups are
               independent, and the slices would make chunks at the default width that stay until retention ages them out, which is
               the defect this call exists to prevent. The service's start sweep sets the width, so a re-run after it fills the rollup. */
            try
            {
                await TimescaleSupport.EnsureOffGridMaterializationChunkIntervalAsync(connection, plan.View, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"    [FAILED] {plan.View}: its chunk width could not be set ({FirstLineOf(ex.Message)}); its slices were not run.");
                shortfalls.Add($"{plan.View} was not backfilled: its chunk width could not be set, and slices run without it would make chunks at the default width. Re-run once the service has started, its start sweep sets the width");
                continue;
            }

            var completed = 0L;
            var sliceFailed = false;
            string? sliceFailure = null;
            var forceUnavailable = false;
            var floorSkippedSlices = 0;
            var sliceSkipReasons = new List<string>();
            foreach (var (from, to, forced) in slices)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var force = forced && !forceUnavailable;
                try
                {
                    RefreshResult slice;
                    try
                    {
                        slice = await RollupBackfill.RunSliceResultAsync(connection, plan.View, from, to, disclosure, cancellationToken, force: force);
                    }
                    catch (PostgresException ex) when (force && ex.SqlState == RollupBackfill.UndefinedFunctionSqlState)
                    {
                        /* force arrived in TimescaleDB 2.18. On an older bring-your-own store the slices run
                           plain, said once, and a shortfall is reported below as on any such store. */
                        forceUnavailable = true;
                        force = false;
                        error.WriteLine($"    forced refresh unavailable on this store ({FirstLineOf(ex.Message)}); the slices run plain.");
                        slice = await RollupBackfill.RunSliceResultAsync(connection, plan.View, from, to, disclosure, cancellationToken);
                    }

                    var floor = slice.CoverageFloor;
                    completed++;
                    output.WriteLine(string.Create(
                        CultureInfo.InvariantCulture,
                        $"    [{completed:N0}/{plan.Slices:N0}] {from:yyyy-MM-dd} -> {to:yyyy-MM-dd}{(force ? ", forced" : "")}{(slice.SkippedBelowFloor is DateTime skippedAt ? SliceSkipText(skippedAt, PartialDayReason(slice)) : "")}; coverage now starts {floor:yyyy-MM-dd HH:mm}"));
                    if (slice.SkippedBelowFloor is not null)
                    {
                        floorSkippedSlices++;
                        var skipReason = SliceSkipReason(slice);
                        if (!sliceSkipReasons.Contains(skipReason))
                        {
                            sliceSkipReasons.Add(skipReason);
                        }
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    error.WriteLine($"    FAILED at {from:yyyy-MM-dd}: {ex.Message}");
                    sliceFailed = true;
                    sliceFailure = ex.Message;
                    break;
                }
            }

            /* #10645: a slice that completed and then could not release the corrected daily copy's lock closed the session, so the floor
               read and the probe below would end the verb in "Connection is not open" instead of this report. Nothing more runs on it. */
            if (connection.State != System.Data.ConnectionState.Open)
            {
                shortfalls.Add($"{plan.View} and the rollups after it were not finished: the session closed after a failed slice ({FirstLineOf(sliceFailure ?? "the connection is no longer open")})");
                break;
            }

            /* CONVERGENCE IS MEASURED, NEVER INFERRED. A refresh that stops on its internal batch cap logs
               server-side and returns success to the client, so "the calls did not throw" is no evidence that
               the range was materialized. The only honest check is to re-read the floor from DATA and compare
               it to the raw row it had to reach. */
            var finalFloor = await RollupBackfill.ReadCoverageFloorAsync(connection, plan.View, cancellationToken);
            var after = await RollupBackfill.ProbeAsync(connection, plan.View, target.Source, target.SourceTimeColumn, cancellationToken);
            var reached = finalFloor is not null && after.SourceOldestUtc is not null && finalFloor <= after.SourceOldestUtc;

            /* Short WITHOUT a slice having failed means the refreshes reported success over a range they did
               not materialize — the signature of an earlier pass cut short, whose invalidation records a plain
               refresh will now skip straight over. A slice the log showed as built already ran forced above;
               this catches what the log did not show, and it is the only case the forced form is worth paying
               for over the whole range. */
            if (!reached && !sliceFailed && after.SourceOldestUtc is not null)
            {
                output.WriteLine($"    {plan.View} is still short after every slice; escalating to a forced refresh over the range.");
                try
                {
                    var escalation = await RollupBackfill.RepairResultAsync(connection, plan.View, plan.FromUtc, plan.ToUtc, disclosure, cancellationToken);
                    finalFloor = escalation.CoverageFloor;
                    reached = finalFloor is not null && finalFloor <= after.SourceOldestUtc;
                    if (escalation.SkippedBelowFloor is DateTime escalationSkippedAt)
                    {
                        /* #10720: the rollup's refresh floor left the whole range out, so the forced refresh ran nothing and the floor below is
                           the one the slices left, not one it reached. Said as skipped, with the floor. */
                        output.WriteLine(EscalationSkipLine(plan.View, escalationSkippedAt, PartialDayReason(escalation)));
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    /* force arrived in TimescaleDB 2.18 — an older bring-your-own store raises 42883 here.
                       Reported, not fatal: the shortfall is already going to be reported below. */
                    error.WriteLine($"    forced refresh unavailable on this store ({ex.Message}).");
                }
            }

            if (reached)
            {
                output.WriteLine($"    COVERED: {plan.View} now starts at {finalFloor:yyyy-MM-dd HH:mm}, at or before {target.Source}'s oldest row ({after.SourceOldestUtc:yyyy-MM-dd HH:mm}) — which is what the arming gate measures for this tier.");
            }
            else
            {
                shortfalls.Add($"{plan.View} reaches back to {finalFloor:yyyy-MM-dd HH:mm} but its source {target.Source} reaches back to {after.SourceOldestUtc:yyyy-MM-dd HH:mm}");
                error.WriteLine(
                    $"    SHORT: {plan.View} did not reach its source {target.Source}'s oldest row" +
                    SliceShortCause(sliceFailed, completed, floorSkippedSlices, sliceSkipReasons));
            }
        }

        output.WriteLine();
        /* A refusal from the planning pass counts as a shortfall here too: those rollups were never attempted,
           so DONE would be a lie about them even when every rollup that DID run reached coverage. */
        shortfalls.AddRange(refusedPlans);

        if (shortfalls.Count > 0)
        {
            error.WriteLine("INCOMPLETE. These rollups do not yet cover their sources, so their retention policies stay held:");
            foreach (var shortfall in shortfalls)
            {
                error.WriteLine("  - " + shortfall);
            }

            error.WriteLine();
            error.WriteLine("Re-run --backfill-rollups; it resumes from the measured floor.");
            return 1;
        }

        output.WriteLine("DONE. Every rollup now covers its own source, which is what each retention policy's arming gate measures.");
        output.WriteLine();
        output.WriteLine("NEXT: nothing, unless you are in a hurry. The running service re-judges every held retention policy");
        output.WriteLine("on its hourly store-maintenance tick (and at every start) and releases the ones this coverage now");
        output.WriteLine("satisfies by itself — there is no arming step here and nothing to run by hand. The service log line");
        output.WriteLine("  'Retention re-evaluation: 0 policies held, N armed this pass, K unchanged'");
        output.WriteLine("on the next hour is the confirmation; the first purge then reclaims the raw tables in one pass, and");
        output.WriteLine("the Retention Held alert resolves on the hour after that. To arm immediately instead, restart the");
        output.WriteLine("PerformanceMonitor Darling service: the same gate runs on the start path.");
        output.WriteLine();
        /* #7114: this used to warn that a rollup's own retention could trim the coverage this run built before
           the hourly re-evaluation armed off it, putting the hold back. The gate now checks a rollup whose own
           retention is armed only as far back as that retention keeps, so that trim cannot re-hold anything. */
        output.WriteLine("A rollup's own retention may trim the older days this run built before then. That does not undo it:");
        output.WriteLine("the gate checks a rollup whose own retention is armed only as far back as that retention keeps.");
        return 0;
    }

    /// <summary>
    /// Free space on the volume the store's data directory lives on. Asked of the STORE
    /// (<c>current_setting('data_directory')</c>) rather than derived from config, so it is right in
    /// bring-your-own mode too. Returns an error string rather than a number in the two cases where measuring
    /// would measure the WRONG volume: the login cannot read the setting, or the store is on another host so
    /// the path does not exist here.
    /// </summary>
    internal static Task<(long FreeBytes, string? Error)> ResolveStoreFreeSpaceAsync(
        NpgsqlConnection connection, long? givenFreeBytes, CancellationToken cancellationToken)
        => ResolveFreeSpaceAsync(
            givenFreeBytes,
            token => RollupBackfill.DataDirectoryAsync(connection, token),
            readAvailableFreeBytes: null,
            cancellationToken);

    /// <summary>
    /// The step that picks the free-space number (#6791). With <paramref name="givenFreeBytes"/> (the operator's
    /// <c>--free-space</c>) the store is NOT asked for its data directory and the path is NOT looked for on this
    /// machine, because the store is on another host and neither answer would be about its volume. Without it the
    /// store is asked and the directory is measured here. The caller runs the same comparison on either number.
    /// </summary>
    internal static async Task<(long FreeBytes, string? Error)> ResolveFreeSpaceAsync(
        long? givenFreeBytes,
        Func<CancellationToken, Task<string?>> readDataDirectory,
        Func<string, long>? readAvailableFreeBytes,
        CancellationToken cancellationToken)
    {
        if (givenFreeBytes is { } given)
        {
            return (given, null);
        }

        var dataDirectory = await readDataDirectory(cancellationToken);
        return ResolveDirectoryFreeSpace(dataDirectory, readAvailableFreeBytes);
    }

    /// <summary>The sentence the two "cannot measure it here" refusals end on: the way out (#6791).</summary>
    private const string FreeSpaceWayOut =
        " Check the free space of the store's data volume on the store host (for example df -h <data_directory> there)" +
        " and pass it with --free-space <size>, for example --free-space 41G.";

    /// <summary>
    /// The mount a path lives on: of <paramref name="mountRoots"/>, the one whose root is the longest path prefix
    /// of <paramref name="fullPath"/> (#6791). A root matches only on a separator boundary, so /var/lib/pg does not
    /// claim /var/lib/pgdata. Null when no root contains the path. PURE, so a test can give it a container's mount
    /// table. Paths use '/' (the Linux and macOS case; Windows reads its volume another way).
    /// </summary>
    internal static string? ChooseMountRoot(IEnumerable<string> mountRoots, string fullPath)
    {
        string? best = null;
        foreach (var root in mountRoots)
        {
            if (string.IsNullOrEmpty(root))
            {
                continue;
            }

            var bare = root.Length > 1 ? root.TrimEnd('/') : root;
            var contains = bare == "/"
                || string.Equals(fullPath, bare, StringComparison.Ordinal)
                || fullPath.StartsWith(bare + "/", StringComparison.Ordinal);
            if (contains && (best is null || bare.Length > best.TrimEnd('/').Length))
            {
                best = root;
            }
        }

        return best;
    }

    /// <summary>
    /// Free bytes on the volume holding <paramref name="directory"/> outside Windows: the mount with the longest
    /// matching root, not the path root, which is always / on Linux and is the wrong volume whenever the data
    /// directory has a mount of its own (#6791).
    /// </summary>
    private static long ReadMountAvailableFreeBytes(string directory)
    {
        var fullPath = Path.GetFullPath(directory);
        var drives = DriveInfo.GetDrives();
        var root = ChooseMountRoot(drives.Select(d => d.Name), fullPath);
        var drive = root is null ? null : Array.Find(drives, d => d.Name == root);
        return (drive ?? new DriveInfo(Path.GetPathRoot(fullPath)!)).AvailableFreeSpace;
    }

    /// <summary>
    /// <see cref="ResolveStoreFreeSpaceAsync"/> once the data directory is known. On Windows the free space is
    /// read for the volume that holds the directory, so a data directory on a volume mounted at a folder is
    /// judged by its own volume and not by the one behind its drive letter, which is the number that decides
    /// whether a materialization or a rewrite has room. Elsewhere the free-space call does not exist and the read is the
    /// path root's. <paramref name="readAvailableFreeBytes"/> replaces the read, so a test can say what the
    /// volume holds and what a failed read looks like.
    /// </summary>
    internal static (long FreeBytes, string? Error) ResolveDirectoryFreeSpace(
        string? dataDirectory, Func<string, long>? readAvailableFreeBytes = null)
    {
        if (string.IsNullOrWhiteSpace(dataDirectory))
        {
            return (0, "could not read the store's data_directory, so the free space on the volume that will grow is unknown. The login needs superuser or pg_read_all_settings." + FreeSpaceWayOut);
        }

        if (!Directory.Exists(dataDirectory))
        {
            return (0, $"the store's data directory ({dataDirectory}) does not exist on this machine, so the store is on another host and this machine's free space is not the number that matters. Run this verb ON the store host." + FreeSpaceWayOut);
        }

        try
        {
            if (readAvailableFreeBytes is null)
            {
                if (OperatingSystem.IsWindows())
                {
                    readAvailableFreeBytes = DarlingStoreUpgrade.ReadAvailableFreeBytes;
                }
                else
                {
                    readAvailableFreeBytes = ReadMountAvailableFreeBytes;
                }
            }

            return (readAvailableFreeBytes(dataDirectory), null);
        }
        catch (Exception ex)
        {
            return (0, $"could not read free space for {dataDirectory}: {ex.Message}.");
        }
    }

    /// <summary>
    /// The refusal, with the exact shortfall and the two things an operator can actually do about it. PURE, so
    /// the numbers and the options pin in a unit test — which matters precisely because this message only ever
    /// appears in the situation nobody wants to reproduce by hand.
    /// </summary>
    public static string FormatDiskRefusal(long estimatedBytes, long freeBytes)
    {
        var required = RollupBackfill.RequiredBytes(estimatedBytes);
        var shortfall = required - freeBytes;

        return string.Create(CultureInfo.InvariantCulture, $@"REFUSING: not enough free space to back fill safely.

  Estimated materialization : {RollupBackfillPlan.FormatBytes(estimatedBytes)}
  Required free space       : {RollupBackfillPlan.FormatBytes(required)}  (estimate x {RollupBackfill.SafetyFactor:0.##} headroom + {RollupBackfillPlan.FormatBytes(RollupBackfill.ReserveBytes)} reserve)
  Free space now            : {RollupBackfillPlan.FormatBytes(freeBytes)}
  SHORT BY                  : {RollupBackfillPlan.FormatBytes(shortfall)}

The rollups have to materialize the WHOLE history before the arming gate will release the raw
retention policies, so peak disk comes BEFORE any reclaim. Running this now would fill the volume
and take the store down without ever reaching the point where it frees anything.

Your options:
  1. Grow the volume by at least {RollupBackfillPlan.FormatBytes(shortfall)} and re-run. This is the option that ends
     with the raw purges armed and the space reclaimed permanently.
  2. Accept waiting. Nothing is broken and nothing is being lost: the arming gate is holding the raw
     purges closed precisely because the rollups do not cover this history yet, and reads of those old
     windows are served from raw. Raw keeps growing at full rate until the backfill happens, so this
     buys time rather than solving it.

Re-run with --dry-run at any time to re-check the numbers; the plan is recomputed from the store.");
    }

    /// <summary>A duration an operator can plan around ("about 3 hours"), not a timespan literal.</summary>
    private static string DescribeDuration(TimeSpan duration)
    {
        if (duration < TimeSpan.FromMinutes(1))
        {
            return "under a minute";
        }

        if (duration < TimeSpan.FromHours(1))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{duration.TotalMinutes:0} minutes");
        }

        return duration < TimeSpan.FromDays(1)
            ? string.Create(CultureInfo.InvariantCulture, $"{duration.TotalHours:0.#} hours")
            : string.Create(CultureInfo.InvariantCulture, $"{duration.TotalDays:0.#} days");
    }
}
