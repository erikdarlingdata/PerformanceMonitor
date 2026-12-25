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

/// <summary>What the exe should do for its command line, decided from the first argument by <see cref="DarlingCliCommands.ClassifyStartupArgs"/> (#1581).
/// An unrecognized flag must not fall through into a service startup, which would spawn a second instance.
/// Only <see cref="StartHost"/> (no args) or a recognized verb reaches the host.</summary>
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

/// <summary>One-shot CLI verbs the service exe supports alongside the Windows-service host, such as the <c>--test-connection</c> / <c>--validate-config</c> pre-flight.
/// It probes every configured server through the same <see cref="DarlingServerConnector.ProbeAsync"/> path the <c>test_connect</c> command runs,
/// so a config that validates here connects identically under the service. Output formatting (<see cref="FormatProbeLine"/>) is split out to test without live SQL.</summary>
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

    /// <summary><c>--grant-cert-key-access &lt;thumbprint&gt; [--account &lt;name&gt;] [--store-location &lt;LocalMachine|CurrentUser&gt;]
    /// [--store-name &lt;name&gt;]</c> (#7718): adds one Read entry for one account (default the service's registered account) to the certificate's private key,
    /// keeping every existing entry. Changes nothing without elevation (LocalMachine) or when the account already has Read. See <see cref="DarlingTlsKeyAccess"/>.</summary>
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

    /// <summary>The arguments after <c>--harden-files</c>: <c>[--tls-key-files-only] [--config &lt;path to darling.json&gt;]</c>.
    /// The config path may also be the one bare argument, but not both. Returns false with a printable <paramref name="errorMessage"/> otherwise.</summary>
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

    /// <summary>The <c>--harden-files</c> verb over the arguments after it: <c>--tls-key-files-only</c> runs only the TLS key-file
    /// step (#5700). The two steps are parameters so a test can see which one runs.</summary>
    [SupportedOSPlatform("windows")]
    internal static int RunHardenFiles(string[] rest, TextWriter output, TextWriter error,
        Func<string?, TextWriter, TextWriter, int>? tlsKeyFilesStep = null, Func<string?, TextWriter, TextWriter, int>? fullStep = null)
    {
        if (!TryParseHardenFilesArgs(rest, out var configPath, out var tlsKeyFilesOnly, out var usage))
        {
            error.WriteLine(usage);
            return 1;
        }

        var step = tlsKeyFilesOnly
            ? tlsKeyFilesStep ?? ((path, o, e) => HardenTlsKeyFilesOnly(path, o, e))
            : fullStep ?? ((path, o, e) => HardenFiles(path, o, e));
        return step(configPath, output, error);
    }

    /// <summary>The first lines <c>--harden-files</c> prints (#5700): the config file checked and, when no path was passed and <c>DARLING_CONFIG</c> is set, that the path came from it.
    /// The service does not read the variable, so the administrator may be checking a different file from the service's.</summary>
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

    /// <summary>The verb <see cref="ToggleCollectorAsync"/> handles with <c>enable: true</c>: turn one collector ON in the store's schedule overrides,
    /// fleet-wide or for one server (#3752). The one collector that ships OFF (<c>long_query_completions</c>) cannot run without it on a headless install.</summary>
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

    /// <summary>The verb <see cref="NewPasswordKey"/> handles: <c>--new-password-key &lt;path&gt;</c> writes a new password key
    /// to a path for a <c>passwordKey</c> secret and prints only its fingerprint (#8006).</summary>
    public static bool IsNewPasswordKeyVerb(string arg) =>
        string.Equals(arg, "--new-password-key", StringComparison.OrdinalIgnoreCase);

    private const string NewPasswordKeyUsage = "Usage: --new-password-key <path>";

    /// <summary><c>--new-password-key &lt;path&gt;</c> (#8006): writes a new password key to <paramref name="rest"/>'s one path as one line of base64 PKCS#8,
    /// then prints the path and the key's fingerprint, never the key. It reads no configuration and opens no store.
    /// It never writes over anything: the file is created with create-new semantics and a path that holds anything is refused.
    /// On Windows the hardened ACL is applied at creation, elsewhere the mode is 0600. Returns 0 when written, else 1.</summary>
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

    /// <summary>The write behind <c>--new-password-key</c> and the MCP <c>new_password_key</c> tool (#9644). With <paramref name="fixedPath"/> the file goes there.
    /// With <paramref name="pathForKeyId"/> the path is made from the new key's fingerprint, after the key exists. Never writes over anything.</summary>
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

    /// <summary><c>--reset-password-key [--config &lt;path&gt;]</c>: on the owner connection, in one transaction, counts the saved passwords sealed to the current key
    /// and marks that key <c>replaced</c> with the reason <c>reset</c>. Without <c>passwordKey</c>, the next service start retires the key file and makes a new one.
    /// With it, the start reports <c>reset_pending</c> until a new key is put in that source (#8006). Key files are never touched here.</summary>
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

    /// <summary>What <see cref="ResetPasswordKeyInStoreAsync"/> did: <see cref="Replaced"/> is false when the store published no current key
    /// or <see cref="FingerprintMismatch"/> refused the call. <see cref="SealedPasswords"/> counts the passwords sealed to it,
    /// and <see cref="Text"/> is the sentence the CLI prints and the MCP <c>reset_password_key</c> tool returns.
    /// <see cref="FingerprintMismatch"/> is true when an expected fingerprint was given and the current key differed: nothing changed.</summary>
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

    /// <summary>The one place a password key reset is made (#9644), on the store owner's connection in one transaction.
    /// Marking the current key <c>replaced</c> takes its row lock before the sealed passwords are counted, so a password saved earlier is counted.
    /// With <paramref name="expectedFingerprint"/> the marked key must match or the transaction rolls back.
    /// After the mark the commit ignores <paramref name="cancellationToken"/>. Key files are never touched.</summary>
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

    /// <summary>The verb <see cref="DropXeSessionsAsync(string[], TextWriter, TextWriter, CancellationToken)"/> handles: drop the Extended Events sessions
    /// Darling created on a server this service still monitors, or with <c>--print-sql</c> print the guarded DROP statements for one no longer configured (#4732).
    /// The service never drops them on server removal: the names are shared with Lite and any other Darling service, and an unreachable server cannot be cleaned.</summary>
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

    /// <summary>Every one-shot CLI verb the exe recognizes as its FIRST argument: the allow-list <see cref="ClassifyStartupArgs"/> uses and that Program's dispatch mirrors.
    /// Excludes <c>--version</c> and <c>--help</c>, which are their own classifications.</summary>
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

    /// <summary>Classifies the exe's command line from its FIRST argument (#1581): no args run the host, a recognized verb dispatches,
    /// <c>--version</c> and <c>--help</c> print and exit, and anything else is an unknown option that must NOT start the host (it would spawn a second instance).</summary>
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

    /// <summary>The product version for <c>--version</c>: the assembly's informational version with any <c>+build</c> suffix stripped, else the assembly version.</summary>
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
        "  " + entryPoint + " --grant-script <server-name> [--finops] [--azure] [--rds] [--cloudsql] [--config <path>]   Print the T-SQL that creates the monitoring login and grants what Darling needs on a monitored server (the SQL login the entry uses, or the service account for Windows authentication). Safe to run twice. Connects to no monitored server." + Environment.NewLine +
        "  " + entryPoint + " --grant-script --host <host> [--auth sql|integrated|windows|serviceprincipal|managedidentity] [--username <login>] [--finops] [--azure] [--rds] [--cloudsql]   The same for a host not yet added. Without --auth it is integrated on Windows or with --service-account, and sql otherwise on Linux and in a container." + Environment.NewLine +
        "  " + entryPoint + " --prepare-provision-roles --login <file> --login-kind password|connection-string --passwords <dir> --out <dir> --wait-seconds <n> [--host <h> --port <p> --database <d> --username <u> --ssl-mode <mode> [--root-certificate <path>]]   Used by the chart's store-roles Job: wait for the store schema, check ownership and write the rendered provision-roles.sql, a pgpass and a libpq env file into --out. Prints no password." + Environment.NewLine +
        "  " + entryPoint + " --backfill-rollups --dry-run   Show the plan, the disk estimate and the time budget, and change nothing.";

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


    /// <summary><c>--validate-config</c>'s wording. Tests pin the "validating darling.json's own server list instead" text, so it
    /// stays as it was.</summary>
    private static readonly RegistryListWording ValidateConfigRegistryWording = new(
        "validating darling.json's own server list instead.",
        "They are not part of this validation — the store governs which servers actually run.");

    /// <summary><c>--drop-xe-sessions</c>'s wording: it matches the typed name against the list, and validates nothing.</summary>
    private static readonly RegistryListWording DropXeSessionsRegistryWording = new(
        "matching the server name against darling.json's own server list instead.",
        "They are not matched against the server name you typed; the store governs which servers actually run.");

    private static readonly System.Text.RegularExpressions.Regex FreeSpaceSizePattern = new(
        @"^\s*(?<number>-?\d+(?:\.\d+)?)\s*(?:(?<unit>[KMGTkmgt])(?:[iI]?[bB])?|[bB])?\s*$",
        System.Text.RegularExpressions.RegexOptions.CultureInvariant | System.Text.RegularExpressions.RegexOptions.NonBacktracking);
}
