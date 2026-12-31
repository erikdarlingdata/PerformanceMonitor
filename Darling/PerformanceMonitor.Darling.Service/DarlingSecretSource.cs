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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Secret indirection (#1804): a secret slot in darling.json (server <c>password</c>, <c>smtp.password</c>, mcp/web
/// <c>network.token</c>) also takes <c>env:NAME</c> or <c>file:/path</c> (trimmed: compose secret mounts end in a newline). It
/// avoids plaintext warnings and works on Linux, where DPAPI (<see cref="DarlingSecrets"/>) does not exist.
/// <para>A literal password starting <c>env:</c> or <c>file:</c> must go in a file. Prefixes match case-sensitively.</para>
/// </summary>
public static class DarlingSecretSource
{
    private const string EnvPrefix = "env:";
    private const string FilePrefix = "file:";

    /* Where a "readable by ordinary users" warning about a file: target goes. The resolvers are static and run from
       config properties with no logger of their own; the service points this at its logger when it starts. A secret
       is resolved on every use, so each path is reported once per process. */
    private static Action<string>? _fileAccessWarning;
    private static readonly HashSet<string> s_warnedPaths = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Routes the warning a world-readable <c>file:</c> secret raises to <paramref name="sink"/>; null
    /// drops it (the CLI, and every test that does not ask for it).</summary>
    public static void ReportFileAccessTo(Action<string>? sink)
    {
        _fileAccessWarning = sink;
        lock (s_warnedPaths)
        {
            s_warnedPaths.Clear();
        }
    }

    /// <summary>
    /// Warns once per path when a <c>file:</c> target is readable by ordinary local users, since read access is the secret.
    /// Windows only: in a container the container boundary is the control.
    /// </summary>
    private static void WarnWhenReadableByOrdinaryUsers(string path, string settingName)
    {
        if (_fileAccessWarning is not { } warn
            || !OperatingSystem.IsWindows()
            || !DarlingFileSecurity.IsReadableByOrdinaryUsers(path))
        {
            return;
        }

        lock (s_warnedPaths)
        {
            if (!s_warnedPaths.Add(path))
            {
                return;
            }
        }

        warn(
            $"{settingName}: secret file '{path}' is readable by Users, Authenticated Users, Everyone or INTERACTIVE, so " +
            "any local account can read this secret. Restrict it to SYSTEM, Administrators and the service account.");
    }

    /// <summary>True when <paramref name="value"/> is a reference rather than a literal — the callers'
    /// plaintext warnings key on this (a reference is not plaintext-in-config).</summary>
    public static bool IsReference(string? value)
        => value is not null
           && (value.StartsWith(EnvPrefix, StringComparison.Ordinal)
               || value.StartsWith(FilePrefix, StringComparison.Ordinal));

    /// <summary>The sentence every request path answers with when a password field holds a reference. It names no
    /// value: the text the caller typed is never repeated.</summary>
    internal const string RequestReferenceRefusalText = ServerConnectionRule.ReferenceRefusedText;

    /// <summary>
    /// The one check a request path (web add/edit, MCP add_servers/edit_server, test_connect) makes on a password: null when it is
    /// used as typed, otherwise <see cref="RequestReferenceRefusalText"/>. It is <see cref="IsReference"/> and nothing more, so it
    /// refuses exactly what <see cref="Resolve"/> would dereference.
    /// </summary>
    internal static string? RequestReferenceRefusal(string? value)
        => IsReference(value) ? RequestReferenceRefusalText : null;

    /// <summary>
    /// Resolves a secret slot's value: a reference is dereferenced (a missing or empty target is a configuration error naming both
    /// the setting and the target), a literal passes through.
    /// </summary>
    public static string Resolve(string value, string settingName)
    {
        if (value is null)
        {
            throw new ArgumentNullException(nameof(value));
        }

        if (value.StartsWith(EnvPrefix, StringComparison.Ordinal))
        {
            var name = value.Substring(EnvPrefix.Length).Trim();
            if (name.Length == 0)
            {
                throw new InvalidOperationException($"{settingName}: 'env:' reference names no environment variable.");
            }

            /* Whitespace-only is as empty as empty (#3914): the file branch below trims its contents, and a caller
               that treats a blank result as "not set" must never receive one from a variable that IS set. */
            var resolved = Environment.GetEnvironmentVariable(name);
            if (string.IsNullOrWhiteSpace(resolved))
            {
                throw new InvalidOperationException(
                    $"{settingName}: environment variable '{name}' is not set (or empty or blank) — the referenced secret cannot resolve.");
            }

            return resolved;
        }

        if (value.StartsWith(FilePrefix, StringComparison.Ordinal))
        {
            var path = value.Substring(FilePrefix.Length).Trim();
            if (path.Length == 0)
            {
                throw new InvalidOperationException($"{settingName}: 'file:' reference names no path.");
            }

            string contents;
            try
            {
                contents = File.ReadAllText(path);
            }
            catch (Exception ex)
            {
                throw new InvalidOperationException(CouldNotRead(settingName, path, ex), ex);
            }

            WarnWhenReadableByOrdinaryUsers(path, settingName);

            /* Trimmed: compose secrets and hand-written credential files end with a newline, and a
               trailing newline inside a password is never what the operator meant. */
            var trimmed = contents.Trim();
            if (trimmed.Length == 0)
            {
                throw new InvalidOperationException(
                    $"{settingName}: secret file '{path}' is empty — the referenced secret cannot resolve.");
            }

            return trimmed;
        }

        return value;
    }

    /// <summary>
    /// The refusal for an unreadable <c>file:</c> secret (#1804, #9793). On Unix a missing compose secret says
    /// <c>docker compose up -d</c> mounts it and <c>restart</c> does not. A denied file names the service account and the file's
    /// owner and mode, never content or length. A non-root service (#8141) also gets the fix from docs/darling/security.md. It runs
    /// at config load, before the credentials-directory refusal, so it must say both.
    /// </summary>
    internal static string CouldNotRead(string settingName, string path, Exception ex)
    {
        var refusal = $"{settingName}: secret file '{path}' could not be read: {ex.Message}";
        if (ComposeCredentialDirectoryGuard.Current.UnixModes is not { } modes)
        {
            return refusal;
        }

        var lead = refusal.TrimEnd('.') + ". ";
        if (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return lead + MissingFileAdvice(settingName, path);
        }

        if (ex is not UnauthorizedAccessException)
        {
            return refusal;
        }

        var euid = modes.EffectiveUserId;
        var account = $"The service runs as {DescribeAccount(euid, modes.EffectiveUserName)}";
        if (euid == 0)
        {
            return lead + account + DescribeFile(modes, path) + ".";
        }

        var facts = account + ", which cannot read it" + DescribeFile(modes, path) + ". ";
        return path.StartsWith(ComposeSecretsMount, StringComparison.Ordinal)
            ? lead + facts + "If this install ran as root before, run these once on the host, in the compose folder: "
                + $"{ComposeSecretsModeFix}, then {DarlingManagedRoles.ComposeVolumeOwnershipCommand(euid)}; "
                + $"then restart the service (docker compose restart darling). See Container user in {DocsSite.DarlingSecurity}."
            : lead + facts + $"Give that user read access to '{path}', then restart the service.";
    }

    /// <summary>What to do about a secret file that is not there (#9793). A compose secret exists in the container only
    /// when <c>docker compose up -d</c> has recreated it with the secret listed, which a restart does not do. Shared with the
    /// password key's own refusal, which reads a <c>file:</c> reference through <see cref="DarlingPasswordKeyFileReader"/>.</summary>
    internal static string MissingFileAdvice(string settingName, string path)
    {
        if (path.StartsWith(ComposeSecretsMount, StringComparison.Ordinal) && path.Length > ComposeSecretsMount.Length)
        {
            var secret = path[ComposeSecretsMount.Length..];
            return $"The file is not there: '{path}' is where compose mounts the secret named '{secret}'. "
                + "Compose mounts a secret only when 'docker compose up -d' runs after the secret is listed under the service and under secrets: in docker-compose.yml, "
                + "and 'docker compose restart' does not mount it.";
        }

        return $"The file is not there: '{path}'. Create it, or correct the path in {settingName}, then restart the service. "
            + "In a container, a file mounted from the host appears only after 'docker compose up -d' recreates the container with the mount listed in docker-compose.yml.";
    }

    private static string DescribeAccount(uint userId, string? userName)
    {
        var id = userId.ToString(CultureInfo.InvariantCulture);
        return string.IsNullOrWhiteSpace(userName) ? $"user {id}" : $"user {id} ({userName})";
    }

    /// <summary>The file's owner and mode as a stat gives them, which needs no read of the file. Empty when neither can be
    /// told, so the message says only what it knows.</summary>
    private static string DescribeFile(IUnixDirectoryModes modes, string path)
    {
        string? owner = null;
        string? mode = null;
        try
        {
            if (modes.OwnerOf(path) is { } found)
            {
                owner = $"user {found.UserId.ToString(CultureInfo.InvariantCulture)}";
            }
        }
        catch (Exception lookup) when (lookup is IOException or UnauthorizedAccessException or PlatformNotSupportedException)
        {
            // A stat that fails leaves out the part it would have answered.
        }

        try
        {
            mode = Convert.ToString((int)modes.Get(path) & 0xFFF, 8).PadLeft(4, '0');
        }
        catch (Exception lookup) when (lookup is IOException or UnauthorizedAccessException or PlatformNotSupportedException)
        {
            // The owner is still worth saying when the mode cannot be read.
        }

        return (owner, mode) switch
        {
            (not null, not null) => $". The file is owned by {owner} and its mode is {mode}",
            (not null, null) => $". The file is owned by {owner}",
            (null, not null) => $". The file's mode is {mode}",
            _ => "",
        };
    }

    /// <summary>
    /// The log line for an unresolved network token (#9793). <c>ResolveToken</c> reads <c>encryptedToken</c> when set, else the
    /// token reference. An <c>encryptedToken</c> may be a DPAPI blob from another machine, so its line says to make a new one.
    /// </summary>
    /// <param name="tokenName">The token as the log names it.</param>
    /// <param name="section">The config section, <c>mcp.network</c> or <c>web.network</c>.</param>
    /// <param name="consequence">What the failure stops, as a sentence.</param>
    /// <param name="detail">The exception's message.</param>
    /// <param name="encrypted">Whether <c>encryptedToken</c> was the setting read.</param>
    internal static string DescribeTokenReadFailure(string tokenName, string section, string consequence, string detail, bool encrypted)
        => encrypted
            ? $"{tokenName} ({section}.encryptedToken) could not be decrypted ({detail}). {consequence} "
                + "A token made on another machine or account cannot be read here. "
                + $"Run PerformanceMonitor.Darling.Service.exe --encrypt-password on this machine and put the new value in {section}.encryptedToken. "
                + $"On another OS, remove it and set {section}.token to an env: or file: reference."
            : $"{tokenName} could not be read ({detail}). {consequence}";

    /// <summary>Where compose mounts a service's secrets.</summary>
    internal const string ComposeSecretsMount = "/run/secrets/";

    /// <summary>The host command that lets the container's user read the compose folder's files while
    /// <c>secrets/</c> stays closed to other host users (#8141) and a password key kept there is left alone (#8290);
    /// docs/darling/security.md gives the same line.</summary>
    internal const string ComposeSecretsModeFix = "chmod 700 secrets && chmod 644 darling.json && find secrets -type f ! -name password_key -exec chmod 644 {} +";
}
