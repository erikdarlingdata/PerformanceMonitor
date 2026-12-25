/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// DPAPI protection for SQL-auth passwords in darling.json. LocalMachine scope on purpose: an administrator can encrypt a
/// password interactively (--encrypt-password) that the service account decrypts on the same machine. The blob is machine-bound:
/// moving darling.json to another machine requires re-encrypting.
/// </summary>
public static class DarlingSecrets
{
    private static readonly byte[] s_entropy = Encoding.UTF8.GetBytes("PerformanceMonitor.Darling.v1");

    [SupportedOSPlatform("windows")]
    public static string Protect(string plaintext)
    {
        if (plaintext is null)
        {
            throw new ArgumentNullException(nameof(plaintext));
        }

        var protectedBytes = ProtectedData.Protect(
            Encoding.UTF8.GetBytes(plaintext), s_entropy, DataProtectionScope.LocalMachine);
        return Convert.ToBase64String(protectedBytes);
    }

    /// <summary>
    /// A DPAPI decrypt failure in the operator's terms (#2255). The raw exception reads like SQL Server rejecting a login.
    /// The blobs are <see cref="DataProtectionScope.LocalMachine"/>, so every remedy is "encrypt it on this host".
    /// Shared so the surfaces that hit this explain it alike. The store's credential file needs
    /// <see cref="DescribeStoreCredentialDecryptFailure"/> instead (#4744).
    /// </summary>
    internal static string DescribeDecryptFailure(string what) =>
        $"Could not DPAPI-decrypt {what}. This is a Windows Data Protection failure on THIS host, not SQL Server " +
        "rejecting a login — no credential was ever sent to the server. These blobs are encrypted with " +
        "LocalMachine scope, so they can only be decrypted on the machine that wrote them (any user on it, but " +
        "no other machine). The usual cause is a credential saved by a Viewer running on a DIFFERENT PC: the " +
        "Viewer encrypts on the machine it runs on, so a remotely-added server's password is unreadable here. " +
        "Fix it on this host, any one of: re-add the server from a Viewer running on this machine; run " +
        "'--add-server' here; run '--encrypt-password' here and paste the blob; or store the password as an " +
        "'env:' / 'file:' reference, which is not machine-bound.";

    /// <summary>
    /// The decrypt failure for the managed store's own credential file (#4744). Its password cannot be regenerated, so
    /// <see cref="DescribeDecryptFailure"/>'s remedies do not apply: run the command on the machine that created the store.
    /// </summary>
    /// <param name="credentialFileName">Named in the message.
    /// <see cref="DarlingManagedPostgres.CredentialFileName"/> for the store owner's credential.</param>
    internal static string DescribeStoreCredentialDecryptFailure(string credentialFileName) =>
        "Could not DPAPI-decrypt the store credential. This is a Windows Data Protection failure on THIS machine, " +
        "not PostgreSQL rejecting a login. The store's credential file (" + credentialFileName + ", beside the " +
        "data directory) is encrypted with LocalMachine scope, so only the machine that wrote it can read it. If " +
        "the store was copied here from another machine, run this command on the machine that created it.";

    [SupportedOSPlatform("windows")]
    public static string Unprotect(string base64Blob)
    {
        if (string.IsNullOrWhiteSpace(base64Blob))
        {
            throw new ArgumentException("Encrypted password blob is empty.", nameof(base64Blob));
        }

        var plainBytes = ProtectedData.Unprotect(
            Convert.FromBase64String(base64Blob), s_entropy, DataProtectionScope.LocalMachine);
        return Encoding.UTF8.GetString(plainBytes);
    }

    /// <summary>
    /// True when this machine's data protection opens <paramref name="base64Blob"/>; throws what <see cref="Unprotect"/> throws for
    /// a value that is not a blob or that this machine cannot open. The opened bytes are cleared and no string is built from them,
    /// so the caller never holds the password (the legacy pin step, #5456).
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static bool CanUnprotect(string base64Blob)
    {
        if (string.IsNullOrWhiteSpace(base64Blob))
        {
            throw new ArgumentException("Encrypted password blob is empty.", nameof(base64Blob));
        }

        byte[]? plainBytes = null;
        try
        {
            plainBytes = ProtectedData.Unprotect(
                Convert.FromBase64String(base64Blob), s_entropy, DataProtectionScope.LocalMachine);
            return true;
        }
        finally
        {
            if (plainBytes is not null)
            {
                CryptographicOperations.ZeroMemory(plainBytes);
            }
        }
    }

    /// <summary>What the allow list must hold for <paramref name="reference"/> in <paramref name="slot"/> of <paramref name="server"/>
    /// (#11725): the row's server id, the host and port it names and its encrypt mode and certificate trust, read the way the first-start
    /// seed reads the row.</summary>
    private static SecretReferenceApproval ApprovalFor(MonitoredServer server, string slot, string reference) =>
        SecretReferenceApproval.For(slot, server.ServerId, server.ConnectionIdentity, reference);

    /// <summary>The refusal for a stored reference that darling.json declares for the same server with connection settings that
    /// differ from the registry's (#9693). It names no path and no variable.</summary>
    internal const string ReferenceDeclaredForOtherSettingsText =
        "darling.json declares this password reference for this server with connection settings that differ from the registry's, and a reference is used only for the connection it is declared for. "
        + "Make the two agree: run --edit-server with the file's values (the start-up warning about this server gives the command), or set the entry in darling.json back to the registry's values.";

    /// <summary>
    /// Dereferences a stored <c>env:</c>/<c>file:</c> reference (#5240), first asking
    /// <see cref="DarlingOwnedSecrets.ReferenceRefusal(string?)"/> here so the rule holds however the slot was written.
    /// A refusal throws <see cref="InvalidOperationException"/> naming the setting and no path or variable, without reading
    /// the referenced value, so only that server fails.
    /// </summary>
    private static string ResolveStoredReference(
        string reference, string settingName, bool declaredByFile, bool declaredForOtherSettings = false, SecretReferenceApproval? approval = null)
    {
        /* One exception to the refusal: darling.json itself declares this same reference, in this same slot, for this same
           server id (MonitoredServer.EncryptedPasswordDeclaredByFile). The mark is set where the server is built, from the
           file, and never from a stored value, so a reference that is only in the store is still asked about. */
        if (!declaredByFile && DarlingOwnedSecrets.ReferenceRefusal(reference) is { } refusal)
        {
            /* #9693: a reference darling.json declares for this server with other connection settings is refused all the same,
               and the sentence says what is true of it: the settings differ. A reference no entry declares keeps the refusal's own. */
            throw new InvalidOperationException($"{settingName}: {(declaredForOtherSettings ? ReferenceDeclaredForOtherSettingsText : refusal)}");
        }

        /* #11725: a reference only the store holds is resolved only when the host approved it (the list kept beside the service's keys)
           for this slot of this row, at the host and port the row names now, so whoever can write a row cannot make the service read a
           variable or a file it never named, or send an approved one to a host of their choosing. The sentence names the command that
           approves it, and no path, variable or value. */
        if (approval is { } wanted && !declaredByFile && !declaredForOtherSettings)
        {
            /* The list is loaded by the service at start and by each CLI verb that resolves a reference; a process that did not load it
               refuses, it never resolves unchecked. */
            if (DarlingSecretReferenceAllowList.Current is not { } approved)
            {
                throw new InvalidOperationException($"{settingName}: {DarlingSecretReferenceAllowList.NotLoadedRefusalText}");
            }

            if (!approved.IsApproved(wanted))
            {
                throw new InvalidOperationException($"{settingName}: {approved.RefusalText(wanted)}");
            }
        }

        return DarlingSecretSource.Resolve(reference, settingName);
    }

    /// <summary>
    /// The SQL-auth password from <c>encryptedPassword</c>, in order: <c>env:</c>/<c>file:</c> reference, <c>sealed:</c>
    /// value, legacy DPAPI value, then the <c>password</c> slot (#1804). <paramref name="usedPlaintext"/> is true only for a
    /// literal. A reference to the service's own secrets is refused. A sealed value opens only through the key ring, for the
    /// connection it was saved for. A DPAPI value opens only on Windows, when darling.json declares it or an upgrade pin
    /// still matches the row (#5366). Every refusal throws before any credential is sent.
    /// </summary>
    public static string ResolvePassword(MonitoredServer server, out bool usedPlaintext, IPasswordKeyRing? ring = null) =>
        ResolvePassword(server, out usedPlaintext, ring ?? DarlingPasswordKey.Current, LegacyDpapi.Current);

    internal static string ResolvePassword(
        MonitoredServer server, out bool usedPlaintext, IPasswordKeyRing ring, LegacyDpapi dpapi)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        if (!string.IsNullOrWhiteSpace(server.EncryptedPassword))
        {
            usedPlaintext = false;

            /* #2087: add_servers stores env:/file: REFERENCES verbatim in this slot on Linux (a pointer is
               not a secret). A reference can never be confused with a DPAPI blob or a sealed value: blobs are
               base64 and a sealed value starts with "sealed:". */
            if (DarlingSecretSource.IsReference(server.EncryptedPassword))
            {
                return ResolveStoredReference(
                    server.EncryptedPassword, $"servers['{server.DisplayName}'].encryptedPassword", server.EncryptedPasswordDeclaredByFile,
                    server.EncryptedPasswordDeclaredForOtherSettings,
                    approval: ApprovalFor(server, DarlingSecretReferenceAllowList.PasswordSlot, server.EncryptedPassword));
            }

            /* #2255: the raw CryptographicException ("Key not valid for use in specified state") reached the
               worker's connect-retry warning verbatim and repeated every 60s with no way to act on it. Server
               identity is only known HERE, so this is where it gets attached. */
            return OpenSaved(
                server.EncryptedPassword, $"The saved password for server '{server.DisplayName}'", () => server.SecretBinding,
                server.EncryptedPasswordDeclaredByFile, server.SecretPin, server.SecretPinWaiting, ring, dpapi,
                $"the stored password for server '{server.DisplayName}' (servers[].encryptedPassword)");
        }

        if (!string.IsNullOrWhiteSpace(server.Password))
        {
            usedPlaintext = !DarlingSecretSource.IsReference(server.Password);
            return DarlingSecretSource.Resolve(server.Password, $"servers['{server.DisplayName}'].password");
        }

        throw new InvalidOperationException(
            $"Server '{server.DisplayName}' requires a secret (a SQL password or a service-principal client secret) but has neither encryptedPassword nor password.");
    }

    /// <summary>
    /// #6254: the Query Store replica's secret, or null when its authentication needs none. Resolves like
    /// <see cref="ResolvePassword(MonitoredServer, out bool, IPasswordKeyRing?)"/> (a sealed value is bound to the replica too).
    /// A stored <c>env:</c>/<c>file:</c> reference has no binding, so it is used only when darling.json declares it
    /// (<see cref="MonitoredServer.EncryptedPasswordDeclaredByFile"/>): otherwise a writer who cannot change the host could
    /// redirect it with a replica change. The refusal names neither the variable nor the path.
    /// </summary>
    internal static string? ResolveReplicaPassword(MonitoredServer server, IPasswordKeyRing? ring = null)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        if (!server.RequiresResolvedSecret)
        {
            return null;
        }

        if (!server.EncryptedPasswordDeclaredByFile && DarlingSecretSource.IsReference(server.EncryptedPassword))
        {
            throw new InvalidOperationException(
                $"servers['{server.DisplayName}'].encryptedPassword: a stored env: or file: reference is not used for a Query Store replica unless darling.json declares it. " +
                "Enter the password again.");
        }

        return ResolvePassword(server, out _, ring);
    }

    /// <summary>
    /// The remediation credential password (#2138), the second opt-in identity for writes to a monitored server. Accepts the
    /// shapes <see cref="ResolvePassword(MonitoredServer, out bool, IPasswordKeyRing?)"/> does, minus plaintext.
    ///
    /// <para>Returns <b>null</b> for an unarmed server, the shipped state, rather than throwing. A sealed or DPAPI value that
    /// will not open does throw. A reference to this service's own files or secrets is refused before it resolves.</para>
    /// </summary>
    public static string? ResolveRemediationPassword(MonitoredServer server, IPasswordKeyRing? ring = null) =>
        ResolveRemediationPassword(server, ring ?? DarlingPasswordKey.Current, LegacyDpapi.Current);

    internal static string? ResolveRemediationPassword(MonitoredServer server, IPasswordKeyRing ring, LegacyDpapi dpapi)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        /* Both halves or nothing — HasRemediationCredential, not just the blob. A blob with no username
           cannot build a connection string, and resolving its secret first would decrypt a credential to
           then discover it is unusable. */
        if (!server.HasRemediationCredential)
        {
            return null;
        }

        var blob = server.RemediationEncryptedPassword!;

        if (DarlingSecretSource.IsReference(blob))
        {
            return ResolveStoredReference(
                blob, $"servers['{server.DisplayName}'].remediationEncryptedPassword", server.RemediationEncryptedPasswordDeclaredByFile,
                approval: ApprovalFor(server, DarlingSecretReferenceAllowList.RemediationSlot, blob));
        }

        return OpenSaved(
            blob, $"The saved remediation password for server '{server.DisplayName}'", () => server.RemediationBinding,
            server.RemediationEncryptedPasswordDeclaredByFile, server.RemediationPin, server.SecretPinWaiting, ring, dpapi,
            $"the stored REMEDIATION password for server '{server.DisplayName}' (servers[].remediationEncryptedPassword)");
    }

    /// <summary>
    /// The hypothetical-index login's password (#6170): an <c>env:</c>/<c>file:</c> reference only, anything else is refused.
    /// One naming this service's own files or secrets is refused (#5240) unless darling.json declares it for this server
    /// (<see cref="MonitoredServer.HypotheticalIndexEncryptedPasswordDeclaredByFile"/>). Throws
    /// <see cref="InvalidOperationException"/> naming the setting and no path or variable. The value is never trimmed.
    /// </summary>
    public static string ResolveHypotheticalIndexPassword(MonitoredServer server)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        var reference = server.HypotheticalIndexEncryptedPassword;
        var setting = $"servers['{server.DisplayName}'].hypotheticalIndexEncryptedPassword";
        if (string.IsNullOrWhiteSpace(reference) || !DarlingSecretSource.IsReference(reference))
        {
            throw new InvalidOperationException($"{setting}: only an env:NAME or file:path reference is accepted, never a stored password.");
        }

        return ResolveStoredReference(
            reference, setting, server.HypotheticalIndexEncryptedPasswordDeclaredByFile,
            approval: ApprovalFor(server, DarlingSecretReferenceAllowList.HypotheticalIndexSlot, reference));
    }

    /// <summary>
    /// The PgBouncer console password (#12844): an <c>env:</c>/<c>file:</c> reference that darling.json declares for this
    /// server (<see cref="MonitoredServer.PgBouncerEncryptedPasswordDeclaredByFile"/>), and nothing else. Throws
    /// <see cref="InvalidOperationException"/> naming the setting and no path, variable or value.
    /// </summary>
    public static string ResolvePgBouncerPassword(MonitoredServer server)
    {
        if (server is null)
        {
            throw new ArgumentNullException(nameof(server));
        }

        var reference = server.PgBouncerEncryptedPassword;
        var setting = $"servers['{server.DisplayName}'].pgBouncerEncryptedPassword";
        if (string.IsNullOrWhiteSpace(reference) || !DarlingSecretSource.IsReference(reference))
        {
            throw new InvalidOperationException($"{setting}: only an env:NAME or file:path reference is accepted, never a stored password.");
        }

        if (!server.PgBouncerEncryptedPasswordDeclaredByFile)
        {
            throw new InvalidOperationException(
                $"{setting}: darling.json does not declare this reference for this server with the same PgBouncer addresses, user, encrypt mode and trust setting.");
        }

        try
        {
            return DarlingSecretSource.Resolve(reference, setting);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The source's own sentence can name the variable or path, so it is not passed on. */
            throw new InvalidOperationException($"{setting}: the referenced secret could not be read.");
        }
    }

    /// <summary>
    /// The one start-time warning when <c>config_notification</c> holds an SMTP <c>env:</c>/<c>file:</c> reference that darling.json
    /// does not declare for the same host, port, SSL setting and user (#11725). Such a reference is refused, so email stops after an
    /// upgrade. It names the two ways back and no reference, path or variable. Returns whether it warned.
    /// </summary>
    internal static bool WarnUndeclaredSmtpReference(SmtpConfig? smtp, ILogger logger)
    {
        if (smtp?.EncryptedPassword is not { } stored || !DarlingSecretSource.IsReference(stored) || smtp.EncryptedPasswordDeclaredByFile)
        {
            return false;
        }

        logger.LogWarning(
            "Email is not sent: the notification settings in the store hold an env: or file: reference for the SMTP password that darling.json does not declare for the same SMTP host, port, SSL setting and user name. "
            + "Declare it in darling.json for that host, port, SSL setting and user, or save the SMTP password again from the Viewer or the MCP notification tool (#11725)");
        return true;
    }

    /// <summary>
    /// Resolves the SMTP password held in <c>smtp.encryptedPassword</c> by the same dispatch as a server's: a reference,
    /// then a sealed value, then DPAPI on Windows when declared or pinned (#5366).
    /// </summary>
    public static string ResolveSmtpPassword(SmtpConfig smtp, IPasswordKeyRing? ring = null) =>
        ResolveSmtpPassword(smtp, ring ?? DarlingPasswordKey.Current, LegacyDpapi.Current);

    internal static string ResolveSmtpPassword(SmtpConfig smtp, IPasswordKeyRing ring, LegacyDpapi dpapi)
    {
        if (smtp is null)
        {
            throw new ArgumentNullException(nameof(smtp));
        }

        var stored = smtp.EncryptedPassword!;
        if (DarlingSecretSource.IsReference(stored))
        {
            /* #11725: no command, page or tool stores an SMTP reference in the store (the Viewer and MCP seal what they write), and the
               managed admin role can update config_notification, so a reference there is one someone wrote by SQL. It is used only when
               darling.json declares it for this host, port, SSL flag and user (SmtpConfig.EncryptedPasswordDeclaredByFile). */
            if (!smtp.EncryptedPasswordDeclaredByFile)
            {
                throw new InvalidOperationException(
                    "smtp.encryptedPassword: a stored env: or file: reference is used for the SMTP password only when darling.json declares it for the same SMTP host, port, SSL setting and user name. "
                    + "Declare it in darling.json, or save the SMTP password again from the Viewer or the MCP notification tool.");
            }

            return ResolveStoredReference(stored, "smtp.encryptedPassword", smtp.EncryptedPasswordDeclaredByFile);
        }

        return OpenSaved(
            stored, "The saved SMTP password", () => smtp.SecretBinding, smtp.EncryptedPasswordDeclaredByFile, smtp.SecretPin,
            smtp.SecretPinWaiting, ring, dpapi, "the stored SMTP password (smtp.encryptedPassword)");
    }

    /// <summary>
    /// Whether a secret slot read from darling.json holds something the file declares: a reference or an old-format value, not
    /// blank and not a sealed value (a sealed value opens through the key ring, whoever wrote it).
    /// </summary>
    internal static bool DeclaresSecretText(string? stored) =>
        !string.IsNullOrWhiteSpace(stored) && !PasswordSeal.IsSealed(stored);

    /// <summary>
    /// #6262: one warning per darling.json server whose remediation secret is a DPAPI blob or sealed value (not an <c>env:</c> or
    /// <c>file:</c> reference) and which has both halves. <see cref="ResolveRemediationPassword(MonitoredServer, IPasswordKeyRing?)"/>
    /// opens such a value, but the gate for agent server actions classifies the slot by prefix and refuses it, so one path is armed
    /// and the other silently refuses. Names the server and the shape, never the value.
    /// </summary>
    internal static IReadOnlyList<string> RemediationSecretWarnings(IEnumerable<MonitoredServer>? servers)
    {
        var warnings = new List<string>();
        foreach (var server in servers ?? Array.Empty<MonitoredServer>())
        {
            if (server is null || !server.HasRemediationCredential || DarlingSecretSource.IsReference(server.RemediationEncryptedPassword))
            {
                continue;
            }

            if (!RemediationSecretAccepted(server.RemediationEncryptedPassword))
            {
                warnings.Add(
                    $"Server '{server.DisplayName}': remediationEncryptedPassword is a {RemediationSlotShape(server.RemediationEncryptedPassword)}, not an env: or file: reference, "
                    + "so remediation and agent server actions both refuse it, and the start does not copy it into the store. Use an env:NAME or file:/path reference.");
                continue;
            }

            warnings.Add(
                $"Server '{server.DisplayName}': remediationEncryptedPassword is a {RemediationSlotShape(server.RemediationEncryptedPassword)}, not an env: or file: reference. "
                + "Operator remediation can still open it, but agent server actions (plan force, plan eviction and session kill) refuse it. "
                + "Use an env:NAME or file:/path reference to let agents run them.");
        }

        return warnings;
    }

    /// <summary>The shape of a remediation slot for a log line or a warning: env, file, sealed or DPAPI (anything else stored), or none. Never the value.</summary>
    internal static string RemediationSlotShape(string? stored) =>
        string.IsNullOrWhiteSpace(stored) ? "none"
        : stored.StartsWith("env:", StringComparison.Ordinal) ? "env reference"
        : stored.StartsWith("file:", StringComparison.Ordinal) ? "file reference"
        : PasswordSeal.IsSealed(stored) ? "sealed value"
        : LooksLikeLegacyDpapiBlob(stored) ? "DPAPI blob"
        : "plain text value";

    /// <summary>
    /// The base64 of the first bytes every Windows DPAPI blob starts with (version 1 and the provider GUID). It is the marker the
    /// gate, the store tests and the README already use for "an old-format value": a plain password never starts with it.
    /// </summary>
    private const string DpapiBlobPrefix = "AQAAANCMnd8BFdERjHoAwE";

    /// <summary>True for text that has the shape of an old-format DPAPI blob. It does not open the blob; only the machine that wrote it can.</summary>
    internal static bool LooksLikeLegacyDpapiBlob(string? stored) =>
        stored is not null && stored.StartsWith(DpapiBlobPrefix, StringComparison.Ordinal);

    /// <summary>
    /// Whether the remediation connection can use this text: the shapes <see cref="ResolveRemediationPassword(MonitoredServer, IPasswordKeyRing?)"/>
    /// accepts (reference, sealed value, DPAPI blob). A plain password is not copied into the store by the login sync.
    /// </summary>
    internal static bool RemediationSecretAccepted(string? stored) =>
        DarlingSecretSource.IsReference(stored) || PasswordSeal.IsSealed(stored) || LooksLikeLegacyDpapiBlob(stored);

    /// <summary>True for stored text that is neither blank, a reference, nor a sealed value: the old DPAPI format.</summary>
    internal static bool IsLegacyDpapi(string? stored) =>
        !string.IsNullOrWhiteSpace(stored) && !DarlingSecretSource.IsReference(stored) && !PasswordSeal.IsSealed(stored);

    /// <summary>
    /// Whether a legacy DPAPI value can be opened here: Windows, and either darling.json declares it or the pin taken at
    /// upgrade still matches the row. The config load counts the values this returns false for.
    /// </summary>
    internal static bool LegacyValueUsable(
        string stored, bool declaredByFile, LegacyPin? pin, Func<PasswordBinding> bindingFor, LegacyDpapi dpapi)
    {
        if (!dpapi.IsWindows)
        {
            return false;
        }

        if (declaredByFile)
        {
            return true;
        }

        try
        {
            return pin is not null && PinMatches(pin, stored, bindingFor());
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    private static string OpenSaved(
        string stored, string subject, Func<PasswordBinding> bindingFor, bool declaredByFile, LegacyPin? pin, bool pinWaiting,
        IPasswordKeyRing ring, LegacyDpapi dpapi, string decryptWhat)
    {
        if (PasswordSeal.IsSealed(stored))
        {
            /* A ring that cannot open anything says why (not loaded yet, or refused). Asking it to open would
               report an unknown key, which is not what is wrong. A ring that is not loaded yet is ready a moment later with nobody
               doing anything, so it is an ordinary failure the connect retries; a ring that refuses needs an operator (#9749). */
            if (!ring.Status.CanSeal)
            {
                var reason = ring.Status.Reason ?? DarlingPasswordKey.NotReadyReason;
                throw string.Equals(reason, DarlingPasswordKey.NotReadyReason, StringComparison.Ordinal)
                    ? new InvalidOperationException(reason)
                    : new SavedSecretUnavailableException(reason);
            }

            try
            {
                return ring.Open(stored, bindingFor());
            }
            catch (PasswordSealException ex)
            {
                throw new SavedSecretUnavailableException(SealFailureText(subject, ex));
            }
            catch (ArgumentException)
            {
                /* A connection field that is not valid text: the value cannot be opened for this connection. */
                throw new SavedSecretUnavailableException(BindingText(subject));
            }
        }

        if (!dpapi.IsWindows)
        {
            throw new SavedSecretUnavailableException(
                $"{subject} was saved with Windows DPAPI on another machine and cannot be read here. Enter it again.");
        }

        if (!LegacyValueUsable(stored, declaredByFile, pin, bindingFor, dpapi))
        {
            /* #9749: with no pin and the one-time pin step still waiting to run (#5456), the value opens once the step has run, which
               the service tries again on every sweep. That is an ordinary failure the connect retries, and the same advice the re-enter
               line gives. A pin that does not match, or no step waiting, is a value that needs entering again. */
            if (!declaredByFile && pin is null && pinWaiting)
            {
                throw new InvalidOperationException(
                    $"{subject} is in the old format and waits for the one-time pin step, which has not run yet. " +
                    "The service tries it again on every sweep. Do not enter the password again yet.");
            }

            throw new SavedSecretUnavailableException(
                $"{subject} is in the old format and was saved after this service was upgraded, or its connection changed. " +
                "Update the Darling Viewer, then enter the password again.");
        }

        try
        {
            return dpapi.Unprotect(stored);
        }
        catch (CryptographicException ex)
        {
            throw new SavedSecretUnavailableException(DescribeDecryptFailure(decryptWhat), ex);
        }
    }

    private static string BindingText(string subject) =>
        $"{subject} was saved for a different connection, or was changed. Enter the password again.";

    private static string SealFailureText(string subject, PasswordSealException ex) => ex.Kind switch
    {
        PasswordSealFailure.UnknownKey =>
            $"{subject} was sealed to password key {PasswordSeal.DisplayKeyId(ex.KeyId ?? "")}, which this service does not have. " +
            "Restore the credentials volume, or enter the password again.",
        PasswordSealFailure.NewerVersion => $"{subject} was saved by a newer version of Darling.",
        _ => BindingText(subject),
    };

    private static bool PinMatches(LegacyPin pin, string stored, PasswordBinding binding) =>
        CryptographicOperations.FixedTimeEquals(pin.ValueSha256, SHA256.HashData(Encoding.UTF8.GetBytes(stored)))
        && CryptographicOperations.FixedTimeEquals(pin.BindingSha256, binding.LegacyPinHash());
}

/// <summary>
/// #9749: a saved secret this host cannot open. It does not clear until the operator restores the key or re-enters it.
/// Refusals that do clear (key ring not loaded yet, old-format value awaiting the pin step) stay a plain
/// <see cref="InvalidOperationException"/>. The worker's connect log tests this type to say "will keep failing".
/// </summary>
internal sealed class SavedSecretUnavailableException : InvalidOperationException
{
    public SavedSecretUnavailableException(string message)
        : base(message)
    {
    }

    public SavedSecretUnavailableException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>A legacy DPAPI value's pin as read from <c>config.legacy_secret_pin</c>: the hash of the stored text and the hash of the
/// connection it was pinned to.</summary>
internal sealed record LegacyPin(byte[] ValueSha256, byte[] BindingSha256);

/// <summary>What the resolver may do with a legacy DPAPI value on this machine: whether it is Windows and how to open one. Tests pass their own.</summary>
internal sealed record LegacyDpapi(bool IsWindows, Func<string, string> Unprotect)
{
    internal static LegacyDpapi Current =>
        OperatingSystem.IsWindows()
            ? OnWindows()
            : new LegacyDpapi(false, _ => throw new PlatformNotSupportedException("DPAPI requires Windows."));

    [SupportedOSPlatform("windows")]
    private static LegacyDpapi OnWindows() => new(true, blob => DarlingSecrets.Unprotect(blob));
}
