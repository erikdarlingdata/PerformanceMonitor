/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The line a failed connection test adds when the entry used <c>encrypt_mode</c> Strict (#9674). A Strict connection
/// refused at the transport fails with only the driver's text, which does not say Strict was used or that Strict
/// ignores <c>trust_server_certificate</c>. Lite and Darling connection tests share this wording.
/// Plain strings and numbers only, so this project needs no SqlClient reference.
/// </summary>
public static class StrictEncryptionHint
{
    /// <summary>The line itself, the same for every caller.</summary>
    public const string Text =
        "The connection used encrypt_mode Strict. Strict needs a server that supports TDS 8.0 and a certificate that "
        + "this machine trusts, and it ignores trust_server_certificate. For a self-signed certificate, trust it on this "
        + "machine, or use Mandatory with trust_server_certificate.";

    /// <summary>
    /// The hint for a failed connection test, or null. It applies only when <paramref name="encryptMode"/> is
    /// <c>Strict</c> and <paramref name="transportFailure"/> is true. A transport failure is a <c>SqlException</c>
    /// none of whose errors the server sent (a server-sent error has class below 20 and a positive number).
    /// A reset connection (10054), a certificate chain failure, a refused port and a timeout are transport failures.
    /// A non-<c>SqlException</c> is not. Each product computes the fact, because this project has no SqlClient reference.
    /// </summary>
    public static string? For(string? encryptMode, bool transportFailure) =>
        transportFailure && IsStrict(encryptMode) ? Text : null;

    /// <summary>
    /// True when <paramref name="encryptMode"/> is <c>Strict</c>, trimmed and in any casing, as Darling reads it.
    /// Lite connects with Strict only for the exact word, so its callers pass the mode through
    /// <c>ServerEntryRules.EncryptOptionFor</c> first.
    /// </summary>
    public static bool IsStrict(string? encryptMode) =>
        string.Equals(encryptMode?.Trim(), "Strict", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// <paramref name="failureText"/> with the hint on the line after it, or <paramref name="failureText"/> unchanged when
    /// <see cref="For"/> gives none.
    /// </summary>
    public static string Append(string failureText, string? encryptMode, bool transportFailure)
    {
        var hint = For(encryptMode, transportFailure);
        return hint is null ? failureText : failureText + Environment.NewLine + hint;
    }
}
