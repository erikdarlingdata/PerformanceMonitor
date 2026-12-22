/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// What <see cref="DuckDbNotificationRouteStore"/> needs from where route destinations are kept (#5775): <see cref="CredentialManager"/> in
/// the app, a fault-injecting fake in tests. A key is the part after the <c>PerformanceMonitorLite_</c> prefix, as
/// <see cref="CredentialService"/> takes.
/// </summary>
/// <param name="Read">The value under a key; empty when absent or unreadable.</param>
/// <param name="Write">Stores a value (never empty). Returns null on success, otherwise a short reason fit to follow "because"
/// (<see cref="CredentialSaveResult.Failure"/>), which never contains the value.</param>
/// <param name="Delete">Removes a key and says whether it is gone; a key never there counts as gone.</param>
/// <param name="ListKeys">Every key with the given prefix. Empty when none exist or the list cannot be read.</param>
public sealed record RouteSecretAccess(
    Func<string, string> Read,
    Func<string, string, string?> Write,
    Func<string, bool> Delete,
    Func<string, IReadOnlyList<string>> ListKeys)
{
    /// <summary>Windows Credential Manager through <see cref="CredentialService"/>, straight (not through
    /// <c>App.SaveWebhookUrl</c>, which swallows the result), so a refused save is reported with Windows's reason (#5750). Values up
    /// to <see cref="CredentialStore.MaxSecretLength"/> characters are stored (#5772).</summary>
    public static RouteSecretAccess CredentialManager() => Over(new CredentialService());

    /// <summary>The same wiring over any <see cref="CredentialService"/>; a test passes one with a prefix of its own, so
    /// the real Credential Manager is exercised and the user's route secrets are not (#5775).</summary>
    internal static RouteSecretAccess Over(CredentialService credentials)
    {
        return new RouteSecretAccess(
            key => credentials.GetCredential(key)?.Password ?? "",
            (key, value) =>
            {
                var saved = credentials.TrySaveCredential(key, "webhook", value);
                return saved.Succeeded ? null : saved.Failure ?? "Windows Credential Manager refused it";
            },
            key => credentials.DeleteCredential(key) || !credentials.CredentialExists(key),
            credentials.ListKeys);
    }
}
