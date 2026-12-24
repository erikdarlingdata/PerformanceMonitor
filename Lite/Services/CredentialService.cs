/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Credential storage in Windows Credential Manager (DPAPI, per user). Never stores plain text. Thin adapter over
/// <see cref="CredentialStore"/>. The <c>"PerformanceMonitorLite_"</c> prefix keeps Lite credentials apart from
/// Dashboard's and MUST stay distinct.
/// </summary>
public class CredentialService
{
    internal const string CredentialPrefix = "PerformanceMonitorLite_";

    /* #8754: a test can put an in-memory store behind every service made in its own async flow (see UseStoreForCurrentTest).
       Null in the app: the default below is always the real Windows Credential Manager. */
    private static readonly AsyncLocal<ICredentialStore?> s_testStore = new();

    private readonly ICredentialStore _store;

    public CredentialService(ILogger<CredentialService>? logger = null)
    {
        _store = s_testStore.Value ?? new CredentialStore(
            CredentialPrefix,
            "SQL Server credentials for Performance Monitor Lite",
            logger);
    }

    /// <summary>
    /// #8754: until the scope is disposed, a <c>new CredentialService()</c> made in this async flow uses
    /// <paramref name="store"/> instead of Credential Manager. Per flow, so parallel tests never share a store. Tests only.
    /// </summary>
    internal static IDisposable UseStoreForCurrentTest(ICredentialStore store)
    {
        var prior = s_testStore.Value;
        s_testStore.Value = store;
        return new Restore(prior);
    }

    private sealed class Restore(ICredentialStore? prior) : IDisposable
    {
        public void Dispose() => s_testStore.Value = prior;
    }

    /// <summary>A service over a store with another prefix, so a test can use the real Credential Manager under keys of its
    /// own without touching the user's Lite credentials (#5775).</summary>
    internal CredentialService(ICredentialStore store)
    {
        _store = store;
    }

    /// <summary>
    /// Saves SQL Server credentials to Windows Credential Manager.
    /// Credentials are encrypted automatically by Windows.
    /// </summary>
    public bool SaveCredential(string serverId, string username, string password)
        => _store.SaveCredential(serverId, username, password);

    /// <summary>
    /// Saves a credential and returns why it failed when it does (#5772). Accepts a secret of up to
    /// <see cref="CredentialStore.MaxSecretLength"/> characters; the failure text never contains the secret.
    /// </summary>
    public CredentialSaveResult TrySaveCredential(string serverId, string username, string password)
        => _store.TrySaveCredential(serverId, username, password);

    /// <summary>
    /// Deletes a credential and returns why it failed when it does (#5772). An entry that is not there counts
    /// as deleted. <see cref="DeleteCredential"/> keeps returning a bare bool for its existing callers.
    /// </summary>
    public CredentialSaveResult TryDeleteCredential(string serverId)
        => _store.TryDeleteCredential(serverId);

    /// <summary>
    /// Retrieves SQL Server credentials from Windows Credential Manager.
    /// </summary>
    public (string Username, string Password)? GetCredential(string serverId)
        => _store.GetCredential(serverId);

    /// <summary>One entry's read with its reason when it fails (#6066): not found apart from unreadable.</summary>
    public CredentialReadOutcome TryReadCredential(string serverId, out (string Username, string Password)? credential, out string? failure)
        => _store.TryReadCredential(serverId, out credential, out failure);

    /// <summary>
    /// Deletes SQL Server credentials from Windows Credential Manager.
    /// Should be called when a server is removed.
    /// </summary>
    public bool DeleteCredential(string serverId)
        => _store.DeleteCredential(serverId);

    /// <summary>
    /// Checks if credentials exist for a server.
    /// </summary>
    public bool CredentialExists(string serverId)
        => _store.CredentialExists(serverId);

    /// <summary>
    /// Updates existing credentials. If credentials don't exist, creates them.
    /// </summary>
    public bool UpdateCredential(string serverId, string username, string password)
        => _store.UpdateCredential(serverId, username, password);

    /// <summary>
    /// Reads the entry and returns the action that puts it back after a failed save (#12972). An entry that could not be read is
    /// left alone. The action never throws, so the save's own error reaches the caller.
    /// </summary>
    internal Action UndoFor(string serverId)
    {
        var outcome = TryReadCredential(serverId, out var earlier, out _);
        return () =>
        {
            try
            {
                if (outcome == CredentialReadOutcome.NotFound)
                {
                    DeleteCredential(serverId);
                }
                else if (outcome == CredentialReadOutcome.Found && earlier is { } kept && GetCredential(serverId) != earlier)
                {
                    TrySaveCredential(serverId, kept.Username, kept.Password);
                }
            }
            catch (Exception ex) when (ex is ArgumentException or InvalidOperationException)
            {
                /* The store logs its own failures. */
            }
        };
    }

    /// <summary>
    /// Lists the keys of the stored credentials that start with <paramref name="keyPrefix"/>, without the
    /// <c>PerformanceMonitorLite_</c> prefix (#5775). Empty when nothing matches or the list cannot be read.
    /// </summary>
    public IReadOnlyList<string> ListKeys(string keyPrefix)
        => _store.ListKeys(keyPrefix);
}
