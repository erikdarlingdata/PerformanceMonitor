/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11906: a test run from a session with no interactive Windows logon (a network logon such as an SSH session) has no
/// credential store, and CredWriteW answers error 1312 (ERROR_NO_SUCH_LOGON_SESSION). The classes in the
/// <c>credential-manager</c> collection call <see cref="SkipWhenNoLogonSession"/> first, so that session reports them
/// Skipped. CI's runners have a logon session and run them. Only error 1312 skips: any other error from the probe is
/// left to the test, which fails with it.
/// </summary>
internal static class CredentialManagerSession
{
    private const string NoLogonSessionMarker = "error 1312";

    private static bool? s_noLogonSession;

    /// <summary>
    /// Probes once per process with a write and delete of a throwaway target under the prefix of <paramref name="store"/>
    /// (the calling class's own isolated one), and skips the calling test when Windows reports no logon session.
    /// </summary>
    internal static void SkipWhenNoLogonSession(CredentialStore store)
    {
        s_noLogonSession ??= ProbeFindsNoLogonSession(store);

        Assert.SkipWhen(
            s_noLogonSession.Value,
            "Windows Credential Manager has no logon session here (error 1312, for example an SSH logon); CI runs these.");
    }

    private static bool ProbeFindsNoLogonSession(CredentialStore store)
    {
        var key = "PMPROBE11906_" + Guid.NewGuid().ToString("N");
        var saved = store.TrySaveCredential(key, "probe", "probe");
        if (saved.Succeeded)
        {
            store.DeleteCredential(key);
            return false;
        }

        return saved.Failure is not null && saved.Failure.Contains(NoLogonSessionMarker, StringComparison.Ordinal);
    }
}
