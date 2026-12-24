/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Microsoft.Data.SqlClient;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Entra MFA (#2184): SqlClient uses the Windows WAM broker, which fails with <c>0xwindow_handle_required</c> without the app's
/// HWND. One <see cref="SqlAuthenticationProvider.SetProvider"/> call covers every <c>SqlConnection</c> in the process.
/// </summary>
public static class EntraInteractiveAuth
{
    private static readonly object Gate = new();
    private static bool _registered;

    /// <summary>
    /// Registers the provider. The handle is fetched per prompt: a window has none until sourced, and the parent is the front window.
    /// </summary>
    /// <param name="parentWindowHandleProvider">
    /// Returns the owning window handle, or <see cref="IntPtr.Zero"/> for MSAL's normal no-handle failure rather than a crash.
    /// </param>
    /// <returns>True if this call registered the provider, false if already registered.</returns>
    public static bool Register(Func<IntPtr> parentWindowHandleProvider)
    {
        ArgumentNullException.ThrowIfNull(parentWindowHandleProvider);

        lock (Gate)
        {
            if (_registered)
                return false;

            var provider = new ActiveDirectoryAuthenticationProvider();

            /* Func<object> rather than Func<IntPtr> is MSAL's shape — it takes an Android Activity on
               mobile and an HWND on Windows. Boxing the IntPtr is the intended usage. */
            provider.SetParentActivityOrWindowFunc(() => parentWindowHandleProvider());

            SqlAuthenticationProvider.SetProvider(SqlAuthenticationMethod.ActiveDirectoryInteractive, provider);

            _registered = true;
            return true;
        }
    }

    /* Test-only escape hatch for the one-way registration flag. Registration is deliberately
       irreversible in production — SqlAuthenticationProvider offers no unregister — so a test that
       needs to observe registration order resets the flag rather than the provider. The provider may
       stay registered with SqlClient; tests open no interactive connections, so that is inert. */
    internal static void ResetRegistrationForTests()
    {
        lock (Gate)
        {
            _registered = false;
        }
    }
}
