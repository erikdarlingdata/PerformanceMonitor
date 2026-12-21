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
/// Makes <c>Authentication=ActiveDirectoryInteractive</c> (Microsoft Entra MFA) work by giving MSAL a parent window
/// handle (#2184).
/// <para>Current <c>Microsoft.Data.SqlClient</c> (7.0.2 here) routes interactive Entra auth through the Windows
/// <b>WAM broker</b>, which requires the application to supply the HWND that owns its account picker. Without one the
/// connection fails with <c>0xwindow_handle_required</c> / "A window handle must be configured".</para>
/// <para>Registration is process-wide: <see cref="SqlAuthenticationProvider.SetProvider"/> installs against the
/// authentication METHOD, so one call at startup covers every <c>SqlConnection</c> the process opens, including the
/// Add/Edit dialog's Test Connection and every collector loop.</para>
/// <para>Same seam as <see href="https://github.com/erikdarlingdata/PerformanceStudio/pull/426">PerformanceStudio#426</see>.
/// Only the handle source differs (WPF's <c>WindowInteropHelper</c> here, Avalonia's platform handle there).</para>
/// </summary>
public static class EntraInteractiveAuth
{
    private static readonly object Gate = new();
    private static bool _registered;

    /// <summary>
    /// Registers the interactive-auth provider, resolving the parent window through
    /// <paramref name="parentWindowHandleProvider"/> when MSAL asks. Fetched per prompt, not captured once: a window's
    /// HWND does not exist until the window is sourced, and the right parent is whichever window is in front (usually the
    /// Add/Edit Server dialog).
    /// </summary>
    /// <param name="parentWindowHandleProvider">
    /// Returns the owning window handle, or <see cref="IntPtr.Zero"/> when no window is available. Zero degrades to
    /// MSAL's normal no-handle failure rather than a crash.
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
