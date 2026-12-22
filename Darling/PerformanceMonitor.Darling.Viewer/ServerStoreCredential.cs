/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Maps a viewer auth choice onto the <c>config.config_monitored_servers.auth</c> value the Darling SERVICE can honor. Its connect
/// path (<c>PerformanceMonitor.Darling.Service.MonitoredServerConnection</c>, #3484) supports <see cref="Integrated"/> (Windows),
/// <see cref="Sql"/>, <see cref="ServicePrincipal"/> (Entra client id + secret) and <see cref="ManagedIdentity"/>, so the
/// control-plane writes those.
/// <para>The viewer UI (a Lite port) also offers the INTERACTIVE Entra modes (MFA, device code, default credential). The service is
/// a headless collector with nobody to answer a broker prompt or read an expiring code, so a row with one would be rejected. The
/// write path BLOCKS those modes with <see cref="UnsupportedAuthMessage"/>.</para>
/// <para><b>The mapping is a whitelist.</b> <see cref="MapAuth"/> names the honorable modes and returns null for everything else, so
/// a mode added to <see cref="AuthenticationTypes"/> is rejected here when it is added. A blacklist would have admitted it silently
/// and written a row the service cannot connect with (#3214's broker-free and #3196's device-code modes).</para>
/// </summary>
public static class ServerStoreCredential
{
    /// <summary>Windows / integrated security — no per-server secret.</summary>
    public const string Integrated = "integrated";

    /// <summary>SQL login — username + a DPAPI-protected password blob.</summary>
    public const string Sql = "sql";

    /// <summary>Microsoft Entra service principal — client id in username, client secret in the DPAPI blob;
    /// non-interactive, so the headless service honors it (#3484). Pinned equal to the service's
    /// <c>MonitoredServer.UsesServicePrincipal</c>.</summary>
    public const string ServicePrincipal = "serviceprincipal";

    /// <summary>Azure managed identity — non-interactive and secret-less (#3484). Pinned equal to the
    /// service's <c>MonitoredServer.UsesManagedIdentity</c>.</summary>
    public const string ManagedIdentity = "managedidentity";

    /// <summary>
    /// The store <c>auth</c> value for a viewer <see cref="AuthenticationTypes"/> mode, or null when the Darling service cannot
    /// honor it. Interactive Entra modes (MFA, device-code, default-credential) map to null because a headless collector cannot
    /// answer a broker prompt, so callers treat null as "block the save". The whitelist rejects a new interactive mode when it is added.
    /// </summary>
    public static string? MapAuth(string? authenticationType) => authenticationType switch
    {
        AuthenticationTypes.Windows => Integrated,
        AuthenticationTypes.SqlServer => Sql,
        AuthenticationTypes.ServicePrincipal => ServicePrincipal,
        AuthenticationTypes.ManagedIdentity => ManagedIdentity,
        _ => null,
    };

    /// <summary>True when the Darling service can connect with this viewer auth mode (Windows, SQL, or the two
    /// non-interactive Entra modes).</summary>
    public static bool IsSupported(string? authenticationType) => MapAuth(authenticationType) is not null;

    /// <summary>True when the mapped store auth needs a per-server secret in the DPAPI blob: SQL (password) and
    /// service principal (client secret). Windows and managed identity carry none.</summary>
    public static bool RequiresSecret(string? authenticationType) =>
        MapAuth(authenticationType) is Sql or ServicePrincipal;

    /// <summary>
    /// The message shown when an INTERACTIVE Entra mode is chosen. It names the four supported modes rather than the growing list of
    /// interactive ones, and the whitelist in <see cref="MapAuth"/> stays correct as modes are added.
    /// </summary>
    public const string UnsupportedAuthMessage =
        "The Darling service is a headless collector, so the interactive Microsoft Entra modes (MFA, device " +
        "code, default credential) are not supported: there is nobody in front of it to answer a broker " +
        "prompt. Choose Windows, SQL, Service Principal, or Managed Identity (both non-interactive), or a SQL " +
        "credential profile.";
}
