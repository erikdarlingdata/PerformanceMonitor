/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// Constants for server authentication types.
/// </summary>
public static class AuthenticationTypes
{
    /// <summary>
    /// Windows integrated authentication.
    /// </summary>
    public const string Windows = "Windows";

    /// <summary>
    /// SQL Server username/password authentication.
    /// </summary>
    public const string SqlServer = "SqlServer";

    /// <summary>
    /// Microsoft Entra MFA (Azure AD) interactive authentication.
    /// </summary>
    public const string EntraMFA = "EntraMFA";

    /// <summary>
    /// Microsoft Entra service principal (client id + secret) — non-interactive.
    /// Maps to SqlAuthenticationMethod.ActiveDirectoryServicePrincipal.
    /// </summary>
    public const string ServicePrincipal = "ServicePrincipal";

    /// <summary>
    /// Azure managed identity (system- or user-assigned), non-interactive. Needs an Azure resource with a managed
    /// identity. Maps to SqlAuthenticationMethod.ActiveDirectoryManagedIdentity.
    /// </summary>
    public const string ManagedIdentity = "ManagedIdentity";

    /// <summary>
    /// Entra sign-in with whichever Azure identity this machine already has (az login, Visual Studio sign-in, <c>AZURE_CLIENT_*</c>,
    /// managed identity). Maps to <c>ActiveDirectoryDefault</c>. It never prompts (the driver excludes the interactive browser), so a
    /// machine with no credential fails (<see cref="EntraAmbientCredentialFailure"/>).
    /// <para>The one Entra mode that never reaches the Windows account broker (see <see cref="EntraBrokerFailure"/>), because
    /// <c>Azure.Identity.Broker</c> is not in the dependency graph. Adding it would bring the broker back
    /// (<c>EntraDefaultCredentialTests</c> pins this).</para>
    /// <para>Unverified against a live Entra tenant. Offered for testing.</para>
    /// </summary>
    public const string EntraDefaultCredential = "EntraDefaultCredential";

    /// <summary>
    /// Entra device code flow (<c>ActiveDirectoryDeviceCodeFlow</c>): type a code into a browser on any device. The one interactive mode
    /// needing neither the Windows account broker nor a user profile, so it works from a process the user did not launch normally.
    /// <para>The driver attaches a broker to every public-client mode, but the device-code request only calls HTTP endpoints, so no path
    /// reaches it.</para>
    /// <para>The driver sets its own 3 minute deadline, not <c>Connect Timeout</c>, and a <c>Connect Timeout</c> overrun is retried once
    /// with the token in hand. Interactive (<see cref="RequiresInteractiveSignIn"/>). Unverified against a live Entra tenant.</para>
    /// </summary>
    public const string EntraDeviceCode = "EntraDeviceCode";

    /// <summary>
    /// True when this mode can put a window in front of the user. Lite's background sweeps and dialog-open gates skip these modes so no
    /// prompt reaches someone not looking. <see cref="EntraDefaultCredential"/> is absent: it never opens a browser.
    /// <para><see cref="EntraDeviceCode"/> is skipped because an unseen code expires and turns a reachable server into recurring auth
    /// failures. This governs the connectivity sweep and bulk add, not data collection, which serializes the prompt (#3196).</para>
    /// </summary>
    /// <param name="authenticationType">One of the constants on this class, or any other value.</param>
    /// <returns>True only for modes that can raise a sign-in UI.</returns>
    public static bool RequiresInteractiveSignIn(string? authenticationType) =>
        authenticationType is EntraMFA or EntraDeviceCode;
}
