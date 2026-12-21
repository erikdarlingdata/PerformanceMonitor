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
    /// Microsoft Entra, signing in as whichever Azure identity is already established on this machine (az login, Azure
    /// PowerShell, a Visual Studio / VS Code sign-in, <c>AZURE_CLIENT_*</c> variables, a workload or managed identity).
    /// Maps to <c>SqlAuthenticationMethod.ActiveDirectoryDefault</c>.
    /// <para>It never prompts: the driver builds <c>DefaultAzureCredential</c> with <c>ExcludeInteractiveBrowserCredential
    /// = true</c> (<c>Microsoft.Data.SqlClient.Extensions.Azure</c> 7.0.2), so a machine with no Azure credential gets a
    /// failure, and <see cref="EntraAmbientCredentialFailure"/> says so.</para>
    /// <para>It is the one Entra mode that never reaches the Windows account broker, which <see cref="EntraMFA"/> cannot
    /// avoid (see <see cref="EntraBrokerFailure"/>). The driver returns the credential before it builds the MSAL
    /// public-client app a broker attaches to, and the credential chain's broker link throws
    /// <c>CredentialUnavailableException</c> because <c>Azure.Identity.Broker</c> is not in the dependency graph.
    /// <c>EntraDefaultCredentialTests</c> pins that absence: adding the package would put the broker back.</para>
    /// <para>Unverified against a live Entra tenant (the limit #3196 and #2184 had). Offered for testing.</para>
    /// </summary>
    public const string EntraDefaultCredential = "EntraDefaultCredential";

    /// <summary>
    /// Microsoft Entra, signing in by typing a short code into a browser on any device (the OAuth 2.0 device authorization
    /// grant). Maps to <c>SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow</c>.
    /// <para>It is the one interactive Entra mode that needs neither the Windows account broker nor a user profile, so it is
    /// reachable from a process the interactive user did not launch normally. <see cref="EntraMFA"/> hands sign-in to the
    /// broker (see <see cref="EntraBrokerFailure"/>) and <see cref="EntraDefaultCredential"/> reads a credential under
    /// <c>%USERPROFILE%</c>. Here the exchange is HTTP from this process to the tenant, and the human half is in a browser.</para>
    /// <para>The driver attaches the broker to the MSAL public-client application of every public-client mode
    /// (<c>ActiveDirectoryAuthenticationProvider.cs:806</c>, <c>Microsoft.Data.SqlClient.Extensions.Azure</c> 7.0.2), but
    /// <c>DeviceCodeRequest.ExecuteAsync</c> (<c>Microsoft.Identity.Client</c> 4.84.2) only POSTs to the device-code endpoint
    /// and polls the token endpoint, so no path reaches a broker.</para>
    /// <para>The deadline is 3 minutes, set by the driver: the device-code arm builds its own <c>CancellationTokenSource</c>
    /// with <c>CancelAfter</c> rather than using the <c>Connect Timeout</c> token (<c>:687-689</c>). A <c>Connect Timeout</c>
    /// overrun while the user types is absorbed: <c>AttemptRetryADAuthWithTimeoutError</c> retries once with the token in
    /// hand, as it does for <see cref="EntraMFA"/>.</para>
    /// <para>Interactive, so it is named in <see cref="RequiresInteractiveSignIn"/>.</para>
    /// <para>Unverified against a live Entra tenant (the limit #3196, #3214 and #2184 had). Offered for testing.</para>
    /// </summary>
    public const string EntraDeviceCode = "EntraDeviceCode";

    /// <summary>
    /// True when signing in with this mode can put a window in front of the user. Lite's <c>ServerManager</c>
    /// background-collection and dialog-open gates suppress connection attempts for these modes, so no prompt reaches a user
    /// who is not looking. <see cref="EntraDefaultCredential"/> is absent because the driver excludes the interactive
    /// browser from its chain, so it runs unattended.
    /// <para><see cref="EntraDeviceCode"/> is suppressed because its code lives about three minutes: one raised on a sweep
    /// expires unseen and turns a reachable server into a recurring authentication failure.</para>
    /// <para>This governs the connectivity sweep and the bulk-add belt, NOT data collection. Lite's collector prompts for an
    /// interactive mode and serializes the prompt rather than skipping the server (#3196).</para>
    /// </summary>
    /// <param name="authenticationType">One of the constants on this class, or any other value.</param>
    /// <returns>True only for modes that can raise a sign-in UI.</returns>
    public static bool RequiresInteractiveSignIn(string? authenticationType) =>
        authenticationType is EntraMFA or EntraDeviceCode;
}
