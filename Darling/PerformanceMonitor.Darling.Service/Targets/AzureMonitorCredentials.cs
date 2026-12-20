/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Azure.Core;
using Azure.Identity;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// A read of Azure Monitor that cannot run until an operator fixes a setting (#12299 part B): the stored resource id no longer passes its
/// checks, its subscription left the allow list, the credential's role is missing, the secret reference reads nothing, or the id names no
/// server. The worker records it as PERMISSIONS, the named skip every health surface bands as a setup step. The message never carries a
/// secret, a token or an Authorization header.
/// </summary>
internal sealed class AzureMonitorPreconditionException : Exception
{
    public AzureMonitorPreconditionException(string message) : base(message)
    {
    }
}

/// <summary>
/// The one credential the service reads Azure Monitor with (#12299 part B), built from the <c>azureMonitor</c> block of darling.json. Built once
/// on the first read after start and kept: Azure.Identity caches the tokens inside the credential. A service principal secret is resolved from its
/// <c>env:</c> or <c>file:</c> reference when the credential is built, so a variable or file that is missing is a precondition for that run
/// and the next run tries again. Tests pass a credential to the ingestor and never build this.
/// </summary>
internal sealed class AzureMonitorCredentials
{
    /// <summary>The credential in use, set once by the worker from darling.json next to <see cref="AzureSubscriptionAllowlist.Current"/>.</summary>
    internal static AzureMonitorCredentials Current { get; set; } = new(null);

    private readonly AzureMonitorConfig? _config;
    private readonly object _gate = new();
    private TokenCredential? _credential;

    public AzureMonitorCredentials(AzureMonitorConfig? config) => _config = config;

    /// <summary>The credential, built on the first call. Throws <see cref="AzureMonitorPreconditionException"/> when the secret reference reads nothing.</summary>
    public TokenCredential Get()
    {
        lock (_gate)
        {
            return _credential ??= Build(_config);
        }
    }

    internal static TokenCredential Build(AzureMonitorConfig? config)
    {
        var kind = config?.CredentialKind ?? AzureMonitorConfig.CredentialChain;
        var client = string.IsNullOrWhiteSpace(config?.ClientId) ? null : config!.ClientId!.Trim();

        if (string.Equals(kind, AzureMonitorConfig.CredentialManagedIdentity, StringComparison.OrdinalIgnoreCase))
        {
            return new ManagedIdentityCredential(
                client is null ? ManagedIdentityId.SystemAssigned : ManagedIdentityId.FromUserAssignedClientId(client));
        }

        if (string.Equals(kind, AzureMonitorConfig.CredentialServicePrincipal, StringComparison.OrdinalIgnoreCase))
        {
            string secret;
            try
            {
                /* The reference text is a name or a path, never the secret, so the resolver's own message is safe to carry. */
                secret = DarlingSecretSource.Resolve(config!.Secret!.Trim(), "azureMonitor.secret");
            }
            catch (Exception ex) when (ex is InvalidOperationException or System.IO.IOException or UnauthorizedAccessException)
            {
                throw new AzureMonitorPreconditionException(
                    "The Azure Monitor service principal secret could not be read: " + ex.Message);
            }

            return new ClientSecretCredential(config.TenantId!.Trim(), client!, secret);
        }

        return new ChainedTokenCredential(
            new EnvironmentCredential(), new WorkloadIdentityCredential(), new ManagedIdentityCredential(ManagedIdentityId.SystemAssigned));
    }
}
