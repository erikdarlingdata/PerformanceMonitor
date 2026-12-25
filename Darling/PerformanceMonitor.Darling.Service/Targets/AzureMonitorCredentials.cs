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
/// A read of Azure Monitor that cannot run until an operator fixes a setting (#12299 part B): the resource id fails its checks, its
/// subscription left the allow list, the credential's role is missing, the secret reference reads nothing, or the id names no server. The
/// worker records it as PERMISSIONS. The message never carries a secret, a token or an Authorization header.
/// </summary>
internal sealed class AzureMonitorPreconditionException : Exception
{
    public AzureMonitorPreconditionException(string message) : base(message)
    {
    }
}

/// <summary>A run's token or metrics requests used up the run's time limit. The worker records ERROR and tries the collector less often while it
/// repeats. Not a <see cref="TimeoutException"/>: that type is read as a fault of the monitored server's connection.</summary>
internal sealed class AzureMonitorTimeoutException : Exception
{
    public AzureMonitorTimeoutException(string message) : base(message)
    {
    }
}

/// <summary>
/// The one credential the service reads Azure Monitor with (#12299 part B), built from the <c>azureMonitor</c> block of darling.json on the
/// first read and kept, since Azure.Identity caches tokens inside it. A service principal secret is resolved from its <c>env:</c> or
/// <c>file:</c> reference at build, so a missing one is a precondition for that run and the next run tries again.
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
