/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The <c>azureMonitor</c> block of darling.json (#12299): the one credential the service uses to read Azure Monitor metrics for
/// Azure Database for PostgreSQL flexible servers, and the subscriptions it may read. File-only and read at start, so an edit applies on
/// restart. Omit it for the defaults: the default credential chain and no subscription listed, which allows no resource id from the web or MCP.
/// This part holds the settings and their checks only. The credential is built where the metrics are read.
/// </summary>
public sealed class AzureMonitorConfig
{
    /// <summary>The default credential chain: environment, workload identity, then managed identity.</summary>
    public const string CredentialChain = "chain";

    /// <summary>A managed identity, with an optional client id for a user-assigned one.</summary>
    public const string CredentialManagedIdentity = "managedIdentity";

    /// <summary>A service principal: tenant id, client id and a secret reference.</summary>
    public const string CredentialServicePrincipal = "servicePrincipal";

    private static readonly Regex GuidPattern = new(
        @"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\z",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase, TimeSpan.FromSeconds(1));

    /// <summary>The refusal for a service principal secret written into the file.</summary>
    public const string LiteralSecretRefusal =
        "azureMonitor.secret must be an env:NAME or file:/path reference. A secret written into darling.json is refused.";

    /// <summary><c>chain</c> (default), <c>managedIdentity</c> or <c>servicePrincipal</c>. Compared without case.</summary>
    [JsonPropertyName("credential")]
    public string Credential { get; set; } = CredentialChain;

    /// <summary>The Entra tenant of the service principal. Needed for <c>servicePrincipal</c>.</summary>
    [JsonPropertyName("tenantId")]
    public string? TenantId { get; set; }

    /// <summary>The client id of the service principal, or of a user-assigned managed identity (optional there).</summary>
    [JsonPropertyName("clientId")]
    public string? ClientId { get; set; }

    /// <summary>The service principal secret, as an <c>env:NAME</c> or <c>file:/path</c> reference only, never the secret itself.</summary>
    [JsonPropertyName("secret")]
    public string? Secret { get; set; }

    /// <summary>
    /// The Azure subscriptions the web and MCP may point a server's resource id at: subscription guids. A resource id whose subscription is
    /// not here is refused at add and edit, and not read. A <c>servers[]</c> entry in darling.json that names an <c>azureResourceId</c> counts
    /// as listed, as a role in <c>awsRoleArn</c> does. Empty by default.
    /// </summary>
    [JsonPropertyName("allowedAzureSubscriptions")]
    public List<string> AllowedAzureSubscriptions { get; set; } = new();

    /// <summary>The credential kind, lower case, with an absent value read as the default.</summary>
    [JsonIgnore]
    public string CredentialKind => string.IsNullOrWhiteSpace(Credential) ? CredentialChain : Credential.Trim();

    /// <summary>The block's problems, empty when it is valid.</summary>
    public static IReadOnlyList<string> Validate(AzureMonitorConfig? config)
    {
        var problems = new List<string>();
        if (config is null)
        {
            return problems;
        }

        var kind = config.CredentialKind;
        var isChain = string.Equals(kind, CredentialChain, StringComparison.OrdinalIgnoreCase);
        var isManaged = string.Equals(kind, CredentialManagedIdentity, StringComparison.OrdinalIgnoreCase);
        var isPrincipal = string.Equals(kind, CredentialServicePrincipal, StringComparison.OrdinalIgnoreCase);
        if (!isChain && !isManaged && !isPrincipal)
        {
            problems.Add($"azureMonitor.credential must be {CredentialChain}, {CredentialManagedIdentity} or {CredentialServicePrincipal}.");
        }

        var secret = config.Secret?.Trim();
        if (!string.IsNullOrEmpty(secret) && !DarlingSecretSource.IsReference(secret))
        {
            /* The text is never repeated: it would be the secret. */
            problems.Add(LiteralSecretRefusal);
        }

        var tenant = config.TenantId?.Trim();
        var client = config.ClientId?.Trim();
        if (!string.IsNullOrEmpty(tenant) && !GuidPattern.IsMatch(tenant))
        {
            problems.Add("azureMonitor.tenantId must be a tenant id (a guid).");
        }

        if (!string.IsNullOrEmpty(client) && !GuidPattern.IsMatch(client))
        {
            problems.Add("azureMonitor.clientId must be a client id (a guid).");
        }

        if (isPrincipal)
        {
            if (string.IsNullOrEmpty(tenant) || string.IsNullOrEmpty(client) || string.IsNullOrEmpty(secret))
            {
                problems.Add("azureMonitor.credential servicePrincipal needs tenantId, clientId and secret (an env: or file: reference).");
            }
        }
        else if (isChain && (!string.IsNullOrEmpty(tenant) || !string.IsNullOrEmpty(client) || !string.IsNullOrEmpty(secret)))
        {
            problems.Add("azureMonitor.tenantId, clientId and secret apply to managedIdentity (clientId only) and servicePrincipal. Set the credential, or remove them.");
        }
        else if (isManaged && (!string.IsNullOrEmpty(tenant) || !string.IsNullOrEmpty(secret)))
        {
            problems.Add("azureMonitor.credential managedIdentity takes only an optional clientId.");
        }

        for (var i = 0; i < (config.AllowedAzureSubscriptions?.Count ?? 0); i++)
        {
            if (Targets.AzureSubscriptionAllowlist.ValidateEntry(config.AllowedAzureSubscriptions![i]) is { } entryProblem)
            {
                problems.Add($"azureMonitor.allowedAzureSubscriptions[{i}]: {entryProblem}");
            }
        }

        return problems;
    }
}
