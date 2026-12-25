/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The rules for the per-server Azure resource id (#12299) for reading Azure Monitor metrics. One validator for every surface,
/// like <see cref="AwsRoleSettings"/>; the store CHECK <c>config_monitored_servers_azure_resource_id_check</c> is a coarser
/// backstop.
/// <para>The id is the ARM id of a flexible server or of a HorizonDB cluster, compared case-insensitively. Public cloud only. Its
/// name must equal the host's first label and the host must have that service's suffix, because the service never proves ownership.
/// The subscription allow list is <c>AzureSubscriptionAllowlist</c> in the service.</para>
/// </summary>
public static class AzureResourceSettings
{
    /// <summary>The longest resource id accepted, in characters.</summary>
    public const int ResourceIdMaxLength = 400;

    /// <summary>The host suffix of a flexible server in the public cloud.</summary>
    public const string HostSuffix = ".postgres.database.azure.com";

    /// <summary>The host suffix of an Azure HorizonDB cluster in the public cloud.</summary>
    public const string HorizonDbHostSuffix = ".horizondb.azure.com";

    /// <summary>The resource id is malformed.</summary>
    public const string InvalidResourceIdMessage =
        "The Azure resource id must look like /subscriptions/{subscription id}/resourceGroups/{resource group}/providers/Microsoft.DBforPostgreSQL/flexibleServers/{server name}, or end /providers/Microsoft.HorizonDb/clusters/{cluster name} for Azure HorizonDB.";

    /// <summary>The resource id was given for a target that is not PostgreSQL.</summary>
    public const string NeedsPostgresMessage =
        "An Azure resource id applies only to a PostgreSQL target on Azure Database for PostgreSQL flexible server or Azure HorizonDB.";

    /// <summary>The host is not a public cloud host of the service that the id names.</summary>
    public const string HostNotAzureMessage =
        "The host does not fit the Azure resource id. A flexible server's host is {server name}.postgres.database.azure.com, and an Azure HorizonDB cluster's host ends .horizondb.azure.com. Other hosts and other clouds are not supported.";

    /// <summary>The server name in the id is not the first label of the host.</summary>
    public const string NameMustMatchHostMessage =
        "The server or cluster name in the Azure resource id must be the first label of the host, such as myserver for myserver.postgres.database.azure.com. An Azure HorizonDB host starts with the cluster name in the same way.";

    /// <summary>The subscription is not on the allow list.</summary>
    public const string SubscriptionNotAllowedMessage =
        "That Azure subscription is not on the list of subscriptions the service may read. Add it to azureMonitor.allowedAzureSubscriptions in darling.json and restart the service.";

    /// <summary>No subscription is listed, so no id can be set from the web or MCP.</summary>
    public const string NoSubscriptionListMessage =
        "An Azure resource id cannot be set until darling.json lists the subscriptions the service may read. Add azureMonitor.allowedAzureSubscriptions to darling.json, then restart the service.";

    private static readonly Regex ResourceIdPattern = new(
        @"^/subscriptions/(?<sub>[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/resourceGroups/(?<group>[A-Za-z0-9_().-]{1,90})/providers/(Microsoft\.DBforPostgreSQL/flexibleServers/(?<name>[A-Za-z0-9-]{3,63})|(?<horizon>Microsoft\.HorizonDb/clusters/)(?<name>[A-Za-z0-9-]{1,63}))\z",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.ExplicitCapture, TimeSpan.FromSeconds(1));

    /// <summary>Trims a value, and turns a blank one into null ("not set").</summary>
    public static string? Normalize(string? value)
    {
        var trimmed = value?.Trim();
        return string.IsNullOrEmpty(trimmed) ? null : trimmed;
    }

    /// <summary>
    /// The error text for a malformed resource id, or null when it is fine or not set. Pass a value already through
    /// <see cref="Normalize"/>.
    /// </summary>
    public static string? ValidateResourceId(string? resourceId)
    {
        if (resourceId is null)
        {
            return null;
        }

        return resourceId.Length <= ResourceIdMaxLength && MatchOf(resourceId) is { Success: true } ? null : InvalidResourceIdMessage;
    }

    /// <summary>
    /// The pattern's match, or null for a value with a character outside ASCII. <c>RegexOptions.IgnoreCase</c> folds U+212A (Kelvin sign)
    /// onto <c>k</c>, but the store's CHECK does not and its error DETAIL names the row (#12315), so the id is refused here first.
    /// </summary>
    private static Match? MatchOf(string? resourceId) =>
        resourceId is null || !resourceId.All(char.IsAscii) ? null : ResourceIdPattern.Match(resourceId);

    /// <summary>The subscription guid in a valid id, lower case, or null when the id is not valid.</summary>
    public static string? SubscriptionOf(string? resourceId)
    {
        var match = MatchOf(resourceId);
        return match is { Success: true } ? match.Groups["sub"].Value.ToLowerInvariant() : null;
    }

    /// <summary>True when a valid id names an Azure HorizonDB cluster.</summary>
    public static bool IsHorizonDbId(string? resourceId) => MatchOf(resourceId) is { Success: true } match && match.Groups["horizon"].Success;

    /// <summary>True for the host of an Azure HorizonDB cluster in the public cloud: its name, at least one more label, then the suffix.</summary>
    public static bool IsHorizonDbHost(string? host) => FirstLabelOf(host, HorizonDbHostSuffix, moreLabels: true) is not null;

    /// <summary><see cref="IsHorizonDbHost"/> for a stored server name, which is the host and then parts that each start with a colon.</summary>
    public static bool IsHorizonDbServerName(string? serverName) => IsHorizonDbHost(serverName?.Split(':')[0]);

    /// <summary>The first label of a host with the suffix, or null when the suffix or the number of labels before it does not fit.</summary>
    private static string? FirstLabelOf(string? host, string suffix, bool moreLabels)
    {
        var trimmed = host?.Trim().TrimEnd('.');
        if (trimmed is null || !trimmed.EndsWith(suffix, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var labels = trimmed[..^suffix.Length].Split('.');
        return labels.All(label => label.Length > 0) && labels.Length > 1 == moreLabels ? labels[0] : null;
    }

    /// <summary>The server or cluster name in a valid id, lower case, or null when the id is not valid.</summary>
    public static string? ServerNameOf(string? resourceId)
    {
        var match = MatchOf(resourceId);
        return match is { Success: true } ? match.Groups["name"].Value.ToLowerInvariant() : null;
    }

    /// <summary>
    /// The first error in an id set on a target, or null when fine or not set: the id's shape, PostgreSQL only, a public cloud
    /// host of the same service, then the name equal to the host's first label. Pass the id through <see cref="Normalize"/> first.
    /// The caller checks the subscription allow list.
    /// </summary>
    public static string? Validate(string? resourceId, bool isPostgres, string? host)
    {
        if (resourceId is null)
        {
            return null;
        }

        if (ValidateResourceId(resourceId) is { } shape)
        {
            return shape;
        }

        if (!isPostgres)
        {
            return NeedsPostgresMessage;
        }

        /* A flexible server has one label before the suffix, so a private link name (myserver.privatelink.postgres.database.azure.com) is refused.
           A HorizonDB cluster always has more. */
        var firstLabel = IsHorizonDbId(resourceId)
            ? FirstLabelOf(host, HorizonDbHostSuffix, moreLabels: true)
            : FirstLabelOf(host, HostSuffix, moreLabels: false);
        if (firstLabel is null)
        {
            return HostNotAzureMessage;
        }

        return string.Equals(firstLabel, ServerNameOf(resourceId), StringComparison.OrdinalIgnoreCase) ? null : NameMustMatchHostMessage;
    }
}
