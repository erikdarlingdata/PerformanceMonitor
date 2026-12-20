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
/// The rules for the per-server Azure resource id (#12299): which Azure Database for PostgreSQL flexible server Darling reads
/// metrics for, from Azure Monitor. One validator for every surface that takes the value (darling.json, the MCP and web add and
/// edit paths), so they cannot disagree, in the same shape as <see cref="AwsRoleSettings"/>. The store's
/// <c>config_monitored_servers_azure_resource_id_check</c> is a coarser backstop for a blind write.
///
/// <para>The id is the ARM id <c>/subscriptions/{guid}/resourceGroups/{group}/providers/Microsoft.DBforPostgreSQL/flexibleServers/{name}</c>.
/// Azure compares the segment names and the provider case-insensitively, so this does too. The server name must equal the first
/// label of the target's host, and the host must end <c>.postgres.database.azure.com</c>: the service never reads the resource to
/// prove it owns the host, so the host is what ties the id to the server. Public cloud only. The subscription allow list is
/// <c>AzureSubscriptionAllowlist</c> in the service.</para>
/// </summary>
public static class AzureResourceSettings
{
    /// <summary>The longest resource id accepted, in characters.</summary>
    public const int ResourceIdMaxLength = 400;

    /// <summary>The host suffix of a flexible server in the public cloud.</summary>
    public const string HostSuffix = ".postgres.database.azure.com";

    /// <summary>The resource id is malformed.</summary>
    public const string InvalidResourceIdMessage =
        "The Azure resource id must look like /subscriptions/{subscription id}/resourceGroups/{resource group}/providers/Microsoft.DBforPostgreSQL/flexibleServers/{server name}.";

    /// <summary>The resource id was given for a target that is not PostgreSQL.</summary>
    public const string NeedsPostgresMessage =
        "An Azure resource id applies only to a PostgreSQL target on Azure Database for PostgreSQL flexible server.";

    /// <summary>The host is not a public cloud flexible server host.</summary>
    public const string HostNotAzureMessage =
        "An Azure resource id applies only to a host that ends .postgres.database.azure.com. Other hosts and other clouds are not supported.";

    /// <summary>The server name in the id is not the first label of the host.</summary>
    public const string NameMustMatchHostMessage =
        "The server name in the Azure resource id must be the first label of the host, such as myserver for myserver.postgres.database.azure.com.";

    /// <summary>The subscription is not on the allow list.</summary>
    public const string SubscriptionNotAllowedMessage =
        "That Azure subscription is not on the list of subscriptions the service may read. Add it to azureMonitor.allowedAzureSubscriptions in darling.json and restart the service.";

    /// <summary>No subscription is listed, so no id can be set from the web or MCP.</summary>
    public const string NoSubscriptionListMessage =
        "An Azure resource id cannot be set until darling.json lists the subscriptions the service may read. Add azureMonitor.allowedAzureSubscriptions to darling.json, then restart the service.";

    private static readonly Regex ResourceIdPattern = new(
        @"^/subscriptions/(?<sub>[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/resourceGroups/(?<group>[A-Za-z0-9_().-]{1,90})/providers/Microsoft\.DBforPostgreSQL/flexibleServers/(?<name>[A-Za-z0-9-]{3,63})\z",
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
    /// The pattern's match, or null for a value with a character outside ASCII. <c>RegexOptions.IgnoreCase</c> folds some letters
    /// onto ASCII ones (U+212A, the Kelvin sign, matches <c>k</c>), but the store's CHECK has no such fold and refuses the value with an
    /// error whose DETAIL names the row (#12315), so the id is refused here before it gets that far.
    /// </summary>
    private static Match? MatchOf(string? resourceId) =>
        resourceId is null || !resourceId.All(char.IsAscii) ? null : ResourceIdPattern.Match(resourceId);

    /// <summary>The subscription guid in a valid id, lower case, or null when the id is not valid.</summary>
    public static string? SubscriptionOf(string? resourceId)
    {
        var match = MatchOf(resourceId);
        return match is { Success: true } ? match.Groups["sub"].Value.ToLowerInvariant() : null;
    }

    /// <summary>The server name in a valid id, lower case, or null when the id is not valid.</summary>
    public static string? ServerNameOf(string? resourceId)
    {
        var match = MatchOf(resourceId);
        return match is { Success: true } ? match.Groups["name"].Value.ToLowerInvariant() : null;
    }

    /// <summary>
    /// The first error in an id set on a target, or null when it is fine or not set: the id's own shape, then PostgreSQL only,
    /// then a public cloud flexible server host, then the server name equal to the host's first label. Pass the id already
    /// through <see cref="Normalize"/>. The subscription allow list is checked by the caller, which holds the list.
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

        /* One label then the suffix: a private link or custom name (myserver.privatelink.postgres.database.azure.com) is refused with the
           other unsupported hosts, because the name and the host's first label must be the same server. */
        var trimmedHost = host?.Trim().TrimEnd('.');
        if (string.IsNullOrEmpty(trimmedHost)
            || trimmedHost.Length <= HostSuffix.Length
            || !trimmedHost.EndsWith(HostSuffix, StringComparison.OrdinalIgnoreCase)
            || trimmedHost[..^HostSuffix.Length].Contains('.', StringComparison.Ordinal))
        {
            return HostNotAzureMessage;
        }

        var firstLabel = trimmedHost[..^HostSuffix.Length];
        return string.Equals(firstLabel, ServerNameOf(resourceId), StringComparison.OrdinalIgnoreCase) ? null : NameMustMatchHostMessage;
    }
}
