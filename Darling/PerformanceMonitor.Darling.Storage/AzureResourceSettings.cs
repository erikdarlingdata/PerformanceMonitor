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
/// <para>The id is the ARM id of a flexible server, a HorizonDB cluster, an Azure SQL logical server or a managed instance, compared case-insensitively. Public cloud only. Its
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
        "The Azure resource id must look like /subscriptions/{subscription id}/resourceGroups/{resource group}/providers/Microsoft.DBforPostgreSQL/flexibleServers/{server name}. It ends /providers/Microsoft.HorizonDb/clusters/{cluster name} for Azure HorizonDB, /providers/Microsoft.Sql/servers/{server name} for Azure SQL Database, or /providers/Microsoft.Sql/managedInstances/{instance name} for an Azure SQL managed instance.";

    /// <summary>The host suffix of an Azure SQL logical server or managed instance in the public cloud.</summary>
    public const string SqlHostSuffix = ".database.windows.net";

    /// <summary>The id of a PostgreSQL service was given for a SQL Server target.</summary>
    public const string NeedsPostgresMessage =
        "That Azure resource id names a PostgreSQL service, and this target is SQL Server. Use the id of the Azure SQL logical server or managed instance.";

    /// <summary>The id of an Azure SQL server or managed instance was given for a PostgreSQL target.</summary>
    public const string NeedsSqlServerMessage =
        "That Azure resource id names an Azure SQL server or managed instance, and this target is PostgreSQL. Use the id of the flexible server or the Azure HorizonDB cluster.";

    /// <summary>The host is not a public cloud host of the service that the id names.</summary>
    public const string HostNotAzureMessage =
        "The host does not fit the Azure resource id. A flexible server's host is {server name}.postgres.database.azure.com, an Azure HorizonDB cluster's host ends .horizondb.azure.com, an Azure SQL server's host is {server name}.database.windows.net, and a managed instance's host also has its zone before .database.windows.net. Other hosts and other clouds are not supported.";

    /// <summary>The server name in the id is not the first label of the host.</summary>
    public const string NameMustMatchHostMessage =
        "The server or cluster name in the Azure resource id must be the first label of the host, such as myserver for myserver.postgres.database.azure.com. An Azure HorizonDB, Azure SQL server or managed instance host starts with its name in the same way.";

    /// <summary>The subscription is not on the allow list.</summary>
    public const string SubscriptionNotAllowedMessage =
        "That Azure subscription is not on the list of subscriptions the service may read. Add it to azureMonitor.allowedAzureSubscriptions in darling.json and restart the service.";

    /// <summary>No subscription is listed, so no id can be set from the web or MCP.</summary>
    public const string NoSubscriptionListMessage =
        "An Azure resource id cannot be set until darling.json lists the subscriptions the service may read. Add azureMonitor.allowedAzureSubscriptions to darling.json, then restart the service.";

    private static readonly Regex ResourceIdPattern = new(
        @"^/subscriptions/(?<sub>[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/resourceGroups/(?<group>[A-Za-z0-9_().-]{1,90})/providers/(Microsoft\.DBforPostgreSQL/flexibleServers/(?<name>[A-Za-z0-9-]{3,63})|(?<horizon>Microsoft\.HorizonDb/clusters/)(?<name>[A-Za-z0-9-]{1,63})|(?<sqlserver>Microsoft\.Sql/servers/)(?<name>[A-Za-z0-9-]{1,63})|(?<instance>Microsoft\.Sql/managedInstances/)(?<name>[A-Za-z0-9-]{1,63}))\z",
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

    /// <summary>The resource group in a valid id, or null when the id is not valid.</summary>
    public static string? ResourceGroupOf(string? resourceId) => MatchOf(resourceId) is { Success: true } match ? match.Groups["group"].Value : null;

    /// <summary>True when a valid id names an Azure HorizonDB cluster.</summary>
    public static bool IsHorizonDbId(string? resourceId) => MatchOf(resourceId) is { Success: true } match && match.Groups["horizon"].Success;

    /// <summary>True when a valid id names an Azure SQL logical server.</summary>
    public static bool IsSqlServerId(string? resourceId) => MatchOf(resourceId) is { Success: true } match && match.Groups["sqlserver"].Success;

    /// <summary>True when a valid id names an Azure SQL managed instance.</summary>
    public static bool IsManagedInstanceId(string? resourceId) => MatchOf(resourceId) is { Success: true } match && match.Groups["instance"].Success;

    /// <summary>True for the host of an Azure SQL logical server or managed instance in the public cloud, as a server entry writes it:
    /// a <c>tcp:</c> prefix and a <c>,port</c> are allowed.</summary>
    public static bool IsAzureSqlHost(string? host) => FirstSqlLabelOf(host, managedInstance: false) is not null || FirstSqlLabelOf(host, managedInstance: true) is not null;

    /// <summary>
    /// The first label of an Azure SQL host, or null when it is not one of the asked kind. A logical server has one label before the suffix.
    /// A managed instance has its DNS zone as a second one, with <c>public</c> between them on the public endpoint.
    /// </summary>
    private static string? FirstSqlLabelOf(string? host, bool managedInstance)
    {
        var bare = MonitoringGrantScript.BareHost(host).TrimEnd('.');
        if (!bare.EndsWith(SqlHostSuffix, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var labels = bare[..^SqlHostSuffix.Length].Split('.');
        var fits = labels.All(label => label.Length > 0) && (managedInstance
            ? labels.Length == 2 && !labels[1].Equals("privatelink", StringComparison.OrdinalIgnoreCase)
                || labels.Length == 3 && labels[1].Equals("public", StringComparison.OrdinalIgnoreCase)
            : labels.Length == 1);
        return fits ? labels[0] : null;
    }

    /// <summary>True for the host of an Azure HorizonDB cluster in the public cloud: its name, at least one more label, then the suffix.</summary>
    public static bool IsHorizonDbHost(string? host) => FirstLabelOf(host, HorizonDbHostSuffix, moreLabels: true) is not null;

    /// <summary><see cref="IsHorizonDbHost"/> for a stored server name, which is the host and then parts that each start with a colon.</summary>
    public static bool IsHorizonDbServerName(string? serverName) => IsHorizonDbHost(serverName?.Split(':')[0]);

    /// <summary><see cref="IsAzureSqlHost"/> for a stored server name, which is the host and then parts that each start with a colon.
    /// The host keeps the <c>tcp:</c> prefix that its entry has.</summary>
    public static bool IsAzureSqlServerName(string? serverName)
    {
        var name = serverName?.Trim() ?? "";
        return IsAzureSqlHost((name.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase) ? name[4..] : name).Split(':')[0]);
    }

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
    /// The first error in an id set on a target, or null when fine or not set: the id's shape, the engine that its service runs, a public cloud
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

        var isLogicalServer = IsSqlServerId(resourceId);
        var isManagedInstance = IsManagedInstanceId(resourceId);
        if (isPostgres == (isLogicalServer || isManagedInstance))
        {
            return isPostgres ? NeedsSqlServerMessage : NeedsPostgresMessage;
        }

        /* A flexible server has one label before the suffix, so a private link name (myserver.privatelink.postgres.database.azure.com) is refused.
           A HorizonDB cluster always has more. */
        var firstLabel = isLogicalServer || isManagedInstance ? FirstSqlLabelOf(host, isManagedInstance)
            : IsHorizonDbId(resourceId)
            ? FirstLabelOf(host, HorizonDbHostSuffix, moreLabels: true)
            : FirstLabelOf(host, HostSuffix, moreLabels: false);
        if (firstLabel is null)
        {
            return HostNotAzureMessage;
        }

        return string.Equals(firstLabel, ServerNameOf(resourceId), StringComparison.OrdinalIgnoreCase) ? null : NameMustMatchHostMessage;
    }
}
