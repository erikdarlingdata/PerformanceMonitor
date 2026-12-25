/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>The Activity Log rows of an Azure SQL logical server, its databases, or a managed instance (#13243).</summary>
internal static class AzureSqlEvents
{
    internal const string ServerSourceType = "azure-sql-server";

    internal const string ManagedInstanceSourceType = "azure-sql-managed-instance";

    private const string ProviderPrefix = "Microsoft.Sql/";
    private const string DatabasesSegment = "/databases/";

    /// <summary>Azure logs a database operation twice, about a second apart: with the database, and with only the server.</summary>
    private static readonly TimeSpan TwinWithin = TimeSpan.FromSeconds(5);

    /// <summary>The databases that Azure's own housekeeping writes to.</summary>
    private static readonly HashSet<string> SystemDatabases = new(StringComparer.OrdinalIgnoreCase)
    {
        "master", "model", "msdb", "tempdb", "managed_model", "replicatedmaster", "replicatedmsdb", "resource",
    };

    /// <summary>The rows of one run's events. <paramref name="onlyDatabase"/> leaves out the events of every other database.</summary>
    internal static List<PgInstanceEventsCollector.Row> RowsOf(
        IReadOnlyList<AzureActivityLogIngestor.FinishedAction> actions, string id, string sourceId, string? onlyDatabase)
    {
        var sourceType = AzureResourceSettings.IsManagedInstanceId(id) ? ManagedInstanceSourceType : ServerSourceType;
        var named = actions.Where(a => DatabaseOf(a.Resource) is not null).ToList();
        var rows = new List<PgInstanceEventsCollector.Row>();
        foreach (var action in actions)
        {
            var database = DatabaseOf(action.Resource);
            /* The twin is looked up among all events, so the server's copy of a system or other database's event goes too. */
            if (database is null
                ? action.Operation.Contains(DatabasesSegment, StringComparison.OrdinalIgnoreCase) && named.Exists(n => IsTwin(n, action))
                : SystemDatabases.Contains(database) || (onlyDatabase is not null && !Same(database, onlyDatabase)))
            {
                continue;
            }

            var operation = action.Operation.StartsWith(ProviderPrefix, StringComparison.OrdinalIgnoreCase) ? action.Operation[ProviderPrefix.Length..] : action.Operation;
            var (kind, message) = Describe(operation, action.Failed);
            rows.Add(new PgInstanceEventsCollector.Row(
                action.At, sourceType, database is null ? sourceId : onlyDatabase ?? database, kind, operation, message));
        }

        return rows;
    }

    private static bool IsTwin(AzureActivityLogIngestor.FinishedAction named, AzureActivityLogIngestor.FinishedAction action)
        => named.Failed == action.Failed && Same(named.Operation, action.Operation) && (named.At - action.At).Duration() <= TwinWithin;

    private static string? DatabaseOf(string resource)
    {
        var at = resource.IndexOf(DatabasesSegment, StringComparison.OrdinalIgnoreCase);
        var name = at < 0 ? "" : resource[(at + DatabasesSegment.Length)..].Split('/')[0];
        return name.Length == 0 ? null : name;
    }

    private static (string Kind, string Message) Describe(string operation, bool failed)
    {
        /* Without "servers/" or "managedInstances/". A managed instance's failover groups are under "locations/". */
        var action = operation[(operation.IndexOf('/') + 1)..];
        var isServer = operation.StartsWith("servers/", StringComparison.OrdinalIgnoreCase);
        if (Same(action, "databases/failover/action"))
        {
            return Failover("database", failed);
        }

        if (Same(operation, "managedInstances/failover/action"))
        {
            return Failover("managed instance", failed);
        }

        if (action.EndsWith("failoverGroups/failover/action", StringComparison.OrdinalIgnoreCase))
        {
            return Failover("failover group", failed);
        }

        if (Same(action, "databases/write"))
        {
            return ("other", failed ? "Creating or changing the database failed." : "The database was created or changed: size, service tier or another property.");
        }

        if (Same(action, "write"))
        {
            var what = isServer ? "server" : "managed instance";
            return ("other", failed ? $"Creating or changing the {what} failed." : $"The {what} was created or changed.");
        }

        if (Same(action, "firewallRules/write"))
        {
            return ("other", failed ? "Creating or changing a firewall rule failed." : "A firewall rule was created or changed.");
        }

        if (Same(action, "firewallRules/delete"))
        {
            return ("other", failed ? "Removing a firewall rule failed." : "A firewall rule was removed.");
        }

        return ("other", "Azure recorded " + action + (failed ? ", which failed." : "."));
    }

    private static (string Kind, string Message) Failover(string what, bool failed)
        => failed ? ("other", $"The failover of the {what} failed.") : ("failover", $"The {what} failed over.");

    private static bool Same(string left, string right) => string.Equals(left, right, StringComparison.OrdinalIgnoreCase);
}
