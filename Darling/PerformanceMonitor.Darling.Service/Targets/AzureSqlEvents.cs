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

    /// <summary>Azure logs one change to a server twice, up to ten seconds apart and in either order. The copy has its resource id in upper case,
    /// and the copy of a firewall rule's event names only the server.</summary>
    private static readonly TimeSpan CopyWithin = TimeSpan.FromMinutes(1);

    /// <summary>Azure can publish the copy minutes before its original, so a copy with no original waits this long. A later run reads it again.</summary>
    private static readonly TimeSpan OriginalWithin = TimeSpan.FromMinutes(30);

    /// <summary>The databases that Azure's own housekeeping writes to.</summary>
    private static readonly HashSet<string> SystemDatabases = new(StringComparer.OrdinalIgnoreCase)
    {
        "master", "model", "msdb", "tempdb", "managed_model", "replicatedmaster", "replicatedmsdb", "resource",
    };

    /// <summary>The rows of the events from <paramref name="from"/> to <paramref name="now"/>. <paramref name="onlyDatabase"/> leaves out the events
    /// of every other database.</summary>
    internal static List<PgInstanceEventsCollector.Row> RowsOf(
        IReadOnlyList<AzureActivityLogIngestor.FinishedAction> actions, string id, string sourceId, string? onlyDatabase, DateTime from, DateTime now)
    {
        var sourceType = AzureResourceSettings.IsManagedInstanceId(id) ? ManagedInstanceSourceType : ServerSourceType;
        var rows = new List<PgInstanceEventsCollector.Row>();
        var originals = actions.Where(a => !IsUpper(a.Resource)).ToList();
        foreach (var action in actions)
        {
            var database = DatabaseOf(action.Resource);
            if ((IsUpper(action.Resource) && !IsOnlyRecord(action, originals, from, now))
                || (database is not null && (SystemDatabases.Contains(database) || (onlyDatabase is not null && !Same(database, onlyDatabase)))))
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

    /// <summary>True when an upper-case event has no original. Near the start of the window the original can be just before it, and an earlier run
    /// decided there. <paramref name="originals"/> holds every database's events, so the copy of a system database's event goes too.</summary>
    private static bool IsOnlyRecord(
        AzureActivityLogIngestor.FinishedAction copy, List<AzureActivityLogIngestor.FinishedAction> originals, DateTime from, DateTime now)
        => copy.At - from > CopyWithin && now - copy.At >= OriginalWithin
            && !originals.Exists(original => original.Failed == copy.Failed && Same(original.Operation, copy.Operation)
                && original.Resource.StartsWith(copy.Resource, StringComparison.OrdinalIgnoreCase)
                && (original.At - copy.At).Duration() <= CopyWithin);

    private static bool IsUpper(string resource) => string.Equals(resource, resource.ToUpperInvariant(), StringComparison.Ordinal);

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
