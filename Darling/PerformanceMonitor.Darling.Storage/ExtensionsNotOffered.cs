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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #8913: the optional extensions each server's newest census (<c>pg_extension_availability</c>) shows as absent, for the
/// Aurora-gated collectors only (<see cref="CollectorEngineCapability.AuroraOptionalExtensionCollectors"/>).
/// <see cref="CollectorEngineCapability.NotCollectedMessage"/> turns it into an engine limit on Aurora only. No census row in the
/// lookback, or a failed read, is unknown, not absent.
/// </summary>
public static class ExtensionsNotOffered
{
    /// <summary>How far back the newest census row may be. The census is a daily collector, so a week keeps a server whose census
    /// paused over a weekend from falling back to the setup wording.</summary>
    public const int LookbackDays = 7;

    /// <summary>
    /// The (server, extension) pairs whose newest census capture has only <c>absent</c> rows (the state is cluster-wide).
    /// $1 extension names, $2 lookback start, $3 server id or NULL for all.
    /// </summary>
    /// <remarks>#10420: the outer scan repeats the subquery's three predicates, or it reads every chunk. Same rows.</remarks>
    public const string Sql = @"
SELECT a.server_id, a.extension_name
FROM pg_extension_availability AS a
JOIN (
    SELECT server_id, extension_name, MAX(collection_time) AS newest
    FROM pg_extension_availability
    WHERE extension_name = ANY($1)
    AND   collection_time >= $2
    AND   ($3::integer IS NULL OR server_id = $3)
    GROUP BY server_id, extension_name
) AS l
  ON  l.server_id = a.server_id
  AND l.extension_name = a.extension_name
  AND l.newest = a.collection_time
WHERE a.collection_time >= $2
  AND a.extension_name = ANY($1)
  AND ($3::integer IS NULL OR a.server_id = $3)
GROUP BY a.server_id, a.extension_name
HAVING count(*) FILTER (WHERE a.state IS DISTINCT FROM 'absent') = 0";

    /// <summary>The extension names the Aurora-gated collectors declare, the only ones the census is asked about.</summary>
    public static string[] WatchedExtensions { get; } = CollectorEngineCapability.AuroraOptionalExtensionCollectors
        .Select(name => CollectorCatalog.Find(name))
        .Where(definition => definition is not null)
        .SelectMany(definition => definition!.RequiredPgExtensions.Select(r => r.ExtensionName))
        .Distinct(StringComparer.Ordinal)
        .OrderBy(name => name, StringComparer.Ordinal)
        .ToArray();

    /// <summary>
    /// #8913, #12336: the optional extensions the newest census shows as absent on one server, asked only for an Aurora target and a
    /// collector in <see cref="CollectorEngineCapability.AuroraOptionalExtensionCollectors"/>. Null when no read applies, the census
    /// has no answer or the read fails, which makes no claim. The service's <c>not_collected</c> envelope and the Viewer's source
    /// answer both ask here, so neither can leave the Aurora census out of the engine gate.
    /// </summary>
    public static async Task<IReadOnlyCollection<string>?> ForCollectorAsync(
        NpgsqlDataSource postgres, int serverId, string? engineKind, string collectorName, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (!MonitoredEngineKind.IsAurora(engineKind) || !CollectorEngineCapability.AuroraOptionalExtensionCollectors.Contains(collectorName))
        {
            return null;
        }

        var byServer = await ReadAsync(postgres, serverId, commandTimeoutSeconds, cancellationToken);
        return byServer.TryGetValue(serverId, out var names) ? names : null;
    }

    /// <summary>
    /// The absent extensions by server, for one server or (<paramref name="serverId"/> null) every server. A failed read answers none,
    /// as <see cref="FleetEngineGatedCollectors.ReadAsync"/> does: with no evidence the precondition wording stands. With
    /// <paramref name="throwOnFailure"/> it throws.
    /// </summary>
    public static async Task<Dictionary<int, HashSet<string>>> ReadAsync(
        NpgsqlDataSource postgres, int? serverId, int commandTimeoutSeconds, CancellationToken cancellationToken, bool throwOnFailure = false)
        => await ReadAsync(postgres.CreateCommand(), serverId, commandTimeoutSeconds, cancellationToken, throwOnFailure);

    /// <summary>The same read on <paramref name="command"/>, for a caller that reads on a connection it already holds. It disposes the command.</summary>
    public static async Task<Dictionary<int, HashSet<string>>> ReadAsync(
        NpgsqlCommand command, int? serverId, int commandTimeoutSeconds, CancellationToken cancellationToken, bool throwOnFailure = false)
    {
        ArgumentNullException.ThrowIfNull(command);
        await using var ownCommand = command;
        try
        {
            command.CommandText = Sql;
            command.CommandTimeout = commandTimeoutSeconds;
            AddParameters(command.Parameters, serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await ReadRowsAsync(reader, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !throwOnFailure)
        {
            return new Dictionary<int, HashSet<string>>();
        }
    }

    /// <summary>Binds <see cref="Sql"/>'s parameters for one server or (<paramref name="serverId"/> null) every server.</summary>
    private static void AddParameters(NpgsqlParameterCollection parameters, int? serverId)
    {
        parameters.Add(new NpgsqlParameter<string[]> { TypedValue = WatchedExtensions });
        parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-LookbackDays), DateTimeKind.Unspecified),
        });
        parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer,
            Value = serverId is { } wanted ? wanted : DBNull.Value,
        });
    }

    /// <summary>The answer in <paramref name="reader"/>'s current result set, the rows of <see cref="Sql"/>. A failure throws.</summary>
    private static async Task<Dictionary<int, HashSet<string>>> ReadRowsAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var byServer = new Dictionary<int, HashSet<string>>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetInt32(0);
            if (!byServer.TryGetValue(id, out var names))
            {
                names = new HashSet<string>(StringComparer.Ordinal);
                byServer[id] = names;
            }

            names.Add(reader.GetString(1));
        }

        return byServer;
    }
}
