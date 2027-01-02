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
/// #6912: the collectors a server's engine does not run, by server, for the collection-health count surfaces. A gated collector writes no new row, so rows it logged before
/// the gate existed (the SESSION_MISSING runs of an Amazon RDS Web or Express target, #6893) stay inside the seven-day window and band it FAILING. The answer is the same gate
/// that makes the collector's read answer <c>not_collected</c> (<see cref="CollectorEngineCapability.NotCollectedMessage"/>), so every surface agrees with the reads.
/// </summary>
public static class FleetEngineGatedCollectors
{
    /// <summary>The registry's engine facts and the stored addresses for every server, the columns <see cref="CollectorOutcomeStatements.ServerEngineGateSql"/> reads for one.</summary>
    public const string Sql = $@"
SELECT s.server_id, s.sql_engine_edition, s.engine_kind, s.is_aws_rds, s.is_aws_rds_web_or_express, s.sql_major_version, s.postgres_major_version, s.is_in_recovery,
       {CollectorAddresses.Columns}
FROM servers AS s
LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id";

    /// <summary>
    /// The catalog collectors that do not run on a server with these engine facts. Empty when the facts make no claim (an unknown edition, no kind, no RDS fact), so a server
    /// nobody has connected to yet is judged by its log. A SQL Server below the supported floor also has the collectors its version is too old for (#9099), which the runner skips.
    /// A PostgreSQL server whose stored major is too old for a collector, or that is a read replica for a writer-only one, has it too (#12021). An unreported fact (null, 0) gates nothing.
    /// So does a PostgreSQL server with no address for a collector that needs one (<see cref="CollectorAddresses"/>, #12875), and addresses nobody read (null) gate nothing.
    /// </summary>
    public static HashSet<string> For(
        int engineEdition, string? engineKind, AwsRdsKind awsRdsKind, IReadOnlyCollection<string>? extensionsNotOffered = null, int sqlMajorVersion = 0, int postgresMajorVersion = 0, bool? postgresIsInRecovery = null,
        CollectorAddresses? addresses = null)
    {
        var gated = new HashSet<string>(CollectorAddresses.Missing(engineKind, addresses), StringComparer.Ordinal);
        foreach (var definition in CollectorCatalog.All)
        {
            if (CollectorEngineCapability.NotCollectedMessage(string.Empty, engineEdition, engineKind, definition.Name, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery) is not null)
            {
                gated.Add(definition.Name);
            }
        }

        return gated;
    }

    /// <summary>
    /// The gated collectors of every server that has any, read in one statement. A failed read answers none, as
    /// <see cref="FleetAlwaysOnOff"/> does: with no evidence the log-driven bands stand.
    /// </summary>
    public static async Task<Dictionary<int, HashSet<string>>> ReadAsync(NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        List<EngineFacts> servers;
        try
        {
            await using var command = postgres.CreateCommand(Sql);
            command.CommandTimeout = commandTimeoutSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            servers = await ReadRowsAsync(reader, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new Dictionary<int, HashSet<string>>();
        }

        /* The reader above is closed by now, so this call never holds two connections. */
        return await GateAsync(servers, () => ExtensionsNotOffered.ReadAsync(postgres, null, commandTimeoutSeconds, cancellationToken));
    }

    /// <summary>
    /// The gated collectors of every server in <paramref name="servers"/> that has any. #8913: an Aurora server that does not offer an optional
    /// extension gates the collector that reads it, so <paramref name="readNotOffered"/> runs only when a server is Aurora (#14705).
    /// </summary>
    public static async Task<Dictionary<int, HashSet<string>>> GateAsync(
        IReadOnlyCollection<EngineFacts> servers, Func<Task<Dictionary<int, HashSet<string>>>> readNotOffered)
    {
        ArgumentNullException.ThrowIfNull(servers);
        ArgumentNullException.ThrowIfNull(readNotOffered);
        var notOffered = servers.Any(s => MonitoredEngineKind.IsAurora(s.EngineKind)) ? await readNotOffered() : null;
        var byServer = new Dictionary<int, HashSet<string>>();
        foreach (var s in servers)
        {
            var gated = For(s.EngineEdition, s.EngineKind, s.AwsRdsKind, notOffered?.GetValueOrDefault(s.ServerId), s.SqlMajorVersion, s.PostgresMajorVersion,
                s.PostgresIsInRecovery, s.Addresses);
            if (gated.Count > 0)
            {
                byServer[s.ServerId] = gated;
            }
        }

        return byServer;
    }

    /// <summary>One server's row of <see cref="Sql"/>.</summary>
    public sealed record EngineFacts(
        int ServerId, int EngineEdition, string? EngineKind, AwsRdsKind AwsRdsKind, int SqlMajorVersion, int PostgresMajorVersion, bool? PostgresIsInRecovery,
        CollectorAddresses? Addresses);

    /// <summary>The rows of <see cref="Sql"/> in <paramref name="reader"/>'s current result set, for <see cref="GateAsync"/>. A failure throws.</summary>
    public static async Task<List<EngineFacts>> ReadRowsAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var servers = new List<EngineFacts>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var edition = reader.IsDBNull(1) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(1);
            var kind = reader.IsDBNull(2) ? null : reader.GetString(2);
            var rds = CollectorEngineCapability.AwsRdsKindOf(!reader.IsDBNull(3) && reader.GetBoolean(3), !reader.IsDBNull(4) && reader.GetBoolean(4));
            var major = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
            /* #12021: the stored PostgreSQL major, so a collector the version is too old for (pg_io_stats on 15) is not counted as waiting. NULL is 0, no claim. */
            var postgresMajor = reader.IsDBNull(6) ? 0 : reader.GetInt32(6);
            /* V366: NULL is a role no connect has reported, and keeps the writer-only collectors due. */
            bool? inRecovery = reader.IsDBNull(7) ? null : reader.GetBoolean(7);
            servers.Add(new EngineFacts(reader.GetInt32(0), edition, kind, rds, major, postgresMajor, inRecovery, CollectorAddresses.Read(reader, 8)));
        }

        return servers;
    }
}
