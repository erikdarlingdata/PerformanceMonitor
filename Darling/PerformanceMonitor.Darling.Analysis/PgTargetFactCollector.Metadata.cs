/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The registry's PostgreSQL major (V100, #2653) and engine kind (V82, #2530), the shape the MCP capability helper reads. This assembly
    /// cannot reference the service's. <c>$1</c> server_id. Reads <c>servers</c>, the one non-collector table an analysis read may name.
    /// </summary>
    public const string PgTargetServerMetadataSql = @"
SELECT postgres_major_version, engine_kind,
       EXISTS (SELECT 1 FROM config_monitored_servers AS c WHERE c.server_id = servers.server_id AND c.azure_resource_id IS NOT NULL),
       EXISTS (SELECT 1 FROM config_monitored_servers AS c WHERE c.server_id = servers.server_id AND c.google_resource_name IS NOT NULL)
FROM servers
WHERE server_id = $1";

    /// <summary>
    /// PostgreSQL twin of <c>CollectServerMetadataFactsAsync</c>'s <c>SERVER_MAJOR_VERSION</c>: one context fact,
    /// <see cref="PgTargetFactKeys.ServerMajorVersion"/>, with <c>is_aurora</c> decoded through <see cref="MonitoredEngineKind"/>. Base severity 0.
    /// Emitted only when the registry knows the major: a NULL makes no claim (#2530) and must not render as version 0 (#3541).
    /// </summary>
    private async partial Task CollectServerMetadataFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetServerMetadataSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            if (reader.IsDBNull(0)) return;
            var major = Convert.ToInt32(reader.GetValue(0));
            if (major <= 0) return;

            var kind = reader.IsDBNull(1) ? null : reader.GetString(1);
            facts.Add(new Fact
            {
                Source = PgTargetSources.ConfigSource,
                Key = PgTargetFactKeys.ServerMajorVersion,
                Value = major,
                ServerId = context.ServerId,
                Metadata =
                {
                    ["is_aurora"] = MonitoredEngineKind.IsAurora(kind) ? 1 : 0,
                    [PgTargetScorer.IsAzureKey] = MonitoredEngineKind.IsAzurePostgres(kind) ? 1 : 0,
                    [PgTargetScorer.IsGoogleKey] = MonitoredEngineKind.IsGooglePostgres(kind) ? 1 : 0,
                    [PgTargetScorer.IsAlloyDbKey] = MonitoredEngineKind.IsAlloyDb(kind) ? 1 : 0,
                    [PgTargetScorer.GoogleMonitorKey] = MonitoredEngineKind.IsGooglePostgres(kind) && reader.GetBoolean(3) ? 1 : 0,
                    /* #12299: an Azure flexible server with a stored resource id has a CPU and memory source, Azure Monitor. The config table is
                       read only for that id, never for display. */
                    [PgTargetScorer.AzureMonitorKey] = MonitoredEngineKind.IsAzurePostgres(kind) && !reader.IsDBNull(2) && reader.GetBoolean(2) ? 1 : 0,
                },
            });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* postgres_major_version arrived in V100 — a pre-migration store raises 42703 here, which the
               reporter classifies quiet. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }
}
