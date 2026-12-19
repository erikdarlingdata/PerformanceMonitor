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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The newest <c>pg_host_stats</c> row in the window that carries the free space of the mount holding <c>data_directory</c> (#12100).
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC). One row, so the fact is a spot reading and not a trend.
    /// </summary>
    public const string PgTargetHostDiskSql = @"
SELECT
    w.collection_time,
    w.data_dir_free_bytes,
    w.data_dir_total_bytes,
    w.data_dir_mount
FROM pg_host_stats AS w
WHERE w.server_id = $1
AND   w.collection_time >= $2
AND   w.collection_time <= $3
AND   w.data_dir_free_bytes IS NOT NULL
ORDER BY w.collection_time DESC
LIMIT 1";

    /// <summary>
    /// #12100: <c>PG_HOST_DISK_LOW</c>. One fact whose value is the free bytes of the data directory mount, with the mount's total when it is
    /// known. The fact is emitted whenever a reading exists and the scorer decides whether it is low, so <c>get_analysis_facts</c> shows it. A
    /// target with no <c>pg_host_stats</c> row, or whose login cannot see <c>data_directory</c>, has no reading and no fact.
    /// </summary>
    private async Task ReadHostDiskFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);
            using var cmd = new NpgsqlCommand(PgTargetHostDiskSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken) || reader.IsDBNull(1)) return;

            var fact = new Fact
            {
                Source = PgTargetSources.KernelSource,
                Key = PgTargetFactKeys.HostDiskLow,
                Value = Convert.ToDouble(reader.GetValue(1)),
                ServerId = context.ServerId,
            };
            if (!reader.IsDBNull(2) && Convert.ToDouble(reader.GetValue(2)) > 0)
                fact.Metadata[PgTargetScorer.LocalStorageTotalBytesKey] = Convert.ToDouble(reader.GetValue(2));
            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
