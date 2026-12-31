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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// Window instance CPU from <c>pg_cpu_utilization</c> (Aurora only) in one read. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// No <c>GROUP BY</c>, so an empty window still returns one row with <c>sample_count = 0</c>, meaning the flavour does not write the table.
    /// <c>cpu_percent</c> is percent of the capacity currently allocated, which serverless re-sizes, so it can read 100 at a third
    /// of the ceiling. <c>acu_utilization_percent</c> is percent of the configured ceiling and is what bands (#3281).
    /// </summary>
    public const string PgTargetCpuWindowSql = @"
WITH peak AS (
    SELECT collection_time, acu_utilization_percent, serverless_capacity_acu, max_configured_acu
    FROM pg_cpu_utilization
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   acu_utilization_percent IS NOT NULL
    ORDER BY acu_utilization_percent DESC, collection_time DESC
    LIMIT 1
)
SELECT
    MAX(w.cpu_percent)                          AS peak_cpu_percent,
    AVG(w.cpu_percent)                          AS avg_cpu_percent,
    MAX(w.acu_utilization_percent)              AS peak_capacity_pct,
    AVG(w.acu_utilization_percent)              AS avg_capacity_pct,
    CAST(COUNT(*) AS integer)                   AS sample_count,
    CAST(COUNT(w.acu_utilization_percent) AS integer) AS capacity_samples,
    MAX(w.collection_time)                      AS latest_at,
    (SELECT collection_time FROM peak)          AS peak_at,
    (SELECT serverless_capacity_acu FROM peak)  AS peak_capacity_acu,
    (SELECT max_configured_acu FROM peak)       AS peak_max_configured_acu,
    EXISTS (SELECT 1
            FROM pg_cpu_utilization AS h
            WHERE h.server_id = $1
            AND   h.collection_time >= $3 - interval '7 days'
            AND   h.collection_time <= $3
            AND   (h.acu_utilization_percent IS NOT NULL
                   OR h.serverless_capacity_acu IS NOT NULL
                   OR h.max_configured_acu IS NOT NULL)) AS has_capacity_history,
    EXISTS (SELECT 1
            FROM pg_cpu_utilization AS o
            WHERE o.server_id = $1
            AND   o.collection_time >= MAX(w.collection_time) FILTER (WHERE w.cpu_percent IS NOT NULL) - interval '7 days'
            AND   o.collection_time <= MAX(w.collection_time) FILTER (WHERE w.cpu_percent IS NOT NULL) - interval '60 minutes') AS has_hour_of_history
FROM pg_cpu_utilization AS w
WHERE w.server_id = $1
AND   w.collection_time >= $2
AND   w.collection_time <= $3";

    /// <summary>The provider metrics that this registry fact says the server's CPU is read from, or null.</summary>
    private static string? CloudMonitorKeyOf(Fact registry) =>
        registry.Metadata.GetValueOrDefault(PgTargetScorer.AzureMonitorKey) > 0 ? PgTargetScorer.AzureMonitorKey
        : registry.Metadata.GetValueOrDefault(PgTargetScorer.GoogleMonitorKey) > 0 ? PgTargetScorer.GoogleMonitorKey
        : null;

    /// <summary>
    /// <c>PG_CPU_PERCENT</c>: one fact, only when the window has rows, so stock PostgreSQL (no instance-CPU counter) has none.
    /// The value is the bandable capacity percentage when present, else raw <c>cpu_percent</c> with <c>capacity_measured = 0</c>
    /// so the scorer refuses to grade it (#3271). The peak is the maximum five-minute average, never an instantaneous reading.
    /// </summary>
    private partial async Task CollectCpuFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetCpuWindowSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var sampleCount = reader.IsDBNull(4) ? 0 : reader.GetInt32(4);
            if (sampleCount == 0)
            {
                /* #12100: a self-hosted target has no pg_cpu_utilization rows, and its host CPU comes from the system_stats read. The
                   Aurora source keeps priority: this runs only when it carried nothing. */
                await reader.DisposeAsync();
                await ReadHostCpuFactAsync(connection, context, facts);
                /* #12299: an Azure or Google server with a stored resource name has a source, and it gave nothing in this window. That is
                   unavailable, which is not the "no source for this engine" of a stock target, so the fact says so and grades nothing. */
                if (!facts.Exists(f => f.Key == PgTargetFactKeys.CpuPercent)
                    && facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion) is { } cloudRegistry
                    && CloudMonitorKeyOf(cloudRegistry) is { } emptySource)
                {
                    facts.Add(new Fact
                    {
                        Source = PgTargetSources.CpuSource,
                        Key = PgTargetFactKeys.CpuPercent,
                        Value = 0,
                        ServerId = context.ServerId,
                        Metadata =
                        {
                            [emptySource] = 1,
                            [PgTargetScorer.UnavailableKey] = 1,
                            [PgTargetScorer.CpuCapacityMeasuredKey] = 0,
                            [PgTargetScorer.CpuSampleCountKey] = 0,
                            [PgTargetScorer.CpuObservedMsKey] = context.ObservedDurationMs,
                        },
                    });
                }

                return;
            }

            double? peakCpu = reader.IsDBNull(0) ? null : Convert.ToDouble(reader.GetValue(0));
            double? avgCpu = reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1));
            double? peakCapacity = reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2));
            double? avgCapacity = reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3));
            var capacitySamples = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
            DateTime? latestAt = reader.IsDBNull(6) ? null : reader.GetDateTime(6);
            DateTime? peakAt = reader.IsDBNull(7) ? null : reader.GetDateTime(7);
            double? peakCapacityAcu = reader.IsDBNull(8) ? null : Convert.ToDouble(reader.GetValue(8));
            double? peakMaxAcu = reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9));

            var hasCapacityHistory = !reader.IsDBNull(10) && reader.GetBoolean(10);
            var hasHourOfHistory = !reader.IsDBNull(11) && reader.GetBoolean(11);

            /* Rows with neither percentage (an ingest that wrote a row and no reading) are not a measurement. */
            if (peakCpu is null && peakCapacity is null) return;

            var banded = FleetCpuProvenance.CpuBandInputPercent(peakCpu, peakCapacity, FleetCpuSource.PerformanceInsights);

            /* #12274, #13481: a target known to be provisioned, by the rule of the High CPU alert and the fleet card, has a raw instance CPU
               that is a share of fixed capacity. A registry fact that is absent makes no claim, so the fact stays ungraded. */
            var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
            var fixedCapacity = banded is null && peakCpu is not null && registry is not null
                && FleetCpuProvenance.IsKnownProvisioned(registry.Metadata.GetValueOrDefault("is_aurora") >= 1, hasCapacityHistory, hasHourOfHistory);
            /* #12299: an Azure or Google server with a stored resource name reads its provider's metrics. Its cpu_percent is a share of fixed compute, graded as plain
               RDS is, and named for its own source. */
            var cloudMonitor = fixedCapacity ? CloudMonitorKeyOf(registry!) : null;
            var plainRds = fixedCapacity && cloudMonitor is null;
            var graded = banded ?? (fixedCapacity ? peakCpu : null);
            var fact = new Fact
            {
                Source = PgTargetSources.CpuSource,
                Key = PgTargetFactKeys.CpuPercent,
                Value = graded ?? peakCpu ?? 0,
                ServerId = context.ServerId,
                Metadata =
                {
                    [PgTargetScorer.CpuCapacityMeasuredKey] = graded.HasValue ? 1 : 0,
                    [PgTargetScorer.CpuSampleCountKey] = sampleCount,
                    [PgTargetScorer.CpuCapacitySamplesKey] = capacitySamples,
                    [PgTargetScorer.CpuObservedMsKey] = context.ObservedDurationMs,
                },
            };
            if (peakCpu is { } pc) fact.Metadata[PgTargetScorer.CpuPeakPercentKey] = pc;
            if (avgCpu is { } ac) fact.Metadata[PgTargetScorer.CpuAvgPercentKey] = ac;
            if (peakCapacity is { } pk) fact.Metadata[PgTargetScorer.CpuPeakCapacityPctKey] = pk;
            if (avgCapacity is { } ak) fact.Metadata[PgTargetScorer.CpuAvgCapacityPctKey] = ak;
            if (cloudMonitor is not null) fact.Metadata[cloudMonitor] = 1;
            if (fixedCapacity)
            {
                if (plainRds) fact.Metadata[PgTargetScorer.PlainRdsKey] = 1;
                fact.Metadata[PgTargetScorer.CpuPeakCapacityPctKey] = peakCpu!.Value;
                if (avgCpu is { } avgRaw) fact.Metadata[PgTargetScorer.CpuAvgCapacityPctKey] = avgRaw;
            }
            if (peakCapacityAcu is { } acu) fact.Metadata[PgTargetScorer.CpuPeakCapacityAcuKey] = acu;
            if (peakMaxAcu is { } max) fact.Metadata[PgTargetScorer.CpuMaxConfiguredAcuKey] = max;
            var windowEnd = AsNaive(context.TimeRangeEnd);
            if (peakAt is { } at) fact.Metadata[PgTargetScorer.CpuPeakAgeSecondsKey] = Math.Max(0, (windowEnd - AsNaive(at)).TotalSeconds);
            if (latestAt is { } last) fact.Metadata[PgTargetScorer.CpuLatestAgeSecondsKey] = Math.Max(0, (windowEnd - AsNaive(last)).TotalSeconds);

            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_cpu_utilization arrived at V106 and its capacity columns at V115; a pre-migration store raises
               42P01 / 42703 here, which the reporter classifies quiet. Degrades to "no fact" — the D6 disclosure
               then says the family was not collected, and WHY is reported, not assumed (#2826). An abandonment is
               NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Window host CPU from <c>pg_host_stats</c> (#12100), the self-hosted source of <c>PG_CPU_PERCENT</c>. <c>$1</c> server_id,
    /// <c>$2</c>/<c>$3</c> window (naive UTC). Each figure is a short two-sample reading, not a five minute average.
    /// </summary>
    public const string PgTargetHostCpuWindowSql = @"
SELECT
    MAX(w.cpu_busy_percent)                    AS peak_cpu_percent,
    AVG(w.cpu_busy_percent)                    AS avg_cpu_percent,
    CAST(COUNT(w.cpu_busy_percent) AS integer) AS sample_count,
    MAX(w.collection_time)                     AS latest_at,
    MAX(w.cpu_count)                           AS cpu_count
FROM pg_host_stats AS w
WHERE w.server_id = $1
AND   w.collection_time >= $2
AND   w.collection_time <= $3";

    private async Task ReadHostCpuFactAsync(NpgsqlConnection connection, AnalysisContext context, List<Fact> facts)
    {
        using var cmd = new NpgsqlCommand(PgTargetHostCpuWindowSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken)) return;

        var sampleCount = reader.IsDBNull(2) ? 0 : reader.GetInt32(2);
        if (sampleCount == 0 || reader.IsDBNull(0)) return;

        var peak = Convert.ToDouble(reader.GetValue(0));
        var fact = new Fact
        {
            Source = PgTargetSources.CpuSource,
            Key = PgTargetFactKeys.CpuPercent,
            Value = peak,
            ServerId = context.ServerId,
            Metadata =
            {
                [PgTargetScorer.HostSourceKey] = 1,
                /* busy percent of every processor the host has: the host's own ceiling, so it is gradeable. */
                [PgTargetScorer.CpuCapacityMeasuredKey] = 1,
                [PgTargetScorer.CpuSampleCountKey] = sampleCount,
                [PgTargetScorer.CpuObservedMsKey] = context.ObservedDurationMs,
                [PgTargetScorer.CpuPeakPercentKey] = peak,
                [PgTargetScorer.CpuPeakCapacityPctKey] = peak,
            },
        };
        if (!reader.IsDBNull(1)) fact.Metadata[PgTargetScorer.CpuAvgCapacityPctKey] = Convert.ToDouble(reader.GetValue(1));
        if (!reader.IsDBNull(3))
            fact.Metadata[PgTargetScorer.CpuLatestAgeSecondsKey] = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(reader.GetDateTime(3))).TotalSeconds);
        if (!reader.IsDBNull(4)) fact.Metadata[HostCpuCountKey] = Convert.ToDouble(reader.GetValue(4));
        facts.Add(fact);
    }

    /// <summary>The processor count the host reported, on the host-sourced <c>PG_CPU_PERCENT</c> fact.</summary>
    public const string HostCpuCountKey = "cpu_count";
}
