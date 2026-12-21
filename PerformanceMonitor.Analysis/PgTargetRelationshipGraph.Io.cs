/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The I/O chain: <c>PG_IO_READ_LATENCY_MS</c> ↔ <c>PG_BUFFER_CACHE_PRESSURE</c> and the <c>IO:</c>-type wait standouts.
/// Predicates read the destination fact's verdict (<c>BaseSeverity &gt; 0</c>).
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    /// <summary>
    /// <c>PG_WAIT_IO_DATAFILEREAD</c> → <c>PG_IO_READ_LATENCY_MS</c> → <c>PG_BUFFER_CACHE_PRESSURE</c>, plus context edges
    /// into <c>CONFIG_PG_EFFECTIVE_CACHE_SIZE</c> and <c>CONFIG_PG_RANDOM_PAGE_COST</c> when the knob is at its default.
    /// Only the standout has an edge, never the <c>IO</c> rollup, which scores 0 whenever its standout fired.
    /// No write latency ↔ checkpoint pressure edge: <c>PG_IO_WRITE_LATENCY_MS</c> has no bar, so its
    /// <c>BaseSeverity</c> is always 0 and the edge could never fire.
    /// </summary>
    private partial void BuildIoEdges()
    {
        static bool Fired(System.Collections.Generic.IReadOnlyDictionary<string, Fact> facts, string key) =>
            facts.TryGetValue(key, out var fact) && fact.BaseSeverity > 0;

        AddEdge(PgTargetFactKeys.WaitKey("IO", "DataFileRead"), PgTargetFactKeys.IoReadLatencyMs, "io_latency",
            "Data-file reads were slow per operation over the window: these waits are long because each read is slow, not only because there are many",
            facts => Fired(facts, PgTargetFactKeys.IoReadLatencyMs));

        AddEdge(PgTargetFactKeys.IoReadLatencyMs, PgTargetFactKeys.BufferCachePressure, "io_latency",
            "The buffer cache is measurably short for this working set: the misses are what is reaching the slow storage",
            facts => Fired(facts, PgTargetFactKeys.BufferCachePressure));

        AddEdge(PgTargetFactKeys.IoReadLatencyMs, PgTargetFactKeys.ConfigEffectiveCacheSize, "io_latency",
            "effective_cache_size at the compiled default: the planner sizes its cache assumption for a host nobody described",
            facts => Fired(facts, PgTargetFactKeys.ConfigEffectiveCacheSize));

        AddEdge(PgTargetFactKeys.IoReadLatencyMs, PgTargetFactKeys.ConfigRandomPageCost, "io_latency",
            "random_page_cost at the compiled default: the planner is costing random reads as if this storage were spinning disks",
            facts => Fired(facts, PgTargetFactKeys.ConfigRandomPageCost));
    }
}
