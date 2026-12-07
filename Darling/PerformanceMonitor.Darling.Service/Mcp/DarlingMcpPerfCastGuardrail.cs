/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// get_headroom_projection's guardrail (#10531): one store read of the server's newest checked cpu_p95 hours across its saved projections that
/// have a decision (<see cref="PerfCastProjectionCheckStore.ReadLastCpuChecksAsync"/>), judged by the pure <see cref="PerfCastGuardrail"/>.
/// </summary>
internal static class DarlingMcpPerfCastGuardrail
{
    /// <summary>The guardrail for the server as it stood at <paramref name="asOfUtc"/> (the answer's as_of), each check's miss judged at the
    /// tolerance in force now, so the count and the sentence name the same tolerance.</summary>
    internal static async Task<PerfCastGuardrailResult> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, PerfCastGuardrailSetting? setting, CancellationToken cancellationToken)
    {
        var tolerance = ToleranceOf(setting);
        var lastMissed = await PerfCastProjectionCheckStore.ReadLastCpuChecksAsync(postgres, serverId, asOfUtc, tolerance, McpCommandDeadlines.ReadSeconds, cancellationToken);
        return PerfCastGuardrail.Evaluate(lastMissed, tolerance);
    }

    /// <summary>The tolerance in CPU points the setting gives, or the default with none.</summary>
    internal static double ToleranceOf(PerfCastGuardrailSetting? setting) =>
        setting?.ToleranceCpuPoints ?? PerfCastProjectionCheckRules.DefaultToleranceCpuPoints;

    /// <summary>The reply's guardrail object. <c>band_shown</c> names the CPU band the hours carry: the 95% band (lower_95, upper_95) when it
    /// tripped, else both the 80% and the 95% band.</summary>
    internal static object Node(PerfCastGuardrailResult guardrail) => new
    {
        tripped = guardrail.Tripped,
        missed_of_last_5 = guardrail.MissedOfLast5,
        checks = guardrail.Checks,
        tolerance_cpu_points = guardrail.ToleranceCpuPoints,
        band_shown = guardrail.Tripped ? "95% only (lower_95, upper_95)" : "80% and 95%",
        sentence = guardrail.Sentence,
    };
}
