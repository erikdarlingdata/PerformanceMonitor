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
/// get_headroom_projection's guardrail (#10531): <see cref="PerfCastGuardrailRead.ReadAsync"/>, the read the Viewer's PerfCast tab shares
/// (#10653), at the tolerance the service's setting gives and the MCP read deadline.
/// </summary>
internal static class DarlingMcpPerfCastGuardrail
{
    /// <summary>The guardrail for the server as it stood at <paramref name="asOfUtc"/> (the answer's as_of), each check's miss judged at the
    /// tolerance in force now, so the count and the sentence name the same tolerance.</summary>
    internal static Task<PerfCastGuardrailResult> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, PerfCastGuardrailSetting? setting, CancellationToken cancellationToken) =>
        PerfCastGuardrailRead.ReadAsync(postgres, serverId, asOfUtc, ToleranceOf(setting), McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>The tolerance in CPU points the setting gives, or the default with none.</summary>
    internal static double ToleranceOf(PerfCastGuardrailSetting? setting) =>
        setting?.ToleranceCpuPoints ?? PerfCastProjectionCheckRules.DefaultToleranceCpuPoints;

    /// <summary>The reply's guardrail object. <c>band_shown</c> names the CPU band the hours carry (<see cref="PerfCastGuardrail.BandShown"/>):
    /// none when the band was not measured, the 95% band (lower_95, upper_95) when it tripped, else both the 80% and the 95% band. The
    /// sentence is the trip reason, then the band a tripped one shows (<see cref="PerfCastGuardrail.SentenceFor"/>, #10653).</summary>
    internal static object Node(PerfCastGuardrailResult guardrail, bool bandMeasured) => new
    {
        tripped = guardrail.Tripped,
        missed_of_last_5 = guardrail.MissedOfLast5,
        checks = guardrail.Checks,
        tolerance_cpu_points = guardrail.ToleranceCpuPoints,
        band_shown = PerfCastGuardrail.BandShown(guardrail, bandMeasured),
        sentence = PerfCastGuardrail.SentenceFor(guardrail, bandMeasured),
    };

    /// <summary>The guardrail fields a page past offset 0 of <c>get_headroom_projection</c> carries (#11642): whether it tripped and the
    /// band the hours carry, the two that say how to read them. The rest of <see cref="Node"/> is on the page at offset 0.</summary>
    internal static object PageNode(PerfCastGuardrailResult guardrail, bool bandMeasured) => new
    {
        tripped = guardrail.Tripped,
        band_shown = PerfCastGuardrail.BandShown(guardrail, bandMeasured),
    };
}
