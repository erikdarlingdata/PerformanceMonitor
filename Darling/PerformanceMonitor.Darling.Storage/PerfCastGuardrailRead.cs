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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The saved projection guardrail's read (#10531, #10653), the one copy <c>get_headroom_projection</c> and the Viewer's PerfCast tab both
/// read: one store read of the server's newest checked cpu_p95 hours across its saved projections that have a decision
/// (<see cref="PerfCastProjectionCheckStore.ReadLastCpuChecksAsync"/>), judged by the pure <see cref="PerfCastGuardrail"/>.
/// </summary>
public static class PerfCastGuardrailRead
{
    /// <summary>The guardrail for the server as it stood at <paramref name="asOfUtc"/>, each check's miss judged at
    /// <paramref name="toleranceCpuPoints"/>, so the count and the sentence name the same tolerance.</summary>
    public static async Task<PerfCastGuardrailResult> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, double toleranceCpuPoints, int timeoutSeconds, CancellationToken cancellationToken)
    {
        var lastMissed = await PerfCastProjectionCheckStore.ReadLastCpuChecksAsync(postgres, serverId, asOfUtc, toleranceCpuPoints, timeoutSeconds, cancellationToken);
        return PerfCastGuardrail.Evaluate(lastMissed, toleranceCpuPoints);
    }
}
