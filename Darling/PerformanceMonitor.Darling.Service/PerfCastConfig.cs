/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Globalization;
using System.Text.Json.Serialization;
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The <c>perfCast</c> block of darling.json (#10531). File-only and read at start. Omit it for the defaults.
/// </summary>
public sealed class PerfCastConfig
{
    /// <summary>How far outside a saved projection's 80% band, in CPU points, an actual CPU hour lands before the hourly check counts it a
    /// miss. Default 5 (<see cref="PerfCastProjectionCheckRules.DefaultToleranceCpuPoints"/>), from 0 to 100. The guardrail on get_headroom_projection counts those misses.</summary>
    [JsonPropertyName("guardrailToleranceCpuPoints")]
    public double GuardrailToleranceCpuPoints { get; set; } = PerfCastProjectionCheckRules.DefaultToleranceCpuPoints;

    /// <summary>The block's problems, empty when it is valid.</summary>
    public static IReadOnlyList<string> Validate(PerfCastConfig? config)
    {
        var problems = new List<string>();
        if (config is null)
        {
            return problems;
        }

        var tolerance = config.GuardrailToleranceCpuPoints;
        if (!double.IsFinite(tolerance) || tolerance < PerfCastProjectionCheckRules.MinToleranceCpuPoints || tolerance > PerfCastProjectionCheckRules.MaxToleranceCpuPoints)
        {
            problems.Add(string.Create(CultureInfo.InvariantCulture,
                $"perfCast.guardrailToleranceCpuPoints must be from {PerfCastProjectionCheckRules.MinToleranceCpuPoints:0} to {PerfCastProjectionCheckRules.MaxToleranceCpuPoints:0} CPU points (default {PerfCastProjectionCheckRules.DefaultToleranceCpuPoints:0}), not {tolerance}."));
        }

        return problems;
    }
}

/// <summary>The tolerance the MCP tools report beside the guardrail, registered once per start from <see cref="PerfCastConfig"/>.</summary>
public sealed record PerfCastGuardrailSetting(double ToleranceCpuPoints);
