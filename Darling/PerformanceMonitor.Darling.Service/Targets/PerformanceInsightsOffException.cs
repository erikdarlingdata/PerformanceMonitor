/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// #11768: Performance Insights is off on the instance, a setup choice there, not a monitor fault or missing grant.
/// <para><see cref="RdsCpuIngestor"/> raises it when <c>DescribeDBInstances</c> reports
/// <c>PerformanceInsightsEnabled</c> false, or when the answer matches <see cref="IsOffAnswer"/>. The worker
/// records either as <c>EXTENSION_MISSING</c> with <see cref="Sentence"/> as the remedy.</para>
/// <para>An off instance answers <c>NotAuthorizedException</c>, as an IAM refusal does. IAM messages
/// (<see cref="RdsLogUnavailableException.IsAuthorizationRefusal"/>) name the denied action and policy, this
/// one names neither.</para>
/// </summary>
public sealed class PerformanceInsightsOffException : Exception
{
    /// <summary>
    /// The sentence the run stores. It names the instance setting that is off, what is not collected, and that the missing
    /// reading is not an idle host, so it reads as a setup step and not as a failure.
    /// </summary>
    public const string Sentence =
        CollectorRuntimePrecondition.PerformanceInsightsOffText + ". Instance CPU and host memory are not collected until it is turned on "
        + "for the instance (the RDS or Aurora instance setting, which needs no IAM change). Nothing was read this cycle: "
        + "this is NOT 'CPU is idle'.";

    public PerformanceInsightsOffException(Exception? innerException = null)
        : base(Sentence, innerException)
    {
    }

    /// <summary>The sentence for a collector that reads Performance Insights for something other than CPU and host memory (#12055).</summary>
    public const string WaitsSentence =
        CollectorRuntimePrecondition.PerformanceInsightsOffText + ". Waits by statement are not collected until it is turned on "
        + "for the instance (the RDS or Aurora instance setting, which needs no IAM change). Nothing was read this cycle: "
        + "this is NOT 'there were no waits'.";

    public PerformanceInsightsOffException(string sentence, Exception? innerException)
        : base(sentence, innerException)
    {
    }

    /// <summary>
    /// Whether <paramref name="ex"/> is the answer Performance Insights gives for an instance that has it off: its own
    /// <c>NotAuthorizedException</c> type with a message that is none of the IAM refusal shapes. Keyed on the type first, as
    /// <see cref="RdsCpuIngestor.WithCapacityFallbackAsync{T}"/> is, so a throttle or other fault is never read as this state and an IAM refusal
    /// stays a PERMISSIONS outcome.
    /// </summary>
    public static bool IsOffAnswer(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is Amazon.PI.Model.NotAuthorizedException)
            {
                return !RdsLogUnavailableException.IsAuthorizationRefusal(ex);
            }
        }

        return false;
    }
}
