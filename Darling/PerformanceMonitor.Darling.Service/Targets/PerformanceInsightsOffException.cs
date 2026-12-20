/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// #11768: Performance Insights is turned off on the instance, so the CPU and host-memory collector has nothing to
/// read. A setup choice on the monitored instance, not a fault of the monitor and not a missing IAM grant.
///
/// <para><b>Two producers, one type.</b> <see cref="RdsCpuIngestor"/> raises it before the Performance Insights call when
/// <c>DescribeDBInstances</c> reports <c>PerformanceInsightsEnabled</c> false for the instance, and when Performance Insights
/// itself answers with <see cref="IsOffAnswer"/>. The worker records either one under the named setup status the extension
/// collectors use (<c>EXTENSION_MISSING</c>), with <see cref="Sentence"/> as the stored remedy.</para>
///
/// <para><b>Told apart from an IAM refusal by the message.</b> Performance Insights answers an instance that has it off with
/// <c>NotAuthorizedException</c>, the same type an IAM refusal arrives as, so the type alone says nothing about the cause. The
/// IAM shapes (<see cref="RdsLogUnavailableException.IsAuthorizationRefusal"/>) name the denied action and the missing policy;
/// the Performance Insights answer names neither.</para>
/// </summary>
public sealed class PerformanceInsightsOffException : Exception
{
    /// <summary>
    /// The sentence the run stores. It names the instance setting that is off, what is not collected, and that the missing
    /// reading is not an idle host, so it reads as a setup step and not as a failure.
    /// </summary>
    public const string Sentence =
        "Performance Insights is off on this instance. Instance CPU and host memory are not collected until it is turned on "
        + "for the instance (the RDS or Aurora instance setting, which needs no IAM change). Nothing was read this cycle: "
        + "this is NOT 'CPU is idle'.";

    public PerformanceInsightsOffException(Exception? innerException = null)
        : base(Sentence, innerException)
    {
    }

    /// <summary>The sentence for a collector that reads Performance Insights for something other than CPU and host memory (#12055).</summary>
    public const string WaitsSentence =
        "Performance Insights is off on this instance. Waits by statement are not collected until it is turned on "
        + "for the instance (the RDS or Aurora instance setting, which needs no IAM change). Nothing was read this cycle: "
        + "this is NOT 'there were no waits'.";

    public PerformanceInsightsOffException(string sentence, Exception? innerException)
        : base(sentence, innerException)
    {
    }

    /// <summary>
    /// Whether <paramref name="ex"/> is the answer Performance Insights gives for an instance that has it off: its own
    /// <c>NotAuthorizedException</c> type, with a message that is none of the IAM refusal shapes. Keyed on the type first, as
    /// <see cref="RdsCpuIngestor.WithCapacityFallbackAsync{T}"/> is, so a throttle, an <c>InternalServiceErrorException</c> or any
    /// other fault is never read as this state, and an IAM refusal stays a PERMISSIONS outcome.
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
