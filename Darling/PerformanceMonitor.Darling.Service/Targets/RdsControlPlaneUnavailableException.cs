/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using Amazon.Runtime;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// A control-plane read (RDS <c>DescribeEvents</c> today, CloudWatch <c>GetMetricData</c> next) could not be made (#12056).
///
/// <para><b>A refusal is a setup step, not a collector failure.</b> The collector's AWS role is granted its control-plane
/// actions separately from the log and Performance Insights ones, so a deployment can run for a while with the role short of
/// one. <see cref="IsAuthorizationFailure"/> is true for that case, and the worker records it as PERMISSIONS (the status every
/// health surface bands as a precondition) with <see cref="RemedyFor"/> as the stored sentence, which names the exact IAM
/// actions to add. Every other collector of the server carries on.</para>
///
/// <para>Any other fault (a throttle, a network failure, an unknown source) is not a refusal and keeps its own text, so it
/// stays loud as an ERROR.</para>
/// </summary>
public sealed class RdsControlPlaneUnavailableException : Exception
{
    public RdsControlPlaneUnavailableException(
        string message, bool isAuthorizationFailure, IReadOnlyList<string> requiredActions, Exception innerException)
        : base(message, innerException)
    {
        IsAuthorizationFailure = isAuthorizationFailure;
        RequiredActions = requiredActions;
    }

    /// <summary>True when AWS refused the call for want of an IAM grant.</summary>
    public bool IsAuthorizationFailure { get; }

    /// <summary>The IAM actions the refused read needs, as AWS names them.</summary>
    public IReadOnlyList<string> RequiredActions { get; }

    /// <summary>
    /// The stored sentence for a refused control-plane read: the AWS text, the exact actions the monitoring host's role needs,
    /// and that nothing was read, so a quiet timeline is not read as a quiet instance.
    /// </summary>
    public static string RemedyFor(string awsMessage, IReadOnlyList<string> requiredActions)
    {
        ArgumentNullException.ThrowIfNull(requiredActions);

        return $"{awsMessage}. The MONITORING HOST's IAM role lacks a grant this source needs, which is not a database grant: "
            + "instance events (failover, restart, parameter changes, maintenance), instance signals (free storage, replica lag) and the cluster's pending maintenance come from the AWS control plane and CloudWatch, "
            + $"so the role needs {string.Join(", ", requiredActions)}. "
            + "Nothing was read this cycle: this is NOT 'no events happened' and NOT a healthy signal value.";
    }

    /// <summary>
    /// Whether <paramref name="ex"/> is AWS refusing the caller: an HTTP 403, an error code that names an access denial, or one
    /// of the IAM message shapes <see cref="RdsLogUnavailableException.IsAuthorizationRefusal"/> already recognizes.
    /// </summary>
    public static bool IsRefusal(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is AmazonServiceException service
                && (service.StatusCode == HttpStatusCode.Forbidden
                    || (service.ErrorCode ?? string.Empty).Contains("AccessDenied", StringComparison.OrdinalIgnoreCase)
                    || (service.ErrorCode ?? string.Empty).Contains("UnauthorizedOperation", StringComparison.OrdinalIgnoreCase)))
            {
                return true;
            }
        }

        return RdsLogUnavailableException.IsAuthorizationRefusal(ex);
    }

    /// <summary>
    /// The stored text of a control-plane fault that is not a refusal (#12056): the failing call, a bracketed error class (the AWS error code, or
    /// the exception type), then AWS's text. <see cref="ClassFromMessage"/> reads the class back, so a read of the run can name the class
    /// without repeating AWS's message.
    /// </summary>
    public static string FailureMessage(string call, Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        var code = ex is AmazonServiceException { ErrorCode: { Length: > 0 } errorCode } ? errorCode : ex.GetType().Name;

        return $"{call} failed [{code}]: {ex.Message}";
    }

    /// <summary>The class <see cref="FailureMessage"/> wrote into a stored message, or null when the message carries none.</summary>
    public static string? ClassFromMessage(string? message)
    {
        if (string.IsNullOrEmpty(message))
        {
            return null;
        }

        var open = message.IndexOf(" failed [", StringComparison.Ordinal);

        if (open < 0)
        {
            return null;
        }

        var start = open + " failed [".Length;
        var close = message.IndexOf(']', start);

        return close > start ? message[start..close] : null;
    }

    /// <summary>The class a read names for an ERROR run stored before error classes were recorded (#12119).</summary>
    public const string RecordedBeforeClassesClass = "recorded_before_error_classes";

    /// <summary>The class a read names for a stored message that is not a control-plane failure at all.</summary>
    public const string UnclassifiedClass = "unclassified";

    /// <summary>
    /// The class to name for the stored message of an ERROR run (#12119). A run stored after <see cref="FailureMessage"/> carries its bracketed class.
    /// A run stored before it holds <c>RDS DescribeEvents failed: &lt;AWS text&gt;</c> with no class, so it reads as the explicit
    /// <see cref="RecordedBeforeClassesClass"/> and the reader still knows it was a failed AWS call, not an unknown fault. Any other text is
    /// <see cref="UnclassifiedClass"/>.
    /// </summary>
    public static string ClassOfStoredMessage(string? message)
    {
        if (ClassFromMessage(message) is { } recorded)
        {
            return recorded;
        }

        return message is not null && message.StartsWith("RDS DescribeEvents failed: ", StringComparison.Ordinal)
            ? RecordedBeforeClassesClass
            : UnclassifiedClass;
    }

    /// <summary>The actions as one distinct, ordered list, for a read that needs several.</summary>
    internal static IReadOnlyList<string> Actions(params string[] actions) => actions.Distinct(StringComparer.Ordinal).ToArray();
}
