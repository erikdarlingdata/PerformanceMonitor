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
/// A control-plane read (RDS <c>DescribeEvents</c>, CloudWatch <c>GetMetricData</c>) could not be made (#12056).
/// <para>A refusal is a setup step, not a collector failure. The role is granted control-plane actions separately from the log and
/// Performance Insights ones, so a deployment can run with the role short of one. <see cref="IsAuthorizationFailure"/> is true for that, and
/// the worker records PERMISSIONS with <see cref="RemedyFor"/> as the stored sentence naming the IAM actions to add. Any other fault (a
/// throttle, a network failure) keeps its own text and stays an ERROR.</para>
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

    /// <summary>How many rows the run stored before this was raised. The worker logs it as the run's row count (#13143).</summary>
    public int RowsStored { get; set; }

    /// <summary>
    /// Who lacks the grant in a stored refusal (#13242): the role set on the server when it has one, because the calls are made as that role.
    /// </summary>
    public static string RefusedIdentity(bool serverHasRole) =>
        serverHasRole ? "The AWS role set on this server" : "The MONITORING HOST's IAM role";

    /// <summary>
    /// The stored sentence for a refused control-plane read: who lacks which actions, that nothing was read, so a quiet timeline is not read
    /// as a quiet instance, and last AWS's own text. A page that shows one sentence shows the first.
    /// </summary>
    public static string RemedyFor(string awsMessage, IReadOnlyList<string> requiredActions, bool serverHasRole = false)
    {
        ArgumentNullException.ThrowIfNull(requiredActions);

        return $"{RefusedIdentity(serverHasRole)} lacks a grant this source needs: {string.Join(", ", requiredActions)}. It is not a database grant: "
            + "instance events (failover, restart, parameter changes, maintenance), instance signals (free storage, replica lag) and the cluster's pending maintenance come from the AWS control plane and CloudWatch. "
            + "Nothing was read this cycle: this is NOT 'no events happened' and NOT a healthy signal value. "
            + $"AWS said: {awsMessage}";
    }

    /* Prefixes, because a service can add Exception to the code. */
    private static readonly string[] s_rejectedCredentialCodes =
    [
        "ExpiredToken", "InvalidClientTokenId", "UnrecognizedClient", "SignatureDoesNotMatch", "InvalidSignature", "MissingAuthenticationToken",
        "RequestExpired", "RequestTimeTooSkewed", "InvalidAccessKeyId", "IncompleteSignature",
    ];

    /// <summary>
    /// The error code when AWS does not accept the credential itself, else null. Read from the code of any exception in the chain, because some
    /// services answer this with HTTP 400 and others with 403.
    /// </summary>
    public static string? RejectedCredentialCode(Exception ex)
    {
        for (var current = ex; current is not null; current = current.InnerException)
        {
            if (current is AmazonServiceException { ErrorCode: { } code }
                && s_rejectedCredentialCodes.Any(known => code.StartsWith(known, StringComparison.OrdinalIgnoreCase)))
            {
                return code;
            }
        }

        return null;
    }

    /// <summary>
    /// The text to store for <paramref name="ex"/>. A rejected credential gets a sentence of its own, because AWS's text can repeat the signed
    /// request with its key and token.
    /// </summary>
    public static string TextOf(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        return RejectedCredentialCode(ex) is { } code
            ? $"AWS refused the credential itself ({code}): it is not valid or has expired, or the clock of the monitoring host is off"
            : ex.Message;
    }

    /// <summary>
    /// Whether <paramref name="ex"/> is AWS refusing the caller for want of a grant, which a rejected credential is not: an HTTP 403, an error code that names an access denial, or one
    /// of the IAM message shapes <see cref="RdsLogUnavailableException.IsAuthorizationRefusal"/> already recognizes.
    /// </summary>
    public static bool IsRefusal(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        if (RejectedCredentialCode(ex) is not null)
        {
            return false;
        }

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
    /// The stored text of a control-plane fault that is not a refusal (#12056): the failing call, a bracketed error class (the AWS error code or
    /// the exception type), then AWS's text. <see cref="ClassFromMessage"/> reads the class back.
    /// </summary>
    public static string FailureMessage(string call, Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        var code = RejectedCredentialCode(ex)
            ?? (ex is AmazonServiceException { ErrorCode: { Length: > 0 } errorCode } ? errorCode : ex.GetType().Name);

        return $"{call} failed [{code}]: {TextOf(ex)}";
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
    /// The class to name for the stored message of an ERROR run (#12119). A message from <see cref="FailureMessage"/> carries its bracketed class.
    /// A stored <c>RDS DescribeEvents failed: &lt;AWS text&gt;</c> has none, so it reads as <see cref="RecordedBeforeClassesClass"/> and is still
    /// known as a failed AWS call. Any other text is <see cref="UnclassifiedClass"/>.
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
