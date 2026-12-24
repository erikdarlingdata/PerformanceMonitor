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
/// The RDS log could not be READ, as distinct from being read and holding nothing (#2633). Without this type a failure
/// returned <c>0</c> rows and the runner wrote a <c>collection_log</c> SUCCESS row claiming the log was opened and empty, when
/// IAM had denied <c>rds:DescribeDBLogFiles</c>. The <c>pg_read_file</c> route answers the same situation with
/// <c>PERMISSIONS</c> naming the grant, and the app-log warning is no substitute because <c>collection_log</c> is where
/// collection health is read. One target's failure is still tolerated so it cannot take the cycle down.
/// </summary>
public sealed class RdsLogUnavailableException : Exception
{
    public RdsLogUnavailableException(string message, bool isAuthorizationFailure, Exception innerException)
        : base(message, innerException)
        => IsAuthorizationFailure = isAuthorizationFailure;

    /// <summary>
    /// The call was DENIED rather than failing for another reason. Only this case degrades to <c>PERMISSIONS</c>. A throttle,
    /// failover or unresolvable endpoint stays loud, because a permanent-sounding status on a transient fault reads a real
    /// outage as a configuration choice.
    /// </summary>
    public bool IsAuthorizationFailure { get; }

    /// <summary>
    /// Whether an exception from the AWS SDK is an authorization refusal. Matched on the MESSAGE as well as the type, because
    /// the SDK reports it either as an <c>AmazonServiceException</c> with an <c>AccessDenied</c>/<c>AccessDeniedException</c>
    /// code or as a plain "User: ... is not authorized to perform: rds:DescribeDBLogFiles" message. Not matched on HTTP 403
    /// alone, which also covers an expired credential.
    /// </summary>
    public static bool IsAuthorizationRefusal(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        for (var current = ex; current is not null; current = current.InnerException)
        {
            var message = current.Message ?? string.Empty;

            if (message.Contains("is not authorized to perform", StringComparison.OrdinalIgnoreCase)
                || message.Contains("no identity-based policy allows", StringComparison.OrdinalIgnoreCase)
                || message.Contains("AccessDenied", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}
